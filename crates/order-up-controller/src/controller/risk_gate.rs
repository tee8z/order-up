//! Per-repository semantic merge risk gate execution and fail-closed enforcement
//! (`[targets.<id>.merge.risk_gate]`, OUOSS-71).
//!
//! Launches a separate, read-only `merge_gate` agent session (fresh context window) to
//! evaluate a PR across five risk dimensions, semantic security surfaces, UI verification
//! evidence, and concrete rollback instructions. Persists crash-safe state to
//! `merge_risk_assessments` before launch so restarts never silently reroll or grant
//! implicit auto-merge.

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::{bail, Result};
use order_up_adapters::git::GitOps;
use order_up_adapters::github::{GitHub, LandingPrInfo};
use order_up_adapters::paseo::{LaunchReviewRequest, Paseo};
use order_up_core::autonomy::infer_model_family;
use order_up_core::config::{RuntimeMode, TargetProfile};
use order_up_core::model::RunRow;
use order_up_core::risk_gate::{
    evaluate_risk_gate_policy, parse_risk_gate_assessment, render_risk_gate_comment,
    risk_gate_output_schema, MergeRiskGateConfig, RiskGateAssessment, RiskGateMode,
    RiskGateVerdict,
};
use order_up_db::{
    BeginRiskGateAssessmentRequest, BeginRiskGateOutcome, CodingSessionRow,
    FinishRiskGateAssessmentRequest, MergeRiskAssessmentRow, OrderUpWriteDb,
    RiskGateAssessmentStatus,
};
use serde_json::Value;
use uuid::Uuid;

use crate::config::{AgentActor, AgentRole, ControllerConfig};
use crate::stages::glob_match;

/// Decision returned by [`evaluate_risk_gate_live`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RiskGateDecision {
    Allowed,
    HumanMergeRequired { reason: String },
}

/// Evaluate `[targets.<id>.merge.risk_gate]` at PR enrollment (`auto_enroll_open_pr` /
/// `enroll_pr`).
///
/// - When `risk_gate` is omitted or `mode = "off"`, returns [`RiskGateDecision::Allowed`]
///   immediately with zero agent sessions or extra latency.
/// - In `mode = "observe"`, runs the assessment (once per `(run_id, attempt, head)`),
///   persists the result, posts the PR comment when configured, and always returns
///   [`RiskGateDecision::Allowed`].
/// - In `mode = "enforce"`, fails closed: only a completed assessment that is eligible
///   under the current [`MergeRiskGateConfig`] returns [`RiskGateDecision::Allowed`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn evaluate_risk_gate_live(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    paseo: &dyn Paseo,
    git: &GitOps,
    profile: &TargetProfile,
    run: &RunRow,
    pr_number: u64,
    head: &str,
    info: &LandingPrInfo,
    review_detail: &Value,
    coding: &CodingSessionRow,
) -> Result<RiskGateDecision> {
    let Some(rg_cfg) = profile.merge.active_risk_gate() else {
        return Ok(RiskGateDecision::Allowed);
    };

    let work_dir = config
        .state
        .join("work")
        .join(&run.id)
        .join(run.attempt.to_string());
    let changed_paths =
        resolve_changed_paths(git, &work_dir, run.base.as_deref(), head, info).await;
    let diff_touches_ui = paths_touch_ui(&changed_paths, &rg_cfg.ui_path_patterns);
    let has_browser_verification = db
        .read_handle()
        .has_browser_verification(&run.id, run.attempt, head)
        .await
        .unwrap_or(false);

    let (provider, model, mode_str) =
        match select_risk_gate_actor(config, rg_cfg, coding, review_detail) {
            Ok(actor) => actor,
            Err(err) => {
                let reason = format!(
                    "Auto-merge skipped [risk_gate]: unable to select risk-gate reviewer ({err})."
                );
                return Ok(if rg_cfg.is_enforcing() {
                    RiskGateDecision::HumanMergeRequired { reason }
                } else {
                    tracing::warn!(run_id = %run.id, %err, "observe-only merge risk gate skipped");
                    RiskGateDecision::Allowed
                });
            }
        };

    let session = Uuid::new_v4();
    let begin = db
        .begin_risk_gate_assessment(BeginRiskGateAssessmentRequest {
            run_id: run.id.clone(),
            attempt: run.attempt,
            target_id: run.target_id.clone(),
            pr_number,
            pr_url: info.url.clone(),
            head: head.to_owned(),
            mode: rg_cfg.mode,
            provider: provider.clone(),
            model: model.clone(),
            session_id: session.to_string(),
        })
        .await?;

    let row = match begin {
        BeginRiskGateOutcome::Existing(existing) => existing,
        BeginRiskGateOutcome::Started(_) => {
            run_and_persist_assessment(
                config,
                db,
                paseo,
                profile,
                rg_cfg,
                run,
                pr_number,
                head,
                &info.url,
                &work_dir,
                &changed_paths,
                diff_touches_ui,
                has_browser_verification,
                review_detail,
                session,
                &provider,
                &model,
                &mode_str,
            )
            .await?
        }
    };

    if rg_cfg.post_pr_comment && !row.pr_comment_posted {
        if let Some((assessment, verdict)) = reconstruct_assessment_and_verdict(
            &row,
            rg_cfg,
            diff_touches_ui,
            has_browser_verification,
        ) {
            maybe_post_pr_comment(
                config,
                db,
                github,
                &profile.repository,
                pr_number,
                run,
                head,
                rg_cfg.mode,
                &verdict,
                &assessment,
            )
            .await;
        }
    }

    if !rg_cfg.is_enforcing() {
        return Ok(RiskGateDecision::Allowed);
    }

    Ok(decide_enforced_from_row(
        &row,
        rg_cfg,
        diff_touches_ui,
        has_browser_verification,
    ))
}

/// Fail-closed pre-merge recheck invoked immediately before `merge_pr` in Land Queue.
///
/// Never launches a new LLM session during the merge critical section: reads the persisted
/// assessment for `(run_id, attempt, queued_head)` and verifies it is `completed`, `eligible`,
/// and still passes the live [`MergeRiskGateConfig`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn verify_risk_gate_for_merge(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    git: &GitOps,
    profile: &TargetProfile,
    run: &RunRow,
    head: &str,
    live_info: &LandingPrInfo,
) -> Result<RiskGateDecision> {
    let Some(rg_cfg) = profile.merge.active_risk_gate() else {
        return Ok(RiskGateDecision::Allowed);
    };
    if !rg_cfg.is_enforcing() {
        return Ok(RiskGateDecision::Allowed);
    }

    let Some(row) = db
        .read_handle()
        .risk_gate_assessment(&run.id, run.attempt, head)
        .await?
    else {
        return Ok(RiskGateDecision::HumanMergeRequired {
            reason: format!(
                "Auto-merge skipped [risk_gate]: missing merge risk gate assessment for head `{}`.",
                &head[..head.len().min(8)]
            ),
        });
    };

    let work_dir = config
        .state
        .join("work")
        .join(&run.id)
        .join(run.attempt.to_string());
    let changed_paths =
        resolve_changed_paths(git, &work_dir, run.base.as_deref(), head, live_info).await;
    let diff_touches_ui = paths_touch_ui(&changed_paths, &rg_cfg.ui_path_patterns);
    let has_browser_verification = db
        .read_handle()
        .has_browser_verification(&run.id, run.attempt, head)
        .await
        .unwrap_or(false);

    Ok(decide_enforced_from_row(
        &row,
        rg_cfg,
        diff_touches_ui,
        has_browser_verification,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn run_and_persist_assessment(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    profile: &TargetProfile,
    rg_cfg: &MergeRiskGateConfig,
    run: &RunRow,
    pr_number: u64,
    head: &str,
    pr_url: &str,
    work_dir: &Path,
    changed_paths: &[String],
    diff_touches_ui: bool,
    has_browser_verification: bool,
    review_detail: &Value,
    session: Uuid,
    provider: &str,
    model: &str,
    mode_str: &str,
) -> Result<MergeRiskAssessmentRow> {
    let run_uuid = Uuid::parse_str(&run.id).unwrap_or_else(|_| Uuid::new_v4());
    let cwd = if work_dir.is_dir() {
        work_dir.to_path_buf()
    } else {
        config.state.clone()
    };
    let schema_path = if work_dir.join(".git").is_dir() {
        work_dir
            .join(".git")
            .join(format!("order-up-risk-gate-schema-{session}.json"))
    } else {
        config
            .state
            .join(format!("order-up-risk-gate-schema-{session}.json"))
    };
    let schema_bytes = serde_json::to_vec(&risk_gate_output_schema())?;
    if let Err(err) = tokio::fs::write(&schema_path, &schema_bytes).await {
        return finish_failed(
            db,
            run,
            head,
            format!("Auto-merge skipped [risk_gate]: failed writing output schema ({err})."),
        )
        .await;
    }

    let prompt = build_risk_gate_prompt(
        profile,
        run,
        pr_number,
        pr_url,
        head,
        changed_paths,
        diff_touches_ui,
        has_browser_verification,
        review_detail,
    );
    let short_id = &run.id[..run.id.len().min(8)];
    let request = LaunchReviewRequest {
        run_id: run_uuid,
        session,
        role: "merge_gate".to_owned(),
        head: head.to_owned(),
        provider: provider.to_owned(),
        model: model.to_owned(),
        mode: mode_str.to_owned(),
        cwd,
        prompt,
        title: format!("order up merge-gate {short_id} PR #{pr_number}"),
        schema_path: schema_path.clone(),
        wait_timeout: rg_cfg.effective_timeout().to_owned(),
        extra_env: Vec::new(),
        workspace_id: None,
    };

    let launch_res = paseo.launch_structured_review(&request).await;
    let _ = tokio::fs::remove_file(&schema_path).await;

    let raw = match launch_res {
        Ok(val) => val,
        Err(err) => {
            return finish_failed(
                db,
                run,
                head,
                format!("Auto-merge skipped [risk_gate]: assessment session failed ({err})."),
            )
            .await;
        }
    };

    let assessment = match parse_risk_gate_assessment(&raw) {
        Ok(parsed) => parsed,
        Err(err) => {
            return finish_failed(
                db,
                run,
                head,
                format!("Auto-merge skipped [risk_gate]: malformed assessment output ({err})."),
            )
            .await;
        }
    };

    let verdict = evaluate_risk_gate_policy(
        rg_cfg,
        &assessment,
        diff_touches_ui,
        has_browser_verification,
    );
    let assessment_json = serde_json::to_string(&assessment)?;

    let row = db
        .finish_risk_gate_assessment(FinishRiskGateAssessmentRequest {
            run_id: run.id.clone(),
            attempt: run.attempt,
            head: head.to_owned(),
            status: RiskGateAssessmentStatus::Completed,
            eligible: verdict.is_eligible(),
            overall_risk: Some(assessment.overall_risk),
            effective_risk: Some(verdict.effective_risk()),
            assessment_json: Some(assessment_json),
            decision_reason: verdict.decision_reason(),
        })
        .await?;
    Ok(row)
}

async fn finish_failed(
    db: &OrderUpWriteDb,
    run: &RunRow,
    head: &str,
    reason: String,
) -> Result<MergeRiskAssessmentRow> {
    let row = db
        .finish_risk_gate_assessment(FinishRiskGateAssessmentRequest {
            run_id: run.id.clone(),
            attempt: run.attempt,
            head: head.to_owned(),
            status: RiskGateAssessmentStatus::Failed,
            eligible: false,
            overall_risk: None,
            effective_risk: None,
            assessment_json: None,
            decision_reason: reason,
        })
        .await?;
    Ok(row)
}

fn decide_enforced_from_row(
    row: &MergeRiskAssessmentRow,
    rg_cfg: &MergeRiskGateConfig,
    diff_touches_ui: bool,
    has_browser_verification: bool,
) -> RiskGateDecision {
    match row.status {
        RiskGateAssessmentStatus::Pending => RiskGateDecision::HumanMergeRequired {
            reason: "Auto-merge skipped [risk_gate]: assessment did not complete (pending state fails closed).".to_owned(),
        },
        RiskGateAssessmentStatus::Failed => RiskGateDecision::HumanMergeRequired {
            reason: if row.decision_reason.trim().is_empty() {
                "Auto-merge skipped [risk_gate]: assessment failed.".to_owned()
            } else {
                row.decision_reason.clone()
            },
        },
        RiskGateAssessmentStatus::Completed => {
            let Some(raw) = row.assessment_json.as_deref() else {
                return RiskGateDecision::HumanMergeRequired {
                    reason: "Auto-merge skipped [risk_gate]: missing stored assessment payload."
                        .to_owned(),
                };
            };
            let assessment: RiskGateAssessment = match serde_json::from_str(raw) {
                Ok(parsed) => parsed,
                Err(err) => {
                    return RiskGateDecision::HumanMergeRequired {
                        reason: format!(
                            "Auto-merge skipped [risk_gate]: corrupt stored assessment ({err})."
                        ),
                    };
                }
            };
            // Always re-evaluate against live config so tightening policy takes effect immediately.
            let verdict = evaluate_risk_gate_policy(
                rg_cfg,
                &assessment,
                diff_touches_ui,
                has_browser_verification,
            );
            if row.eligible && verdict.is_eligible() {
                RiskGateDecision::Allowed
            } else {
                RiskGateDecision::HumanMergeRequired {
                    reason: verdict.decision_reason(),
                }
            }
        }
    }
}

fn reconstruct_assessment_and_verdict(
    row: &MergeRiskAssessmentRow,
    rg_cfg: &MergeRiskGateConfig,
    diff_touches_ui: bool,
    has_browser_verification: bool,
) -> Option<(RiskGateAssessment, RiskGateVerdict)> {
    if row.status != RiskGateAssessmentStatus::Completed {
        return None;
    }
    let raw = row.assessment_json.as_deref()?;
    let assessment: RiskGateAssessment = serde_json::from_str(raw).ok()?;
    let verdict = evaluate_risk_gate_policy(
        rg_cfg,
        &assessment,
        diff_touches_ui,
        has_browser_verification,
    );
    Some((assessment, verdict))
}

#[allow(clippy::too_many_arguments)]
async fn maybe_post_pr_comment(
    config: &ControllerConfig,
    db: &OrderUpWriteDb,
    github: &dyn GitHub,
    repository: &str,
    pr_number: u64,
    run: &RunRow,
    head: &str,
    mode: RiskGateMode,
    verdict: &RiskGateVerdict,
    assessment: &RiskGateAssessment,
) {
    if config.runtime == RuntimeMode::Remote && !config.github_write_enabled {
        return;
    }
    let body = render_risk_gate_comment(mode, verdict, assessment);
    match github.comment_pr(repository, pr_number, &body).await {
        Ok(()) => {
            if let Err(err) = db
                .mark_risk_gate_comment_posted(run.id.clone(), run.attempt, head.to_owned())
                .await
            {
                tracing::warn!(
                    run_id = %run.id,
                    pr = pr_number,
                    %err,
                    "failed marking merge risk gate PR comment as posted"
                );
            }
        }
        Err(err) => {
            tracing::warn!(
                run_id = %run.id,
                pr = pr_number,
                %err,
                "failed posting merge risk gate PR comment"
            );
        }
    }
}

fn select_risk_gate_actor(
    config: &ControllerConfig,
    rg_cfg: &MergeRiskGateConfig,
    coding: &CodingSessionRow,
    review_detail: &Value,
) -> Result<(String, String, String)> {
    let policy = config.load_agent_policy();
    if let (Some(provider), Some(model)) = (rg_cfg.provider.as_deref(), rg_cfg.model.as_deref()) {
        if !policy.providers.is_empty() {
            if !policy.is_enrolled(provider)
                || !policy.is_valid_model_choice(provider, model)
                || !policy
                    .providers
                    .get(provider)
                    .is_some_and(|p| p.allows(AgentRole::Reviewer))
            {
                bail!("configured risk_gate provider `{provider}` / model `{model}` is not enrolled for review");
            }
            let mode = policy.mode_for_role(provider, "review")?;
            return Ok((provider.to_owned(), model.to_owned(), mode.to_owned()));
        }
        return Ok((
            provider.to_owned(),
            model.to_owned(),
            "read-only".to_owned(),
        ));
    }

    if !policy.providers.is_empty() {
        let available: BTreeSet<String> = policy
            .providers
            .iter()
            .filter(|(name, cfg)| policy.is_enrolled(name) && cfg.allows(AgentRole::Reviewer))
            .map(|(name, _)| name.clone())
            .collect();
        let author = AgentActor {
            provider: coding.provider.clone(),
            model: coding.model.clone(),
        };
        let prefs = policy.effective_preferences(None);
        if let Ok((actor, _)) = policy.select_reviewer(
            &prefs,
            &available,
            &BTreeSet::new(),
            &author,
            coding.coder_family.as_deref(),
        ) {
            let mode = policy.mode_for_role(&actor.provider, "review")?;
            return Ok((actor.provider, actor.model, mode.to_owned()));
        }
        // Fallback: any enrolled review-eligible provider, preferring distinct family from coder.
        let coder_fam = infer_model_family(
            &coding.provider,
            &coding.model,
            coding.coder_family.as_deref(),
        );
        let mut fallback: Option<(String, String)> = None;
        for (prov, cfg) in &policy.providers {
            if !policy.is_enrolled(prov) || !cfg.allows(AgentRole::Reviewer) {
                continue;
            }
            let Some(model) = cfg.models.first() else {
                continue;
            };
            let fam = infer_model_family(prov, model, cfg.family.as_deref());
            if !coder_fam.is_empty()
                && coder_fam != "unknown"
                && !fam.eq_ignore_ascii_case(&coder_fam)
            {
                let mode = policy.mode_for_role(prov, "review")?;
                return Ok((prov.clone(), model.clone(), mode.to_owned()));
            }
            if fallback.is_none() {
                fallback = Some((prov.clone(), model.clone()));
            }
        }
        if let Some((prov, model)) = fallback {
            let mode = policy.mode_for_role(&prov, "review")?;
            return Ok((prov, model, mode.to_owned()));
        }
    }

    // Minimal fallback when no `agents.toml` providers are loaded (e.g. unit harnesses).
    let rev_provider = review_detail
        .pointer("/reviewer/provider")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("claude");
    let rev_model = review_detail
        .pointer("/reviewer/model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("sonnet");
    Ok((
        rev_provider.to_owned(),
        rev_model.to_owned(),
        "read-only".to_owned(),
    ))
}

async fn resolve_changed_paths(
    git: &GitOps,
    work_dir: &Path,
    base: Option<&str>,
    head: &str,
    info: &LandingPrInfo,
) -> Vec<String> {
    if let Some(base_sha) = base {
        if work_dir.exists() {
            if let Ok(paths) = git.diff_name_only(work_dir, base_sha, head).await {
                if !paths.is_empty() {
                    return paths;
                }
            }
        }
    }
    info.files.clone()
}

fn paths_touch_ui(paths: &[String], patterns: &[String]) -> bool {
    paths
        .iter()
        .any(|path| patterns.iter().any(|pat| glob_match(pat, path)))
}

#[allow(clippy::too_many_arguments)]
fn build_risk_gate_prompt(
    profile: &TargetProfile,
    run: &RunRow,
    pr_number: u64,
    pr_url: &str,
    head: &str,
    changed_paths: &[String],
    diff_touches_ui: bool,
    has_browser_verification: bool,
    review_detail: &Value,
) -> String {
    let base = run.base.as_deref().unwrap_or(&profile.branch);
    let review_summary = review_detail
        .pointer("/verdict/summary")
        .and_then(Value::as_str)
        .unwrap_or("(no review summary recorded)");
    let findings_count = review_detail
        .pointer("/verdict/findings")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let files_list = if changed_paths.is_empty() {
        "(changed file list unavailable)".to_owned()
    } else {
        changed_paths
            .iter()
            .take(80)
            .map(|p| format!("- {p}"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let ui_note = if diff_touches_ui {
        if has_browser_verification {
            "UI-matching paths changed; recorded browser/UI verification checks passed."
        } else {
            "UI-matching paths changed; NO recorded browser/UI verification checks found."
        }
    } else {
        "No UI-matching paths detected."
    };

    format!(
        "You are an independent, read-only Merge Risk Gate assessor operating in a fresh context window.\n\
         Your sole job is to assess whether PR #{pr_number} ({pr_url}) on `{repo}` is safe for unattended auto-merge.\n\
         PROHIBITIONS: Do NOT edit files, approve reviews, merge the PR, push commits, or contact the requester.\n\n\
         ## Original Task Request\n\
         Title: {title}\n\
         Instructions:\n\
         {instructions}\n\n\
         ## Diff & Verification Context\n\
         - Target branch: `{branch}`\n\
         - Range: `{base}..{head}`\n\
         - Primary independent review: passed ({findings_count} finding(s)) — {review_summary}\n\
         - UI verification signal: {ui_note}\n\
         - Changed files:\n{files_list}\n\n\
         ## Assessment Rubric (return strict JSON matching the output schema)\n\
         Inspect `{base}..{head}` and evaluate all 5 criteria honestly and conservatively:\n\
         1. `impact` (`low` | `medium` | `high`): blast radius, shared config/prompts/infra, user-facing or multi-repo impact.\n\
         2. `verification` (`strong` | `decent` | `weak` | `missing`): did tests actually exercise runtime/launch/UI behavior rather than only static checks?\n\
         3. `alignment` (`good` | `partial` | `drift`): does the diff strictly match the requested task without unintended scope creep?\n\
         4. `error_detection` (`strong` | `adequate` | `weak` | `na`): observability, failure handling, and fail-closed behavior for new error paths.\n\
         5. `rollback_cost` (`low` | `medium` | `high`): is rollback a clean single-commit revert, or does it involve state/schema/external side effects?\n\n\
         Also check:\n\
         - `security_surface_touched`: set `true` if the diff introduces or modifies ANY semantic security surface (auth, permissions, sandbox boundaries, prompts/instructions fed to agents, benchmark/eval fixtures selecting repo refs, workflows, deployment or secret handling) even outside standard security directories.\n\
         - `ui_verification`: `passed` if UI changes have UI/browser verification, `missing` if UI changes lack UI verification, or `na` if no UI changed.\n\
         - `how_to_revert`: concrete, actionable revert instructions for an operator.\n\
         - Reserve `overall_risk = \"low\"` strictly for small, well-verified, easily reversible changes avoiding security surfaces.",
        repo = profile.repository,
        title = run.title,
        instructions = run.instructions,
        branch = profile.branch,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ui_path_detection_matches_default_globs() {
        let patterns = MergeRiskGateConfig::default().ui_path_patterns;
        assert!(paths_touch_ui(&["web/src/App.tsx".into()], &patterns));
        assert!(paths_touch_ui(&["plugin/src/card.ts".into()], &patterns));
        assert!(!paths_touch_ui(
            &["crates/order-up-core/src/risk_gate.rs".into()],
            &patterns
        ));
    }

    #[test]
    fn enforced_decision_fails_closed_on_pending_failed_and_tightened_policy() {
        let cfg = MergeRiskGateConfig {
            mode: RiskGateMode::Enforce,
            ..Default::default()
        };
        let mut row = MergeRiskAssessmentRow {
            id: 1,
            run_id: "r1".into(),
            attempt: 1,
            target_id: "demo".into(),
            pr_number: 1,
            pr_url: "https://github.com/acme/demo/pull/1".into(),
            head: "abc".into(),
            mode: RiskGateMode::Enforce,
            status: RiskGateAssessmentStatus::Pending,
            eligible: false,
            overall_risk: None,
            effective_risk: None,
            provider: "anthropic".into(),
            model: "sonnet".into(),
            session_id: "s1".into(),
            assessment_json: None,
            decision_reason: String::new(),
            pr_comment_posted: false,
            created: "2026-12-27T00:00:00+00:00".into(),
            updated: "2026-12-27T00:00:00+00:00".into(),
        };

        assert!(matches!(
            decide_enforced_from_row(&row, &cfg, false, false),
            RiskGateDecision::HumanMergeRequired { .. }
        ));

        row.status = RiskGateAssessmentStatus::Failed;
        row.decision_reason = "Auto-merge skipped [risk_gate]: timeout.".into();
        assert!(matches!(
            decide_enforced_from_row(&row, &cfg, false, false),
            RiskGateDecision::HumanMergeRequired { ref reason } if reason.contains("timeout")
        ));

        // Stored as eligible under max_auto_merge_risk = medium, then policy tightened to low:
        // live re-evaluation must fail closed!
        let medium = parse_risk_gate_assessment(&serde_json::json!({
            "overall_risk": "medium",
            "summary": "Medium risk refactor.",
            "impact": { "rating": "medium", "rationale": "Touches shared router." },
            "verification": { "rating": "decent", "rationale": "Unit tests pass." },
            "alignment": { "rating": "good", "rationale": "Matches request." },
            "error_detection": { "rating": "adequate", "rationale": "Errors logged." },
            "rollback_cost": { "rating": "low", "rationale": "Single commit." },
            "security_surface_touched": false,
            "security_surface_reason": null,
            "security_surface_paths": [],
            "ui_verification": "na",
            "how_to_revert": "Revert commit."
        }))
        .unwrap();
        row.status = RiskGateAssessmentStatus::Completed;
        row.eligible = true;
        row.assessment_json = Some(serde_json::to_string(&medium).unwrap());
        assert!(matches!(
            decide_enforced_from_row(&row, &cfg, false, false),
            RiskGateDecision::HumanMergeRequired { ref reason } if reason.contains("exceeds auto-merge limit")
        ));
    }
}
