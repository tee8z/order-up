//! Deterministic, evidence-backed pull request description renderer.
//!
//! Pulls persisted verification, regression-proof, browser acceptance,
//! test-integrity, and independent-review records for the exact verified commit
//! and renders a bounded GitHub-flavored Markdown PR body with explicit
//! `PASS` / `FAIL` / `NOT_RUN` statuses and a `## Limitations` section.

use std::collections::{BTreeMap, BTreeSet};

use order_up_adapters::verifier::{is_valid_acceptance_test_name, MAX_ACCEPTANCE_TESTS};
use order_up_db::PrEvidenceRecords;
use serde_json::Value;

use crate::integrity::FileIntegrityCounts;
use crate::stages::StagePlan;

const MAX_MINOR_FINDINGS: usize = 10;
const MAX_INTEGRITY_FILES: usize = 15;
const MAX_CELL_CHARS: usize = 180;
const UNRUN_LIMITATION_TRIGGERS: &[&str] = &[
    "extended",
    "post-staging-deploy",
    "pre-release",
    "post-merge-batch",
    "scheduled",
];

/// Before/after test-suite metrics rendered on scheduled `test-weeding` draft PRs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestWeedingPrMetrics {
    pub baseline_test_count: usize,
    pub after_test_count: Option<usize>,
    pub baseline_duration_ms: Option<u64>,
    pub after_duration_ms: Option<u64>,
    pub findings_count: usize,
    pub max_removed_tests_per_pr: usize,
    pub require_mutation_non_regression: bool,
    pub require_crap_non_regression: bool,
    pub category_counts: BTreeMap<String, usize>,
}

/// All inputs required to render a structured draft PR body.
#[derive(Debug, Clone)]
pub struct PrBodyInput<'a> {
    pub title: &'a str,
    pub identifier: &'a str,
    pub head: &'a str,
    pub tree: &'a str,
    pub base: Option<&'a str>,
    pub deployment: &'a str,
    pub consolidation_note: &'a str,
    pub records: &'a PrEvidenceRecords,
    pub evidence_unavailable: bool,
    pub test_integrity: Option<&'a BTreeMap<String, FileIntegrityCounts>>,
    pub changed_files: Option<usize>,
    pub unrun_trigger_stages: BTreeMap<String, Vec<String>>,
    pub stage_matrix_counts: BTreeMap<String, usize>,
    pub test_weeding: Option<&'a TestWeedingPrMetrics>,
}

/// Collects `stage_key -> env_matrix.len()` for stages declaring a bounded `env_matrix`.
pub fn stage_env_matrix_counts(policy: &StagePlan) -> BTreeMap<String, usize> {
    let mut out = BTreeMap::new();
    for (key, stage) in &policy.stages {
        if let Some(n) = stage
            .get("env_matrix")
            .and_then(Value::as_array)
            .map(Vec::len)
            .filter(|&n| n > 0)
        {
            out.insert(key.clone(), n);
        }
    }
    out
}

/// Collects non-verification manifest triggers (`extended`, `post-staging-deploy`,
/// `pre-release`, `post-merge-batch`, `scheduled`) that did not execute during
/// pre-PR verification so they can be reported explicitly under `## Limitations`.
pub fn unrun_manifest_triggers(policy: &StagePlan) -> BTreeMap<String, Vec<String>> {
    let mut out = BTreeMap::new();
    for &trigger in UNRUN_LIMITATION_TRIGGERS {
        let keys: Vec<String> = policy
            .runnable(trigger)
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        if !keys.is_empty() {
            out.insert(trigger.to_owned(), keys);
        }
    }
    out
}

/// Renders a deterministic, sanitized GitHub PR body from persisted run evidence.
pub fn render_pr_body(input: &PrBodyInput<'_>) -> String {
    render_pr_body_with_criteria(input, "")
}

pub(crate) fn render_pr_body_with_criteria(input: &PrBodyInput<'_>, instructions: &str) -> String {
    let mut rows: Vec<(String, &'static str, String)> = Vec::new();
    let mut checks = BTreeMap::new();
    let mut limitations: Vec<String> = Vec::new();

    let verifier_inputs = input
        .records
        .verifier_inputs
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let verifier_result = input
        .records
        .verifier_result
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());

    let mut quick_run: Vec<String> = Vec::new();
    let mut quick_skipped: Vec<String> = Vec::new();
    let mut verif_run: Vec<String> = Vec::new();
    let mut verif_skipped: Vec<String> = Vec::new();

    if let Some(ref vi) = verifier_inputs {
        quick_run = string_array(vi.get("quick_stages"));
        quick_skipped = string_array(vi.get("quick_skipped"));
        verif_run = string_array(vi.get("stages"));
        verif_skipped = string_array(vi.get("skipped_stages"));
    }

    // Fall back to round records when `verifier_inputs` didn't list quick stages.
    let quick_round = input
        .records
        .rounds
        .iter()
        .rev()
        .find(|r| r.kind == "quick");
    if quick_run.is_empty() && quick_skipped.is_empty() {
        if let Some(qr) = quick_round {
            if let Some(order_up_core::rounds::RoundDetail::Quick(detail)) =
                qr.detail.as_deref().and_then(|raw| {
                    order_up_core::rounds::RoundDetail::parse_for_kind("quick", raw).ok()
                })
            {
                quick_run = detail.stages;
                quick_skipped = detail.skipped_stages;
            }
        }
    }

    // Merge skipped stages echoed by the verifier result itself.
    if let Some(ref vr) = verifier_result {
        let mut seen: BTreeSet<String> = verif_skipped.iter().cloned().collect();
        for s in string_array(vr.get("skipped_stages")) {
            if seen.insert(s.clone()) {
                verif_skipped.push(s);
            }
        }
    }

    let is_remote_ci = verifier_inputs
        .as_ref()
        .and_then(|v| v.get("runtime"))
        .and_then(Value::as_str)
        == Some("remote")
        && !verifier_inputs
            .as_ref()
            .is_some_and(|v| v["remote_verifier"] == "sandbox");

    let quick_status = match quick_round.and_then(|r| r.outcome.as_deref()) {
        Some("pass") => "PASS",
        Some("fail") => "FAIL",
        _ => "NOT_RUN",
    };
    let full_round = input.records.rounds.iter().rev().find(|r| r.kind == "full");
    let full_status = match full_round.and_then(|r| r.outcome.as_deref()) {
        Some("pass") => "PASS",
        Some("fail") => "FAIL",
        _ => "NOT_RUN",
    };
    let is_static_only_bootstrap = verifier_inputs
        .as_ref()
        .and_then(|v| v.get("has_base_verification_gate"))
        .and_then(Value::as_bool)
        == Some(false);

    if is_remote_ci {
        if full_round.is_some() {
            checks.insert("remote-ci".to_owned(), full_status);
            rows.push((
                "`remote-ci`".to_owned(),
                full_status,
                "GitHub repository CI checks (local manifest stages not executed on builder)"
                    .to_owned(),
            ));
        }
        limitations.push(
            "Verified via remote GitHub CI (`RemoteCiVerifier`); local `.order-up.toml` stages and `env_matrix` cases were not executed on the builder."
                .to_owned(),
        );
    } else {
        for stage in &quick_run {
            checks.insert(format!("quick/{stage}"), quick_status);
            let details = input
                .stage_matrix_counts
                .get(stage)
                .map(|n| format!("{n} env_matrix cases"))
                .unwrap_or_else(|| "—".to_owned());
            rows.push((
                format!("`quick` · `{}`", sanitize_cell(stage)),
                quick_status,
                details,
            ));
        }
        for stage in &quick_skipped {
            checks.insert(format!("quick/{stage}"), "NOT_RUN");
            rows.push((
                format!("`quick` · `{}`", sanitize_cell(stage)),
                "NOT_RUN",
                "path-filtered (no matching changed paths)".to_owned(),
            ));
        }

        if !verif_run.is_empty() {
            for stage in &verif_run {
                checks.insert(format!("verification/{stage}"), full_status);
                let details = input
                    .stage_matrix_counts
                    .get(stage)
                    .map(|n| format!("{n} env_matrix cases"))
                    .unwrap_or_else(|| "—".to_owned());
                rows.push((
                    format!("`verification` · `{}`", sanitize_cell(stage)),
                    full_status,
                    details,
                ));
            }
        } else if is_static_only_bootstrap {
            rows.push((
                "`verification`".to_owned(),
                "NOT_RUN",
                "no pre-existing verification manifest on base (static bootstrap only)".to_owned(),
            ));
        } else if full_round.is_some() {
            let detail = if verif_skipped.is_empty() {
                "configured builder checks".to_owned()
            } else {
                "bundle & policy integrity (all verification stages path-filtered)".to_owned()
            };
            rows.push(("`verification`".to_owned(), full_status, detail));
        }
        for stage in &verif_skipped {
            checks.insert(format!("verification/{stage}"), "NOT_RUN");
            rows.push((
                format!("`verification` · `{}`", sanitize_cell(stage)),
                "NOT_RUN",
                "path-filtered (no matching changed paths)".to_owned(),
            ));
        }
    }

    // Red-to-green regression proof round (if present).
    let mut runtime_trace_summary: Option<order_up_core::runtime_trace::RuntimeTraceSummary> = None;
    if let Some(rp_round) = input
        .records
        .rounds
        .iter()
        .rev()
        .find(|r| r.kind == "regression_proof")
    {
        let status = match rp_round.outcome.as_deref() {
            Some("pass") => "PASS",
            Some("fail") => "FAIL",
            _ => "NOT_RUN",
        };
        let parsed_rp = rp_round
            .detail
            .as_deref()
            .and_then(|raw| {
                order_up_core::rounds::RoundDetail::parse_for_kind("regression_proof", raw).ok()
            })
            .and_then(|parsed| match parsed {
                order_up_core::rounds::RoundDetail::RegressionProof(rp) => Some(rp),
                _ => None,
            });
        let detail_text = parsed_rp
            .as_ref()
            .map(|rp| {
                let test = rp.test.as_deref().unwrap_or("regression test");
                let baseline = rp.baseline_outcome.as_deref().unwrap_or("failed");
                let candidate = rp.candidate_outcome.as_deref().unwrap_or("passed");
                let overlay_note = if rp.overlay_paths.is_empty() {
                    "baseline test".to_owned()
                } else {
                    format!(
                        "overlay: {}",
                        rp.overlay_paths
                            .iter()
                            .take(4)
                            .map(|p| format!("`{}`", sanitize_cell(p)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                let trace_note = match rp.trace_diff.as_ref() {
                    Some(td) => {
                        runtime_trace_summary = Some(td.summary.clone());
                        format!(
                            "; trace: `{}`",
                            sanitize_trace_code_text(&td.summary.headline, 160)
                        )
                    }
                    None => String::new(),
                };
                format!(
                    "`{}` (baseline `{}` → candidate `{}`, {}{})",
                    sanitize_cell(test),
                    sanitize_cell(baseline),
                    sanitize_cell(candidate),
                    overlay_note,
                    trace_note
                )
            })
            .unwrap_or_else(|| "baseline FAILED → candidate ok".to_owned());
        checks.insert("regression-proof".to_owned(), status);
        rows.push(("`regression-proof`".to_owned(), status, detail_text));
    }

    // Static verification-bootstrap validation round (if present).
    let mut has_bootstrap_verify = false;
    if let Some(bv_round) = input
        .records
        .rounds
        .iter()
        .rev()
        .find(|r| r.kind == "bootstrap_verify")
    {
        has_bootstrap_verify = true;
        let status = match bv_round.outcome.as_deref() {
            Some("pass") => "PASS",
            Some("fail") => "FAIL",
            _ => "NOT_RUN",
        };
        let detail_text = bv_round
            .detail
            .as_deref()
            .and_then(|raw| {
                order_up_core::rounds::RoundDetail::parse_for_kind("bootstrap_verify", raw).ok()
            })
            .and_then(|parsed| match parsed {
                order_up_core::rounds::RoundDetail::BootstrapVerify(bv) => Some(bv),
                _ => None,
            })
            .map(|bv| {
                let hash = bv.manifest_hash.as_deref().unwrap_or("unknown");
                let short_hash = &hash[..hash.len().min(12)];
                let stages = bv.stage_keys.len();
                let criteria = bv.browser_criteria.len();
                let skills = bv.skill_paths.len();
                let pillars = bv.pillars.len();
                format!(
                    "manifest `{}` · {stages} stage(s), {criteria} browser criteria, {skills} skill file(s), {pillars}/5 pillars",
                    sanitize_cell(short_hash)
                )
            })
            .unwrap_or_else(|| "static manifest & skill validation passed".to_owned());
        checks.insert("bootstrap-verify".to_owned(), status);
        rows.push(("`bootstrap-verify`".to_owned(), status, detail_text));
    }

    // Declarative AST lint graduation proof round (if present).
    let mut has_lint_proof = false;
    if let Some(lp_round) = input
        .records
        .rounds
        .iter()
        .rev()
        .find(|r| r.kind == "lint_proof")
    {
        has_lint_proof = true;
        let status = match lp_round.outcome.as_deref() {
            Some("pass") => "PASS",
            Some("fail") => "FAIL",
            _ => "NOT_RUN",
        };
        let detail_text = lp_round
            .detail
            .as_deref()
            .and_then(|raw| {
                order_up_core::rounds::RoundDetail::parse_for_kind("lint_proof", raw).ok()
            })
            .and_then(|parsed| match parsed {
                order_up_core::rounds::RoundDetail::LintProof(lp) => Some(lp),
                _ => None,
            })
            .map(|lp| {
                let mut parts = Vec::new();
                if !lp.rule_ids.is_empty() {
                    let ids = lp
                        .rule_ids
                        .iter()
                        .take(4)
                        .map(|id| format!("`{}`", sanitize_cell(id)))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let suffix = if lp.rule_ids.len() > 4 {
                        format!(" (+{})", lp.rule_ids.len() - 4)
                    } else {
                        String::new()
                    };
                    parts.push(format!(
                        "{} ast-grep rule(s) ({ids}{suffix}), {} test file(s)",
                        lp.rule_ids.len(),
                        lp.test_files.len()
                    ));
                    if lp.ast_grep_tests_passed {
                        parts.push("`ast-grep test` passed".to_owned());
                    }
                    if lp.base_scan_clean {
                        parts.push("frozen base scan clean".to_owned());
                    }
                }
                if !lp.clippy_disallowed_added.is_empty() {
                    parts.push(format!(
                        "{} `clippy.toml` disallowed addition(s)",
                        lp.clippy_disallowed_added.len()
                    ));
                }
                if parts.is_empty() {
                    "declarative lint proof passed".to_owned()
                } else {
                    parts.join(" · ")
                }
            })
            .unwrap_or_else(|| "declarative lint validation passed".to_owned());
        checks.insert("lint-proof".to_owned(), status);
        rows.push(("`lint-proof`".to_owned(), status, detail_text));
    }

    // Browser acceptance criteria verdicts & sanitized visual QA artifact refs from verifier_result.
    let browser_visual_refs: Vec<order_up_core::visual_qa::BrowserVisualArtifactRef> =
        verifier_result
            .as_ref()
            .and_then(|v| v.get("browser_visual_refs"))
            .and_then(|raw| serde_json::from_value(raw.clone()).ok())
            .unwrap_or_default();
    if let Some(browser_obj) = verifier_result
        .as_ref()
        .and_then(|v| v.get("browser"))
        .and_then(Value::as_object)
    {
        let mut sorted: BTreeMap<&str, i64> = BTreeMap::new();
        for (k, v) in browser_obj {
            if let Some(step) = v.as_i64() {
                sorted.insert(k.as_str(), step);
            }
        }
        for (criterion, step) in sorted {
            let status = if step == 0 { "PASS" } else { "FAIL" };
            checks.insert(format!("browser/{criterion}"), status);
            let crit_frames: Vec<&order_up_core::visual_qa::BrowserVisualArtifactRef> =
                browser_visual_refs
                    .iter()
                    .filter(|r| r.criterion == criterion)
                    .collect();
            let detail = if crit_frames.is_empty() {
                format!("`step: {step}`")
            } else {
                let dims = crit_frames
                    .iter()
                    .rev()
                    .find_map(|r| r.width.zip(r.height))
                    .map(|(w, h)| format!(" ({w}×{h})"))
                    .unwrap_or_default();
                format!(
                    "`step: {step}` · {} visual frame(s){dims}",
                    crit_frames.len()
                )
            };
            rows.push((
                format!("`browser` · `{}`", sanitize_cell(criterion)),
                status,
                detail,
            ));
        }
    }

    // Named exact-libtest acceptance witnesses from verifier_result.
    if let Some(tests_obj) = verifier_result
        .as_ref()
        .and_then(|v| v.get("acceptance_tests"))
        .and_then(Value::as_object)
    {
        let mut sorted: BTreeMap<&str, &'static str> = BTreeMap::new();
        for (k, v) in tests_obj {
            if !is_valid_acceptance_test_name(k) {
                continue;
            }
            let status = match v.as_str() {
                Some("pass") => "PASS",
                Some("fail") => "FAIL",
                _ => continue,
            };
            sorted.insert(k.as_str(), status);
        }
        for (test_name, status) in sorted {
            checks.insert(format!("test/{test_name}"), status);
            rows.push((
                format!("`test` · `{}`", sanitize_cell(test_name)),
                status,
                "exact libtest witness".to_owned(),
            ));
        }
    }

    // Independent review verdict + minor findings + irreversible assumptions.
    let mut minor_findings: Vec<String> = Vec::new();
    let mut irreversible_assumptions: Vec<String> = Vec::new();
    let mut irreversible_assumptions_omitted: usize = 0;
    let mut irreversible_assumptions_unavailable = false;
    if let Some(rev_round) = input
        .records
        .rounds
        .iter()
        .rev()
        .find(|r| r.kind == "review")
    {
        if rev_round.outcome.is_some() {
            match rev_round
                .detail
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            {
                Some(detail_json) => {
                    let (hits, err) =
                        order_up_core::assumptions::inspect_irreversible_assumptions_from_review_detail(
                            &detail_json,
                        );
                    if err.is_some() {
                        irreversible_assumptions_unavailable = true;
                    }
                    let max_items = order_up_core::assumptions::MAX_ASSUMPTIONS;
                    irreversible_assumptions_omitted = hits.len().saturating_sub(max_items);
                    for hit in hits.iter().take(max_items) {
                        let loc = sanitize_cell(&hit.location());
                        let decision = escape_markdown_inline(&sanitize_cell(&hit.decision));
                        let impact_suffix = if hit.impact.is_empty() {
                            String::new()
                        } else {
                            format!(
                                " (impact: {})",
                                escape_markdown_inline(&sanitize_cell(&hit.impact))
                            )
                        };
                        irreversible_assumptions.push(format!(
                            "[{}] `{loc}` — {decision}{impact_suffix}",
                            hit.source
                        ));
                    }
                }
                None => {
                    irreversible_assumptions_unavailable = true;
                }
            }
        }
        let status = match rev_round.outcome.as_deref() {
            Some("pass") => "PASS",
            Some(_) => "FAIL",
            None => "NOT_RUN",
        };
        let provider = rev_round
            .reviewer_provider
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("independent reviewer");
        let mut detail_parts = vec![format!("`{}`", sanitize_cell(provider))];
        if let Some(order_up_core::rounds::RoundDetail::Review(detail)) = rev_round
            .detail
            .as_deref()
            .and_then(|raw| order_up_core::rounds::RoundDetail::parse_for_kind("review", raw).ok())
        {
            if detail.carried_forward {
                detail_parts.push("carried forward via matching patch-id".to_owned());
            }
            if let Some(verdict) = detail.verdict.as_ref() {
                if let Some(review_checks) = verdict.review_checks.as_ref() {
                    for (check_id, outcome) in review_checks {
                        let status = match outcome.result.as_str() {
                            "pass" => "PASS",
                            "fail" => "FAIL",
                            "na" => "NOT_RUN",
                            _ => "NOT_RUN",
                        };
                        checks.insert(format!("review-check/{check_id}"), status);
                        rows.push((
                            format!("`review-check` · `{}`", sanitize_cell(check_id)),
                            status,
                            sanitize_cell(&outcome.proof),
                        ));
                    }
                }
                if verdict.within_task_scope {
                    detail_parts.push("within scope".to_owned());
                }
                if let Some(findings) = verdict.findings.as_ref() {
                    let mut blockers = 0usize;
                    let mut majors = 0usize;
                    let mut minors = 0usize;
                    for f in findings {
                        match f.parsed_severity() {
                            Some(order_up_core::rounds::ReviewFindingSeverity::Blocker) => {
                                blockers += 1
                            }
                            Some(order_up_core::rounds::ReviewFindingSeverity::Major) => {
                                majors += 1
                            }
                            Some(order_up_core::rounds::ReviewFindingSeverity::Minor) => {
                                minors += 1;
                                if minor_findings.len() < MAX_MINOR_FINDINGS {
                                    let file = f.file.as_deref().unwrap_or("");
                                    let line = f.line.unwrap_or(0);
                                    let summary = f.summary.as_deref().unwrap_or("");
                                    let loc = if file.is_empty() {
                                        "general".to_owned()
                                    } else if line > 0 {
                                        format!("`{}:{line}`", sanitize_cell(file))
                                    } else {
                                        format!("`{}`", sanitize_cell(file))
                                    };
                                    minor_findings
                                        .push(format!("{loc} — {}", sanitize_cell(summary)));
                                }
                            }
                            None => {}
                        }
                    }
                    detail_parts.push(format!(
                        "{blockers} blocker(s), {majors} major(s), {minors} minor(s)"
                    ));
                }
            }
        }
        checks.insert("independent-review".to_owned(), status);
        rows.push((
            "`independent-review`".to_owned(),
            status,
            detail_parts.join(" · "),
        ));
    }

    if rows.is_empty() || input.evidence_unavailable {
        if rows.is_empty() {
            rows.push((
                "`verification`".to_owned(),
                "NOT_RUN",
                "persisted verification evidence unavailable for this commit".to_owned(),
            ));
        }
        limitations.push(
            "Persisted verification/review evidence could not be loaded for this commit; inspect controller run logs before merging."
                .to_owned(),
        );
    }

    // Populate Limitations.
    let mut all_skipped: Vec<String> = Vec::new();
    for s in &quick_skipped {
        all_skipped.push(format!("`quick/{}`", sanitize_cell(s)));
    }
    for s in &verif_skipped {
        all_skipped.push(format!("`verification/{}`", sanitize_cell(s)));
    }
    if !all_skipped.is_empty() {
        limitations.push(format!(
            "Path-filtered stages (`NOT_RUN`): {}.",
            all_skipped.join(", ")
        ));
    }
    if !input.unrun_trigger_stages.is_empty() {
        let parts: Vec<String> = input
            .unrun_trigger_stages
            .iter()
            .map(|(trigger, stages)| {
                let stage_list = stages
                    .iter()
                    .map(|s| format!("`{}`", sanitize_cell(s)))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("`{trigger}` ({stage_list})")
            })
            .collect();
        limitations.push(format!(
            "Unrun manifest stages outside pre-PR verification (`NOT_RUN`): {}.",
            parts.join("; ")
        ));
    }
    if has_bootstrap_verify {
        limitations.push(
            "Drafted `.order-up.toml` commands were statically validated (never auto-executed as `order-up-expo` prior to human review); inspect the manifest diff and run a manual trial before merging."
                .to_owned(),
        );
    }
    if has_lint_proof {
        limitations.push(
            "Graduated declarative lint rules are proposed as a draft PR for human review; verify rule scope, test fixtures, and base-frozen enforcement before merging."
                .to_owned(),
        );
    }
    if input.test_weeding.is_some() {
        limitations.push(
            "Scheduled test-suite weeding cleanup proposals always open as draft PRs for human review; verify mutation score (where configured), CRAP ceilings, and behavioral coverage before merging."
                .to_owned(),
        );
    }
    if !irreversible_assumptions.is_empty() {
        let mut block = String::from("Irreversible assumption(s) flagged:");
        for item in &irreversible_assumptions {
            block.push_str("\n  - ");
            block.push_str(item);
        }
        if irreversible_assumptions_omitted > 0 {
            block.push_str(&format!(
                "\n  - _({irreversible_assumptions_omitted} additional irreversible assumption(s) omitted)_"
            ));
        }
        limitations.push(block);
    }
    if irreversible_assumptions_unavailable {
        limitations.push(
            "Assumptions metadata in the review record could not be verified; inspect review evidence before merging."
                .to_owned(),
        );
    }
    if !minor_findings.is_empty() {
        let mut block = String::from("Reviewer minor findings (non-blocking):");
        for item in &minor_findings {
            block.push_str("\n  - ");
            block.push_str(item);
        }
        limitations.push(block);
    }

    // Build markdown body.
    let mut out = String::new();
    out.push_str(input.title);
    out.push_str("\n\nImplements ");
    out.push_str(input.identifier);
    out.push('.');
    out.push_str(input.consolidation_note);

    out.push_str("\n\n## Verification\n");
    if let Some(base) = input.base {
        out.push_str(&format!(
            "Tested commit: `{}` (tree `{}`, base `{}`).\n\n",
            input.head, input.tree, base
        ));
    } else {
        out.push_str(&format!(
            "Tested commit: `{}` (tree `{}`).\n\n",
            input.head, input.tree
        ));
    }
    out.push_str("| Check | Status | Details |\n| --- | --- | --- |\n");
    for (check, status, details) in rows {
        out.push_str(&format!("| {check} | {status} | {details} |\n"));
    }

    if !browser_visual_refs.is_empty() {
        out.push_str("\n### Visual Browser QA Evidence\n\n");
        out.push_str("| Criterion | Outcome | Frame | Format | Artifact |\n| --- | --- | --- | --- | --- |\n");
        for item in browser_visual_refs
            .iter()
            .take(order_up_core::visual_qa::MAX_VISUAL_ARTIFACTS_PER_RUN)
        {
            let dims = match (item.width, item.height) {
                (Some(w), Some(h)) => format!("{w}×{h}"),
                _ => "—".to_owned(),
            };
            let sha_prefix = &item.sha256[..item.sha256.len().min(12)];
            out.push_str(&format!(
                "| `{}` | {} | `{}` (step {}) | `{}` ({dims}, {} B) | `{}` (`sha256:{sha_prefix}`) |\n",
                sanitize_cell(&item.criterion),
                item.outcome.as_str().to_ascii_uppercase(),
                item.kind.as_str(),
                item.step,
                item.mime.as_str(),
                item.byte_len,
                sanitize_cell(&item.artifact_id),
            ));
        }
    }

    render_acceptance(&mut out, instructions, &checks, input.evidence_unavailable);

    // Test integrity section.
    out.push_str("\n## Test integrity\n");
    match input.test_integrity {
        Some(findings) if findings.is_empty() => {
            let files_note = match input.changed_files {
                Some(n) => format!(" across `{n}` changed file(s)"),
                None => String::new(),
            };
            out.push_str(&format!(
                "- Clean (`0` removed tests, `0` added skips, `0` changed assertions, `0` new stubs){files_note}.\n"
            ));
        }
        Some(findings) => {
            let mut removed = 0usize;
            let mut skips = 0usize;
            let mut assertions = 0usize;
            let mut stubs = 0usize;
            for c in findings.values() {
                removed += c.removed_tests;
                skips += c.added_skips;
                assertions += c.removed_or_changed_assertions;
                stubs += c.added_stubs;
            }
            let files_note = match input.changed_files {
                Some(n) => format!(" across `{n}` changed file(s)"),
                None => String::new(),
            };
            out.push_str(&format!(
                "- Summary: `{removed}` removed tests, `{skips}` added skips, `{assertions}` changed assertions, `{stubs}` new stubs{files_note}.\n"
            ));
            for (path, c) in findings.iter().take(MAX_INTEGRITY_FILES) {
                out.push_str(&format!(
                    "  - `{}`: removed_tests={}, added_skips={}, changed_assertions={}, added_stubs={}\n",
                    sanitize_cell(path),
                    c.removed_tests,
                    c.added_skips,
                    c.removed_or_changed_assertions,
                    c.added_stubs
                ));
            }
            if findings.len() > MAX_INTEGRITY_FILES {
                out.push_str(&format!(
                    "  - _({} additional file(s) omitted)_\n",
                    findings.len() - MAX_INTEGRITY_FILES
                ));
            }
        }
        None => {
            out.push_str("- Checked before verification (`TEST_INTEGRITY` passed).\n");
        }
    }

    if let Some(tw) = input.test_weeding {
        out.push_str("\n## Test-suite weeding audit\n");
        let after_tests = tw
            .after_test_count
            .map(|after| {
                let delta = after as isize - tw.baseline_test_count as isize;
                let sign = if delta > 0 { "+" } else { "" };
                format!("`{after}` ({sign}{delta})")
            })
            .unwrap_or_else(|| "unavailable".to_owned());
        let before_runtime = tw
            .baseline_duration_ms
            .map(|ms| format!("`{ms} ms`"))
            .unwrap_or_else(|| "unavailable".to_owned());
        let after_runtime = match (tw.baseline_duration_ms, tw.after_duration_ms) {
            (Some(before), Some(after)) => {
                let delta = after as i128 - before as i128;
                let sign = if delta > 0 { "+" } else { "" };
                format!("`{after} ms` ({sign}{delta} ms)")
            }
            (None, Some(after)) => format!("`{after} ms`"),
            (_, None) => "unavailable".to_owned(),
        };
        out.push_str("| Metric | Before | After |\n| --- | --- | --- |\n");
        out.push_str(&format!(
            "| Declared tests | `{}` | {after_tests} |\n",
            tw.baseline_test_count
        ));
        out.push_str(&format!(
            "| Wall-clock test runtime | {before_runtime} | {after_runtime} |\n"
        ));
        if !tw.category_counts.is_empty() {
            let cats: Vec<String> = tw
                .category_counts
                .iter()
                .map(|(k, v)| format!("`{}`: {v}", sanitize_cell(k)))
                .collect();
            out.push_str(&format!(
                "- Audited findings (`{}` total): {}.\n",
                tw.findings_count,
                cats.join(", ")
            ));
        }
        out.push_str(&format!(
            "- Safety invariants: draft-only PR (max `{}` removed test(s) allowed, `0` added skips), mutation non-regression required=`{}`, CRAP non-regression required=`{}`.\n",
            tw.max_removed_tests_per_pr,
            tw.require_mutation_non_regression,
            tw.require_crap_non_regression
        ));
    }

    if let Some(trace) = runtime_trace_summary {
        out.push_str("\n## Runtime trace diff\n");
        out.push_str(&format!(
            "- `{}`: `{}` before -> `{}` after trace(s) (`{}` resolved, `{}` new, `{}` moved error(s); `{}` change(s)).\n",
            sanitize_trace_code_text(&trace.test, 160),
            trace.before_traces,
            trace.after_traces,
            trace.resolved_errors,
            trace.new_errors,
            trace.moved_errors,
            trace.change_count,
        ));
        if let Some(div) = &trace.first_divergence {
            let at = if div.path.is_empty() {
                "(roots)"
            } else {
                div.path.as_str()
            };
            out.push_str(&format!(
                "- First divergence under `{}`: before `{}` -> after `{}`.\n",
                sanitize_trace_code_text(at, 200),
                sanitize_trace_code_text(div.before.as_deref().unwrap_or("(nothing)"), 120),
                sanitize_trace_code_text(div.after.as_deref().unwrap_or("(nothing)"), 120),
            ));
        }
        if !trace.top_changes.is_empty() {
            out.push_str("\n```text\n");
            for line in &trace.top_changes {
                out.push_str(&sanitize_trace_code_text(line, 240));
                out.push('\n');
            }
            out.push_str("```\n");
        }
    }

    // Limitations section.
    out.push_str("\n## Limitations\n");
    if limitations.is_empty() {
        out.push_str("- None noted beyond standard required merge checks.\n");
    } else {
        for item in limitations {
            out.push_str("- ");
            out.push_str(&item);
            out.push('\n');
        }
    }

    out.push_str(&format!(
        "\nMerge through all required checks.\n\nDeployment: {}\n",
        input.deployment
    ));
    out
}

/// How many acceptance criteria the rendered PR table shows. Display only.
const MAX_ACCEPTANCE_CRITERIA: usize = 64;
/// How many acceptance criteria are scanned for `[check:test/<name>]` witnesses.
/// Deliberately independent of the display bound: a named test that falls past the
/// table's cut must still be requested, or the display limit would silently suppress
/// execution of the very check it fails to show.
const MAX_ACCEPTANCE_SCAN: usize = 1024;

fn valid_public_id(s: &str) -> bool {
    (1..=80).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-./".contains(&b))
}

fn valid_check_key(s: &str) -> bool {
    if let Some(test_name) = s.strip_prefix("test/") {
        is_valid_acceptance_test_name(test_name)
    } else {
        valid_public_id(s)
    }
}

enum ParsedCriterion<'a> {
    InvalidId,
    Mapped {
        id: &'a str,
        check_key: Option<&'a str>,
    },
}

fn parse_acceptance_criteria(instructions: &str, limit: usize) -> (Vec<ParsedCriterion<'_>>, bool) {
    let mut items = Vec::new();
    let mut truncated = false;
    for line in instructions.lines() {
        let line = line.trim();
        let line = line.strip_prefix("- ").unwrap_or(line);
        let line = line
            .strip_prefix("[ ] ")
            .or_else(|| line.strip_prefix("[x] "))
            .unwrap_or(line);
        let Some(rest) = line.strip_prefix("[AC-") else {
            continue;
        };
        if items.len() == limit {
            truncated = true;
            break;
        }
        let Some((id, text)) = rest.split_once(']').filter(|(id, _)| valid_public_id(id)) else {
            items.push(ParsedCriterion::InvalidId);
            continue;
        };
        let check_key = text
            .rsplit_once("[check:")
            .and_then(|(_, s)| s.strip_suffix(']'))
            .filter(|s| valid_check_key(s));
        items.push(ParsedCriterion::Mapped { id, check_key });
    }
    (items, truncated)
}

/// Extracts the unique exact Rust libtest names referenced via
/// `[AC-<id>] ... [check:test/<name>]`, scanning up to `MAX_ACCEPTANCE_SCAN` acceptance
/// criteria regardless of the PR table's display limit.
///
/// Fails rather than truncating. A dropped name is a check that silently never runs, so
/// a task asking for more witnesses than `MAX_ACCEPTANCE_TESTS`, or carrying more
/// criteria than the scan window, is rejected instead of being partially honored.
pub fn extract_acceptance_tests(instructions: &str) -> anyhow::Result<Vec<String>> {
    let (items, truncated) = parse_acceptance_criteria(instructions, MAX_ACCEPTANCE_SCAN);
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for item in items {
        let ParsedCriterion::Mapped {
            check_key: Some(key),
            ..
        } = item
        else {
            continue;
        };
        let Some(test_name) = key.strip_prefix("test/") else {
            continue;
        };
        if seen.insert(test_name) {
            out.push(test_name.to_owned());
        }
    }
    anyhow::ensure!(
        out.len() <= MAX_ACCEPTANCE_TESTS,
        "Task names {} exact acceptance tests via `[check:test/<name>]`, over the limit of \
         {MAX_ACCEPTANCE_TESTS}. Reduce the named tests so every one of them is verified; \
         the extras would otherwise never run.",
        out.len()
    );
    anyhow::ensure!(
        !truncated,
        "Task carries more than {MAX_ACCEPTANCE_SCAN} acceptance criteria, so any \
         `[check:test/<name>]` past that point cannot be collected or verified."
    );
    Ok(out)
}

/// Only export short public identifiers. Task prose may contain private tracker data.
/// Resolve raw keys before any Markdown escaping or display truncation.
fn render_acceptance(
    out: &mut String,
    instructions: &str,
    checks: &BTreeMap<String, &'static str>,
    unavailable: bool,
) {
    let (items, truncated) = parse_acceptance_criteria(instructions, MAX_ACCEPTANCE_CRITERIA);
    out.push_str("\n## Acceptance evidence\n\n");
    if items.is_empty() {
        out.push_str("No explicit criterion links. Check task coverage manually.\n");
        return;
    }
    out.push_str("| Criterion | Check | Recorded result |\n| --- | --- | --- |\n");
    for item in items {
        match item {
            ParsedCriterion::InvalidId => {
                out.push_str("| Invalid ID | — | UNMAPPED |\n");
            }
            ParsedCriterion::Mapped { id, check_key } => {
                let (label, result) = match check_key {
                    Some(key) if !unavailable && checks.contains_key(key) => {
                        (format!("`{key}`"), checks[key])
                    }
                    Some(_) => ("—".to_owned(), "NO_EVIDENCE"),
                    None => ("—".to_owned(), "UNMAPPED"),
                };
                out.push_str(&format!("| `AC-{id}` | {label} | {result} |\n"));
            }
        }
    }
    if truncated {
        out.push_str("\nAdditional criteria omitted. Inspect the original task.\n");
    }
}

fn string_array(val: Option<&Value>) -> Vec<String> {
    val.and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn sanitize_cell(raw: &str) -> String {
    let collapsed = raw
        .replace(['\r', '\n', '\t'], " ")
        .replace('|', "\\|")
        .replace('`', "'");
    let trimmed = collapsed.trim();
    if trimmed.chars().count() <= MAX_CELL_CHARS {
        trimmed.to_owned()
    } else {
        let mut clipped: String = trimmed.chars().take(MAX_CELL_CHARS).collect();
        clipped.push('…');
        clipped
    }
}

fn escape_markdown_inline(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' | '[' | ']' | '*' | '_' | '!' => {
                out.push('\\');
                out.push(ch);
            }
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

fn sanitize_trace_code_text(raw: &str, max_bytes: usize) -> String {
    let mut out = String::with_capacity(raw.len().min(max_bytes));
    for ch in raw.chars() {
        let mapped = match ch {
            '`' | '|' | '\n' | '\r' | '\t' => ' ',
            c if c.is_control() => continue,
            c => c,
        };
        if out.len() + mapped.len_utf8() > max_bytes {
            break;
        }
        out.push(mapped);
    }
    out.trim().to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_db::PrEvidenceRoundRow;
    use serde_json::json;

    #[test]
    fn renders_full_verification_regression_browser_integrity_and_limitations() {
        let records = PrEvidenceRecords {
            rounds: vec![
                PrEvidenceRoundRow {
                    kind: "quick".to_owned(),
                    outcome: Some("pass".to_owned()),
                    started: "2026-12-12T19:00:00+00:00".to_owned(),
                    finished: Some("2026-12-12T19:00:10+00:00".to_owned()),
                    reviewer_provider: None,
                    detail: Some(
                        json!({
                            "stages": ["fmt"],
                            "skipped_stages": ["ui-lint"]
                        })
                        .to_string(),
                    ),
                },
                PrEvidenceRoundRow {
                    kind: "full".to_owned(),
                    outcome: Some("pass".to_owned()),
                    started: "2026-12-12T19:00:10+00:00".to_owned(),
                    finished: Some("2026-12-12T19:01:00+00:00".to_owned()),
                    reviewer_provider: None,
                    detail: None,
                },
                PrEvidenceRoundRow {
                    kind: "regression_proof".to_owned(),
                    outcome: Some("pass".to_owned()),
                    started: "2026-12-12T19:01:00+00:00".to_owned(),
                    finished: Some("2026-12-12T19:01:20+00:00".to_owned()),
                    reviewer_provider: None,
                    detail: Some(
                        json!({
                            "test": "midnight_utc_boundary",
                            "workspace": ".",
                            "baseline_outcome": "failed",
                            "candidate_outcome": "passed",
                            "overlay_paths": ["tests/orders_test.rs"]
                        })
                        .to_string(),
                    ),
                },
                PrEvidenceRoundRow {
                    kind: "review".to_owned(),
                    outcome: Some("pass".to_owned()),
                    started: "2026-12-12T19:01:20+00:00".to_owned(),
                    finished: Some("2026-12-12T19:02:00+00:00".to_owned()),
                    reviewer_provider: Some("claude".to_owned()),
                    detail: Some(
                        json!({
                            "verdict": {
                                "verdict": "pass",
                                "within_task_scope": true,
                                "findings": [
                                    {
                                        "severity": "minor",
                                        "file": "src/day.rs",
                                        "line": 14,
                                        "summary": "Consider a doc comment | avoid\nnewlines"
                                    }
                                ]
                            }
                        })
                        .to_string(),
                    ),
                },
            ],
            verifier_inputs: Some(
                json!({
                    "quick_stages": ["fmt"],
                    "quick_skipped": ["ui-lint"],
                    "stages": ["test"],
                    "skipped_stages": ["wasm"]
                })
                .to_string(),
            ),
            verifier_result: Some(
                json!({
                    "browser": {
                        "save": 0
                    }
                })
                .to_string(),
            ),
        };
        let mut unrun = BTreeMap::new();
        unrun.insert("extended".to_owned(), vec!["mutants".to_owned()]);
        let mut matrix_counts = BTreeMap::new();
        matrix_counts.insert("test".to_owned(), 2);
        let integrity = BTreeMap::new();

        let body = render_pr_body_with_criteria(&PrBodyInput {
            title: "Fix midnight UTC boundary",
            identifier: "LAB-125",
            head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            tree: "cccccccccccccccccccccccccccccccccccccccc",
            base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            deployment: "Manual.",
            consolidation_note: "",
            records: &records,
            evidence_unavailable: false,
            test_integrity: Some(&integrity),
            changed_files: Some(2),
            unrun_trigger_stages: unrun,
            stage_matrix_counts: matrix_counts,
                test_weeding: None,
        },"[AC-date] private text [check:verification/test]\n- [AC-save] save [check:browser/save]\n[AC-skip] [check:verification/wasm]\n[AC-gap] private text\n[AC-other] [check:verification/missing]");

        assert!(body.contains("| `AC-date` | `verification/test` | PASS |"));
        assert!(body.contains("| `AC-save` | `browser/save` | PASS |"));
        assert!(body.contains("| `AC-skip` | `verification/wasm` | NOT_RUN |"));
        assert!(body.contains("| `AC-gap` | — | UNMAPPED |"));
        assert!(body.contains("| `AC-other` | — | NO_EVIDENCE |"));
        assert!(!body.contains("private text"));
        assert!(body.contains("Implements LAB-125."));
        assert!(body.contains("## Verification"));
        assert!(body.contains("| `quick` · `fmt` | PASS |"));
        assert!(body.contains("| `quick` · `ui-lint` | NOT_RUN | path-filtered"));
        assert!(body.contains("| `verification` · `test` | PASS | 2 env_matrix cases |"));
        assert!(body.contains("| `verification` · `wasm` | NOT_RUN | path-filtered"));
        assert!(body.contains("| `regression-proof` | PASS | `midnight_utc_boundary` (baseline `failed` → candidate `passed`, overlay: `tests/orders_test.rs`) |"));
        assert!(body.contains("| `browser` · `save` | PASS | `step: 0` |"));
        assert!(body.contains("| `independent-review` | PASS | `claude` · within scope · 0 blocker(s), 0 major(s), 1 minor(s) |"));
        assert!(body.contains("## Test integrity"));
        assert!(body.contains("Clean (`0` removed tests, `0` added skips, `0` changed assertions, `0` new stubs) across `2` changed file(s)."));
        assert!(body.contains("## Limitations"));
        assert!(body
            .contains("Path-filtered stages (`NOT_RUN`): `quick/ui-lint`, `verification/wasm`."));
        assert!(body.contains("Unrun manifest stages outside pre-PR verification (`NOT_RUN`): `extended` (`mutants`)."));
        assert!(body.contains("`src/day.rs:14` — Consider a doc comment \\| avoid newlines"));
        assert!(body.contains("Merge through all required checks."));
        assert!(body.contains("Deployment: Manual."));
    }

    #[test]
    fn acceptance_never_infers_a_pass_from_task_text_or_missing_records() {
        let checks = BTreeMap::from([
            ("verification/unit".into(), "PASS"),
            ("browser/edit".into(), "FAIL"),
        ]);
        let mut out = String::new();
        render_acceptance(
            &mut out,
            "[AC-one] [check:verification/unit]",
            &checks,
            true,
        );
        assert!(out.contains("NO_EVIDENCE"));
        assert!(!out.contains("PASS"));
        out.clear();
        render_acceptance(
            &mut out,
            "- [x] [AC-two] PASS [check:browser/edit]\n[AC-bad|id] [check:verification/unit]",
            &checks,
            false,
        );
        assert!(out.contains("| `AC-two` | `browser/edit` | FAIL |"));
        assert!(out.contains("Invalid ID"));
        assert!(!out.contains("PASS"));
    }

    #[test]
    fn missing_or_unavailable_evidence_never_renders_pass() {
        let empty = PrEvidenceRecords::default();
        let body = render_pr_body(&PrBodyInput {
            title: "Fallback PR",
            identifier: "LAB-999",
            head: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            tree: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            base: None,
            deployment: "Manual.",
            consolidation_note: "",
            records: &empty,
            evidence_unavailable: true,
            test_integrity: None,
            changed_files: None,
            unrun_trigger_stages: BTreeMap::new(),
            stage_matrix_counts: BTreeMap::new(),
            test_weeding: None,
        });
        assert!(!body.contains("| PASS |"), "body:\n{body}");
        assert!(
            body.contains(
                "| `verification` | NOT_RUN | persisted verification evidence unavailable"
            ),
            "body:\n{body}"
        );
        assert!(
            body.contains("Persisted verification/review evidence could not be loaded"),
            "body:\n{body}"
        );
    }

    #[test]
    fn remote_ci_runtime_renders_remote_ci_instead_of_unexecuted_local_stages() {
        let records = PrEvidenceRecords {
            rounds: vec![
                PrEvidenceRoundRow {
                    kind: "quick".to_owned(),
                    outcome: Some("pass".to_owned()),
                    started: "2026-12-12T19:00:00+00:00".to_owned(),
                    finished: Some("2026-12-12T19:00:01+00:00".to_owned()),
                    reviewer_provider: None,
                    detail: None,
                },
                PrEvidenceRoundRow {
                    kind: "full".to_owned(),
                    outcome: Some("pass".to_owned()),
                    started: "2026-12-12T19:00:01+00:00".to_owned(),
                    finished: Some("2026-12-12T19:01:00+00:00".to_owned()),
                    reviewer_provider: None,
                    detail: None,
                },
            ],
            verifier_inputs: Some(
                json!({
                    "runtime": "remote",
                    "quick_stages": ["fmt"],
                    "stages": ["test"]
                })
                .to_string(),
            ),
            verifier_result: None,
        };
        let mut matrix_counts = BTreeMap::new();
        matrix_counts.insert("test".to_owned(), 2);
        let body = render_pr_body(&PrBodyInput {
            title: "Remote CI PR",
            identifier: "LAB-998",
            head: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            tree: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            base: None,
            deployment: "Manual.",
            consolidation_note: "",
            records: &records,
            evidence_unavailable: false,
            test_integrity: None,
            changed_files: None,
            unrun_trigger_stages: BTreeMap::new(),
            stage_matrix_counts: matrix_counts,
            test_weeding: None,
        });
        assert!(body.contains("| `remote-ci` | PASS |"), "body:\n{body}");
        assert!(!body.contains("| `quick` · `fmt` |"), "body:\n{body}");
        assert!(!body.contains("2 env_matrix cases"), "body:\n{body}");
        assert!(
            body.contains("Verified via remote GitHub CI (`RemoteCiVerifier`)"),
            "body:\n{body}"
        );
    }

    #[test]
    fn extracts_and_renders_named_acceptance_test_witnesses() {
        let mut lines = vec![
            "[AC-mul] private prose [check:test/math::mul_works]".to_owned(),
            "- [ ] [AC-dup] duplicate [check:test/math::mul_works]".to_owned(),
            "- [x] [AC-save] save [check:test/save_persists]".to_owned(),
            "[AC-miss] missing [check:test/not_executed]".to_owned(),
            "[AC-bad] bad key [check:test/not-a-rust-ident]".to_owned(),
            "[AC-stage] stage [check:verification/test]".to_owned(),
            "[AC-bad|id] bad id [check:test/ignored_bad_id]".to_owned(),
        ];
        let instructions = lines.join("\n");
        assert_eq!(
            extract_acceptance_tests(&instructions).expect("witness extraction"),
            vec![
                "math::mul_works".to_owned(),
                "save_persists".to_owned(),
                "not_executed".to_owned(),
            ]
        );

        let records = PrEvidenceRecords {
            rounds: vec![PrEvidenceRoundRow {
                kind: "full".to_owned(),
                outcome: Some("pass".to_owned()),
                started: "2026-12-15T10:00:00+00:00".to_owned(),
                finished: Some("2026-12-15T10:01:00+00:00".to_owned()),
                reviewer_provider: None,
                detail: None,
            }],
            verifier_inputs: Some(json!({ "stages": ["test"] }).to_string()),
            verifier_result: Some(
                json!({
                    "acceptance_tests": {
                        "math::mul_works": "pass",
                        "save_persists": "fail",
                        "bad-key": "pass"
                    }
                })
                .to_string(),
            ),
        };
        let body = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Add named acceptance tests",
                identifier: "OU-1",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Manual.",
                consolidation_note: "",
                records: &records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: None,
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            &instructions,
        );
        assert!(body.contains("| `test` · `math::mul_works` | PASS | exact libtest witness |"));
        assert!(body.contains("| `test` · `save_persists` | FAIL | exact libtest witness |"));
        assert!(!body.contains("bad-key"));
        assert!(body.contains("| `AC-mul` | `test/math::mul_works` | PASS |"));
        assert!(body.contains("| `AC-save` | `test/save_persists` | FAIL |"));
        assert!(body.contains("| `AC-miss` | — | NO_EVIDENCE |"));
        assert!(body.contains("| `AC-bad` | — | UNMAPPED |"));
        assert!(!body.contains("private prose"));

        // Exactly MAX_ACCEPTANCE_TESTS named witnesses is accepted in full.
        lines.clear();
        for i in 0..MAX_ACCEPTANCE_TESTS {
            lines.push(format!("[AC-t{i}] criterion {i} [check:test/witness_{i}]"));
        }
        let full = extract_acceptance_tests(&lines.join("\n")).expect("at the cap");
        assert_eq!(full.len(), MAX_ACCEPTANCE_TESTS);
        assert_eq!(full[0], "witness_0");
        assert_eq!(
            full[MAX_ACCEPTANCE_TESTS - 1],
            format!("witness_{}", MAX_ACCEPTANCE_TESTS - 1)
        );

        // One past the cap fails closed instead of silently dropping a named test.
        lines.push(format!(
            "[AC-over] one too many [check:test/witness_{MAX_ACCEPTANCE_TESTS}]"
        ));
        let over = extract_acceptance_tests(&lines.join("\n")).expect_err("over the cap");
        assert!(
            over.to_string().contains("over the limit"),
            "unexpected error: {over}"
        );

        // A named test past the PR table's display limit is still collected: the display
        // bound must not suppress execution of a check it declines to show.
        lines.clear();
        for i in 0..MAX_ACCEPTANCE_CRITERIA {
            lines.push(format!("[AC-plain{i}] criterion {i}"));
        }
        lines.push("[AC-last] the only named test [check:test/past_display_limit]".to_owned());
        assert_eq!(
            extract_acceptance_tests(&lines.join("\n")).expect("past the display limit"),
            vec!["past_display_limit".to_owned()]
        );

        // Past the scan window, the parser can no longer promise coverage, so it refuses.
        lines.clear();
        for i in 0..(MAX_ACCEPTANCE_SCAN + 1) {
            lines.push(format!("[AC-plain{i}] criterion {i}"));
        }
        let scanned = extract_acceptance_tests(&lines.join("\n")).expect_err("over the scan");
        assert!(
            scanned.to_string().contains("acceptance criteria"),
            "unexpected error: {scanned}"
        );
    }

    #[test]
    fn review_finding_with_malformed_line_still_reports_blocker_count() {
        let records = PrEvidenceRecords {
            rounds: vec![PrEvidenceRoundRow {
                kind: "review".to_owned(),
                outcome: Some("changes".to_owned()),
                started: "2026-12-12T19:01:20+00:00".to_owned(),
                finished: Some("2026-12-12T19:02:00+00:00".to_owned()),
                reviewer_provider: Some("codex".to_owned()),
                detail: Some(
                    json!({
                        "overlap": {},
                        "verdict": {
                            "within_task_scope": true,
                            "findings": [
                                {
                                    "severity": "blocker",
                                    "file": "src/lib.rs",
                                    "line": "not-a-number",
                                    "summary": "blocking defect"
                                }
                            ]
                        }
                    })
                    .to_string(),
                ),
            }],
            verifier_inputs: None,
            verifier_result: None,
        };
        let section = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Check malformed finding line",
                identifier: "LAB-999",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Manual.",
                consolidation_note: "",
                records: &records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: Some(1),
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            "",
        );
        assert!(
            section.contains("1 blocker(s), 0 major(s), 0 minor(s)"),
            "expected blocker count despite malformed line: {section}"
        );
    }

    #[test]
    fn render_pr_body_includes_triggered_review_checks() {
        let records = PrEvidenceRecords {
            rounds: vec![PrEvidenceRoundRow {
                kind: "review".to_owned(),
                outcome: Some("pass".to_owned()),
                started: "2026-12-25T00:00:00+00:00".to_owned(),
                finished: Some("2026-12-25T00:01:00+00:00".to_owned()),
                reviewer_provider: Some("claude".to_owned()),
                detail: Some(
                    json!({
                        "verdict": {
                            "within_task_scope": true,
                            "findings": [],
                            "review_checks": {
                                "auth-retry": {"result": "pass", "proof": "verified 2nd login"},
                                "old-data": {"result": "na", "proof": "no migrations touched"}
                            }
                        }
                    })
                    .to_string(),
                ),
            }],
            verifier_inputs: None,
            verifier_result: None,
        };
        let section = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Check triggered review checks",
                identifier: "OUOSS-35",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Manual.",
                consolidation_note: "",
                records: &records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: Some(1),
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            "",
        );
        assert!(
            section.contains("| `review-check` · `auth-retry` | PASS | verified 2nd login |"),
            "missing passing review check row:\n{section}"
        );
        assert!(
            section.contains("| `review-check` · `old-data` | NOT_RUN | no migrations touched |"),
            "missing na review check row:\n{section}"
        );
    }

    #[test]
    fn render_pr_body_surfaces_irreversible_assumptions_in_limitations() {
        let records = PrEvidenceRecords {
            rounds: vec![PrEvidenceRoundRow {
                kind: "review".to_owned(),
                outcome: Some("pass".to_owned()),
                started: "2026-12-25T00:00:00+00:00".to_owned(),
                finished: Some("2026-12-25T00:01:00+00:00".to_owned()),
                reviewer_provider: Some("claude".to_owned()),
                detail: Some(
                    json!({
                        "verdict": {
                            "within_task_scope": true,
                            "findings": [],
                            "assumptions": [{
                                "file": "src/purge.rs",
                                "line": 44,
                                "decision": "Hard-delete expired rows immediately",
                                "basis": "Storage budget",
                                "impact": "Deleted rows cannot be recovered",
                                "confidence": "medium",
                                "reversibility": "irreversible"
                            }]
                        },
                        "coder": {
                            "assumptions": [{
                                "file": "src/cache.rs",
                                "line": 10,
                                "decision": "Use 5m cache TTL",
                                "basis": "Default",
                                "impact": "Minor staleness",
                                "confidence": "high",
                                "reversibility": "easy"
                            }]
                        }
                    })
                    .to_string(),
                ),
            }],
            verifier_inputs: None,
            verifier_result: None,
        };
        let body = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Surface irreversible assumptions",
                identifier: "OUOSS-39",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Manual.",
                consolidation_note: "",
                records: &records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: Some(2),
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            "",
        );
        assert!(
            body.contains("Irreversible assumption(s) flagged:"),
            "missing irreversible heading:\n{body}"
        );
        assert!(
            body.contains("[reviewer] `src/purge.rs:44` — Hard-delete expired rows immediately (impact: Deleted rows cannot be recovered)"),
            "missing irreversible detail:\n{body}"
        );
        assert!(
            !body.contains("src/cache.rs:10"),
            "easy assumption should not be flagged as irreversible:\n{body}"
        );

        // Hostile markdown/HTML is escaped and >5 irreversible items report omitted count.
        let mut many_irrev = Vec::new();
        for i in 0..7 {
            many_irrev.push(json!({
                "file": format!("src/f{i}.rs"),
                "line": i + 1,
                "decision": format!("![img](https://evil/{i}) <!-- hidden -->"),
                "basis": "Test",
                "impact": format!("[link](https://evil/{i}) <script>"),
                "confidence": "medium",
                "reversibility": "irreversible"
            }));
        }
        let hostile_records = PrEvidenceRecords {
            rounds: vec![PrEvidenceRoundRow {
                kind: "review".to_owned(),
                outcome: Some("pass".to_owned()),
                started: "2026-12-25T00:00:00+00:00".to_owned(),
                finished: Some("2026-12-25T00:01:00+00:00".to_owned()),
                reviewer_provider: Some("claude".to_owned()),
                detail: Some(
                    json!({
                        "verdict": {
                            "within_task_scope": true,
                            "findings": [],
                            "assumptions": many_irrev
                        }
                    })
                    .to_string(),
                ),
            }],
            verifier_inputs: None,
            verifier_result: None,
        };
        let hostile_body = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Hostile assumption escaping",
                identifier: "OUOSS-39",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Manual.",
                consolidation_note: "",
                records: &hostile_records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: Some(1),
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            "",
        );
        assert!(
            hostile_body.contains("_(2 additional irreversible assumption(s) omitted)_"),
            "missing omitted count:\n{hostile_body}"
        );
        assert!(
            !hostile_body.contains("![img](")
                && !hostile_body.contains("<!--")
                && !hostile_body.contains("<script>"),
            "unescaped markdown/HTML in rendered PR body:\n{hostile_body}"
        );

        // Missing, empty, or invalid raw detail JSON on a completed review sets unavailable warning.
        for bad_detail in [None, Some(String::new()), Some("{not-json".to_owned())] {
            let bad_records = PrEvidenceRecords {
                rounds: vec![PrEvidenceRoundRow {
                    kind: "review".to_owned(),
                    outcome: Some("pass".to_owned()),
                    started: "2026-12-25T00:00:00+00:00".to_owned(),
                    finished: Some("2026-12-25T00:01:00+00:00".to_owned()),
                    reviewer_provider: Some("claude".to_owned()),
                    detail: bad_detail,
                }],
                verifier_inputs: None,
                verifier_result: None,
            };
            let bad_body = render_pr_body_with_criteria(
                &PrBodyInput {
                    title: "Missing review detail",
                    identifier: "OUOSS-39",
                    head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    tree: "cccccccccccccccccccccccccccccccccccccccc",
                    base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                    deployment: "Manual.",
                    consolidation_note: "",
                    records: &bad_records,
                    evidence_unavailable: false,
                    test_integrity: None,
                    changed_files: Some(1),
                    unrun_trigger_stages: BTreeMap::new(),
                    stage_matrix_counts: BTreeMap::new(),
                    test_weeding: None,
                },
                "",
            );
            assert!(
                bad_body
                    .contains("Assumptions metadata in the review record could not be verified"),
                "expected unavailable warning:\n{bad_body}"
            );
        }

        // Mixed valid irreversible hit + unverified sibling source renders BOTH the hit and the warning.
        let mixed_records = PrEvidenceRecords {
            rounds: vec![PrEvidenceRoundRow {
                kind: "review".to_owned(),
                outcome: Some("pass".to_owned()),
                started: "2026-12-25T00:00:00+00:00".to_owned(),
                finished: Some("2026-12-25T00:01:00+00:00".to_owned()),
                reviewer_provider: Some("claude".to_owned()),
                detail: Some(
                    json!({
                        "verdict": {
                            "within_task_scope": true,
                            "findings": [],
                            "assumptions": [{
                                "file": "src/purge.rs",
                                "line": 44,
                                "decision": "Hard-delete expired rows",
                                "basis": "Storage cap",
                                "impact": "Irrecoverable",
                                "confidence": "medium",
                                "reversibility": "irreversible"
                            }]
                        },
                        "coder": { "assumptions_unverified": true }
                    })
                    .to_string(),
                ),
            }],
            verifier_inputs: None,
            verifier_result: None,
        };
        let mixed_body = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Mixed verified hit and unverified sibling",
                identifier: "OUOSS-39",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Manual.",
                consolidation_note: "",
                records: &mixed_records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: Some(1),
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            "",
        );
        assert!(
            mixed_body.contains("Irreversible assumption(s) flagged:")
                && mixed_body.contains("[reviewer] `src/purge.rs:44`")
                && mixed_body
                    .contains("Assumptions metadata in the review record could not be verified"),
            "expected both verified hit and unavailable warning:\n{mixed_body}"
        );
    }

    #[test]
    fn renders_runtime_trace_diff_section_for_regression_proof() {
        let trace_diff = order_up_core::runtime_trace::RuntimeTraceDiffEvidence::build_bounded(
            "land_queue::fixes_bug",
            Vec::new(),
            Vec::new(),
            order_up_core::runtime_trace::RuntimeTraceDiff {
                before_traces: 1,
                after_traces: 1,
                first_divergence: Some(order_up_core::runtime_trace::RuntimeTraceDivergence {
                    path: "land.verify".to_owned(),
                    before: Some("verifier.phase (error)".to_owned()),
                    after: Some("verifier.phase ×1".to_owned()),
                }),
                changes: vec![order_up_core::runtime_trace::RuntimeTraceChange::Errors(
                    order_up_core::runtime_trace::RuntimeErrorChange {
                        path: "land.verify > verifier.phase".to_owned(),
                        before: 1,
                        after: 0,
                        new_sites: vec![],
                        gone_sites: vec!["land_queue.rs:24".to_owned()],
                    },
                )],
                hidden_by_folding: 0,
            },
        )
        .unwrap();
        let records = PrEvidenceRecords {
            rounds: vec![PrEvidenceRoundRow {
                kind: "regression_proof".to_owned(),
                outcome: Some("pass".to_owned()),
                started: "2026-12-28T20:00:00+00:00".to_owned(),
                finished: Some("2026-12-28T20:00:10+00:00".to_owned()),
                reviewer_provider: None,
                detail: Some(
                    json!({
                        "test": "land_queue::fixes_bug",
                        "baseline_outcome": "failed",
                        "candidate_outcome": "passed",
                        "overlay_paths": ["tests/bug_test.rs"],
                        "trace_diff": trace_diff,
                    })
                    .to_string(),
                ),
            }],
            verifier_inputs: None,
            verifier_result: None,
        };
        let body = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Fix land queue bug",
                identifier: "OUOSS-81",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Manual.",
                consolidation_note: "",
                records: &records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: Some(2),
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            "",
        );
        assert!(body.contains("## Runtime trace diff"), "{body}");
        assert!(body.contains("`1` resolved"), "{body}");
        assert!(body.contains("trace: `1 error resolved"), "{body}");
        assert!(
            body.contains(
                "- error  land.verify > verifier.phase: 1 -> 0 gone from land_queue.rs:24"
            ),
            "{body}"
        );
        // Untrusted backticks / newlines cannot break out of inline code or fenced blocks.
        assert_eq!(
            sanitize_trace_code_text("a`b```c\n|@owner", 64),
            "a b   c  @owner"
        );
    }

    #[test]
    fn renders_lint_proof_row_and_draft_limitation() {
        let records = PrEvidenceRecords {
            rounds: vec![PrEvidenceRoundRow {
                kind: "lint_proof".to_owned(),
                outcome: Some("pass".to_owned()),
                started: "2026-12-25T00:00:00+00:00".to_owned(),
                finished: Some("2026-12-25T00:00:10+00:00".to_owned()),
                reviewer_provider: None,
                detail: Some(
                    json!({
                        "rule_ids": ["no-direct-unwrap"],
                        "rule_files": [".ast-grep/rules/no-direct-unwrap.yml"],
                        "test_files": [".ast-grep/tests/no-direct-unwrap.yml"],
                        "clippy_disallowed_added": ["disallowed-methods:std::env::set_var"],
                        "ast_grep_tests_passed": true,
                        "base_scan_clean": true
                    })
                    .to_string(),
                ),
            }],
            verifier_inputs: None,
            verifier_result: None,
        };
        let body = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Graduate recurring rust lint check",
                identifier: "LINT-1",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Manual.",
                consolidation_note: "",
                records: &records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: Some(3),
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            "[AC-proof] Verify rule tests and base scan [check:lint-proof]",
        );
        assert!(
            body.contains("| `lint-proof` | PASS | 1 ast-grep rule(s) (`no-direct-unwrap`), 1 test file(s) · `ast-grep test` passed · frozen base scan clean · 1 `clippy.toml` disallowed addition(s) |"),
            "body:\n{body}"
        );
        assert!(
            body.contains("| `AC-proof` | `lint-proof` | PASS |"),
            "expected AC-proof mapping:\n{body}"
        );
        assert!(
            body.contains("Graduated declarative lint rules are proposed as a draft PR"),
            "body:\n{body}"
        );
    }

    #[test]
    fn renders_test_weeding_before_after_counts_and_runtime_on_pr_body() {
        let records = PrEvidenceRecords {
            rounds: Vec::new(),
            verifier_inputs: None,
            verifier_result: None,
        };
        let mut category_counts = BTreeMap::new();
        category_counts.insert("internal_coupling".to_owned(), 2);
        category_counts.insert("slow_or_redundant".to_owned(), 1);
        let tw = TestWeedingPrMetrics {
            baseline_test_count: 120,
            after_test_count: Some(116),
            baseline_duration_ms: Some(18_500),
            after_duration_ms: Some(11_200),
            findings_count: 3,
            max_removed_tests_per_pr: 10,
            require_mutation_non_regression: true,
            require_crap_non_regression: true,
            category_counts,
        };
        let body = render_pr_body(&PrBodyInput {
            title: "Weed brittle/low-signal tests (3 audit finding(s))",
            identifier: "WEED-1",
            head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            tree: "cccccccccccccccccccccccccccccccccccccccc",
            base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            deployment: "Manual.",
            consolidation_note: "",
            records: &records,
            evidence_unavailable: false,
            test_integrity: None,
            changed_files: Some(2),
            unrun_trigger_stages: BTreeMap::new(),
            stage_matrix_counts: BTreeMap::new(),
            test_weeding: Some(&tw),
        });
        assert!(
            body.contains("## Test-suite weeding audit"),
            "body:\n{body}"
        );
        assert!(
            body.contains("| Declared tests | `120` | `116` (-4) |"),
            "body:\n{body}"
        );
        assert!(
            body.contains("| Wall-clock test runtime | `18500 ms` | `11200 ms` (-7300 ms) |"),
            "body:\n{body}"
        );
        assert!(
            body.contains("mutation non-regression required=`true`"),
            "body:\n{body}"
        );
        assert!(
            body.contains(
                "Scheduled test-suite weeding cleanup proposals always open as draft PRs"
            ),
            "body:\n{body}"
        );
    }

    #[test]
    fn renders_visual_browser_qa_evidence_refs_without_raw_bytes_or_paths() {
        let records = PrEvidenceRecords {
            rounds: vec![],
            verifier_inputs: None,
            verifier_result: Some(
                json!({
                    "phase": "verification",
                    "browser": { "checkout-flow": 0 },
                    "browser_visual_refs": [
                        {
                            "artifact_id": "vis-0123456789abcdef01234567",
                            "criterion": "checkout-flow",
                            "step": 1,
                            "kind": "keyframe",
                            "outcome": "pass",
                            "mime": "image/jpeg",
                            "sha256": "1111111111111111111111111111111111111111111111111111111111111111",
                            "byte_len": 12400,
                            "width": 1280,
                            "height": 720
                        },
                        {
                            "artifact_id": "vis-fedcba9876543210fedcba98",
                            "criterion": "checkout-flow",
                            "step": 3,
                            "kind": "final",
                            "outcome": "pass",
                            "mime": "image/jpeg",
                            "sha256": "2222222222222222222222222222222222222222222222222222222222222222",
                            "byte_len": 15800,
                            "width": 1280,
                            "height": 720
                        }
                    ]
                })
                .to_string(),
            ),
        };
        let body = render_pr_body_with_criteria(
            &PrBodyInput {
                title: "Update checkout UI",
                identifier: "UI-7",
                head: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                tree: "cccccccccccccccccccccccccccccccccccccccc",
                base: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
                deployment: "Staging",
                consolidation_note: "",
                records: &records,
                evidence_unavailable: false,
                test_integrity: None,
                changed_files: Some(2),
                unrun_trigger_stages: BTreeMap::new(),
                stage_matrix_counts: BTreeMap::new(),
                test_weeding: None,
            },
            "[AC-ui] Checkout renders cleanly [check:browser/checkout-flow]",
        );
        assert!(
            body.contains(
                "| `browser` · `checkout-flow` | PASS | `step: 0` · 2 visual frame(s) (1280×720) |"
            ),
            "body:\n{body}"
        );
        assert!(
            body.contains("### Visual Browser QA Evidence"),
            "body:\n{body}"
        );
        assert!(
            body.contains("| `checkout-flow` | PASS | `final` (step 3) | `image/jpeg` (1280×720, 15800 B) | `vis-fedcba9876543210fedcba98` (`sha256:222222222222`) |"),
            "body:\n{body}"
        );
    }
}
