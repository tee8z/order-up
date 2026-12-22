//! Budgeted in-loop evaluation (`order-up eval`) and paired `code-intel` A/B comparison (`LAB-381`).
//!
//! Separate from merge-blocking CI gates: lets a coding agent or engineer run a small pinned
//! fixture set under strict token, USD, wall-clock, and trial ceilings and receive a compact,
//! wire-bounded `{verdict, pass_rate, first_pass_rate, reasons, tokens, transcript_excerpt}`
//! response (plus optional paired A/B comparison) before entering full verification.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::OpenOptions;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context, Result};
use order_up_adapters::command::TokioCommandRunner;
use order_up_adapters::paseo::{PaseoCliClient, PaseoConfig};
use order_up_adapters::verifier::KitchenCheckRunner;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::report::{AttemptOutcome, BenchmarkReport, TokenUsage, TrialRecord, TrialStatus};
use super::runner::{
    accumulate_trial_usage, build_plan, run_suite_budgeted, verify_suite_stage_manifests,
    BenchmarkRunOptions, BudgetStopReason, BudgetedSuiteOutcome, RunBudget,
};
use super::spec::LoadedSuite;
use super::{
    default_if_exists, load_agent_policy, set_suite_arg, DEFAULT_CODER_WORK_ROOT,
    DEFAULT_PROJECTS_FILE, DEFAULT_PROMPTS_DIR, DEFAULT_SUITE_PATH, DEFAULT_TYPES_DIR,
    DEFAULT_VERIFIER_INPUTS_DIR,
};

pub const MIN_EVAL_REPORT_BYTES: usize = 512;
pub const DEFAULT_EVAL_REPORT_BYTES: usize = 16 * 1024;
pub const MAX_EVAL_REPORT_BYTES: usize = 1024 * 1024;
pub const DEFAULT_EVAL_WALL_SECS: u64 = 600;
pub const MAX_EVAL_WALL_SECS: u64 = 3600;
pub const DEFAULT_EVAL_MAX_TRIALS: usize = 6;
pub const MAX_EVAL_TRIALS_LIMIT: usize = 50;
pub const MAX_REPORT_INPUT_BYTES: usize = 16 * 1024 * 1024;
const MAX_TRANSCRIPT_EXCERPT_CHARS: usize = 1600;
const MAX_REASON_CHARS: usize = 240;

const EVAL_USAGE: &str = "\
Usage:
  order-up eval run [SUITE_PATH | --suite PATH] --repo DIR [OPTIONS]
  order-up eval ab  [SUITE_PATH | --suite PATH] (--repo DIR | --from-report FILE) --baseline PROFILE --challenger PROFILE [OPTIONS]

Budget & output options:
  --suite PATH            Suite directory or suite.{yaml,toml} path (default: benchmarks/order-up-core)
  --repo DIR              Local Git repository containing pinned starting_refs
  --from-report FILE      (ab only) Compute paired A/B comparison from an existing BenchmarkReport JSON file
  --baseline PROFILE      (ab only) Baseline routing profile ID
  --challenger PROFILE    (ab only) Challenger routing profile ID (e.g. code_intel_mcp: true)
  --agents-config FILE    Path to agents.toml policy (default: kitchen/agents.toml)
  --prompts-dir DIR       Directory containing prompt templates (default: kitchen/prompts)
  --types-dir DIR         Directory containing project types (default: kitchen/types if present)
  --projects-file FILE    Path to projects.toml registry (default: kitchen/projects.toml if present)
  --inputs-dir DIR        Directory for staged verifier candidate bundles
  --work-root DIR         Root for coder session checkouts
  --profile ID            (run only) Filter to one routing profile (repeatable)
  --task SLUG             Filter to one task slug (repeatable)
  --repeats N             Override suite repeats per (task, profile)
  --max-attempts N        Override max coding attempts per trial (1..=3)
  --skip-review           Skip independent structured review
  --max-tokens N          Cumulative token threshold checked between attempts/trials (overruns fail with verdict=budget_exceeded)
  --max-cost-usd FLOAT    Cumulative USD threshold checked between attempts/trials (overruns fail with verdict=budget_exceeded)
  --max-wall-secs N       Wall-clock ceiling covering preflight + trials (1..=3600, default: 600)
  --max-trials N          Maximum trials to execute in-loop (1..=50, default: 6)
  --min-pass-rate FLOAT   Minimum pass rate in 0.0..=1.0 for verdict=pass (default: 1.0)
  --max-bytes N           Hard serialized output byte cap (512..=1048576, default: 16384)
  --code-intel-db PATH    SQLite code-intel index DB (required for live `code_intel_mcp: true` profiles)
  --dry-run               Validate suite/pins/budgets and emit compact planned run summary
  --json                  Emit single-line bounded JSON result (default)
  --text                  Emit bounded human-readable summary instead of JSON
  --paseo-bin PATH        Override Paseo CLI binary path
  --verifier-bin PATH     Override verifier command binary path";

/// Overall verdict of an in-loop evaluation run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvalVerdict {
    Pass,
    Fail,
    BudgetExceeded,
    Inconclusive,
}

impl EvalVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::BudgetExceeded => "budget_exceeded",
            Self::Inconclusive => "inconclusive",
        }
    }
}

/// Decision recommendation for a paired A/B benchmark comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbRecommendation {
    Adopt,
    Reject,
    Inconclusive,
}

impl AbRecommendation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Adopt => "adopt",
            Self::Reject => "reject",
            Self::Inconclusive => "inconclusive",
        }
    }
}

/// Validated budget and output constraints for an in-loop eval run.
#[derive(Debug, Clone, PartialEq)]
pub struct EvalBudgetConfig {
    pub max_tokens: Option<u64>,
    pub max_cost_usd: Option<f64>,
    pub max_wall_secs: u64,
    pub max_trials: usize,
    pub min_pass_rate: f64,
    pub max_bytes: usize,
}

impl Default for EvalBudgetConfig {
    fn default() -> Self {
        Self {
            max_tokens: None,
            max_cost_usd: None,
            max_wall_secs: DEFAULT_EVAL_WALL_SECS,
            max_trials: DEFAULT_EVAL_MAX_TRIALS,
            min_pass_rate: 1.0,
            max_bytes: DEFAULT_EVAL_REPORT_BYTES,
        }
    }
}

impl EvalBudgetConfig {
    pub fn validate(&self) -> Result<()> {
        if let Some(tok) = self.max_tokens {
            ensure!(tok > 0, "--max-tokens must be greater than 0");
        }
        if let Some(cost) = self.max_cost_usd {
            ensure!(
                cost.is_finite() && cost > 0.0,
                "--max-cost-usd must be a finite positive number"
            );
        }
        ensure!(
            (1..=MAX_EVAL_WALL_SECS).contains(&self.max_wall_secs),
            "--max-wall-secs must be in 1..={MAX_EVAL_WALL_SECS}"
        );
        ensure!(
            (1..=MAX_EVAL_TRIALS_LIMIT).contains(&self.max_trials),
            "--max-trials must be in 1..={MAX_EVAL_TRIALS_LIMIT}"
        );
        ensure!(
            self.min_pass_rate.is_finite() && (0.0..=1.0).contains(&self.min_pass_rate),
            "--min-pass-rate must be a finite number in 0.0..=1.0"
        );
        ensure!(
            (MIN_EVAL_REPORT_BYTES..=MAX_EVAL_REPORT_BYTES).contains(&self.max_bytes),
            "--max-bytes must be in {MIN_EVAL_REPORT_BYTES}..={MAX_EVAL_REPORT_BYTES}"
        );
        Ok(())
    }

    pub fn to_run_budget(&self) -> RunBudget {
        RunBudget {
            max_tokens: self.max_tokens,
            max_cost_usd: self.max_cost_usd,
            max_wall: Some(Duration::from_secs(self.max_wall_secs)),
            max_trials: Some(self.max_trials),
        }
    }
}

/// Matched-task paired A/B comparison summary (for example, `code_intel_mcp: false` vs `true`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PairedAbSummary {
    pub baseline_profile: String,
    pub challenger_profile: String,
    pub baseline_code_intel_mcp: bool,
    pub challenger_code_intel_mcp: bool,
    pub matched_tasks: usize,
    pub wins: usize,
    pub ties: usize,
    pub losses: usize,
    pub baseline_pass_rate: f64,
    pub challenger_pass_rate: f64,
    pub pass_delta_pp: f64,
    pub baseline_first_pass_rate: f64,
    pub challenger_first_pass_rate: f64,
    pub first_pass_delta_pp: f64,
    pub baseline_mean_tokens: u64,
    pub challenger_mean_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_delta_pct: Option<f64>,
    pub baseline_mean_cost_usd: f64,
    pub challenger_mean_cost_usd: f64,
    pub cost_delta_usd: f64,
    pub baseline_mean_wall_ms: u64,
    pub challenger_mean_wall_ms: u64,
    pub wall_delta_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub win_interval_95: Option<[f64; 2]>,
    pub recommendation: AbRecommendation,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
}

/// Compact, wire-bounded evaluation result returned to an iterating coding agent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InLoopEvalResult {
    pub verdict: EvalVerdict,
    pub suite_slug: String,
    pub pass_rate: f64,
    pub first_pass_rate: f64,
    pub trials_completed: usize,
    pub trials_planned: usize,
    pub reasons: Vec<String>,
    pub tokens: TokenUsage,
    pub wall_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_stop_reason: Option<BudgetStopReason>,
    pub transcript_excerpt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ab_comparison: Option<PairedAbSummary>,
}

impl InLoopEvalResult {
    /// Serialize as a single compact JSON line with trailing `\n`.
    pub fn to_json_line(&self) -> Result<String> {
        let mut line = serde_json::to_string(self)?;
        line.push('\n');
        Ok(line)
    }

    /// Compact optional/variable fields deterministically so `self.to_json_line()?.len() <= max_bytes`.
    pub fn compact_to_wire_budget(&mut self, max_bytes: usize) {
        let clamped = max_bytes.max(MIN_EVAL_REPORT_BYTES);
        let wire_budget = clamped.saturating_sub(1);
        let fits = |r: &Self| serde_json::to_vec(r).is_ok_and(|v| v.len() <= wire_budget);
        if fits(self) {
            return;
        }

        // 1. Shrink `transcript_excerpt` progressively down to empty.
        let mut excerpt_cap = self.transcript_excerpt.chars().count() / 2;
        while !fits(self) && !self.transcript_excerpt.is_empty() {
            if excerpt_cap < 16 {
                self.transcript_excerpt.clear();
            } else {
                self.transcript_excerpt = clip_chars(&self.transcript_excerpt, excerpt_cap);
                excerpt_cap /= 2;
            }
        }
        if fits(self) {
            return;
        }

        // 2. Trim reason strings and then drop trailing reasons.
        for r in &mut self.reasons {
            if r.chars().count() > 80 {
                *r = clip_chars(r, 80);
            }
        }
        while !fits(self) && self.reasons.len() > 1 {
            self.reasons.pop();
        }
        if fits(self) {
            return;
        }

        // 3. Trim A/B reasons, then drop `ab_comparison` if an ultra-tight budget requires it.
        if let Some(ref mut ab) = self.ab_comparison {
            ab.reasons.clear();
        }
        if fits(self) {
            return;
        }
        self.ab_comparison = None;
        if fits(self) {
            return;
        }

        // 4. Last-resort envelope trim: clear reasons, round long float tails, and shrink
        // `suite_slug` by serialized JSON byte size (down to empty) so escaped control chars
        // combined with max-width integer counters always fit strictly within `max_bytes`.
        self.reasons.clear();
        if !fits(self) {
            self.pass_rate = (self.pass_rate * 10_000.0).round() / 10_000.0;
            self.first_pass_rate = (self.first_pass_rate * 10_000.0).round() / 10_000.0;
        }
        while !fits(self) && !self.suite_slug.is_empty() {
            let chars = self.suite_slug.chars().count();
            if chars <= 1 {
                self.suite_slug.clear();
            } else {
                self.suite_slug = self.suite_slug.chars().take(chars / 2).collect();
            }
        }
    }

    /// Render a compact human-readable summary strictly bounded to `<= max_bytes` UTF-8 bytes.
    pub fn render_compact_text_bounded(&self, max_bytes: usize) -> String {
        if max_bytes == 0 {
            return String::new();
        }
        let mut out = String::new();
        let _ = writeln!(
            out,
            "eval verdict={} suite={} pass_rate={:.1}% first_pass={:.1}% trials={}/{} tokens={} cost=${:.4} wall={}ms",
            self.verdict.as_str(),
            self.suite_slug,
            self.pass_rate * 100.0,
            self.first_pass_rate * 100.0,
            self.trials_completed,
            self.trials_planned,
            self.tokens.normalized_total(),
            self.tokens.cost_usd,
            self.wall_ms,
        );
        if let Some(stop) = self.budget_stop_reason {
            let _ = writeln!(out, "budget_stop={}", stop.as_str());
        }
        if let Some(ref ab) = self.ab_comparison {
            let _ = writeln!(
                out,
                "ab {} vs {} rec={} matched={} w/t/l={}/{}/{} pass_delta={:+.1}pp first_pass_delta={:+.1}pp cost_delta=${:+.4}",
                ab.baseline_profile,
                ab.challenger_profile,
                ab.recommendation.as_str(),
                ab.matched_tasks,
                ab.wins,
                ab.ties,
                ab.losses,
                ab.pass_delta_pp,
                ab.first_pass_delta_pp,
                ab.cost_delta_usd,
            );
        }
        for reason in &self.reasons {
            let _ = writeln!(out, "- {reason}");
        }
        if !self.transcript_excerpt.is_empty() {
            let _ = writeln!(out, "excerpt: {}", self.transcript_excerpt);
        }

        bound_utf8_text(&out, max_bytes)
    }
}

/// Summarize a [`BudgetedSuiteOutcome`] into a compact [`InLoopEvalResult`].
pub fn evaluate_outcome(
    outcome: &BudgetedSuiteOutcome,
    budget: &EvalBudgetConfig,
    ab_pair: Option<(&str, &str)>,
) -> InLoopEvalResult {
    let trials = &outcome.report.trials;
    let trials_completed = trials.len();
    let overall_passes = trials.iter().filter(|t| t.status.is_overall_pass()).count();
    let first_passes = trials
        .iter()
        .filter(|t| is_first_attempt_verified(t))
        .count();
    let pass_rate = if trials_completed == 0 {
        0.0
    } else {
        overall_passes as f64 / trials_completed as f64
    };
    let first_pass_rate = if trials_completed == 0 {
        0.0
    } else {
        first_passes as f64 / trials_completed as f64
    };

    let mut total_usage = TokenUsage::default();
    for t in trials {
        accumulate_trial_usage(t, &mut total_usage);
    }

    let mut reasons = Vec::new();
    if let Some(stop) = outcome.stop_reason {
        reasons.push(format!(
            "stopped early after {trials_completed}/{} trials due to {} budget",
            outcome.trials_planned,
            stop.as_str()
        ));
    }

    for t in trials {
        if !t.status.is_overall_pass() && reasons.len() < 8 {
            let detail = trial_failure_reason(t);
            reasons.push(clip_chars(
                &format!(
                    "{}/{}#{}: {} ({})",
                    t.task,
                    t.profile,
                    t.repeat,
                    trial_status_label(t.status),
                    detail
                ),
                MAX_REASON_CHARS,
            ));
        }
    }

    let ab_comparison = ab_pair.map(|(base, chal)| compare_paired_ab(&outcome.report, base, chal));

    let verdict = if outcome.stop_reason.is_some() {
        EvalVerdict::BudgetExceeded
    } else if trials_completed == 0 {
        reasons.push("no trials executed".to_owned());
        EvalVerdict::Inconclusive
    } else if let Some(ref ab) = ab_comparison {
        match ab.recommendation {
            AbRecommendation::Adopt => EvalVerdict::Pass,
            AbRecommendation::Reject => EvalVerdict::Fail,
            AbRecommendation::Inconclusive => EvalVerdict::Inconclusive,
        }
    } else if pass_rate >= budget.min_pass_rate {
        EvalVerdict::Pass
    } else {
        EvalVerdict::Fail
    };

    let transcript_excerpt = build_transcript_excerpt(trials, MAX_TRANSCRIPT_EXCERPT_CHARS);

    let mut result = InLoopEvalResult {
        verdict,
        suite_slug: outcome.report.suite_slug.clone(),
        pass_rate,
        first_pass_rate,
        trials_completed,
        trials_planned: outcome.trials_planned,
        reasons,
        tokens: total_usage,
        wall_ms: outcome.elapsed_ms,
        budget_stop_reason: outcome.stop_reason,
        transcript_excerpt,
        ab_comparison,
    };
    result.compact_to_wire_budget(budget.max_bytes);
    result
}

/// Compute a matched-task paired A/B comparison between `baseline_profile` and
/// `challenger_profile` from a [`BenchmarkReport`].
pub fn compare_paired_ab(
    report: &BenchmarkReport,
    baseline_profile: &str,
    challenger_profile: &str,
) -> PairedAbSummary {
    let base_code_intel = report
        .summaries
        .iter()
        .find(|s| s.profile_id == baseline_profile)
        .is_some_and(|s| s.code_intel_mcp);
    let chal_code_intel = report
        .summaries
        .iter()
        .find(|s| s.profile_id == challenger_profile)
        .is_some_and(|s| s.code_intel_mcp);

    let base_groups = group_complete_task_trials(&report.trials, baseline_profile, report.repeats);
    let chal_groups =
        group_complete_task_trials(&report.trials, challenger_profile, report.repeats);

    let mut matched_tasks = 0usize;
    let mut wins = 0usize;
    let mut ties = 0usize;
    let mut losses = 0usize;

    let mut base_passes = 0usize;
    let mut chal_passes = 0usize;
    let mut base_first_passes = 0usize;
    let mut chal_first_passes = 0usize;
    let mut matched_trials = 0usize;

    let mut base_tokens = 0u64;
    let mut chal_tokens = 0u64;
    let mut base_tokens_complete = matched_trials == 0;
    let mut chal_tokens_complete = matched_trials == 0;
    let mut base_cost = 0.0_f64;
    let mut chal_cost = 0.0_f64;
    let mut base_cost_complete = matched_trials == 0;
    let mut chal_cost_complete = matched_trials == 0;
    let mut base_wall = 0u128;
    let mut chal_wall = 0u128;

    for (key, b_trials) in &base_groups {
        let Some(c_trials) = chal_groups.get(key) else {
            continue;
        };
        matched_tasks += 1;
        let b_pass = b_trials
            .iter()
            .filter(|t| t.status.is_overall_pass())
            .count();
        let c_pass = c_trials
            .iter()
            .filter(|t| t.status.is_overall_pass())
            .count();
        match c_pass.cmp(&b_pass) {
            std::cmp::Ordering::Greater => wins += 1,
            std::cmp::Ordering::Equal => ties += 1,
            std::cmp::Ordering::Less => losses += 1,
        }
        base_passes += b_pass;
        chal_passes += c_pass;
        base_first_passes += b_trials
            .iter()
            .filter(|t| is_first_attempt_verified(t))
            .count();
        chal_first_passes += c_trials
            .iter()
            .filter(|t| is_first_attempt_verified(t))
            .count();
        matched_trials += b_trials.len();

        for t in b_trials {
            let (tok_ok, cost_ok) = trial_telemetry_completeness(t);
            base_tokens_complete &= tok_ok;
            base_cost_complete &= cost_ok;
            let mut u = TokenUsage::default();
            accumulate_trial_usage(t, &mut u);
            base_tokens = base_tokens.saturating_add(u.normalized_total());
            if u.cost_usd.is_finite() && u.cost_usd > 0.0 {
                base_cost += u.cost_usd;
            }
            base_wall = base_wall.saturating_add(t.total_elapsed_ms);
        }
        for t in c_trials {
            let (tok_ok, cost_ok) = trial_telemetry_completeness(t);
            chal_tokens_complete &= tok_ok;
            chal_cost_complete &= cost_ok;
            let mut u = TokenUsage::default();
            accumulate_trial_usage(t, &mut u);
            chal_tokens = chal_tokens.saturating_add(u.normalized_total());
            if u.cost_usd.is_finite() && u.cost_usd > 0.0 {
                chal_cost += u.cost_usd;
            }
            chal_wall = chal_wall.saturating_add(t.total_elapsed_ms);
        }
    }

    let (base_pass_rate, chal_pass_rate, base_fp_rate, chal_fp_rate) = if matched_trials == 0 {
        (0.0, 0.0, 0.0, 0.0)
    } else {
        let denom = matched_trials as f64;
        (
            base_passes as f64 / denom,
            chal_passes as f64 / denom,
            base_first_passes as f64 / denom,
            chal_first_passes as f64 / denom,
        )
    };
    let pass_delta_pp = (chal_pass_rate - base_pass_rate) * 100.0;
    let first_pass_delta_pp = (chal_fp_rate - base_fp_rate) * 100.0;

    let base_mean_tokens = if matched_trials == 0 {
        0
    } else {
        base_tokens / matched_trials as u64
    };
    let chal_mean_tokens = if matched_trials == 0 {
        0
    } else {
        chal_tokens / matched_trials as u64
    };
    let comparable_tokens = base_tokens_complete && chal_tokens_complete && base_mean_tokens > 0;
    let token_delta_pct = if comparable_tokens {
        Some(
            ((chal_mean_tokens as f64 - base_mean_tokens as f64) / base_mean_tokens as f64) * 100.0,
        )
    } else {
        None
    };

    let base_mean_cost = if matched_trials == 0 {
        0.0
    } else {
        base_cost / matched_trials as f64
    };
    let chal_mean_cost = if matched_trials == 0 {
        0.0
    } else {
        chal_cost / matched_trials as f64
    };
    let comparable_cost = base_cost_complete && chal_cost_complete;
    let cost_delta_usd = if comparable_cost {
        chal_mean_cost - base_mean_cost
    } else {
        0.0
    };

    let base_mean_wall = if matched_trials == 0 {
        0
    } else {
        u64::try_from(base_wall / matched_trials as u128).unwrap_or(u64::MAX)
    };
    let chal_mean_wall = if matched_trials == 0 {
        0
    } else {
        u64::try_from(chal_wall / matched_trials as u128).unwrap_or(u64::MAX)
    };
    let wall_delta_ms = i64::try_from(chal_mean_wall as i128 - base_mean_wall as i128).unwrap_or(
        if chal_mean_wall >= base_mean_wall {
            i64::MAX
        } else {
            i64::MIN
        },
    );

    let win_interval_95 = wilson_interval_95(wins, losses);

    let mut reasons = Vec::new();
    let recommendation = if matched_tasks == 0 {
        reasons.push(format!(
            "no matched non-error tasks between `{baseline_profile}` and `{challenger_profile}`"
        ));
        AbRecommendation::Inconclusive
    } else if pass_delta_pp < 0.0 || losses > wins {
        reasons.push(format!(
            "challenger regressed on matched tasks (w/t/l={wins}/{ties}/{losses}, pass_delta={pass_delta_pp:+.1}pp)"
        ));
        AbRecommendation::Reject
    } else if wins > losses {
        reasons.push(format!(
            "challenger improved pass rate on matched tasks (w/t/l={wins}/{ties}/{losses}, pass_delta={pass_delta_pp:+.1}pp)"
        ));
        AbRecommendation::Adopt
    } else if first_pass_delta_pp > 0.0 {
        reasons.push(format!(
            "pass rate tied while first-attempt compile/verify rate improved ({first_pass_delta_pp:+.1}pp)"
        ));
        AbRecommendation::Adopt
    } else if token_delta_pct.is_some_and(|pct| pct <= -5.0)
        || (comparable_cost && cost_delta_usd < -0.001)
    {
        reasons.push(format!(
            "pass rate tied with lower resource usage (tokens={:?}%, cost_delta=${cost_delta_usd:+.4})",
            token_delta_pct.map(|p| format!("{p:+.1}"))
        ));
        AbRecommendation::Adopt
    } else {
        if !comparable_tokens || !comparable_cost {
            reasons.push(
                "telemetry incomplete in at least one arm; efficiency savings cannot decide adoption"
                    .to_owned(),
            );
        } else {
            reasons.push(format!(
                "matched tasks tied without a decisive quality or efficiency gain (w/t/l={wins}/{ties}/{losses})"
            ));
        }
        AbRecommendation::Inconclusive
    };

    PairedAbSummary {
        baseline_profile: baseline_profile.to_owned(),
        challenger_profile: challenger_profile.to_owned(),
        baseline_code_intel_mcp: base_code_intel,
        challenger_code_intel_mcp: chal_code_intel,
        matched_tasks,
        wins,
        ties,
        losses,
        baseline_pass_rate: base_pass_rate,
        challenger_pass_rate: chal_pass_rate,
        pass_delta_pp,
        baseline_first_pass_rate: base_fp_rate,
        challenger_first_pass_rate: chal_fp_rate,
        first_pass_delta_pp,
        baseline_mean_tokens: base_mean_tokens,
        challenger_mean_tokens: chal_mean_tokens,
        token_delta_pct,
        baseline_mean_cost_usd: base_mean_cost,
        challenger_mean_cost_usd: chal_mean_cost,
        cost_delta_usd,
        baseline_mean_wall_ms: base_mean_wall,
        challenger_mean_wall_ms: chal_mean_wall,
        wall_delta_ms,
        win_interval_95,
        recommendation,
        reasons,
    }
}

fn group_complete_task_trials<'a>(
    trials: &'a [TrialRecord],
    profile: &str,
    repeats: usize,
) -> BTreeMap<(&'a str, &'a str), Vec<&'a TrialRecord>> {
    let mut by_task: BTreeMap<&'a str, Vec<&'a TrialRecord>> = BTreeMap::new();
    for t in trials {
        if t.profile == profile {
            by_task.entry(t.task.as_str()).or_default().push(t);
        }
    }
    let mut complete = BTreeMap::new();
    for (task, mut group) in by_task {
        let sha = group[0].base_sha.as_str();
        group.sort_unstable_by_key(|t| t.repeat);
        if repeats > 0
            && group.len() == repeats
            && !sha.is_empty()
            && group.iter().enumerate().all(|(idx, t)| {
                t.repeat == idx + 1 && t.base_sha == sha && t.status != TrialStatus::Error
            })
        {
            complete.insert((task, sha), group);
        }
    }
    complete
}

fn wilson_interval_95(wins: usize, losses: usize) -> Option<[f64; 2]> {
    let n = (wins + losses) as f64;
    if n == 0.0 {
        return None;
    }
    let z = 1.959963984540054;
    let p = wins as f64 / n;
    let center = wins as f64 + z * z / 2.0;
    let radius = z * (n * p * (1.0 - p) + z * z / 4.0).sqrt();
    Some([
        ((center - radius) / (n + z * z)).max(0.0),
        ((center + radius) / (n + z * z)).min(1.0),
    ])
}

/// Verify that EVERY executed model call inside `trial` (every attempt, recon, advisor call,
/// review, and rubric judge) recorded non-zero tokens and finite positive USD cost separately,
/// preventing partially missing telemetry from inflating efficiency savings.
fn trial_telemetry_completeness(trial: &TrialRecord) -> (bool, bool) {
    if trial.attempts.is_empty() {
        return (false, false);
    }
    let check_opt = |opt: Option<&TokenUsage>| -> (bool, bool) {
        match opt {
            Some(u) => (
                u.normalized_total() > 0,
                u.cost_usd.is_finite() && u.cost_usd > 0.0,
            ),
            None => (false, false),
        }
    };
    let mut tok_ok = true;
    let mut cost_ok = true;
    for att in &trial.attempts {
        let (t, c) = check_opt(att.coder_tokens.as_ref());
        tok_ok &= t;
        cost_ok &= c;
    }
    if let Some(ref recon) = trial.recon {
        let (t, c) = check_opt(recon.tokens.as_ref());
        tok_ok &= t;
        cost_ok &= c;
    }
    for adv in &trial.advisor_calls {
        let (t, c) = check_opt(adv.tokens.as_ref());
        tok_ok &= t;
        cost_ok &= c;
    }
    if let Some(ref rev) = trial.review {
        let (t, c) = check_opt(rev.tokens.as_ref());
        tok_ok &= t;
        cost_ok &= c;
    }
    if let Some(ref judge) = trial.judge {
        let (t, c) = check_opt(judge.tokens.as_ref());
        tok_ok &= t;
        cost_ok &= c;
    }
    (tok_ok, cost_ok)
}

fn is_first_attempt_verified(trial: &TrialRecord) -> bool {
    trial
        .attempts
        .first()
        .is_some_and(|a| a.outcome == AttemptOutcome::Verified)
}

fn trial_status_label(status: TrialStatus) -> &'static str {
    match status {
        TrialStatus::Passed => "passed",
        TrialStatus::VerifiedReviewHeld => "verified_review_held",
        TrialStatus::VerifiedJudgeFailed => "verified_judge_failed",
        TrialStatus::FailedVerification => "failed_verification",
        TrialStatus::NeedsOwner => "needs_owner",
        TrialStatus::NoChanges => "no_changes",
        TrialStatus::IntegrityViolation => "integrity_violation",
        TrialStatus::Error => "error",
    }
}

fn trial_failure_reason(trial: &TrialRecord) -> String {
    if let Some(ref err) = trial.error {
        if !err.trim().is_empty() {
            return err.trim().to_owned();
        }
    }
    if let Some(last) = trial.attempts.last() {
        if let Some(ref stage) = last.failed_stage {
            if let Some(ref detail) = last.detail {
                return format!("stage `{stage}`: {}", detail.trim());
            }
            return format!("failed at stage `{stage}`");
        }
        if let Some(ref detail) = last.detail {
            if !detail.trim().is_empty() {
                return detail.trim().to_owned();
            }
        }
    }
    if let Some(ref rev) = trial.review {
        if rev.findings_count > 0 {
            return format!(
                "review verdict={} ({} findings)",
                rev.verdict, rev.findings_count
            );
        }
    }
    if let Some(ref judge) = trial.judge {
        if !judge.summary.trim().is_empty() {
            return judge.summary.trim().to_owned();
        }
    }
    "no additional detail".to_owned()
}

fn build_transcript_excerpt(trials: &[TrialRecord], max_chars: usize) -> String {
    let mut parts = Vec::new();
    for t in trials {
        if t.status.is_overall_pass() {
            continue;
        }
        let detail = trial_failure_reason(t);
        parts.push(format!(
            "[{} / {} #{} -> {}] {}",
            t.task,
            t.profile,
            t.repeat,
            trial_status_label(t.status),
            detail
        ));
        if parts.len() >= 4 {
            break;
        }
    }
    if parts.is_empty() {
        return String::new();
    }
    clip_chars(&parts.join("\n"), max_chars)
}

fn clip_chars(text: &str, max_chars: usize) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= max_chars {
        return collapsed;
    }
    if max_chars <= 3 {
        return collapsed.chars().take(max_chars).collect();
    }
    let mut out: String = collapsed.chars().take(max_chars - 3).collect();
    out.push_str("...");
    out
}

fn bound_utf8_text(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    const MARKER: &str = "\n...[truncated]\n";
    if max_bytes <= MARKER.len() {
        let mut end = max_bytes;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        return text[..end].to_owned();
    }
    let mut prefix_end = max_bytes - MARKER.len();
    while prefix_end > 0 && !text.is_char_boundary(prefix_end) {
        prefix_end -= 1;
    }
    let mut out = String::with_capacity(max_bytes);
    out.push_str(&text[..prefix_end]);
    out.push_str(MARKER);
    out
}

/// Open a regular file nonblocking on Unix (rejecting FIFOs, devices, and directories
/// without stalling) and read at most `max_bytes`.
fn read_capped_regular_file(path: &Path, max_bytes: usize) -> Result<String> {
    let mut open_opts = OpenOptions::new();
    open_opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open_opts.custom_flags(libc::O_NONBLOCK);
    }
    let file = open_opts
        .open(path)
        .with_context(|| format!("open report file {}", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("stat report file {}", path.display()))?;
    ensure!(
        meta.is_file(),
        "report input {} must be a regular file",
        path.display()
    );
    read_exact_capped(file, max_bytes, &path.display().to_string())
}

fn read_exact_capped<R: Read>(mut reader: R, max_bytes: usize, label: &str) -> Result<String> {
    let mut kept = Vec::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = reader
            .read(&mut buf)
            .with_context(|| format!("read {label}"))?;
        if n == 0 {
            break;
        }
        if kept.len().saturating_add(n) > max_bytes {
            bail!("{label} exceeds maximum input size of {max_bytes} bytes");
        }
        kept.extend_from_slice(&buf[..n]);
    }
    String::from_utf8(kept).with_context(|| format!("{label} is not valid UTF-8"))
}

/// CLI entrypoint for `order-up eval <run|ab> ...`.
pub async fn run_eval_cli(args: Vec<OsString>) -> Result<()> {
    let strings: Vec<String> = args
        .into_iter()
        .map(|s| s.to_string_lossy().into_owned())
        .collect();
    let Some(sub) = strings.first().map(String::as_str) else {
        println!("{EVAL_USAGE}");
        return Ok(());
    };
    match sub {
        "-h" | "--help" | "help" => {
            println!("{EVAL_USAGE}");
            Ok(())
        }
        "run" => run_eval_subcommand(EvalMode::Run, &strings[1..]).await,
        "ab" => run_eval_subcommand(EvalMode::Ab, &strings[1..]).await,
        other => bail!("unknown eval subcommand `{other}`\n\n{EVAL_USAGE}"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvalMode {
    Run,
    Ab,
}

async fn run_eval_subcommand(mode: EvalMode, args: &[String]) -> Result<()> {
    let mut suite_path: Option<PathBuf> = None;
    let mut repo_path: Option<PathBuf> = None;
    let mut from_report: Option<PathBuf> = None;
    let mut baseline: Option<String> = None;
    let mut challenger: Option<String> = None;
    let mut agents_config: Option<PathBuf> = None;
    let mut prompts_dir = PathBuf::from(DEFAULT_PROMPTS_DIR);
    let mut types_dir = default_if_exists(DEFAULT_TYPES_DIR);
    let mut projects_file = default_if_exists(DEFAULT_PROJECTS_FILE);
    let mut inputs_dir = default_if_exists(DEFAULT_VERIFIER_INPUTS_DIR);
    let mut work_root = default_if_exists(DEFAULT_CODER_WORK_ROOT);
    let mut profile_filter: Vec<String> = Vec::new();
    let mut task_filter: Vec<String> = Vec::new();
    let mut repeats_override: Option<usize> = None;
    let mut max_attempts_override: Option<u8> = None;
    let mut run_review_override: Option<bool> = None;
    let mut budget = EvalBudgetConfig::default();
    let mut dry_run = false;
    let mut text_out = false;
    let mut paseo_bin: Option<PathBuf> = None;
    let mut verifier_bin: Option<String> = None;
    let mut code_intel_db: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--suite" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--suite requires a path"))?
                    .clone();
                set_suite_arg(&mut suite_path, val)?;
            }
            "--repo" => {
                i += 1;
                repo_path = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--repo requires a directory"))?,
                ));
            }
            "--from-report" => {
                ensure!(
                    mode == EvalMode::Ab,
                    "--from-report is only supported with `order-up eval ab`"
                );
                i += 1;
                from_report =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--from-report requires a file path")
                    })?));
            }
            "--baseline" => {
                ensure!(
                    mode == EvalMode::Ab,
                    "--baseline is only supported with `order-up eval ab`"
                );
                i += 1;
                baseline = Some(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--baseline requires a profile id"))?
                        .clone(),
                );
            }
            "--challenger" => {
                ensure!(
                    mode == EvalMode::Ab,
                    "--challenger is only supported with `order-up eval ab`"
                );
                i += 1;
                challenger = Some(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--challenger requires a profile id"))?
                        .clone(),
                );
            }
            "--agents-config" => {
                i += 1;
                agents_config =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--agents-config requires a file path")
                    })?));
            }
            "--prompts-dir" => {
                i += 1;
                prompts_dir = PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--prompts-dir requires a directory"))?,
                );
            }
            "--types-dir" => {
                i += 1;
                types_dir =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--types-dir requires a directory")
                    })?));
            }
            "--projects-file" => {
                i += 1;
                projects_file =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--projects-file requires a file path")
                    })?));
            }
            "--inputs-dir" => {
                i += 1;
                inputs_dir =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--inputs-dir requires a directory")
                    })?));
            }
            "--work-root" => {
                i += 1;
                work_root =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--work-root requires a directory")
                    })?));
            }
            "--profile" => {
                ensure!(
                    mode == EvalMode::Run,
                    "use --baseline and --challenger instead of --profile with `order-up eval ab`"
                );
                i += 1;
                profile_filter.push(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--profile requires a profile id"))?
                        .clone(),
                );
            }
            "--task" => {
                i += 1;
                task_filter.push(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--task requires a task slug"))?
                        .clone(),
                );
            }
            "--repeats" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--repeats requires a positive integer"))?;
                repeats_override = Some(raw.parse().context("invalid --repeats value")?);
            }
            "--max-attempts" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--max-attempts requires a positive integer"))?;
                max_attempts_override = Some(raw.parse().context("invalid --max-attempts value")?);
            }
            "--skip-review" => run_review_override = Some(false),
            "--max-tokens" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--max-tokens requires a positive integer"))?;
                budget.max_tokens = Some(raw.parse().context("invalid --max-tokens value")?);
            }
            "--max-cost-usd" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--max-cost-usd requires a positive number"))?;
                budget.max_cost_usd = Some(raw.parse().context("invalid --max-cost-usd value")?);
            }
            "--max-wall-secs" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--max-wall-secs requires an integer"))?;
                budget.max_wall_secs = raw.parse().context("invalid --max-wall-secs value")?;
            }
            "--max-trials" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--max-trials requires an integer"))?;
                budget.max_trials = raw.parse().context("invalid --max-trials value")?;
            }
            "--min-pass-rate" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--min-pass-rate requires a float in 0.0..=1.0"))?;
                budget.min_pass_rate = raw.parse().context("invalid --min-pass-rate value")?;
            }
            "--max-bytes" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--max-bytes requires an integer"))?;
                budget.max_bytes = raw.parse().context("invalid --max-bytes value")?;
            }
            "--dry-run" => dry_run = true,
            "--json" => text_out = false,
            "--text" => text_out = true,
            "--paseo-bin" => {
                i += 1;
                paseo_bin = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--paseo-bin requires a path"))?,
                ));
            }
            "--verifier-bin" => {
                i += 1;
                verifier_bin = Some(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--verifier-bin requires a path"))?
                        .clone(),
                );
            }
            "--code-intel-db" => {
                i += 1;
                code_intel_db =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--code-intel-db requires a file path")
                    })?));
            }
            "-h" | "--help" => {
                println!("{EVAL_USAGE}");
                return Ok(());
            }
            other if !other.starts_with('-') => {
                set_suite_arg(&mut suite_path, other.to_owned())?;
            }
            other => bail!("unexpected argument `{other}`\n\n{EVAL_USAGE}"),
        }
        i += 1;
    }

    budget.validate()?;

    let ab_pair = if mode == EvalMode::Ab {
        let base = baseline
            .ok_or_else(|| anyhow!("--baseline PROFILE is required for `order-up eval ab`"))?;
        let chal = challenger
            .ok_or_else(|| anyhow!("--challenger PROFILE is required for `order-up eval ab`"))?;
        ensure!(
            base != chal,
            "--baseline and --challenger must be distinct profile IDs (both were `{base}`)"
        );
        Some((base, chal))
    } else {
        None
    };

    // Offline paired A/B evaluation directly from a saved BenchmarkReport JSON file.
    if let Some(ref report_path) = from_report {
        let (base, chal) = ab_pair
            .as_ref()
            .ok_or_else(|| anyhow!("--baseline and --challenger are required"))?;
        let raw = read_capped_regular_file(report_path, MAX_REPORT_INPUT_BYTES)?;
        let report: BenchmarkReport = serde_json::from_str(&raw).with_context(|| {
            format!("parse BenchmarkReport JSON from {}", report_path.display())
        })?;
        let outcome = BudgetedSuiteOutcome {
            trials_planned: report.trials.len(),
            stop_reason: None,
            elapsed_ms: report
                .trials
                .iter()
                .map(|t| u64::try_from(t.total_elapsed_ms).unwrap_or(u64::MAX))
                .fold(0u64, u64::saturating_add),
            report,
        };
        let result = evaluate_outcome(&outcome, &budget, Some((base.as_str(), chal.as_str())));
        emit_eval_result(&result, text_out, budget.max_bytes)?;
        return Ok(());
    }

    let suite_path = suite_path.unwrap_or_else(|| PathBuf::from(DEFAULT_SUITE_PATH));
    let repo_path = repo_path.ok_or_else(|| anyhow!("--repo DIR is required\n\n{EVAL_USAGE}"))?;
    ensure!(
        repo_path.exists(),
        "repository path does not exist: {}",
        repo_path.display()
    );

    if let Some((ref base, ref chal)) = ab_pair {
        profile_filter = vec![base.clone(), chal.clone()];
    }

    let policy = load_agent_policy(agents_config.as_deref())?;
    let suite = LoadedSuite::load(&suite_path, Some(&policy))?;
    let opts = BenchmarkRunOptions {
        repo_path,
        prompts_dir,
        types_dir,
        projects_file,
        inputs_dir,
        work_root,
        profile_filter,
        task_filter,
        repeats_override,
        max_attempts_override,
        run_review_override,
        poll_interval: Duration::from_secs(2),
        code_intel_db,
    };

    if dry_run {
        let (plan, _, _) = build_plan(&suite, &opts, true)?;
        verify_suite_stage_manifests(
            &suite,
            &opts.repo_path,
            opts.types_dir.as_deref(),
            opts.projects_file.as_deref(),
        )
        .await?;
        let planned_limited = plan.entries.len().min(budget.max_trials);
        let mut dry_reasons = vec![format!(
            "dry-run validated {} planned trials (capped to {} by --max-trials)",
            plan.entries.len(),
            planned_limited
        )];
        if let Some((ref base, ref chal)) = ab_pair {
            let unique_tasks: BTreeSet<&str> =
                plan.entries.iter().map(|e| e.task.as_str()).collect();
            dry_reasons.push(format!(
                "paired A/B `{base}` vs `{chal}` across {} task(s)",
                unique_tasks.len()
            ));
        }
        let mut dry_result = InLoopEvalResult {
            verdict: EvalVerdict::Inconclusive,
            suite_slug: plan.suite_slug,
            pass_rate: 0.0,
            first_pass_rate: 0.0,
            trials_completed: 0,
            trials_planned: planned_limited,
            reasons: dry_reasons,
            tokens: TokenUsage::default(),
            wall_ms: 0,
            budget_stop_reason: None,
            transcript_excerpt: String::new(),
            ab_comparison: None,
        };
        dry_result.compact_to_wire_budget(budget.max_bytes);
        emit_eval_result(&dry_result, text_out, budget.max_bytes)?;
        return Ok(());
    }

    let home_dir = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    let mut paseo_cfg = PaseoConfig::new(home_dir);
    if let Some(bin) = paseo_bin {
        paseo_cfg = paseo_cfg.with_cli_path(bin);
    }
    let paseo = Arc::new(PaseoCliClient::new(Arc::new(TokioCommandRunner), paseo_cfg));

    let verifier = match verifier_bin {
        Some(bin) => Arc::new(KitchenCheckRunner::with_argv(vec![bin])?),
        None => Arc::new(KitchenCheckRunner::from_system_default()?),
    };

    let outcome = run_suite_budgeted(
        &suite,
        &opts,
        &budget.to_run_budget(),
        &policy,
        paseo,
        verifier,
        CancellationToken::new(),
    )
    .await?;

    let ab_refs = ab_pair.as_ref().map(|(b, c)| (b.as_str(), c.as_str()));
    let result = evaluate_outcome(&outcome, &budget, ab_refs);
    emit_eval_result(&result, text_out, budget.max_bytes)?;
    Ok(())
}

fn emit_eval_result(result: &InLoopEvalResult, text_out: bool, max_bytes: usize) -> Result<()> {
    if text_out {
        print!("{}", result.render_compact_text_bounded(max_bytes));
    } else {
        let line = result.to_json_line()?;
        ensure!(
            line.len() <= max_bytes,
            "serialized eval JSON ({} bytes) exceeded --max-bytes ({max_bytes})",
            line.len()
        );
        print!("{line}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::benchmark::report::AttemptRecord;
    use crate::benchmark::spec::{ModelTier, ReviewMode, RoutingProfile};
    use std::io::Cursor;

    fn sample_profile(id: &str, code_intel_mcp: bool) -> RoutingProfile {
        RoutingProfile {
            id: id.to_owned(),
            description: None,
            coder: ModelTier {
                provider: "claude".to_owned(),
                model: "claude-sonnet-5".to_owned(),
                mode: None,
            },
            prompt_version: "implement-v2".to_owned(),
            advisor: None,
            advisor_policy: None,
            recon: None,
            reviewer: None,
            review_mode: ReviewMode::None,
            code_intel_mcp,
        }
    }

    fn sample_trial(
        task: &str,
        profile: &str,
        status: TrialStatus,
        first_attempt_ok: bool,
        tokens: u64,
        cost_usd: f64,
        elapsed_ms: u128,
    ) -> TrialRecord {
        let attempts = if first_attempt_ok {
            vec![AttemptRecord {
                attempt: 1,
                coding_elapsed_ms: elapsed_ms / 2,
                coder_tokens: Some(TokenUsage {
                    input_tokens: tokens / 2,
                    output_tokens: tokens / 2,
                    cache_read_tokens: 0,
                    cache_write_tokens: 0,
                    total_tokens: tokens,
                    cost_usd,
                }),
                verification_elapsed_ms: elapsed_ms / 2,
                outcome: AttemptOutcome::Verified,
                head_sha: Some("b".repeat(40)),
                failed_stage: None,
                skipped_stages: vec![],
                detail: None,
                advisor_intervened_before: false,
            }]
        } else {
            let att1_tokens = tokens / 2;
            let att2_tokens = tokens.saturating_sub(att1_tokens);
            let att1_cost = cost_usd / 2.0;
            let att2_cost = cost_usd - att1_cost;
            vec![
                AttemptRecord {
                    attempt: 1,
                    coding_elapsed_ms: elapsed_ms / 2,
                    coder_tokens: (att1_tokens > 0 || att1_cost > 0.0).then_some(TokenUsage {
                        input_tokens: att1_tokens / 2,
                        output_tokens: att1_tokens - att1_tokens / 2,
                        cache_read_tokens: 0,
                        cache_write_tokens: 0,
                        total_tokens: att1_tokens,
                        cost_usd: att1_cost,
                    }),
                    verification_elapsed_ms: elapsed_ms / 2,
                    outcome: AttemptOutcome::VerificationFailed,
                    head_sha: None,
                    failed_stage: Some("clippy".to_owned()),
                    skipped_stages: vec![],
                    detail: Some("unused import in src/lib.rs:3".to_owned()),
                    advisor_intervened_before: false,
                },
                AttemptRecord {
                    attempt: 2,
                    coding_elapsed_ms: 100,
                    coder_tokens: (att2_tokens > 0 || att2_cost > 0.0).then_some(TokenUsage {
                        input_tokens: att2_tokens / 2,
                        output_tokens: att2_tokens - att2_tokens / 2,
                        cache_read_tokens: 0,
                        cache_write_tokens: 0,
                        total_tokens: att2_tokens,
                        cost_usd: att2_cost,
                    }),
                    verification_elapsed_ms: 100,
                    outcome: if status.is_verified() {
                        AttemptOutcome::Verified
                    } else {
                        AttemptOutcome::VerificationFailed
                    },
                    head_sha: None,
                    failed_stage: if status.is_verified() {
                        None
                    } else {
                        Some("test".to_owned())
                    },
                    skipped_stages: vec![],
                    detail: if status.is_verified() {
                        None
                    } else {
                        Some("assertion failed in test_core".to_owned())
                    },
                    advisor_intervened_before: false,
                },
            ]
        };

        TrialRecord {
            task: task.to_owned(),
            profile: profile.to_owned(),
            topology: "solo".to_owned(),
            review_mode: Some("none".to_owned()),
            repeat: 1,
            base_sha: "a".repeat(40),
            status,
            attempts,
            recon: None,
            advisor_calls: vec![],
            advisor_unstuck_retry: false,
            review: None,
            judge: None,
            total_elapsed_ms: elapsed_ms,
            error: None,
            cleanup_errors: vec![],
        }
    }

    #[test]
    fn paired_ab_recommends_adopt_reject_and_inconclusive_accurately() {
        let profiles = vec![
            sample_profile("baseline", false),
            sample_profile("code-intel", true),
        ];

        // Case 1: Challenger wins pass rate, first-pass rate, and reduces tokens/cost -> Adopt.
        let report_adopt = BenchmarkReport::build(
            "code-intel-ab".into(),
            "Code Intel A/B".into(),
            "verification".into(),
            false,
            2,
            1,
            &profiles,
            vec![
                sample_trial(
                    "t1",
                    "baseline",
                    TrialStatus::FailedVerification,
                    false,
                    20_000,
                    0.20,
                    60_000,
                ),
                sample_trial(
                    "t1",
                    "code-intel",
                    TrialStatus::Passed,
                    true,
                    12_000,
                    0.12,
                    35_000,
                ),
                sample_trial(
                    "t2",
                    "baseline",
                    TrialStatus::Passed,
                    false,
                    18_000,
                    0.18,
                    50_000,
                ),
                sample_trial(
                    "t2",
                    "code-intel",
                    TrialStatus::Passed,
                    true,
                    10_000,
                    0.10,
                    30_000,
                ),
            ],
        );
        let ab = compare_paired_ab(&report_adopt, "baseline", "code-intel");
        assert_eq!(ab.recommendation, AbRecommendation::Adopt);
        assert!(!ab.baseline_code_intel_mcp);
        assert!(ab.challenger_code_intel_mcp);
        assert_eq!(ab.matched_tasks, 2);
        assert_eq!((ab.wins, ab.ties, ab.losses), (1, 1, 0));
        assert!((ab.pass_delta_pp - 50.0).abs() < 1e-6);
        assert!((ab.first_pass_delta_pp - 100.0).abs() < 1e-6);
        assert!(ab.token_delta_pct.unwrap() < -35.0);
        assert!(ab.cost_delta_usd < 0.0);
        assert!(ab.wall_delta_ms < 0);

        // Case 2: Challenger regresses on pass rate -> Reject.
        let report_reject = BenchmarkReport::build(
            "code-intel-ab".into(),
            "Code Intel A/B".into(),
            "verification".into(),
            false,
            2,
            1,
            &profiles,
            vec![
                sample_trial(
                    "t1",
                    "baseline",
                    TrialStatus::Passed,
                    true,
                    10_000,
                    0.10,
                    30_000,
                ),
                sample_trial(
                    "t1",
                    "code-intel",
                    TrialStatus::FailedVerification,
                    false,
                    11_000,
                    0.11,
                    35_000,
                ),
            ],
        );
        let ab_rej = compare_paired_ab(&report_reject, "baseline", "code-intel");
        assert_eq!(ab_rej.recommendation, AbRecommendation::Reject);

        // Case 3: Tied pass rate, tied first-pass, negligible token delta -> Inconclusive.
        let report_tie = BenchmarkReport::build(
            "code-intel-ab".into(),
            "Code Intel A/B".into(),
            "verification".into(),
            false,
            2,
            1,
            &profiles,
            vec![
                sample_trial(
                    "t1",
                    "baseline",
                    TrialStatus::Passed,
                    true,
                    10_000,
                    0.10,
                    30_000,
                ),
                sample_trial(
                    "t1",
                    "code-intel",
                    TrialStatus::Passed,
                    true,
                    9_900,
                    0.10,
                    30_000,
                ),
            ],
        );
        let ab_tie = compare_paired_ab(&report_tie, "baseline", "code-intel");
        assert_eq!(ab_tie.recommendation, AbRecommendation::Inconclusive);
    }

    #[test]
    fn compact_to_wire_budget_strictly_honors_minimum_512_byte_cap_including_newline() {
        let profiles = vec![sample_profile("baseline", false)];
        let report = BenchmarkReport::build(
            "very-long-suite-slug-name-for-wire-budget-stress-test".into(),
            "Stress".into(),
            "verification".into(),
            false,
            2,
            1,
            &profiles,
            vec![
                sample_trial(
                    "t1",
                    "baseline",
                    TrialStatus::FailedVerification,
                    false,
                    50_000,
                    0.50,
                    90_000,
                ),
                sample_trial(
                    "t2",
                    "baseline",
                    TrialStatus::FailedVerification,
                    false,
                    40_000,
                    0.40,
                    80_000,
                ),
            ],
        );
        let outcome = BudgetedSuiteOutcome {
            report,
            trials_planned: 4,
            stop_reason: Some(BudgetStopReason::Tokens),
            elapsed_ms: 170_000,
        };
        let budget = EvalBudgetConfig {
            max_bytes: MIN_EVAL_REPORT_BYTES,
            ..EvalBudgetConfig::default()
        };
        let result = evaluate_outcome(&outcome, &budget, None);
        assert_eq!(result.verdict, EvalVerdict::BudgetExceeded);
        let wire = result.to_json_line().unwrap();
        assert!(
            wire.len() <= MIN_EVAL_REPORT_BYTES,
            "wire length {} exceeded minimum cap {}",
            wire.len(),
            MIN_EVAL_REPORT_BYTES
        );
        // Verify valid JSON line.
        let _: InLoopEvalResult = serde_json::from_str(wire.trim_end()).unwrap();

        // Worst-case escaped slug (24 NUL bytes -> 144 JSON bytes) + max-width u64 counters
        // + repeating decimal pass rates must still fit strictly within 512 bytes.
        let mut worst = InLoopEvalResult {
            verdict: EvalVerdict::BudgetExceeded,
            suite_slug: "\0".repeat(24),
            pass_rate: 1.0 / 3.0,
            first_pass_rate: 2.0 / 3.0,
            trials_completed: 999_999,
            trials_planned: 999_999,
            reasons: vec!["r".repeat(200)],
            tokens: TokenUsage {
                input_tokens: u64::MAX,
                output_tokens: u64::MAX,
                cache_read_tokens: u64::MAX,
                cache_write_tokens: u64::MAX,
                total_tokens: u64::MAX,
                cost_usd: 123456.789012345,
            },
            wall_ms: u64::MAX,
            budget_stop_reason: Some(BudgetStopReason::MaxTrials),
            transcript_excerpt: "e".repeat(500),
            ab_comparison: None,
        };
        worst.compact_to_wire_budget(MIN_EVAL_REPORT_BYTES);
        let worst_wire = worst.to_json_line().unwrap();
        assert!(
            worst_wire.len() <= MIN_EVAL_REPORT_BYTES,
            "worst-case escaped slug wire length {} exceeded {}",
            worst_wire.len(),
            MIN_EVAL_REPORT_BYTES
        );
        let _: InLoopEvalResult = serde_json::from_str(worst_wire.trim_end()).unwrap();
    }

    #[test]
    fn paired_ab_missing_challenger_telemetry_never_triggers_adopt() {
        let profiles = vec![
            sample_profile("baseline", false),
            sample_profile("code-intel", true),
        ];
        let base_trial = sample_trial(
            "t1",
            "baseline",
            TrialStatus::Passed,
            true,
            25_000,
            0.25,
            40_000,
        );
        let mut chal_trial = sample_trial(
            "t1",
            "code-intel",
            TrialStatus::Passed,
            true,
            0,
            0.0,
            40_000,
        );
        chal_trial.attempts[0].coder_tokens = None;

        let report = BenchmarkReport::build(
            "code-intel-ab".into(),
            "Code Intel A/B".into(),
            "verification".into(),
            false,
            2,
            1,
            &profiles,
            vec![base_trial, chal_trial],
        );
        let ab = compare_paired_ab(&report, "baseline", "code-intel");
        assert_eq!(ab.token_delta_pct, None);
        assert_eq!(ab.cost_delta_usd, 0.0);
        assert_eq!(ab.recommendation, AbRecommendation::Inconclusive);

        // Partial multi-attempt telemetry: both arms pass on attempt 2; baseline measures both
        // attempts, while challenger is missing attempt-1 usage -> must NOT adopt on apparent saving!
        let mut base_two = sample_trial(
            "t2",
            "baseline",
            TrialStatus::Passed,
            false,
            10_000,
            0.10,
            50_000,
        );
        base_two.attempts[1].coder_tokens = Some(TokenUsage {
            input_tokens: 5_000,
            output_tokens: 5_000,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            total_tokens: 10_000,
            cost_usd: 0.10,
        });
        let mut chal_partial = sample_trial(
            "t2",
            "code-intel",
            TrialStatus::Passed,
            false,
            10_000,
            0.10,
            50_000,
        );
        chal_partial.attempts[0].coder_tokens = None;
        chal_partial.attempts[1].coder_tokens = Some(TokenUsage {
            input_tokens: 4_000,
            output_tokens: 4_000,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            total_tokens: 8_000,
            cost_usd: 0.08,
        });
        let partial_report = BenchmarkReport::build(
            "code-intel-ab".into(),
            "Code Intel A/B".into(),
            "verification".into(),
            false,
            2,
            1,
            &profiles,
            vec![base_two, chal_partial],
        );
        let ab_partial = compare_paired_ab(&partial_report, "baseline", "code-intel");
        assert_eq!(ab_partial.token_delta_pct, None);
        assert_eq!(ab_partial.cost_delta_usd, 0.0);
        assert_eq!(ab_partial.recommendation, AbRecommendation::Inconclusive);
    }

    #[test]
    fn render_compact_text_bounded_honors_tiny_and_multibyte_caps() {
        let result = InLoopEvalResult {
            verdict: EvalVerdict::Fail,
            suite_slug: "éval-🔥-suite".to_owned(),
            pass_rate: 0.5,
            first_pass_rate: 0.25,
            trials_completed: 2,
            trials_planned: 2,
            reasons: vec!["reason 🔥 with multibyte chars — éèê".to_owned()],
            tokens: TokenUsage::default(),
            wall_ms: 4200,
            budget_stop_reason: None,
            transcript_excerpt: "🔥".repeat(50),
            ab_comparison: None,
        };
        for cap in [0usize, 1, 2, 5, 10, 17, 32, 64, 128] {
            let rendered = result.render_compact_text_bounded(cap);
            assert!(
                rendered.len() <= cap,
                "cap={cap} produced {} bytes: {rendered:?}",
                rendered.len()
            );
        }
    }

    #[test]
    fn budget_validation_rejects_invalid_values() {
        assert!(EvalBudgetConfig {
            max_tokens: Some(0),
            ..Default::default()
        }
        .validate()
        .is_err());
        assert!(EvalBudgetConfig {
            max_cost_usd: Some(-1.0),
            ..Default::default()
        }
        .validate()
        .is_err());
        assert!(EvalBudgetConfig {
            max_cost_usd: Some(f64::NAN),
            ..Default::default()
        }
        .validate()
        .is_err());
        assert!(EvalBudgetConfig {
            min_pass_rate: 1.5,
            ..Default::default()
        }
        .validate()
        .is_err());
        assert!(EvalBudgetConfig {
            max_bytes: 100,
            ..Default::default()
        }
        .validate()
        .is_err());
    }

    #[test]
    fn read_exact_capped_rejects_oversized_input_immediately() {
        let data = vec![b'x'; 2048];
        let err = read_exact_capped(Cursor::new(data), 1024, "test.json")
            .unwrap_err()
            .to_string();
        assert!(err.contains("exceeds maximum input size"));
    }

    #[cfg(unix)]
    #[test]
    fn read_capped_regular_file_rejects_fifo_and_dir_without_blocking() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("no_writer.fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("run mkfifo");
        assert!(status.success());

        assert!(read_capped_regular_file(&fifo, 1024).is_err());
        assert!(read_capped_regular_file(dir.path(), 1024).is_err());
        assert!(read_capped_regular_file(Path::new("/dev/null"), 1024).is_err());
    }
}
