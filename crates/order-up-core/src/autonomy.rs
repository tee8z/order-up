//! Fleet-adapted "Verified Autonomy" evaluation metrics for Order Up.
//!
//! A raw Bob Factor (`Code Ratio * Tasks`) saturates in an autonomous coding fleet:
//! Line Cook writes ~100% of every patch by default (`CR ≈ 1.0`), raw turn/task counts
//! reward rework loops rather than penalizing them, and human escalations (`Calls` or
//! manual route redirects) are ignored.
//!
//! This module defines the verification-gated alternative shared across local SQLite
//! analytics (`order-up-db`), HTTP/SSR/Prometheus views (`order-up-server`), and
//! multi-developer Parquet/DuckDB rollups (`order-up-fleet`):
//!
//! - **Verified Output**: Merged runs and verified changed LOC (`insertions + deletions`
//!   from each run's final `implement` attempt, avoiding double-counting across retries)
//!   backed by passing Expeditor verification and (when configured) Sous Chef review.
//! - **First-Pass Yield**: Mean `1 / retry_count` across verified runs, alongside
//!   `first_pass_merge_rate` (verified merges with `retry_count == 1`).
//! - **Unassisted Rate**: `1 - call_rate`, penalizing runs that ever required human
//!   Calls (`needs_you`, `ready`, `publication_attention`), manual route amendments,
//!   or owner PR feedback.
//! - **Fleet Efficiency**: `verified_loc_per_sandbox_minute`, `verified_loc_per_1k_tokens`,
//!   and `verified_loc_per_usd`, summing resource spend across *all* attempts and roles.

use std::collections::{BTreeMap, BTreeSet};

use crate::forge::{ForgeAuthority, PrRef, RepoPath};
use crate::scorers::QualityScoreSummary;
use serde::{Deserialize, Serialize};

/// Schema version for [`VerifiedAutonomyReport`].
pub const VERIFIED_AUTONOMY_SCHEMA_VERSION: u32 = 1;

/// Canonicalize equivalent vendor model-family aliases across stored metadata,
/// catalog vendor segments, and leaf model inference so same-family checks
/// agree regardless of slug spelling (for example `z-ai` and `zai`, or `x-ai`
/// and `xai`).
pub fn canonical_model_family(raw: &str) -> Option<String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        return None;
    }
    let canonical = match trimmed.as_str() {
        "anthropic" | "claude" => "anthropic",
        "openai" | "codex" => "openai",
        "google" | "gemini" => "google",
        "moonshot" | "moonshotai" | "moonshot-ai" => "moonshotai",
        "z-ai" | "zai" | "zhipu" | "zhipuai" | "zhipu-ai" => "zai",
        "x-ai" | "xai" | "grok" => "x-ai",
        "meta" | "meta-llama" => "meta",
        "deepseek" | "deepseek-ai" => "deepseek",
        "qwen" | "alibaba" => "qwen",
        "mistral" | "mistralai" | "mistral-ai" => "mistralai",
        "thinking-machines" | "thinkingmachines" => "thinking-machines",
        _ => return Some(trimmed),
    };
    Some(canonical.to_owned())
}

/// Infer a canonical model family from the leaf model segment of a catalog
/// slug (for example `gateway/kimi-k3-1-pro` -> `Some("moonshotai")`,
/// `gateway/glm-5-3` -> `Some("zai")`). Returns `None` for unrecognized leaves
/// so callers fail closed on unknown catalog models.
pub fn infer_catalog_leaf_family(model: &str) -> Option<&'static str> {
    let leaf = model
        .trim()
        .rsplit('/')
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_ascii_lowercase();
    infer_leaf_family(&leaf)
}

fn is_unknown_composition_model(leaf_model: &str) -> bool {
    leaf_model == "auto"
        || leaf_model.contains("orchestrator")
        || leaf_model
            .strip_prefix("gemini-")
            .is_some_and(|version| !version.starts_with(|c: char| c.is_ascii_digit()))
}

fn infer_leaf_family(leaf_model: &str) -> Option<&'static str> {
    if is_unknown_composition_model(leaf_model) {
        return None;
    }
    if leaf_model.starts_with("claude") {
        return Some("anthropic");
    }
    if leaf_model.starts_with("gpt")
        || leaf_model.starts_with("o1")
        || leaf_model.starts_with("o3")
        || leaf_model.starts_with("o4")
        || leaf_model.starts_with("codex")
    {
        return Some("openai");
    }
    if leaf_model.starts_with("gemma")
        || leaf_model
            .strip_prefix("gemini-")
            .is_some_and(|version| version.starts_with(|c: char| c.is_ascii_digit()))
    {
        return Some("google");
    }
    if leaf_model.starts_with("kimi") {
        return Some("moonshotai");
    }
    if leaf_model.starts_with("glm") {
        return Some("zai");
    }
    if leaf_model.starts_with("deepseek") {
        return Some("deepseek");
    }
    if leaf_model.starts_with("inkling") {
        return Some("thinking-machines");
    }
    if leaf_model.starts_with("qwen") {
        return Some("qwen");
    }
    if leaf_model.starts_with("llama") {
        return Some("meta");
    }
    if leaf_model.starts_with("grok") {
        return Some("x-ai");
    }
    if leaf_model.starts_with("mistral")
        || leaf_model.starts_with("mixtral")
        || leaf_model.starts_with("codestral")
        || leaf_model.starts_with("devstral")
    {
        return Some("mistralai");
    }
    None
}

/// Normalized vendor model family for a `(provider, model)` pair, honoring an
/// explicitly recorded `stored_family` (for example `coding_sessions.coder_family`)
/// when present.
pub fn infer_model_family(provider: &str, model: &str, stored_family: Option<&str>) -> String {
    if let Some(fam) = stored_family.and_then(canonical_model_family) {
        return fam;
    }

    let raw_model = model.trim().to_ascii_lowercase();
    let raw_provider = provider.trim().to_ascii_lowercase();
    let base_provider = raw_provider
        .strip_prefix("kitchen-")
        .or_else(|| raw_provider.strip_prefix("factory-"))
        .or_else(|| raw_provider.strip_prefix("shipyard-"))
        .unwrap_or(&raw_provider);

    // Catalog slugs (`openrouter/google/gemini-pro`, `anthropic/claude-opus-4`,
    // `maple/kimi-k3-1-pro`, or arbitrary OpenCode gateway aliases such as
    // `gateway/kimi-k3-1-pro`).
    let parts: Vec<&str> = raw_model.split('/').filter(|p| !p.is_empty()).collect();
    let (vendor_hint, leaf_model, is_two_part) = match parts.as_slice() {
        [_, vendor, leaf, ..] => (Some(*vendor), *leaf, false),
        [vendor, leaf] => (Some(*vendor), *leaf, true),
        [leaf] => (None, *leaf, false),
        [] => (None, "", false),
    };

    // Orchestrator / unknown-composition models (such as `gemini-pro-orchestrator`,
    // unversioned bare `gemini-pro`, or `auto`) can combine models from multiple
    // vendors regardless of the configured provider alias (even `kitchen-google`);
    // fail closed as `"unknown"` before any provider-name fallback.
    if leaf_model.contains("orchestrator")
        || (vendor_hint.is_none() && is_unknown_composition_model(leaf_model))
    {
        return "unknown".to_owned();
    }

    // Fixed-vendor CLI providers.
    match base_provider {
        "codex" | "openai" => return "openai".to_owned(),
        "claude" | "anthropic" => return "anthropic".to_owned(),
        "gemini" | "google" => return "google".to_owned(),
        "grok" | "xai" | "x-ai" => return "x-ai".to_owned(),
        _ => {}
    }

    // For 2-part slugs (`<gateway-or-vendor>/<model>`), recognize known model
    // leaves before trusting the prefix so custom OpenCode gateway names cannot
    // mask a same-family model as a distinct vendor family.
    if is_two_part {
        if let Some(fam) = infer_leaf_family(leaf_model) {
            return fam.to_owned();
        }
    }

    if let Some(v) = vendor_hint {
        if !matches!(v, "maple" | "openrouter") {
            if let Some(fam) = canonical_model_family(v) {
                return fam;
            }
        }
    }

    if let Some(fam) = infer_leaf_family(leaf_model) {
        return fam.to_owned();
    }

    if base_provider == "antigravity" || base_provider.starts_with("antigravity-") {
        return "unknown".to_owned();
    }

    canonical_model_family(base_provider).unwrap_or_else(|| "unknown".to_owned())
}

/// One terminal run's distilled observations used to accumulate Verified Autonomy.
#[derive(Debug, Clone, PartialEq)]
pub struct RunAutonomyInput {
    pub target_id: String,
    pub repository: String,
    /// Optional verified forge authority for this run (`Some("github.com")`,
    /// `Some("gitlab.example.com")`, `Some("")` for local/non-web remotes, or `None`
    /// for legacy unscoped inputs).
    pub forge_authority: Option<String>,
    /// Terminal stage (`merged`, `done`, `closed`, `failed`, `interrupted`, `cancelled`).
    pub stage: String,
    /// Whether the run landed (stage is `merged`/`done`, or recorded merged via transitions/land queue).
    pub merged: bool,
    /// URLs attached to explicit merge evidence, never inferred from completion alone.
    pub merged_pr_urls: Vec<String>,
    /// Whether the run passed Expeditor verification (`rounds.kind = 'full', outcome = 'pass'`
    /// or a recorded verification receipt).
    pub passed_expeditor: bool,
    /// Whether a Sous Chef review stage occurred (or `buzz_build_reviews` exists) for this run.
    pub review_recorded: bool,
    /// Whether Sous Chef review approved the candidate (always true when `review_recorded == false`
    /// only if no review was configured; callers should pass actual approval state).
    pub passed_sous_chef: bool,
    /// Total attempt/bounce cycles (`>= 1`). `1` means first-pass with zero rework loops.
    pub retry_count: u64,
    /// Whether the run ever required human intervention (`needs_you`/`ready`/`publication_attention`,
    /// `order_amendments`, or `pr_owner_feedback`).
    pub assisted: bool,
    /// Final `implement` attempt's diff stats (cumulative against base, never summed across retries).
    pub files_changed: Option<u64>,
    pub insertions: Option<u64>,
    pub deletions: Option<u64>,
    /// Resource consumption summed across *all* attempts and roles for this run.
    pub total_tokens: u64,
    pub total_cost_usd: f64,
    /// Non-overlapping sandbox/execution duration in minutes (`None` if unobserved).
    pub sandbox_minutes: Option<f64>,
    /// Line Cook identity (coding model).
    pub line_cook_provider: Option<String>,
    pub line_cook_model: Option<String>,
    pub line_cook_family: Option<String>,
    /// Sous Chef identity (reviewing model), if reviewed.
    pub sous_chef_provider: Option<String>,
    pub sous_chef_model: Option<String>,
    pub sous_chef_family: Option<String>,
}

impl RunAutonomyInput {
    /// Returns `true` if the run is cancelled (excluded from the `terminal_runs` denominator
    /// and tracked separately as `cancelled_runs`).
    pub fn is_cancelled(&self) -> bool {
        self.stage == "cancelled"
    }

    /// Returns `true` if the run qualifies as verified merged output:
    /// merged + passed Expeditor verification + (if review was recorded, Sous Chef approved).
    pub fn is_verified_merged(&self) -> bool {
        self.merged && self.passed_expeditor && (!self.review_recorded || self.passed_sous_chef)
    }

    /// Returns verified changed LOC (`insertions + deletions`) when diff stats are present.
    pub fn loc_changed(&self) -> Option<u64> {
        match (self.insertions, self.deletions) {
            (Some(ins), Some(del)) => Some(ins.saturating_add(del)),
            (Some(ins), None) => Some(ins),
            (None, Some(del)) => Some(del),
            (None, None) => None,
        }
    }
}

/// Verification-gated autonomy scorecard and efficiency ratios with explicit denominators.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct VerifiedAutonomyMetrics {
    /// Non-cancelled terminal runs in the window (denominator for `verified_merge_rate`).
    pub terminal_runs: u64,
    /// Cancelled runs in the window (reported separately, excluded from `terminal_runs`).
    pub cancelled_runs: u64,
    /// Merged runs backed by passing Expeditor checks and approving Sous Chef review (when run).
    pub verified_merged_runs: u64,
    /// Merged runs missing verification or review evidence (never inflate verified output).
    pub unverified_merged_runs: u64,
    /// Verified merged runs that landed on the first attempt with zero rework loops (`retry_count == 1`).
    pub first_pass_merged_runs: u64,
    /// Verified merged runs that required human intervention (`Calls`, route amendments, or owner PR feedback).
    pub assisted_verified_runs: u64,
    /// Total retry/rework cycles across verified merged runs.
    pub total_retry_cycles: u64,
    /// Verified files changed across verified merged runs with diff stats.
    pub verified_files_changed: u64,
    /// Verified inserted lines (final `implement` attempt per verified run).
    pub verified_insertions: u64,
    /// Verified deleted lines (final `implement` attempt per verified run).
    pub verified_deletions: u64,
    /// Verified changed LOC (`verified_insertions + verified_deletions`).
    pub verified_loc: u64,
    /// Number of verified merged runs that recorded diff LOC stats.
    pub runs_with_loc: u64,
    /// Total tokens spent across all attempts and roles for all non-cancelled runs in scope.
    pub total_tokens: u64,
    /// Total USD cost across all attempts and roles for all non-cancelled runs in scope.
    pub total_cost_usd: f64,
    /// Distinct repository-bound GitHub PRs with explicit merge evidence.
    #[serde(default)]
    pub merged_prs: u64,
    /// Non-cancelled terminal runs with at least one positive reported cost.
    #[serde(default)]
    pub runs_with_reported_cost: u64,
    /// Reported spend including failed runs and retries, per distinct merged PR.
    #[serde(default)]
    pub reported_cost_per_merged_pr_usd: Option<f64>,
    /// Total sandbox/execution minutes across all non-cancelled runs in scope.
    pub total_sandbox_minutes: f64,
    /// Number of non-cancelled runs with observed sandbox/execution time.
    pub runs_with_sandbox_time: u64,
    /// `verified_merged_runs / terminal_runs` (`0.0..=1.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_merge_rate: Option<f64>,
    /// `first_pass_merged_runs / verified_merged_runs` (`0.0..=1.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_pass_merge_rate: Option<f64>,
    /// Mean `1 / retry_count` across verified merged runs (`0.0..=1.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_pass_yield: Option<f64>,
    /// `assisted_verified_runs / verified_merged_runs` (`0.0..=1.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_rate: Option<f64>,
    /// `1 - call_rate` (`0.0..=1.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unassisted_rate: Option<f64>,
    /// Composite Verified Autonomy score:
    /// `verified_merge_rate * first_pass_yield * unassisted_rate` (`0.0..=1.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_autonomy_score: Option<f64>,
    /// `verified_loc / total_sandbox_minutes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_loc_per_sandbox_minute: Option<f64>,
    /// `verified_loc / (total_tokens / 1000.0)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_loc_per_1k_tokens: Option<f64>,
    /// `verified_loc / total_cost_usd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_loc_per_usd: Option<f64>,
}

/// Verified Autonomy metrics grouped by target / repository.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RepoAutonomyRow {
    pub target_id: String,
    pub repository: String,
    pub metrics: VerifiedAutonomyMetrics,
}

/// Verified Autonomy metrics grouped by Line Cook model family.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelFamilyAutonomyRow {
    pub family: String,
    pub metrics: VerifiedAutonomyMetrics,
}

/// Verified Autonomy metrics grouped by Line Cook × Sous Chef pairing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelPairingAutonomyRow {
    pub line_cook_provider: String,
    pub line_cook_model: String,
    pub line_cook_family: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sous_chef_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sous_chef_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sous_chef_family: Option<String>,
    /// `true` when both Line Cook and Sous Chef are recorded and belong to distinct model families.
    pub cross_model: bool,
    pub metrics: VerifiedAutonomyMetrics,
}

/// A UTC calendar week clipped to the report window and available telemetry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InterruptionWeek {
    pub start: String,
    pub end_exclusive: String,
    pub completed: u64,
    pub interruptions: u64,
    pub completed_per_interruption: Option<f64>,
}

/// Complete Verified Autonomy analytics report returned by `/api/v1/autonomy`
/// and embedded in `FleetAnalytics.autonomy`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VerifiedAutonomyReport {
    pub schema_version: u32,
    pub observed_at: String,
    pub window_days: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_filter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository_filter: Option<String>,
    pub overall: VerifiedAutonomyMetrics,
    pub by_repository: Vec<RepoAutonomyRow>,
    pub by_line_cook_family: Vec<ModelFamilyAutonomyRow>,
    pub by_pairing: Vec<ModelPairingAutonomyRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality_scores: Option<QualityScoreSummary>,
    /// Local, unfiltered reports only. Missing history must never look like quiet weeks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interruption_weeks: Option<Vec<InterruptionWeek>>,
}

/// Streaming accumulator for one [`VerifiedAutonomyMetrics`] bucket.
#[derive(Debug, Clone, Default)]
pub struct VerifiedAutonomyAccumulator {
    terminal_runs: u64,
    cancelled_runs: u64,
    verified_merged_runs: u64,
    unverified_merged_runs: u64,
    first_pass_merged_runs: u64,
    assisted_verified_runs: u64,
    total_retry_cycles: u64,
    reciprocal_retry_sum: f64,
    verified_files_changed: u64,
    verified_insertions: u64,
    verified_deletions: u64,
    verified_loc: u64,
    runs_with_loc: u64,
    total_tokens: u64,
    total_cost_usd: f64,
    merged_prs: BTreeSet<String>,
    runs_with_reported_cost: u64,
    total_sandbox_minutes: f64,
    runs_with_sandbox_time: u64,
}

fn canonical_merged_prs(run: &RunAutonomyInput) -> Vec<String> {
    let Some(expected_repo) = RepoPath::parse(&run.repository) else {
        return Vec::new();
    };
    let expected_auth = match run.forge_authority.as_deref().map(str::trim) {
        Some(raw) => match ForgeAuthority::parse(raw) {
            Some(auth) => Some(auth),
            // A run that recorded provenance but no usable authority fails closed: no
            // merged PR URL can be attributed to it.
            None => return Vec::new(),
        },
        None => None,
    };
    let mut out = Vec::new();
    for raw in &run.merged_pr_urls {
        let Some(pr) = PrRef::parse(raw) else {
            continue;
        };
        if pr.repo().path() != &expected_repo {
            continue;
        }
        if let Some(auth) = &expected_auth {
            if pr.repo().authority() != auth {
                continue;
            }
        }
        out.push(pr.identity_key());
    }
    out
}

impl VerifiedAutonomyAccumulator {
    /// Incorporates one terminal run into this bucket.
    pub fn push(&mut self, run: &RunAutonomyInput) {
        if run.is_cancelled() {
            self.cancelled_runs = self.cancelled_runs.saturating_add(1);
            return;
        }
        let merged_prs = canonical_merged_prs(run);
        self.push_with_merged_prs(run, &merged_prs);
    }

    fn push_with_merged_prs(&mut self, run: &RunAutonomyInput, merged_prs: &[String]) {
        if run.is_cancelled() {
            self.cancelled_runs = self.cancelled_runs.saturating_add(1);
            return;
        }

        self.terminal_runs = self.terminal_runs.saturating_add(1);
        self.total_tokens = self.total_tokens.saturating_add(run.total_tokens);
        if run.total_cost_usd.is_finite() && run.total_cost_usd > 0.0 {
            self.total_cost_usd += run.total_cost_usd;
            self.runs_with_reported_cost += 1;
        }
        for url in merged_prs {
            if !self.merged_prs.contains(url.as_str()) {
                self.merged_prs.insert(url.clone());
            }
        }
        if let Some(mins) = run.sandbox_minutes.filter(|m| m.is_finite() && *m > 0.0) {
            self.total_sandbox_minutes += mins;
            self.runs_with_sandbox_time = self.runs_with_sandbox_time.saturating_add(1);
        }

        if run.is_verified_merged() {
            let retries = run.retry_count.max(1);
            self.verified_merged_runs = self.verified_merged_runs.saturating_add(1);
            self.total_retry_cycles = self.total_retry_cycles.saturating_add(retries);
            self.reciprocal_retry_sum += 1.0 / (retries as f64);
            if retries == 1 {
                self.first_pass_merged_runs = self.first_pass_merged_runs.saturating_add(1);
            }
            if run.assisted {
                self.assisted_verified_runs = self.assisted_verified_runs.saturating_add(1);
            }
            if let Some(loc) = run.loc_changed() {
                self.runs_with_loc = self.runs_with_loc.saturating_add(1);
                self.verified_files_changed = self
                    .verified_files_changed
                    .saturating_add(run.files_changed.unwrap_or(0));
                self.verified_insertions = self
                    .verified_insertions
                    .saturating_add(run.insertions.unwrap_or(0));
                self.verified_deletions = self
                    .verified_deletions
                    .saturating_add(run.deletions.unwrap_or(0));
                self.verified_loc = self.verified_loc.saturating_add(loc);
            }
        } else if run.merged {
            self.unverified_merged_runs = self.unverified_merged_runs.saturating_add(1);
        }
    }

    /// Finalizes all derived ratios using deterministic rounding (4 decimal places for
    /// unit-interval rates, 2 decimal places for efficiency ratios).
    pub fn finish(&self) -> VerifiedAutonomyMetrics {
        let verified_merge_rate = if self.terminal_runs > 0 {
            Some(round4(
                self.verified_merged_runs as f64 / self.terminal_runs as f64,
            ))
        } else {
            None
        };

        let (first_pass_merge_rate, first_pass_yield, call_rate, unassisted_rate) =
            if self.verified_merged_runs > 0 {
                let denom = self.verified_merged_runs as f64;
                let fpmr = round4(self.first_pass_merged_runs as f64 / denom);
                let fpy = round4(self.reciprocal_retry_sum / denom);
                let cr = round4(self.assisted_verified_runs as f64 / denom);
                let ur = round4((1.0 - (self.assisted_verified_runs as f64 / denom)).max(0.0));
                (Some(fpmr), Some(fpy), Some(cr), Some(ur))
            } else {
                (None, None, None, None)
            };

        let verified_autonomy_score = match (verified_merge_rate, first_pass_yield, unassisted_rate)
        {
            (Some(vmr), Some(fpy), Some(ur)) => Some(round4((vmr * fpy * ur).clamp(0.0, 1.0))),
            (Some(_), None, None) if self.terminal_runs > 0 => Some(0.0),
            _ => None,
        };

        let verified_loc_per_sandbox_minute =
            if self.runs_with_loc > 0 && self.total_sandbox_minutes > 0.0 {
                Some(round2(
                    self.verified_loc as f64 / self.total_sandbox_minutes,
                ))
            } else {
                None
            };
        let verified_loc_per_1k_tokens = if self.runs_with_loc > 0 && self.total_tokens > 0 {
            Some(round2(
                self.verified_loc as f64 / (self.total_tokens as f64 / 1000.0),
            ))
        } else {
            None
        };
        let verified_loc_per_usd = if self.runs_with_loc > 0 && self.total_cost_usd > 0.0 {
            Some(round2(self.verified_loc as f64 / self.total_cost_usd))
        } else {
            None
        };

        VerifiedAutonomyMetrics {
            terminal_runs: self.terminal_runs,
            cancelled_runs: self.cancelled_runs,
            verified_merged_runs: self.verified_merged_runs,
            unverified_merged_runs: self.unverified_merged_runs,
            first_pass_merged_runs: self.first_pass_merged_runs,
            assisted_verified_runs: self.assisted_verified_runs,
            total_retry_cycles: self.total_retry_cycles,
            verified_files_changed: self.verified_files_changed,
            verified_insertions: self.verified_insertions,
            verified_deletions: self.verified_deletions,
            verified_loc: self.verified_loc,
            runs_with_loc: self.runs_with_loc,
            total_tokens: self.total_tokens,
            total_cost_usd: round4(self.total_cost_usd),
            merged_prs: self.merged_prs.len() as u64,
            runs_with_reported_cost: self.runs_with_reported_cost,
            reported_cost_per_merged_pr_usd: (!self.merged_prs.is_empty()
                && self.total_cost_usd > 0.0)
                .then(|| round4(self.total_cost_usd / self.merged_prs.len() as f64)),
            total_sandbox_minutes: round2(self.total_sandbox_minutes),
            runs_with_sandbox_time: self.runs_with_sandbox_time,
            verified_merge_rate,
            first_pass_merge_rate,
            first_pass_yield,
            call_rate,
            unassisted_rate,
            verified_autonomy_score,
            verified_loc_per_sandbox_minute,
            verified_loc_per_1k_tokens,
            verified_loc_per_usd,
        }
    }
}

type BorrowedPairingKey<'a> = (
    &'a str,
    &'a str,
    String,
    Option<&'a str>,
    Option<&'a str>,
    Option<String>,
);

/// Builds a complete [`VerifiedAutonomyReport`] from normalized run inputs.
pub fn build_verified_autonomy_report(
    runs: &[RunAutonomyInput],
    observed_at: String,
    window_days: i64,
    target_filter: Option<String>,
    repository_filter: Option<String>,
) -> VerifiedAutonomyReport {
    let mut overall = VerifiedAutonomyAccumulator::default();
    let mut by_repo: BTreeMap<(&str, &str), VerifiedAutonomyAccumulator> = BTreeMap::new();
    let mut by_family: BTreeMap<String, VerifiedAutonomyAccumulator> = BTreeMap::new();
    let mut by_pairing: BTreeMap<BorrowedPairingKey<'_>, VerifiedAutonomyAccumulator> =
        BTreeMap::new();

    for run in runs {
        let merged_prs = if run.is_cancelled() {
            Vec::new()
        } else {
            canonical_merged_prs(run)
        };
        overall.push_with_merged_prs(run, &merged_prs);
        by_repo
            .entry((run.target_id.as_str(), run.repository.as_str()))
            .or_default()
            .push_with_merged_prs(run, &merged_prs);

        if let (Some(lc_provider), Some(lc_model)) = (
            run.line_cook_provider
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
            run.line_cook_model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        ) {
            let lc_family =
                infer_model_family(lc_provider, lc_model, run.line_cook_family.as_deref());
            if let Some(acc) = by_family.get_mut(lc_family.as_str()) {
                acc.push_with_merged_prs(run, &merged_prs);
            } else {
                let mut acc = VerifiedAutonomyAccumulator::default();
                acc.push_with_merged_prs(run, &merged_prs);
                by_family.insert(lc_family.clone(), acc);
            }

            let sc_provider = run
                .sous_chef_provider
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let sc_model = run
                .sous_chef_model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let sc_family = match (sc_provider, sc_model) {
                (Some(p), Some(m)) => {
                    Some(infer_model_family(p, m, run.sous_chef_family.as_deref()))
                }
                (Some(p), None) => Some(infer_model_family(p, "", run.sous_chef_family.as_deref())),
                _ => run
                    .sous_chef_family
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_ascii_lowercase),
            };

            let key: BorrowedPairingKey<'_> = (
                lc_provider,
                lc_model,
                lc_family,
                sc_provider,
                sc_model,
                sc_family,
            );
            by_pairing
                .entry(key)
                .or_default()
                .push_with_merged_prs(run, &merged_prs);
        }
    }

    let mut by_repository: Vec<RepoAutonomyRow> = by_repo
        .into_iter()
        .map(|((target_id, repository), acc)| RepoAutonomyRow {
            target_id: target_id.to_owned(),
            repository: repository.to_owned(),
            metrics: acc.finish(),
        })
        .collect();
    by_repository.sort_by(|a, b| {
        b.metrics
            .verified_merged_runs
            .cmp(&a.metrics.verified_merged_runs)
            .then_with(|| b.metrics.terminal_runs.cmp(&a.metrics.terminal_runs))
            .then_with(|| a.repository.cmp(&b.repository))
            .then_with(|| a.target_id.cmp(&b.target_id))
    });

    let mut by_line_cook_family: Vec<ModelFamilyAutonomyRow> = by_family
        .into_iter()
        .map(|(family, acc)| ModelFamilyAutonomyRow {
            family,
            metrics: acc.finish(),
        })
        .collect();
    by_line_cook_family.sort_by(|a, b| {
        b.metrics
            .verified_merged_runs
            .cmp(&a.metrics.verified_merged_runs)
            .then_with(|| a.family.cmp(&b.family))
    });

    let mut by_pairing_rows: Vec<ModelPairingAutonomyRow> = by_pairing
        .into_iter()
        .map(
            |(
                (
                    line_cook_provider,
                    line_cook_model,
                    line_cook_family,
                    sous_chef_provider,
                    sous_chef_model,
                    sous_chef_family,
                ),
                acc,
            )| {
                let cross_model = sous_chef_family
                    .as_deref()
                    .is_some_and(|sc| !sc.is_empty() && sc != line_cook_family);
                ModelPairingAutonomyRow {
                    line_cook_provider: line_cook_provider.to_owned(),
                    line_cook_model: line_cook_model.to_owned(),
                    line_cook_family,
                    sous_chef_provider: sous_chef_provider.map(str::to_owned),
                    sous_chef_model: sous_chef_model.map(str::to_owned),
                    sous_chef_family,
                    cross_model,
                    metrics: acc.finish(),
                }
            },
        )
        .collect();
    by_pairing_rows.sort_by(|a, b| {
        b.metrics
            .verified_merged_runs
            .cmp(&a.metrics.verified_merged_runs)
            .then_with(|| b.metrics.terminal_runs.cmp(&a.metrics.terminal_runs))
            .then_with(|| a.line_cook_family.cmp(&b.line_cook_family))
            .then_with(|| a.line_cook_model.cmp(&b.line_cook_model))
            .then_with(|| a.sous_chef_model.cmp(&b.sous_chef_model))
    });

    VerifiedAutonomyReport {
        schema_version: VERIFIED_AUTONOMY_SCHEMA_VERSION,
        observed_at,
        window_days,
        target_filter,
        repository_filter,
        overall: overall.finish(),
        by_repository,
        by_line_cook_family,
        by_pairing: by_pairing_rows,
        quality_scores: None,
        interruption_weeks: None,
    }
}

fn round2(v: f64) -> f64 {
    if v.is_finite() {
        (v * 100.0).round() / 100.0
    } else {
        0.0
    }
}

fn round4(v: f64) -> f64 {
    if v.is_finite() {
        (v * 10_000.0).round() / 10_000.0
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_run() -> RunAutonomyInput {
        RunAutonomyInput {
            target_id: "order-up".into(),
            repository: "tee8z/order-up".into(),
            forge_authority: None,
            stage: "merged".into(),
            merged: true,
            merged_pr_urls: vec![],
            passed_expeditor: true,
            review_recorded: true,
            passed_sous_chef: true,
            retry_count: 1,
            assisted: false,
            files_changed: Some(3),
            insertions: Some(80),
            deletions: Some(20),
            total_tokens: 50_000,
            total_cost_usd: 0.50,
            sandbox_minutes: Some(5.0),
            line_cook_provider: Some("kitchen-claude".into()),
            line_cook_model: Some("claude-opus-5-5".into()),
            line_cook_family: None,
            sous_chef_provider: Some("kitchen-codex".into()),
            sous_chef_model: Some("gpt-5.3-codex".into()),
            sous_chef_family: None,
        }
    }

    #[test]
    fn reported_spend_counts_failed_work_and_deduplicates_only_repo_bound_merges() {
        let mut bucket = VerifiedAutonomyAccumulator::default();
        let mut run = sample_run();
        run.stage = "failed".into();
        run.merged = false;
        bucket.push(&run);
        assert_eq!(bucket.finish().reported_cost_per_merged_pr_usd, None);

        let mut run = sample_run();
        run.merged_pr_urls = vec![
            "https://github.com/Tee8z/Order-Up/pull/1".into(),
            "https://github.com/other/order-up/pull/2".into(),
            "https://github.com/tee8z/order-up/pull/0".into(),
        ];
        bucket.push(&run);
        run.merged_pr_urls = vec!["https://github.com/tee8z/order-up/pull/1".into()];
        bucket.push(&run);
        run.stage = "cancelled".into();
        run.merged_pr_urls = vec!["https://github.com/tee8z/order-up/pull/2".into()];
        bucket.push(&run);
        let metrics = bucket.finish();
        assert_eq!(metrics.merged_prs, 1);
        assert_eq!(metrics.runs_with_reported_cost, 3);
        assert_eq!(metrics.reported_cost_per_merged_pr_usd, Some(1.5));

        run.stage = "merged".into();
        run.total_cost_usd = 0.0;
        let mut unpriced = VerifiedAutonomyAccumulator::default();
        unpriced.push(&run);
        assert_eq!(unpriced.finish().reported_cost_per_merged_pr_usd, None);
        bucket.push(&run);
        assert_eq!(bucket.finish().reported_cost_per_merged_pr_usd, Some(0.75));
        assert_eq!(bucket.finish().runs_with_reported_cost, 3);
    }

    #[test]
    fn older_autonomy_reports_have_no_reported_pr_cost() {
        let mut json = serde_json::to_value(VerifiedAutonomyMetrics::default()).unwrap();
        for field in [
            "merged_prs",
            "runs_with_reported_cost",
            "reported_cost_per_merged_pr_usd",
        ] {
            json.as_object_mut().unwrap().remove(field);
        }
        let metrics: VerifiedAutonomyMetrics = serde_json::from_value(json).unwrap();
        assert_eq!(metrics, VerifiedAutonomyMetrics::default());
    }

    #[test]
    fn infer_model_family_handles_providers_and_catalog_slugs() {
        assert_eq!(
            infer_model_family("kitchen-claude", "claude-opus-5-5", None),
            "anthropic"
        );
        assert_eq!(
            infer_model_family("kitchen-codex", "gpt-5.3-codex", None),
            "openai"
        );
        assert_eq!(
            infer_model_family("kitchen-antigravity", "gemini-4-neon", None),
            "google"
        );
        for provider_alias in [
            "kitchen-antigravity",
            "kitchen-antigravity-real",
            "kitchen-google",
            "kitchen-custom",
        ] {
            for unknown_model in ["gemini-pro-orchestrator", "gemini-pro"] {
                assert_eq!(
                    infer_model_family(provider_alias, unknown_model, None),
                    "unknown",
                    "expected unknown for ({provider_alias}, {unknown_model})"
                );
            }
        }
        assert_eq!(
            infer_model_family("kitchen-antigravity-real", "gemini-4-neon", None),
            "google"
        );
        assert_eq!(
            infer_model_family("kitchen-openrouter", "openrouter/google/gemini-pro", None),
            "google"
        );
        assert_eq!(
            infer_model_family("kitchen-maple", "maple/kimi-k3-1-pro", None),
            "moonshotai"
        );
        assert_eq!(
            infer_model_family("kitchen-maple", "maple/glm-5-3", None),
            "zai"
        );
        assert_eq!(
            infer_model_family("kitchen-maple", "maple/deepseek-v4-1-flash-1214", None),
            "deepseek"
        );
        assert_eq!(
            infer_model_family("kitchen-maple", "maple/inkling-2-small", None),
            "thinking-machines"
        );
        // Arbitrary OpenCode gateway prefixes must not mask recognized model leaves.
        assert_eq!(
            infer_model_family("kitchen-gateway", "gateway/kimi-k3-1-pro", None),
            "moonshotai"
        );
        assert_eq!(
            infer_model_family("kitchen-gateway", "corp-proxy/glm-5-3", None),
            "zai"
        );
        assert_eq!(
            infer_model_family("kitchen-gateway", "local-gw/claude-sonnet-5-5", None),
            "anthropic"
        );
        assert_eq!(
            infer_model_family("kitchen-gateway", "acme/proprietary-model", None),
            "acme"
        );
        // Equivalent vendor family aliases normalize identically across stored,
        // 3-part catalog, and 2-part gateway paths.
        assert_eq!(
            infer_model_family("kitchen-openrouter", "openrouter/z-ai/glm-5-3", None),
            "zai"
        );
        assert_eq!(
            infer_model_family(
                "kitchen-openrouter",
                "openrouter/z-ai/glm-5-3",
                Some("z-ai")
            ),
            "zai"
        );
        assert_eq!(
            infer_model_family(
                "kitchen-openrouter",
                "openrouter/meta-llama/llama-4-scout",
                None
            ),
            "meta"
        );
        assert_eq!(
            infer_model_family("kitchen-gateway", "gateway/llama-4-maverick", None),
            "meta"
        );
        assert_eq!(
            infer_model_family("custom", "any", Some("OpenAI")),
            "openai"
        );
    }

    #[test]
    fn perfect_first_pass_unassisted_run_scores_one() {
        let report = build_verified_autonomy_report(
            &[sample_run()],
            "2026-12-17T12:00:00+00:00".into(),
            30,
            None,
            None,
        );
        let m = &report.overall;
        assert_eq!(m.terminal_runs, 1);
        assert_eq!(m.verified_merged_runs, 1);
        assert_eq!(m.first_pass_merged_runs, 1);
        assert_eq!(m.assisted_verified_runs, 0);
        assert_eq!(m.verified_loc, 100);
        assert_eq!(m.verified_merge_rate, Some(1.0));
        assert_eq!(m.first_pass_yield, Some(1.0));
        assert_eq!(m.unassisted_rate, Some(1.0));
        assert_eq!(m.verified_autonomy_score, Some(1.0));
        assert_eq!(m.verified_loc_per_sandbox_minute, Some(20.0));
        assert_eq!(m.verified_loc_per_1k_tokens, Some(2.0));
        assert_eq!(m.verified_loc_per_usd, Some(200.0));

        assert_eq!(report.by_pairing.len(), 1);
        assert!(report.by_pairing[0].cross_model);
        assert_eq!(report.by_pairing[0].line_cook_family, "anthropic");
        assert_eq!(
            report.by_pairing[0].sous_chef_family.as_deref(),
            Some("openai")
        );
    }

    #[test]
    fn retries_calls_failed_and_unverified_merges_penalize_score_while_cancelled_excluded() {
        let r1 = sample_run(); // verified, 1st pass, unassisted -> yield 1.0
        let mut r2 = sample_run(); // verified, 2 retries, assisted -> yield 0.5
        r2.retry_count = 2;
        r2.assisted = true;
        r2.insertions = Some(40);
        r2.deletions = Some(10);
        r2.total_tokens = 100_000;
        r2.sandbox_minutes = Some(10.0);

        let mut r3 = sample_run(); // merged WITHOUT expeditor pass -> unverified
        r3.passed_expeditor = false;
        r3.insertions = Some(500);

        let mut r4 = sample_run(); // failed terminal run
        r4.stage = "failed".into();
        r4.merged = false;
        r4.passed_expeditor = false;

        let mut r5 = sample_run(); // cancelled -> excluded from terminal_runs
        r5.stage = "cancelled".into();
        r5.merged = false;

        let report = build_verified_autonomy_report(
            &[r1, r2, r3, r4, r5],
            "2026-12-17T12:00:00+00:00".into(),
            30,
            None,
            None,
        );
        let m = &report.overall;
        assert_eq!(m.terminal_runs, 4);
        assert_eq!(m.cancelled_runs, 1);
        assert_eq!(m.verified_merged_runs, 2);
        assert_eq!(m.unverified_merged_runs, 1);
        assert_eq!(m.first_pass_merged_runs, 1);
        assert_eq!(m.assisted_verified_runs, 1);
        // Only verified runs contribute LOC (100 + 50 = 150, excluding r3's unverified 500)
        assert_eq!(m.verified_loc, 150);
        assert_eq!(m.verified_merge_rate, Some(0.5)); // 2 / 4
        assert_eq!(m.first_pass_yield, Some(0.75)); // (1.0 + 0.5) / 2
        assert_eq!(m.unassisted_rate, Some(0.5)); // 1 - (1 / 2)
        assert_eq!(m.verified_autonomy_score, Some(0.1875)); // 0.5 * 0.75 * 0.5
                                                             // Total tokens includes failed + unverified runs (50k + 100k + 50k + 50k = 250k)
        assert_eq!(m.total_tokens, 250_000);
        assert_eq!(m.verified_loc_per_1k_tokens, Some(0.6)); // 150 / 250
    }

    #[test]
    fn empty_window_returns_none_ratios() {
        let report =
            build_verified_autonomy_report(&[], "2026-12-17T12:00:00+00:00".into(), 30, None, None);
        assert_eq!(report.overall.terminal_runs, 0);
        assert_eq!(report.overall.verified_autonomy_score, None);
        assert_eq!(report.overall.first_pass_yield, None);
        assert_eq!(report.overall.unassisted_rate, None);
    }

    #[test]
    fn canonical_merged_prs_without_authority_matches_by_repository() {
        let mut run = sample_run();
        run.repository = "Tee8z/Order-Up".into();
        run.forge_authority = None;
        run.merged_pr_urls = vec![
            "https://github.com/tee8z/order-up/pull/1".into(),
            "https://gitlab.example.com:8443/Tee8z/Order-Up/-/merge_requests/2".into(),
            "https://github.com/other/order-up/pull/3".into(),
            "not-a-pr-url".into(),
        ];
        assert_eq!(
            canonical_merged_prs(&run),
            vec![
                "github.com/tee8z/order-up/pull/1".to_owned(),
                "gitlab.example.com:8443/tee8z/order-up/mr/2".to_owned(),
            ]
        );
    }

    #[test]
    fn canonical_merged_prs_with_authority_enforces_host_and_fails_closed() {
        let mut run = sample_run();
        run.merged_pr_urls = vec![
            "https://github.com/tee8z/order-up/pull/1".into(),
            "https://gitlab.example.com:8443/tee8z/order-up/-/merge_requests/2".into(),
        ];

        run.forge_authority = Some(" GitLab.Example.com:8443 ".into());
        assert_eq!(
            canonical_merged_prs(&run),
            vec!["gitlab.example.com:8443/tee8z/order-up/mr/2".to_owned()]
        );

        for invalid in [
            "",
            "   ",
            "user@github.com",
            "git hub.com",
            "github.com/acme",
        ] {
            run.forge_authority = Some(invalid.into());
            assert!(
                canonical_merged_prs(&run).is_empty(),
                "expected fail-closed for forge_authority={invalid:?}"
            );
        }
    }
}
