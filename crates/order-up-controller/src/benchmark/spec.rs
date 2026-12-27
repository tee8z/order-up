//! Benchmark suite, pinned-SHA task, and routing-profile (topology) manifest schemas.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};

use super::yaml::parse_yaml_to_value;
use crate::config::{is_valid_model_id, AgentPolicy};

pub const BENCHMARK_SCHEMA_VERSION: u32 = 1;
/// Matches `order-up-verifier`'s attempt identity contract (`1..=3`).
pub const MAX_BENCHMARK_ATTEMPTS: u8 = 3;
pub const MAX_BENCHMARK_REPEATS: usize = 20;
pub const MAX_ADVISOR_CALLS: u8 = 5;

/// Valid lowercase slug: starts with `[a-z0-9]`, followed by `[a-z0-9-_]`, max 64 chars.
pub fn is_valid_slug(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(*b, b'-' | b'_'))
}

/// Exact 40-character lowercase hexadecimal Git commit SHA.
pub fn is_hex40(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Provider + model binding for one tier (`coder`, `advisor`, `recon`, or `reviewer`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelTier {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
}

impl ModelTier {
    pub fn validate(&self, role_label: &str) -> Result<()> {
        ensure!(
            !self.provider.trim().is_empty() && !self.provider.starts_with('-'),
            "{role_label}.provider must be a non-empty provider name"
        );
        ensure!(
            is_valid_model_id(&self.model),
            "{role_label}.model `{}` is not a valid model id",
            self.model
        );
        if let Some(ref mode) = self.mode {
            ensure!(
                !mode.trim().is_empty() && !mode.starts_with('-'),
                "{role_label}.mode must be non-empty when set"
            );
        }
        Ok(())
    }

    pub fn validate_read_only(&self, role_label: &str) -> Result<()> {
        self.validate(role_label)?;
        if let Some(ref mode) = self.mode {
            ensure!(
                matches!(mode.as_str(), "read-only" | "plan"),
                "{role_label}.mode `{mode}` must be a read-only mode (`read-only` or `plan`)"
            );
        }
        Ok(())
    }
}

/// High-leverage checkpoints where the on-call advisor may be consulted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdvisorCheckpoint {
    /// Before the coder begins editing, critique/lock the implementation plan.
    PlanLock,
    /// When verification fails across retries, diagnose the failure before the next attempt.
    RepeatedError,
    /// After the coder produces a candidate diff and before verification/review, sanity-check it.
    PreDone,
}

impl AdvisorCheckpoint {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PlanLock => "plan_lock",
            Self::RepeatedError => "repeated_error",
            Self::PreDone => "pre_done",
        }
    }

    /// Checkpoint-specific advisory stance injected into advisor prompts.
    ///
    /// `PlanLock` and `RepeatedError` intentionally resist anchoring on the
    /// coder's framing (falsifying assumptions before coding or rejecting a
    /// failing root-cause hypothesis), while `PreDone` stays focused on
    /// concrete diff gaps against task criteria.
    pub fn prompt_directive(self) -> &'static str {
        match self {
            Self::PlanLock => {
                "Checkpoint stance: Do not defer to or rubber-stamp the coder's current plan or \
                 recon framing. Actively try to falsify its assumptions, surface missing \
                 invariants or edge cases, and propose a simpler or structurally stronger \
                 alternative design when warranted. Ground every critique and recommendation in \
                 the task criteria and repository code."
            }
            Self::RepeatedError => {
                "Checkpoint stance: Verification has failed (and may have failed across prior \
                 attempts). Treat the coder's current diagnosis and framing with skepticism — \
                 assume the current root-cause theory or approach may be wrong, do not patch over \
                 symptoms, and look for an alternative root cause or structurally different fix \
                 supported by the error tail, diff, and repository code."
            }
            Self::PreDone => {
                "Checkpoint stance: Check the candidate diff independently against the task \
                 criteria and repository invariants, and call out concrete missing edge cases, \
                 regressions, or unverified assumptions before verification and review."
            }
        }
    }
}

fn default_advisor_max_calls() -> u8 {
    3
}

fn default_advisor_checkpoints() -> Vec<AdvisorCheckpoint> {
    vec![
        AdvisorCheckpoint::PlanLock,
        AdvisorCheckpoint::RepeatedError,
        AdvisorCheckpoint::PreDone,
    ]
}

/// Policy controlling when and how an on-call advisor participates in a benchmark trial.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdvisorPolicy {
    #[serde(default = "default_advisor_max_calls")]
    pub max_calls: u8,
    #[serde(default = "default_advisor_checkpoints")]
    pub checkpoints: Vec<AdvisorCheckpoint>,
    #[serde(default)]
    pub require_other_family: bool,
}

impl Default for AdvisorPolicy {
    fn default() -> Self {
        Self {
            max_calls: default_advisor_max_calls(),
            checkpoints: default_advisor_checkpoints(),
            require_other_family: false,
        }
    }
}

impl AdvisorPolicy {
    pub fn has_checkpoint(&self, cp: AdvisorCheckpoint) -> bool {
        self.checkpoints.contains(&cp)
    }

    pub fn validate(&self, profile_id: &str) -> Result<()> {
        ensure!(
            (1..=MAX_ADVISOR_CALLS).contains(&self.max_calls),
            "profile `{profile_id}` advisor_policy.max_calls must be in 1..={MAX_ADVISOR_CALLS}"
        );
        ensure!(
            !self.checkpoints.is_empty(),
            "profile `{profile_id}` advisor_policy.checkpoints cannot be empty"
        );
        let mut seen = BTreeSet::new();
        for cp in &self.checkpoints {
            ensure!(
                seen.insert(*cp),
                "profile `{profile_id}` has duplicate advisor checkpoint `{}`",
                cp.as_str()
            );
        }
        Ok(())
    }
}

/// Review execution mode for one routing profile inside a benchmark matrix.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewMode {
    /// Fresh independent reviewer session (default).
    #[default]
    Independent,
    /// Dedicated read-only self-introspection turn using the coder's own provider/model.
    SelfIntrospection,
    /// Skip review for this profile (baseline or trivial-change control).
    None,
}

impl ReviewMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Independent => "independent",
            Self::SelfIntrospection => "self_introspection",
            Self::None => "none",
        }
    }
}

/// Difficulty tier prior for balancing benchmark suites across task complexity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskDifficulty {
    Easy,
    Medium,
    Hard,
}

impl TaskDifficulty {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Easy => "easy",
            Self::Medium => "medium",
            Self::Hard => "hard",
        }
    }
}

fn default_rubric_weight() -> u32 {
    1
}

/// Weighted qualitative criterion graded by the optional rubric LLM-as-a-judge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RubricCriterion {
    pub id: String,
    pub description: String,
    #[serde(default = "default_rubric_weight")]
    pub weight: u32,
}

/// One matrix entry comparing either a solo `(coder, prompt_version)` baseline or a
/// multi-tier topology `(coder, advisor, advisor_policy, recon, prompt_version)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingProfile {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub coder: ModelTier,
    pub prompt_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advisor: Option<ModelTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advisor_policy: Option<AdvisorPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recon: Option<ModelTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer: Option<ModelTier>,
    #[serde(default)]
    pub review_mode: ReviewMode,
    /// Enable `order-up code-intel` MCP tooling and prompt guidance for this profile
    /// (used for paired A/B evaluation against a baseline profile with `false`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub code_intel_mcp: bool,
}

impl RoutingProfile {
    pub fn effective_advisor_policy(&self) -> Option<AdvisorPolicy> {
        self.advisor
            .as_ref()
            .map(|_| self.advisor_policy.clone().unwrap_or_default())
    }

    pub fn topology_label(&self) -> &'static str {
        match (self.advisor.is_some(), self.recon.is_some()) {
            (false, false) => "solo",
            (true, false) => "coder+advisor",
            (false, true) => "recon+coder",
            (true, true) => "recon+coder+advisor",
        }
    }

    pub fn validate(&self, agent_policy: Option<&AgentPolicy>) -> Result<()> {
        ensure!(
            is_valid_slug(&self.id),
            "routing profile id `{}` must be a lowercase slug",
            self.id
        );
        self.coder
            .validate(&format!("profile `{}`.coder", self.id))?;
        ensure!(
            is_valid_prompt_version(&self.prompt_version),
            "profile `{}` prompt_version `{}` must be a safe prompt name (e.g. `implement-v2`)",
            self.id,
            self.prompt_version
        );
        if let Some(ref advisor) = self.advisor {
            advisor.validate_read_only(&format!("profile `{}`.advisor", self.id))?;
            let policy = self.advisor_policy.clone().unwrap_or_default();
            policy.validate(&self.id)?;
            if policy.require_other_family {
                if let Some(agents) = agent_policy {
                    let coder_fam =
                        agents.model_family_for(&self.coder.provider, &self.coder.model);
                    let advisor_fam = agents.model_family_for(&advisor.provider, &advisor.model);
                    match (coder_fam, advisor_fam) {
                        (Some(cf), Some(af)) => {
                            ensure!(
                                cf != af,
                                "profile `{}` requires cross-family advisor (`require_other_family = true`), \
                                 but coder ({}/{}) and advisor ({}/{}) share family `{cf}`",
                                self.id,
                                self.coder.provider,
                                self.coder.model,
                                advisor.provider,
                                advisor.model
                            );
                        }
                        _ => {
                            bail!(
                                "profile `{}` requires cross-family advisor (`require_other_family = true`), \
                                 but model family could not be resolved for coder ({}/{}) or advisor ({}/{})",
                                self.id,
                                self.coder.provider,
                                self.coder.model,
                                advisor.provider,
                                advisor.model
                            );
                        }
                    }
                }
            }
        } else if self.advisor_policy.is_some() {
            bail!(
                "profile `{}` sets advisor_policy without defining an advisor tier",
                self.id
            );
        }
        if let Some(ref recon) = self.recon {
            recon.validate_read_only(&format!("profile `{}`.recon", self.id))?;
        }
        if let Some(ref reviewer) = self.reviewer {
            ensure!(
                self.review_mode == ReviewMode::Independent,
                "profile `{}` sets reviewer while review_mode is `{}`",
                self.id,
                self.review_mode.as_str()
            );
            reviewer.validate_read_only(&format!("profile `{}`.reviewer", self.id))?;
        }
        Ok(())
    }
}

pub fn is_valid_prompt_version(value: &str) -> bool {
    !value.is_empty()
        && value == value.trim()
        && value.len() <= 80
        && !value.contains('/')
        && !value.contains('\\')
        && !value.contains("..")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn default_max_attempts() -> u8 {
    2
}

fn default_repeats() -> usize {
    1
}

fn default_coder_timeout_secs() -> u64 {
    1800
}

fn default_review_timeout_secs() -> u64 {
    900
}

fn default_verifier_phase() -> String {
    "verification".to_owned()
}

fn default_true() -> bool {
    true
}

/// Suite-wide execution defaults.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuiteDefaults {
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u8,
    #[serde(default = "default_repeats")]
    pub repeats: usize,
    #[serde(default = "default_coder_timeout_secs")]
    pub coder_timeout_secs: u64,
    #[serde(default = "default_review_timeout_secs")]
    pub review_timeout_secs: u64,
    #[serde(default = "default_verifier_phase")]
    pub verifier_phase: String,
    #[serde(default = "default_true")]
    pub run_review: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer: Option<ModelTier>,
    /// Optional read-only LLM-as-a-judge tier that scores task rubrics (`0.0..=1.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge: Option<ModelTier>,
    /// Optional minimum weighted correctness score (`0.0..=1.0`) required to mark a verified
    /// trial as `Passed` when `judge` is configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_correctness_score: Option<f64>,
}

impl Default for SuiteDefaults {
    fn default() -> Self {
        Self {
            max_attempts: default_max_attempts(),
            repeats: default_repeats(),
            coder_timeout_secs: default_coder_timeout_secs(),
            review_timeout_secs: default_review_timeout_secs(),
            verifier_phase: default_verifier_phase(),
            run_review: true,
            reviewer: None,
            judge: None,
            min_correctness_score: None,
        }
    }
}

impl SuiteDefaults {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=MAX_BENCHMARK_ATTEMPTS).contains(&self.max_attempts),
            "defaults.max_attempts must be in 1..={MAX_BENCHMARK_ATTEMPTS}"
        );
        ensure!(
            (1..=MAX_BENCHMARK_REPEATS).contains(&self.repeats),
            "defaults.repeats must be in 1..={MAX_BENCHMARK_REPEATS}"
        );
        ensure!(
            self.coder_timeout_secs >= 10,
            "defaults.coder_timeout_secs must be at least 10"
        );
        ensure!(
            self.review_timeout_secs >= 10,
            "defaults.review_timeout_secs must be at least 10"
        );
        ensure!(
            matches!(self.verifier_phase.as_str(), "quick" | "verification"),
            "defaults.verifier_phase must be `quick` or `verification`, got `{}`",
            self.verifier_phase
        );
        if let Some(ref reviewer) = self.reviewer {
            reviewer.validate_read_only("defaults.reviewer")?;
        }
        if let Some(ref judge) = self.judge {
            judge.validate_read_only("defaults.judge")?;
        }
        if let Some(min_score) = self.min_correctness_score {
            ensure!(
                self.judge.is_some(),
                "defaults.min_correctness_score requires defaults.judge to be configured"
            );
            ensure!(
                min_score.is_finite() && (0.0..=1.0).contains(&min_score),
                "defaults.min_correctness_score must be a finite number in 0.0..=1.0, got `{min_score}`"
            );
        }
        Ok(())
    }
}

/// Benchmark suite manifest (`benchmarks/<suite-slug>/suite.{yaml,toml}`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuiteSpec {
    pub version: u32,
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_repository: Option<String>,
    pub tasks: Vec<String>,
    pub profiles: Vec<RoutingProfile>,
    #[serde(default)]
    pub defaults: SuiteDefaults,
}

/// Pinned-SHA task manifest (`benchmarks/<suite-slug>/tasks/<task-slug>.{yaml,toml}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSpec {
    pub version: u32,
    pub slug: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    /// Exact 40-char base commit SHAs pinned per repo/ref key (e.g. `base: <40-hex>`).
    pub starting_refs: BTreeMap<String, String>,
    pub instructions: String,
    #[serde(default)]
    pub success_criteria: Vec<String>,
    #[serde(default)]
    pub expected_stages: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub difficulty: Option<TaskDifficulty>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub areas: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_pr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rubric: Vec<RubricCriterion>,
}

impl TaskSpec {
    /// Resolve the primary pinned 40-char base commit SHA for checkout.
    ///
    /// Prefers `"base"` when present; otherwise accepts a single-entry `starting_refs` map.
    pub fn primary_base_sha(&self) -> Result<&str> {
        if let Some(sha) = self.starting_refs.get("base") {
            return Ok(sha.as_str());
        }
        if self.starting_refs.len() == 1 {
            return Ok(self.starting_refs.values().next().unwrap().as_str());
        }
        bail!(
            "task `{}` has multiple starting_refs without a `base` key",
            self.slug
        )
    }

    /// Returns explicit `rubric` criteria when defined, or derives equal-weight criteria from
    /// `success_criteria` so the optional LLM-as-a-judge always has concrete items to grade.
    pub fn effective_rubric(&self) -> Vec<RubricCriterion> {
        if !self.rubric.is_empty() {
            return self.rubric.clone();
        }
        self.success_criteria
            .iter()
            .enumerate()
            .map(|(idx, desc)| RubricCriterion {
                id: format!("criterion-{}", idx + 1),
                description: desc.clone(),
                weight: 1,
            })
            .collect()
    }

    pub fn validate(&self, expected_slug: Option<&str>) -> Result<()> {
        ensure!(
            self.version == BENCHMARK_SCHEMA_VERSION,
            "task `{}` unsupported version {} (expected {BENCHMARK_SCHEMA_VERSION})",
            self.slug,
            self.version
        );
        ensure!(
            is_valid_slug(&self.slug),
            "task slug `{}` must be a lowercase slug",
            self.slug
        );
        if let Some(expected) = expected_slug {
            ensure!(
                self.slug == expected,
                "task slug `{}` does not match manifest filename `{expected}`",
                self.slug
            );
        }
        ensure!(
            !self.title.trim().is_empty(),
            "task `{}` title cannot be empty",
            self.slug
        );
        ensure!(
            !self.instructions.trim().is_empty(),
            "task `{}` instructions cannot be empty",
            self.slug
        );
        ensure!(
            !self.starting_refs.is_empty(),
            "task `{}` must pin at least one 40-char commit SHA in `starting_refs`",
            self.slug
        );
        for (ref_name, sha) in &self.starting_refs {
            ensure!(
                !ref_name.trim().is_empty(),
                "task `{}` has empty key in starting_refs",
                self.slug
            );
            ensure!(
                is_hex40(sha),
                "task `{}` starting_refs.{ref_name} = `{sha}` must be an exact 40-char lowercase hex commit SHA",
                self.slug
            );
        }
        let _ = self.primary_base_sha()?;
        ensure!(
            !self.success_criteria.is_empty(),
            "task `{}` must define at least one entry in `success_criteria`",
            self.slug
        );
        for (idx, criterion) in self.success_criteria.iter().enumerate() {
            ensure!(
                !criterion.trim().is_empty(),
                "task `{}` success_criteria[{idx}] cannot be empty",
                self.slug
            );
        }
        for (idx, area) in self.areas.iter().enumerate() {
            ensure!(
                !area.trim().is_empty(),
                "task `{}` areas[{idx}] cannot be empty",
                self.slug
            );
        }
        if let Some(ref kind) = self.kind {
            ensure!(
                !kind.trim().is_empty(),
                "task `{}` kind cannot be empty when set",
                self.slug
            );
        }
        let mut seen_rubric_ids = BTreeSet::new();
        for (idx, item) in self.rubric.iter().enumerate() {
            ensure!(
                is_valid_slug(&item.id),
                "task `{}` rubric[{idx}].id `{}` must be a lowercase slug",
                self.slug,
                item.id
            );
            ensure!(
                seen_rubric_ids.insert(item.id.clone()),
                "task `{}` has duplicate rubric criterion id `{}`",
                self.slug,
                item.id
            );
            ensure!(
                !item.description.trim().is_empty(),
                "task `{}` rubric[{idx}].description cannot be empty",
                self.slug
            );
            ensure!(
                item.weight > 0,
                "task `{}` rubric[{idx}].weight must be > 0",
                self.slug
            );
        }
        Ok(())
    }
}

/// Fully loaded and validated benchmark suite with all referenced tasks resolved.
#[derive(Debug, Clone)]
pub struct LoadedSuite {
    pub suite_path: PathBuf,
    pub suite_dir: PathBuf,
    pub spec: SuiteSpec,
    pub tasks: Vec<TaskSpec>,
}

impl LoadedSuite {
    /// Load a suite from either a `suite.{yaml,yml,toml}` file or a directory containing one.
    pub fn load(path: &Path, agent_policy: Option<&AgentPolicy>) -> Result<Self> {
        let (suite_path, suite_dir) = resolve_suite_file(path)?;
        let spec: SuiteSpec = parse_manifest_file(&suite_path)
            .with_context(|| format!("Loading benchmark suite {}", suite_path.display()))?;

        ensure!(
            spec.version == BENCHMARK_SCHEMA_VERSION,
            "suite `{}` unsupported version {} (expected {BENCHMARK_SCHEMA_VERSION})",
            spec.slug,
            spec.version
        );
        ensure!(
            is_valid_slug(&spec.slug),
            "suite slug `{}` must be a lowercase slug",
            spec.slug
        );
        if let Some(dir_name) = suite_dir.file_name().and_then(|n| n.to_str()) {
            ensure!(
                dir_name == spec.slug,
                "suite directory `{dir_name}` must match suite slug `{}`",
                spec.slug
            );
        }
        ensure!(!spec.name.trim().is_empty(), "suite name cannot be empty");
        ensure!(
            !spec.tasks.is_empty(),
            "suite `{}` must list at least one task",
            spec.slug
        );
        ensure!(
            !spec.profiles.is_empty(),
            "suite `{}` must define at least one routing profile",
            spec.slug
        );
        spec.defaults.validate()?;

        let mut seen_profiles = BTreeSet::new();
        for profile in &spec.profiles {
            ensure!(
                seen_profiles.insert(profile.id.clone()),
                "suite `{}` defines duplicate profile id `{}`",
                spec.slug,
                profile.id
            );
            profile.validate(agent_policy)?;
        }

        let tasks_dir = suite_dir.join("tasks");
        let mut seen_tasks = BTreeSet::new();
        let mut tasks = Vec::with_capacity(spec.tasks.len());
        for task_slug in &spec.tasks {
            ensure!(
                is_valid_slug(task_slug),
                "suite `{}` task entry `{task_slug}` must be a lowercase slug (no path separators)",
                spec.slug
            );
            ensure!(
                seen_tasks.insert(task_slug.clone()),
                "suite `{}` lists duplicate task `{task_slug}`",
                spec.slug
            );
            let task_path = resolve_task_file(&tasks_dir, task_slug)?;
            let task: TaskSpec = parse_manifest_file(&task_path)
                .with_context(|| format!("Loading benchmark task {}", task_path.display()))?;
            task.validate(Some(task_slug))?;
            tasks.push(task);
        }

        Ok(Self {
            suite_path,
            suite_dir,
            spec,
            tasks,
        })
    }

    pub fn effective_target<'a>(&'a self, task: &'a TaskSpec) -> Option<&'a str> {
        task.target
            .as_deref()
            .or(self.spec.default_target.as_deref())
    }

    pub fn effective_repository<'a>(&'a self, task: &'a TaskSpec) -> Option<&'a str> {
        task.repository
            .as_deref()
            .or(self.spec.default_repository.as_deref())
    }
}

/// Resolve a prompt version (`implement-v2` or `implement-v2.txt`) inside `prompts_dir`.
pub fn load_prompt_template(prompts_dir: &Path, prompt_version: &str) -> Result<String> {
    ensure!(
        is_valid_prompt_version(prompt_version),
        "invalid prompt version `{prompt_version}`"
    );
    let direct = prompts_dir.join(prompt_version);
    let with_txt = if prompt_version.ends_with(".txt") {
        direct.clone()
    } else {
        prompts_dir.join(format!("{prompt_version}.txt"))
    };
    let path = if direct.is_file() {
        direct
    } else if with_txt.is_file() {
        with_txt
    } else {
        bail!(
            "prompt template `{prompt_version}` not found in {}",
            prompts_dir.display()
        );
    };
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("Reading prompt template {}", path.display()))?;
    ensure!(
        !text.trim().is_empty(),
        "prompt template {} is empty",
        path.display()
    );
    Ok(text)
}

fn resolve_suite_file(path: &Path) -> Result<(PathBuf, PathBuf)> {
    if path.is_file() {
        let dir = path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        return Ok((path.to_path_buf(), dir));
    }
    if path.is_dir() {
        for name in ["suite.yaml", "suite.yml", "suite.toml"] {
            let candidate = path.join(name);
            if candidate.is_file() {
                return Ok((candidate, path.to_path_buf()));
            }
        }
        bail!(
            "no suite.yaml, suite.yml, or suite.toml found in {}",
            path.display()
        );
    }
    bail!("benchmark suite path does not exist: {}", path.display())
}

fn resolve_task_file(tasks_dir: &Path, slug: &str) -> Result<PathBuf> {
    for ext in ["yaml", "yml", "toml"] {
        let candidate = tasks_dir.join(format!("{slug}.{ext}"));
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    bail!(
        "task `{slug}` manifest not found in {} (expected {slug}.yaml, .yml, or .toml)",
        tasks_dir.display()
    )
}

fn parse_manifest_file<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("Reading manifest {}", path.display()))?;
    match path.extension().and_then(|e| e.to_str()) {
        Some("toml") => toml::from_str(&raw)
            .map_err(|err| anyhow!("TOML parse error in {}: {err}", path.display())),
        Some("yaml" | "yml") => {
            let val = parse_yaml_to_value(&raw)
                .with_context(|| format!("YAML parse error in {}", path.display()))?;
            serde_json::from_value(val)
                .map_err(|err| anyhow!("Schema error in {}: {err}", path.display()))
        }
        Some("json") => serde_json::from_str(&raw)
            .map_err(|err| anyhow!("JSON parse error in {}: {err}", path.display())),
        other => bail!(
            "unsupported manifest extension `{}` for {} (expected .yaml, .yml, .toml, or .json)",
            other.unwrap_or(""),
            path.display()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn write_sample_suite(root: &Path, bad_sha: bool) -> PathBuf {
        let suite_dir = root.join("sample-suite");
        let tasks_dir = suite_dir.join("tasks");
        std::fs::create_dir_all(&tasks_dir).unwrap();
        std::fs::write(
            suite_dir.join("suite.yaml"),
            r#"
version: 1
slug: sample-suite
name: Sample Suite
default_target: order-up
default_repository: example/order-up
tasks:
  - fix-one
profiles:
  - id: sonnet-solo
    coder:
      provider: claude
      model: claude-sonnet-5
    prompt_version: implement-v2
  - id: sonnet-codex-advisor
    coder:
      provider: claude
      model: claude-sonnet-5
    advisor:
      provider: codex
      model: gpt-6.2-astra
    advisor_policy:
      max_calls: 2
      require_other_family: true
      checkpoints:
        - plan_lock
        - repeated_error
    recon:
      provider: claude
      model: claude-haiku-5
    prompt_version: implement-v2
defaults:
  max_attempts: 2
  repeats: 1
  verifier_phase: quick
"#,
        )
        .unwrap();

        let sha = if bad_sha {
            "not-a-40-char-sha"
        } else {
            "0d0db91790cda69c4bfc54ef953eb7719b76aeda"
        };
        std::fs::write(
            tasks_dir.join("fix-one.yaml"),
            format!(
                r#"
version: 1
slug: fix-one
title: Fix a sample bug
starting_refs:
  base: {sha}
instructions: |
  Fix the sample bug cleanly.
success_criteria:
  - Unit tests pass
  - No regressions in existing callers
"#
            ),
        )
        .unwrap();
        suite_dir
    }

    #[test]
    fn loads_valid_yaml_suite_with_cross_provider_topology() {
        let tmp = TempDir::new().unwrap();
        let suite_dir = write_sample_suite(tmp.path(), false);
        let policy = AgentPolicy::default();
        let loaded = LoadedSuite::load(&suite_dir, Some(&policy)).expect("valid suite");
        assert_eq!(loaded.spec.slug, "sample-suite");
        assert_eq!(loaded.tasks.len(), 1);
        assert_eq!(loaded.spec.profiles.len(), 2);
        assert_eq!(loaded.spec.profiles[0].topology_label(), "solo");
        assert_eq!(
            loaded.spec.profiles[1].topology_label(),
            "recon+coder+advisor"
        );
        assert_eq!(
            loaded.tasks[0].primary_base_sha().unwrap(),
            "0d0db91790cda69c4bfc54ef953eb7719b76aeda"
        );
    }

    #[test]
    fn suite_hash_tracks_task_and_profile_changes() {
        use crate::benchmark::suite_identity;
        let tmp = TempDir::new().unwrap();
        let dir = write_sample_suite(tmp.path(), false);
        let mut loaded = LoadedSuite::load(&dir, None).unwrap();
        let original = suite_identity(&loaded);
        assert_eq!(original.0, "1");
        assert_eq!(
            original,
            suite_identity(&LoadedSuite::load(&dir, None).unwrap())
        );
        loaded.tasks[0].instructions.push_str(" New criterion.");
        let updated = suite_identity(&loaded);
        assert_ne!(original, updated);
        loaded.spec.profiles[0].coder.model.push_str("-new");
        assert_ne!(updated, suite_identity(&loaded));
    }

    #[test]
    fn rejects_non_40_char_starting_ref() {
        let tmp = TempDir::new().unwrap();
        let suite_dir = write_sample_suite(tmp.path(), true);
        let err = LoadedSuite::load(&suite_dir, None).unwrap_err().to_string();
        assert!(err.contains("40-char lowercase hex"), "unexpected: {err}");
    }

    #[test]
    fn rejects_same_family_advisor_when_cross_family_required() {
        let tmp = TempDir::new().unwrap();
        let suite_dir = tmp.path().join("bad-family");
        std::fs::create_dir_all(suite_dir.join("tasks")).unwrap();
        std::fs::write(
            suite_dir.join("suite.toml"),
            r#"
version = 1
slug = "bad-family"
name = "Bad Family"
tasks = ["t1"]

[[profiles]]
id = "same-family"
prompt_version = "implement-v2"
[profiles.coder]
provider = "claude"
model = "claude-sonnet-5"
[profiles.advisor]
provider = "claude"
model = "claude-opus-5"
[profiles.advisor_policy]
max_calls = 2
require_other_family = true
checkpoints = ["plan_lock"]
"#,
        )
        .unwrap();
        std::fs::write(
            suite_dir.join("tasks/t1.toml"),
            r#"
version = 1
slug = "t1"
title = "T1"
instructions = "Do something"
success_criteria = ["Pass"]
[starting_refs]
base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
"#,
        )
        .unwrap();
        let policy = AgentPolicy::default();
        let err = LoadedSuite::load(&suite_dir, Some(&policy))
            .unwrap_err()
            .to_string();
        assert!(err.contains("share family"), "unexpected: {err}");
    }

    #[test]
    fn rejects_unknown_family_cross_family_advisor_and_writable_advisor_mode() {
        let policy = AgentPolicy::default();
        let unknown_adv = RoutingProfile {
            id: "unknown-fam".into(),
            description: None,
            coder: ModelTier {
                provider: "claude".into(),
                model: "claude-sonnet-5".into(),
                mode: None,
            },
            prompt_version: "implement-v2".into(),
            advisor: Some(ModelTier {
                provider: "mystery-provider".into(),
                model: "mystery-1".into(),
                mode: None,
            }),
            advisor_policy: Some(AdvisorPolicy {
                max_calls: 2,
                checkpoints: vec![AdvisorCheckpoint::PlanLock],
                require_other_family: true,
            }),
            recon: None,
            reviewer: None,
            review_mode: ReviewMode::Independent,
            code_intel_mcp: false,
        };
        let err = unknown_adv.validate(Some(&policy)).unwrap_err().to_string();
        assert!(err.contains("could not be resolved"), "unexpected: {err}");

        let writable_adv = RoutingProfile {
            id: "bad-mode".into(),
            description: None,
            coder: ModelTier {
                provider: "claude".into(),
                model: "claude-sonnet-5".into(),
                mode: None,
            },
            prompt_version: "implement-v2".into(),
            advisor: Some(ModelTier {
                provider: "codex".into(),
                model: "gpt-6.2-astra".into(),
                mode: Some("full-access".into()),
            }),
            advisor_policy: None,
            recon: None,
            reviewer: None,
            review_mode: ReviewMode::Independent,
            code_intel_mcp: false,
        };
        let err = writable_adv
            .validate(Some(&policy))
            .unwrap_err()
            .to_string();
        assert!(err.contains("read-only mode"), "unexpected: {err}");
    }

    #[test]
    fn validates_review_mode_judge_defaults_and_task_rubric_metadata() {
        let tmp = TempDir::new().unwrap();
        let suite_dir = tmp.path().join("eval-v2-fields");
        std::fs::create_dir_all(suite_dir.join("tasks")).unwrap();
        std::fs::write(
            suite_dir.join("suite.yaml"),
            r#"
version: 1
slug: eval-v2-fields
name: Eval Fields Suite
tasks:
  - t1
profiles:
  - id: self-check
    coder:
      provider: claude
      model: claude-sonnet-5
    prompt_version: implement-v2
    review_mode: self_introspection
  - id: no-review
    coder:
      provider: codex
      model: gpt-6.2-sol
    prompt_version: implement-v2
    review_mode: none
defaults:
  judge:
    provider: codex
    model: gpt-6.2-astra
  min_correctness_score: 0.75
"#,
        )
        .unwrap();
        std::fs::write(
            suite_dir.join("tasks/t1.yaml"),
            r#"
version: 1
slug: t1
title: Sample mined task
difficulty: hard
areas:
  - controller
  - db
kind: bugfix
source_pr: "https://github.com/example/order-up/pull/42"
starting_refs:
  base: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
instructions: Fix retry race condition.
success_criteria:
  - Prevents duplicate claim
rubric:
  - id: atomic-claim
    description: Claim transition uses a single atomic update
    weight: 2
  - id: regression-test
    description: Adds a unit test reproducing concurrent claims
    weight: 1
"#,
        )
        .unwrap();

        let loaded =
            LoadedSuite::load(&suite_dir, None).expect("valid suite with rubric & review modes");
        assert_eq!(
            loaded.spec.profiles[0].review_mode,
            ReviewMode::SelfIntrospection
        );
        assert_eq!(loaded.spec.profiles[1].review_mode, ReviewMode::None);
        assert_eq!(loaded.spec.defaults.min_correctness_score, Some(0.75));
        assert_eq!(loaded.tasks[0].difficulty, Some(TaskDifficulty::Hard));
        assert_eq!(loaded.tasks[0].areas, vec!["controller", "db"]);
        assert_eq!(loaded.tasks[0].effective_rubric().len(), 2);

        // Rejects reviewer override when review_mode is not independent.
        let mut bad_profile = loaded.spec.profiles[0].clone();
        bad_profile.reviewer = Some(ModelTier {
            provider: "codex".into(),
            model: "gpt-6.2-astra".into(),
            mode: None,
        });
        assert!(bad_profile.validate(None).is_err());

        // Rejects min_correctness_score without defaults.judge.
        let mut bad_defaults = loaded.spec.defaults.clone();
        bad_defaults.judge = None;
        assert!(bad_defaults.validate().is_err());
    }
}
