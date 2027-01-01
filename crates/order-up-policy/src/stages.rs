//! Repository stage manifest parser and policy digest calculator.
//!
//! Reads `.order-up.toml` (falling back to `.orderup.toml` and `.kitchen.toml`) at a frozen commit,
//! resolves optional project-type inheritance + `omit`, validates stage contracts
//! and build-env allow-lists, and computes the exact SHA-256 policy hash.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;
use std::sync::OnceLock;

use anyhow::{anyhow, bail, ensure, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use order_up_adapters::command::{run_checked, CommandRunner, CommandSpec};

pub const MANIFEST: &str = ".order-up.toml";
pub const ORDERUP_MANIFEST: &str = ".orderup.toml";
pub const LEGACY_MANIFEST: &str = ".kitchen.toml";
pub const MAX_MANIFEST_BYTES: usize = 64 * 1024;
pub const MAX_STAGES: usize = 16;
pub const MAX_PATH_GLOBS: usize = 64;
pub const MAX_PATH_GLOB_LEN: usize = 256;
pub const MAX_VIRTUAL_SCOPES: usize = 64;
pub const MAX_FILTER_EXPR_LEN: usize = 512;

/// Allow-listed `crap_scope` values for `[scope.virtual.<name>]`.
pub const ALLOWED_CRAP_SCOPES: &[&str] = &["changed-files", "full"];

/// Allow-listed `[scope].dead_dependency_items` (and `dead_dependency_items_scheduled`) modes.
pub const ALLOWED_DEAD_DEPENDENCY_MODES: &[&str] = &["off", "warn", "fail"];

/// Allow-listed tier names for `only_tiers` on phases and stages.
pub const ALLOWED_PHASE_TIERS: &[&str] = &[
    "quick",
    "verification",
    "scoped",
    "pr",
    "full",
    "extended",
    "scheduled",
    "pre-release",
];

/// Allow-listed keys inside `[stages.<key>.phases.<phase>]`.
pub const ALLOWED_PHASE_KEYS: &[&str] = &[
    "name",
    "argv",
    "cwd",
    "env",
    "env_matrix",
    "hours",
    "log_mib",
    "exclusive",
    "mem_per_shard_gb",
    "jobs_per_shard",
    "fixtures",
    "background",
    "paths",
    "always_on",
    "only_tiers",
];

const ALLOWED_SCOPE_KEYS: &[&str] = &[
    "cargo_workspace",
    "ignore",
    "escalate_all",
    "virtual",
    "dead_dependency_items",
    "dead_dependency_items_scheduled",
];

const ALLOWED_VIRTUAL_SCOPE_KEYS: &[&str] = &[
    "crate",
    "paths",
    "nextest_filter",
    "cargo_test_filter",
    "crap_scope",
];

#[cfg(test)]
const ALLOWED_TRIGGERS: &[&str] = &[
    "quick",
    "verification",
    "on-demand",
    "extended",
    "post-staging-deploy",
    "post-merge-batch",
    "scheduled",
    "pre-release",
];

pub const BRANCH_TRIGGERS: &[&str] = &["on-demand", "post-merge-batch", "scheduled", "pre-release"];

/// Allow-listed, non-privileged environment variables that `.order-up.toml`
/// stages and `env_matrix` entries may set across languages (Rust, JS/TS,
/// Python, Go, and universal time/locale determinism).
///
/// Privileged/process-control variables (`HOME`, `USER`, `LOGNAME`, `PATH`,
/// `LANG`, `GIT_TERMINAL_PROMPT`, `LD_*`, `NODE_OPTIONS`, `PYTHONPATH`,
/// `RUSTFLAGS`, etc.) stay protected and are always refused.
pub const TUNABLE_ENV: &[&str] = &[
    // Universal time, locale, and deterministic runner flags
    "TZ",
    "LC_ALL",
    "LC_TIME",
    "LC_NUMERIC",
    "LC_COLLATE",
    "NO_COLOR",
    "CI",
    // Rust
    "CARGO_INCREMENTAL",
    "RUSTC_WRAPPER",
    "RUST_BACKTRACE",
    "RUST_LOG",
    "SQLX_OFFLINE",
    // JavaScript / TypeScript / Node / Bun / Deno
    "NODE_ENV",
    "FORCE_COLOR",
    // Python
    "PYTHONDONTWRITEBYTECODE",
    "PYTHONUTF8",
    "PYTHONHASHSEED",
    "PYTHONWARNINGS",
    // Go
    "CGO_ENABLED",
    "GOGC",
    "GOMAXPROCS",
];

/// Maximum number of fresh-process cases allowed in one stage's `env_matrix`.
pub const MAX_ENV_MATRIX_CASES: usize = 16;

/// Maximum UTF-8 byte length of a single stage environment variable value.
pub const MAX_ENV_VALUE_LEN: usize = 256;

/// One resolved stage entry `(stage_key, stage_definition)`.
pub type StageEntry = (String, Value);

/// Scoped stage partition `(selected_stages, skipped_stage_keys)`.
pub type ScopedStages = (Vec<StageEntry>, Vec<String>);

/// Enforcement mode for `[scope].dead_dependency_items` (`LAB-172`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeadDependencyItemsMode {
    /// Do not scan for orphaned workspace dependency `pub` items.
    #[default]
    Off,
    /// Report orphaned workspace dependency `pub` items without failing verification.
    Warn,
    /// Fail verification when a scoped PR leaves workspace dependency `pub` items with no non-test callers.
    Fail,
}

impl DeadDependencyItemsMode {
    /// Canonical lowercase string spelling matching `.order-up.toml` and `ORDER_UP_DEAD_DEPENDENCY_ITEMS`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }

    /// Parses `"off"`, `"warn"`, or `"fail"`.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "off" => Some(Self::Off),
            "warn" => Some(Self::Warn),
            "fail" => Some(Self::Fail),
            _ => None,
        }
    }

    /// Returns true when the check is active (`warn` or `fail`).
    pub const fn is_enabled(self) -> bool {
        !matches!(self, Self::Off)
    }
}

impl fmt::Display for DeadDependencyItemsMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Typed stage trigger declared in `[stages.<key>].trigger`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StageTrigger {
    Quick,
    Verification,
    OnDemand,
    Extended,
    PostStagingDeploy,
    PostMergeBatch,
    Scheduled,
    PreRelease,
}

impl StageTrigger {
    /// All known triggers in canonical manifest order.
    pub const ALL: &'static [Self] = &[
        Self::Quick,
        Self::Verification,
        Self::OnDemand,
        Self::Extended,
        Self::PostStagingDeploy,
        Self::PostMergeBatch,
        Self::Scheduled,
        Self::PreRelease,
    ];

    /// Canonical kebab-case string matching `.order-up.toml`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Quick => "quick",
            Self::Verification => "verification",
            Self::OnDemand => "on-demand",
            Self::Extended => "extended",
            Self::PostStagingDeploy => "post-staging-deploy",
            Self::PostMergeBatch => "post-merge-batch",
            Self::Scheduled => "scheduled",
            Self::PreRelease => "pre-release",
        }
    }

    /// Parses a trigger string from `.order-up.toml`.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "quick" => Some(Self::Quick),
            "verification" => Some(Self::Verification),
            "on-demand" => Some(Self::OnDemand),
            "extended" => Some(Self::Extended),
            "post-staging-deploy" => Some(Self::PostStagingDeploy),
            "post-merge-batch" => Some(Self::PostMergeBatch),
            "scheduled" => Some(Self::Scheduled),
            "pre-release" => Some(Self::PreRelease),
            _ => None,
        }
    }

    /// Returns true when this trigger represents a branch/queueable trigger.
    pub const fn is_branch_trigger(self) -> bool {
        matches!(
            self,
            Self::OnDemand | Self::PostMergeBatch | Self::Scheduled | Self::PreRelease
        )
    }
}

impl fmt::Display for StageTrigger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Typed tier name allowed in `only_tiers` on stages and phases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PhaseTier {
    Quick,
    Verification,
    Scoped,
    Pr,
    Full,
    Extended,
    Scheduled,
    PreRelease,
}

impl PhaseTier {
    /// All known tier names in canonical order.
    pub const ALL: &'static [Self] = &[
        Self::Quick,
        Self::Verification,
        Self::Scoped,
        Self::Pr,
        Self::Full,
        Self::Extended,
        Self::Scheduled,
        Self::PreRelease,
    ];

    /// Canonical kebab-case string matching `.order-up.toml` and `ORDER_UP_TIER`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Quick => "quick",
            Self::Verification => "verification",
            Self::Scoped => "scoped",
            Self::Pr => "pr",
            Self::Full => "full",
            Self::Extended => "extended",
            Self::Scheduled => "scheduled",
            Self::PreRelease => "pre-release",
        }
    }

    /// Parses a tier string from `.order-up.toml` or CLI arguments.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "quick" => Some(Self::Quick),
            "verification" => Some(Self::Verification),
            "scoped" => Some(Self::Scoped),
            "pr" => Some(Self::Pr),
            "full" => Some(Self::Full),
            "extended" => Some(Self::Extended),
            "scheduled" => Some(Self::Scheduled),
            "pre-release" => Some(Self::PreRelease),
            _ => None,
        }
    }

    /// Returns true when requesting this tier always forces full workspace & full phase scope.
    pub const fn forces_full_scope(self) -> bool {
        matches!(
            self,
            Self::Full | Self::Extended | Self::Scheduled | Self::PreRelease
        )
    }
}

impl fmt::Display for PhaseTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Typed CRAP complexity/coverage scope (`"changed-files"` or `"full"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CrapScope {
    ChangedFiles,
    Full,
}

impl CrapScope {
    /// All known CRAP scope values.
    pub const ALL: &'static [Self] = &[Self::ChangedFiles, Self::Full];

    /// Canonical kebab-case string matching `.order-up.toml` and `ORDER_UP_CRAP_SCOPE`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ChangedFiles => "changed-files",
            Self::Full => "full",
        }
    }

    /// Parses `"changed-files"` or `"full"`.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "changed-files" => Some(Self::ChangedFiles),
            "full" => Some(Self::Full),
            _ => None,
        }
    }

    /// Fail-closed join of two CRAP scopes (`Full` dominates `ChangedFiles`).
    pub const fn widen(self, other: Self) -> Self {
        match (self, other) {
            (Self::Full, _) | (_, Self::Full) => Self::Full,
            (Self::ChangedFiles, Self::ChangedFiles) => Self::ChangedFiles,
        }
    }
}

impl fmt::Display for CrapScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Typed fixture isolation scope for `[stages.<key>.phases.<phase>].fixtures`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PhaseFixtures {
    Project,
    Checkout,
}

impl PhaseFixtures {
    /// Canonical lowercase string matching `.order-up.toml`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Project => "project",
            Self::Checkout => "checkout",
        }
    }

    /// Parses `"project"` or `"checkout"`.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "project" => Some(Self::Project),
            "checkout" => Some(Self::Checkout),
            _ => None,
        }
    }
}

impl fmt::Display for PhaseFixtures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Optional `[scope]` section in `.order-up.toml` v2 controlling native blast-radius planning.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeConfig {
    /// When true, resolve Cargo workspace members and transitive reverse dependencies (`rdeps`).
    #[serde(default)]
    pub cargo_workspace: bool,
    /// Doc/meta globs triggering zero build/test phases when ALL changed files match
    /// (unless any protected or `escalate_all` file matches).
    #[serde(default)]
    pub ignore: Vec<String>,
    /// Root build/lock/toolchain/migration globs forcing full workspace + full phases (`tier = "full"`).
    #[serde(default)]
    pub escalate_all: Vec<String>,
    /// Module-level sub-scopes inside omnibus crates (`[scope.virtual.<name>]`).
    #[serde(default, rename = "virtual")]
    pub virtual_scopes: BTreeMap<String, VirtualScope>,
    /// Optional diff-scoped dead dependency `pub`-item check mode (`"off" | "warn" | "fail"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_dependency_items: Option<DeadDependencyItemsMode>,
    /// Optional `scheduled` full-workspace sweep mode (`"off" | "warn" | "fail"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_dependency_items_scheduled: Option<DeadDependencyItemsMode>,
}

impl ScopeConfig {
    /// Effective PR diff-scoped dead-dependency check mode (defaults to `Off`).
    pub fn effective_dead_dependency_items(&self) -> DeadDependencyItemsMode {
        self.dead_dependency_items
            .unwrap_or(DeadDependencyItemsMode::Off)
    }

    /// Effective `scheduled` full-sweep dead-dependency check mode (defaults to `Off`).
    pub fn effective_dead_dependency_items_scheduled(&self) -> DeadDependencyItemsMode {
        self.dead_dependency_items_scheduled
            .unwrap_or(DeadDependencyItemsMode::Off)
    }
}

/// Module-level sub-scope declaration under `[scope.virtual.<name>]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VirtualScope {
    /// Workspace crate name owning this virtual sub-scope.
    #[serde(rename = "crate")]
    pub crate_name: String,
    /// Path globs within the repository or owning crate.
    pub paths: Vec<String>,
    /// Optional cargo-nextest filterset expression (e.g. `test(billing::)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nextest_filter: Option<String>,
    /// Optional `cargo test` filter token (alternative to `nextest_filter`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cargo_test_filter: Option<String>,
    /// Optional CRAP complexity/coverage scope (`"changed-files"` or `"full"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crap_scope: Option<CrapScope>,
}

impl VirtualScope {
    /// Returns the effective nextest filter expression for this virtual scope, if configured.
    pub fn effective_nextest_filter(&self) -> Option<String> {
        if let Some(ref f) = self.nextest_filter {
            return Some(f.clone());
        }
        self.cargo_test_filter
            .as_ref()
            .map(|token| format!("test({token})"))
    }
}

/// Typed representation of a `[stages.<key>.phases.<phase>]` declaration.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[allow(dead_code)]
struct StagePhase {
    name: String,
    argv: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cwd: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    env_matrix: Vec<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hours: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log_mib: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exclusive: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mem_per_shard_gb: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    jobs_per_shard: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fixtures: Option<PhaseFixtures>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    background: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    always_on: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    only_tiers: Vec<PhaseTier>,
}

/// Parsed repository stage manifest plan.
/// Base-branch-locked, diff-triggered incident check evaluated by Sous Chef (`[[review_checks]]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewCheck {
    pub id: String,
    pub paths: Vec<String>,
    pub check: String,
    pub why: String,
}

/// Maximum number of `[[review_checks]]` entries allowed in a manifest.
const MAX_REVIEW_CHECKS: usize = 64;
/// Maximum character length of a review check's `check` or `why` text.
const MAX_REVIEW_CHECK_TEXT_CHARS: usize = 400;

fn review_check_id_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9_-]{0,63}$").expect("valid regex"))
}

fn validate_review_checks(manifest_name: &str, value: &Value) -> Result<Vec<ReviewCheck>> {
    let arr = value
        .as_array()
        .ok_or_else(|| anyhow!("Unsupported {manifest_name}: review_checks must be an array"))?;
    ensure!(
        arr.len() <= MAX_REVIEW_CHECKS,
        "Unsupported {manifest_name}: review_checks supports at most {MAX_REVIEW_CHECKS} entries"
    );
    let allowed: BTreeSet<&str> = ["id", "paths", "check", "why"].into_iter().collect();
    let mut seen_ids = BTreeSet::new();
    let mut out = Vec::with_capacity(arr.len());
    for (idx, item) in arr.iter().enumerate() {
        let obj = item.as_object().ok_or_else(|| {
            anyhow!("Unsupported {manifest_name}: review_checks[{idx}] must be a table")
        })?;
        for key in obj.keys() {
            ensure!(
                allowed.contains(key.as_str()),
                "Unsupported {manifest_name}: review_checks[{idx}] has unknown field `{key}`"
            );
        }
        let id = obj
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| review_check_id_regex().is_match(s))
            .ok_or_else(|| {
                anyhow!(
                    "Unsupported {manifest_name}: review_checks[{idx}].id must match ^[a-z][a-z0-9_-]{{0,63}}$"
                )
            })?
            .to_owned();
        ensure!(
            seen_ids.insert(id.clone()),
            "Unsupported {manifest_name}: duplicate review_checks id `{id}`"
        );
        let paths_val = obj.get("paths").ok_or_else(|| {
            anyhow!("Unsupported {manifest_name}: review_checks `{id}` requires `paths`")
        })?;
        let paths =
            validate_path_globs_list(&format!("review_checks `{id}` paths"), paths_val, false)?;
        let check = obj
            .get("check")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && s.chars().count() <= MAX_REVIEW_CHECK_TEXT_CHARS
                    && !s.chars().any(char::is_control)
            })
            .ok_or_else(|| {
                anyhow!(
                    "Unsupported {manifest_name}: review_checks `{id}`.check must be 1..={MAX_REVIEW_CHECK_TEXT_CHARS} single-line chars"
                )
            })?
            .to_owned();
        let why = obj
            .get("why")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && s.chars().count() <= MAX_REVIEW_CHECK_TEXT_CHARS
                    && !s.chars().any(char::is_control)
            })
            .ok_or_else(|| {
                anyhow!(
                    "Unsupported {manifest_name}: review_checks `{id}`.why must be 1..={MAX_REVIEW_CHECK_TEXT_CHARS} single-line chars"
                )
            })?
            .to_owned();
        out.push(ReviewCheck {
            id,
            paths,
            check,
            why,
        });
    }
    Ok(out)
}

/// Optional base-branch-locked `[trace]` configuration controlling `spanshot`
/// runtime trace capture during regression verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TracePolicy {
    /// Environment variable prefix (e.g. `ORDER_UP_TRACE` or `SPANSHOT`).
    pub env_prefix: String,
    /// Slow-span threshold in milliseconds (0..=60_000).
    pub slow_ms: u64,
}

impl Default for TracePolicy {
    fn default() -> Self {
        Self {
            env_prefix: "SPANSHOT".to_owned(),
            slow_ms: 5,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagePlan {
    pub base: Option<String>,
    pub project_type: Option<String>,
    pub manifest: Option<String>,
    pub ignored: Option<String>,
    /// Preserves declaration order of stages via a Vec alongside lookup map.
    pub stage_order: Vec<String>,
    /// Preserves TOML declaration order of `stages.<key>.phases.<phase>` keys.
    #[serde(default)]
    pub phase_order: BTreeMap<String, Vec<String>>,
    /// Preserves TOML declaration order of `app.criteria.<name>` keys.
    #[serde(default)]
    pub criteria_order: Vec<String>,
    pub stages: BTreeMap<String, Value>,
    pub app: Option<Value>,
    /// Optional `[scope]` configuration controlling blast-radius scoping.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<ScopeConfig>,
    /// Optional base-branch-locked diff-triggered reviewer checks (`[[review_checks]]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub review_checks: Vec<ReviewCheck>,
    /// Optional base-branch-locked runtime trace capture configuration (`[trace]`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<TracePolicy>,
    pub hash: String,
}

impl StagePlan {
    /// Returns parsed [`StagePhase`] definitions for `stage_key` in manifest declaration order.
    #[cfg(test)]
    fn stage_phases(&self, stage_key: &str) -> Vec<(String, StagePhase)> {
        let Some(phases) = self
            .stages
            .get(stage_key)
            .and_then(|s| s.get("phases"))
            .and_then(Value::as_object)
        else {
            return Vec::new();
        };
        let ordered_names: Vec<&String> = match self.phase_order.get(stage_key) {
            Some(order) if order.len() == phases.len() => order.iter().collect(),
            _ => phases.keys().collect(),
        };
        ordered_names
            .into_iter()
            .filter_map(|name| {
                let raw = phases.get(name)?;
                let parsed: StagePhase = serde_json::from_value(raw.clone()).ok()?;
                Some((name.clone(), parsed))
            })
            .collect()
    }

    /// Returns runnable stage IDs carrying typed `trigger` in declaration order.
    pub fn runnable_trigger(&self, trigger: StageTrigger) -> Vec<(String, Value)> {
        self.runnable(trigger.as_str())
    }

    /// Returns base-branch `[[review_checks]]` whose path globs match at least one changed file.
    pub fn matching_review_checks(&self, changed_paths: &[String]) -> Vec<ReviewCheck> {
        matching_review_checks(&self.review_checks, changed_paths)
    }
}

/// Filter `checks` to those whose `paths` globs match at least one changed file.
pub fn matching_review_checks(
    checks: &[ReviewCheck],
    changed_paths: &[String],
) -> Vec<ReviewCheck> {
    if checks.is_empty() || changed_paths.is_empty() {
        return Vec::new();
    }
    checks
        .iter()
        .filter(|check| {
            check.paths.iter().any(|pat| {
                let trimmed = pat.trim();
                trimmed == "*"
                    || trimmed == "**"
                    || changed_paths.iter().any(|p| glob_match(trimmed, p))
            })
        })
        .cloned()
        .collect()
}

/// Reserved synthetic stage key for sandboxed browser acceptance (`[app]`).
pub const UI_ACCEPTANCE_STAGE: &str = "order-up-ui-acceptance";

/// Reserved synthetic stage key for sandboxed autonomous UI fuzzing (`[app.fuzz]`).
pub const UI_FUZZ_STAGE: &str = "order-up-ui-fuzz";

/// Allow-listed triggers for `[app.fuzz].trigger`.
pub const ALLOWED_FUZZ_TRIGGERS: &[&str] = &["scheduled", "extended", "verification", "on-demand"];

/// Allow-listed universal invariant names for `[app.fuzz].invariants`.
pub const ALLOWED_FUZZ_INVARIANTS: &[&str] = &[
    "no_uncaught_exceptions",
    "no_unhandled_promise_rejections",
    "no_console_errors",
    "no_http_error_codes",
    "no_http_5xx",
    "no_dead_routes",
];

pub const DEFAULT_FUZZ_TIME_BUDGET_SECS: u64 = 45;
pub const MIN_FUZZ_TIME_BUDGET_SECS: u64 = 5;
pub const MAX_FUZZ_TIME_BUDGET_SECS: u64 = 120;

pub const DEFAULT_FUZZ_MAX_STEPS: u64 = 200;
pub const MIN_FUZZ_MAX_STEPS: u64 = 1;
pub const MAX_FUZZ_MAX_STEPS: u64 = 2_000;

pub const DEFAULT_FUZZ_SHRINK_BUDGET_SECS: u64 = 20;
pub const MAX_FUZZ_SHRINK_BUDGET_SECS: u64 = 60;

const ALLOWED_APP_FUZZ_KEYS: &[&str] = &[
    "trigger",
    "spec",
    "seed",
    "time_budget_secs",
    "max_steps",
    "shrink_budget_secs",
    "invariants",
    "shadow",
];

/// Base-frozen `[app.fuzz]` configuration for sandboxed Bombadil autonomous UI fuzzing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppFuzzConfig {
    pub trigger: Vec<String>,
    pub spec: Option<String>,
    pub seed: Option<u64>,
    pub time_budget_secs: u64,
    pub max_steps: u64,
    pub shrink_budget_secs: u64,
    pub invariants: Vec<String>,
    pub shadow: bool,
}

fn is_safe_fuzz_spec_path(path: &str) -> bool {
    if path.is_empty()
        || path.len() > 240
        || path.starts_with('/')
        || path.contains('\\')
        || path.chars().any(char::is_control)
    {
        return false;
    }
    if path
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return false;
    }
    path.ends_with(".ts") || path.ends_with(".js")
}

/// Strictly validates an `[app.fuzz]` JSON table from a base-frozen manifest.
pub fn parse_app_fuzz_config(raw: &Value) -> Result<AppFuzzConfig> {
    let obj = raw
        .as_object()
        .ok_or_else(|| anyhow!("[app.fuzz] must be a table"))?;
    for key in obj.keys() {
        ensure!(
            ALLOWED_APP_FUZZ_KEYS.contains(&key.as_str()),
            "Unsupported [app.fuzz] key `{key}`"
        );
    }

    let trigger = match obj.get("trigger") {
        None => vec!["scheduled".to_owned(), "extended".to_owned()],
        Some(v) => {
            let arr = v
                .as_array()
                .filter(|a| !a.is_empty() && a.len() <= ALLOWED_FUZZ_TRIGGERS.len())
                .ok_or_else(|| anyhow!("[app.fuzz].trigger must be a non-empty list"))?;
            let mut out = Vec::with_capacity(arr.len());
            let mut seen = BTreeSet::new();
            for item in arr {
                let s = item
                    .as_str()
                    .filter(|t| ALLOWED_FUZZ_TRIGGERS.contains(t))
                    .ok_or_else(|| anyhow!("[app.fuzz].trigger contains an unsupported trigger"))?;
                ensure!(
                    seen.insert(s),
                    "[app.fuzz].trigger contains duplicate trigger `{s}`"
                );
                out.push(s.to_owned());
            }
            out
        }
    };

    let spec = match obj.get("spec") {
        None => None,
        Some(v) => {
            let s = v
                .as_str()
                .filter(|p| is_safe_fuzz_spec_path(p))
                .ok_or_else(|| {
                    anyhow!(
                        "[app.fuzz].spec must be a safe relative `.ts` or `.js` repository path"
                    )
                })?;
            Some(s.to_owned())
        }
    };

    let seed = match obj.get("seed") {
        None => None,
        Some(v) => {
            let n = v
                .as_u64()
                .filter(|_| !v.is_boolean() && v.is_u64())
                .ok_or_else(|| anyhow!("[app.fuzz].seed must be a non-negative integer"))?;
            Some(n)
        }
    };

    let time_budget_secs = match obj.get("time_budget_secs") {
        None => DEFAULT_FUZZ_TIME_BUDGET_SECS,
        Some(v) => {
            let n = v
                .as_u64()
                .filter(|n| (MIN_FUZZ_TIME_BUDGET_SECS..=MAX_FUZZ_TIME_BUDGET_SECS).contains(n))
                .ok_or_else(|| {
                    anyhow!(
                        "[app.fuzz].time_budget_secs must be between {MIN_FUZZ_TIME_BUDGET_SECS} and {MAX_FUZZ_TIME_BUDGET_SECS}"
                    )
                })?;
            n
        }
    };

    let max_steps = match obj.get("max_steps") {
        None => DEFAULT_FUZZ_MAX_STEPS,
        Some(v) => {
            let n = v
                .as_u64()
                .filter(|n| (MIN_FUZZ_MAX_STEPS..=MAX_FUZZ_MAX_STEPS).contains(n))
                .ok_or_else(|| {
                    anyhow!(
                        "[app.fuzz].max_steps must be between {MIN_FUZZ_MAX_STEPS} and {MAX_FUZZ_MAX_STEPS}"
                    )
                })?;
            n
        }
    };

    let shrink_budget_secs = match obj.get("shrink_budget_secs") {
        None => DEFAULT_FUZZ_SHRINK_BUDGET_SECS,
        Some(v) => {
            let n = v
                .as_u64()
                .filter(|n| *n <= MAX_FUZZ_SHRINK_BUDGET_SECS)
                .ok_or_else(|| {
                    anyhow!(
                        "[app.fuzz].shrink_budget_secs must be between 0 and {MAX_FUZZ_SHRINK_BUDGET_SECS}"
                    )
                })?;
            n
        }
    };

    let invariants = match obj.get("invariants") {
        None => vec![
            "no_uncaught_exceptions".to_owned(),
            "no_unhandled_promise_rejections".to_owned(),
            "no_console_errors".to_owned(),
            "no_http_error_codes".to_owned(),
        ],
        Some(v) => {
            let arr = v
                .as_array()
                .filter(|a| !a.is_empty() && a.len() <= ALLOWED_FUZZ_INVARIANTS.len())
                .ok_or_else(|| anyhow!("[app.fuzz].invariants must be a non-empty list"))?;
            let mut out = Vec::with_capacity(arr.len());
            let mut seen = BTreeSet::new();
            for item in arr {
                let s = item
                    .as_str()
                    .filter(|inv| ALLOWED_FUZZ_INVARIANTS.contains(inv))
                    .ok_or_else(|| {
                        anyhow!("[app.fuzz].invariants contains an unsupported invariant")
                    })?;
                ensure!(
                    seen.insert(s),
                    "[app.fuzz].invariants contains duplicate invariant `{s}`"
                );
                out.push(s.to_owned());
            }
            out
        }
    };

    let shadow = match obj.get("shadow") {
        None => true,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| anyhow!("[app.fuzz].shadow must be a boolean"))?,
    };

    Ok(AppFuzzConfig {
        trigger,
        spec,
        seed,
        time_budget_secs,
        max_steps,
        shrink_budget_secs,
        invariants,
        shadow,
    })
}

/// Extracts and validates optional `[app.fuzz]` from a manifest `[app]` value.
pub fn extract_app_fuzz_config(app: &Value) -> Result<Option<AppFuzzConfig>> {
    let Some(fuzz) = app.as_object().and_then(|o| o.get("fuzz")) else {
        return Ok(None);
    };
    parse_app_fuzz_config(fuzz).map(Some)
}

impl StagePlan {
    fn app_fuzz_stage(&self, trigger: &str) -> Option<(String, Value)> {
        let app = self.app.as_ref()?;
        let fuzz = extract_app_fuzz_config(app).ok()??;
        if !fuzz.trigger.iter().any(|t| t == trigger) {
            return None;
        }
        Some((
            UI_FUZZ_STAGE.to_owned(),
            serde_json::json!({
                "name": "Autonomous UI fuzzing",
                "app": app,
                "hours": 1
            }),
        ))
    }

    /// Returns runnable stage IDs carrying `trigger` in declaration order.
    pub fn runnable(&self, trigger: &str) -> Vec<(String, Value)> {
        let mut selected: Vec<(String, Value)> = self
            .stage_order
            .iter()
            .filter_map(|key| {
                let stage = self.stages.get(key)?;
                let triggers = stage.get("trigger")?.as_array()?;
                let has_trigger = triggers.iter().any(|t| t.as_str() == Some(trigger));
                let has_argv = stage.get("argv").is_some();
                if has_trigger && has_argv {
                    Some((key.clone(), stage.clone()))
                } else {
                    None
                }
            })
            .collect();
        if trigger != "verification" {
            if let Some(fuzz_stage) = self.app_fuzz_stage(trigger) {
                selected.push(fuzz_stage);
            }
        }
        selected
    }

    /// Returns `(selected, skipped_keys)` for runnable stages carrying `trigger`,
    /// filtered by `[scope]` rules (`ignore` / `escalate_all`) and each stage/phase's
    /// optional `paths`, `always_on`, and `only_tiers` declarations.
    pub fn runnable_for_paths(&self, trigger: &str, changed_paths: &[String]) -> ScopedStages {
        crate::scope::select_stages_for_paths(self, self.runnable(trigger), trigger, changed_paths)
    }

    /// Returns the verification stages required to admit a candidate.
    pub fn verification_stages(&self) -> Result<Vec<(String, Value)>> {
        let mut selected = self.runnable("verification");
        if selected.is_empty() {
            match self.manifest.as_deref() {
                None => bail!(
                    "The repository has no stage manifest (.order-up.toml or .orderup.toml), so it declares no verification stage and order up will not verify it"
                ),
                Some(name) => bail!(
                    "The repository's {name} declares no verification stage, so order up will not verify it"
                ),
            }
        }
        if let Some(ref app) = self.app {
            selected.push((
                UI_ACCEPTANCE_STAGE.to_owned(),
                serde_json::json!({
                    "name": "Browser acceptance",
                    "app": app,
                    "hours": 1
                }),
            ));
            if let Some(fuzz_stage) = self.app_fuzz_stage("verification") {
                selected.push(fuzz_stage);
            }
        }
        Ok(selected)
    }

    /// Returns `(selected, skipped_keys)` for verification stages filtered by
    /// `[scope]` rules (`ignore` / `escalate_all`) and each stage/phase's optional
    /// `paths`, `always_on`, and `only_tiers` declarations.
    ///
    /// Preserves the manifest-level requirement that at least one verification
    /// stage is declared before scoping is applied.
    pub fn verification_stages_for_paths(&self, changed_paths: &[String]) -> Result<ScopedStages> {
        let all = self.verification_stages()?;
        Ok(crate::scope::select_stages_for_paths(
            self,
            all,
            "verification",
            changed_paths,
        ))
    }

    pub fn is_stage_queueable(stage: &Value) -> bool {
        if stage.get("argv").is_none() {
            return false;
        }
        let Some(triggers) = stage.get("trigger").and_then(Value::as_array) else {
            return false;
        };
        triggers
            .iter()
            .filter_map(Value::as_str)
            .filter_map(StageTrigger::parse)
            .any(StageTrigger::is_branch_trigger)
    }

    /// Partition `selected` stages into topological execution waves according to `depends_on`.
    /// Every stage in wave `i` has all of its in-selection dependencies in waves `< i`,
    /// preserving declaration order within each wave. Fails if a cycle exists.
    pub fn topo_waves(&self, selected: &[StageEntry]) -> Result<Vec<Vec<StageEntry>>> {
        topo_waves(selected)
    }

    /// Validate that every stage declaring `sandbox_template` selects a template present in
    /// the controller's configured `sandbox_templates` allowlist.
    pub fn validate_sandbox_templates(&self, allowlist: &BTreeMap<String, String>) -> Result<()> {
        for key in &self.stage_order {
            if let Some(stage) = self.stages.get(key) {
                if let Some(tmpl) = stage_sandbox_template(stage) {
                    ensure!(
                        is_valid_k8s_dns_label(tmpl),
                        "Stage `{key}` has invalid sandbox_template `{tmpl}`"
                    );
                    ensure!(
                        allowlist.contains_key(tmpl),
                        "Stage `{key}` sandbox_template `{tmpl}` is not allowlisted by controller sandbox_templates"
                    );
                }
            }
        }
        Ok(())
    }
}

/// Returns true iff `name` is a valid Kubernetes DNS label (`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`).
pub fn is_valid_k8s_dns_label(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && !name.starts_with('-')
        && !name.ends_with('-')
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Returns true iff `name` matches the artifact name contract `^[a-z0-9][a-z0-9-]{0,31}$`.
pub fn is_valid_artifact_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 32
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Optional per-stage `sandbox_template` name.
pub fn stage_sandbox_template(stage: &Value) -> Option<&str> {
    stage.get("sandbox_template").and_then(Value::as_str)
}

/// Optional per-stage `parallel_sandbox` flag (defaults to `false`).
pub fn stage_parallel_sandbox(stage: &Value) -> bool {
    stage
        .get("parallel_sandbox")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// Optional per-stage `depends_on` stage keys.
pub fn stage_depends_on(stage: &Value) -> Vec<String> {
    stage
        .get("depends_on")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(ToOwned::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Optional per-stage `produces_artifact` identifier.
pub fn stage_produces_artifact(stage: &Value) -> Option<&str> {
    stage.get("produces_artifact").and_then(Value::as_str)
}

/// Optional per-stage `consumes_artifact` identifier.
pub fn stage_consumes_artifact(stage: &Value) -> Option<&str> {
    stage.get("consumes_artifact").and_then(Value::as_str)
}

/// Partition `stages` into deterministic topological execution waves based on `depends_on`.
///
/// Dependencies outside `stages` (for example, skipped by path scoping or belonging to another
/// trigger) do not block scheduling here; manifest-level validation ensures all declared edges
/// exist and form a DAG.
pub fn topo_waves(stages: &[StageEntry]) -> Result<Vec<Vec<StageEntry>>> {
    if stages.is_empty() {
        return Ok(Vec::new());
    }
    let index_by_key: BTreeMap<&str, usize> = stages
        .iter()
        .enumerate()
        .map(|(idx, (k, _))| (k.as_str(), idx))
        .collect();
    let n = stages.len();
    let mut indegree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (idx, (key, stage)) in stages.iter().enumerate() {
        let mut seen = BTreeSet::new();
        for dep in stage_depends_on(stage) {
            if dep == *key {
                bail!("Stage `{key}` cannot depend on itself");
            }
            if let Some(&dep_idx) = index_by_key.get(dep.as_str()) {
                if seen.insert(dep_idx) {
                    indegree[idx] += 1;
                    dependents[dep_idx].push(idx);
                }
            }
        }
    }

    let mut current: Vec<usize> = (0..n).filter(|&i| indegree[i] == 0).collect();
    let mut waves: Vec<Vec<StageEntry>> = Vec::new();
    let mut scheduled = 0usize;
    while !current.is_empty() {
        current.sort_unstable();
        let mut wave = Vec::with_capacity(current.len());
        let mut next = Vec::new();
        for idx in current {
            scheduled += 1;
            wave.push(stages[idx].clone());
            for &child in &dependents[idx] {
                indegree[child] -= 1;
                if indegree[child] == 0 {
                    next.push(child);
                }
            }
        }
        waves.push(wave);
        current = next;
    }

    if scheduled != n {
        let cycle_nodes: Vec<&str> = (0..n)
            .filter(|&i| indegree[i] > 0)
            .map(|i| stages[i].0.as_str())
            .collect();
        bail!(
            "Cyclic stage depends_on DAG detected involving: {}",
            cycle_nodes.join(", ")
        );
    }
    Ok(waves)
}

fn validate_stage_dag(stage_order: &[String], stages: &BTreeMap<String, Value>) -> Result<()> {
    let mut producers: BTreeMap<String, String> = BTreeMap::new();
    for key in stage_order {
        let Some(stage) = stages.get(key) else {
            continue;
        };
        for dep in stage_depends_on(stage) {
            ensure!(
                stages.contains_key(&dep),
                "Stage `{key}` depends_on unknown stage `{dep}`"
            );
        }
        if let Some(art) = stage_produces_artifact(stage) {
            if let Some(prev) = producers.insert(art.to_owned(), key.clone()) {
                bail!(
                    "Artifact `{art}` cannot be produced by both stage `{prev}` and stage `{key}`"
                );
            }
        }
    }

    // Validate acyclicity across the entire resolved stage graph.
    let entries: Vec<StageEntry> = stage_order
        .iter()
        .filter_map(|k| stages.get(k).map(|v| (k.clone(), v.clone())))
        .collect();
    let _ = topo_waves(&entries)?;

    // Validate every consumes_artifact references a producer reachable via depends_on.
    for key in stage_order {
        let Some(stage) = stages.get(key) else {
            continue;
        };
        if let Some(art) = stage_consumes_artifact(stage) {
            let producer = producers.get(art).ok_or_else(|| {
                anyhow!(
                    "Stage `{key}` consumes_artifact `{art}` which is not produced by any stage"
                )
            })?;
            // BFS over transitive depends_on ancestors of `key`.
            let mut visited: BTreeSet<String> = BTreeSet::new();
            let mut queue: std::collections::VecDeque<String> =
                stage_depends_on(stage).into_iter().collect();
            let mut reachable = false;
            while let Some(dep) = queue.pop_front() {
                if dep == *producer {
                    reachable = true;
                    break;
                }
                if visited.insert(dep.clone()) {
                    if let Some(dep_stage) = stages.get(&dep) {
                        for grand in stage_depends_on(dep_stage) {
                            if !visited.contains(&grand) {
                                queue.push_back(grand);
                            }
                        }
                    }
                }
            }
            ensure!(
                reachable,
                "Stage `{key}` consumes_artifact `{art}` from stage `{producer}`, which must be listed in depends_on"
            );
        }
    }

    Ok(())
}

/// Deterministic, non-backtracking path glob matcher supporting `**` (zero or
/// more path segments), `*` (zero or more non-`/` characters), and `?` (one
/// non-`/` character).
pub fn glob_match(pattern: &str, path: &str) -> bool {
    let norm_pat = normalize_rel_path(pattern);
    let norm_path = normalize_rel_path(path);
    if norm_pat.is_empty() || norm_path.is_empty() {
        return false;
    }

    let mut pi = 0usize;
    let mut si = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_si = 0usize;

    while let Some((path_seg, next_si)) = next_segment(norm_path, si) {
        if let Some((pat_seg, next_pi)) = next_segment(norm_pat, pi) {
            if pat_seg == "**" {
                pi = next_pi;
                while let Some((peek_seg, peek_next)) = next_segment(norm_pat, pi) {
                    if peek_seg == "**" {
                        pi = peek_next;
                    } else {
                        break;
                    }
                }
                if next_segment(norm_pat, pi).is_none() {
                    return true;
                }
                star_pi = Some(pi);
                star_si = si;
                continue;
            }
            if segment_glob_match(pat_seg, path_seg) {
                pi = next_pi;
                si = next_si;
                continue;
            }
        }
        if let Some(sp) = star_pi {
            let Some((_, next_star_si)) = next_segment(norm_path, star_si) else {
                return false;
            };
            star_si = next_star_si;
            si = star_si;
            pi = sp;
        } else {
            return false;
        }
    }

    while let Some((pat_seg, next_pi)) = next_segment(norm_pat, pi) {
        if pat_seg == "**" {
            pi = next_pi;
        } else {
            return false;
        }
    }
    true
}

#[inline]
fn next_segment(s: &str, mut pos: usize) -> Option<(&str, usize)> {
    let bytes = s.as_bytes();
    while pos < bytes.len() && bytes[pos] == b'/' {
        pos += 1;
    }
    if pos >= bytes.len() {
        return None;
    }
    let start = pos;
    while pos < bytes.len() && bytes[pos] != b'/' {
        pos += 1;
    }
    Some((&s[start..pos], pos))
}

fn normalize_rel_path(raw: &str) -> &str {
    let mut s = raw.trim_start_matches('/');
    while let Some(rest) = s.strip_prefix("./") {
        s = rest;
    }
    s
}

fn segment_glob_match(pat: &str, seg: &str) -> bool {
    if !pat.contains(['*', '?']) {
        return pat == seg;
    }
    let mut pi = 0usize;
    let mut si = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_si = 0usize;

    while si < seg.len() {
        if let Some(pch) = pat[pi..].chars().next() {
            if pch == '*' {
                pi += 1;
                while pat.as_bytes().get(pi) == Some(&b'*') {
                    pi += 1;
                }
                star_pi = Some(pi);
                star_si = si;
                continue;
            }
            let Some(sch) = seg[si..].chars().next() else {
                return false;
            };
            if pch == '?' || pch == sch {
                pi += pch.len_utf8();
                si += sch.len_utf8();
                continue;
            }
        }
        if let Some(sp) = star_pi {
            let Some(sch) = seg[star_si..].chars().next() else {
                return false;
            };
            star_si += sch.len_utf8();
            si = star_si;
            pi = sp;
        } else {
            return false;
        }
    }

    while pat.as_bytes().get(pi) == Some(&b'*') {
        pi += 1;
    }
    pi == pat.len()
}

/// Returns true when a stage should run for the given changed file paths.
///
/// Unscoped stages (no `paths` declared) and empty diffs (e.g., branch-head
/// stage runs where `base == head`) always match.
pub fn stage_matches_paths(stage: &Value, changed_paths: &[String]) -> bool {
    if changed_paths.is_empty() {
        return true;
    }
    let Some(paths) = stage.get("paths").and_then(Value::as_array) else {
        return true;
    };
    if paths.is_empty() {
        return true;
    }
    let always_on = stage
        .get("always_on")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);

    for changed in changed_paths {
        if paths
            .iter()
            .chain(always_on.iter())
            .filter_map(Value::as_str)
            .any(|pat| glob_match(pat, changed))
        {
            return true;
        }
    }
    false
}

/// Returns true when `name` is a valid Cargo package name safe for CLI `-p` flags.
pub fn is_valid_cargo_package_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphabetic()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn virtual_scope_name_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9_-]{0,47}$").expect("valid virtual scope regex"))
}

fn validate_single_path_glob(context: &str, pat: &str) -> Result<()> {
    ensure!(
        !pat.is_empty() && pat.len() <= MAX_PATH_GLOB_LEN && !pat.trim().is_empty(),
        "{context} entries must be non-empty strings at most {MAX_PATH_GLOB_LEN} bytes"
    );
    ensure!(
        !pat.starts_with('/')
            && !pat.ends_with('/')
            && !pat.contains('\\')
            && !pat.contains("//")
            && !pat
                .chars()
                .any(|c| c.is_control() || matches!(c, ';' | '|' | '&' | '`' | '$'))
            && !Path::new(pat)
                .components()
                .any(|c| c == std::path::Component::ParentDir),
        "{context} glob `{pat}` must stay within repository without shell metacharacters (use `dir/**` instead of trailing `/`)"
    );
    Ok(())
}

fn validate_path_globs_list(
    context: &str,
    value: &Value,
    allow_empty: bool,
) -> Result<Vec<String>> {
    let arr = value
        .as_array()
        .filter(|a| (allow_empty || !a.is_empty()) && a.len() <= MAX_PATH_GLOBS)
        .ok_or_else(|| {
            if allow_empty {
                anyhow!("{context} must list at most {MAX_PATH_GLOBS} globs")
            } else {
                anyhow!("{context} must list between 1 and {MAX_PATH_GLOBS} globs")
            }
        })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let pat = item
            .as_str()
            .ok_or_else(|| anyhow!("{context} entries must be non-empty strings"))?;
        validate_single_path_glob(context, pat)?;
        out.push(pat.to_owned());
    }
    Ok(out)
}

fn validate_path_globs(stage_key: &str, field: &str, value: &Value) -> Result<()> {
    let _ = validate_path_globs_list(&format!("Stage `{stage_key}` {field}"), value, false)?;
    Ok(())
}

fn validate_only_tiers(stage_key: &str, value: &Value) -> Result<()> {
    let arr = value
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= ALLOWED_PHASE_TIERS.len())
        .ok_or_else(|| {
            anyhow!(
                "Stage `{stage_key}` only_tiers must list between 1 and {} known tiers",
                ALLOWED_PHASE_TIERS.len()
            )
        })?;
    let mut seen = BTreeSet::new();
    for item in arr {
        let raw_tier = item
            .as_str()
            .ok_or_else(|| anyhow!("Stage `{stage_key}` only_tiers entries must be strings"))?;
        let tier = PhaseTier::parse(raw_tier).ok_or_else(|| {
            anyhow!("Unknown tier `{raw_tier}` in only_tiers on stage `{stage_key}`")
        })?;
        ensure!(
            seen.insert(tier),
            "Duplicate tier `{raw_tier}` in only_tiers on stage `{stage_key}`"
        );
    }
    Ok(())
}

fn validate_nextest_filter(scope_name: &str, expr: &str) -> Result<()> {
    ensure!(
        !expr.trim().is_empty() && expr.len() <= MAX_FILTER_EXPR_LEN,
        "Virtual scope `{scope_name}` nextest_filter must be a non-empty string at most {MAX_FILTER_EXPR_LEN} bytes"
    );
    ensure!(
        !expr.trim_start().starts_with('-'),
        "Virtual scope `{scope_name}` nextest_filter must not start with '-'"
    );
    ensure!(
        expr.chars().all(|c| {
            c.is_ascii_alphanumeric()
                || matches!(
                    c,
                    '_' | '-' | ':' | '.' | '/' | '=' | '~' | '(' | ')' | ' ' | '*'
                )
        }),
        "Virtual scope `{scope_name}` nextest_filter contains disallowed characters or shell metacharacters"
    );
    let mut depth = 0i32;
    for ch in expr.chars() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                ensure!(
                    depth >= 0,
                    "Virtual scope `{scope_name}` nextest_filter has unbalanced parentheses"
                );
            }
            _ => {}
        }
    }
    ensure!(
        depth == 0,
        "Virtual scope `{scope_name}` nextest_filter has unbalanced parentheses"
    );
    Ok(())
}

fn validate_cargo_test_filter(scope_name: &str, expr: &str) -> Result<()> {
    ensure!(
        !expr.is_empty() && expr.len() <= MAX_FILTER_EXPR_LEN,
        "Virtual scope `{scope_name}` cargo_test_filter must be a non-empty string at most {MAX_FILTER_EXPR_LEN} bytes"
    );
    ensure!(
        !expr.trim_start().starts_with('-'),
        "Virtual scope `{scope_name}` cargo_test_filter must not start with '-'"
    );
    ensure!(
        expr.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | ':' | '.' | '/')),
        "Virtual scope `{scope_name}` cargo_test_filter contains disallowed characters or shell metacharacters"
    );
    Ok(())
}

/// Strictly validate `[scope]` and `[scope.virtual.<name>]`, merging over any inherited project-type scope.
pub fn validate_scope_config(
    value: &Value,
    inherited: Option<&ScopeConfig>,
) -> Result<ScopeConfig> {
    let obj = value
        .as_object()
        .ok_or_else(|| anyhow!("[scope] must be a table"))?;
    for key in obj.keys() {
        ensure!(
            ALLOWED_SCOPE_KEYS.contains(&key.as_str()),
            "Unknown field `{key}` in [scope]"
        );
    }

    let mut cfg = inherited.cloned().unwrap_or_default();

    if let Some(cw_val) = obj.get("cargo_workspace") {
        cfg.cargo_workspace = cw_val
            .as_bool()
            .ok_or_else(|| anyhow!("[scope] cargo_workspace must be a boolean"))?;
    }
    if let Some(ignore_val) = obj.get("ignore") {
        cfg.ignore = validate_path_globs_list("[scope] ignore", ignore_val, true)?;
    }
    if let Some(escalate_val) = obj.get("escalate_all") {
        cfg.escalate_all = validate_path_globs_list("[scope] escalate_all", escalate_val, true)?;
    }
    if let Some(dead_val) = obj.get("dead_dependency_items") {
        let s = dead_val
            .as_str()
            .ok_or_else(|| anyhow!("[scope] dead_dependency_items must be a string"))?;
        let mode = DeadDependencyItemsMode::parse(s).ok_or_else(|| {
            anyhow!(
                "[scope] invalid dead_dependency_items `{s}` (allowed: {})",
                ALLOWED_DEAD_DEPENDENCY_MODES.join(", ")
            )
        })?;
        cfg.dead_dependency_items = Some(mode);
    }
    if let Some(dead_sched_val) = obj.get("dead_dependency_items_scheduled") {
        let s = dead_sched_val
            .as_str()
            .ok_or_else(|| anyhow!("[scope] dead_dependency_items_scheduled must be a string"))?;
        let mode = DeadDependencyItemsMode::parse(s).ok_or_else(|| {
            anyhow!(
                "[scope] invalid dead_dependency_items_scheduled `{s}` (allowed: {})",
                ALLOWED_DEAD_DEPENDENCY_MODES.join(", ")
            )
        })?;
        cfg.dead_dependency_items_scheduled = Some(mode);
    }
    if let Some(virtual_val) = obj.get("virtual") {
        let vmap = virtual_val
            .as_object()
            .ok_or_else(|| anyhow!("[scope.virtual] must be a table"))?;
        ensure!(
            vmap.len() <= MAX_VIRTUAL_SCOPES,
            "[scope.virtual] may declare at most {MAX_VIRTUAL_SCOPES} virtual scopes"
        );
        let mut merged_virtual = cfg.virtual_scopes.clone();
        for (vname, vdef) in vmap {
            ensure!(
                virtual_scope_name_regex().is_match(vname),
                "Invalid virtual scope name `{vname}`"
            );
            let vobj = vdef
                .as_object()
                .ok_or_else(|| anyhow!("[scope.virtual.{vname}] must be a table"))?;
            for vk in vobj.keys() {
                ensure!(
                    ALLOWED_VIRTUAL_SCOPE_KEYS.contains(&vk.as_str()),
                    "Unknown field `{vk}` in [scope.virtual.{vname}]"
                );
            }
            let crate_name = vobj
                .get("crate")
                .and_then(Value::as_str)
                .filter(|s| is_valid_cargo_package_name(s))
                .ok_or_else(|| {
                    anyhow!(
                        "[scope.virtual.{vname}] requires a valid Cargo package name in `crate`"
                    )
                })?
                .to_owned();
            let paths_val = vobj
                .get("paths")
                .ok_or_else(|| anyhow!("[scope.virtual.{vname}] requires `paths`"))?;
            let paths = validate_path_globs_list(
                &format!("[scope.virtual.{vname}] paths"),
                paths_val,
                false,
            )?;
            let nextest_filter = match vobj.get("nextest_filter") {
                None => None,
                Some(v) => {
                    let s = v.as_str().ok_or_else(|| {
                        anyhow!("[scope.virtual.{vname}] nextest_filter must be a string")
                    })?;
                    validate_nextest_filter(vname, s)?;
                    Some(s.to_owned())
                }
            };
            let cargo_test_filter = match vobj.get("cargo_test_filter") {
                None => None,
                Some(v) => {
                    let s = v.as_str().ok_or_else(|| {
                        anyhow!("[scope.virtual.{vname}] cargo_test_filter must be a string")
                    })?;
                    validate_cargo_test_filter(vname, s)?;
                    Some(s.to_owned())
                }
            };
            ensure!(
                !(nextest_filter.is_some() && cargo_test_filter.is_some()),
                "[scope.virtual.{vname}] cannot declare both nextest_filter and cargo_test_filter"
            );
            let crap_scope = match vobj.get("crap_scope") {
                None => None,
                Some(v) => {
                    let s = v.as_str().ok_or_else(|| {
                        anyhow!("[scope.virtual.{vname}] crap_scope must be a string")
                    })?;
                    let parsed = CrapScope::parse(s).ok_or_else(|| {
                        anyhow!(
                            "[scope.virtual.{vname}] invalid crap_scope `{s}` (allowed: {})",
                            ALLOWED_CRAP_SCOPES.join(", ")
                        )
                    })?;
                    Some(parsed)
                }
            };
            merged_virtual.insert(
                vname.clone(),
                VirtualScope {
                    crate_name,
                    paths,
                    nextest_filter,
                    cargo_test_filter,
                    crap_scope,
                },
            );
        }
        ensure!(
            merged_virtual.len() <= MAX_VIRTUAL_SCOPES,
            "[scope.virtual] may declare at most {MAX_VIRTUAL_SCOPES} virtual scopes"
        );
        cfg.virtual_scopes = merged_virtual;
    }

    Ok(cfg)
}

/// Choose manifest among `.order-up.toml`, `.orderup.toml`, and `.kitchen.toml`.
pub fn choose_manifest<'a>(present: &BTreeSet<&'a str>) -> (Option<&'a str>, Option<&'a str>) {
    let order = [MANIFEST, ORDERUP_MANIFEST, LEGACY_MANIFEST];
    let mut found = order.into_iter().filter(|name| present.contains(name));
    let chosen = found.next();
    let ignored = found.next();
    (chosen, ignored)
}

fn name_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9-]{0,31}$").expect("valid stage name regex"))
}

fn validate_stage_env_table(stage_key: &str, field: &str, env_val: &Value) -> Result<()> {
    let env_map = env_val
        .as_object()
        .ok_or_else(|| anyhow!("Stage `{stage_key}` {field} must be a table"))?;
    for (ek, ev) in env_map {
        ensure!(
            TUNABLE_ENV.contains(&ek.as_str()),
            "Stage env may only set allowed build variables; refused: {ek}"
        );
        let s = ev
            .as_str()
            .ok_or_else(|| anyhow!("Stage {field} `{ek}` value must be a string"))?;
        ensure!(
            s.len() <= MAX_ENV_VALUE_LEN && !s.contains(['\0', '\n', '\r']),
            "Stage {field} `{ek}` value must be at most {MAX_ENV_VALUE_LEN} bytes without NUL or newline characters"
        );
    }
    Ok(())
}

/// Validate a single stage table matching `projects.py::valid_stage`.
pub fn validate_stage(key: &str, stage: &Value) -> Result<()> {
    ensure!(
        key != UI_ACCEPTANCE_STAGE
            && key != UI_FUZZ_STAGE
            && key != order_up_adapters::verifier::ACCEPTANCE_TESTS_STAGE_NAME
            && name_regex().is_match(key),
        "Invalid stage key `{key}`"
    );
    let obj = stage
        .as_object()
        .ok_or_else(|| anyhow!("Stage `{key}` must be a table"))?;
    ensure!(
        obj.get("name")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty()),
        "Stage `{key}` requires a non-empty name"
    );
    let triggers = obj
        .get("trigger")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .ok_or_else(|| anyhow!("Stage `{key}` requires at least one trigger"))?;
    for t in triggers {
        let Some(ts) = t.as_str() else {
            bail!("Stage `{key}` trigger must be a string");
        };
        ensure!(
            StageTrigger::parse(ts).is_some(),
            "Unknown trigger `{ts}` on stage `{key}`"
        );
    }
    if let Some(phases_val) = obj.get("phases") {
        let phases = phases_val
            .as_object()
            .filter(|m| !m.is_empty() && m.len() <= 32)
            .ok_or_else(|| anyhow!("Stage `{key}` phases must declare between 1 and 32 phases"))?;
        ensure!(
            triggers
                .iter()
                .filter_map(Value::as_str)
                .filter_map(StageTrigger::parse)
                .any(|t| t == StageTrigger::Verification),
            "Stage `{key}` phases require a verification trigger"
        );
        ensure!(
            !obj.get("shardable")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            "Stage `{key}` cannot declare both phases and shardable"
        );
        for (phase_name, phase_val) in phases {
            let phase_obj = phase_val
                .as_object()
                .ok_or_else(|| anyhow!("Phase `{phase_name}` on stage `{key}` must be a table"))?;
            for pk in phase_obj.keys() {
                ensure!(
                    ALLOWED_PHASE_KEYS.contains(&pk.as_str()),
                    "Unknown field `{pk}` in phase `{phase_name}` on stage `{key}`"
                );
            }
            ensure!(
                phase_obj.contains_key("argv"),
                "Phase `{phase_name}` on stage `{key}` requires argv"
            );
            if let Some(fixtures) = phase_obj.get("fixtures") {
                ensure!(
                    fixtures.as_str().and_then(PhaseFixtures::parse).is_some(),
                    "Invalid fixtures on phase `{phase_name}`"
                );
            }
            if let Some(bg) = phase_obj.get("background") {
                ensure!(
                    bg.is_boolean(),
                    "Phase `{phase_name}` background must be bool"
                );
            }
            if let Some(excl) = phase_obj.get("exclusive") {
                ensure!(
                    excl.is_boolean(),
                    "Phase `{phase_name}` exclusive must be bool"
                );
            }
            if let Some(mem) = phase_obj.get("mem_per_shard_gb") {
                ensure!(
                    mem.as_i64().is_some_and(|v| v > 0),
                    "Phase `{phase_name}` mem_per_shard_gb must be a positive integer"
                );
            }
            if let Some(jobs) = phase_obj.get("jobs_per_shard") {
                ensure!(
                    jobs.as_i64().is_some_and(|v| v > 0),
                    "Phase `{phase_name}` jobs_per_shard must be a positive integer"
                );
            }
            if let Some(wrapper) = phase_obj
                .get("env")
                .and_then(Value::as_object)
                .and_then(|e| e.get("RUSTC_WRAPPER"))
                .and_then(Value::as_str)
            {
                ensure!(
                    wrapper.is_empty(),
                    "Phase `{phase_name}` cannot enable RUSTC_WRAPPER"
                );
            }
            if let Some(matrix) = phase_obj.get("env_matrix").and_then(Value::as_array) {
                for entry in matrix {
                    if let Some(wrapper) = entry
                        .as_object()
                        .and_then(|e| e.get("RUSTC_WRAPPER"))
                        .and_then(Value::as_str)
                    {
                        ensure!(
                            wrapper.is_empty(),
                            "Phase `{phase_name}` cannot enable RUSTC_WRAPPER"
                        );
                    }
                }
            }
            let mut synthetic = phase_obj.clone();
            synthetic.insert(
                "trigger".to_owned(),
                Value::Array(vec![Value::String("verification".to_owned())]),
            );
            validate_stage(phase_name, &Value::Object(synthetic))?;
        }
    }
    if let Some(paths_val) = obj.get("paths") {
        validate_path_globs(key, "paths", paths_val)?;
    }
    if let Some(always_val) = obj.get("always_on") {
        validate_path_globs(key, "always_on", always_val)?;
    }
    if let Some(tiers_val) = obj.get("only_tiers") {
        validate_only_tiers(key, tiers_val)?;
    }
    if let Some(tmpl_val) = obj.get("sandbox_template") {
        let tmpl = tmpl_val
            .as_str()
            .ok_or_else(|| anyhow!("Stage `{key}` sandbox_template must be a string"))?;
        ensure!(
            is_valid_k8s_dns_label(tmpl),
            "Stage `{key}` sandbox_template `{tmpl}` must be a valid Kubernetes DNS label"
        );
    }
    if let Some(par_val) = obj.get("parallel_sandbox") {
        ensure!(
            par_val.is_boolean(),
            "Stage `{key}` parallel_sandbox must be a boolean"
        );
    }
    if let Some(deps_val) = obj.get("depends_on") {
        let arr = deps_val
            .as_array()
            .filter(|a| a.len() <= MAX_STAGES)
            .ok_or_else(|| {
                anyhow!(
                    "Stage `{key}` depends_on must be a list of at most {MAX_STAGES} stage names"
                )
            })?;
        let mut seen = BTreeSet::new();
        for item in arr {
            let dep = item
                .as_str()
                .ok_or_else(|| anyhow!("Stage `{key}` depends_on entries must be strings"))?;
            ensure!(
                name_regex().is_match(dep),
                "Stage `{key}` depends_on contains invalid stage name `{dep}`"
            );
            ensure!(dep != key, "Stage `{key}` cannot depend on itself");
            ensure!(
                seen.insert(dep),
                "Stage `{key}` depends_on lists `{dep}` more than once"
            );
        }
    }
    let produces_art = match obj.get("produces_artifact") {
        None => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| anyhow!("Stage `{key}` produces_artifact must be a string"))?;
            ensure!(
                is_valid_artifact_name(s),
                "Stage `{key}` produces_artifact `{s}` must match ^[a-z0-9][a-z0-9-]{{0,31}}$"
            );
            Some(s)
        }
    };
    let consumes_art = match obj.get("consumes_artifact") {
        None => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| anyhow!("Stage `{key}` consumes_artifact must be a string"))?;
            ensure!(
                is_valid_artifact_name(s),
                "Stage `{key}` consumes_artifact `{s}` must match ^[a-z0-9][a-z0-9-]{{0,31}}$"
            );
            Some(s)
        }
    };
    if let (Some(p), Some(c)) = (produces_art, consumes_art) {
        ensure!(
            p != c,
            "Stage `{key}` cannot both produce and consume artifact `{p}`"
        );
    }
    if let Some(env_val) = obj.get("env") {
        validate_stage_env_table(key, "env", env_val)?;
    }
    if let Some(matrix_val) = obj.get("env_matrix") {
        let cases = matrix_val
            .as_array()
            .filter(|a| !a.is_empty() && a.len() <= MAX_ENV_MATRIX_CASES)
            .ok_or_else(|| {
                anyhow!(
                    "Stage `{key}` env_matrix must list between 1 and {MAX_ENV_MATRIX_CASES} env tables"
                )
            })?;
        for (idx, case) in cases.iter().enumerate() {
            let map = case.as_object().filter(|m| !m.is_empty()).ok_or_else(|| {
                anyhow!("Stage `{key}` env_matrix[{idx}] must be a non-empty table")
            })?;
            let _ = map;
            validate_stage_env_table(key, &format!("env_matrix[{idx}]"), case)?;
        }
    }
    if let Some(argv_val) = obj.get("argv") {
        let argv = argv_val
            .as_array()
            .filter(|a| !a.is_empty())
            .ok_or_else(|| anyhow!("Stage `{key}` argv must be a non-empty list"))?;
        ensure!(
            argv[0].as_str().is_some_and(|s| !s.is_empty()),
            "Stage `{key}` argv[0] must be non-empty"
        );
        for item in argv {
            ensure!(item.is_string(), "Stage `{key}` argv items must be strings");
        }
        if let Some(cwd) = obj.get("cwd").and_then(Value::as_str) {
            let p = Path::new(cwd);
            ensure!(
                !p.is_absolute() && !p.components().any(|c| c == std::path::Component::ParentDir),
                "Stage `{key}` cwd must stay within repository"
            );
        }
        if let Some(hours) = obj.get("hours") {
            let h = hours
                .as_i64()
                .ok_or_else(|| anyhow!("Stage `{key}` hours must be an integer"))?;
            ensure!((1..=72).contains(&h), "Stage `{key}` hours out of range");
        }
        if let Some(mib) = obj.get("log_mib") {
            let m = mib
                .as_i64()
                .ok_or_else(|| anyhow!("Stage `{key}` log_mib must be an integer"))?;
            ensure!(
                (1..=1024).contains(&m),
                "Stage `{key}` log_mib out of range"
            );
        }
    } else {
        ensure!(
            obj.get("contract")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty()),
            "Stage `{key}` without argv must declare a contract"
        );
    }
    Ok(())
}

/// Compute the deterministic policy hash matching `stages.py::digest`.
pub fn policy_digest(
    stage_order: &[String],
    phase_order: &BTreeMap<String, Vec<String>>,
    criteria_order: &[String],
    stages: &BTreeMap<String, Value>,
    app: Option<&Value>,
    scope: Option<&ScopeConfig>,
) -> String {
    policy_digest_with_review_checks(
        stage_order,
        phase_order,
        criteria_order,
        stages,
        app,
        scope,
        &[],
    )
}

pub fn policy_digest_with_review_checks(
    stage_order: &[String],
    phase_order: &BTreeMap<String, Vec<String>>,
    criteria_order: &[String],
    stages: &BTreeMap<String, Value>,
    app: Option<&Value>,
    scope: Option<&ScopeConfig>,
    review_checks: &[ReviewCheck],
) -> String {
    policy_digest_full(
        stage_order,
        phase_order,
        criteria_order,
        stages,
        app,
        scope,
        review_checks,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn policy_digest_full(
    stage_order: &[String],
    phase_order: &BTreeMap<String, Vec<String>>,
    criteria_order: &[String],
    stages: &BTreeMap<String, Value>,
    app: Option<&Value>,
    scope: Option<&ScopeConfig>,
    review_checks: &[ReviewCheck],
    trace: Option<&TracePolicy>,
) -> String {
    let quick_order: Vec<String> = stage_order
        .iter()
        .filter(|k| {
            stages.get(*k).is_some_and(|s| {
                s.get("argv").is_some()
                    && s.get("trigger")
                        .and_then(Value::as_array)
                        .is_some_and(|ts| ts.iter().any(|t| t.as_str() == Some("quick")))
            })
        })
        .cloned()
        .collect();

    let part_order: Vec<Value> = stage_order
        .iter()
        .filter_map(|k| {
            let phases = stages.get(k)?.get("phases")?.as_object()?;
            let ordered_keys: Vec<Value> = match phase_order.get(k) {
                Some(order) if order.len() == phases.len() => {
                    order.iter().map(|pk| Value::String(pk.clone())).collect()
                }
                _ => phases.keys().map(|pk| Value::String(pk.clone())).collect(),
            };
            Some(Value::Array(vec![
                Value::String(k.clone()),
                Value::Array(ordered_keys),
            ]))
        })
        .collect();

    let mut declared = Value::Object(
        stages
            .iter()
            .map(|(k, v)| (k.clone(), canonicalize_value(v)))
            .collect(),
    );

    if !part_order.is_empty() {
        let verification_order: Vec<Value> = stage_order
            .iter()
            .filter(|k| {
                stages.get(*k).is_some_and(|s| {
                    s.get("trigger")
                        .and_then(Value::as_array)
                        .is_some_and(|ts| ts.iter().any(|t| t.as_str() == Some("verification")))
                })
            })
            .map(|k| Value::String(k.clone()))
            .collect();
        let mut obj = Map::new();
        obj.insert("part_order".into(), Value::Array(part_order));
        obj.insert("stages".into(), declared);
        obj.insert(
            "verification_order".into(),
            Value::Array(verification_order),
        );
        declared = Value::Object(obj);
    }
    if !quick_order.is_empty() {
        let mut obj = Map::new();
        obj.insert(
            "quick_order".into(),
            Value::Array(quick_order.into_iter().map(Value::String).collect()),
        );
        obj.insert("stages".into(), declared);
        declared = Value::Object(obj);
    }
    if let Some(app_val) = app {
        let mut app_copy = canonicalize_value(app_val);
        if let Some(app_obj) = app_copy.as_object_mut() {
            if let Some(Value::Object(criteria)) = app_obj.get("criteria").cloned() {
                let pairs: Vec<Value> = if criteria_order.len() == criteria.len() {
                    criteria_order
                        .iter()
                        .filter_map(|k| {
                            criteria
                                .get(k)
                                .map(|v| Value::Array(vec![Value::String(k.clone()), v.clone()]))
                        })
                        .collect()
                } else {
                    criteria
                        .into_iter()
                        .map(|(k, v)| Value::Array(vec![Value::String(k), v]))
                        .collect()
                };
                app_obj.insert("criteria".into(), Value::Array(pairs));
            }
        }
        let mut obj = Map::new();
        obj.insert("app".into(), app_copy);
        obj.insert("gate".into(), declared);
        declared = Value::Object(obj);
    }
    if let Some(scope_cfg) = scope {
        let scope_json =
            canonicalize_value(&serde_json::to_value(scope_cfg).expect("canonical scope JSON"));
        let mut obj = Map::new();
        obj.insert("gate".into(), declared);
        obj.insert("scope".into(), scope_json);
        declared = Value::Object(obj);
    }
    if !review_checks.is_empty() {
        let checks_json = canonicalize_value(
            &serde_json::to_value(review_checks).expect("canonical review_checks JSON"),
        );
        let mut obj = Map::new();
        obj.insert("gate".into(), declared);
        obj.insert("review_checks".into(), checks_json);
        declared = Value::Object(obj);
    }
    if let Some(trace_cfg) = trace {
        let trace_json =
            canonicalize_value(&serde_json::to_value(trace_cfg).expect("canonical trace JSON"));
        let mut obj = Map::new();
        obj.insert("gate".into(), declared);
        obj.insert("trace".into(), trace_json);
        declared = Value::Object(obj);
    }

    let bytes = serde_json::to_vec(&canonicalize_value(&declared)).expect("canonical JSON");
    hex::encode(Sha256::digest(bytes))
}

/// Deserializes any TOML value while preserving exact document key insertion order.
#[derive(Debug, Clone)]
enum OrderedToml {
    Table(Vec<(String, OrderedToml)>),
    Array(Vec<OrderedToml>),
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

impl OrderedToml {
    fn as_table(&self) -> Option<&[(String, OrderedToml)]> {
        match self {
            Self::Table(entries) => Some(entries),
            _ => None,
        }
    }

    fn get(&self, key: &str) -> Option<&OrderedToml> {
        self.as_table()?
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }

    fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s),
            _ => None,
        }
    }

    fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            _ => None,
        }
    }

    fn as_array(&self) -> Option<&[OrderedToml]> {
        match self {
            Self::Array(arr) => Some(arr),
            _ => None,
        }
    }

    fn to_json(&self) -> Result<Value> {
        Ok(match self {
            Self::Table(entries) => {
                let mut map = Map::new();
                for (k, v) in entries {
                    map.insert(k.clone(), v.to_json()?);
                }
                Value::Object(map)
            }
            Self::Array(items) => Value::Array(
                items
                    .iter()
                    .map(Self::to_json)
                    .collect::<Result<Vec<_>>>()?,
            ),
            Self::Bool(b) => Value::Bool(*b),
            Self::Int(n) => Value::Number((*n).into()),
            Self::Float(f) => serde_json::Number::from_f64(*f)
                .map(Value::Number)
                .ok_or_else(|| anyhow!("non-finite float in manifest"))?,
            Self::Str(s) => Value::String(s.clone()),
        })
    }
}

impl<'de> Deserialize<'de> for OrderedToml {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct OrderedVisitor;
        impl<'de> serde::de::Visitor<'de> for OrderedVisitor {
            type Value = OrderedToml;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("any TOML value")
            }

            fn visit_bool<E>(self, v: bool) -> std::result::Result<Self::Value, E> {
                Ok(OrderedToml::Bool(v))
            }

            fn visit_i64<E>(self, v: i64) -> std::result::Result<Self::Value, E> {
                Ok(OrderedToml::Int(v))
            }

            fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                i64::try_from(v)
                    .map(OrderedToml::Int)
                    .map_err(|_| E::custom("integer out of i64 range"))
            }

            fn visit_f64<E>(self, v: f64) -> std::result::Result<Self::Value, E> {
                Ok(OrderedToml::Float(v))
            }

            fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(OrderedToml::Str(v.to_owned()))
            }

            fn visit_string<E>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(OrderedToml::Str(v))
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut items = Vec::new();
                while let Some(v) = seq.next_element()? {
                    items.push(v);
                }
                Ok(OrderedToml::Array(items))
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut entries = Vec::new();
                while let Some((k, v)) = map.next_entry()? {
                    entries.push((k, v));
                }
                Ok(OrderedToml::Table(entries))
            }
        }
        deserializer.deserialize_any(OrderedVisitor)
    }
}

fn extract_phase_keys(stage: &OrderedToml) -> Option<Vec<String>> {
    let phases = stage.get("phases")?.as_table()?;
    Some(phases.iter().map(|(k, _)| k.clone()).collect())
}

fn extract_criteria_keys(app: &OrderedToml) -> Vec<String> {
    app.get("criteria")
        .and_then(OrderedToml::as_table)
        .map(|tbl| tbl.iter().map(|(k, _)| k.clone()).collect())
        .unwrap_or_default()
}

fn canonicalize_value(val: &Value) -> Value {
    match val {
        Value::Object(map) => {
            let sorted: BTreeMap<String, Value> = map
                .iter()
                .map(|(k, v)| (k.clone(), canonicalize_value(v)))
                .collect();
            let mut out = Map::new();
            for (k, v) in sorted {
                out.insert(k, v);
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(canonicalize_value).collect()),
        other => other.clone(),
    }
}

/// Parse a raw `.order-up.toml` / `.orderup.toml` / `.kitchen.toml` manifest with optional project-type inheritance.
pub fn parse_manifest(
    raw: Option<&str>,
    base: Option<String>,
    manifest_name: Option<&str>,
    ignored: Option<&str>,
    types_dir: Option<&Path>,
) -> Result<StagePlan> {
    let Some(text) = raw else {
        let stages = BTreeMap::new();
        let phase_order = BTreeMap::new();
        let criteria_order = Vec::new();
        let hash = policy_digest(&[], &phase_order, &criteria_order, &stages, None, None);
        return Ok(StagePlan {
            base,
            project_type: None,
            manifest: None,
            ignored: ignored.map(ToOwned::to_owned),
            stage_order: Vec::new(),
            phase_order,
            criteria_order,
            stages,
            app: None,
            scope: None,
            review_checks: Vec::new(),
            trace: None,
            hash,
        });
    };

    let name = manifest_name.unwrap_or(MANIFEST);
    ensure!(text.len() <= MAX_MANIFEST_BYTES, "{name} exceeds 64 KiB");
    let toml_val: OrderedToml = toml::from_str(text)?;
    let root = toml_val
        .as_table()
        .ok_or_else(|| anyhow!("Unsupported {name}: expected TOML table"))?;

    let allowed_top: BTreeSet<&str> = [
        "version",
        "type",
        "omit",
        "scope",
        "stages",
        "app",
        "review_checks",
        "trace",
        "worktree",
        // Ignore landing preferences in candidate-controlled files. Only the
        // trusted target registry can change eligibility for The Pass.
        "merge",
        "land",
        "approvers",
    ]
    .into_iter()
    .collect();
    for (key, _) in root {
        ensure!(
            allowed_top.contains(key.as_str()),
            "Unsupported {name}: unknown field `{key}`"
        );
    }
    if let Some(wt_val) = toml_val.get("worktree") {
        validate_worktree_section(name, wt_val)?;
    }
    ensure!(
        toml_val.get("version").and_then(OrderedToml::as_int) == Some(2),
        "Unsupported {name}: declare version = 2"
    );

    let mut stage_order = Vec::new();
    let mut phase_order = BTreeMap::new();
    let mut resolved = BTreeMap::new();
    let mut inherited_app: Option<(Value, Vec<String>)> = None;
    let mut inherited_scope: Option<ScopeConfig> = None;
    let mut inherited_review_checks: Vec<ReviewCheck> = Vec::new();

    let project_type = toml_val
        .get("type")
        .and_then(OrderedToml::as_str)
        .map(ToOwned::to_owned);
    let mut inherited_keys = BTreeSet::new();

    if let Some(ref pt) = project_type {
        ensure!(name_regex().is_match(pt), "Invalid project type `{pt}`");
        let dir =
            types_dir.ok_or_else(|| anyhow!("No project types directory configured for `{pt}`"))?;
        let type_path = dir.join(format!("{pt}.toml"));
        ensure!(type_path.is_file(), "Unknown project type: {pt}");
        let type_raw = std::fs::read_to_string(&type_path)?;
        let type_toml: OrderedToml = toml::from_str(&type_raw)?;
        ensure!(
            type_toml.get("version").and_then(OrderedToml::as_int) == Some(1),
            "Invalid project type file: {pt}"
        );
        if let Some(scope_toml) = type_toml.get("scope") {
            let scope_val = scope_toml.to_json()?;
            inherited_scope = Some(validate_scope_config(&scope_val, None)?);
        }
        if let Some(app_toml) = type_toml.get("app") {
            inherited_app = Some((app_toml.to_json()?, extract_criteria_keys(app_toml)));
        }
        if let Some(rc_toml) = type_toml.get("review_checks") {
            inherited_review_checks = validate_review_checks(pt, &rc_toml.to_json()?)?;
        }
        if let Some(st_tbl) = type_toml.get("stages").and_then(OrderedToml::as_table) {
            for (k, v) in st_tbl {
                let json_v = v.to_json()?;
                validate_stage(k, &json_v)?;
                inherited_keys.insert(k.clone());
                stage_order.push(k.clone());
                if let Some(pkeys) = extract_phase_keys(v) {
                    phase_order.insert(k.clone(), pkeys);
                }
                resolved.insert(k.clone(), json_v);
            }
        }
    }

    let omit: BTreeSet<String> = match toml_val.get("omit") {
        None => BTreeSet::new(),
        Some(arr_val) => {
            let arr = arr_val
                .as_array()
                .ok_or_else(|| anyhow!("omit must be a list of stage names"))?;
            let mut set = BTreeSet::new();
            for item in arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| anyhow!("omit entries must be strings"))?;
                ensure!(
                    inherited_keys.contains(s),
                    "omit may only name stages of the declared project type"
                );
                set.insert(s.to_owned());
            }
            set
        }
    };

    stage_order.retain(|k| !omit.contains(k));
    phase_order.retain(|k, _| !omit.contains(k));
    resolved.retain(|k, _| !omit.contains(k));

    if let Some(declared_tbl) = toml_val.get("stages").and_then(OrderedToml::as_table) {
        ensure!(
            declared_tbl.len() <= MAX_STAGES,
            "{name} declares at most {MAX_STAGES} stages"
        );
        for (k, v) in declared_tbl {
            ensure!(
                !omit.contains(k),
                "A stage cannot be both omitted and declared"
            );
            let json_v = v.to_json()?;
            validate_stage(k, &json_v)?;
            if !resolved.contains_key(k) {
                stage_order.push(k.clone());
            }
            if let Some(pkeys) = extract_phase_keys(v) {
                phase_order.insert(k.clone(), pkeys);
            } else {
                phase_order.remove(k);
            }
            resolved.insert(k.clone(), json_v);
        }
    }

    ensure!(
        resolved.len() <= MAX_STAGES,
        "{name} resolves to more than {MAX_STAGES} stages"
    );

    validate_stage_dag(&stage_order, &resolved)?;

    let scope = match toml_val.get("scope") {
        Some(s) => {
            let scope_val = s.to_json()?;
            Some(validate_scope_config(&scope_val, inherited_scope.as_ref())?)
        }
        None => inherited_scope,
    };

    let (app, criteria_order) = match toml_val.get("app") {
        Some(a) => (Some(a.to_json()?), extract_criteria_keys(a)),
        None => match inherited_app {
            Some((v, order)) => (Some(v), order),
            None => (None, Vec::new()),
        },
    };
    if let Some(ref app_val) = app {
        let _ = extract_app_fuzz_config(app_val)?;
    }

    let mut review_checks = inherited_review_checks;
    if let Some(rc_toml) = toml_val.get("review_checks") {
        let declared_checks = validate_review_checks(name, &rc_toml.to_json()?)?;
        for check in declared_checks {
            if let Some(existing) = review_checks.iter_mut().find(|c| c.id == check.id) {
                *existing = check;
            } else {
                review_checks.push(check);
            }
        }
        ensure!(
            review_checks.len() <= MAX_REVIEW_CHECKS,
            "Unsupported {name}: resolved review_checks exceeds {MAX_REVIEW_CHECKS}"
        );
    }

    let trace = match toml_val.get("trace") {
        Some(t) => Some(validate_trace_section(name, t)?),
        None => None,
    };

    let hash = policy_digest_full(
        &stage_order,
        &phase_order,
        &criteria_order,
        &resolved,
        app.as_ref(),
        scope.as_ref(),
        &review_checks,
        trace.as_ref(),
    );
    Ok(StagePlan {
        base,
        project_type,
        manifest: Some(name.to_owned()),
        ignored: ignored.map(ToOwned::to_owned),
        stage_order,
        phase_order,
        criteria_order,
        stages: resolved,
        app,
        scope,
        review_checks,
        trace,
        hash,
    })
}

fn validate_trace_section(manifest_name: &str, value: &OrderedToml) -> Result<TracePolicy> {
    let tbl = value
        .as_table()
        .ok_or_else(|| anyhow!("Unsupported {manifest_name}: [trace] must be a table"))?;
    let mut policy = TracePolicy::default();
    let allowed: BTreeSet<&str> = ["env_prefix", "slow_ms"].into_iter().collect();
    for (k, v) in tbl {
        ensure!(
            allowed.contains(k.as_str()),
            "Unsupported {manifest_name}: unknown [trace] field `{k}`"
        );
        match k.as_str() {
            "env_prefix" => {
                let raw = v.as_str().ok_or_else(|| {
                    anyhow!("Unsupported {manifest_name}: [trace].env_prefix must be a string")
                })?;
                let trimmed = raw.trim().trim_end_matches('_');
                ensure!(
                    !trimmed.is_empty()
                        && trimmed.len() <= 64
                        && trimmed.bytes().next().is_some_and(|b| b.is_ascii_uppercase())
                        && trimmed
                            .bytes()
                            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
                    "Unsupported {manifest_name}: [trace].env_prefix must match ^[A-Z][A-Z0-9_]{{0,63}}$"
                );
                let blocked = [
                    "PATH",
                    "LD",
                    "HOME",
                    "USER",
                    "SHELL",
                    "RUSTFLAGS",
                    "CARGO",
                    "NODE",
                    "PYTHON",
                    "GIT",
                    "SSH",
                ];
                ensure!(
                    !blocked.contains(&trimmed),
                    "Unsupported {manifest_name}: [trace].env_prefix `{trimmed}` is reserved"
                );
                policy.env_prefix = trimmed.to_owned();
            }
            "slow_ms" => {
                let n = v.as_int().ok_or_else(|| {
                    anyhow!("Unsupported {manifest_name}: [trace].slow_ms must be an integer")
                })?;
                ensure!(
                    (0..=60_000).contains(&n),
                    "Unsupported {manifest_name}: [trace].slow_ms must be between 0 and 60000"
                );
                policy.slow_ms = n as u64;
            }
            _ => unreachable!(),
        }
    }
    Ok(policy)
}

fn validate_worktree_section(manifest_name: &str, value: &OrderedToml) -> Result<()> {
    let tbl = value
        .as_table()
        .ok_or_else(|| anyhow!("Unsupported {manifest_name}: [worktree] must be a table"))?;
    let allowed: BTreeSet<&str> = ["teardown", "port_base", "port_stride", "trash_ttl_hours"]
        .into_iter()
        .collect();
    for (k, v) in tbl {
        ensure!(
            allowed.contains(k.as_str()),
            "Unsupported {manifest_name}: unknown [worktree] field `{k}`"
        );
        match k.as_str() {
            "teardown" => {
                let arr = v.as_array().ok_or_else(|| {
                    anyhow!(
                        "Unsupported {manifest_name}: [worktree].teardown must be an array of non-empty strings"
                    )
                })?;
                ensure!(
                    !arr.is_empty(),
                    "Unsupported {manifest_name}: [worktree].teardown must not be empty"
                );
                for item in arr {
                    ensure!(
                        item.as_str().is_some_and(|s| !s.is_empty()),
                        "Unsupported {manifest_name}: [worktree].teardown entries must be non-empty strings"
                    );
                }
            }
            "port_base" => {
                let n = v.as_int().ok_or_else(|| {
                    anyhow!("Unsupported {manifest_name}: [worktree].port_base must be an integer")
                })?;
                ensure!(
                    (1024..=60_000).contains(&n),
                    "Unsupported {manifest_name}: [worktree].port_base must be between 1024 and 60000"
                );
            }
            "port_stride" => {
                let n = v.as_int().ok_or_else(|| {
                    anyhow!(
                        "Unsupported {manifest_name}: [worktree].port_stride must be an integer"
                    )
                })?;
                ensure!(
                    (1..=1000).contains(&n),
                    "Unsupported {manifest_name}: [worktree].port_stride must be between 1 and 1000"
                );
            }
            "trash_ttl_hours" => {
                let n = v.as_int().ok_or_else(|| {
                    anyhow!(
                        "Unsupported {manifest_name}: [worktree].trash_ttl_hours must be an integer"
                    )
                })?;
                ensure!(
                    (1..=720).contains(&n),
                    "Unsupported {manifest_name}: [worktree].trash_ttl_hours must be between 1 and 720"
                );
            }
            _ => unreachable!(),
        }
    }
    Ok(())
}

/// Read the stage manifest from commit `base` of a local git checkout (`stages.py::plan`).
pub async fn plan_from_repo(
    runner: &dyn CommandRunner,
    repo: &Path,
    base: &str,
    types_dir: Option<&Path>,
) -> Result<StagePlan> {
    plan_from_repo_with_fallback(runner, repo, base, types_dir, None).await
}

/// Read the stage manifest from commit `base` of a local git checkout, falling back to a
/// reviewed out-of-tree manifest file when the repository declares no in-tree manifest.
///
/// An in-tree `.order-up.toml` / `.orderup.toml` / `.kitchen.toml` always takes precedence
/// when present at `base`.
pub async fn plan_from_repo_with_fallback(
    runner: &dyn CommandRunner,
    repo: &Path,
    base: &str,
    types_dir: Option<&Path>,
    fallback_manifest: Option<(&str, &Path)>,
) -> Result<StagePlan> {
    ensure!(
        base.len() == 40 && base.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "Invalid stage policy base"
    );
    let ls = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "ls-tree".into(),
                base.into(),
                "--".into(),
                MANIFEST.into(),
                ORDERUP_MANIFEST.into(),
                LEGACY_MANIFEST.into(),
            ],
        ),
    )
    .await?
    .stdout_utf8()?;

    let mut listed = BTreeMap::new();
    for line in ls.lines() {
        if let Some((meta, path)) = line.split_once('\t') {
            listed.insert(path.to_owned(), meta.to_owned());
        }
    }
    let keys: BTreeSet<&str> = listed.keys().map(String::as_str).collect();
    let (chosen, ignored) = choose_manifest(&keys);
    let Some(name) = chosen else {
        if let Some((label, path)) = fallback_manifest {
            let meta = std::fs::metadata(path).map_err(|err| {
                anyhow!(
                    "Out-of-tree stage manifest {label} ({}) unreadable: {err}",
                    path.display()
                )
            })?;
            ensure!(
                meta.is_file(),
                "Out-of-tree stage manifest {label} must be a regular file"
            );
            ensure!(
                meta.len() as usize <= MAX_MANIFEST_BYTES,
                "Out-of-tree stage manifest {label} exceeds 64 KiB"
            );
            let content = std::fs::read_to_string(path).map_err(|err| {
                anyhow!("Failed to read out-of-tree stage manifest {label}: {err}")
            })?;
            return parse_manifest(
                Some(&content),
                Some(base.to_owned()),
                Some(label),
                None,
                types_dir,
            );
        }
        return parse_manifest(None, Some(base.to_owned()), None, None, types_dir);
    };
    let meta = listed.get(name).expect("chosen key exists");
    ensure!(
        meta.starts_with("100644 blob "),
        "{name} must be a regular, non-executable file"
    );
    let size_raw = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "cat-file".into(),
                "-s".into(),
                format!("{base}:{name}"),
            ],
        ),
    )
    .await?
    .stdout_utf8()?;
    let size: usize = size_raw.trim().parse()?;
    ensure!(size <= MAX_MANIFEST_BYTES, "{name} exceeds 64 KiB");

    let content = run_checked(
        runner,
        CommandSpec::new(
            "git",
            vec![
                "-C".into(),
                repo.to_string_lossy().into_owned(),
                "show".into(),
                format!("{base}:{name}"),
            ],
        ),
    )
    .await?
    .stdout_utf8()?;

    parse_manifest(
        Some(&content),
        Some(base.to_owned()),
        Some(name),
        ignored,
        types_dir,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn repository_cannot_set_landing_policy() {
        let stages = "[stages.unit]\nname='Unit'\ntrigger=['verification']\nargv=['true']";
        let parse = |settings: &str| {
            let text = format!("version=2\n{settings}\n{stages}");
            parse_manifest(Some(&text), None, Some(MANIFEST), None, None)
                .unwrap()
                .hash
        };
        assert_eq!(
            parse(""),
            parse("merge='approval'\napprovers=['person:other']\nland='fast-forward'")
        );
    }

    fn repository_plan() -> Option<(PathBuf, StagePlan)> {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let manifest = root.join(MANIFEST);
        let types_dir = root.join("kitchen/types");
        if !manifest.is_file() || !types_dir.is_dir() {
            return None;
        }
        let raw = std::fs::read_to_string(&manifest).expect("read .order-up.toml");
        let plan = parse_manifest(
            Some(&raw),
            Some("0".repeat(40)),
            Some(MANIFEST),
            None,
            Some(&types_dir),
        )
        .expect("parse repository .order-up.toml");
        Some((root, plan))
    }

    #[test]
    fn repository_rust_stages_apply_the_planned_packages_or_run_the_workspace() {
        let Some((root, plan)) = repository_plan() else {
            return;
        };
        // Run the actual manifest shell with a stand-in for Cargo. This catches
        // stages that select correctly but then discard the package arguments.
        let cargo_args = |stage: &str, tier: &str, paths: &[&str]| {
            let paths: Vec<_> = paths.iter().map(|p| p.to_string()).collect();
            let scope = crate::scope::resolve_scope(&plan, Some(&root), Some(&paths), tier);
            assert!(scope.selected_stages.iter().any(|s| s == stage));
            let script = plan.stages[stage]["argv"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()
                .as_str()
                .unwrap();
            let output = std::process::Command::new("bash")
                .arg("-ec")
                .arg(format!(
                    r#"cargo() {{ printf '%s\n' "$@"; }}
{script}"#
                ))
                .envs(scope.to_env_vars())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout)
                .unwrap()
                .lines()
                .collect::<Vec<_>>()
                .join("|")
        };

        let webkit = "crates/order-up-webkit/src/lib.rs";
        for (stage, tier, prefix, suffix) in [
            (
                "clippy",
                "quick",
                "clippy|--locked|--all-targets",
                "|--|-D|warnings",
            ),
            ("test", "verification", "test|--locked", ""),
        ] {
            assert_eq!(
                cargo_args(stage, tier, &[webkit]),
                format!("{prefix}|-p|order-up-server|-p|order-up-webkit{suffix}")
            );
            assert_eq!(
                cargo_args(stage, tier, &["Cargo.lock"]),
                format!("{prefix}|--workspace{suffix}")
            );
        }
        // Sorted crate paths can consume the environment budget before the
        // kitchen path is exported, even though Cargo still knows the packages.
        let mut large_diff: Vec<_> = (0..1024)
            .map(|i| format!("crates/order-up-webkit/src/changed_{i}.rs"))
            .collect();
        large_diff.push("kitchen/projects.toml".to_owned());
        let scope =
            crate::scope::resolve_scope(&plan, Some(&root), Some(&large_diff), "verification");
        let env = scope.to_env_vars();
        assert!(!env["ORDER_UP_CARGO_P_ARGS"].is_empty());
        assert!(!env["ORDER_UP_CHANGED_FILES"].contains("kitchen/"));
        let large_paths: Vec<_> = large_diff.iter().map(String::as_str).collect();
        for paths in [
            large_paths,
            vec!["kitchen/projects.toml"],
            vec!["justfile"],
            vec![webkit, "kitchen/projects.toml"],
        ] {
            assert_eq!(
                cargo_args("test", "verification", &paths),
                "test|--locked|--workspace"
            );
        }
    }

    #[test]
    fn repository_stage_manifest_is_valid_when_present() {
        let Some((_, plan)) = repository_plan() else {
            return;
        };
        assert!(!plan.runnable("quick").is_empty());
        assert!(!plan
            .verification_stages()
            .expect("verification stages")
            .is_empty());

        fn stage_names(stages: &[StageEntry]) -> Vec<&str> {
            stages.iter().map(|(name, _)| name.as_str()).collect()
        }

        // Documentation changes must not be skipped by the inherited workspace ignore list.
        for path in ["README.md", "docs/buzz-paseo.md"] {
            let paths = [path.to_owned()];
            let (quick, _) = plan.runnable_for_paths("quick", &paths);
            let (verification, _) = plan.verification_stages_for_paths(&paths).unwrap();
            assert_eq!(stage_names(&quick), ["docs"], "{path}");
            assert_eq!(stage_names(&verification), ["dependencies"], "{path}");
        }

        // Plugin changes also run the common checks, without compiling Rust.
        let plugin_only = vec!["plugin/client/board.tsx".to_owned()];
        let (quick_sel, quick_skip) = plan.runnable_for_paths("quick", &plugin_only);
        assert_eq!(stage_names(&quick_sel), ["docs", "plugin"]);
        assert!(quick_skip.contains(&"fmt".to_owned()));
        assert!(quick_skip.contains(&"clippy".to_owned()));
        let (verif_sel, verif_skip) = plan
            .verification_stages_for_paths(&plugin_only)
            .expect("scoped verification");
        assert_eq!(stage_names(&verif_sel), ["dependencies"]);
        assert!(verif_skip.contains(&"test".to_owned()));
        assert!(verif_skip.contains(&"nix-eval".to_owned()));

        // A flake lock change triggers every verification stage.
        let flake_change = vec!["flake.lock".to_owned()];
        let (verif_all, verif_none) = plan
            .verification_stages_for_paths(&flake_change)
            .expect("flake always_on");
        assert_eq!(
            stage_names(&verif_all),
            ["test", "dependencies", "nix-eval"]
        );
        assert!(verif_none.is_empty());
    }

    #[test]
    fn glob_match_handles_double_star_single_star_and_question_mark() {
        assert!(glob_match("crates/**", "crates/foo/src/lib.rs"));
        assert!(glob_match("crates/**/Cargo.toml", "crates/Cargo.toml"));
        assert!(glob_match("crates/**/Cargo.toml", "crates/a/b/Cargo.toml"));
        assert!(!glob_match("crates/**", "plugin/index.ts"));
        assert!(glob_match("*.md", "ORDER-UP.md"));
        assert!(!glob_match("*.md", "docs/order-up.md"));
        assert!(glob_match("**/*.md", "ORDER-UP.md"));
        assert!(glob_match("**/*.md", "docs/order-up.md"));
        assert!(glob_match("src/?.rs", "src/a.rs"));
        assert!(!glob_match("src/?.rs", "src/ab.rs"));
        assert!(glob_match("plugin/**", "./plugin/client/app.tsx"));
    }

    #[test]
    fn glob_match_matches_dp_reference_on_wildcards_and_unicode() {
        fn ref_segment_match(pat: &str, seg: &str) -> bool {
            let p: Vec<char> = pat.chars().collect();
            let s: Vec<char> = seg.chars().collect();
            let m = p.len();
            let n = s.len();
            let mut prev = vec![false; n + 1];
            let mut curr = vec![false; n + 1];
            prev[0] = true;
            for i in 1..=m {
                curr[0] = p[i - 1] == '*' && prev[0];
                for j in 1..=n {
                    curr[j] = match p[i - 1] {
                        '*' => prev[j] || curr[j - 1],
                        '?' => prev[j - 1],
                        ch => prev[j - 1] && ch == s[j - 1],
                    };
                }
                std::mem::swap(&mut prev, &mut curr);
            }
            prev[n]
        }

        fn ref_glob_match(pattern: &str, path: &str) -> bool {
            let norm_pat = normalize_rel_path(pattern);
            let norm_path = normalize_rel_path(path);
            if norm_pat.is_empty() || norm_path.is_empty() {
                return false;
            }
            let pat_segs: Vec<&str> = norm_pat.split('/').filter(|s| !s.is_empty()).collect();
            let path_segs: Vec<&str> = norm_path.split('/').filter(|s| !s.is_empty()).collect();
            let m = pat_segs.len();
            let n = path_segs.len();
            let mut dp = vec![vec![false; n + 1]; m + 1];
            dp[0][0] = true;
            for i in 1..=m {
                if pat_segs[i - 1] == "**" {
                    dp[i][0] = dp[i - 1][0];
                }
            }
            for i in 1..=m {
                for j in 1..=n {
                    if pat_segs[i - 1] == "**" {
                        dp[i][j] = dp[i - 1][j] || dp[i][j - 1];
                    } else if dp[i - 1][j - 1]
                        && ref_segment_match(pat_segs[i - 1], path_segs[j - 1])
                    {
                        dp[i][j] = true;
                    }
                }
            }
            dp[m][n]
        }

        let patterns = [
            "",
            "/",
            "./",
            "**",
            "**/**",
            "a/**",
            "**/a",
            "**/a/**/b/**",
            "a/**/**/b",
            "a/**/b",
            "a/***",
            "a/*b*c?",
            "a/***b",
            "a//b/",
            "./a/b",
            "src/α?γ/*.rs",
            "src/α*β/🦀?.rs",
            "src/?/🦀*",
            "a*a*a*a*a*b",
        ];
        let paths = [
            "",
            "/",
            "./",
            "a",
            "a/b",
            "a/b/b",
            "x/a/y/a/z/b",
            "x/a/b/c",
            "a/x/y/b",
            "a/bc",
            "a/xxbyyc!",
            "a/b/",
            "./a/b",
            "src/αβγ/main.rs",
            "src/αβδ/main.rs",
            "src/αéβ/🦀x.rs",
            "src/αéβ/🦀xy.rs",
            "src/🦀/🦀🦀",
            "src/ab/🦀",
            "aaaaaaaaaaaaaaaaaaaa",
            "aaaaaaaaaaaaaaaaaaaab",
        ];

        for pat in patterns {
            for path in paths {
                assert_eq!(
                    glob_match(pat, path),
                    ref_glob_match(pat, path),
                    "mismatch for pat={pat:?} path={path:?}"
                );
            }
        }
    }

    #[test]
    fn path_globs_validate_and_change_policy_digest() {
        let base_doc = r#"version = 2
[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
"#;
        let scoped_doc = r#"version = 2
[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/**"]
always_on = ["flake.lock"]
"#;
        let p1 = parse_manifest(Some(base_doc), None, Some(MANIFEST), None, None).unwrap();
        let p2 = parse_manifest(Some(scoped_doc), None, Some(MANIFEST), None, None).unwrap();
        assert_ne!(p1.hash, p2.hash);

        let bad_escape = r#"version = 2
[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
paths = ["../outside/**"]
"#;
        assert!(parse_manifest(Some(bad_escape), None, Some(MANIFEST), None, None).is_err());

        let bad_abs = r#"version = 2
[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
always_on = ["/etc/passwd"]
"#;
        assert!(parse_manifest(Some(bad_abs), None, Some(MANIFEST), None, None).is_err());

        let bad_empty = r#"version = 2
[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
paths = []
"#;
        assert!(parse_manifest(Some(bad_empty), None, Some(MANIFEST), None, None).is_err());

        let bad_trailing_slash = r#"version = 2
[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/"]
"#;
        assert!(
            parse_manifest(Some(bad_trailing_slash), None, Some(MANIFEST), None, None).is_err()
        );
    }

    #[tokio::test]
    async fn plan_from_repo_uses_out_of_tree_fallback_only_when_in_tree_absent() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(["-C"])
                .arg(&repo)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@local")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@local")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        git(&["init", "-b", "main"]);
        std::fs::write(repo.join("README.md"), "hi\n").unwrap();
        git(&["add", "."]);
        git(&["commit", "-m", "init"]);
        let base_no_manifest = git(&["rev-parse", "HEAD"]);

        let fallback_path = dir.path().join("ext.toml");
        std::fs::write(
            &fallback_path,
            r#"version = 2
[stages.ext]
name = "External check"
trigger = ["verification"]
argv = ["true"]
"#,
        )
        .unwrap();

        let runner = order_up_adapters::command::TokioCommandRunner;
        // Without fallback: no manifest, verification_stages fails.
        let empty = plan_from_repo(&runner, &repo, &base_no_manifest, None)
            .await
            .unwrap();
        assert!(empty.manifest.is_none());
        assert!(empty.verification_stages().is_err());

        // With fallback: loads out-of-tree manifest.
        let from_fallback = plan_from_repo_with_fallback(
            &runner,
            &repo,
            &base_no_manifest,
            None,
            Some(("manifests/ext.toml", &fallback_path)),
        )
        .await
        .unwrap();
        assert_eq!(
            from_fallback.manifest.as_deref(),
            Some("manifests/ext.toml")
        );
        assert!(from_fallback.stages.contains_key("ext"));

        // When in-tree .order-up.toml exists, it takes precedence over fallback.
        std::fs::write(
            repo.join(".order-up.toml"),
            r#"version = 2
[stages.intree]
name = "In-tree check"
trigger = ["verification"]
argv = ["true"]
"#,
        )
        .unwrap();
        git(&["add", ".order-up.toml"]);
        git(&["commit", "-m", "add in-tree manifest"]);
        let base_with_manifest = git(&["rev-parse", "HEAD"]);

        let from_intree = plan_from_repo_with_fallback(
            &runner,
            &repo,
            &base_with_manifest,
            None,
            Some(("manifests/ext.toml", &fallback_path)),
        )
        .await
        .unwrap();
        assert_eq!(from_intree.manifest.as_deref(), Some(".order-up.toml"));
        assert!(from_intree.stages.contains_key("intree"));
        assert!(!from_intree.stages.contains_key("ext"));
    }

    #[test]
    fn validates_multi_language_stage_env_and_env_matrix() {
        let valid = r#"version = 2

[stages.node-orders]
name = "Orders timezone & locale replay"
trigger = ["verification"]
argv = ["node", "orders.test.cjs"]
env = { NODE_ENV = "test", NO_COLOR = "1" }
env_matrix = [
  { TZ = "UTC", LC_ALL = "C.UTF-8" },
  { TZ = "America/Los_Angeles", LC_ALL = "C.UTF-8" },
]

[stages.py-suite]
name = "Python deterministic suite"
trigger = ["verification"]
argv = ["pytest", "-q"]
env = { PYTHONDONTWRITEBYTECODE = "1", PYTHONUTF8 = "1", PYTHONHASHSEED = "0" }

[stages.go-suite]
name = "Go race-free suite"
trigger = ["verification"]
argv = ["go", "test", "./..."]
env = { CGO_ENABLED = "0", GOMAXPROCS = "2" }
"#;
        let plan_a = parse_manifest(Some(valid), None, Some(".order-up.toml"), None, None).unwrap();
        assert_eq!(plan_a.stages.len(), 3);

        // Changing env_matrix must change the canonical policy hash.
        let modified = valid.replace("America/Los_Angeles", "Asia/Tokyo");
        let plan_b =
            parse_manifest(Some(&modified), None, Some(".order-up.toml"), None, None).unwrap();
        assert_ne!(plan_a.hash, plan_b.hash);

        // Unsafe variables must stay refused across env and env_matrix.
        for bad_var in [
            "PATH",
            "HOME",
            "LANG",
            "LD_PRELOAD",
            "NODE_OPTIONS",
            "PYTHONPATH",
            "RUSTFLAGS",
        ] {
            let bad = format!(
                r#"version = 2
[stages.bad]
name = "Bad"
trigger = ["verification"]
argv = ["true"]
env_matrix = [{{ {bad_var} = "evil" }}]
"#
            );
            assert!(
                parse_manifest(Some(&bad), None, Some(".order-up.toml"), None, None).is_err(),
                "expected `{bad_var}` to be refused in env_matrix"
            );
        }

        // Empty or oversized env_matrix must be refused.
        let empty = r#"version = 2
[stages.empty]
name = "Empty matrix"
trigger = ["verification"]
argv = ["true"]
env_matrix = []
"#;
        assert!(parse_manifest(Some(empty), None, Some(".order-up.toml"), None, None).is_err());

        let too_many_entries: Vec<&str> = (0..17).map(|_| r#"{ TZ = "UTC" }"#).collect();
        let oversized = format!(
            "version = 2\n[stages.big]\nname = \"Big\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\nenv_matrix = [{}]\n",
            too_many_entries.join(", ")
        );
        assert!(
            parse_manifest(Some(&oversized), None, Some(".order-up.toml"), None, None).is_err()
        );
    }

    #[test]
    fn manifest_accepts_and_validates_optional_worktree_section() {
        let base = r#"version = 2
[stages.check]
name = "Check"
trigger = ["verification"]
argv = ["true"]
"#;
        let with_wt = format!(
            "{base}\n[worktree]\nteardown = [\"docker\", \"compose\", \"down\"]\nport_base = 12000\nport_stride = 25\ntrash_ttl_hours = 48\n"
        );
        let plan_base =
            parse_manifest(Some(base), None, Some(".order-up.toml"), None, None).unwrap();
        let plan_wt =
            parse_manifest(Some(&with_wt), None, Some(".order-up.toml"), None, None).unwrap();
        assert_eq!(plan_base.hash, plan_wt.hash);

        for bad in [
            "[worktree]\nbogus = 1\n",
            "[worktree]\nteardown = []\n",
            "[worktree]\nport_base = 80\n",
            "[worktree]\nport_stride = 0\n",
            "[worktree]\ntrash_ttl_hours = 0\n",
        ] {
            let manifest = format!("{base}\n{bad}");
            assert!(
                parse_manifest(Some(&manifest), None, Some(".order-up.toml"), None, None).is_err(),
                "expected error for {bad}"
            );
        }
    }

    #[test]
    fn scope_and_virtual_scopes_validate_strictly_and_affect_policy_digest() {
        let base_doc = r#"version = 2

[stages.gate]
name = "Gate"
trigger = ["verification"]
argv = ["true"]

[stages.gate.phases.unit]
name = "Unit"
argv = ["cargo", "test"]
"#;
        let scoped_doc = r#"version = 2

[scope]
cargo_workspace = true
ignore = ["**/*.md", "docs/**"]
escalate_all = ["Cargo.toml", "Cargo.lock", "flake.lock"]

[scope.virtual.billing]
crate = "omnibus"
paths = ["crates/omnibus/src/billing/**"]
nextest_filter = "test(billing::)"
crap_scope = "changed-files"

[stages.gate]
name = "Gate"
trigger = ["verification"]
argv = ["true"]

[stages.gate.phases.unit]
name = "Unit"
argv = ["cargo", "test"]
paths = ["crates/**"]
always_on = ["rust-toolchain.toml"]
only_tiers = ["scoped", "full"]
"#;
        let p_base = parse_manifest(Some(base_doc), None, Some(MANIFEST), None, None).unwrap();
        let p_scoped = parse_manifest(Some(scoped_doc), None, Some(MANIFEST), None, None).unwrap();
        assert_ne!(p_base.hash, p_scoped.hash);

        let scope = p_scoped.scope.as_ref().expect("scope parsed");
        assert!(scope.cargo_workspace);
        assert_eq!(scope.ignore, vec!["**/*.md", "docs/**"]);
        assert_eq!(
            scope.escalate_all,
            vec!["Cargo.toml", "Cargo.lock", "flake.lock"]
        );
        let billing = scope.virtual_scopes.get("billing").expect("billing scope");
        assert_eq!(billing.crate_name, "omnibus");
        assert_eq!(billing.nextest_filter.as_deref(), Some("test(billing::)"));
        assert_eq!(billing.crap_scope, Some(CrapScope::ChangedFiles));

        let phases = p_scoped.stage_phases("gate");
        assert_eq!(phases.len(), 1);
        assert_eq!(phases[0].0, "unit");
        assert_eq!(phases[0].1.paths, vec!["crates/**"]);
        assert_eq!(phases[0].1.always_on, vec!["rust-toolchain.toml"]);
        assert_eq!(
            phases[0].1.only_tiers,
            vec![PhaseTier::Scoped, PhaseTier::Full]
        );

        // Changing virtual scope or phase only_tiers must alter policy_digest.
        let tweaked_scope = scoped_doc.replace("changed-files", "full");
        let p_tweaked_scope =
            parse_manifest(Some(&tweaked_scope), None, Some(MANIFEST), None, None).unwrap();
        assert_ne!(p_scoped.hash, p_tweaked_scope.hash);

        let tweaked_phase = scoped_doc.replace(r#"["scoped", "full"]"#, r#"["full", "scheduled"]"#);
        let p_tweaked_phase =
            parse_manifest(Some(&tweaked_phase), None, Some(MANIFEST), None, None).unwrap();
        assert_ne!(p_scoped.hash, p_tweaked_phase.hash);

        // Reject invalid schemas: unknown keys, bad names, path traversal, shell injection,
        // unbalanced parens, invalid crap_scope, unknown/duplicate/empty only_tiers.
        let invalid_manifests = [
            // Unknown key in [scope]
            r#"version = 2
[scope]
bogus = true
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Unknown key in [scope.virtual.foo]
            r#"version = 2
[scope.virtual.foo]
crate = "app"
paths = ["src/**"]
unknown_key = 1
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Path traversal in ignore
            r#"version = 2
[scope]
ignore = ["../secrets/**"]
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Invalid virtual scope name
            r#"version = 2
[scope.virtual."Bad Name"]
crate = "app"
paths = ["src/**"]
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Invalid crate name with shell metacharacters
            r#"version = 2
[scope.virtual.foo]
crate = "app;rm -rf /"
paths = ["src/**"]
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Shell metacharacter in nextest_filter
            r#"version = 2
[scope.virtual.foo]
crate = "app"
paths = ["src/**"]
nextest_filter = "test(a); $(id)"
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Unbalanced parens in nextest_filter
            r#"version = 2
[scope.virtual.foo]
crate = "app"
paths = ["src/**"]
nextest_filter = "test(billing::"
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Leading dash in nextest_filter (flag injection guard)
            r#"version = 2
[scope.virtual.foo]
crate = "app"
paths = ["src/**"]
nextest_filter = "--workspace"
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Leading whitespace + dash in nextest_filter
            r#"version = 2
[scope.virtual.foo]
crate = "app"
paths = ["src/**"]
nextest_filter = " -E all()"
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Leading dash in cargo_test_filter (flag injection guard)
            r#"version = 2
[scope.virtual.foo]
crate = "app"
paths = ["src/**"]
cargo_test_filter = "--nocapture"
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Invalid crap_scope
            r#"version = 2
[scope.virtual.foo]
crate = "app"
paths = ["src/**"]
crap_scope = "everything"
[stages.u]
name = "U"
trigger = ["verification"]
argv = ["true"]
"#,
            // Unknown tier in phase only_tiers
            r#"version = 2
[stages.g]
name = "G"
trigger = ["verification"]
argv = ["true"]
[stages.g.phases.p]
name = "P"
argv = ["true"]
only_tiers = ["nightly-bogus"]
"#,
            // Duplicate tier in phase only_tiers
            r#"version = 2
[stages.g]
name = "G"
trigger = ["verification"]
argv = ["true"]
[stages.g.phases.p]
name = "P"
argv = ["true"]
only_tiers = ["full", "full"]
"#,
            // Empty only_tiers
            r#"version = 2
[stages.g]
name = "G"
trigger = ["verification"]
argv = ["true"]
[stages.g.phases.p]
name = "P"
argv = ["true"]
only_tiers = []
"#,
        ];

        for (idx, bad) in invalid_manifests.iter().enumerate() {
            assert!(
                parse_manifest(Some(bad), None, Some(MANIFEST), None, None).is_err(),
                "expected invalid manifest case #{idx} to be rejected"
            );
        }
    }

    #[test]
    fn project_type_templates_provide_scoped_pr_verification_and_scheduled_flake_check() {
        let types_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../kitchen/types");
        if !types_dir.is_dir() {
            return;
        }
        let rust_doc = "version = 2\ntype = \"rust-workspace\"\n";
        let rust_plan =
            parse_manifest(Some(rust_doc), None, Some(MANIFEST), None, Some(&types_dir)).unwrap();
        let rust_scope = rust_plan
            .scope
            .as_ref()
            .expect("rust-workspace inherits [scope]");
        assert!(rust_scope.cargo_workspace);
        assert!(!rust_scope.ignore.is_empty());
        assert!(!rust_scope.escalate_all.is_empty());
        let rust_verif: Vec<String> = rust_plan
            .verification_stages()
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(rust_verif, vec!["test"]);
        let rust_sched: Vec<String> = rust_plan
            .runnable("scheduled")
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert!(rust_sched.contains(&"flake-check".to_owned()));

        let nix_doc = "version = 2\ntype = \"nix-flake\"\n";
        let nix_plan =
            parse_manifest(Some(nix_doc), None, Some(MANIFEST), None, Some(&types_dir)).unwrap();
        assert!(nix_plan.scope.is_some());
        let nix_verif: Vec<String> = nix_plan
            .verification_stages()
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(nix_verif, vec!["flake-eval"]);
        let nix_sched: Vec<String> = nix_plan
            .runnable("scheduled")
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert!(nix_sched.contains(&"flake-check".to_owned()));

        let ast_doc = "version = 2\ntype = \"ast-grep\"\n";
        let ast_plan =
            parse_manifest(Some(ast_doc), None, Some(MANIFEST), None, Some(&types_dir)).unwrap();
        let ast_verif: Vec<String> = ast_plan
            .verification_stages()
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(ast_verif, vec!["ast-grep"]);
        let ast_quick: Vec<String> = ast_plan
            .runnable("quick")
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(ast_quick, vec!["ast-grep"]);
        let ast_argv = ast_plan.stages["ast-grep"]["argv"].as_array().unwrap();
        assert_eq!(ast_argv[0].as_str(), Some("sh"));
        assert!(ast_argv[2].as_str().unwrap().contains("KITCHEN_BASE"));
    }

    #[test]
    fn validate_scope_config_merges_inherited_virtual_scopes() {
        let base_val = serde_json::json!({
            "cargo_workspace": true,
            "virtual": {
                "billing": {
                    "crate": "pkg-a",
                    "paths": ["crates/a/src/billing/**"],
                    "nextest_filter": "test(billing::)",
                },
                "auth": {
                    "crate": "pkg-a",
                    "paths": ["crates/a/src/auth/**"],
                    "nextest_filter": "test(auth::)",
                },
            }
        });
        let inherited = validate_scope_config(&base_val, None).unwrap();
        let child_val = serde_json::json!({
            "virtual": {
                "auth": {
                    "crate": "pkg-a",
                    "paths": ["crates/a/src/auth/**"],
                    "nextest_filter": "test(auth_v2::)",
                },
                "payments": {
                    "crate": "pkg-a",
                    "paths": ["crates/a/src/payments/**"],
                    "cargo_test_filter": "payments::",
                },
            }
        });
        let merged = validate_scope_config(&child_val, Some(&inherited)).unwrap();
        assert_eq!(merged.virtual_scopes.len(), 3);
        assert_eq!(
            merged.virtual_scopes["billing"].nextest_filter.as_deref(),
            Some("test(billing::)")
        );
        assert_eq!(
            merged.virtual_scopes["auth"].nextest_filter.as_deref(),
            Some("test(auth_v2::)")
        );
        assert_eq!(
            merged.virtual_scopes["payments"]
                .cargo_test_filter
                .as_deref(),
            Some("payments::")
        );
    }

    #[test]
    fn validate_scope_dead_dependency_items_modes_and_policy_digest() {
        let base_toml = r#"version = 2

[scope]
cargo_workspace = true

[stages.test]
name = "Test"
trigger = ["verification"]
argv = ["true"]
"#;
        let fail_toml = r#"version = 2

[scope]
cargo_workspace = true
dead_dependency_items = "fail"
dead_dependency_items_scheduled = "warn"

[stages.test]
name = "Test"
trigger = ["verification"]
argv = ["true"]
"#;
        let bad_toml = r#"version = 2

[scope]
cargo_workspace = true
dead_dependency_items = "strict"

[stages.test]
name = "Test"
trigger = ["verification"]
argv = ["true"]
"#;

        let base_plan = parse_manifest(Some(base_toml), None, Some(MANIFEST), None, None).unwrap();
        let fail_plan = parse_manifest(Some(fail_toml), None, Some(MANIFEST), None, None).unwrap();
        let base_scope = base_plan.scope.as_ref().unwrap();
        let fail_scope = fail_plan.scope.as_ref().unwrap();

        assert_eq!(base_scope.dead_dependency_items, None);
        assert_eq!(
            base_scope.effective_dead_dependency_items(),
            DeadDependencyItemsMode::Off
        );
        assert_eq!(
            fail_scope.dead_dependency_items,
            Some(DeadDependencyItemsMode::Fail)
        );
        assert_eq!(
            fail_scope.dead_dependency_items_scheduled,
            Some(DeadDependencyItemsMode::Warn)
        );
        // Changing dead_dependency_items MUST change policy_digest so receipts cannot cross modes.
        assert_ne!(base_plan.hash, fail_plan.hash);

        let err = parse_manifest(Some(bad_toml), None, Some(MANIFEST), None, None).unwrap_err();
        assert!(
            err.to_string().contains("dead_dependency_items"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn parses_dag_stage_fields_computes_topo_waves_and_validates_contracts() {
        let toml = r#"version = 2

[stages.lint]
name = "Lint"
trigger = ["verification"]
argv = ["cargo", "clippy"]
sandbox_template = "ci-rust"
parallel_sandbox = true

[stages.build]
name = "Build"
trigger = ["verification"]
argv = ["cargo", "nextest", "archive"]
sandbox_template = "ci-rust"
parallel_sandbox = true
produces_artifact = "nextest-archive"

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["cargo", "nextest", "run"]
sandbox_template = "ci-test-runner"
parallel_sandbox = true
depends_on = ["build"]
consumes_artifact = "nextest-archive"

[stages.db]
name = "DB tests"
trigger = ["verification"]
argv = ["cargo", "nextest", "run", "-E", "test(db)"]
sandbox_template = "ci-test-services"
parallel_sandbox = true
depends_on = ["build"]
consumes_artifact = "nextest-archive"

[stages.report]
name = "Report"
trigger = ["verification"]
argv = ["true"]
depends_on = ["unit", "db"]
"#;
        let plan = parse_manifest(Some(toml), None, Some(MANIFEST), None, None).unwrap();
        let verif = plan.verification_stages().unwrap();
        let waves = plan.topo_waves(&verif).unwrap();
        assert_eq!(waves.len(), 3);
        let wave_keys: Vec<Vec<String>> = waves
            .iter()
            .map(|w| w.iter().map(|(k, _)| k.clone()).collect())
            .collect();
        assert_eq!(
            wave_keys,
            vec![
                vec!["lint".to_owned(), "build".to_owned()],
                vec!["unit".to_owned(), "db".to_owned()],
                vec!["report".to_owned()],
            ]
        );
        assert_eq!(
            stage_sandbox_template(&plan.stages["db"]),
            Some("ci-test-services")
        );
        assert!(stage_parallel_sandbox(&plan.stages["unit"]));
        assert_eq!(
            stage_produces_artifact(&plan.stages["build"]),
            Some("nextest-archive")
        );
        assert_eq!(
            stage_consumes_artifact(&plan.stages["db"]),
            Some("nextest-archive")
        );

        let mut allowlist = BTreeMap::new();
        allowlist.insert("ci-rust".into(), "sha256:aaa".into());
        allowlist.insert("ci-test-runner".into(), "sha256:bbb".into());
        assert!(plan.validate_sandbox_templates(&allowlist).is_err());
        allowlist.insert("ci-test-services".into(), "sha256:ccc".into());
        plan.validate_sandbox_templates(&allowlist).unwrap();

        // Reject cycles.
        let cyclic = r#"version = 2
[stages.a]
name = "A"
trigger = ["verification"]
argv = ["true"]
depends_on = ["b"]

[stages.b]
name = "B"
trigger = ["verification"]
argv = ["true"]
depends_on = ["a"]
"#;
        let err = parse_manifest(Some(cyclic), None, Some(MANIFEST), None, None).unwrap_err();
        assert!(err.to_string().contains("Cyclic"), "{err:#}");

        // Reject missing dependency.
        let missing_dep = r#"version = 2
[stages.a]
name = "A"
trigger = ["verification"]
argv = ["true"]
depends_on = ["ghost"]
"#;
        assert!(parse_manifest(Some(missing_dep), None, Some(MANIFEST), None, None).is_err());

        // Reject consumes_artifact without depends_on reaching producer.
        let missing_art_dep = r#"version = 2
[stages.a]
name = "A"
trigger = ["verification"]
argv = ["true"]
produces_artifact = "bundle-1"

[stages.b]
name = "B"
trigger = ["verification"]
argv = ["true"]
consumes_artifact = "bundle-1"
"#;
        assert!(parse_manifest(Some(missing_art_dep), None, Some(MANIFEST), None, None).is_err());

        // Reject invalid artifact name and invalid DNS label.
        let bad_art = r#"version = 2
[stages.a]
name = "A"
trigger = ["verification"]
argv = ["true"]
produces_artifact = "Bad_Name"
"#;
        assert!(parse_manifest(Some(bad_art), None, Some(MANIFEST), None, None).is_err());

        let bad_tmpl = r#"version = 2
[stages.a]
name = "A"
trigger = ["verification"]
argv = ["true"]
sandbox_template = "-BadTemplate"
"#;
        assert!(parse_manifest(Some(bad_tmpl), None, Some(MANIFEST), None, None).is_err());
    }

    #[test]
    fn typed_manifest_enums_match_allowlists_and_round_trip_serde() {
        let trigger_strs: Vec<&str> = StageTrigger::ALL.iter().map(|t| t.as_str()).collect();
        assert_eq!(trigger_strs, ALLOWED_TRIGGERS);
        let branch_strs: Vec<&str> = StageTrigger::ALL
            .iter()
            .filter(|t| t.is_branch_trigger())
            .map(|t| t.as_str())
            .collect();
        assert_eq!(branch_strs, BRANCH_TRIGGERS);
        for &trigger in StageTrigger::ALL {
            assert_eq!(StageTrigger::parse(trigger.as_str()), Some(trigger));
            assert_eq!(trigger.to_string(), trigger.as_str());
            let json = serde_json::to_string(&trigger).unwrap();
            assert_eq!(json, format!("\"{}\"", trigger.as_str()));
            assert_eq!(
                serde_json::from_str::<StageTrigger>(&json).unwrap(),
                trigger
            );
        }
        assert_eq!(StageTrigger::parse("nightly"), None);

        let tier_strs: Vec<&str> = PhaseTier::ALL.iter().map(|t| t.as_str()).collect();
        assert_eq!(tier_strs, ALLOWED_PHASE_TIERS);
        for &tier in PhaseTier::ALL {
            assert_eq!(PhaseTier::parse(tier.as_str()), Some(tier));
            assert_eq!(tier.to_string(), tier.as_str());
            let json = serde_json::to_string(&tier).unwrap();
            assert_eq!(json, format!("\"{}\"", tier.as_str()));
            assert_eq!(serde_json::from_str::<PhaseTier>(&json).unwrap(), tier);
        }
        assert_eq!(PhaseTier::parse("bogus"), None);

        let crap_strs: Vec<&str> = CrapScope::ALL.iter().map(|c| c.as_str()).collect();
        assert_eq!(crap_strs, ALLOWED_CRAP_SCOPES);
        assert_eq!(
            CrapScope::ChangedFiles.widen(CrapScope::Full),
            CrapScope::Full
        );
        assert_eq!(
            CrapScope::ChangedFiles.widen(CrapScope::ChangedFiles),
            CrapScope::ChangedFiles
        );
        for &scope in CrapScope::ALL {
            assert_eq!(CrapScope::parse(scope.as_str()), Some(scope));
            assert_eq!(scope.to_string(), scope.as_str());
            let json = serde_json::to_string(&scope).unwrap();
            assert_eq!(json, format!("\"{}\"", scope.as_str()));
            assert_eq!(serde_json::from_str::<CrapScope>(&json).unwrap(), scope);
        }

        for fixtures in [PhaseFixtures::Project, PhaseFixtures::Checkout] {
            assert_eq!(PhaseFixtures::parse(fixtures.as_str()), Some(fixtures));
            assert_eq!(fixtures.to_string(), fixtures.as_str());
            let json = serde_json::to_string(&fixtures).unwrap();
            assert_eq!(json, format!("\"{}\"", fixtures.as_str()));
            assert_eq!(
                serde_json::from_str::<PhaseFixtures>(&json).unwrap(),
                fixtures
            );
        }
        assert_eq!(PhaseFixtures::parse("workspace"), None);

        for mode in [
            DeadDependencyItemsMode::Off,
            DeadDependencyItemsMode::Warn,
            DeadDependencyItemsMode::Fail,
        ] {
            assert_eq!(mode.to_string(), mode.as_str());
        }
    }

    #[test]
    fn review_checks_parse_validate_match_and_affect_policy_digest() {
        let base_doc = r#"version = 2
[stages.test]
name = "Test"
trigger = ["verification"]
argv = ["true"]
"#;
        let with_checks = format!(
            r#"{base_doc}
[[review_checks]]
id = "auth-retry"
paths = ["src/auth/**"]
check = "Verify second login succeeds and wrong password returns 401"
why = "Login broke on second try"

[[review_checks]]
id = "old-data"
paths = ["migrations/**", "*schema*"]
check = "Verify pre-migration rows deserialize without crashing"
why = "Old rows lacked the new column"
"#
        );
        let p_base = parse_manifest(Some(base_doc), None, Some(MANIFEST), None, None).unwrap();
        let p_checks =
            parse_manifest(Some(&with_checks), None, Some(MANIFEST), None, None).unwrap();
        assert!(p_base.review_checks.is_empty());
        assert_eq!(p_checks.review_checks.len(), 2);
        assert_ne!(p_base.hash, p_checks.hash);

        let matched = p_checks
            .matching_review_checks(&["src/auth/login.rs".to_owned(), "README.md".to_owned()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].id, "auth-retry");

        let matched_none = p_checks.matching_review_checks(&["README.md".to_owned()]);
        assert!(matched_none.is_empty());

        // Reject duplicate IDs, invalid IDs, and unknown fields.
        let dup = format!(
            r#"{base_doc}
[[review_checks]]
id = "dup"
paths = ["src/**"]
check = "one"
why = "why1"

[[review_checks]]
id = "dup"
paths = ["src/**"]
check = "two"
why = "why2"
"#
        );
        assert!(parse_manifest(Some(&dup), None, Some(MANIFEST), None, None).is_err());

        let bad_id = format!(
            r#"{base_doc}
[[review_checks]]
id = "Bad ID!"
paths = ["src/**"]
check = "one"
why = "why1"
"#
        );
        assert!(parse_manifest(Some(&bad_id), None, Some(MANIFEST), None, None).is_err());

        let bad_field = format!(
            r#"{base_doc}
[[review_checks]]
id = "ok-id"
paths = ["src/**"]
check = "one"
why = "why1"
extra = true
"#
        );
        assert!(parse_manifest(Some(&bad_field), None, Some(MANIFEST), None, None).is_err());
    }

    #[test]
    fn manifest_parses_and_validates_optional_trace_section() {
        let base_doc = r#"
version = 2
[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["cargo", "test"]
"#;
        let plain = parse_manifest(Some(base_doc), None, Some(MANIFEST), None, None).unwrap();
        assert_eq!(plain.trace, None);

        let with_trace = format!(
            r#"{base_doc}
[trace]
env_prefix = "ORDER_UP_TRACE"
slow_ms = 12
"#
        );
        let traced = parse_manifest(Some(&with_trace), None, Some(MANIFEST), None, None).unwrap();
        assert_eq!(
            traced.trace,
            Some(TracePolicy {
                env_prefix: "ORDER_UP_TRACE".to_owned(),
                slow_ms: 12,
            })
        );
        assert_ne!(plain.hash, traced.hash);

        for invalid in [
            format!("{base_doc}\n[trace]\nenv_prefix = \"PATH\"\n"),
            format!("{base_doc}\n[trace]\nenv_prefix = \"bad-prefix\"\n"),
            format!("{base_doc}\n[trace]\nplain_fields = \"token\"\n"),
            format!("{base_doc}\n[trace]\nslow_ms = 999999\n"),
        ] {
            assert!(
                parse_manifest(Some(&invalid), None, Some(MANIFEST), None, None).is_err(),
                "expected error for {invalid}"
            );
        }
    }

    #[test]
    fn app_fuzz_config_validates_bounds_defaults_and_trigger_synthesis() {
        let doc = r##"
version = 2
[stages.build]
name = "Build"
trigger = ["verification", "scheduled", "extended"]
argv = ["true"]

[app]
start = ["./server"]
ready_url = "http://127.0.0.1:9301/ready"

[app.criteria]
page = [{ open = "/" }, { expect_visible = "#app" }]

[app.fuzz]
spec = ".order-up/fuzz/spec.ts"
seed = 1337
time_budget_secs = 30
max_steps = 150
shrink_budget_secs = 15
invariants = ["no_uncaught_exceptions", "no_http_5xx", "no_dead_routes"]
shadow = true
"##;
        let plan = parse_manifest(Some(doc), None, Some(MANIFEST), None, None).unwrap();
        let cfg = extract_app_fuzz_config(plan.app.as_ref().unwrap())
            .unwrap()
            .expect("fuzz config");
        assert_eq!(cfg.trigger, vec!["scheduled", "extended"]);
        assert_eq!(cfg.spec.as_deref(), Some(".order-up/fuzz/spec.ts"));
        assert_eq!(cfg.seed, Some(1337));
        assert_eq!(cfg.time_budget_secs, 30);
        assert_eq!(cfg.max_steps, 150);
        assert_eq!(cfg.shrink_budget_secs, 15);
        assert!(cfg.shadow);

        // Default trigger runs on scheduled & extended, NOT routine PR verification.
        let sched: Vec<String> = plan
            .runnable("scheduled")
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(sched, vec!["build", UI_FUZZ_STAGE]);
        let ext: Vec<String> = plan
            .runnable("extended")
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(ext, vec!["build", UI_FUZZ_STAGE]);
        let verif: Vec<String> = plan
            .verification_stages()
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(verif, vec!["build", UI_ACCEPTANCE_STAGE]);

        // Changing seed changes base-frozen policy hash.
        let doc_other_seed = doc.replace("seed = 1337", "seed = 9001");
        let plan_other =
            parse_manifest(Some(&doc_other_seed), None, Some(MANIFEST), None, None).unwrap();
        assert_ne!(plan.hash, plan_other.hash);

        // Opting into `trigger = ["verification"]` appends `order-up-ui-fuzz` after acceptance.
        let doc_verif = doc.replace(
            "shadow = true",
            "trigger = [\"verification\"]\nshadow = false",
        );
        let plan_verif =
            parse_manifest(Some(&doc_verif), None, Some(MANIFEST), None, None).unwrap();
        let verif2: Vec<String> = plan_verif
            .verification_stages()
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(verif2, vec!["build", UI_ACCEPTANCE_STAGE, UI_FUZZ_STAGE]);

        // Reject invalid paths, unknown keys, out-of-range budgets, unknown invariants, reserved stage key.
        for bad in [
            doc.replace(".order-up/fuzz/spec.ts", "../escape.ts"),
            doc.replace(".order-up/fuzz/spec.ts", "/abs/spec.ts"),
            doc.replace(".order-up/fuzz/spec.ts", ".order-up/fuzz/spec.sh"),
            doc.replace("time_budget_secs = 30", "time_budget_secs = 300"),
            doc.replace("max_steps = 150", "max_steps = 0"),
            doc.replace("shrink_budget_secs = 15", "shrink_budget_secs = 120"),
            doc.replace("no_http_5xx", "bogus_invariant"),
            format!("{doc}\nunknown_key = 1\n"),
            format!("{doc}\n[stages.order-up-ui-fuzz]\nname = \"spoof\"\ntrigger = [\"extended\"]\nargv = [\"true\"]\n"),
        ] {
            assert!(
                parse_manifest(Some(&bad), None, Some(MANIFEST), None, None).is_err(),
                "expected invalid manifest to fail:\n{bad}"
            );
        }
    }
}
