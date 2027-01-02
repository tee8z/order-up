//! Read-only, non-sensitive activity digests and multi-instance aggregation.
//!
//! Designed so each personal OrderUp instance (e.g. running alongside a developer's
//! hosted Paseo daemon and replicated via Litestream) can expose or publish a
//! compact activity snapshot, and a single read-only centralizer can aggregate
//! across replicas while enforcing fail-closed per-caller repository access control.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use time::{format_description::well_known::Rfc3339, Duration, OffsetDateTime};

use crate::config::ProjectRegistry;
use crate::format_utc_seconds;
use crate::land_queue::{LandQueueEntry, LandQueueState};
use crate::model::RunRow;
use crate::scorers::QualityScoreSummary;
use crate::test_health::{summarize_test_health, TestHealthReport, TestOutcomeObservation};

pub const DIGEST_SCHEMA_VERSION: u32 = 1;
pub const FLEET_SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_DIGEST_WINDOW_HOURS: u32 = 24;
pub const MAX_DIGEST_WINDOW_HOURS: u32 = 168;

/// `settings` table key persisting self-contained instance metadata (`owner`,
/// `host_alias`, `public_url`, `target_repositories`) inside `runs.sqlite3`.
/// Fleet uses its operator policy for access decisions and attribution.
pub const FLEET_META_SETTING_KEY: &str = "fleet_meta";
/// Secondary `settings` table key holding the compact `target_id -> owner/repo` map.
pub const TARGET_REPOSITORIES_SETTING_KEY: &str = "target_repositories";

/// Self-contained instance metadata persisted into `runs.sqlite3`'s `settings`
/// table whenever `order-up-server` loads `projects.toml` in read-write mode.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetInstanceMeta {
    #[serde(default = "default_fleet_schema_version")]
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_url: Option<String>,
    #[serde(default)]
    pub target_repositories: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

fn default_fleet_schema_version() -> u32 {
    FLEET_SCHEMA_VERSION
}

impl FleetInstanceMeta {
    /// Builds [`FleetInstanceMeta`] from a loaded [`ProjectRegistry`] and server metadata.
    pub fn from_registry(
        registry: &ProjectRegistry,
        owner: Option<&str>,
        host_alias: Option<&str>,
        public_url: Option<&str>,
        now: OffsetDateTime,
    ) -> Self {
        let target_repositories = registry
            .targets
            .iter()
            .filter_map(|(target_id, profile)| {
                let repo = profile.repository.trim();
                (!repo.is_empty()).then(|| (target_id.clone(), repo.to_owned()))
            })
            .collect();
        Self {
            schema_version: FLEET_SCHEMA_VERSION,
            owner: owner
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            host_alias: host_alias
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            public_url: public_url
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            target_repositories,
            updated_at: Some(format_utc_seconds(now)),
        }
    }

    /// Returns `true` when all substantive fields (excluding `updated_at`) match,
    /// avoiding unnecessary SQLite WAL writes on unchanged reloads.
    pub fn same_content(&self, other: &Self) -> bool {
        self.schema_version == other.schema_version
            && self.owner == other.owner
            && self.host_alias == other.host_alias
            && self.public_url == other.public_url
            && self.target_repositories == other.target_repositories
    }
}

/// Sync health of one developer's Litestream-backed SQLite replica inside `order-up-fleet`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FleetReplicaHealth {
    Healthy,
    Lagging,
    Stale,
    Error,
}

/// Freshness and sync telemetry for one developer's replicated `runs.sqlite3`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetReplicaStatus {
    pub dev_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_txid: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_synced_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lag_secs: Option<u64>,
    pub health: FleetReplicaHealth,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub repositories: Vec<String>,
}

/// Non-sensitive Land Queue item attributed to its originating developer replica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetLandQueueItem {
    pub source: String,
    pub repository: String,
    pub pr_number: u64,
    pub pr_url: String,
    pub branch: String,
    pub base_branch: String,
    pub state: LandQueueState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub queued_by: String,
    pub queued_at: String,
    pub updated_at: String,
}

impl FleetLandQueueItem {
    pub fn from_entry(source: impl Into<String>, entry: &LandQueueEntry) -> Self {
        Self {
            source: source.into(),
            repository: entry.repository.clone(),
            pr_number: entry.pr_number,
            pr_url: entry.pr_url.clone(),
            branch: entry.branch.clone(),
            base_branch: entry.base_branch.clone(),
            state: entry.state,
            batch_id: entry.batch_id.clone(),
            run_id: entry.run_id.clone(),
            queued_by: entry.queued_by.clone(),
            queued_at: entry.queued_at.clone(),
            updated_at: entry.updated_at.clone(),
        }
    }
}

/// Live fleet operational snapshot served by `GET /api/v1/fleet/digest` and
/// streamed over `GET /api/v1/fleet/stream` after fail-closed `allowed_repos` filtering.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FleetSnapshot {
    pub schema_version: u32,
    pub observed_at: String,
    pub window_hours: u32,
    pub digest: ActivityDigest,
    pub land_queue: Vec<FleetLandQueueItem>,
    pub test_health: TestHealthReport,
    pub replicas: Vec<FleetReplicaStatus>,
}

/// Supported analytical lookback windows for `GET /api/v1/fleet/analytics`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FleetAnalyticsWindow {
    #[serde(rename = "24h")]
    Hours24,
    #[serde(rename = "7d")]
    Days7,
    #[serde(rename = "30d")]
    Days30,
    #[serde(rename = "90d")]
    Days90,
}

impl FleetAnalyticsWindow {
    pub fn parse(raw: Option<&str>) -> Option<Self> {
        match raw.map(str::trim) {
            None | Some("") | Some("24h") => Some(Self::Hours24),
            Some("7d") => Some(Self::Days7),
            Some("30d") => Some(Self::Days30),
            Some("90d") => Some(Self::Days90),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Hours24 => "24h",
            Self::Days7 => "7d",
            Self::Days30 => "30d",
            Self::Days90 => "90d",
        }
    }

    pub fn hours(&self) -> u32 {
        match self {
            Self::Hours24 => 24,
            Self::Days7 => 24 * 7,
            Self::Days30 => 24 * 30,
            Self::Days90 => 24 * 90,
        }
    }
}

/// Company-wide shipping throughput funnel over the requested analytics window.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetThroughputSummary {
    pub started: u64,
    pub verified: u64,
    pub pr_opened: u64,
    pub merged: u64,
    pub failed: u64,
    pub active: u64,
}

/// Per-repository velocity rollup computed by DuckDB over Parquet projections.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetRepoVelocity {
    pub repository: String,
    pub started: u64,
    pub pr_opened: u64,
    pub merged: u64,
    pub failed: u64,
    pub active: u64,
    pub developers: usize,
}

/// Per-developer velocity rollup with optional team/role sidecar dimensions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetDeveloperVelocity {
    pub dev_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub started: u64,
    pub pr_opened: u64,
    pub merged: u64,
    pub active: u64,
}

/// Station cycle-time latency distribution (p50/p90 seconds).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FleetStageCycleTime {
    pub stage: String,
    pub samples: u64,
    pub p50_secs: f64,
    pub p90_secs: f64,
}

/// Coding provider/model pass & rework metrics across review rounds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FleetModelMetrics {
    pub provider: String,
    pub model: String,
    pub sessions: u64,
    pub review_rounds: u64,
    pub passed_rounds: u64,
    pub rework_rounds: u64,
    pub pass_rate: f64,
    pub rework_rate: f64,
}

/// Rollout cadence & duration rollup per repository and environment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FleetRolloutStats {
    pub repository: String,
    pub environment: String,
    pub rollouts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p50_duration_secs: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p90_duration_secs: Option<f64>,
}

/// Cross-host persisted eval & benchmark run summary over the analytics window (`LAB-147`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetEvalSummary {
    pub total_runs: u64,
    pub review_eval_runs: u64,
    pub benchmark_runs: u64,
    pub completed_runs: u64,
    pub failed_runs: u64,
    pub running_runs: u64,
    pub total_trials: u64,
    pub developers: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<String>,
}

/// Cross-host per-`(provider, model, topology)` eval & benchmark scorecard row (`LAB-147`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FleetModelEvalScore {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<String>,
    pub developers: usize,
    pub eval_runs: u64,
    pub review_eval_trials: u64,
    pub review_clean_trials: u64,
    pub review_defect_trials: u64,
    pub false_holds: u64,
    pub defects_passed: u64,
    pub location_misses: u64,
    pub review_errors: u64,
    /// `0.0..=1.0` false-hold rate across clean reviewer-eval cases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub false_hold_rate: Option<f64>,
    /// `0.0..=1.0` defect-catch rate across defect reviewer-eval cases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defect_catch_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_avg_elapsed_ms: Option<u64>,
    pub benchmark_trials: u64,
    pub benchmark_passed: u64,
    /// `0.0..=1.0` benchmark pass rate across completed benchmark trials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub benchmark_pass_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub benchmark_avg_elapsed_ms: Option<u64>,
    pub total_tokens: u64,
    pub advisor_calls: u64,
    pub advisor_rescued: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_eval_at: Option<String>,
}

/// Sanitized summary of one recent cross-host eval or benchmark run (`LAB-147`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetEvalRunSummary {
    pub dev_id: String,
    pub id: String,
    pub kind: String,
    pub suite_slug: String,
    pub title: String,
    pub status: String,
    pub trigger_source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub challenger_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub challenger_model: Option<String>,
    pub total_trials: u64,
    pub passed_trials: u64,
    pub failed_trials: u64,
    pub error_trials: u64,
    pub false_holds: u64,
    pub defects_passed: u64,
    pub blocker_misses: u64,
    pub total_elapsed_ms: u64,
    pub total_tokens: u64,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

/// Cross-host self-correction & work-lesson summary over authorized repositories (`LAB-147`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FleetLessonsSummary {
    pub total_lessons: u64,
    pub unconsolidated_lessons: u64,
    pub consolidated_lessons: u64,
    pub review_findings: u64,
    pub repeat_violations: u64,
    /// `0.0..=1.0` repeat-violation rate across all authorized lessons.
    pub repeat_rate: f64,
    pub review_repeat_violations: u64,
    /// `0.0..=1.0` repeat-violation rate across review findings.
    pub review_repeat_rate: f64,
    pub deterministic_check_candidates: u64,
    pub developers: usize,
    pub repositories: usize,
    #[serde(default)]
    pub by_source_kind: BTreeMap<String, u64>,
}

/// Cross-host repeat-violation hotspot grouped by `(repository, rule_ref)` (`LAB-147`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetRepeatRuleStat {
    pub repository: String,
    pub rule_ref: String,
    pub count: u64,
    pub unconsolidated_count: u64,
    pub deterministic_candidates: u64,
    pub developers: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_at: Option<String>,
}

/// In-window verifier evidence per coding model. A run with a model switch
/// contributes to both models, so run counts are not additive across rows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FleetRecovery {
    pub provider: String,
    pub model: String,
    pub developers: u64,
    pub runs: u64,
    pub first_attempts: u64,
    pub first_attempt_successes: u64,
    pub retries: u64,
    pub stage_failures: u64,
    pub stage_passes: u64,
    pub replays: u64,
    pub recoveries: u64,
    pub unresolved_stages: u64,
    pub timed_recoveries: u64,
    pub median_seconds_to_green: Option<f64>,
}

/// Analytical rollup returned by `GET /api/v1/fleet/analytics`, `GET /api/v1/fleet/evals`,
/// and `company_usage`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FleetAnalytics {
    pub schema_version: u32,
    pub observed_at: String,
    pub window: String,
    pub window_hours: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository_filter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub developer_filter: Option<String>,
    pub throughput: FleetThroughputSummary,
    pub by_repository: Vec<FleetRepoVelocity>,
    pub by_developer: Vec<FleetDeveloperVelocity>,
    pub cycle_times: Vec<FleetStageCycleTime>,
    pub models: Vec<FleetModelMetrics>,
    #[serde(default)]
    pub recovery: Vec<FleetRecovery>,
    pub rollouts: Vec<FleetRolloutStats>,
    pub test_health: TestHealthReport,
    #[serde(default)]
    pub eval_summary: FleetEvalSummary,
    #[serde(default)]
    pub model_evals: Vec<FleetModelEvalScore>,
    #[serde(default)]
    pub recent_eval_runs: Vec<FleetEvalRunSummary>,
    #[serde(default)]
    pub lessons_summary: FleetLessonsSummary,
    #[serde(default)]
    pub top_repeat_rules: Vec<FleetRepeatRuleStat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autonomy: Option<crate::autonomy::VerifiedAutonomyReport>,
}

impl FleetAnalytics {
    /// Filter after finding recoveries so changing models cannot hide the
    /// failure preceding a pass. Other fleet-wide totals remain unchanged.
    pub fn filter_agent_metrics(&mut self, provider: Option<&str>, model: Option<&str>) {
        let matches =
            |p: &str, m: &str| provider.is_none_or(|x| x == p) && model.is_none_or(|x| x == m);
        self.models.retain(|r| matches(&r.provider, &r.model));
        self.recovery.retain(|r| matches(&r.provider, &r.model));
    }
}

/// Non-sensitive summary counts over the requested rolling time window.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestWindowSummary {
    pub total_in_window: usize,
    pub started: usize,
    pub active: usize,
    pub needs_you: usize,
    pub pr_open: usize,
    pub merged: usize,
    pub failed: usize,
    pub closed_or_cancelled: usize,
}

/// One compact, non-sensitive run record safe to expose across an organization
/// to callers authorized for `repository`. Contains no prompts, credentials, or
/// raw logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestItem {
    /// Originating OrderUp instance label (`host_alias` or `"local"`).
    pub source: String,
    pub run_id: String,
    pub target_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    pub identifier: String,
    pub title: String,
    pub stage: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    pub created: String,
    pub updated: String,
    pub active: bool,
    pub needs_you: bool,
}

/// Read-only activity digest for one OrderUp instance or an aggregated fleet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActivityDigest {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_url: Option<String>,
    pub observed_at: String,
    pub window_hours: u32,
    pub sources: Vec<String>,
    pub active_count: usize,
    pub needs_you_count: usize,
    pub stage_counts: BTreeMap<String, usize>,
    pub window_summary: DigestWindowSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality_scores: Option<QualityScoreSummary>,
    pub items: Vec<DigestItem>,
}

pub fn clamp_window_hours(hours: Option<u32>) -> u32 {
    hours
        .unwrap_or(DEFAULT_DIGEST_WINDOW_HOURS)
        .clamp(1, MAX_DIGEST_WINDOW_HOURS)
}

/// Whether this stage represents ongoing work in Fleet.
pub fn is_active_stage(stage: &str) -> bool {
    matches!(
        stage,
        "claiming"
            | "queued"
            | "preparing"
            | "coding"
            | "packaging"
            | "verification_queued"
            | "checking"
            | "review_queued"
            | "reviewing"
            | "publish_queued"
            | "publishing"
            | "publication_retry"
    )
}

/// Whether this stage needs operator attention in Fleet.
pub fn is_needs_you_stage(stage: &str) -> bool {
    matches!(
        stage,
        "ready" | "needs_you" | "publication_attention" | "interrupted"
    )
}

fn parse_timestamp(raw: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(raw.trim(), &Rfc3339).ok()
}

/// Fail-closed repository allowlist check (`owner/repo`, ASCII case-insensitive).
///
/// When `allowed_repos` is `Some`, a missing or empty repository is ALWAYS denied.
pub fn repo_allowed(repo: Option<&str>, allowed_repos: Option<&BTreeSet<String>>) -> bool {
    let Some(allow) = allowed_repos else {
        return true;
    };
    let Some(raw) = repo.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    allow
        .iter()
        .any(|allowed| allowed.trim().eq_ignore_ascii_case(raw))
}

/// Build a non-sensitive [`ActivityDigest`] from stored runs of a single OrderUp instance.
///
/// Access control is fail-closed: when `allowed_repos` is `Some`, only runs whose
/// resolved target repository appears in `allowed_repos` are included.
pub fn build_activity_digest(
    runs: &[RunRow],
    registry: &ProjectRegistry,
    host_alias: Option<&str>,
    public_url: Option<&str>,
    now: OffsetDateTime,
    window_hours: u32,
    allowed_repos: Option<&BTreeSet<String>>,
) -> ActivityDigest {
    let target_repo = |target_id: &str| {
        registry
            .targets
            .get(target_id)
            .map(|p| p.repository.as_str())
    };
    build_activity_digest_with(
        runs,
        target_repo,
        host_alias,
        public_url,
        now,
        window_hours,
        allowed_repos,
    )
}

/// Build a non-sensitive [`ActivityDigest`] using forge-qualified `(repository, forge_authority)`
/// grants resolved from the active registry and per-run `run_provenance` / verified PR URLs.
/// When `allowed_repo_identities` is `Some`, every run must establish a matching
/// `(repository, forge_authority)` identity before entering `items` or activity counts.
#[allow(clippy::too_many_arguments)]
pub fn build_activity_digest_scoped(
    runs: &[RunRow],
    registry: &ProjectRegistry,
    run_provenance: &BTreeMap<String, (String, String)>,
    host_alias: Option<&str>,
    public_url: Option<&str>,
    now: OffsetDateTime,
    window_hours: u32,
    allowed_repo_identities: Option<&BTreeSet<(String, String)>>,
) -> ActivityDigest {
    let Some(granted) = allowed_repo_identities else {
        return build_activity_digest(
            runs,
            registry,
            host_alias,
            public_url,
            now,
            window_hours,
            None,
        );
    };
    let window_hours = window_hours.clamp(1, MAX_DIGEST_WINDOW_HOURS);
    let cutoff = now - Duration::hours(i64::from(window_hours));
    let source = host_alias
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("local")
        .to_owned();

    let mut items = Vec::new();
    if !granted.is_empty() {
        for run in runs {
            let Some((repo_lc, auth_lc)) = crate::scorers::resolve_run_scoped_identity(
                run_provenance.get(&run.id),
                run.pr_url.as_deref(),
            ) else {
                continue;
            };
            if !granted.contains(&(repo_lc.clone(), auth_lc.clone())) {
                continue;
            }
            let active = is_active_stage(&run.stage);
            let needs_you = is_needs_you_stage(&run.stage);
            let in_window = parse_timestamp(&run.updated).is_some_and(|ts| ts >= cutoff)
                || parse_timestamp(&run.created).is_some_and(|ts| ts >= cutoff);
            if !active && !needs_you && !in_window {
                continue;
            }
            let pr_url = if auth_lc.is_empty() {
                None
            } else {
                run.pr_url.clone()
            };
            items.push(DigestItem {
                source: source.clone(),
                run_id: run.id.clone(),
                target_id: run.target_id.clone(),
                repository: Some(repo_lc),
                identifier: run.identifier.clone(),
                title: run.title.clone(),
                stage: run.stage.clone(),
                pr_url,
                created: run.created.clone(),
                updated: run.updated.clone(),
                active,
                needs_you,
            });
        }
    }

    finalize_digest(
        items,
        host_alias.map(ToOwned::to_owned),
        public_url.map(ToOwned::to_owned),
        vec![source],
        now,
        window_hours,
    )
}

/// Build a non-sensitive [`ActivityDigest`] using an explicit `target_id -> owner/repo`
/// mapping (such as `settings['fleet_meta'].target_repositories` from a replicated DB).
pub fn build_activity_digest_from_map(
    runs: &[RunRow],
    target_repositories: &BTreeMap<String, String>,
    host_alias: Option<&str>,
    public_url: Option<&str>,
    now: OffsetDateTime,
    window_hours: u32,
    allowed_repos: Option<&BTreeSet<String>>,
) -> ActivityDigest {
    build_activity_digest_with(
        runs,
        |target_id| target_repositories.get(target_id).map(String::as_str),
        host_alias,
        public_url,
        now,
        window_hours,
        allowed_repos,
    )
}

fn build_activity_digest_with<'a>(
    runs: &[RunRow],
    target_repo: impl Fn(&str) -> Option<&'a str>,
    host_alias: Option<&str>,
    public_url: Option<&str>,
    now: OffsetDateTime,
    window_hours: u32,
    allowed_repos: Option<&BTreeSet<String>>,
) -> ActivityDigest {
    let window_hours = window_hours.clamp(1, MAX_DIGEST_WINDOW_HOURS);
    let cutoff = now - Duration::hours(i64::from(window_hours));
    let source = host_alias
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("local")
        .to_owned();

    let mut items = Vec::new();
    for run in runs {
        let repository = target_repo(&run.target_id)
            .map(str::trim)
            .filter(|r| !r.is_empty())
            .map(ToOwned::to_owned);
        if !repo_allowed(repository.as_deref(), allowed_repos) {
            continue;
        }
        let active = is_active_stage(&run.stage);
        let needs_you = is_needs_you_stage(&run.stage);
        let in_window = parse_timestamp(&run.updated).is_some_and(|ts| ts >= cutoff)
            || parse_timestamp(&run.created).is_some_and(|ts| ts >= cutoff);
        if !active && !needs_you && !in_window {
            continue;
        }
        items.push(DigestItem {
            source: source.clone(),
            run_id: run.id.clone(),
            target_id: run.target_id.clone(),
            repository,
            identifier: run.identifier.clone(),
            title: run.title.clone(),
            stage: run.stage.clone(),
            pr_url: run.pr_url.clone(),
            created: run.created.clone(),
            updated: run.updated.clone(),
            active,
            needs_you,
        });
    }

    finalize_digest(
        items,
        host_alias.map(ToOwned::to_owned),
        public_url.map(ToOwned::to_owned),
        vec![source],
        now,
        window_hours,
    )
}

/// Input from verified, developer-authorized sources. Keep raw test observations
/// until repository grants have been applied so hidden failures cannot crowd
/// visible tests out of the report.
#[derive(Clone, Default)]
pub struct FleetSnapshotRows {
    pub digests: Vec<ActivityDigest>,
    pub land_queue: Vec<FleetLandQueueItem>,
    pub observations: Vec<TestOutcomeObservation>,
    pub open_flakes: BTreeMap<(String, String), String>,
    pub replicas: Vec<FleetReplicaStatus>,
}

impl FleetSnapshotRows {
    /// Apply repository grants before grouping, counting, sorting or truncation.
    pub fn into_snapshot(
        mut self,
        observed_at: OffsetDateTime,
        window_hours: u32,
        test_window_days: u32,
        allowed_repos: &BTreeSet<String>,
    ) -> FleetSnapshot {
        let window_hours = clamp_window_hours(Some(window_hours));
        let allows = |repo: &str| repo_allowed(Some(repo), Some(allowed_repos));
        // Transaction IDs and lag describe the whole database.
        self.replicas.retain(|replica| {
            !replica.repositories.is_empty() && replica.repositories.iter().all(|repo| allows(repo))
        });
        self.replicas.sort_by(|a, b| a.dev_id.cmp(&b.dev_id));
        self.land_queue.retain(|item| allows(&item.repository));
        self.land_queue.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.repository.cmp(&b.repository))
                .then_with(|| a.pr_number.cmp(&b.pr_number))
        });
        self.observations.retain(|row| allows(&row.repository));
        self.open_flakes.retain(|(repo, _), _| allows(repo));
        let test_health = summarize_test_health(
            &self.observations,
            &self.open_flakes,
            None,
            None,
            None,
            test_window_days,
            200,
        );
        let mut digest =
            merge_digests(self.digests, observed_at, window_hours, Some(allowed_repos));
        let visible: BTreeSet<_> = self
            .replicas
            .iter()
            .map(|r| &r.dev_id)
            .chain(digest.items.iter().map(|i| &i.source))
            .collect();
        digest.sources.retain(|s| visible.contains(s));
        FleetSnapshot {
            schema_version: FLEET_SCHEMA_VERSION,
            observed_at: format_utc_seconds(observed_at),
            window_hours,
            digest,
            land_queue: self.land_queue,
            test_health,
            replicas: self.replicas,
        }
    }
}

/// Merge digests from multiple OrderUp replicas (e.g. Litestream-replicated SQLite
/// snapshots in a read-only centralizer) while enforcing fail-closed repository ACLs.
fn merge_digests(
    digests: Vec<ActivityDigest>,
    observed_at: OffsetDateTime,
    window_hours: u32,
    allowed_repos: Option<&BTreeSet<String>>,
) -> ActivityDigest {
    let window_hours = window_hours.clamp(1, MAX_DIGEST_WINDOW_HOURS);
    let cutoff = observed_at - Duration::hours(i64::from(window_hours));

    let mut sources: BTreeSet<String> = BTreeSet::new();
    let mut dedup: BTreeMap<String, BTreeMap<String, DigestItem>> = BTreeMap::new();

    for digest in digests {
        for s in digest.sources {
            sources.insert(s);
        }
        for item in digest.items {
            if !repo_allowed(item.repository.as_deref(), allowed_repos) {
                continue;
            }
            let in_window = parse_timestamp(&item.updated).is_some_and(|ts| ts >= cutoff)
                || parse_timestamp(&item.created).is_some_and(|ts| ts >= cutoff);
            if !item.active && !item.needs_you && !in_window {
                continue;
            }
            if !sources.contains(item.source.as_str()) {
                sources.insert(item.source.clone());
            }
            let should_replace = dedup
                .get(item.source.as_str())
                .and_then(|by_run| by_run.get(item.run_id.as_str()))
                .is_none_or(|existing| existing.updated < item.updated);
            if should_replace {
                if !dedup.contains_key(item.source.as_str()) {
                    dedup.insert(item.source.clone(), BTreeMap::new());
                }
                let by_run = dedup
                    .get_mut(item.source.as_str())
                    .expect("source key inserted");
                let run_id = item.run_id.clone();
                by_run.insert(run_id, item);
            }
        }
    }

    let merged_items: Vec<DigestItem> = dedup
        .into_values()
        .flat_map(BTreeMap::into_values)
        .collect();

    finalize_digest(
        merged_items,
        None,
        None,
        sources.into_iter().collect(),
        observed_at,
        window_hours,
    )
}

fn finalize_digest(
    mut items: Vec<DigestItem>,
    host_alias: Option<String>,
    public_url: Option<String>,
    sources: Vec<String>,
    observed_at: OffsetDateTime,
    window_hours: u32,
) -> ActivityDigest {
    let cutoff = observed_at - Duration::hours(i64::from(window_hours));
    items.sort_by(|a, b| {
        b.updated
            .cmp(&a.updated)
            .then_with(|| a.source.cmp(&b.source))
            .then_with(|| a.run_id.cmp(&b.run_id))
    });

    let mut active_count = 0;
    let mut needs_you_count = 0;
    let mut stage_counts_ref: BTreeMap<&str, usize> = BTreeMap::new();
    let mut window_summary = DigestWindowSummary::default();

    for item in &items {
        if item.active {
            active_count += 1;
        }
        if item.needs_you {
            needs_you_count += 1;
        }
        *stage_counts_ref.entry(item.stage.as_str()).or_insert(0) += 1;

        let started_in_window = parse_timestamp(&item.created).is_some_and(|ts| ts >= cutoff);
        let updated_in_window = parse_timestamp(&item.updated).is_some_and(|ts| ts >= cutoff);
        if started_in_window {
            window_summary.started += 1;
        }
        if started_in_window || updated_in_window {
            window_summary.total_in_window += 1;
            if item.active {
                window_summary.active += 1;
            } else if item.needs_you {
                window_summary.needs_you += 1;
            } else {
                match item.stage.as_str() {
                    "pr_open" => window_summary.pr_open += 1,
                    "merged" | "done" => window_summary.merged += 1,
                    "failed" => window_summary.failed += 1,
                    "closed" | "cancelled" | "canceled" => {
                        window_summary.closed_or_cancelled += 1;
                    }
                    _ => {}
                }
            }
        }
    }

    let stage_counts: BTreeMap<String, usize> = stage_counts_ref
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();

    ActivityDigest {
        schema_version: DIGEST_SCHEMA_VERSION,
        host_alias,
        public_url,
        observed_at: format_utc_seconds(observed_at),
        window_hours,
        sources,
        active_count,
        needs_you_count,
        stage_counts,
        window_summary,
        quality_scores: None,
        items,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TargetProfile;
    use time::macros::datetime;

    fn sample_registry() -> ProjectRegistry {
        let mut reg = ProjectRegistry::default();
        reg.targets.insert(
            "alpha".to_owned(),
            TargetProfile {
                name: "Alpha".to_owned(),
                project: "ALP".to_owned(),
                repository: "org/alpha".to_owned(),
                branch: "main".to_owned(),
                status_context: None,
                deployment: "Manual.".to_owned(),
                manifest: None,
                signoff: false,
                merge_method: None,
                merge: Default::default(),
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
                workflow_proposals: Default::default(),
                post_staging_revert: Default::default(),
                data_tier: Default::default(),
            },
        );
        reg.targets.insert(
            "secret".to_owned(),
            TargetProfile {
                name: "Secret".to_owned(),
                project: "SEC".to_owned(),
                repository: "org/secret".to_owned(),
                branch: "main".to_owned(),
                status_context: None,
                deployment: "Manual.".to_owned(),
                manifest: None,
                signoff: false,
                merge_method: None,
                merge: Default::default(),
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
                workflow_proposals: Default::default(),
                post_staging_revert: Default::default(),
                data_tier: Default::default(),
            },
        );
        reg
    }

    fn make_run(id: &str, target_id: &str, stage: &str, created: &str, updated: &str) -> RunRow {
        RunRow {
            id: id.to_owned(),
            issue_id: 1,
            identifier: format!("ISS-{id}"),
            title: format!("Work {id}"),
            instructions: "private prompt instructions must not leak".to_owned(),
            fingerprint: "fp".to_owned(),
            stage: stage.to_owned(),
            attempt: 1,
            created: created.to_owned(),
            updated: updated.to_owned(),
            head: None,
            tree: None,
            agent_id: None,
            summary: "private summary".to_owned(),
            pr_url: (stage == "merged" || stage == "pr_open")
                .then(|| format!("https://github.com/org/{target_id}/pull/1")),
            cancel: 0,
            base: None,
            target_id: target_id.to_owned(),
            profile_hash: "ph".to_owned(),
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

    #[test]
    fn digest_enforces_fail_closed_repo_acl_and_merges_replicas() {
        let now = datetime!(2026-12-11 20:00:00 UTC);
        let reg = sample_registry();
        let runs_alice = vec![
            make_run(
                "r1",
                "alpha",
                "coding",
                "2026-12-11T19:00:00+00:00",
                "2026-12-11T19:30:00+00:00",
            ),
            make_run(
                "r2",
                "secret",
                "merged",
                "2026-12-11T18:00:00+00:00",
                "2026-12-11T18:30:00+00:00",
            ),
            make_run(
                "r3",
                "unmapped",
                "coding",
                "2026-12-11T19:00:00+00:00",
                "2026-12-11T19:45:00+00:00",
            ),
            make_run(
                "r_old",
                "alpha",
                "merged",
                "2026-12-01T00:00:00+00:00",
                "2026-12-01T01:00:00+00:00",
            ),
        ];
        let runs_bob = vec![make_run(
            "r4",
            "alpha",
            "merged",
            "2026-12-11T15:00:00+00:00",
            "2026-12-11T16:00:00+00:00",
        )];

        let d_alice = build_activity_digest(&runs_alice, &reg, Some("alice"), None, now, 24, None);
        let d_bob = build_activity_digest(&runs_bob, &reg, Some("bob"), None, now, 24, None);

        let allowed: BTreeSet<String> = ["org/alpha".to_owned()].into_iter().collect();
        let merged = merge_digests(vec![d_alice, d_bob], now, 24, Some(&allowed));

        assert_eq!(merged.sources, vec!["alice", "bob"]);
        assert_eq!(merged.active_count, 1);
        assert_eq!(merged.window_summary.merged, 1);
        assert_eq!(merged.items.len(), 2);
        assert_eq!(merged.items[0].run_id, "r1");
        assert_eq!(merged.items[1].run_id, "r4");
        // Verify private prompt/instructions are never serialized.
        let serialized = serde_json::to_string(&merged).unwrap();
        assert!(!serialized.contains("private prompt"));
        assert!(!serialized.contains("org/secret"));
        assert!(!serialized.contains("unmapped"));
    }

    #[test]
    fn fleet_instance_meta_captures_registry_and_detects_content_changes() {
        let now = datetime!(2026-12-11 20:00:00 UTC);
        let later = datetime!(2026-12-11 21:00:00 UTC);
        let reg = sample_registry();
        let meta1 = FleetInstanceMeta::from_registry(
            &reg,
            Some("alice"),
            Some("work"),
            Some("https://order-up.example/"),
            now,
        );
        let meta2 = FleetInstanceMeta::from_registry(
            &reg,
            Some("alice"),
            Some("work"),
            Some("https://order-up.example/"),
            later,
        );
        assert!(meta1.same_content(&meta2));
        assert_eq!(
            meta1.target_repositories.get("alpha").map(String::as_str),
            Some("org/alpha")
        );
        let mut meta3 = meta1.clone();
        meta3
            .target_repositories
            .insert("beta".to_owned(), "org/beta".to_owned());
        assert!(!meta1.same_content(&meta3));
    }

    #[test]
    fn fleet_snapshot_excludes_hidden_rows_before_counting_and_truncation() {
        let now = datetime!(2026-12-11 20:00:00 UTC);
        let reg = sample_registry();
        let d_alice = build_activity_digest(
            &[
                make_run(
                    "r1",
                    "alpha",
                    "coding",
                    "2026-12-11T19:00:00+00:00",
                    "2026-12-11T19:30:00+00:00",
                ),
                make_run(
                    "r2",
                    "secret",
                    "coding",
                    "2026-12-11T19:00:00+00:00",
                    "2026-12-11T19:30:00+00:00",
                ),
            ],
            &reg,
            Some("alice"),
            None,
            now,
            24,
            None,
        );
        let d_bob = build_activity_digest(
            &[make_run(
                "r3",
                "secret",
                "coding",
                "2026-12-11T19:15:00+00:00",
                "2026-12-11T19:45:00+00:00",
            )],
            &reg,
            Some("bob"),
            None,
            now,
            24,
            None,
        );
        let mut rows = FleetSnapshotRows {
            digests: vec![d_alice, d_bob],
            land_queue: vec![
                FleetLandQueueItem {
                    source: "alice".to_owned(),
                    repository: "org/alpha".to_owned(),
                    pr_number: 10,
                    pr_url: "https://github.com/org/alpha/pull/10".to_owned(),
                    branch: "feat/a".to_owned(),
                    base_branch: "main".to_owned(),
                    state: LandQueueState::Verifying,
                    batch_id: None,
                    run_id: Some("r1".to_owned()),
                    queued_by: "alice".to_owned(),
                    queued_at: "2026-12-11T19:10:00+00:00".to_owned(),
                    updated_at: "2026-12-11T19:20:00+00:00".to_owned(),
                },
                FleetLandQueueItem {
                    source: "bob".to_owned(),
                    repository: "org/secret".to_owned(),
                    pr_number: 99,
                    pr_url: "https://github.com/org/secret/pull/99".to_owned(),
                    branch: "feat/s".to_owned(),
                    base_branch: "main".to_owned(),
                    state: LandQueueState::Queued,
                    batch_id: None,
                    run_id: Some("r3".to_owned()),
                    queued_by: "bob".to_owned(),
                    queued_at: "2026-12-11T19:10:00+00:00".to_owned(),
                    updated_at: "2026-12-11T19:20:00+00:00".to_owned(),
                },
            ],
            observations: vec![TestOutcomeObservation {
                repository: "org/alpha".to_owned(),
                test_name: "test_alpha_flake".to_owned(),
                source: "ci".into(),
                outcome: crate::test_health::TestOutcome::Flaky,
                head: None,
                branch: None,
                run_id: None,
                detail_url: None,
                observed_at: "2026-12-11T19:20:00+00:00".into(),
            }],
            open_flakes: BTreeMap::from([(
                ("org/secret".into(), "test_secret_flake".into()),
                "hidden-issue".into(),
            )]),
            replicas: vec![
                FleetReplicaStatus {
                    dev_id: "alice".to_owned(),
                    owner: Some("alice".to_owned()),
                    host_alias: Some("alice".to_owned()),
                    last_txid: Some(7),
                    last_synced_at: Some("2026-12-11T19:59:58+00:00".to_owned()),
                    lag_secs: Some(2),
                    health: FleetReplicaHealth::Healthy,
                    last_error: None,
                    repositories: vec!["org/alpha".to_owned(), "org/secret".to_owned()],
                },
                FleetReplicaStatus {
                    dev_id: "bob".to_owned(),
                    owner: Some("bob".to_owned()),
                    host_alias: Some("bob".to_owned()),
                    last_txid: Some(5),
                    last_synced_at: Some("2026-12-11T19:59:55+00:00".to_owned()),
                    lag_secs: Some(5),
                    health: FleetReplicaHealth::Healthy,
                    last_error: None,
                    repositories: vec!["org/secret".to_owned()],
                },
            ],
        };

        // More recent flaky tests would push the authorized test past the
        // 200-row limit if grants were applied after summarization.
        for i in 0..201 {
            rows.observations.push(TestOutcomeObservation {
                repository: "org/secret".to_owned(),
                test_name: format!("test_secret_flaky_{i}"),
                observed_at: "2026-12-11T19:40:00+00:00".into(),
                ..rows.observations[0].clone()
            });
        }
        for head in ["h1", "h2"] {
            rows.observations.push(TestOutcomeObservation {
                repository: "org/secret".to_owned(),
                test_name: "test_secret_broken".into(),
                outcome: crate::test_health::TestOutcome::Fail,
                head: Some(head.into()),
                ..rows.observations[0].clone()
            });
        }
        let allowed: BTreeSet<String> = ["Org/Alpha".to_owned()].into_iter().collect();
        let filtered = rows.clone().into_snapshot(now, 24, 14, &allowed);

        assert_eq!(filtered.digest.items.len(), 1);
        assert_eq!(filtered.digest.items[0].run_id, "r1");
        assert_eq!(filtered.digest.sources, vec!["alice"]);
        assert_eq!(filtered.land_queue.len(), 1);
        assert_eq!(filtered.land_queue[0].pr_number, 10);
        assert_eq!(filtered.test_health.tests.len(), 1);
        assert_eq!(filtered.test_health.counts.flaky, 1);
        assert_eq!(filtered.test_health.counts.broken, 0);
        assert!(filtered.replicas.is_empty());
        let all = BTreeSet::from(["org/alpha".to_owned(), "org/secret".to_owned()]);
        let complete = rows.clone().into_snapshot(now, 24, 14, &all);
        assert_eq!(complete.replicas.len(), 2);
        assert_eq!(complete.replicas[0].dev_id, "alice");
        assert_eq!(complete.replicas[0].last_txid, Some(7));
        assert_eq!(complete.test_health.tests.len(), 200);
        assert_eq!(complete.test_health.counts.broken, 1);
        assert!(!complete
            .test_health
            .tests
            .iter()
            .any(|row| row.repository == "org/alpha"));

        let json = serde_json::to_string(&filtered).unwrap();
        assert!(!json.contains("org/secret"));
        assert!(!json.contains("test_secret_broken"));
        assert!(!json.contains("\"bob\""));

        // Empty allowlist is strictly fail-closed: returns zero items/replicas.
        let empty = BTreeSet::new();
        let denied = rows.into_snapshot(now, 24, 14, &empty);
        assert!(denied.digest.items.is_empty());
        assert!(denied.land_queue.is_empty());
        assert!(denied.test_health.tests.is_empty());
        assert!(denied.replicas.is_empty());
    }

    #[test]
    fn fleet_analytics_deserializes_legacy_payloads_with_eval_and_lesson_defaults() {
        let legacy_json = r#"{
            "schema_version": 1,
            "observed_at": "2026-12-12T12:00:00+00:00",
            "window": "7d",
            "window_hours": 168,
            "throughput": { "started": 2, "verified": 2, "pr_opened": 1, "merged": 1, "failed": 0, "active": 0 },
            "by_repository": [],
            "by_developer": [],
            "cycle_times": [],
            "models": [],
            "rollouts": [],
            "test_health": {
                "window_days": 14,
                "counts": { "healthy": 0, "flaky": 0, "broken": 0, "unknown": 0 },
                "tests": []
            }
        }"#;
        let parsed: FleetAnalytics = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(parsed.eval_summary, FleetEvalSummary::default());
        assert!(parsed.model_evals.is_empty());
        assert!(parsed.recent_eval_runs.is_empty());
        assert_eq!(parsed.lessons_summary, FleetLessonsSummary::default());
        assert!(parsed.top_repeat_rules.is_empty());

        let roundtrip_json = serde_json::to_string(&parsed).unwrap();
        let reparsed: FleetAnalytics = serde_json::from_str(&roundtrip_json).unwrap();
        assert_eq!(parsed, reparsed);
    }
}
