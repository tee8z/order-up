//! Pure domain models for persisted eval/benchmark runs, eval catalogs,
//! unified model performance scorecards, and fast scoped ops snapshots (`LAB-143`).

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Category of persisted evaluation run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvalKind {
    ReviewEval,
    Benchmark,
}

impl EvalKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReviewEval => "review_eval",
            Self::Benchmark => "benchmark",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "review_eval" | "review-eval" => Some(Self::ReviewEval),
            "benchmark" => Some(Self::Benchmark),
            _ => None,
        }
    }
}

/// Lifecycle state of one persisted evaluation run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvalRunStatus {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl EvalRunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "queued" => Some(Self::Queued),
            "running" => Some(Self::Running),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// Persisted top-level evaluation run (`eval_runs` table).
///
/// Always stores sanitized aggregate metadata and scores — never raw transcripts or secrets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalRunRecord {
    pub id: String,
    pub kind: EvalKind,
    pub suite_slug: String,
    /// Version of the suite definition this run executed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_version: Option<String>,
    /// SHA-256 of the suite definition this run executed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_hash: Option<String>,
    pub title: String,
    pub status: EvalRunStatus,
    pub trigger_source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub challenger_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub challenger_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    pub repeats: i64,
    pub total_trials: i64,
    pub passed_trials: i64,
    pub failed_trials: i64,
    pub error_trials: i64,
    pub false_holds: i64,
    pub defects_passed: i64,
    pub blocker_misses: i64,
    pub total_elapsed_ms: i64,
    pub total_tokens: i64,
    pub summary_json: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

/// Persisted per-case or per-task trial row (`eval_trials` table).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalTrialRecord {
    pub id: String,
    pub eval_run_id: String,
    pub case_id: String,
    pub profile_id: String,
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<String>,
    pub repeat_index: i64,
    pub outcome: String,
    pub passed: bool,
    pub false_hold: bool,
    pub defect_passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_location_missed: Option<bool>,
    pub elapsed_ms: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub advisor_calls: i64,
    pub advisor_rescued: bool,
    pub detail_json: Value,
    pub created_at: String,
}

/// Complete detail payload for `GET /api/v1/evals/runs/{id}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalRunDetail {
    pub run: EvalRunRecord,
    pub trials: Vec<EvalTrialRecord>,
}

/// Aggregate header counts for `GET /api/v1/evals/runs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvalRunSummary {
    pub total_runs: i64,
    pub review_eval_runs: i64,
    pub benchmark_runs: i64,
    pub running_runs: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<String>,
}

/// Request payload for persisting a completed or in-progress eval run and its trials.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordEvalRunRequest {
    pub id: Option<String>,
    pub kind: EvalKind,
    pub suite_slug: String,
    #[serde(default)]
    pub suite_version: Option<String>,
    #[serde(default)]
    pub suite_hash: Option<String>,
    pub title: String,
    pub status: EvalRunStatus,
    pub trigger_source: String,
    pub baseline_provider: Option<String>,
    pub baseline_model: Option<String>,
    pub challenger_provider: Option<String>,
    pub challenger_model: Option<String>,
    pub target_id: Option<String>,
    pub repository: Option<String>,
    pub repeats: i64,
    pub total_trials: i64,
    pub passed_trials: i64,
    pub failed_trials: i64,
    pub error_trials: i64,
    pub false_holds: i64,
    pub defects_passed: i64,
    pub blocker_misses: i64,
    pub total_elapsed_ms: i64,
    pub total_tokens: i64,
    pub summary_json: Value,
    pub error_message: Option<String>,
    pub created_at: Option<String>,
    pub finished_at: Option<String>,
    pub trials: Vec<RecordEvalTrialRequest>,
}

/// Request payload for persisting one trial belonging to an eval run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordEvalTrialRequest {
    pub id: Option<String>,
    pub case_id: String,
    pub profile_id: String,
    pub provider: String,
    pub model: String,
    pub topology: Option<String>,
    pub repeat_index: i64,
    pub outcome: String,
    pub passed: bool,
    pub false_hold: bool,
    pub defect_passed: bool,
    pub expected_location_missed: Option<bool>,
    pub elapsed_ms: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub advisor_calls: i64,
    pub advisor_rescued: bool,
    pub detail_json: Value,
    pub created_at: Option<String>,
}

/// Sanitized expected finding label for a synthetic reviewer-eval defect case.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewerEvalExpectedSummary {
    pub severity: String,
    pub first_line: u64,
    pub last_line: u64,
    pub summary: String,
}

/// Self-explaining summary of one synthetic diff case in the reviewer-eval corpus.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewerEvalCaseSummary {
    pub id: String,
    /// `"clean"` (false-hold check) or `"defect"` (must-catch defect check).
    pub kind: String,
    pub task: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<ReviewerEvalExpectedSummary>,
}

/// Complete catalog description of the embedded labeled-diff reviewer eval suite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewerEvalCatalog {
    pub suite_slug: String,
    pub version: u32,
    /// SHA-256 of the embedded corpus, recorded on every run of this suite.
    #[serde(default)]
    pub suite_hash: String,
    pub name: String,
    pub description: String,
    pub clean_cases: usize,
    pub defect_cases: usize,
    pub cases: Vec<ReviewerEvalCaseSummary>,
}

/// Self-explaining summary of one pinned-SHA task inside a benchmark suite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchmarkTaskCatalogEntry {
    pub slug: String,
    pub title: String,
    pub base_sha: String,
    pub prompt_summary: String,
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub difficulty: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub areas: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

/// Self-explaining summary of one routing profile / topology inside a benchmark suite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchmarkProfileCatalogEntry {
    pub id: String,
    pub description: String,
    pub topology: String,
    pub coder_provider: String,
    pub coder_model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advisor_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advisor_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recon_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recon_model: Option<String>,
    pub prompt_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_mode: Option<String>,
}

/// Self-explaining catalog description of one pinned-SHA benchmark suite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchmarkSuiteCatalogEntry {
    pub slug: String,
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub version: u32,
    /// SHA-256 of the suite manifest and its task manifests.
    #[serde(default)]
    pub suite_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_repository: Option<String>,
    pub tasks: Vec<BenchmarkTaskCatalogEntry>,
    pub profiles: Vec<BenchmarkProfileCatalogEntry>,
}

/// Response payload for `GET /api/v1/evals/catalog`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvalCatalogResponse {
    pub reviewer_eval: ReviewerEvalCatalog,
    pub benchmark_suites: Vec<BenchmarkSuiteCatalogEntry>,
}

/// Always `"synthetic"`: eval and benchmark scores never mix with live outcomes.
pub const SYNTHETIC_BASIS: &str = "synthetic";

fn synthetic_basis() -> String {
    SYNTHETIC_BASIS.to_owned()
}

/// Latest persisted reviewer-eval scorecard metrics for one `(provider, model)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelReviewEvalScore {
    pub eval_run_id: String,
    pub at: String,
    pub role: String,
    #[serde(default = "synthetic_basis")]
    pub basis: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_hash: Option<String>,
    pub trials: i64,
    pub clean_reviews: i64,
    pub defect_reviews: i64,
    pub false_holds: i64,
    pub defects_passed: i64,
    pub location_misses: i64,
    pub errors: i64,
    pub avg_elapsed_ms: i64,
}

/// Latest persisted coding-benchmark scorecard metrics for one `(provider, model)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelBenchmarkScore {
    pub eval_run_id: String,
    pub at: String,
    pub suite_slug: String,
    #[serde(default = "synthetic_basis")]
    pub basis: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_hash: Option<String>,
    pub profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<String>,
    pub trials: i64,
    pub passed: i64,
    pub pass_rate_pct: f64,
    pub avg_elapsed_ms: i64,
    pub total_tokens: i64,
    pub advisor_calls: i64,
    pub advisor_rescued: i64,
}

/// Unified per-model scorecard combining live runs, independent reviews,
/// advisor rescues, builder gate telemetry, and latest eval/benchmark results.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ModelPerformanceRow {
    pub provider: String,
    pub model: String,
    pub coding_runs: i64,
    pub coding_verified: i64,
    pub coding_failed: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coding_pass_rate_pct: Option<f64>,
    pub review_rounds: i64,
    pub review_passed: i64,
    pub review_held: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_pass_rate_pct: Option<f64>,
    pub advisor_rounds: i64,
    pub advisor_succeeded: i64,
    pub advisor_rescued_runs: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advisor_rescue_rate_pct: Option<f64>,
    pub recon_rounds: i64,
    pub recon_succeeded: i64,
    pub gate_agents: i64,
    pub gates: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate_pass_rate_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avg_fails_per_agent: Option<f64>,
    pub hung_gates: i64,
    pub gate_run_minutes: f64,
    pub gate_wait_minutes: f64,
    /// Live coding attempts from persisted execution intervals in the gate window.
    #[serde(default)]
    pub live_attempts: i64,
    #[serde(default)]
    pub live_passed: i64,
    #[serde(default)]
    pub live_failed: i64,
    /// Attempts lost to infrastructure; never counted for or against the model.
    #[serde(default)]
    pub live_infra_excluded: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_pass_rate_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_review_eval: Option<ModelReviewEvalScore>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_benchmark: Option<ModelBenchmarkScore>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub benchmark_profiles: Vec<ModelBenchmarkScore>,
}

/// Count of advisor consultations grouped by checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdvisorCheckpointCount {
    pub checkpoint: String,
    pub total: i64,
    pub succeeded: i64,
}

/// Aggregate cross-provider advisor effectiveness summary (`LAB-124`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AdvisorPerformanceSummary {
    pub total_rounds: i64,
    pub succeeded_rounds: i64,
    pub error_rounds: i64,
    pub consulted_runs: i64,
    pub rescued_runs: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rescue_rate_pct: Option<f64>,
    pub by_checkpoint: Vec<AdvisorCheckpointCount>,
}

/// Response payload for `GET /api/v1/models/performance`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelPerformanceReport {
    pub window_days: i64,
    pub gate_window_hours: u32,
    pub observed_at: String,
    pub eval_summary: EvalRunSummary,
    pub advisor_summary: AdvisorPerformanceSummary,
    pub models: Vec<ModelPerformanceRow>,
}

/// Compact SQLite-backed run row returned by fast `GET /api/v1/runs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FastRunSummary {
    #[serde(default, rename = "canRetry")]
    pub can_retry: bool,
    #[serde(default, rename = "attemptLabel")]
    pub attempt_label: String,
    #[serde(default, rename = "fixRound")]
    pub fix_round: i64,
    pub id: String,
    pub issue_id: i64,
    pub identifier: String,
    pub title: String,
    pub target_id: String,
    pub stage: String,
    pub attempt: i64,
    pub active: bool,
    pub created: String,
    pub updated: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coder_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coder_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer_model: Option<String>,
    pub advisor_rounds: i64,
    pub recon_rounds: i64,
    pub lessons_count: i64,
}

/// Response payload for fast `GET /api/v1/runs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FastRunsResponse {
    pub observed_at: String,
    pub total_runs: i64,
    pub active_runs: i64,
    pub runs: Vec<FastRunSummary>,
}

/// Latest `skill-consolidate` maintenance run + backlog counters for `GET /api/v1/schedule`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillConsolidateSummary {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub batches: Vec<DreamBatch>,
    pub unconsolidated_lessons: i64,
    pub repeat_violations: i64,
    pub deterministic_candidates: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run_target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run_updated: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_run_pr_url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scheduled_targets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_auto_checked_unix: Option<i64>,
}

/// Response payload for fast SQLite-only `GET /api/v1/schedule`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduleSnapshotResponse {
    pub observed_at: String,
    /// True when the serving `order-up-server` instance cannot accept mutations
    /// (read-only mode or detached controller). Fail-closed default is `true`.
    #[serde(default = "default_true")]
    pub read_only: bool,
    pub controller_live: bool,
    /// Actual verifier/worker readiness when controller health is available, or `None`
    /// when reading SQLite directly without a live controller probe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_ready: Option<bool>,
    pub health_message: String,
    pub schedule: Value,
    pub builder_watcher: Value,
    pub skill_consolidate: SkillConsolidateSummary,
    /// Optional durable Workstream Expediter shadow state (`settings["workstream_expediter"]`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expediter: Option<Value>,
}

fn default_true() -> bool {
    true
}

/// A single consolidation decision with links to all contributing runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DreamBatch {
    /// The newest attempt for this target requires an explicit owner retry.
    #[serde(default)]
    pub blocks_target: bool,
    pub target_id: String,
    pub area: Option<String>,
    pub run_ids: Vec<String>,
    pub run_id: String,
    pub stage: String,
    pub reason: String,
    pub next_eligible: Option<String>,
}
