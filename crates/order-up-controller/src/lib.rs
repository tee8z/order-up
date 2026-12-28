//! order up controller runtime: tick scheduler, pipeline step supervisor,
//! outbox drainer, PR watcher, rollout receipt collector, Prometheus textfile
//! exporter, daily triage reporter, empirical delivery forecaster, and RPC handler.
//!
//! All database writes pass exclusively through [`order_up_db::OrderUpWriteDb`]
//! (`sole-writer`), sharing one bounded writer channel and [`tokio_util::sync::CancellationToken`]
//! with `order-up-server`.

pub mod advisor;
pub mod advisor_mcp;
pub mod area_brief;
pub mod benchmark;
pub mod branch_watcher;
pub mod builder_watcher;
pub mod checkpoints;
mod cluster_metrics;
mod coder_shadow;
pub mod config;
pub mod controller;
mod cook;
pub mod delivery_forecasts;
mod exit_interviews;
pub mod fanout;
mod fleet_learning;
pub mod friction_triage;
pub mod git_queue;
mod handoff;
pub mod job_events;
pub mod land_dry_run;
pub mod land_queue;
pub mod loop_guard;
pub mod metrics_export;
pub mod monitoring;
pub mod needs_you_reconcile;
pub mod nightly;
mod observed_ci;
pub mod outbox;
mod pairing;
pub mod paseo_origin;
pub mod paseo_watch;
pub mod pipeline;
pub mod pr_evidence;
pub mod pr_revise;
pub mod pr_watch;
mod quota_shadow;
pub mod research_fanout;
pub mod review_disputes;
pub mod review_fanout;
pub mod reviewer_eval;
pub mod rollout_receipts;
pub mod rpc;
pub mod sandbox;
pub mod scope;
pub mod scorers;
mod test_health;
pub mod worktree_hygiene;

pub use order_up_policy::{dead_dep_items, integrity, stages};

pub use advisor::{PlanStep, StepPlan};
pub use checkpoints::ReplanSummary;
pub use config::{
    AdvisorRoutingPolicy, AgentActor, AgentPolicy, AgentPreferences, ClusterSettings,
    ControllerConfig, ProviderSpec, ReconRoutingPolicy, RecoveryPolicy, ReviewIndependence,
};
pub use controller::{
    Controller, ControllerDeps, ControllerLock, DreamsTargetSweepOutcome, ExecuteSplitRequest,
    LaunchEvalRequest, SplitExecutionMode, StartSplit, TickReport,
};
pub use fanout::{
    run_fanout, run_fanout_with_control, FanoutControl, FanoutOutcome, FanoutResult, FanoutUnit,
    UnitOutcome, DEFAULT_TEARDOWN_GRACE,
};
pub use friction_triage::{FrictionRoute, FrictionTriageSummary};
pub use job_events::{BindThreadRequest, JobBindError, PendingJobBind, PendingJobBindStore};
pub use loop_guard::{LoopDetection, LoopGuardMode, LoopGuardPolicy, LoopKind};
pub use order_up_adapters::cluster;
pub use research_fanout::{
    is_valid_shard_key, research_output_schema_json, run_research_shards, ResearchExecutionContext,
    ResearchFindingItem, ResearchRating, ResearchShardExecution, ResearchShardFailure,
    ResearchShardInput, ResearchShardReport, ResearchSynthesisInput, ResearchTaskConfig,
    RESEARCH_TEARDOWN_GRACE,
};
pub use review_fanout::{
    ReviewFanoutPolicy, ReviewLens, SpecialistAssignment, SpecialistOutcome, SynthesisReport,
};
pub use scorers::{
    quality_scorer_output_schema_json, run_quality_scorer_sweep, QualityScorerSweepReport,
    DEFAULT_SCORER_SWEEP_LOOKBACK_HOURS, MAX_SCORER_CANDIDATES_PER_TARGET,
};
pub use worktree_hygiene::{
    WorktreeHygieneConfig, WorktreeHygieneRuntime, WorktreeHygieneState, WorktreeSweepReport,
    WorktreeSweepTrigger,
};

/// Retry an idempotent sole-writer operation on transient admission backpressure
/// (`WriteError::Unavailable` / `SubmitError::Full`) or `WriteError::OutcomeUnknown`,
/// matching `sole-writer`'s recommended idempotent retry discipline.
pub async fn retry_idempotent_write<T, F, Fut>(
    mut op: F,
) -> std::result::Result<T, order_up_db::OrderWriteError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<T, order_up_db::OrderWriteError>>,
{
    let mut backoff = std::time::Duration::from_millis(50);
    for attempt in 0..3 {
        match op().await {
            Ok(val) => return Ok(val),
            Err(err)
                if attempt < 2
                    && (err.is_unavailable()
                        || matches!(
                            err,
                            order_up_db::OrderWriteError::Write(
                                sole_writer::WriteError::OutcomeUnknown
                            )
                        )) =>
            {
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!()
}
