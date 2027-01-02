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
mod expediter;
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
pub mod post_staging_revert;
mod pr_advance;
pub mod pr_evidence;
pub mod pr_revise;
pub mod pr_watch;
pub mod provider_cli;
mod provider_onboarding;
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
pub use job_events::{
    BindThreadEndpointRequest, BindThreadRequest, JobBindError, PendingJobBind,
    PendingJobBindStore, ResolveCheckpointOp, ResolveCheckpointRequest, ResolveCheckpointResponse,
};
pub use loop_guard::{LoopDetection, LoopGuardMode, LoopGuardPolicy, LoopKind};
pub use order_up_adapters::cluster;
pub use provider_onboarding::{
    ProviderConnectionsSnapshot, StartOnboardingRequest, SubmitOnboardingRequest,
    VerifyProviderRequest,
};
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

/// Automatically installs `spanshot::CompactTreeLayer` in `cargo test` binaries
/// whenever `ORDER_UP_TRACE_FILE` (or verifier-injected `SPANSHOT_FILE`) is set.
/// Pure no-op when unset.
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn init_spanshot_for_cargo_test() {
    use std::cell::Cell;
    use tracing::span::Id;
    use tracing::Subscriber;
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};
    use tracing_subscriber::registry::LookupSpan;

    thread_local! {
        static THREAD_PANIC_EPOCH: Cell<u64> = const { Cell::new(0) };
        static MARKED_PANIC_EPOCH: Cell<u64> = const { Cell::new(0) };
    }

    struct PanicMarkLayer;
    impl<S> Layer<S> for PanicMarkLayer
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        fn on_exit(&self, id: &Id, _ctx: Context<'_, S>) {
            if !std::thread::panicking() {
                return;
            }
            let epoch = THREAD_PANIC_EPOCH.with(Cell::get);
            if epoch == 0 {
                return;
            }
            let already_marked = MARKED_PANIC_EPOCH.with(|marked| {
                if marked.get() == epoch {
                    true
                } else {
                    marked.set(epoch);
                    false
                }
            });
            if !already_marked {
                // Emitted during unwind after inner span-recording locks have been released;
                // catch_unwind prevents any secondary panic from aborting during unwind.
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    tracing::error!(parent: id.clone(), panic = true);
                }));
            }
        }
    }

    let cfg = match spanshot::TraceConfig::from_env_prefix("ORDER_UP_TRACE") {
        Ok(Some(found)) => Some(found),
        Ok(None) => spanshot::TraceConfig::from_env_prefix(spanshot::DEFAULT_ENV_PREFIX)
            .ok()
            .flatten(),
        Err(err) => {
            eprintln!("order-up-controller test trace disabled: {err}");
            None
        }
    };
    let Some((path, mut config)) = cfg else {
        return;
    };
    // Enforce shape-only recording in test binaries: prevents secret leakage and
    // avoids invoking user Debug/Error formatters inside spanshot 0.1.1 extension locks.
    config.plain_fields.clear();
    let layer = match spanshot::CompactTreeLayer::append_to(&path, config) {
        Ok(layer) => layer,
        Err(err) => {
            eprintln!("order-up-controller test trace disabled: {err}");
            return;
        }
    };
    let subscriber = tracing_subscriber::registry()
        .with(layer)
        .with(PanicMarkLayer);
    if tracing::subscriber::set_global_default(subscriber).is_ok() {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            // Never dispatch tracing events or acquire locks from the panic hook.
            THREAD_PANIC_EPOCH.with(|epoch| {
                let next = epoch.get().wrapping_add(1);
                epoch.set(if next == 0 { 1 } else { next });
            });
            previous(info);
        }));
    }
}

#[cfg(test)]
mod test_trace_emission_tests {
    use std::process::Command;
    use std::time::{Duration, Instant};

    #[test]
    fn cargo_test_binary_emits_spans_and_marks_panics_when_trace_env_is_set() {
        if std::env::var_os("ORDER_UP_TEST_TRACE_CHILD").is_some() {
            let _ = std::panic::catch_unwind(|| {
                let _root =
                    tracing::info_span!("test.regression_root", token = "secret-val-123").entered();
                let _inner = tracing::info_span!("test.failing_step").entered();
                panic!("sensitive-assertion-payload-xyz");
            });
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let trace_file = dir.path().join("cargo-test-trace.jsonl");
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "test_trace_emission_tests::cargo_test_binary_emits_spans_and_marks_panics_when_trace_env_is_set",
            ])
            .env("ORDER_UP_TEST_TRACE_CHILD", "1")
            .env_remove("ORDER_UP_TRACE_FILE")
            .env_remove("ORDER_UP_TRACE_PLAIN_FIELDS")
            .env("SPANSHOT_FILE", &trace_file)
            .env("SPANSHOT_SLOW_MS", "0")
            .env_remove("SPANSHOT_PLAIN_FIELDS")
            .status()
            .unwrap();
        assert!(status.success(), "child test process failed: {status}");

        let raw = std::fs::read_to_string(&trace_file).unwrap();
        assert!(!raw.contains("secret-val-123"), "span value leaked: {raw}");
        assert!(
            !raw.contains("sensitive-assertion-payload-xyz"),
            "panic payload leaked: {raw}"
        );
        let records = spanshot::read_traces(&trace_file).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].root.name, "test.regression_root");
        assert_eq!(records[0].root.fields["token"], "str(14)");
        assert!(records[0].root.has_error(), "{records:?}");
        assert!(
            records[0].root.marks.is_empty(),
            "outer root must not duplicate inner panic mark: {:?}",
            records[0].root.marks
        );
    }

    #[test]
    fn subscriber_originated_panic_during_span_record_does_not_deadlock() {
        use std::sync::Mutex;

        struct PanickingDebug;
        impl std::fmt::Debug for PanickingDebug {
            fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                panic!("subscriber-record-debug-payload");
            }
        }

        // Scoped subscriber holding a non-reentrant mutex when a panic occurs:
        // a panic hook that synchronously dispatches tracing events would deadlock here.
        struct LockedPanicSubscriber {
            guard: Mutex<()>,
        }
        impl tracing::Subscriber for LockedPanicSubscriber {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {
                let _lock = self.guard.lock().unwrap();
                panic!("locked-subscriber-record-panic");
            }
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, _: &tracing::Event<'_>) {
                // Would deadlock if re-entered from the panic hook while `record` holds `guard`.
                let _lock = self.guard.lock().unwrap();
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        if std::env::var_os("ORDER_UP_TEST_TRACE_PANIC_RECORD_CHILD").is_some() {
            // 1. Test ctor clears plain_fields so spanshot 0.1.1 never invokes user Debug
            //    under span extension locks even when *_PLAIN_FIELDS is set in the env.
            {
                let span =
                    tracing::info_span!("test.record_shape_only", boom = tracing::field::Empty);
                let _guard = span.enter();
                span.record("boom", tracing::field::debug(&PanickingDebug));
            }
            // 2. A subscriber-originated panic while holding a non-reentrant mutex must
            //    not deadlock in the global panic hook.
            let scoped = LockedPanicSubscriber {
                guard: Mutex::new(()),
            };
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                tracing::subscriber::with_default(scoped, || {
                    let span = tracing::info_span!("locked", v = tracing::field::Empty);
                    span.record("v", 1_u64);
                });
            }));
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let trace_file = dir.path().join("record-panic.jsonl");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "test_trace_emission_tests::subscriber_originated_panic_during_span_record_does_not_deadlock",
            ])
            .env("ORDER_UP_TEST_TRACE_PANIC_RECORD_CHILD", "1")
            .env("ORDER_UP_TRACE_FILE", &trace_file)
            .env("ORDER_UP_TRACE_SLOW_MS", "0")
            .env("ORDER_UP_TRACE_PLAIN_FIELDS", "boom")
            .env_remove("SPANSHOT_FILE")
            .spawn()
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("child deadlocked during subscriber-originated panic in span.record()");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(status.success(), "child exited abnormally: {status}");
        let raw = std::fs::read_to_string(&trace_file).unwrap();
        assert!(!raw.contains("subscriber-record-debug-payload"), "{raw}");
        assert!(!raw.contains("locked-subscriber-record-panic"), "{raw}");
        let records = spanshot::read_traces(&trace_file).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].root.name, "test.record_shape_only");
        assert_eq!(records[0].root.fields["boom"], "dbg");
    }
}
