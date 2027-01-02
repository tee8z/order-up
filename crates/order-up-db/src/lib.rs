//! SQLite access layer, embedded schema migrations, baseline adoption, and
//! sole-writer database handles for order up (`runs.sqlite3` and
//! `delivery-forecasts.sqlite3`).
//!
//! Layout:
//! - [`store`] holds pure SQLite read queries (zero `sole-writer` plumbing).
//! - [`write_store`] holds pure Order Desk write queries (zero `sole-writer` plumbing).
//! - [`controller_store`] holds pure Controller write & coordination queries.
//! - [`db`] wires [`sole_writer::ReadOnlyDatabase`] + [`store`] + `order-up-core`.
//! - [`write_db`] wires [`sole_writer::Database`] + [`write_store`] + [`controller_store`]
//!   + [`durable_splits`] durable WAL commands (`order_splits`, `outbox`, `publication_claims`).
//! - [`forecasts`] provides read-only access to `delivery-forecasts.sqlite3`.
//! - [`migrations`] embeds reversible `sqlx::migrate!` SQL migrations and the
//!   offline `order-up migrate` administration & baseline adoption CLI.

pub mod autonomy;
pub mod builder;
pub mod buzz_builds;
pub mod buzz_intents;
pub mod coder_friction;
pub mod coder_history;
pub mod coder_shadow;
pub mod controller_events;
pub mod controller_store;
pub mod db;
pub mod durable_splits;
pub mod evals;
pub mod exit_interviews;
mod expediter;
pub mod forecasts;
mod git_queue;
pub mod harness;
pub mod health;
pub mod history;
pub mod migrations;
pub mod needs_you;
pub mod paseo_threads;
mod pr_advance;
pub mod provider_onboarding;
mod replacements;
pub mod review_checks;
pub mod review_escapes;
pub mod run_shares;
pub mod sandbox_receipts;
pub mod scorers;
pub mod share_digest;
pub mod store;
pub mod throughput;
pub mod timeline;
pub mod trace;
pub mod unlaunched_coder_cleanup;
pub mod visual_artifacts;
pub mod workflow_proposals;
pub mod write_db;
pub mod write_store;

pub use coder_friction::{
    friction_fingerprint, summarize_clusters, CoderFrictionRow, FrictionClusterSummary,
    RecordCoderFrictionRequest,
};
pub use controller_store::{
    verified_landing_head_key, verifier_identity, AbandonPublicationRequest,
    AbandonedPublicationRow, BrowserReviewCheckRequest, BrowserReviewReplyRequest,
    ClaimPublicationRequest, CodingSessionRow, CompleteLandConflictRecoveryRequest,
    CompletePublicationRequest, ControllerStore, EnqueueLandOutcome, EnqueueLandRequest,
    EnqueueOutboxRequest, InsertRunOutcome, InsertRunRequest, LandQueueHeadGuardOutcome,
    MarkChangeIdentityReviewedRequest, MarkOutboxSentRequest, MarkPrBranchUpdateUnresolvedRequest,
    OfferTickOutcome, OutboxRow, PendingCoderCleanupRow, PendingPrBranchUpdate,
    PendingPrBranchUpdateStatus, PhaseActivityRequest, PrBranchUpdatedDbOutcome, PrEvidenceRecords,
    PrEvidenceRoundRow, PrFlakeCheckRequest, PrFlakeProposalRow, PublicationClaimRow,
    QueueLandConflictOutcome, QueueLandConflictRecoveryRequest, QueueReviewRevisionOutcome,
    QueueReviewRevisionRequest, RecordChangeIdentityRequest, RecordCodingSessionRequest,
    RecordDeliveryRolloutRequest, RecordDeploymentRequest, RecordPhaseTelemetryRequest,
    RecordPrBranchUpdatePendingRequest, RecordPrBranchUpdatedRequest, RecordRoundRequest,
    RecordRunEventRequest, RecordSessionUsageRequest, RecordSpeculativeLaneRequest,
    RecordTerminalPrRequest, RecordTestOutcomeRequest, RecordVerificationReceiptRequest,
    RecordVerifierExecutionRequest, RecordWorkLessonRequest, RecoveryOutcome,
    ReserveAdvisorRoundOutcome, ReserveAdvisorRoundRequest, RoundRow, RunProviderAssignment,
    StationTickOutcome, UnlaunchedOverLimitCleanupOutcome, UpdateLandQueueStateRequest,
    UpdateRunFieldsRequest, UpsertDeliveryPrRequest, UpsertPrCiObservationRequest,
    UpsertPrOwnerFeedbackRequest, ACTIVE_STAGES, EXECUTING_STAGES, TERMINAL_STAGES, WAITING_STAGES,
};
pub use db::{OrderLookup, OrderUpReadDb};
pub use durable_splits::{
    durable_operation_id, split_operation_id, DurableSplitCommand, OrderUpDurableCommands,
    ORDER_SPLITS_QUEUE,
};
pub use evals::{persist_eval_run_to_sqlite_path, DbModelPerformance};
pub use expediter::{
    ActiveCiPrDbSnapshot, ExpectedExpediterLedger, ExpediterDispatch, ExpediterLaunchReservation,
    ExpediterSweepInputs, ExpediterSweepOutcome, ExpediterSweepRecorded,
    RecordExpediterActionsInput, RecordExpediterActionsRequest, RecordExpediterSweepInput,
    RecordExpediterSweepRequest, RecordExpediterThreadInput, RecordExpediterThreadRequest,
};
pub use forecasts::ForecastReadDb;
pub use harness::{
    AttemptEventRow, LoopGuardMetricsSummary, QueueAutoRecoveryRequest, RecordAttemptEventRequest,
    RecordRunCheckpointRequest, RecordVerifierStageReceiptRequest, RunCheckpointRow,
    VerifierStageReceiptRow,
};
pub use migrations::MIGRATOR;
pub use order_up_core::lessons::{
    build_consolidation_brief, ConsolidationBrief, RepeatRuleBriefItem,
};
pub use order_up_core::usage::{
    format_review_cost_brief, ReviewCostBriefInput, SessionChurnStats, SessionUsage,
    SessionUsageRecord, SessionUsageSummary,
};
pub use paseo_threads::{
    AnswerRunQuestionOutcome, AnswerRunQuestionRequest, AppendRunThreadEventRequest,
    CreatePaseoBindingRequest, CreateRunQuestionRequest, InsertBoundRunOutcome,
    RecordWorkerSessionRequest, RunPaseoBinding, RunQuestion, RunRuntimeTraceRecord,
    RunThreadEvent, RunThreadSnapshot, RunWorkerSession, TieBreakerBudgetUncertainty,
    TieBreakerReservation,
};
pub use pr_advance::{
    AdmitAutoReviseRunInput, AdmitAutoReviseRunRequest, AdmitCiReviseRunInput,
    AutoReviseAdmitOutcome, AutoReviseCapReached, AutoReviseConflict, AutoReviseCooldown,
    AutoReviseQueued, ExpediterCiAdmitGuard, ExternalFeedbackAdmitGuard,
};
pub use provider_onboarding::{
    CreateOnboardingSessionOutcome, OnboardingSessionLookup, StoredProviderConnection,
};
pub use review_checks::{
    evaluate_quiet_checks, QuietReviewCheck, RecordReviewCheckHit, ReviewCheckHitRow,
    DEFAULT_QUIET_REVIEW_CHECK_DAYS,
};
pub use scorers::{
    ClaimQualityScoreDispatchRequest, ClaimQualityScoreOutcome, DailyScorerUsage,
    FinalizeQualityScoreDispatchRequest, FinalizeQualityScoreOutcome, ListQualityScoresFilter,
    PendingScorerCleanup, QualityScorerCandidate, RecordQualityScoreOutcome,
};
pub use store::{
    MetricsEfficiencyRatingRow, MetricsPhaseTelemetryRow, MetricsPublishedPrRow, MetricsRoundRow,
    MetricsRunRow, MetricsSessionUsageRow, MetricsSnapshotData, MetricsTransitionRow,
    MetricsWorkLessonRow, OrderUpReadStore, RepeatRuleStat, WorkLesson, WorkLessonSummary,
};
pub use unlaunched_coder_cleanup::{
    AwaitingSessionLookup, CheckoutCheckOutcome, CoderLookupObservation, ContradictoryCleanupHold,
    SessionCheckOutcome, UnlaunchedCookCandidate, UnlaunchedOverLimitCleanupProof,
};
pub use workflow_proposals::{
    ClaimPublishOutcome, ConsumeApprovalEventOutcome, CreateWorkflowProposalRequest,
    RestrictedWorkflowProposalBundle,
};
pub use write_db::{OrderUpWriteDb, OrderWriteError, DEFAULT_WRITE_CAPACITY};
pub use write_store::{
    AmendRouteOutcome, AmendRouteRequest, AmendmentAction, BackfillRunsOutcome, BeginSplitOutcome,
    BeginSplitRequest, CreateOrderOutcome, CreateOrderRequest, DecideOfferRequest,
    FinishSplitOutcome, FinishSplitRequest, KeepKindVersionRequest, OfferDecision,
    OrderUpWriteStore, RecordSplitIssueRequest, RecordStationOutcome, RecordStationRequest,
};

/// Verify that `path` is a readable regular `order-up code-intel` SQLite index matching the
/// production server's open checks: required tables (`meta`, `files`, `symbols`, `edges`,
/// `symbols_fts`), `meta.key = 'schema_version'` equal to `'1'`, and readable `meta.scope`.
/// Callers on Unix that accept untrusted paths should pair this with an `O_NONBLOCK`
/// regular-file precheck before invoking SQLite.
pub async fn verify_code_intel_sqlite_db(path: &std::path::Path) -> anyhow::Result<()> {
    use anyhow::{ensure, Context};
    use sqlx::ConnectOptions;
    use sqlx::Row;

    const REQUIRED_TABLES: &[&str] = &["meta", "files", "symbols", "edges", "symbols_fts"];
    const EXPECTED_SCHEMA_VERSION: u32 = 1;

    let meta = std::fs::metadata(path)
        .with_context(|| format!("stat SQLite database {}", path.display()))?;
    ensure!(
        meta.is_file(),
        "SQLite database path is not a regular file: {}",
        path.display()
    );

    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .connect()
        .await
        .with_context(|| format!("open SQLite database read-only: {}", path.display()))?;
    let rows = sqlx::query("SELECT name FROM sqlite_master WHERE type = 'table'")
        .fetch_all(&mut conn)
        .await
        .with_context(|| format!("query sqlite_master in {}", path.display()))?;
    let present: std::collections::BTreeSet<String> = rows
        .into_iter()
        .filter_map(|r| r.try_get::<String, _>(0).ok())
        .collect();
    for &table in REQUIRED_TABLES {
        ensure!(
            present.contains(table),
            "SQLite database {} is missing required table `{table}`",
            path.display()
        );
    }
    let version: Option<String> =
        sqlx::query_scalar("SELECT value FROM meta WHERE key = 'schema_version'")
            .fetch_optional(&mut conn)
            .await
            .with_context(|| format!("verify meta.schema_version in {}", path.display()))?;
    let parsed_version = version.and_then(|v| v.parse::<u32>().ok()).unwrap_or(0);
    ensure!(
        parsed_version == EXPECTED_SCHEMA_VERSION,
        "unsupported code-intel schema version {parsed_version} in {} (expected {EXPECTED_SCHEMA_VERSION})",
        path.display()
    );
    let _scope: Option<String> = sqlx::query_scalar("SELECT value FROM meta WHERE key = 'scope'")
        .fetch_optional(&mut conn)
        .await
        .with_context(|| format!("verify meta.scope in {}", path.display()))?;
    Ok(())
}

/// Test-only helper to create a SQLite database file and execute static DDL statements.
#[cfg(any(test, feature = "test-support"))]
pub async fn create_sqlite_tables_for_test(
    path: &std::path::Path,
    ddl_statements: &[&'static str],
) -> anyhow::Result<()> {
    use anyhow::Context;
    use sqlx::ConnectOptions;

    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .connect()
        .await
        .with_context(|| format!("create SQLite test database {}", path.display()))?;
    for &ddl in ddl_statements {
        sqlx::query(ddl)
            .execute(&mut conn)
            .await
            .with_context(|| format!("execute DDL `{ddl}`"))?;
    }
    Ok(())
}

#[cfg(test)]
mod verify_sqlite_tables_tests {
    use super::{create_sqlite_tables_for_test, verify_code_intel_sqlite_db};

    #[tokio::test]
    async fn accepts_valid_code_intel_schema_and_rejects_stub_or_wrong_meta_columns() {
        let dir = tempfile::tempdir().unwrap();
        let stub = dir.path().join("stub.sqlite");
        std::fs::write(&stub, b"stub-sqlite").unwrap();
        assert!(verify_code_intel_sqlite_db(&stub).await.is_err());

        // Wrong `meta(k, v)` column names (cannot be opened by `order-up code-intel serve`)
        // must be rejected even though all 5 table names exist.
        let wrong_meta = dir.path().join("wrong-meta.sqlite");
        create_sqlite_tables_for_test(
            &wrong_meta,
            &[
                "CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT)",
                "CREATE TABLE files (path TEXT PRIMARY KEY)",
                "CREATE TABLE symbols (id TEXT PRIMARY KEY)",
                "CREATE TABLE edges (src TEXT, dst TEXT)",
                "CREATE VIRTUAL TABLE symbols_fts USING fts5(id)",
            ],
        )
        .await
        .unwrap();
        assert!(verify_code_intel_sqlite_db(&wrong_meta).await.is_err());

        // Production-matching `meta(key, value)` with `schema_version = '1'` passes.
        let db_path = dir.path().join("valid.sqlite");
        create_sqlite_tables_for_test(
            &db_path,
            &[
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
                "INSERT INTO meta (key, value) VALUES ('schema_version', '1'), ('scope', 'workspace')",
                "CREATE TABLE files (path TEXT PRIMARY KEY)",
                "CREATE TABLE symbols (id TEXT PRIMARY KEY)",
                "CREATE TABLE edges (src TEXT, dst TEXT)",
                "CREATE VIRTUAL TABLE symbols_fts USING fts5(id)",
            ],
        )
        .await
        .unwrap();

        verify_code_intel_sqlite_db(&db_path)
            .await
            .expect("valid code-intel schema must pass");
    }
}
mod dream_batches;

pub use dream_batches::{DreamIntake, DreamPolicy, DreamSkip, DreamTrigger};

#[cfg(test)]
#[ctor::ctor(unsafe)]
fn init_spanshot_for_db_tests() {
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
            eprintln!("order-up-db test trace disabled: {err}");
            None
        }
    };
    let Some((path, mut config)) = cfg else {
        return;
    };
    config.plain_fields.clear();
    let layer = match spanshot::CompactTreeLayer::append_to(&path, config) {
        Ok(layer) => layer,
        Err(err) => {
            eprintln!("order-up-db test trace disabled: {err}");
            return;
        }
    };
    let subscriber = tracing_subscriber::registry()
        .with(layer)
        .with(PanicMarkLayer);
    if tracing::subscriber::set_global_default(subscriber).is_ok() {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            THREAD_PANIC_EPOCH.with(|epoch| {
                let next = epoch.get().wrapping_add(1);
                epoch.set(if next == 0 { 1 } else { next });
            });
            previous(info);
        }));
    }
}
