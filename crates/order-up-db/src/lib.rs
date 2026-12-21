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
pub mod controller_events;
pub mod controller_store;
pub mod db;
pub mod durable_splits;
pub mod evals;
pub mod forecasts;
mod git_queue;
pub mod harness;
pub mod health;
pub mod history;
pub mod migrations;
pub mod paseo_threads;
mod replacements;
pub mod review_escapes;
pub mod sandbox_receipts;
pub mod store;
pub mod timeline;
pub mod write_db;
pub mod write_store;

pub use controller_store::{
    verifier_identity, AbandonPublicationRequest, AbandonedPublicationRow,
    BrowserReviewCheckRequest, BrowserReviewReplyRequest, ClaimPublicationRequest,
    CodingSessionRow, CompleteLandConflictRecoveryRequest, CompletePublicationRequest,
    ControllerStore, EnqueueLandOutcome, EnqueueLandRequest, EnqueueOutboxRequest,
    InsertRunOutcome, InsertRunRequest, MarkChangeIdentityReviewedRequest, MarkOutboxSentRequest,
    OfferTickOutcome, OutboxRow, PendingCoderCleanupRow, PhaseActivityRequest, PrEvidenceRecords,
    PrEvidenceRoundRow, PrFlakeCheckRequest, PrFlakeProposalRow, PublicationClaimRow,
    QueueLandConflictOutcome, QueueLandConflictRecoveryRequest, QueueReviewRevisionRequest,
    RecordChangeIdentityRequest, RecordCodingSessionRequest, RecordDeliveryRolloutRequest,
    RecordDeploymentRequest, RecordPhaseTelemetryRequest, RecordRoundRequest,
    RecordRunEventRequest, RecordSessionUsageRequest, RecordSpeculativeLaneRequest,
    RecordTerminalPrRequest, RecordTestOutcomeRequest, RecordVerificationReceiptRequest,
    RecordVerifierExecutionRequest, RecordWorkLessonRequest, RecoveryOutcome,
    ReserveAdvisorRoundOutcome, ReserveAdvisorRoundRequest, RoundRow, RunProviderAssignment,
    StationTickOutcome, UpdateLandQueueStateRequest, UpdateRunFieldsRequest,
    UpsertDeliveryPrRequest, UpsertPrCiObservationRequest, UpsertPrOwnerFeedbackRequest,
    ACTIVE_STAGES, EXECUTING_STAGES, TERMINAL_STAGES, WAITING_STAGES,
};
pub use db::{OrderLookup, OrderUpReadDb};
pub use durable_splits::{
    durable_operation_id, split_operation_id, DurableSplitCommand, OrderUpDurableCommands,
    ORDER_SPLITS_QUEUE,
};
pub use evals::{persist_eval_run_to_sqlite_path, DbModelPerformance};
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
    RecordWorkerSessionRequest, RunPaseoBinding, RunQuestion, RunThreadEvent, RunThreadSnapshot,
    RunWorkerSession,
};
pub use store::{
    MetricsEfficiencyRatingRow, MetricsPhaseTelemetryRow, MetricsPublishedPrRow, MetricsRoundRow,
    MetricsRunRow, MetricsSessionUsageRow, MetricsSnapshotData, MetricsTransitionRow,
    MetricsWorkLessonRow, OrderUpReadStore, RepeatRuleStat, WorkLesson, WorkLessonSummary,
};
pub use write_db::{OrderUpWriteDb, OrderWriteError, DEFAULT_WRITE_CAPACITY};
pub use write_store::{
    AmendRouteOutcome, AmendRouteRequest, AmendmentAction, BackfillRunsOutcome, BeginSplitOutcome,
    BeginSplitRequest, CreateOrderOutcome, CreateOrderRequest, DecideOfferRequest,
    FinishSplitOutcome, FinishSplitRequest, KeepKindVersionRequest, OfferDecision,
    OrderUpWriteStore, RecordSplitIssueRequest, RecordStationOutcome, RecordStationRequest,
};
