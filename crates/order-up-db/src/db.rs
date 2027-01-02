//! Read-only order up database facade wiring [`sole_writer::ReadOnlyDatabase`]
//! with [`OrderUpReadStore`] and `order-up-core` derivations.

use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use sole_writer::durable::{Receipt, State as DurableState};
use sole_writer::ReadOnlyDatabase;
use sqlx::{Sqlite, SqliteConnection, Transaction};
use time::{format_description::FormatItem, macros::format_description, OffsetDateTime, UtcOffset};
use uuid::Uuid;

use order_up_core::assumptions::ReviewedAssumptions;
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::delivery::{
    canonical_pr_url, DeliveryLedger, OrderRunSummary, OrderRunsOverview, RunDetail,
};
use order_up_core::digest::{
    FleetInstanceMeta, FLEET_META_SETTING_KEY, FLEET_SCHEMA_VERSION,
    TARGET_REPOSITORIES_SETTING_KEY,
};
use order_up_core::evals::{
    EvalKind, EvalRunDetail, EvalRunRecord, EvalRunSummary, FastRunsResponse,
    ScheduleSnapshotResponse,
};
use order_up_core::flow_map::{
    build_flow_map, BuilderCapacity, CodingCapacity, FlowMap, FlowMapInput, OrderMarks, PrCapacity,
    SharedCapacity, StartsCapacity, TargetCatalog,
};
use order_up_core::lessons::ConsolidationBrief;
use order_up_core::model::{OrderRecord, OrderState, OrderSummary, RunRow, SplitReceiptRow};
use order_up_core::offers::{describe_open_offer, DescribeOfferInput};
use order_up_core::order_desk::{build_order_detail, OrderDetail, OrderDetailInput};
use order_up_core::stations::{
    derive_order_status, is_finished_stage, OrderDerivationInput, OrderStatus, RunFacts,
    RunFactsInput,
};
use order_up_core::workstreams::{
    build_workstream_history, PaseoDecisionChat, StoredBoard, WorkstreamHistory,
    PASEO_DECISION_CHATS,
};
use order_up_core::{OrderUpError, Result};

use crate::durable_splits::ORDER_SPLITS_QUEUE;
use crate::evals::DbModelPerformance;
use crate::store::{MetricsSnapshotData, OrderUpReadStore, WorkLesson, WorkLessonSummary};

const ISO_DAY_FORMAT: &[FormatItem<'static>] = format_description!("[year]-[month]-[day]");

/// How callers identify an order when requesting [`OrderUpReadDb::order_detail`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderLookup {
    OrderId(String),
    RunId(String),
}

#[derive(Clone)]
enum ReadBackend {
    ReadOnly(ReadOnlyDatabase),
    ReadWrite(sole_writer::Database),
}

impl ReadBackend {
    fn readers(&self) -> &sqlx::SqlitePool {
        match self {
            Self::ReadOnly(db) => db.readers(),
            Self::ReadWrite(db) => db.readers(),
        }
    }

    async fn ping(&self) -> std::result::Result<(), sqlx::Error> {
        match self {
            Self::ReadOnly(db) => db.ping().await,
            Self::ReadWrite(db) => db.ping().await,
        }
    }

    async fn is_ready(&self) -> bool {
        match self {
            Self::ReadOnly(db) => db.is_ready().await,
            Self::ReadWrite(db) => db.is_ready().await,
        }
    }

    fn stop_readiness(&self) {
        match self {
            Self::ReadOnly(db) => db.stop_readiness(),
            Self::ReadWrite(db) => db.stop_readiness(),
        }
    }

    async fn close(&self) {
        if let Self::ReadOnly(db) = self {
            db.close().await;
        }
    }
}

/// Strictly read-only handle over order up's `runs.sqlite3`.
///
/// Uses [`sole_writer::ReadOnlyDatabase`] (`read_only(true)`, `PRAGMA query_only = ON`,
/// and a dedicated 1-connection health pool) in read-only mode, or shares the enforced
/// read-only pool of a [`sole_writer::Database`] when write mode is active. Multi-table
/// reads execute inside a single SQLite `BEGIN` / `ROLLBACK` snapshot so concurrent
/// writes never produce torn views.
#[derive(Clone)]
pub struct OrderUpReadDb {
    db: ReadBackend,
    store: OrderUpReadStore,
    /// Raw attempt bound of the controller runtime this process serves. It
    /// gates the coder `retry` thread action ([`Self::with_attempt_ceiling`]).
    attempt_ceiling: order_up_core::model::AttemptCeiling,
}

impl OrderUpReadDb {
    /// Opens an existing `runs.sqlite3` database strictly read-only.
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let db = ReadOnlyDatabase::open(path, sole_writer::DEFAULT_READER_MAX_CONNECTIONS).await?;
        Ok(Self {
            db: ReadBackend::ReadOnly(db),
            store: OrderUpReadStore,
            attempt_ceiling: Default::default(),
        })
    }

    /// Wraps an already-opened [`ReadOnlyDatabase`] with the injected [`OrderUpReadStore`].
    pub fn new(db: ReadOnlyDatabase, store: OrderUpReadStore) -> Self {
        Self {
            db: ReadBackend::ReadOnly(db),
            store,
            attempt_ceiling: Default::default(),
        }
    }

    /// Shares the enforced read-only pool and health connection of a writable [`sole_writer::Database`].
    pub fn from_writable(db: sole_writer::Database, store: OrderUpReadStore) -> Self {
        Self {
            db: ReadBackend::ReadWrite(db),
            store,
            attempt_ceiling: Default::default(),
        }
    }

    /// Applies the trusted runtime ceiling from controller configuration. A
    /// handle without it serves remote-runtime actions.
    pub fn with_attempt_ceiling(mut self, ceiling: order_up_core::model::AttemptCeiling) -> Self {
        self.attempt_ceiling = ceiling;
        self
    }

    /// Executes a raw readiness ping on the dedicated 1-connection health pool.
    pub async fn check_health(&self) -> std::result::Result<(), sqlx::Error> {
        self.db.ping().await
    }

    /// Returns `true` unless readiness has been stopped, the sole writer terminated, or the
    /// dedicated health connection cannot answer `SELECT 1`.
    pub async fn is_ready(&self) -> bool {
        self.db.is_ready().await
    }

    /// Flips readiness to `false` immediately so `/ready` returns `503` while draining.
    pub fn stop_readiness(&self) {
        self.db.stop_readiness();
    }

    /// Closes the underlying read and health pools cleanly (no-op when sharing a writable
    /// [`sole_writer::Database`], whose [`sole_writer::Writer`] owns shutdown).
    pub async fn close(&self) {
        self.db.close().await;
    }

    /// Exposes the read-only pool for diagnostics or test verification (always `query_only = ON`).
    pub fn readers(&self) -> &sqlx::SqlitePool {
        self.db.readers()
    }

    async fn acquire_snapshot(&self) -> Result<SnapshotGuard<'_>> {
        let tx = self
            .db
            .readers()
            .begin()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        Ok(SnapshotGuard { tx })
    }

    /// Reads all tables needed for Prometheus textfile metrics inside a single consistent
    /// read-only SQLite snapshot so concurrent writes never produce torn metrics.
    pub async fn metrics_snapshot_data(&self) -> Result<MetricsSnapshotData> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self.store.metrics_snapshot_data(snap.conn()).await;
        snap.rollback().await;
        res
    }

    /// Reads recent test outcome rows and open flake proposals inside one consistent snapshot.
    pub async fn test_health_inputs(
        &self,
        repo: Option<&str>,
        since_iso: &str,
        limit: i64,
    ) -> Result<(
        Vec<order_up_core::test_health::TestOutcomeObservation>,
        std::collections::BTreeMap<(String, String), String>,
    )> {
        let mut snap = self.acquire_snapshot().await?;
        let outcomes = self
            .store
            .recent_test_outcomes(snap.conn(), repo, since_iso, limit)
            .await;
        let proposals = match &outcomes {
            Ok(_) => self.store.open_flake_proposals(snap.conn()).await,
            Err(_) => Ok(std::collections::BTreeMap::new()),
        };
        snap.rollback().await;
        Ok((outcomes?, proposals?))
    }

    /// Reads Land Queue entries inside a read-only SQLite snapshot.
    pub async fn list_land_queue(
        &self,
        repo: Option<&str>,
        pr_number: Option<u64>,
        branch: Option<&str>,
        active_only: bool,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::LandQueueEntry>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .list_land_queue(snap.conn(), repo, pr_number, branch, active_only, limit)
            .await;
        snap.rollback().await;
        res
    }

    /// Reads speculative parallel lane records inside a read-only SQLite snapshot.
    pub async fn list_speculative_lanes(
        &self,
        repo: Option<&str>,
        train_id: Option<&str>,
        active_only: bool,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::SpeculativeLaneRecord>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .list_speculative_lanes(snap.conn(), repo, train_id, active_only, limit)
            .await;
        snap.rollback().await;
        res
    }

    /// Reads trusted verification receipts inside a read-only SQLite snapshot.
    pub async fn list_verification_receipts(
        &self,
        repo: Option<&str>,
        tree_sha: Option<&str>,
        pr_number: Option<u64>,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::VerificationReceipt>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .list_verification_receipts(snap.conn(), repo, tree_sha, pr_number, limit)
            .await;
        snap.rollback().await;
        res
    }

    /// Reads the persisted fleet-wide scheduled nightly sweep state inside a read-only snapshot.
    pub async fn nightly_sweep_state(&self) -> Result<order_up_core::nightly::NightlySweepState> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self.store.nightly_sweep_state(snap.conn()).await;
        snap.rollback().await;
        res
    }

    pub async fn dreams_held(&self) -> Result<bool> {
        let mut snap = self.acquire_snapshot().await?;
        let result = crate::dream_batches::held(snap.conn()).await;
        snap.rollback().await;
        result
    }

    /// Reads the persisted fleet-wide scheduled dreams sweep state inside a read-only snapshot.
    pub async fn dreams_sweep_state(&self) -> Result<order_up_core::dreams::DreamsSweepState> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self.store.dreams_sweep_state(snap.conn()).await;
        snap.rollback().await;
        res
    }

    /// Reads persisted post-run quality scores inside a read-only snapshot (`LAB-114`).
    pub async fn list_quality_scores(
        &self,
        filter: &crate::scorers::ListQualityScoresFilter,
    ) -> Result<Vec<order_up_core::scorers::QualityScoreRecord>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::scorers::list_quality_scores_sql(snap.conn(), filter).await;
        snap.rollback().await;
        res
    }

    /// Computes a non-blocking post-run quality score summary inside a read-only snapshot (`LAB-114`).
    pub async fn quality_score_summary(
        &self,
        since_iso: Option<&str>,
        target_id: Option<&str>,
        allowed_repos: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<Option<order_up_core::scorers::QualityScoreSummary>> {
        self.quality_score_summary_scoped(since_iso, target_id, allowed_repos, None)
            .await
    }

    /// Computes a forge-qualified post-run quality score summary inside a read-only snapshot (`LAB-114`).
    pub async fn quality_score_summary_scoped(
        &self,
        since_iso: Option<&str>,
        target_id: Option<&str>,
        allowed_repos: Option<&std::collections::BTreeSet<String>>,
        allowed_repo_identities: Option<&std::collections::BTreeSet<(String, String)>>,
    ) -> Result<Option<order_up_core::scorers::QualityScoreSummary>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::scorers::quality_score_summary_scoped_sql(
            snap.conn(),
            since_iso,
            target_id,
            allowed_repos,
            allowed_repo_identities,
        )
        .await;
        snap.rollback().await;
        res
    }

    /// Computes a non-blocking post-run quality score summary matching the exact filter
    /// predicates of [`Self::list_quality_scores`] inside a read-only snapshot (`LAB-114`).
    pub async fn quality_score_summary_filtered(
        &self,
        filter: &crate::scorers::ListQualityScoresFilter,
    ) -> Result<Option<order_up_core::scorers::QualityScoreSummary>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::scorers::quality_score_summary_filtered_sql(snap.conn(), filter).await;
        snap.rollback().await;
        res
    }

    /// Authorize the sampled grade and read retained evidence in one snapshot.
    pub async fn execution_trace(
        &self,
        scope: &crate::trace::TraceScope<'_>,
    ) -> Result<Option<crate::trace::ExecutionTrace>> {
        let mut snap = self.acquire_snapshot().await?;
        let result = crate::trace::read_trace_sql(snap.conn(), scope).await;
        snap.rollback().await;
        result
    }

    /// Reads both the filtered post-run quality score rows and their matching aggregate
    /// summary from a single SQLite read snapshot so both fields describe one point in time (`LAB-114`).
    pub async fn list_quality_scores_with_summary(
        &self,
        filter: &crate::scorers::ListQualityScoresFilter,
    ) -> Result<(
        Vec<order_up_core::scorers::QualityScoreRecord>,
        Option<order_up_core::scorers::QualityScoreSummary>,
    )> {
        self.list_quality_scores_with_summary_with_hook(filter, || async {})
            .await
    }

    async fn list_quality_scores_with_summary_with_hook<F, Fut>(
        &self,
        filter: &crate::scorers::ListQualityScoresFilter,
        between_reads: F,
    ) -> Result<(
        Vec<order_up_core::scorers::QualityScoreRecord>,
        Option<order_up_core::scorers::QualityScoreSummary>,
    )>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let mut snap = self.acquire_snapshot().await?;
        let scores = match crate::scorers::list_quality_scores_sql(snap.conn(), filter).await {
            Ok(s) => s,
            Err(err) => {
                snap.rollback().await;
                return Err(err);
            }
        };
        between_reads().await;
        let summary =
            match crate::scorers::quality_score_summary_filtered_sql(snap.conn(), filter).await {
                Ok(s) => s,
                Err(err) => {
                    snap.rollback().await;
                    return Err(err);
                }
            };
        snap.rollback().await;
        Ok((scores, summary))
    }

    /// Reads per-phase verification durations and skipped-phase rows inside a read-only snapshot.
    pub async fn list_phase_telemetry(
        &self,
        target_id: Option<&str>,
        run_id: Option<&str>,
        pr_number: Option<u64>,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::PhaseTelemetryRecord>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .list_phase_telemetry(snap.conn(), target_id, run_id, pr_number, limit)
            .await;
        snap.rollback().await;
        res
    }

    /// Summarizes per-phase verification durations and skipped phases inside a read-only snapshot.
    pub async fn summarize_phase_telemetry(
        &self,
        target_id: Option<&str>,
    ) -> Result<order_up_core::land_queue::PhaseTelemetrySummary> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .summarize_phase_telemetry(snap.conn(), target_id)
            .await;
        snap.rollback().await;
        res
    }

    /// Reads structured work lessons inside a read-only SQLite snapshot.
    pub async fn list_work_lessons(
        &self,
        target_id: Option<&str>,
        unconsolidated_only: bool,
        limit: i64,
    ) -> Result<Vec<WorkLesson>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .list_work_lessons(snap.conn(), target_id, unconsolidated_only, limit)
            .await;
        snap.rollback().await;
        res
    }

    /// Eligible examples for rule promotion, including already consolidated evidence.
    pub async fn promotion_lessons(
        &self,
        target_id: Option<&str>,
        now: OffsetDateTime,
    ) -> Result<Vec<WorkLesson>> {
        let mut snap = self.acquire_snapshot().await?;
        let result = self
            .store
            .reusable_work_lessons(snap.conn(), target_id, 500, now, false, None)
            .await;
        snap.rollback().await;
        result
    }

    /// Summarizes structured work lessons inside a read-only SQLite snapshot.
    pub async fn summarize_work_lessons(
        &self,
        target_id: Option<&str>,
        unconsolidated_only: bool,
    ) -> Result<WorkLessonSummary> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .summarize_work_lessons(snap.conn(), target_id, unconsolidated_only)
            .await;
        snap.rollback().await;
        res
    }

    pub async fn session_usage_by_id(
        &self,
        id: &str,
    ) -> Result<Option<order_up_core::usage::SessionUsageRecord>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self.store.session_usage_by_id(snap.conn(), id).await;
        snap.rollback().await;
        res
    }

    /// Reads per-session token usage rows inside a read-only SQLite snapshot.
    pub async fn list_session_usage(
        &self,
        run_id: Option<&str>,
        attempt: Option<i64>,
        target_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<order_up_core::usage::SessionUsageRecord>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .list_session_usage(snap.conn(), run_id, attempt, target_id, limit)
            .await;
        snap.rollback().await;
        res
    }

    /// Summarizes per-session token usage & efficiency telemetry inside a read-only SQLite snapshot.
    pub async fn summarize_session_usage(
        &self,
        target_id: Option<&str>,
    ) -> Result<order_up_core::usage::SessionUsageSummary> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .summarize_session_usage(snap.conn(), target_id)
            .await;
        snap.rollback().await;
        res
    }

    /// Reads normalized attempt events for `run_id` inside a read-only SQLite snapshot.
    pub async fn list_attempt_events(
        &self,
        run_id: &str,
        attempt: Option<i64>,
        limit: i64,
    ) -> Result<Vec<crate::harness::AttemptEventRow>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::harness::list_attempt_events(snap.conn(), run_id, attempt, limit).await;
        snap.rollback().await;
        res
    }

    /// Return loop and recovery evidence without displacing a row for inspection notes.
    pub async fn list_worker_evidence_events(
        &self,
        run_id: &str,
        attempt: Option<i64>,
        limit: i64,
    ) -> Result<Vec<crate::harness::AttemptEventRow>> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::harness::list_worker_evidence_events(snap.conn(), run_id, attempt, limit).await;
        snap.rollback().await;
        res
    }

    /// Summarizes recorded intra-attempt coder loop-guard events for Prometheus metrics.
    pub async fn summarize_loop_guard_events(
        &self,
    ) -> Result<crate::harness::LoopGuardMetricsSummary> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::harness::summarize_loop_guard_events(snap.conn()).await;
        snap.rollback().await;
        res
    }

    /// Reads recorded rounds of `kind` (e.g. `"recon"`, `"replan"`) for `run_id`.
    pub async fn rounds_for_run_kind(
        &self,
        run_id: &str,
        kind: &str,
    ) -> Result<Vec<crate::controller_store::RoundRow>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::harness::list_rounds_for_run_kind(snap.conn(), run_id, kind).await;
        snap.rollback().await;
        res
    }

    /// Reads the latest checkpoint row for `run_id` inside a read-only SQLite snapshot.
    pub async fn latest_run_checkpoint(
        &self,
        run_id: &str,
        max_attempt: Option<i64>,
    ) -> Result<Option<crate::harness::RunCheckpointRow>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::harness::latest_run_checkpoint(snap.conn(), run_id, max_attempt).await;
        snap.rollback().await;
        res
    }

    /// Reads checkpoint rows for `run_id` (newest first) inside a read-only SQLite snapshot.
    pub async fn list_run_checkpoints(
        &self,
        run_id: &str,
        limit: i64,
    ) -> Result<Vec<crate::harness::RunCheckpointRow>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::harness::list_run_checkpoints(snap.conn(), run_id, limit).await;
        snap.rollback().await;
        res
    }

    /// Reads the latest controller recovery event for `(run_id, attempt)` inside a
    /// read-only SQLite snapshot (immune to subsequent tool-event volume).
    pub async fn latest_attempt_recover_event(
        &self,
        run_id: &str,
        attempt: i64,
    ) -> Result<Option<crate::harness::AttemptEventRow>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::harness::latest_attempt_recover_event(snap.conn(), run_id, attempt).await;
        snap.rollback().await;
        res
    }

    /// Reads stage replay receipts for `(run_id, head, tree, stage_hash, phase)`.
    pub async fn list_verifier_stage_receipts(
        &self,
        run_id: &str,
        head: &str,
        tree: &str,
        stage_hash: &str,
        phase: &str,
    ) -> Result<Vec<crate::harness::VerifierStageReceiptRow>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::harness::list_verifier_stage_receipts(
            snap.conn(),
            run_id,
            head,
            tree,
            stage_hash,
            phase,
        )
        .await;
        snap.rollback().await;
        res
    }

    /// Reads both the usage summary and filtered session usage rows inside one consistent snapshot.
    pub async fn usage_report(
        &self,
        target_id: Option<&str>,
        limit: i64,
    ) -> Result<(
        order_up_core::usage::SessionUsageSummary,
        Vec<order_up_core::usage::SessionUsageRecord>,
    )> {
        let mut snap = self.acquire_snapshot().await?;
        let summary = self
            .store
            .summarize_session_usage(snap.conn(), target_id)
            .await;
        let sessions = match &summary {
            Ok(_) => {
                self.store
                    .list_session_usage(snap.conn(), None, None, target_id, limit)
                    .await
            }
            Err(_) => Ok(Vec::new()),
        };
        snap.rollback().await;
        Ok((summary?, sessions?))
    }

    /// Reads both the lesson summary and filtered lesson rows inside one consistent
    /// read-only SQLite snapshot so summary totals always match the returned rows.
    pub async fn lessons_report(
        &self,
        target_id: Option<&str>,
        unconsolidated_only: bool,
        limit: i64,
    ) -> Result<(WorkLessonSummary, Vec<WorkLesson>)> {
        let mut snap = self.acquire_snapshot().await?;
        let summary = self
            .store
            .summarize_work_lessons(snap.conn(), target_id, unconsolidated_only)
            .await;
        let lessons = match &summary {
            Ok(_) => {
                self.store
                    .list_work_lessons(snap.conn(), target_id, unconsolidated_only, limit)
                    .await
            }
            Err(_) => Ok(Vec::new()),
        };
        snap.rollback().await;
        Ok((summary?, lessons?))
    }

    /// Reads persisted hit telemetry for base-branch `[[review_checks]]` rules.
    pub async fn list_review_check_hits(
        &self,
        target_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<crate::review_checks::ReviewCheckHitRow>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::review_checks::list_hits(snap.conn(), target_id, limit).await;
        snap.rollback().await;
        res
    }

    /// Reads recent coder friction complaints and their corroborated clusters inside
    /// one consistent read-only SQLite snapshot. Clusters are aggregated over up to 500
    /// recent matching complaints while `complaints` is capped to `limit`.
    pub async fn coder_friction_report(
        &self,
        target_id: Option<&str>,
        unconsolidated_only: bool,
        limit: i64,
    ) -> Result<(
        Vec<crate::coder_friction::FrictionClusterSummary>,
        Vec<crate::coder_friction::CoderFrictionRow>,
    )> {
        let mut snap = self.acquire_snapshot().await?;
        let window_rows = crate::coder_friction::list_complaints(
            snap.conn(),
            target_id,
            unconsolidated_only,
            500,
        )
        .await;
        snap.rollback().await;
        let mut rows = window_rows?;
        let clusters = crate::coder_friction::summarize_clusters(&rows);
        let cap = limit.clamp(1, 500) as usize;
        rows.truncate(cap);
        Ok((clusters, rows))
    }

    /// Reads unconsolidated work lessons (ordered explicitness-first in SQL) and
    /// their summary inside one consistent read-only SQLite snapshot and renders
    /// a structured, bounded consolidation brief.
    pub async fn build_consolidation_brief(
        &self,
        target_id: Option<&str>,
        limit: i64,
    ) -> Result<ConsolidationBrief> {
        self.consolidation_brief_at(target_id, limit, OffsetDateTime::now_utc())
            .await
    }

    /// Keep the owner clock consistent across selection and aggregation.
    pub async fn consolidation_brief_at(
        &self,
        target_id: Option<&str>,
        limit: i64,
        now: OffsetDateTime,
    ) -> Result<ConsolidationBrief> {
        self.area_consolidation_brief_at(target_id, None, limit, now)
            .await
    }

    /// Apply the same optional area to the candidate pool, totals and repeated rules.
    pub async fn area_consolidation_brief_at(
        &self,
        target_id: Option<&str>,
        area: Option<&str>,
        limit: i64,
        now: OffsetDateTime,
    ) -> Result<ConsolidationBrief> {
        if area
            .is_some_and(|a| a.trim().is_empty() || target_id.is_none_or(|t| t.trim().is_empty()))
        {
            return Err(order_up_core::OrderUpError::InvalidInput(
                "An area filter requires a target and a nonempty area.".to_owned(),
            ));
        }
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .consolidation_brief_at(snap.conn(), target_id, limit, now, area)
            .await;
        snap.rollback().await;
        res
    }

    /// Lists persisted eval/benchmark runs inside a read-only SQLite snapshot.
    pub async fn list_eval_runs(
        &self,
        kind: Option<EvalKind>,
        limit: i64,
    ) -> Result<(EvalRunSummary, Vec<EvalRunRecord>)> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::evals::list_eval_runs(snap.conn(), kind, limit).await;
        snap.rollback().await;
        res
    }

    /// Fetches one persisted eval/benchmark run together with its trial rows.
    pub async fn eval_run_detail(&self, id: &str) -> Result<Option<EvalRunDetail>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::evals::eval_run_detail(snap.conn(), id).await;
        snap.rollback().await;
        res
    }

    /// Computes live per-model coding/review/advisor/recon stats and latest persisted
    /// eval/benchmark scores inside one read-only SQLite snapshot.
    pub async fn model_performance_from_db(
        &self,
        window_days: i64,
        now: OffsetDateTime,
    ) -> Result<DbModelPerformance> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::evals::model_performance_from_db(snap.conn(), window_days, now).await;
        snap.rollback().await;
        res
    }

    /// Fleet-adapted Verified Autonomy scorecard over terminal runs within `window_days`.
    pub async fn verified_autonomy(
        &self,
        target_repos: &std::collections::BTreeMap<String, String>,
        window_days: i64,
        target_filter: Option<&str>,
        now: OffsetDateTime,
    ) -> Result<order_up_core::autonomy::VerifiedAutonomyReport> {
        self.verified_autonomy_filtered(target_repos, window_days, target_filter, None, now)
            .await
    }

    /// Fleet-adapted Verified Autonomy scorecard with fail-closed `allowed_repos` grants.
    pub async fn verified_autonomy_filtered(
        &self,
        target_repos: &std::collections::BTreeMap<String, String>,
        window_days: i64,
        target_filter: Option<&str>,
        allowed_repos: Option<&std::collections::BTreeSet<String>>,
        now: OffsetDateTime,
    ) -> Result<order_up_core::autonomy::VerifiedAutonomyReport> {
        self.verified_autonomy_scoped(
            target_repos,
            window_days,
            target_filter,
            allowed_repos,
            None,
            now,
        )
        .await
    }

    pub async fn verified_autonomy_scoped(
        &self,
        target_repos: &std::collections::BTreeMap<String, String>,
        window_days: i64,
        target_filter: Option<&str>,
        allowed_repos: Option<&std::collections::BTreeSet<String>>,
        allowed_score_identities: Option<&std::collections::BTreeSet<(String, String)>>,
        now: OffsetDateTime,
    ) -> Result<order_up_core::autonomy::VerifiedAutonomyReport> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::autonomy::verified_autonomy_from_db_scoped(
            snap.conn(),
            target_repos,
            window_days,
            target_filter,
            allowed_repos,
            allowed_score_identities,
            now,
        )
        .await;
        snap.rollback().await;
        res
    }

    /// Fast bounded SQLite-only runs snapshot (active first, then newest recent runs)
    /// with coder/reviewer/advisor/recon attribution and lesson counts.
    pub async fn recent_runs_fast(
        &self,
        limit: i64,
        stage_filter: Option<&str>,
        now: OffsetDateTime,
    ) -> Result<FastRunsResponse> {
        self.recent_runs_with_limits(limit, stage_filter, now, Limits::default())
            .await
    }

    pub async fn recent_runs_with_limits(
        &self,
        limit: i64,
        stage_filter: Option<&str>,
        now: OffsetDateTime,
        limits: Limits,
    ) -> Result<FastRunsResponse> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::evals::recent_runs_fast(snap.conn(), limit, stage_filter, now, limits).await;
        snap.rollback().await;
        res
    }

    /// Fast SQLite-only schedule, builder-watcher, and `skill-consolidate` snapshot.
    pub async fn schedule_snapshot_fast(
        &self,
        now: OffsetDateTime,
    ) -> Result<ScheduleSnapshotResponse> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::evals::schedule_snapshot_fast(snap.conn(), now).await;
        snap.rollback().await;
        res
    }

    /// Reads one parsed JSON setting from `settings` strictly read-only.
    pub async fn setting_json(&self, key: &str) -> Result<Option<serde_json::Value>> {
        let mut snap = self.acquire_snapshot().await?;
        let raw = self.store.setting_raw(snap.conn(), key).await;
        snap.rollback().await;
        match raw? {
            Some(s) => Ok(serde_json::from_str(&s).ok()),
            None => Ok(None),
        }
    }

    /// Reads all recorded runs matching a tracker issue reference (`identifier`).
    pub async fn runs_for_issue_ref(&self, issue_ref: &str) -> Result<Vec<RunRow>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store.runs_for_issue_ref(&mut conn, issue_ref).await
    }

    /// Looks up a committed durable receipt in `write_operation_receipts` strictly read-only.
    pub async fn durable_operation_receipt(&self, operation_id: Uuid) -> Result<Option<Receipt>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        let row = self
            .store
            .durable_receipt(&mut conn, &operation_id.to_string(), ORDER_SPLITS_QUEUE)
            .await?;
        row.map(|(state_str, error_code)| {
            let state = match state_str.as_str() {
                "succeeded" => DurableState::Succeeded,
                "rejected" => DurableState::Rejected,
                other => {
                    return Err(OrderUpError::InvalidData(format!(
                        "invalid durable receipt state: {other}"
                    )))
                }
            };
            Ok(Receipt {
                operation_id,
                state,
                error_code,
            })
        })
        .transpose()
    }

    /// Lists work orders, optionally filtered by state (`open`, `done`, `cancelled`).
    pub async fn list_orders(&self, state: Option<OrderState>) -> Result<Vec<OrderSummary>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self.store.list_orders(snap.conn(), state).await;
        snap.rollback().await;
        res
    }

    /// Reads one work order record by ID, if it exists.
    pub async fn order(&self, order_id: &str) -> Result<Option<OrderRecord>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store.order(&mut conn, order_id).await
    }

    /// Reads recorded split receipts (`order_splits`) for one work order.
    pub async fn order_splits(&self, order_id: &str) -> Result<Vec<SplitReceiptRow>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store.order_splits(&mut conn, order_id).await
    }

    /// Checks whether at least one kind version exists with `name`.
    pub async fn has_usable_kind(&self, name: &str) -> Result<bool> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store.has_kind(&mut conn, name).await
    }

    /// Derives one work order's status (`stations.py::derive`), inside a single snapshot.
    pub async fn order_status(
        &self,
        order_id: &str,
        live_environments: &[String],
    ) -> Result<OrderStatus> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .derive_status_in_snapshot(snap.conn(), order_id, live_environments)
            .await
            .map(|(status, _, _)| status);
        snap.rollback().await;
        res
    }

    /// Complete work order detail view matching `order_desk.py::detail`.
    pub async fn order_detail(
        &self,
        lookup: OrderLookup,
        live_environments: &[String],
    ) -> Result<OrderDetail> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .order_detail_in_snapshot(snap.conn(), lookup, live_environments)
            .await;
        snap.rollback().await;
        res
    }

    /// Target-scoped discovery evidence. Excludes unreviewed coder disclosures.
    pub async fn reviewed_assumptions(
        &self,
        target_id: &str,
        run_id: &str,
    ) -> Result<Option<ReviewedAssumptions>> {
        let mut snap = self.acquire_snapshot().await?;
        let result = self
            .store
            .run_assumptions(snap.conn(), target_id, run_id)
            .await;
        snap.rollback().await;
        Ok(result?
            .map(|record| record.review)
            .filter(|review| !review.assumptions.is_empty()))
    }

    /// Complete read-only run detail (logbook, delivery events, verifier verdict, and linked order).
    pub async fn run_detail(
        &self,
        run_id: &str,
        live_environments: &[String],
    ) -> Result<Option<RunDetail>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = async {
            let Some(run) = self.store.run_by_id(snap.conn(), run_id).await? else {
                return Ok(None);
            };
            let run_ids = vec![run.id.clone()];
            let transitions = self
                .store
                .transitions_for_runs(snap.conn(), &run_ids)
                .await?;
            let delivery_events = self
                .store
                .delivery_events_for_runs(snap.conn(), &run_ids)
                .await?;
            let verdict = self
                .store
                .verification_verdict(snap.conn(), &run.id, run.effective_attempt())
                .await?;
            let shipped_environments = if run.identifier.is_empty() {
                Vec::new()
            } else {
                self.store
                    .shipped_environments_for_issue(snap.conn(), &run.identifier)
                    .await?
            };
            let order = if let Some(oid) = run.order_id.as_ref().filter(|s| !s.is_empty()) {
                self.order_detail_in_snapshot(
                    snap.conn(),
                    OrderLookup::OrderId(oid.clone()),
                    live_environments,
                )
                .await
                .ok()
            } else {
                None
            };
            let assumptions = self
                .store
                .run_assumptions(snap.conn(), &run.target_id, &run.id)
                .await?;
            Ok(Some(RunDetail {
                reconciliation_issue: crate::needs_you::lookup_issue(snap.conn(), &run).await?,
                assumptions,
                run,
                transitions,
                delivery_events,
                verdict,
                shipped_environments,
                order,
            }))
        }
        .await;
        snap.rollback().await;
        res
    }

    /// Complete value-stream flow map matching `flow_map.py::flow`.
    pub async fn flow_map(
        &self,
        targets: &ProjectRegistry,
        limits: &Limits,
        now: OffsetDateTime,
        recent_days: i64,
        live_environments: &[String],
    ) -> Result<FlowMap> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .flow_map_in_snapshot(
                snap.conn(),
                targets,
                limits,
                now,
                recent_days,
                live_environments,
            )
            .await;
        snap.rollback().await;
        res
    }

    /// Classify stored work and pending questions in one consistent snapshot.
    pub async fn focused_workstreams(
        &self,
        now: time::OffsetDateTime,
    ) -> Result<(StoredBoard, order_up_core::workstreams::AttentionCounts)> {
        let mut snap = self.acquire_snapshot().await?;
        let saved = self
            .store
            .setting_json(snap.conn(), "order_up_board")
            .await?;
        // Older read replicas can have a stored board without worker questions.
        let questions = if crate::scorers::has_table(snap.conn(), "run_questions").await? {
            sqlx::query_as::<_, (String, i64)>(
                "SELECT run_id, attempt FROM run_questions WHERE status='pending'",
            )
            .fetch_all(snap.conn())
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?
        } else {
            Vec::new()
        };
        snap.rollback().await;
        let mut board = StoredBoard::from_setting(saved);
        let counts = board.focus(now, &questions.into_iter().collect());
        Ok((board, counts))
    }

    /// Reads the controller-built workstreams board from `settings['order_up_board']`.
    pub async fn stored_workstreams_board(&self) -> Result<StoredBoard> {
        let mut snap = self.acquire_snapshot().await?;
        let saved = self.store.setting_json(snap.conn(), "order_up_board").await;
        snap.rollback().await;
        Ok(StoredBoard::from_setting(saved?))
    }

    /// Bind one local diagnostic to this sweep, only when CI has no planned work.
    pub async fn prepare_stall_inspection(
        &self,
        request: crate::RecordExpediterSweepRequest,
        runs: &[order_up_core::expediter::RunDriveInput],
        previous: &order_up_core::expediter::ExpediterState,
    ) -> Result<crate::RecordExpediterSweepRequest> {
        let mut snap = self.acquire_snapshot().await?;
        let result = crate::expediter::stall::prepare(snap.conn(), request, runs, previous).await;
        snap.rollback().await;
        result
    }

    /// Collects read-only SQLite inputs for one Workstream Expediter sweep.
    pub async fn collect_expediter_inputs(
        &self,
        registry: &order_up_core::config::ProjectRegistry,
    ) -> Result<crate::expediter::ExpediterSweepInputs> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::expediter::collect_expediter_inputs(snap.conn(), registry).await;
        snap.rollback().await;
        res
    }

    pub async fn external_feedback_ledger(
        &self,
        repository: &str,
        pr_number: u64,
    ) -> Result<order_up_core::external_feedback::ExternalFeedbackLedger> {
        let mut snap = self.acquire_snapshot().await?;
        let result =
            crate::pr_advance::read_feedback_ledger(snap.conn(), repository, pr_number).await;
        snap.rollback().await;
        result
    }

    /// Strictly reads `settings["execution_hold"]` from raw JSON text using the
    /// shared duplicate-key-rejecting decoder (fail-closed on active or corrupt).
    pub async fn read_execution_hold_strict(
        &self,
    ) -> Result<order_up_core::settings::ExecutionHoldState> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::expediter::read_execution_hold_strict(snap.conn()).await;
        snap.rollback().await;
        res
    }

    /// Strictly reads `settings["pr_watch_observations_tainted"]` inside a
    /// read-only snapshot, propagating SQLite read/decode errors so `watch_open_prs`
    /// can distinguish transient/unreadable storage failures from persisted `Global` taint.
    pub async fn pr_watch_taint_state(
        &self,
    ) -> Result<order_up_core::expediter::PrWatchTaintState> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::expediter::setting_raw_text(
            snap.conn(),
            order_up_core::expediter::PR_WATCH_OBSERVATIONS_TAINTED_KEY,
        )
        .await
        .map(|raw| order_up_core::expediter::parse_pr_watch_tainted_str(raw.as_deref()));
        snap.rollback().await;
        res
    }

    /// Reads `settings["workstream_expediter"]` strictly (rejecting duplicate keys)
    /// for `/api/v1/status` and Health diagnostics.
    pub async fn expediter_status_json(&self) -> Result<Option<serde_json::Value>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::expediter::read_expediter_status_json(snap.conn()).await;
        snap.rollback().await;
        res
    }

    /// Read the strict execution hold and aggregate telemetry from one snapshot
    /// so a status card cannot pair fresh counts with an earlier all-clear.
    pub async fn expediter_summary_with_hold(
        &self,
        now_unix: i64,
    ) -> Result<(
        order_up_core::settings::ExecutionHoldState,
        Option<order_up_core::expediter::ExpediterSummary>,
    )> {
        let mut snap = self.acquire_snapshot().await?;
        let res = async {
            let hold = crate::expediter::read_execution_hold_strict(snap.conn()).await?;
            let summary = crate::expediter::read_expediter_summary(snap.conn(), now_unix).await?;
            Ok((hold, summary))
        }
        .await;
        snap.rollback().await;
        res
    }

    /// Reads one consistent snapshot of cached PR CI observations, owner review
    /// feedback, taint, pending branch update, and pending questions for Active
    /// Expediter CI revision dispatch.
    pub async fn active_ci_pr_snapshot(
        &self,
        run_id: &str,
        attempt: i64,
    ) -> Result<crate::expediter::ActiveCiPrDbSnapshot> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::expediter::read_active_ci_pr_snapshot(snap.conn(), run_id, attempt).await;
        snap.rollback().await;
        res
    }

    /// Reads self-contained Fleet instance metadata from `settings['fleet_meta']`,
    /// falling back to `settings['target_repositories']` when only the target map exists.
    pub async fn fleet_meta(&self) -> Result<Option<FleetInstanceMeta>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = async {
            if let Some(raw) = self
                .store
                .setting_json(snap.conn(), FLEET_META_SETTING_KEY)
                .await?
            {
                let parsed: FleetInstanceMeta = serde_json::from_value(raw).map_err(|e| {
                    OrderUpError::InvalidData(format!("settings[{FLEET_META_SETTING_KEY}]: {e}"))
                })?;
                return Ok(Some(parsed));
            }
            if let Some(raw) = self
                .store
                .setting_json(snap.conn(), TARGET_REPOSITORIES_SETTING_KEY)
                .await?
            {
                let target_repositories: std::collections::BTreeMap<String, String> =
                    serde_json::from_value(raw).map_err(|e| {
                        OrderUpError::InvalidData(format!(
                            "settings[{TARGET_REPOSITORIES_SETTING_KEY}]: {e}"
                        ))
                    })?;
                return Ok(Some(FleetInstanceMeta {
                    schema_version: FLEET_SCHEMA_VERSION,
                    owner: None,
                    host_alias: None,
                    public_url: None,
                    target_repositories,
                    updated_at: None,
                }));
            }
            Ok(None)
        }
        .await;
        snap.rollback().await;
        res
    }

    pub async fn share_digest(
        &self,
        owner: &str,
        server: &str,
        before: Option<&(String, String)>,
    ) -> Result<crate::share_digest::DigestPage> {
        let mut snap = self.acquire_snapshot().await?;
        let result = crate::share_digest::load(snap.conn(), owner, server, None, before).await;
        snap.rollback().await;
        result
    }

    pub async fn paseo_decision_chats(&self) -> Result<Vec<PaseoDecisionChat>> {
        let mut snap = self.acquire_snapshot().await?;
        let saved = self
            .store
            .setting_json(snap.conn(), PASEO_DECISION_CHATS)
            .await;
        snap.rollback().await;
        saved?
            .map(serde_json::from_value)
            .transpose()
            .map(|chats| chats.unwrap_or_default())
            .map_err(|err| OrderUpError::InvalidData(err.to_string()))
    }

    /// Store-only history for one tracker issue ref (`workstreams.py::history`).
    pub async fn workstream_history(
        &self,
        issue_ref: &str,
        now: OffsetDateTime,
    ) -> Result<Option<WorkstreamHistory>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = async {
            let runs = self
                .store
                .runs_for_issue_ref(snap.conn(), issue_ref)
                .await?;
            if runs.is_empty() {
                return Ok(None);
            }
            let run_ids: Vec<String> = runs.iter().map(|r| r.id.clone()).collect();
            let transitions = self
                .store
                .transitions_for_runs(snap.conn(), &run_ids)
                .await?;
            let shipped = self
                .store
                .shipped_environments_for_issue(snap.conn(), issue_ref)
                .await?;
            let threads = self
                .store
                .agent_threads_for_issue(snap.conn(), issue_ref)
                .await?;
            Ok(build_workstream_history(
                issue_ref,
                &runs,
                &transitions,
                &shipped,
                &threads,
                now,
            ))
        }
        .await;
        snap.rollback().await;
        res
    }

    /// Latest run per tracker issue plus active coding/review agent sessions.
    pub async fn runs_overview(&self, now_unix: f64) -> Result<OrderRunsOverview> {
        let mut snap = self.acquire_snapshot().await?;
        let res = async {
            let workers = self.store.working_agents(snap.conn(), now_unix).await?;
            let latest = self.store.latest_run_per_issue(snap.conn()).await?;
            let mut active_count = 0usize;
            let mut needs_call_count = 0usize;
            let mut closed_count = 0usize;
            let mut runs = Vec::with_capacity(latest.len());
            for run in latest {
                let status = OrderRunsOverview::classify_stage(&run.stage);
                match status {
                    "active" => active_count += 1,
                    "needs_call" => needs_call_count += 1,
                    _ => closed_count += 1,
                }
                let worker = workers.get(&run.id).and_then(Clone::clone);
                runs.push(OrderRunSummary {
                    id: run.id,
                    identifier: run.identifier,
                    issue_id: run.issue_id,
                    title: run.title,
                    stage: run.stage,
                    status: status.to_owned(),
                    summary: run.summary,
                    updated: run.updated,
                    pr_url: run.pr_url,
                    worker,
                });
            }
            Ok(OrderRunsOverview {
                runs,
                active_count,
                needs_call_count,
                closed_count,
            })
        }
        .await;
        snap.rollback().await;
        res
    }

    /// Lookup a single run row by ID.
    pub async fn run_by_id(&self, run_id: &str) -> Result<Option<RunRow>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store.run_by_id(&mut conn, run_id).await
    }

    /// Return all recorded runs ordered newest-first.
    pub async fn all_runs(&self) -> Result<Vec<RunRow>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store.all_runs(&mut conn).await
    }

    /// Loads runs alongside creation-time `run_provenance` (`run_id -> (repository, forge_authority)`)
    /// ONLY for digest candidate runs (active/waiting or within `cutoff_iso`) from one
    /// consistent read-only SQLite snapshot so out-of-window provenance is never scanned.
    pub async fn all_runs_with_provenance_since(
        &self,
        cutoff_iso: &str,
    ) -> Result<(
        Vec<RunRow>,
        std::collections::BTreeMap<String, (String, String)>,
    )> {
        let mut snap = self.acquire_snapshot().await?;
        let runs = match self.store.all_runs(snap.conn()).await {
            Ok(r) => r,
            Err(e) => {
                snap.rollback().await;
                return Err(e);
            }
        };
        let prov =
            match crate::scorers::load_digest_run_provenance_sql(snap.conn(), cutoff_iso).await {
                Ok(p) => p,
                Err(e) => {
                    snap.rollback().await;
                    return Err(e);
                }
            };
        snap.rollback().await;
        Ok((runs, prov))
    }

    /// Return non-cancelled runs currently in any of `stages`.
    pub async fn active_runs_in_stages(&self, stages: &[&str]) -> Result<Vec<RunRow>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store.active_runs_in_stages(&mut conn, stages).await
    }

    /// Return all runs belonging to `issue_id`, ordered newest-first.
    pub async fn runs_for_issue(&self, issue_id: i64) -> Result<Vec<RunRow>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store.runs_for_issue(&mut conn, issue_id).await
    }

    /// Return all runs linked to the canonical GitHub PR `(repository, pr_number)`,
    /// ordered newest-first (`created DESC, rowid DESC`).
    pub async fn runs_for_canonical_pr(
        &self,
        repository: &str,
        pr_number: u64,
    ) -> Result<Vec<RunRow>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        self.store
            .runs_for_canonical_pr(&mut conn, repository, pr_number)
            .await
    }

    /// Delivery ledger for a set of issue refs (`delivery_times.py::read_ledger`).
    pub async fn delivery_ledger(
        &self,
        issue_refs: &[String],
        extra_pr_urls: &[String],
    ) -> Result<DeliveryLedger> {
        let mut snap = self.acquire_snapshot().await?;
        let res = async {
            let runs = self
                .store
                .runs_for_issue_refs(snap.conn(), issue_refs)
                .await?;
            let run_ids: Vec<String> = runs.iter().map(|r| r.id.clone()).collect();
            let delivery_events = self
                .store
                .delivery_events_for_runs(snap.conn(), &run_ids)
                .await?;
            let run_transitions = self
                .store
                .transitions_for_runs(snap.conn(), &run_ids)
                .await?;
            let published_pr_times = self
                .store
                .published_pr_times_for_runs(snap.conn(), &run_ids)
                .await?;
            let delivery_deployments = self
                .store
                .delivery_deployments_for_runs(snap.conn(), &run_ids)
                .await?;
            let imports = self
                .store
                .imported_prs_for_refs(snap.conn(), issue_refs)
                .await?;

            let mut urls = BTreeSet::new();
            for raw in extra_pr_urls {
                if let Some(u) = canonical_pr_url(raw) {
                    urls.insert(u);
                }
            }
            for r in &runs {
                if let Some(ref raw) = r.pr_url {
                    if let Some(u) = canonical_pr_url(raw) {
                        urls.insert(u);
                    }
                }
            }
            for e in &delivery_events {
                if let Some(ref raw) = e.pr_url {
                    if let Some(u) = canonical_pr_url(raw) {
                        urls.insert(u);
                    }
                }
            }
            for p in &imports {
                if let Some(u) = canonical_pr_url(&p.url) {
                    urls.insert(u);
                }
            }
            let rollouts = self
                .store
                .scoped_rollouts(snap.conn(), &runs, &delivery_events, &urls)
                .await?;
            Ok(DeliveryLedger {
                runs,
                delivery_events,
                run_transitions,
                published_pr_times,
                delivery_deployments,
                imports,
                rollouts,
            })
        }
        .await;
        snap.rollback().await;
        res
    }

    // --- Internal snapshot helpers ---

    async fn load_run_facts(
        &self,
        conn: &mut SqliteConnection,
        run: &RunRow,
        live_environments: &[String],
    ) -> Result<RunFacts> {
        load_run_facts_with(&self.store, conn, run, live_environments).await
    }

    async fn derive_status_in_snapshot(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        live_environments: &[String],
    ) -> Result<(
        OrderStatus,
        order_up_core::model::OrderRecord,
        Vec<order_up_core::kinds::RouteEntry>,
    )> {
        derive_status_with(&self.store, conn, order_id, live_environments).await
    }

    async fn describe_offer_in_snapshot(
        &self,
        conn: &mut SqliteConnection,
        order: &order_up_core::model::OrderRecord,
        route: &[order_up_core::kinds::RouteEntry],
        status: &OrderStatus,
        live_environments: &[String],
    ) -> Result<(
        Option<order_up_core::offers::DescribedOffer>,
        Vec<order_up_core::model::OfferRow>,
    )> {
        let history = self.store.order_offers(conn, &order.id).await?;
        let open_offer = self.store.order_open_offer(conn, &order.id).await?;
        let Some(ref offer) = open_offer else {
            return Ok((None, history));
        };
        if order.state != OrderState::Open || offer.kind != order.kind {
            return Ok((None, history));
        }
        let target_kind = self
            .store
            .kind_version(conn, &order.kind, offer.to_version)
            .await?;
        let evidence = self.store.order_evidence(conn, &order.id).await?;
        let keys_used = self.store.keys_used(conn, &order.id).await?;
        let runs = self
            .store
            .order_implementation_runs(conn, &order.id)
            .await?;
        let earlier_len = runs.len().saturating_sub(1);
        let mut earlier_facts = Vec::with_capacity(earlier_len);
        for earlier_run in &runs[..earlier_len] {
            earlier_facts.push(
                self.load_run_facts(conn, earlier_run, live_environments)
                    .await?,
            );
        }
        let described = describe_open_offer(DescribeOfferInput {
            order,
            route,
            status,
            open_offer: Some(offer),
            target_kind_version: target_kind.as_ref(),
            evidence: &evidence,
            keys_used: &keys_used,
            earlier_facts: &earlier_facts,
        });
        Ok((described, history))
    }

    async fn order_detail_in_snapshot(
        &self,
        conn: &mut SqliteConnection,
        lookup: OrderLookup,
        live_environments: &[String],
    ) -> Result<OrderDetail> {
        let order_id = match lookup {
            OrderLookup::OrderId(id) => id,
            OrderLookup::RunId(run_id) => self
                .store
                .order_id_of_run(conn, &run_id)
                .await?
                .ok_or_else(|| OrderUpError::NotFound("This run has no work order.".to_owned()))?,
        };
        let (status, order, route) = self
            .derive_status_in_snapshot(conn, &order_id, live_environments)
            .await?;
        let amendments = self.store.order_amendments(conn, &order_id).await?;
        let (offer, offer_history) = self
            .describe_offer_in_snapshot(conn, &order, &route, &status, live_environments)
            .await?;
        let first_route = self
            .store
            .order_route(conn, &order_id, 1)
            .await?
            .unwrap_or_default();
        let station_names = self.store.station_names(conn, &order_id).await?;
        let kinds_now = self.store.newest_kind_choices(conn).await?;
        let receipts = self.store.order_splits(conn, &order_id).await?;
        let waiting_split = OrderUpReadStore::waiting_split_from(&receipts);

        Ok(build_order_detail(OrderDetailInput {
            order,
            status,
            first_route,
            amendments,
            offer,
            offer_history,
            station_names,
            kinds_now,
            receipts,
            waiting_split,
        }))
    }

    async fn order_marks_in_snapshot(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        live_environments: &[String],
    ) -> Option<OrderMarks> {
        match self
            .derive_status_in_snapshot(conn, order_id, live_environments)
            .await
        {
            Ok((status, order, route)) => {
                let amendments = match self.store.order_amendments(conn, order_id).await {
                    Ok(a) => a,
                    Err(e) => {
                        return Some(OrderMarks::unknown_fault(
                            Some(order.kind),
                            Some(order.kind_version),
                            e.to_string(),
                        ))
                    }
                };
                let (offer, _) = match self
                    .describe_offer_in_snapshot(conn, &order, &route, &status, live_environments)
                    .await
                {
                    Ok(res) => res,
                    Err(e) => {
                        return Some(OrderMarks::unknown_fault(
                            Some(order.kind),
                            Some(order.kind_version),
                            e.to_string(),
                        ))
                    }
                };
                Some(OrderMarks::from_derived(
                    status,
                    &amendments,
                    offer.as_ref(),
                ))
            }
            Err(OrderUpError::NotFound(_)) => None,
            Err(error) => {
                // Mirror flow_map.py::order_marks: keep kind/version if order row is readable.
                match self.store.order(conn, order_id).await {
                    Ok(None) => None,
                    Ok(Some(order)) => Some(OrderMarks::unknown_fault(
                        Some(order.kind),
                        Some(order.kind_version),
                        error.to_string(),
                    )),
                    Err(_) => Some(OrderMarks::unknown_fault(None, None, error.to_string())),
                }
            }
        }
    }

    async fn flow_map_in_snapshot(
        &self,
        conn: &mut SqliteConnection,
        targets: &ProjectRegistry,
        limits: &Limits,
        now: OffsetDateTime,
        recent_days: i64,
        live_environments: &[String],
    ) -> Result<FlowMap> {
        let runs = self.store.all_runs(conn).await?;
        let steps_by_run = self.store.recorded_steps_for_runs(conn, &runs).await?;
        let (verdicts, extended_verdicts) = self.store.all_verifier_verdicts(conn).await?;
        let deployments_by_pr = self.store.all_deployments_by_pr(conn).await?;
        let latest_events = self.store.latest_events_all(conn).await?;
        let open_order_ids = self.store.open_order_ids(conn).await?;
        let newest_kinds = self.store.all_newest_kinds(conn).await?;

        let mut order_marks = HashMap::new();
        for run in &runs {
            if let Some(oid) = run.order_id.as_ref().filter(|s| !s.is_empty()) {
                if !order_marks.contains_key(oid) {
                    let marks = self
                        .order_marks_in_snapshot(conn, oid, live_environments)
                        .await;
                    order_marks.insert(oid.clone(), marks);
                }
            }
        }

        let mut catalogs = HashMap::new();
        for key in targets.targets.keys() {
            let raw = self
                .store
                .setting_raw(conn, &format!("stage_catalog:{key}"))
                .await?;
            catalogs.insert(key.clone(), TargetCatalog::from_raw_json(raw.as_deref()));
        }

        let today = now
            .to_offset(UtcOffset::UTC)
            .format(ISO_DAY_FORMAT)
            .expect("ISO date formatting never fails");
        let coding = self.store.count_runs_in_stage(conn, "coding").await?;
        let cleanup = self.store.count_pending_coder_cleanup(conn).await?;
        let checking = self.store.checking_runs(conn).await?;
        let waiting = self
            .store
            .count_runs_in_stage(conn, "verification_queued")
            .await?;
        let open_prs = self.store.count_open_prs(conn).await?;
        let starts_today = self.store.count_starts_on_day(conn, &today).await?;
        let hold_val = self
            .store
            .setting_typed(conn, &order_up_core::settings::EXECUTION_HOLD)
            .await?;
        let hold = hold_val
            .as_ref()
            .and_then(|h| h.active_reason().map(str::to_owned));

        let shared = SharedCapacity {
            coding: CodingCapacity {
                running: coding,
                cleanup,
                limit: limits.max_coding_sessions,
            },
            builder: BuilderCapacity {
                checking,
                waiting,
                limit: 1,
            },
            prs: PrCapacity {
                open: open_prs,
                limit: limits.open_pr_cap().unwrap_or(Limits::UNLIMITED),
            },
            starts: StartsCapacity {
                today: starts_today,
                limit: limits.daily_start_cap().unwrap_or(Limits::UNLIMITED),
                day: today,
            },
            hold,
        };

        Ok(build_flow_map(FlowMapInput {
            targets: targets.clone(),
            budgets: crate::controller_store::retry_budgets(&mut *conn, *limits).await?,
            now,
            recent_days,
            runs,
            steps_by_run,
            verdicts,
            extended_verdicts,
            deployments_by_pr,
            latest_events,
            open_order_ids,
            order_marks,
            newest_kinds,
            catalogs,
            shared,
        }))
    }

    pub async fn paseo_binding_for_run(
        &self,
        run_id: &str,
    ) -> Result<Option<crate::paseo_threads::RunPaseoBinding>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::paseo_threads::binding_for_run(snap.conn(), run_id).await;
        snap.rollback().await;
        res
    }

    pub async fn list_provider_connections(
        &self,
    ) -> Result<Vec<crate::provider_onboarding::StoredProviderConnection>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::provider_onboarding::list_provider_connections(snap.conn()).await;
        snap.rollback().await;
        res
    }

    pub async fn get_provider_connection(
        &self,
        provider_id: order_up_core::provider_onboarding::ProviderInstanceId,
    ) -> Result<Option<crate::provider_onboarding::StoredProviderConnection>> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::provider_onboarding::get_provider_connection(snap.conn(), &provider_id).await;
        snap.rollback().await;
        res
    }

    pub async fn get_onboarding_session_for_operator(
        &self,
        session_id: String,
        operator: String,
        now_unix: i64,
    ) -> Result<crate::provider_onboarding::OnboardingSessionLookup> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::provider_onboarding::get_onboarding_session_for_operator(
            snap.conn(),
            &session_id,
            &operator,
            now_unix,
        )
        .await;
        snap.rollback().await;
        res
    }

    pub async fn paseo_binding_by_submission(
        &self,
        owner: &str,
        paseo_server_id: &str,
        conversation_agent_id: &str,
        submission_id: &str,
    ) -> Result<Option<crate::paseo_threads::RunPaseoBinding>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::paseo_threads::lookup_binding_by_submission(
            snap.conn(),
            owner,
            paseo_server_id,
            conversation_agent_id,
            submission_id,
        )
        .await;
        snap.rollback().await;
        res
    }

    pub async fn paseo_bindings_for_server(
        &self,
        paseo_server_id: Option<&str>,
        conversation_agent_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<crate::paseo_threads::RunPaseoBinding>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::paseo_threads::bindings_for_server(
            snap.conn(),
            paseo_server_id,
            conversation_agent_id,
            limit,
        )
        .await;
        snap.rollback().await;
        res
    }

    pub async fn run_thread_snapshot(
        &self,
        run_id: &str,
        after_seq: i64,
    ) -> Result<Option<crate::paseo_threads::RunThreadSnapshot>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::paseo_threads::run_thread_snapshot(
            snap.conn(),
            run_id,
            after_seq,
            self.attempt_ceiling,
        )
        .await;
        snap.rollback().await;
        res
    }

    pub async fn run_runtime_trace(
        &self,
        run_id: &str,
    ) -> Result<Option<crate::paseo_threads::RunRuntimeTraceRecord>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::paseo_threads::latest_run_runtime_trace(snap.conn(), run_id).await;
        snap.rollback().await;
        res
    }

    pub async fn run_visual_artifacts(
        &self,
        run_id: &str,
    ) -> Result<Vec<order_up_core::visual_qa::BrowserVisualArtifactRef>> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::visual_artifacts::list_browser_visual_artifacts_for_run(snap.conn(), run_id)
                .await;
        snap.rollback().await;
        res
    }

    pub async fn run_visual_artifacts_with_bytes(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::visual_artifacts::StoredVisualArtifact>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::visual_artifacts::list_browser_visual_artifacts_with_bytes_for_run(
            snap.conn(),
            run_id,
        )
        .await;
        snap.rollback().await;
        res
    }

    pub async fn run_visual_artifact(
        &self,
        run_id: &str,
        artifact_id: &str,
    ) -> Result<Option<crate::visual_artifacts::StoredVisualArtifact>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::visual_artifacts::get_browser_visual_artifact_for_run(
            snap.conn(),
            run_id,
            artifact_id,
        )
        .await;
        snap.rollback().await;
        res
    }

    pub async fn run_thread_snapshots_for_server(
        &self,
        paseo_server_id: Option<&str>,
        conversation_agent_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<crate::paseo_threads::RunThreadSnapshot>> {
        self.thread_snapshots(
            paseo_server_id,
            conversation_agent_id,
            limit,
            crate::paseo_threads::ThreadView::Detail(0),
        )
        .await
    }

    pub async fn run_thread_delivery_for_server(
        &self,
        paseo_server_id: Option<&str>,
        conversation_agent_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<crate::paseo_threads::RunThreadSnapshot>> {
        self.thread_snapshots(
            paseo_server_id,
            conversation_agent_id,
            limit.min(100),
            crate::paseo_threads::ThreadView::Delivery,
        )
        .await
    }

    async fn thread_snapshots(
        &self,
        paseo_server_id: Option<&str>,
        conversation_agent_id: Option<&str>,
        limit: i64,
        view: crate::paseo_threads::ThreadView,
    ) -> Result<Vec<crate::paseo_threads::RunThreadSnapshot>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = async {
            let bindings = crate::paseo_threads::bindings_for_server(
                snap.conn(),
                paseo_server_id,
                conversation_agent_id,
                limit,
            )
            .await?;
            let mut out = Vec::with_capacity(bindings.len());
            for b in bindings {
                if let Some(item) = crate::paseo_threads::snapshot_for_view(
                    snap.conn(),
                    &b.run_id,
                    view,
                    self.attempt_ceiling,
                )
                .await?
                {
                    out.push(item);
                }
            }
            Ok(out)
        }
        .await;
        snap.rollback().await;
        res
    }

    pub async fn run_worker_sessions(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::paseo_threads::RunWorkerSession>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::paseo_threads::worker_sessions_for_run(snap.conn(), run_id).await;
        snap.rollback().await;
        res
    }

    pub async fn worker_session_belongs_to_run(
        &self,
        run_id: &str,
        agent_id: &str,
    ) -> Result<bool> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::paseo_threads::worker_session_belongs_to_run(snap.conn(), run_id, agent_id)
                .await;
        snap.rollback().await;
        res
    }

    /// Read the newest run and its current owner question in one snapshot.
    pub async fn pending_decision_question(
        &self,
        issue_id: i64,
        identifier: &str,
    ) -> Result<Option<crate::paseo_threads::RunQuestion>> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::paseo_threads::pending_decision_question(snap.conn(), issue_id, identifier)
                .await;
        snap.rollback().await;
        res
    }

    pub async fn run_questions(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::paseo_threads::RunQuestion>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::paseo_threads::questions_for_run(snap.conn(), run_id).await;
        snap.rollback().await;
        res
    }

    pub async fn answered_run_questions(
        &self,
        run_id: &str,
    ) -> Result<Vec<crate::paseo_threads::RunQuestion>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::paseo_threads::answered_questions_for_run(snap.conn(), run_id).await;
        snap.rollback().await;
        res
    }

    pub async fn run_had_human_intervention(
        &self,
        run_id: &str,
        order_id: Option<&str>,
    ) -> Result<bool> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .run_had_human_intervention(snap.conn(), run_id, order_id)
            .await;
        snap.rollback().await;
        res
    }

    pub async fn count_recent_land_merges(
        &self,
        repository: &str,
        since: OffsetDateTime,
    ) -> Result<usize> {
        let mut snap = self.acquire_snapshot().await?;
        let res = self
            .store
            .count_recent_land_merges(snap.conn(), repository, since)
            .await;
        snap.rollback().await;
        res
    }

    /// Reads sanitized workflow proposal metadata ONLY (observer role; never returns patch bytes).
    pub async fn get_workflow_proposal_metadata(
        &self,
        proposal_id: &str,
    ) -> Result<Option<order_up_core::workflow_proposals::WorkflowProposalRecord>> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::workflow_proposals::get_workflow_proposal_metadata(snap.conn(), proposal_id)
                .await;
        snap.rollback().await;
        res
    }

    /// Reads the restricted workflow proposal bundle including private patch bytes and
    /// original signed event JSON (verifier and trusted publisher roles only).
    pub async fn get_workflow_proposal_restricted(
        &self,
        proposal_id: &str,
    ) -> Result<Option<crate::workflow_proposals::RestrictedWorkflowProposalBundle>> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::workflow_proposals::get_workflow_proposal_restricted(snap.conn(), proposal_id)
                .await;
        snap.rollback().await;
        res
    }

    /// Reads the trusted controller workflow proposal assignment for `(run_id, attempt)`.
    pub async fn get_workflow_proposal_assignment(
        &self,
        run_id: &str,
        attempt: &str,
    ) -> Result<Option<order_up_core::workflow_proposals::WorkflowProposalAssignment>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::workflow_proposals::get_workflow_proposal_assignment(
            snap.conn(),
            run_id,
            attempt,
        )
        .await;
        snap.rollback().await;
        res
    }

    /// Reads the explicit owner-scoped workflow proposal authorization for `(run_id, attempt)`.
    pub async fn get_workflow_proposal_scope(
        &self,
        run_id: &str,
        attempt: &str,
    ) -> Result<Option<order_up_core::workflow_proposals::WorkflowProposalScope>> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::workflow_proposals::get_workflow_proposal_scope(snap.conn(), run_id, attempt)
                .await;
        snap.rollback().await;
        res
    }

    /// Reads the persisted pending workflow proposal delivery for `(run_id, attempt)`.
    pub async fn get_pending_workflow_proposal_delivery(
        &self,
        run_id: &str,
        attempt: &str,
    ) -> Result<Option<order_up_core::workflow_proposals::PendingWorkflowProposalDelivery>> {
        let mut snap = self.acquire_snapshot().await?;
        let res = crate::workflow_proposals::get_pending_workflow_proposal_delivery(
            snap.conn(),
            run_id,
            attempt,
        )
        .await;
        snap.rollback().await;
        res
    }

    /// Lists chronological audit entries for one workflow proposal (observer role).
    pub async fn list_workflow_proposal_audit(
        &self,
        proposal_id: &str,
    ) -> Result<Vec<order_up_core::workflow_proposals::WorkflowProposalAuditEntry>> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::workflow_proposals::list_workflow_proposal_audit(snap.conn(), proposal_id).await;
        snap.rollback().await;
        res
    }

    /// Returns true if a run ID or PR URL belongs to a workflow proposal.
    pub async fn is_workflow_proposal_pr_or_run(
        &self,
        run_id: Option<&str>,
        pr_url: Option<&str>,
    ) -> Result<bool> {
        let mut snap = self.acquire_snapshot().await?;
        let res =
            crate::workflow_proposals::is_workflow_proposal_pr_or_run(snap.conn(), run_id, pr_url)
                .await;
        snap.rollback().await;
        res
    }
}

struct SnapshotGuard<'a> {
    tx: Transaction<'a, Sqlite>,
}

impl SnapshotGuard<'_> {
    fn conn(&mut self) -> &mut SqliteConnection {
        &mut self.tx
    }

    async fn rollback(self) {
        let _ = self.tx.rollback().await;
    }
}

pub(crate) async fn load_run_facts_with(
    store: &OrderUpReadStore,
    conn: &mut SqliteConnection,
    run: &RunRow,
    live_environments: &[String],
) -> Result<RunFacts> {
    let events = store
        .delivery_events_for_attempt(conn, &run.id, run.attempt)
        .await?;
    let transitions = store
        .transition_stages_for_attempt(conn, &run.id, run.attempt)
        .await?;
    let passes = store
        .round_passes(conn, &run.id, run.attempt, run.head.as_deref())
        .await?;
    let published = store
        .published_pr_exists(conn, &run.id, run.attempt)
        .await?;
    let verdict = store
        .verification_verdict(conn, &run.id, run.attempt)
        .await?;

    let reached_merged = is_finished_stage(&run.stage)
        || events.iter().any(|e| e.stage == "merged")
        || transitions.iter().any(|s| s == "merged");
    let deployments = store
        .deployments_for_run_facts(conn, run, reached_merged)
        .await?;

    Ok(RunFacts::from_rows(RunFactsInput {
        run: run.clone(),
        events,
        transition_stages: transitions,
        passes,
        published,
        verdict,
        deployments: &deployments,
        live_environments,
    }))
}

pub(crate) async fn derive_status_with(
    store: &OrderUpReadStore,
    conn: &mut SqliteConnection,
    order_id: &str,
    live_environments: &[String],
) -> Result<(
    OrderStatus,
    order_up_core::model::OrderRecord,
    Vec<order_up_core::kinds::RouteEntry>,
)> {
    let order = store
        .order(conn, order_id)
        .await?
        .ok_or_else(|| OrderUpError::NotFound("Order not found".to_owned()))?;
    let route = store
        .order_route(conn, order_id, order.route_rev)
        .await?
        .unwrap_or_default();
    let evidence = store.order_evidence(conn, order_id).await?;
    let runs = store.order_implementation_runs(conn, order_id).await?;
    let latest_facts = match runs.last() {
        Some(r) => Some(load_run_facts_with(store, conn, r, live_environments).await?),
        None => None,
    };
    let run_ids: Vec<String> = runs.iter().map(|r| r.id.clone()).collect();
    let all_run_events = store.delivery_events_for_runs(conn, &run_ids).await?;

    let input = OrderDerivationInput {
        order: order.clone(),
        route: route.clone(),
        evidence,
        runs,
        latest_facts,
        all_run_events,
    };
    let status = derive_order_status(&input);
    Ok((status, order, route))
}

pub(crate) async fn held_inputs_with(
    store: &OrderUpReadStore,
    conn: &mut SqliteConnection,
    order_id: &str,
    combined_routes: &[order_up_core::kinds::RouteEntry],
    live_environments: &[String],
) -> Result<std::collections::HashSet<String>> {
    let runs = store.order_implementation_runs(conn, order_id).await?;
    let earlier_len = runs.len().saturating_sub(1);
    let mut earlier_facts = Vec::with_capacity(earlier_len);
    for earlier_run in &runs[..earlier_len] {
        earlier_facts.push(load_run_facts_with(store, conn, earlier_run, live_environments).await?);
    }
    Ok(order_up_core::stations::held_outputs(
        &earlier_facts,
        combined_routes,
    ))
}

#[cfg(test)]
mod active_runs_tests {
    use super::*;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use sqlx::Connection;

    #[tokio::test]
    async fn active_runs_in_stages_filters_stages_and_excludes_cancelled() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("runs.sqlite3");
        let opts = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new().connect_with(opts).await.unwrap();
        crate::migrations::MIGRATOR.run(&pool).await.unwrap();

        let seed = [
            ("run-ready", "ready", 0),
            ("run-pr-open", "pr_open", 0),
            ("run-ready-cancelled", "ready", 1),
            ("run-done", "done", 0),
            ("run-coding", "coding", 0),
        ];
        for (idx, (id, stage, cancel)) in seed.into_iter().enumerate() {
            sqlx::query(
                "INSERT INTO runs \
                 (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, \
                  created, updated, summary, cancel, target_id, profile_hash, stage_id, stage_hash) \
                 VALUES (?, ?, ?, 'title', 'instr', 'fp', ?, 1, '2026-01-01T00:00:00Z', \
                  '2026-01-01T00:00:00Z', '', ?, 'order-up', 'ph', '', '')",
            )
            .bind(id)
            .bind((idx + 1) as i64)
            .bind(format!("LAB-{id}"))
            .bind(stage)
            .bind(cancel)
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        let rdb = OrderUpReadDb::open(&db_path).await.unwrap();
        let mut ids: Vec<String> = rdb
            .active_runs_in_stages(&["ready", "pr_open"])
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.id)
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["run-pr-open", "run-ready"]);
        assert!(rdb.active_runs_in_stages(&[]).await.unwrap().is_empty());
        rdb.close().await;
    }

    #[tokio::test]
    async fn canonical_pr_lookup_rechecks_spelling_and_preserves_stored_urls() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        crate::MIGRATOR.run(&mut conn).await.unwrap();
        let mixed = "https://github.com/Acme/Repo/pull/7/";
        let max = "https://github.com/acme/repo/pull/18446744073709551615";
        let dotted = "https://github.com/./../pull/7";
        for (id, url) in [
            ("mixed", mixed),
            ("max", max),
            ("dotted", dotted),
            // These survive the index's lower(rtrim(...)) comparison for PR 7.
            ("scheme", "HTTPS://github.com/acme/repo/pull/7"),
            ("host", "https://GitHub.com/acme/repo/pull/7"),
            ("route", "https://github.com/acme/repo/PULL/7"),
            ("slashes", "https://github.com/acme/repo/pull/7//"),
            ("http", "http://github.com/acme/repo/pull/7"),
            ("plural", "https://github.com/acme/repo/pulls/7"),
            ("leading-zero", "https://github.com/acme/repo/pull/07"),
            ("zero", "https://github.com/acme/repo/pull/0"),
            (
                "overflow",
                "https://github.com/acme/repo/pull/18446744073709551616",
            ),
            ("nested", "https://github.com/acme/team/repo/pull/7"),
        ] {
            sqlx::query(
                "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint,
                                   stage, created, updated, pr_url)
                 VALUES (?, 42, 'LAB-42', 'title', 'instr', 'fp', 'done',
                         '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', ?)",
            )
            .bind(id)
            .bind(url)
            .execute(&mut conn)
            .await
            .unwrap();
        }

        for (repo, number, expected) in [
            ("ACME/repo", 7, Some(mixed)),
            ("acme/repo", u64::MAX, Some(max)),
            ("./..", 7, Some(dotted)),
            ("acme/repo", 0, None),
            ("acme/team/repo", 7, None),
            ("acme/repo", 8, None),
            ("other/repo", 7, None),
        ] {
            let rows = OrderUpReadStore
                .runs_for_canonical_pr(&mut conn, repo, number)
                .await
                .unwrap();
            let urls: Vec<_> = rows
                .iter()
                .map(|row| row.pr_url.as_deref().unwrap())
                .collect();
            assert_eq!(urls, expected.as_slice(), "{repo}#{number}");
        }
    }

    #[tokio::test]
    async fn runs_for_issue_and_latest_run_id_for_pr_url_return_newest_first() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("runs.sqlite3");
        let opts = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new().connect_with(opts).await.unwrap();
        crate::migrations::MIGRATOR.run(&pool).await.unwrap();

        let seed = [
            (
                "run-old",
                42i64,
                "2026-01-01T00:00:00Z",
                Some("https://github.com/example/repo/pull/7"),
            ),
            (
                "run-new",
                42i64,
                "2026-01-02T00:00:00Z",
                Some("https://github.com/example/repo/pull/7"),
            ),
            (
                "run-new-tie",
                42i64,
                "2026-01-02T00:00:00Z",
                Some("https://github.com/example/repo/pull/7"),
            ),
            // Insert an older matching row LAST (highest rowid) so a `rowid DESC`-only
            // sort would wrongly put it first; `created DESC` must take precedence.
            (
                "run-oldest-inserted-last",
                42i64,
                "2025-12-31T00:00:00Z",
                Some("https://github.com/example/repo/pull/7"),
            ),
            (
                "run-other",
                99i64,
                "2026-01-03T00:00:00Z",
                Some("https://github.com/example/repo/pull/8"),
            ),
            // Mixed-case repository + trailing slash for the same canonical PR #7,
            // plus distinct PR #70 and distinct repository PR #7 that must be excluded.
            (
                "run-variant-case",
                43i64,
                "2026-01-04T00:00:00Z",
                Some("https://github.com/EXAMPLE/Repo/pull/7/"),
            ),
            (
                "run-other-num",
                44i64,
                "2026-01-05T00:00:00Z",
                Some("https://github.com/example/repo/pull/70"),
            ),
            (
                "run-other-repo",
                45i64,
                "2026-01-05T00:00:00Z",
                Some("https://github.com/other/repo/pull/7"),
            ),
        ];
        for (id, issue_id, created, pr_url) in seed {
            sqlx::query(
                "INSERT INTO runs \
                 (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, \
                  created, updated, summary, pr_url, cancel, target_id, profile_hash, stage_id, stage_hash) \
                 VALUES (?, ?, ?, 'title', 'instr', 'fp', 'done', 1, ?, ?, '', ?, 0, 'order-up', 'ph', '', '')",
            )
            .bind(id)
            .bind(issue_id)
            .bind(format!("LAB-{issue_id}"))
            .bind(created)
            .bind(created)
            .bind(pr_url)
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        let rdb = OrderUpReadDb::open(&db_path).await.unwrap();
        let issue_runs: Vec<String> = rdb
            .runs_for_issue(42)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.id)
            .collect();
        assert_eq!(
            issue_runs,
            vec![
                "run-new-tie",
                "run-new",
                "run-old",
                "run-oldest-inserted-last"
            ]
        );
        assert!(rdb.runs_for_issue(999).await.unwrap().is_empty());

        let canonical_ids: Vec<String> = rdb
            .runs_for_canonical_pr("Example/Repo", 7)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.id)
            .collect();
        assert_eq!(
            canonical_ids,
            vec![
                "run-variant-case",
                "run-new-tie",
                "run-new",
                "run-old",
                "run-oldest-inserted-last"
            ]
        );
        assert!(rdb
            .runs_for_canonical_pr("example/repo", 999)
            .await
            .unwrap()
            .is_empty());

        // Verify SQLite uses the dedicated lookup indexes in reverse order without
        // scanning `runs` or materializing a temp B-tree for `ORDER BY`.
        use sqlx::Row as _;
        let issue_details: Vec<String> = sqlx::query(
            "EXPLAIN QUERY PLAN SELECT * FROM runs WHERE issue_id = ? ORDER BY created DESC, rowid DESC",
        )
        .bind(42i64)
        .fetch_all(rdb.readers())
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get::<String, _>("detail"))
        .collect();
        let issue_joined = issue_details.join(" | ");
        assert!(
            issue_joined.contains("idx_runs_issue_created")
                && !issue_joined.contains("SCAN runs")
                && !issue_joined.contains("TEMP B-TREE"),
            "unexpected query plan for runs_for_issue: {issue_joined}"
        );

        let pr_details: Vec<String> = sqlx::query(
            "EXPLAIN QUERY PLAN SELECT * FROM runs WHERE lower(rtrim(pr_url, '/')) = ? AND pr_url IS NOT NULL ORDER BY created DESC, rowid DESC",
        )
        .bind("https://github.com/example/repo/pull/7")
        .fetch_all(rdb.readers())
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get::<String, _>("detail"))
        .collect();
        let pr_joined = pr_details.join(" | ");
        assert!(
            pr_joined.contains("idx_runs_canonical_pr_url_created")
                && !pr_joined.contains("SCAN runs")
                && !pr_joined.contains("TEMP B-TREE"),
            "unexpected query plan for runs_for_canonical_pr: {pr_joined}"
        );
        rdb.close().await;
    }

    #[tokio::test]
    async fn quality_scores_list_and_summary_share_one_sqlite_snapshot_across_concurrent_finalize()
    {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("runs.sqlite3");
        let (wdb, writer) = crate::OrderUpWriteDb::open(&db_path, 32, None)
            .await
            .unwrap();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

        let claimed = wdb
            .claim_quality_score_dispatch(crate::scorers::ClaimQualityScoreDispatchRequest {
                base: order_up_core::scorers::RecordQualityScoreRequest {
                    id: "qs-snap-1".to_owned(),
                    target_id: "alpha".to_owned(),
                    repository: "acme/alpha".to_owned(),
                    forge_authority: "github.com".to_owned(),
                    run_id: "run-snap-1".to_owned(),
                    attempt: 1,
                    role: "implement".to_owned(),
                    source_event: "terminal:merged".to_owned(),
                    scorer_id: "efficiency".to_owned(),
                    scorer_version: "v1".to_owned(),
                    status: order_up_core::scorers::QualityScoreStatus::Unavailable,
                    label: None,
                    score: None,
                    passing_score: 0.7,
                    passed: None,
                    reason: Some("dispatch_in_progress".to_owned()),
                    evidence_state: order_up_core::scorers::EvidenceState::Complete,
                    evidence_refs: vec![],
                    run_stage: "merged".to_owned(),
                    work_type: Some("implement".to_owned()),
                    coder_provider: None,
                    coder_model: None,
                    judge_provider: Some("codex".to_owned()),
                    judge_model: Some("gpt-5.4-mini".to_owned()),
                    prompt_version: Some("v1".to_owned()),
                    checkout_sha: None,
                    config_digest: None,
                    worker_revision: None,
                    judge_usage: order_up_core::scorers::JudgeUsage::default(),
                },
                max_runs_per_day: 10,
                max_spend_usd_per_day: Some(5.0),
                max_cost_per_turn_usd: 0.25,
                judge_run_uuid: Uuid::new_v4().to_string(),
                judge_session_id: Uuid::new_v4().to_string(),
                lease_owner: "sweep-snap".to_owned(),
                lease_ttl_secs: 120,
                schema_path: None,
            })
            .await
            .unwrap();
        assert!(matches!(
            claimed,
            crate::scorers::ClaimQualityScoreOutcome::Claimed { .. }
        ));

        let rdb = OrderUpReadDb::open(&db_path).await.unwrap();
        let filter = crate::scorers::ListQualityScoresFilter {
            target_id: Some("alpha".to_owned()),
            limit: 50,
            ..Default::default()
        };

        // Finalize the claimed row from `unavailable` -> `scored` RIGHT BETWEEN the list
        // read and the aggregate summary read on the shared snapshot.
        let wdb_for_hook = wdb.clone();
        let (scores_before, summary_before) = rdb
            .list_quality_scores_with_summary_with_hook(&filter, || async move {
                wdb_for_hook
                    .finalize_quality_score_dispatch(
                        crate::scorers::FinalizeQualityScoreDispatchRequest {
                            id: "qs-snap-1".to_owned(),
                            lease_owner: "sweep-snap".to_owned(),
                            status: order_up_core::scorers::QualityScoreStatus::Scored,
                            label: Some("good".to_owned()),
                            score: Some(0.75),
                            passing_score: 0.7,
                            passed: Some(true),
                            reason: Some("clean diff".to_owned()),
                            evidence_refs: vec![],
                            judge_usage: order_up_core::scorers::JudgeUsage::default(),
                            cleanup_pending: false,
                            cleanup_attempts: 0,
                            next_cleanup_at_delay_secs: None,
                        },
                    )
                    .await
                    .unwrap();
            })
            .await
            .unwrap();

        // Both list and summary MUST consistently reflect the pre-finalize snapshot.
        assert_eq!(scores_before.len(), 1);
        assert_eq!(
            scores_before[0].status,
            order_up_core::scorers::QualityScoreStatus::Unavailable
        );
        let sum_before = summary_before.expect("summary present");
        assert_eq!(sum_before.unavailable_count, 1);
        assert_eq!(sum_before.scored_count, 0);

        // Next snapshot consistently sees the finalized `scored` state in both list and summary.
        let (scores_after, summary_after) =
            rdb.list_quality_scores_with_summary(&filter).await.unwrap();
        assert_eq!(scores_after.len(), 1);
        assert_eq!(
            scores_after[0].status,
            order_up_core::scorers::QualityScoreStatus::Scored
        );
        let sum_after = summary_after.expect("summary present after commit");
        assert_eq!(sum_after.scored_count, 1);
        assert_eq!(sum_after.unavailable_count, 0);

        rdb.close().await;
        drop(wdb);
        shutdown.cancel();
        let _ = writer_handle.await;
    }

    #[tokio::test]
    async fn land_queue_effective_head_cas_guards_state_and_settings_atomically() {
        use crate::{
            EnqueueLandOutcome, EnqueueLandRequest, LandQueueHeadGuardOutcome,
            UpdateLandQueueStateRequest,
        };
        use order_up_core::land_queue::LandQueueState;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("land_cas.sqlite3");
        let (wdb, writer) = crate::OrderUpWriteDb::open(&db_path, 32, None)
            .await
            .unwrap();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

        let h0 = "a".repeat(40);
        let h1 = "b".repeat(40);
        let drifted_x = "f".repeat(40);

        let entry = match wdb
            .enqueue_land_pr(EnqueueLandRequest {
                repository: "acme/alpha".to_owned(),
                target_id: "alpha".to_owned(),
                pr_number: 101,
                pr_url: "https://github.com/acme/alpha/pull/101".to_owned(),
                branch: "order-up/skills-cas".to_owned(),
                base_branch: "main".to_owned(),
                queued_head: h0.clone(),
                patch_id: Some("patch-orig".to_owned()),
                run_id: Some("run-101".to_owned()),
                queued_by: "test".to_owned(),
                depends_on_pr: None,
            })
            .await
            .unwrap()
        {
            EnqueueLandOutcome::Queued(e) => e,
            EnqueueLandOutcome::AlreadyQueued(_) => panic!("expected fresh queue entry"),
        };

        // 1. Missing entry -> NotActive for both state CAS and setting CAS.
        assert_eq!(
            wdb.update_land_queue_state_if_effective_head(
                UpdateLandQueueStateRequest {
                    id: 999_999,
                    state: LandQueueState::Verifying,
                    rebased_head: Some(h0.clone()),
                    patch_id: None,
                    reason: None,
                    failing_checks: None,
                    batch_id: None,
                    failure_card: None,
                },
                h0.clone(),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::NotActive
        );
        assert_eq!(
            wdb.set_setting_if_land_queue_effective_head(
                999_999,
                h0.clone(),
                "cas_test:missing".to_owned(),
                serde_json::json!({"ok": true}),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::NotActive
        );
        assert!(wdb
            .setting_value("cas_test:missing")
            .await
            .unwrap()
            .is_none());

        // 2. NULL `rebased_head` matches `queued_head` (`h0`) via COALESCE(rebased_head, queued_head).
        assert_eq!(
            wdb.set_setting_if_land_queue_effective_head(
                entry.id,
                h0.clone(),
                "cas_test:binding".to_owned(),
                serde_json::json!({"head": h0}),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::Updated
        );
        assert_eq!(
            wdb.setting_value("cas_test:binding").await.unwrap(),
            Some(serde_json::json!({"head": h0}))
        );

        // Wrong expected head while `rebased_head` is NULL -> EffectiveHeadMismatch, row & setting untouched.
        assert_eq!(
            wdb.update_land_queue_state_if_effective_head(
                UpdateLandQueueStateRequest {
                    id: entry.id,
                    state: LandQueueState::WaitingChecks,
                    rebased_head: Some(h1.clone()),
                    patch_id: None,
                    reason: Some("should not apply".to_owned()),
                    failing_checks: None,
                    batch_id: None,
                    failure_card: None,
                },
                h1.clone(),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head: h0.clone(),
            }
        );
        let after_miss = wdb.get_land_queue_entry(entry.id).await.unwrap().unwrap();
        assert_eq!(after_miss.state, LandQueueState::Queued);
        assert_eq!(after_miss.rebased_head, None);

        // 3. Atomic source -> candidate transition (`h0 -> h1`) commits and preserves write-once patch_id.
        assert_eq!(
            wdb.update_land_queue_state_if_effective_head(
                UpdateLandQueueStateRequest {
                    id: entry.id,
                    state: LandQueueState::WaitingChecks,
                    rebased_head: Some(h1.clone()),
                    patch_id: Some("patch-overwrite-attempt".to_owned()),
                    reason: Some("published candidate".to_owned()),
                    failing_checks: None,
                    batch_id: None,
                    failure_card: None,
                },
                h0.clone(),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::Updated
        );
        let after_publish = wdb.get_land_queue_entry(entry.id).await.unwrap().unwrap();
        assert_eq!(after_publish.state, LandQueueState::WaitingChecks);
        assert_eq!(after_publish.rebased_head.as_deref(), Some(h1.as_str()));
        assert_eq!(after_publish.patch_id.as_deref(), Some("patch-orig"));

        // Stale `h0` is now rejected; `h1` is accepted.
        assert_eq!(
            wdb.set_setting_if_land_queue_effective_head(
                entry.id,
                h0.clone(),
                "cas_test:stale".to_owned(),
                serde_json::json!({"stale": true}),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head: h1.clone(),
            }
        );
        assert!(wdb.setting_value("cas_test:stale").await.unwrap().is_none());

        // 4. Simulate concurrent drift to `drifted_x`: CAS expecting `h1` must refuse, preserve `X`,
        // and refuse to write/overwrite settings.
        assert!(wdb
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::WaitingChecks,
                rebased_head: Some(drifted_x.clone()),
                patch_id: None,
                reason: None,
                failing_checks: None,
                batch_id: None,
                failure_card: None,
            })
            .await
            .unwrap());
        assert_eq!(
            wdb.update_land_queue_state_if_effective_head(
                UpdateLandQueueStateRequest {
                    id: entry.id,
                    state: LandQueueState::Merging,
                    rebased_head: Some(h1.clone()),
                    patch_id: None,
                    reason: Some("should not overwrite X".to_owned()),
                    failing_checks: None,
                    batch_id: None,
                    failure_card: None,
                },
                h1.clone(),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head: drifted_x.clone(),
            }
        );
        assert_eq!(
            wdb.set_setting_if_land_queue_effective_head(
                entry.id,
                h1.clone(),
                "cas_test:binding".to_owned(),
                serde_json::json!({"head": h1}),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head: drifted_x.clone(),
            }
        );
        let after_drift = wdb.get_land_queue_entry(entry.id).await.unwrap().unwrap();
        assert_eq!(after_drift.state, LandQueueState::WaitingChecks);
        assert_eq!(
            after_drift.rebased_head.as_deref(),
            Some(drifted_x.as_str())
        );
        assert_eq!(
            wdb.setting_value("cas_test:binding").await.unwrap(),
            Some(serde_json::json!({"head": h0}))
        );

        // 5. Explicit empty `rebased_head = Some("")` fails closed (does NOT fall back to `queued_head`).
        assert!(wdb
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::WaitingChecks,
                rebased_head: Some(String::new()),
                patch_id: None,
                reason: None,
                failing_checks: None,
                batch_id: None,
                failure_card: None,
            })
            .await
            .unwrap());
        assert_eq!(
            wdb.update_land_queue_state_if_effective_head(
                UpdateLandQueueStateRequest {
                    id: entry.id,
                    state: LandQueueState::Merging,
                    rebased_head: Some(h0.clone()),
                    patch_id: None,
                    reason: None,
                    failing_checks: None,
                    batch_id: None,
                    failure_card: None,
                },
                h0.clone(),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head: String::new(),
            }
        );

        // 6. Terminal (cancelled) entry -> NotActive even when effective head matches.
        assert!(wdb
            .update_land_queue_state(UpdateLandQueueStateRequest {
                id: entry.id,
                state: LandQueueState::WaitingChecks,
                rebased_head: Some(h1.clone()),
                patch_id: None,
                reason: None,
                failing_checks: None,
                batch_id: None,
                failure_card: None,
            })
            .await
            .unwrap());
        assert!(wdb
            .cancel_land_pr(
                "acme/alpha".to_owned(),
                101,
                "cancelled by owner".to_owned()
            )
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            wdb.update_land_queue_state_if_effective_head(
                UpdateLandQueueStateRequest {
                    id: entry.id,
                    state: LandQueueState::Merging,
                    rebased_head: Some(h1.clone()),
                    patch_id: None,
                    reason: None,
                    failing_checks: None,
                    batch_id: None,
                    failure_card: None,
                },
                h1.clone(),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::NotActive
        );
        assert_eq!(
            wdb.set_setting_if_land_queue_effective_head(
                entry.id,
                h1.clone(),
                "cas_test:after_cancel".to_owned(),
                serde_json::json!({"bad": true}),
            )
            .await
            .unwrap(),
            LandQueueHeadGuardOutcome::NotActive
        );
        assert!(wdb
            .setting_value("cas_test:after_cancel")
            .await
            .unwrap()
            .is_none());
        let after_cancel = wdb.get_land_queue_entry(entry.id).await.unwrap().unwrap();
        assert_eq!(after_cancel.state, LandQueueState::Cancelled);

        drop(wdb);
        shutdown.cancel();
        let _ = writer_handle.await;
    }
}
