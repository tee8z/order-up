//! Sole-writer order up database facade wiring [`sole_writer::Database`] with
//! [`OrderUpWriteStore`] and [`ControllerStore`] via `#[sole_writer::write(conn, now)]`
//! and the durable WAL command journal (`order_splits`, `outbox`, `publication_claims`).
//!
//! Zero SQL lives in this file: every direct write delegates to pure SQLite
//! functions in [`crate::write_store`] or [`crate::controller_store`], while
//! crash-safe splits, outbox mutations, and publication claims are journaled
//! through [`crate::durable_splits`].

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde_json::Value;
use sole_writer::durable::{Receipt, State as DurableState, SubmitError};
use sole_writer::{
    Database, NoopObserver, OpenOptions, WriteError, WriteOutcome, Writer, WriterObserver,
};
use thiserror::Error;
use time::OffsetDateTime;
use uuid::Uuid;

use order_up_core::evals::{EvalRunRecord, RecordEvalRunRequest};
use order_up_core::format_utc_seconds;
use order_up_core::git_queue::{GitEnqueue, GitQueueEntry, GitQueueState};
use order_up_core::lessons::ConsolidationBrief;
use order_up_core::model::RunRow;
use order_up_core::OrderUpError;

use crate::controller_store::{
    AbandonPublicationRequest, AbandonedPublicationRow, BrowserReviewCheckRequest,
    BrowserReviewReplyRequest, ClaimPublicationRequest, CodingSessionRow,
    CompleteLandConflictRecoveryRequest, CompletePublicationRequest, ControllerStore,
    EnqueueLandOutcome, EnqueueLandRequest, EnqueueOutboxRequest, InsertRunOutcome,
    InsertRunRequest, LandQueueHeadGuardOutcome, MarkChangeIdentityReviewedRequest,
    MarkOutboxSentRequest, OfferTickOutcome, OutboxRow, PendingCoderCleanupRow,
    PhaseActivityRequest, PrFlakeCheckRequest, PrFlakeProposalRow, PublicationClaimRow,
    QueueLandConflictOutcome, QueueLandConflictRecoveryRequest, QueueReviewRevisionOutcome,
    QueueReviewRevisionRequest, RecordChangeIdentityRequest, RecordCodingSessionRequest,
    RecordDeliveryRolloutRequest, RecordDeploymentRequest, RecordPhaseTelemetryRequest,
    RecordRoundRequest, RecordRunEventRequest, RecordSessionUsageRequest,
    RecordSpeculativeLaneRequest, RecordTerminalPrRequest, RecordTestOutcomeRequest,
    RecordVerificationReceiptRequest, RecordVerifierExecutionRequest, RecordWorkLessonRequest,
    RecoveryOutcome, ReserveAdvisorRoundOutcome, ReserveAdvisorRoundRequest, RoundRow,
    StationTickOutcome, UpdateLandQueueStateRequest, UpdateRunFieldsRequest,
    UpsertDeliveryPrRequest, UpsertPrCiObservationRequest, UpsertPrOwnerFeedbackRequest,
};
use crate::db::OrderUpReadDb;
use crate::durable_splits::{DurableSplitCommand, OrderUpDurableCommands};
use crate::migrations::{later_migrator, MIGRATOR};
use crate::store::{OrderUpReadStore, WorkLesson, WorkLessonSummary};
use crate::write_store::{
    AmendRouteOutcome, AmendRouteRequest, BackfillRunsOutcome, BeginSplitRequest,
    CreateOrderOutcome, CreateOrderRequest, DecideOfferRequest, FinishSplitRequest,
    KeepKindVersionRequest, OrderUpWriteStore, RecordSplitIssueRequest, RecordStationOutcome,
    RecordStationRequest,
};

/// Default bounded write queue capacity matching Demo's backpressure discipline.
pub const DEFAULT_WRITE_CAPACITY: usize = 64;

/// Identity and item versions from the final complete forge read. The
/// writer decides authorization against the current ledger, even for a
/// snapshot with zero items (an owner may have held that exact snapshot).
#[derive(Debug)]
pub struct FeedbackMergeGuard {
    pub repository: String,
    pub pr_number: u64,
    pub head: String,
    pub snapshot_digest: String,
    pub items: Vec<order_up_core::external_feedback::FeedbackItemKey>,
}

impl FeedbackMergeGuard {
    fn authorized(
        &self,
        ledger: &order_up_core::external_feedback::ExternalFeedbackLedger,
    ) -> bool {
        use order_up_core::external_feedback::{
            is_valid_sha256_hex, is_valid_sha40, ExternalFeedbackDisposition,
            TrustedResolutionDecision,
        };
        if !is_valid_sha40(&self.head) || !is_valid_sha256_hex(&self.snapshot_digest) {
            return false;
        }
        if let Some(resolution) = ledger.resolution_for(&self.head, &self.snapshot_digest) {
            return resolution.decision == TrustedResolutionDecision::DismissAndAllowMerge;
        }
        self.items.iter().all(|key| {
            key.repository.eq_ignore_ascii_case(&self.repository)
                && key.pr_number == self.pr_number
                && key.head_sha.eq_ignore_ascii_case(&self.head)
                && ledger.records.get(&key.dedup_key()).is_some_and(|record| {
                    matches!(
                        record.disposition,
                        ExternalFeedbackDisposition::Dismissed(_)
                    )
                })
        })
    }
}

/// Unified error returned by [`OrderUpWriteDb`] operations.
#[derive(Debug, Error)]
pub enum OrderWriteError {
    #[error(transparent)]
    Domain(#[from] OrderUpError),
    #[error(transparent)]
    Write(#[from] WriteError),
    #[error(transparent)]
    Durable(#[from] SubmitError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
}

impl OrderWriteError {
    /// Returns `true` when the failure was admission backpressure (map to HTTP `429`).
    pub fn is_unavailable(&self) -> bool {
        matches!(
            self,
            Self::Write(WriteError::Unavailable) | Self::Durable(SubmitError::Full)
        )
    }
}

/// Result returned by a caller-supplied coder selection closure inside
/// [`OrderUpWriteDb::begin_coding_assignment_selecting`].
pub struct CodingAssignmentSelection<T> {
    pub model: (String, String),
    pub session: RecordCodingSessionRequest,
    pub round: RecordRoundRequest,
    pub output: T,
}

/// Forward telemetry and publish a coalesced invalidation only after commit.
/// Subscribers always reread authoritative state, including after missed updates.
struct CommitObserver {
    inner: Arc<dyn WriterObserver>,
    commits: tokio::sync::watch::Sender<()>,
}

impl WriterObserver for CommitObserver {
    fn on_admitted(&self) {
        self.inner.on_admitted();
    }
    fn on_active_done(&self) {
        self.inner.on_active_done();
    }
    fn on_duration(&self, elapsed: Duration) {
        self.inner.on_duration(elapsed);
    }
    fn on_outcome(&self, outcome: WriteOutcome) {
        if matches!(outcome, WriteOutcome::Committed) {
            self.commits.send_replace(());
        }
        self.inner.on_outcome(outcome);
    }
}

/// Writable handle over order up's `runs.sqlite3` backed by a single [`sole_writer::Database`]
/// writer task, enforced read-only pool, and durable WAL command journal.
#[derive(Clone)]
pub struct OrderUpWriteDb {
    db: Database,
    commits: tokio::sync::watch::Receiver<()>,
    store: OrderUpWriteStore,
    controller: ControllerStore,
    read: OrderUpReadDb,
    queue_wait: Duration,
}

impl OrderUpWriteDb {
    /// Serialize admission and owner close across clones of the sole writer.
    pub fn land_admission(&self, repo: &str, number: u64) -> Arc<tokio::sync::Mutex<()>> {
        self.controller.land_admission(repo, number)
    }

    pub fn branch_admission(&self, target: &str, branch: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.controller.branch_admission(target, branch)
    }

    /// Opens `runs.sqlite3` read-write with the sole writer and durable WAL
    /// journal, running embedded `sqlx` migrations (supporting forward-compatible
    /// migrations from a later release via [`later_migrator`]).
    pub async fn open(
        path: &Path,
        capacity: usize,
        observer: Option<Arc<dyn WriterObserver>>,
    ) -> Result<(Self, Writer)> {
        let options = OpenOptions::new(path, capacity);
        Self::open_with_options(options, observer).await
    }

    /// Opens `runs.sqlite3` read-write with custom [`OpenOptions`].
    pub async fn open_with_options(
        options: OpenOptions,
        observer: Option<Arc<dyn WriterObserver>>,
    ) -> Result<(Self, Writer)> {
        let queue_wait = options.queue_wait;
        let (tx, commits) = tokio::sync::watch::channel(());
        let observer = Arc::new(CommitObserver {
            inner: observer.unwrap_or_else(|| Arc::new(NoopObserver)),
            commits: tx,
        });
        let read_store = OrderUpReadStore;
        let store = OrderUpWriteStore::new(read_store.clone());
        let controller = ControllerStore::new(read_store.clone(), store.clone());
        // Replayed publications must use the same per-PR admission locks as
        // ordinary writer transactions and the owner close RPC.
        let commands = Arc::new(OrderUpDurableCommands::new(
            store.clone(),
            controller.clone(),
        ));
        let (db, writer) =
            Database::open_durable(options, run_write_migrations, observer, commands).await?;
        let read = OrderUpReadDb::from_writable(db.clone(), read_store);
        Ok((
            Self {
                db,
                commits,
                store,
                controller,
                read,
                queue_wait,
            },
            writer,
        ))
    }

    /// Subscribe before reading state so a concurrent commit cannot be missed.
    pub fn subscribe_commits(&self) -> tokio::sync::watch::Receiver<()> {
        let mut changes = self.commits.clone();
        changes.mark_unchanged();
        changes
    }

    /// Returns a [`OrderUpReadDb`] sharing this database's enforced read-only pool and
    /// dedicated health connection.
    pub fn read_handle(&self) -> OrderUpReadDb {
        self.read.clone()
    }

    /// Exposes the read-only pool (`PRAGMA query_only = ON`).
    pub fn readers(&self) -> &sqlx::SqlitePool {
        self.db.readers()
    }

    pub async fn paseo_permits_pr_mutation(&self) -> order_up_core::Result<bool> {
        let mut conn = self
            .readers()
            .acquire()
            .await
            .map_err(|_| OrderUpError::Database("Cannot read PR mutation policy".into()))?;
        crate::controller_store::paseo_permits_pr_mutation(&mut conn).await
    }

    /// Readiness check on the dedicated health connection and writer readiness flag.
    pub async fn is_ready(&self) -> bool {
        self.db.is_ready().await
    }

    /// Marks the database unready immediately so `/ready` returns `503` while draining.
    pub fn stop_readiness(&self) {
        self.db.stop_readiness();
    }

    /// Returns the sole writer's current clock time (which test builds can pin via
    /// `self.mutations().clock().pin(...)`).
    pub fn now(&self) -> OffsetDateTime {
        self.db.mutations().now()
    }

    /// Exposes the underlying [`sole_writer::MutationSender`]. Fault-injection methods on
    /// `MutationSender` are gated by `sole-writer`'s `test-support` feature (dev-dependencies only).
    pub fn mutations(&self) -> &sole_writer::MutationSender {
        self.db.mutations()
    }

    // --- Direct Order Desk sole-writer mutations ---

    #[sole_writer::write(conn, now)]
    pub async fn keep_kind_version(
        &self,
        req: KeepKindVersionRequest,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.store.keep_kind_version(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn create_order(
        &self,
        req: CreateOrderRequest,
    ) -> std::result::Result<CreateOrderOutcome, OrderWriteError> {
        self.store.create_order(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn create_offer(
        &self,
        order_id: String,
        to_version: i64,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.store
            .create_offer(conn, &order_id, to_version, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_station(
        &self,
        req: RecordStationRequest,
    ) -> std::result::Result<RecordStationOutcome, OrderWriteError> {
        self.store.record_station(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn amend_route(
        &self,
        req: AmendRouteRequest,
    ) -> std::result::Result<AmendRouteOutcome, OrderWriteError> {
        self.store.amend_route(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn decide_offer(
        &self,
        req: DecideOfferRequest,
    ) -> std::result::Result<AmendRouteOutcome, OrderWriteError> {
        self.store.decide_offer(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn backfill_runs(
        &self,
        force: bool,
    ) -> std::result::Result<BackfillRunsOutcome, OrderWriteError> {
        self.store.backfill_runs(conn, force, now).await
    }

    // --- Direct Controller sole-writer mutations ---

    #[sole_writer::write(conn)]
    pub async fn set_setting(
        &self,
        key: String,
        value: Value,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.set_setting(conn, &key, &value).await
    }

    /// Compare the full ledger under the writer lock. In particular, never erase
    /// a trusted resolution recorded while an evaluator was running.
    #[sole_writer::write(conn)]
    pub async fn replace_feedback_ledger(
        &self,
        expected: order_up_core::external_feedback::ExternalFeedbackLedger,
        next: order_up_core::external_feedback::ExternalFeedbackLedger,
    ) -> std::result::Result<(), OrderWriteError> {
        use order_up_core::external_feedback::external_feedback_ledger_key;
        let current =
            crate::pr_advance::read_feedback_ledger(conn, &next.repository, next.pr_number).await?;
        if current != expected || next.trusted_resolutions != current.trusted_resolutions {
            return Err(OrderWriteError::Domain(OrderUpError::Conflict(
                "feedback ledger changed during validation".into(),
            )));
        }
        next.validate(&expected.repository, expected.pr_number)?;
        let key = external_feedback_ledger_key(&next.repository, next.pr_number);
        let value =
            serde_json::to_value(next).map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        self.controller.set_setting(conn, &key, &value).await?;
        Ok(())
    }

    #[sole_writer::write(conn)]
    pub async fn resolve_feedback(
        &self,
        repository: String,
        pr_number: u64,
        resolution: order_up_core::external_feedback::TrustedFeedbackResolution,
    ) -> std::result::Result<(), OrderWriteError> {
        use order_up_core::external_feedback::external_feedback_ledger_key;
        // Serialize both directions of the race. Once the merge intent is
        // durable, the remote operation may already be in flight.
        let merging: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM land_queue
             WHERE repository = ? COLLATE NOCASE AND pr_number = ? AND state = 'merging'
             AND COALESCE(rebased_head, queued_head) = ? COLLATE NOCASE)",
        )
        .bind(&repository)
        .bind(
            i64::try_from(pr_number)
                .map_err(|_| OrderUpError::InvalidData("invalid PR number".into()))?,
        )
        .bind(&resolution.head_sha)
        .fetch_one(&mut *conn)
        .await?;
        if merging {
            return Err(
                OrderUpError::Conflict("merge already in progress for this head".into()).into(),
            );
        }
        let mut ledger =
            crate::pr_advance::read_feedback_ledger(conn, &repository, pr_number).await?;
        ledger.record_resolution(resolution)?;
        ledger.validate(&repository, pr_number)?;
        let key = external_feedback_ledger_key(&repository, pr_number);
        let value =
            serde_json::to_value(ledger).map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        self.controller.set_setting(conn, &key, &value).await?;
        Ok(())
    }

    /// Reads, validates/mutates, and persists `settings[key]` atomically inside one
    /// sole-writer transaction, eliminating read-modify-write races.
    #[sole_writer::write(conn)]
    pub async fn update_setting_atomic<T, F>(
        &self,
        key: String,
        mutate: F,
    ) -> std::result::Result<T, OrderWriteError>
    where
        T: Send + 'static,
        F: FnOnce(Option<Value>) -> order_up_core::Result<(Value, T)> + Send + 'static,
    {
        self.controller
            .update_setting_atomic(conn, &key, mutate)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn delete_setting(&self, key: String) -> std::result::Result<(), OrderWriteError> {
        self.controller.delete_setting(conn, &key).await
    }

    /// Persists self-contained Fleet metadata (`settings['fleet_meta']` and
    /// `settings['target_repositories']`) only when substantive fields changed.
    #[sole_writer::write(conn)]
    pub async fn sync_fleet_meta(
        &self,
        meta: order_up_core::digest::FleetInstanceMeta,
    ) -> std::result::Result<bool, OrderWriteError> {
        use order_up_core::digest::{
            FleetInstanceMeta, FLEET_META_SETTING_KEY, TARGET_REPOSITORIES_SETTING_KEY,
        };
        let current = OrderUpReadStore
            .setting_json(conn, FLEET_META_SETTING_KEY)
            .await
            .map_err(OrderWriteError::from)?
            .and_then(|v| serde_json::from_value::<FleetInstanceMeta>(v).ok());
        if current.as_ref().is_some_and(|c| c.same_content(&meta)) {
            return Ok(false);
        }
        let meta_val = serde_json::to_value(&meta).map_err(|e| {
            OrderWriteError::from(OrderUpError::InvalidData(format!("encode fleet_meta: {e}")))
        })?;
        let map_val = serde_json::to_value(&meta.target_repositories).map_err(|e| {
            OrderWriteError::from(OrderUpError::InvalidData(format!(
                "encode target_repositories: {e}"
            )))
        })?;
        self.controller
            .set_setting(conn, FLEET_META_SETTING_KEY, &meta_val)
            .await?;
        self.controller
            .set_setting(conn, TARGET_REPOSITORIES_SETTING_KEY, &map_val)
            .await?;
        Ok(true)
    }

    #[sole_writer::write(conn)]
    pub async fn record_heartbeat(&self, unix_ts: f64) -> std::result::Result<(), OrderWriteError> {
        self.controller.record_heartbeat(conn, unix_ts).await
    }

    #[sole_writer::write(conn)]
    pub async fn set_provider_cooldown(
        &self,
        provider: String,
        reason: String,
        until_unix: f64,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .set_provider_cooldown(conn, &provider, &reason, until_unix)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn remember_models(
        &self,
        models: Vec<(String, String)>,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.remember_models(conn, &models).await
    }

    #[sole_writer::write(conn)]
    pub async fn record_buzz_build(
        &self,
        decision: crate::buzz_builds::BuildDecision,
    ) -> std::result::Result<(), OrderWriteError> {
        decision.record(conn).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_buzz_review(
        &self,
        req: crate::buzz_builds::ReviewDecision,
    ) -> std::result::Result<(), OrderWriteError> {
        if let Some(event) = req.record(conn).await? {
            self.controller.record_run_event(conn, &event, now).await?;
        }
        Ok(())
    }

    #[sole_writer::write(conn)]
    pub async fn begin_buzz_claim(
        &self,
        scope: crate::buzz_builds::BuildScope,
        id: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        if !scope.allows_claim(conn, &id).await? {
            return Ok(false);
        }
        let row = sqlx::query(
            "INSERT INTO buzz_claim_attempts(handoff_id,planning_scope,reviewer_kitchen) VALUES (?,?,?) ON CONFLICT DO NOTHING",
        )
        .bind(id)
        .bind(scope.scope_hash)
        .bind(scope.claim_reviewer.map(|reviewer|reviewer.kitchen.to_string()))
        .execute(conn)
        .await?;
        Ok(row.rows_affected() == 1)
    }

    #[sole_writer::write(conn, now)]
    pub async fn admit_buzz_intent(
        &self,
        intent: crate::buzz_intents::BuzzIntent,
        req: InsertRunRequest,
        forge_authority: Option<String>,
    ) -> std::result::Result<String, OrderWriteError> {
        intent
            .admit(
                &self.controller,
                conn,
                &req,
                forge_authority.as_deref(),
                now,
            )
            .await
    }

    pub async fn lookup_buzz_intent(
        &self,
        intent: &crate::buzz_intents::BuzzIntent,
    ) -> std::result::Result<Option<String>, OrderWriteError> {
        let mut conn = self.readers().acquire().await?;
        Ok(intent.lookup(&mut conn).await?)
    }

    #[sole_writer::write(conn, now)]
    #[tracing::instrument(skip_all, name = "db.insert_run")]
    pub async fn insert_run(
        &self,
        req: InsertRunRequest,
    ) -> std::result::Result<InsertRunOutcome, OrderWriteError> {
        self.controller.insert_run(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn insert_dream(
        &self,
        req: InsertRunRequest,
        policy: crate::DreamPolicy,
        repository: String,
        forge_authority: Option<String>,
    ) -> std::result::Result<crate::DreamIntake, OrderWriteError> {
        let mut req = req;

        use crate::dream_batches::Admission;
        match crate::dream_batches::guard(conn, &mut req, policy, now).await? {
            Admission::Suppress(batch) => return Ok(crate::DreamIntake::Suppressed(batch)),
            Admission::Skip(reason) => return Ok(crate::DreamIntake::Skipped(reason)),
            Admission::Queue => {}
        }
        let outcome = self
            .controller
            .insert_with_provenance(conn, &req, &repository, forge_authority.as_deref(), now)
            .await?;
        Ok(crate::DreamIntake::Queued(outcome))
    }

    /// Atomically inserts a new run row and persists its creation-time repository
    /// provenance in `run_provenance` inside one sole-writer transaction (`LAB-114`).
    #[sole_writer::write(conn, now)]
    pub async fn insert_run_with_repository(
        &self,
        req: InsertRunRequest,
        repository: String,
        forge_authority: Option<String>,
    ) -> std::result::Result<InsertRunOutcome, OrderWriteError> {
        let outcome = self
            .controller
            .insert_with_provenance(conn, &req, &repository, forge_authority.as_deref(), now)
            .await?;
        Ok(outcome)
    }

    #[sole_writer::write(conn, now)]
    #[tracing::instrument(skip_all, name = "db.run_event", fields(run_id = %req.run_id, stage = %req.stage))]
    pub async fn record_run_event(
        &self,
        req: RecordRunEventRequest,
    ) -> std::result::Result<RunRow, OrderWriteError> {
        self.controller.record_run_event(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    #[tracing::instrument(skip_all, name = "db.update_run", fields(run_id = %req.run_id))]
    pub async fn update_run_fields(
        &self,
        req: UpdateRunFieldsRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.update_run_fields(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn advance_pr_watch_published_head(
        &self,
        run_id: String,
        attempt: i64,
        expected_head: Option<String>,
        expected_published_head: Option<String>,
        observed_head: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .advance_pr_watch_published_head(
                conn,
                &run_id,
                attempt,
                expected_head.as_deref(),
                expected_published_head.as_deref(),
                &observed_head,
                now,
            )
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn update_waiting_summary(
        &self,
        run_id: String,
        attempt: i64,
        stage: String,
        summary: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .update_waiting_summary(conn, &run_id, attempt, &stage, &summary, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn request_cancel(&self, run_id: String) -> std::result::Result<(), OrderWriteError> {
        self.controller.request_cancel(conn, &run_id, now).await
    }

    /// Apply evidence only to the unowned stop inspected before the lookup.
    /// Returns true only when the run closed.
    #[sole_writer::write(conn, now)]
    pub async fn reconcile_needs_you(
        &self,
        stop: crate::needs_you::Stop,
        owned: crate::needs_you::Ownership,
        observation: crate::needs_you::Observation,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .reconcile_needs_you(conn, &stop, &owned, &observation, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn queue_retry(
        &self,
        run_id: String,
        max_attempts: i64,
        max_setup_failures: u32,
        ceiling: order_up_core::model::AttemptCeiling,
        expected_profile_hash: String,
        expected_fingerprint: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .queue_retry(
                conn,
                &run_id,
                max_attempts,
                max_setup_failures,
                ceiling,
                &expected_profile_hash,
                &expected_fingerprint,
                now,
            )
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn queue_review_revision(
        &self,
        req: QueueReviewRevisionRequest,
    ) -> std::result::Result<QueueReviewRevisionOutcome, OrderWriteError> {
        self.controller.queue_review_revision(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn queue_land_conflict_recovery(
        &self,
        req: QueueLandConflictRecoveryRequest,
    ) -> std::result::Result<QueueLandConflictOutcome, OrderWriteError> {
        self.controller
            .queue_land_conflict_recovery(conn, &req, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn complete_land_conflict_recovery(
        &self,
        req: CompleteLandConflictRecoveryRequest,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .complete_land_conflict_recovery(conn, &req, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn close_land_conflict_round(
        &self,
        round_id: i64,
        run_id: String,
        outcome: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .close_land_conflict_round(conn, round_id, &run_id, &outcome, now)
            .await
    }

    pub async fn check_readonly_review_retry(
        &self,
        expected: &RunRow,
        max_resumes: i64,
    ) -> order_up_core::Result<()> {
        self.controller
            .check_readonly_review_retry(self.db.readers(), expected, max_resumes)
            .await
    }

    pub async fn check_pr_resume_eligibility(
        &self,
        expected: &RunRow,
    ) -> order_up_core::Result<crate::controller_store::PrResumeEligibility> {
        self.controller
            .check_pr_resume_eligibility(self.db.readers(), expected)
            .await
    }

    pub async fn has_pr_resume(&self, run_id: &str, attempt: i64) -> order_up_core::Result<bool> {
        self.controller
            .has_pr_resume(self.db.readers(), run_id, attempt)
            .await
    }

    /// Recover authority from the committed round, never from the current RPC or a worker.
    pub async fn pr_resume_action(
        &self,
        run: &RunRow,
    ) -> order_up_core::Result<Option<crate::controller_store::PrResumeAction>> {
        use crate::controller_store::PrResumeAction;
        let invalid = || {
            order_up_core::OrderUpError::InvalidData(
                "Ambiguous retained PR resume evidence".to_owned(),
            )
        };
        let rows = self.rounds_for_run_kind(&run.id, "pr_resume").await?;
        let mut matching = rows.iter().filter(|row| row.attempt == run.attempt);
        let Some(row) = matching.next() else {
            return Ok(None);
        };
        if matching.next().is_some()
            || row.head.is_none()
            || row.head != run.head
            || row.outcome.as_deref() != Some("queued")
            || row.round != 1
        {
            return Err(invalid());
        }
        // Historical receipts had no action. They cannot authorize automatic publication.
        let Some(raw) = row.detail.as_deref() else {
            return Ok(Some(PrResumeAction::VerifyPr));
        };
        let value =
            order_up_core::expediter::parse_json_no_duplicate_keys(raw).map_err(|_| invalid())?;
        match value.as_object().ok_or_else(invalid)?.get("action") {
            None => Ok(Some(PrResumeAction::VerifyPr)),
            Some(action) => serde_json::from_value(action.clone())
                .map(Some)
                .map_err(|_| invalid()),
        }
    }

    #[sole_writer::write(conn, now)]
    pub async fn resume_pr_verification(
        &self,
        expected: RunRow,
        observer: Option<crate::paseo_threads::ResumeObserver>,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .resume_pr_verification(
                conn,
                &expected,
                observer.as_ref(),
                crate::controller_store::PrResumeAction::ResumePr,
                now,
            )
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn verify_retained_pr(
        &self,
        expected: RunRow,
        observer: Option<crate::paseo_threads::ResumeObserver>,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .resume_pr_verification(
                conn,
                &expected,
                observer.as_ref(),
                crate::controller_store::PrResumeAction::VerifyPr,
                now,
            )
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn resume_readonly_pr_review(
        &self,
        expected: RunRow,
        observer: Option<crate::paseo_threads::ResumeObserver>,
        max_resumes: i64,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .resume_readonly_pr_review(conn, &expected, observer.as_ref(), max_resumes, now)
            .await
    }

    pub async fn is_run_superseded(
        &self,
        run_id: &str,
        attempt: i64,
    ) -> order_up_core::Result<bool> {
        self.controller
            .is_run_superseded(self.db.readers(), run_id, attempt)
            .await
    }

    pub async fn pending_pr_branch_update(
        &self,
        run_id: &str,
        attempt: i64,
    ) -> order_up_core::Result<Option<crate::controller_store::PendingPrBranchUpdate>> {
        self.controller
            .pending_pr_branch_update(self.db.readers(), run_id, attempt)
            .await
    }

    pub async fn list_pending_pr_branch_updates(
        &self,
    ) -> order_up_core::Result<Vec<crate::controller_store::PendingPrBranchUpdate>> {
        self.controller
            .list_pending_pr_branch_updates(self.db.readers())
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn create_pending_pr_branch_update(
        &self,
        intent: crate::controller_store::PendingPrBranchUpdate,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .create_pending_pr_branch_update(conn, &intent, now)
            .await
    }

    #[sole_writer::write(conn, _now)]
    pub async fn clear_pending_pr_branch_update(
        &self,
        run_id: String,
        attempt: i64,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .clear_pending_pr_branch_update(conn, &run_id, attempt)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn mark_pr_branch_update_unresolved(
        &self,
        req: crate::controller_store::MarkPrBranchUpdateUnresolvedRequest,
    ) -> std::result::Result<u64, OrderWriteError> {
        self.controller
            .mark_pr_branch_update_unresolved(conn, &req, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_pr_branch_updated(
        &self,
        req: crate::controller_store::RecordPrBranchUpdatedRequest,
    ) -> std::result::Result<crate::controller_store::PrBranchUpdatedDbOutcome, OrderWriteError>
    {
        self.controller
            .record_pr_branch_updated(conn, &req, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_pr_branch_update_pending(
        &self,
        req: crate::controller_store::RecordPrBranchUpdatePendingRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_pr_branch_update_pending(conn, &req, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn queue_publish(
        &self,
        run_id: String,
        expected_head: String,
    ) -> std::result::Result<String, OrderWriteError> {
        self.controller
            .queue_publish(conn, &run_id, &expected_head, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn recover_interrupted_runs(
        &self,
        target_profiles: BTreeMap<String, (String, String, String)>,
    ) -> std::result::Result<RecoveryOutcome, OrderWriteError> {
        self.controller
            .recover_interrupted_runs(conn, &target_profiles, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn settle_stops(
        &self,
        owned_run_ids: HashSet<String>,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .settle_stops(conn, &owned_run_ids, now)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn delete_publication_claim(
        &self,
        run_id: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .delete_publication_claim(conn, &run_id)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_terminal_pr(
        &self,
        req: RecordTerminalPrRequest,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller.record_terminal_pr(conn, &req, now).await
    }

    /// Atomically settles a terminal PR (`merged`/`closed`) and records its delivery PR
    /// row in the same sole-writer transaction so crashes never leave `delivery_prs` behind.
    #[sole_writer::write(conn, now)]
    pub async fn settle_terminal_pr(
        &self,
        terminal: RecordTerminalPrRequest,
        delivery: Option<UpsertDeliveryPrRequest>,
    ) -> std::result::Result<bool, OrderWriteError> {
        let accepted = self
            .controller
            .record_terminal_pr(conn, &terminal, now)
            .await?;
        if accepted {
            if let Some(delivery_req) = delivery {
                self.controller
                    .upsert_delivery_pr(conn, &delivery_req)
                    .await?;
            }
        }
        Ok(accepted)
    }

    /// Atomically persists the PR URL, transitions a run to a terminal PR state, and removes its publication claim.
    #[sole_writer::write(conn, now)]
    pub async fn settle_existing_terminal_pr(
        &self,
        pr_url: String,
        merged_head: String,
        event: RecordRunEventRequest,
    ) -> std::result::Result<RunRow, OrderWriteError> {
        self.controller
            .update_run_fields(
                conn,
                &UpdateRunFieldsRequest {
                    run_id: event.run_id.clone(),
                    pr_url: Some(pr_url),
                    ..Default::default()
                },
                now,
            )
            .await?;
        let previous = self.controller.run_stage(conn, &event.run_id).await?;
        let verified = self
            .controller
            .verified_delivery(conn, &event.run_id, &previous, Some(&merged_head))
            .await?;
        let row = self.controller.record_run_event(conn, &event, now).await?;
        self.controller
            .delete_publication_claim(conn, &event.run_id)
            .await?;
        if event.stage == "merged" && verified {
            self.controller
                .mark_run_consolidated_lessons_on_merge(
                    conn,
                    &event.run_id,
                    event.stamp.as_deref(),
                    now,
                )
                .await?;
        }
        Ok(row)
    }

    /// Transitions a `publication_retry` run back to `publishing` once its durable
    /// `publication_claims` row is confirmed (idempotent when already `publishing`).
    #[sole_writer::write(conn, now)]
    pub async fn resume_publishing(
        &self,
        run_id: String,
        head: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .resume_publishing(conn, &run_id, &head, now)
            .await?;
        Ok(())
    }

    /// Atomically records model memory, coding session, assignment round, and daily start
    /// before launching the coding agent.
    #[sole_writer::write(conn, now)]
    pub async fn begin_coding_assignment(
        &self,
        model: (String, String),
        session: RecordCodingSessionRequest,
        round: RecordRoundRequest,
    ) -> std::result::Result<i64, OrderWriteError> {
        let round_id = self
            .controller
            .commit_coding_assignment(conn, model, &session, round, now)
            .await?;
        Ok(round_id)
    }

    /// Atomically queries currently occupied coder providers on the writer connection,
    /// invokes `select` to pick an idle coder, and records model memory, coding session,
    /// assignment round, and daily start inside one sole-writer transaction.
    #[sole_writer::write(conn, now)]
    pub async fn begin_coding_assignment_selecting<T, F>(
        &self,
        select: F,
    ) -> std::result::Result<(i64, T), OrderWriteError>
    where
        T: Send + 'static,
        F: FnOnce(&[String]) -> order_up_core::Result<CodingAssignmentSelection<T>>
            + Send
            + 'static,
    {
        let busy = self.controller.occupied_coder_providers(conn).await?;
        let CodingAssignmentSelection {
            model,
            session,
            round,
            output,
        } = select(&busy)?;
        let round_id = self
            .controller
            .commit_coding_assignment(conn, model, &session, round, now)
            .await?;
        Ok((round_id, output))
    }

    /// Atomically binds the launched Paseo agent ID onto the coding session and moves the
    /// run to `coding`.
    #[sole_writer::write(conn, now)]
    pub async fn mark_coding_started(
        &self,
        run_id: String,
        attempt: i64,
        agent_id: String,
        event: RecordRunEventRequest,
    ) -> std::result::Result<RunRow, OrderWriteError> {
        self.controller
            .update_coding_session_agent(conn, &run_id, attempt, &agent_id)
            .await?;
        let row = self.controller.record_run_event(conn, &event, now).await?;
        Ok(row)
    }

    /// Atomically records the verifier execution identity and moves the run to `checking`.
    #[sole_writer::write(conn, now)]
    pub async fn begin_verification(
        &self,
        exec: RecordVerifierExecutionRequest,
        event: RecordRunEventRequest,
    ) -> std::result::Result<Option<RunRow>, OrderWriteError> {
        if event.run_id != exec.run_id
            || self
                .controller
                .current_verification(
                    conn,
                    &exec.run_id,
                    exec.attempt,
                    &exec.identity,
                    "verification_queued",
                    now,
                )
                .await?
                .is_none()
        {
            return Ok(None);
        }
        self.controller
            .record_verifier_execution(conn, &exec)
            .await?;
        let row = self.controller.record_run_event(conn, &event, now).await?;
        Ok(Some(row))
    }

    /// Atomically records verifier output (when present), the passing `full` round,
    /// an optional trusted verification receipt, and the stage transition (`done` or `review_queued`).
    #[sole_writer::write(conn, now)]
    pub async fn complete_verification_pass(
        &self,
        identity: String,
        verifier_result: Option<(i64, String)>,
        mut round: RecordRoundRequest,
        event: RecordRunEventRequest,
        receipt: Option<RecordVerificationReceiptRequest>,
    ) -> std::result::Result<Option<RunRow>, OrderWriteError> {
        let Some(run) = self
            .controller
            .current_verification(
                conn,
                &round.run_id,
                round.attempt,
                &identity,
                "checking",
                now,
            )
            .await?
        else {
            return Ok(None);
        };
        if event.run_id != run.id
            || round.head != run.head
            || receipt.as_ref().is_some_and(|r| {
                r.run_id.as_deref() != Some(run.id.as_str())
                    || r.target_id != run.target_id
                    || r.profile_hash != run.profile_hash
                    || Some(r.policy_hash.as_str()) != run.stage_hash.as_deref()
                    || Some(r.base_sha.as_str()) != run.base.as_deref()
                    || Some(r.commit_sha.as_str()) != run.head.as_deref()
                    || Some(r.tree_sha.as_str()) != run.tree.as_deref()
            })
        {
            return Err(OrderWriteError::Domain(OrderUpError::InvalidInput(
                "verification evidence does not match the current candidate".to_owned(),
            )));
        }
        if let Some((generation, result_json)) = verifier_result {
            self.controller
                .record_verifier_result(
                    conn,
                    &round.run_id,
                    round.attempt,
                    generation,
                    &result_json,
                )
                .await?;
        }
        if round.finished.is_none() {
            round.finished = Some(format_utc_seconds(now));
        }
        self.controller.record_round(conn, &round).await?;
        if let Some(ref receipt_req) = receipt {
            self.controller
                .record_verification_receipt(conn, receipt_req, now)
                .await?;
        }
        let row = self.controller.record_run_event(conn, &event, now).await?;
        Ok(Some(row))
    }

    #[sole_writer::write(conn, now)]
    pub async fn reconcile_review_escapes(
        &self,
        days: u32,
    ) -> std::result::Result<u64, OrderWriteError> {
        Ok(crate::review_escapes::reconcile(conn, days, &format_utc_seconds(now)).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_review_history(
        &self,
        evidence: Vec<(i64, bool, bool)>,
    ) -> std::result::Result<u64, OrderWriteError> {
        Ok(crate::review_escapes::history(conn, &evidence, &format_utc_seconds(now)).await?)
    }

    /// Atomically records the reviewer's model and moves the run to `reviewing`.
    #[sole_writer::write(conn, now)]
    pub async fn begin_review(
        &self,
        model: (String, String),
        event: RecordRunEventRequest,
    ) -> std::result::Result<RunRow, OrderWriteError> {
        self.controller.remember_models(conn, &[model]).await?;
        let row = self.controller.record_run_event(conn, &event, now).await?;
        Ok(row)
    }

    #[sole_writer::write(conn)]
    pub async fn mark_abandoned_checked(
        &self,
        run_id: String,
        checked_unix: f64,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .mark_abandoned_checked(conn, &run_id, checked_unix)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn stop_coding_for_owner(
        &self,
        attempt: i64,
        agent_id: String,
        event: RecordRunEventRequest,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .stop_coding_for_owner(conn, attempt, &agent_id, &event, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_late_abandoned_pr(
        &self,
        run_id: String,
        url: String,
        state_lower: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_late_abandoned_pr(conn, &run_id, &url, &state_lower, now)
            .await
    }

    /// Repair up to 32 run observations in one transaction. Pass `None` to
    /// start or restart, then advance only on success. A missing page means
    /// the schema is unavailable. A page with no next cursor ends the sweep.
    #[sole_writer::write(conn)]
    pub async fn repair_run_pr_observations(
        &self,
        cursor: Option<crate::controller_store::PrObservationCursor>,
    ) -> std::result::Result<Option<crate::controller_store::PrObservationPage>, OrderWriteError>
    {
        crate::controller_store::repair_run_pr_observations(conn, cursor).await
    }

    #[sole_writer::write(conn)]
    pub async fn record_coding_session(
        &self,
        req: RecordCodingSessionRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.record_coding_session(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn update_coding_session_agent(
        &self,
        run_id: String,
        attempt: i64,
        agent_id: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .update_coding_session_agent(conn, &run_id, attempt, &agent_id)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_start(&self, run_id: String) -> std::result::Result<(), OrderWriteError> {
        self.controller.record_start(conn, &run_id, now).await
    }

    #[sole_writer::write(conn)]
    pub async fn record_round(
        &self,
        req: RecordRoundRequest,
    ) -> std::result::Result<i64, OrderWriteError> {
        self.controller.record_round(conn, &req).await
    }

    /// Advisory marker only. Keep the stage hash in detail for older local readers.
    #[sole_writer::write(conn, now)]
    pub async fn record_coder_verification(
        &self,
        run_id: String,
        head: String,
        stage_hash: String,
        started: String,
        outcome: String,
        execution_id: String,
    ) -> std::result::Result<(), OrderWriteError> {
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, head, started, finished, outcome, detail, execution_id)
             VALUES (?, 1, 1, 'coder_verification', ?, ?, ?, ?, ?, ?)",
        )
        .bind(run_id)
        .bind(head)
        .bind(started)
        .bind(format_utc_seconds(now))
        .bind(outcome)
        .bind(stage_hash)
        .bind(execution_id)
        .execute(conn)
        .await?;
        Ok(())
    }

    #[sole_writer::write(conn)]
    pub async fn reserve_advisor_round(
        &self,
        req: ReserveAdvisorRoundRequest,
    ) -> std::result::Result<ReserveAdvisorRoundOutcome, OrderWriteError> {
        self.controller.reserve_advisor_round(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn complete_round(
        &self,
        round_id: i64,
        finished: String,
        outcome: String,
        detail: Option<String>,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .complete_round(conn, round_id, &finished, &outcome, detail.as_deref())
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn fail_in_progress_advisor_rounds(
        &self,
        reason: String,
    ) -> std::result::Result<u64, OrderWriteError> {
        let finished = now
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned());
        self.controller
            .fail_in_progress_advisor_rounds(conn, &finished, &reason)
            .await
            .map_err(OrderWriteError::from)
    }

    #[sole_writer::write(conn)]
    pub async fn record_verifier_execution(
        &self,
        req: RecordVerifierExecutionRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.record_verifier_execution(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn record_verifier_result(
        &self,
        run_id: String,
        attempt: i64,
        generation: i64,
        result_json: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_verifier_result(conn, &run_id, attempt, generation, &result_json)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_browser_visual_artifacts(
        &self,
        run_id: String,
        attempt: i64,
        head: String,
        payloads: Vec<order_up_core::visual_qa::BrowserVisualArtifactPayload>,
    ) -> std::result::Result<Vec<order_up_core::visual_qa::BrowserVisualArtifactRef>, OrderWriteError>
    {
        Ok(crate::visual_artifacts::record_browser_visual_artifacts(
            conn, &run_id, attempt, &head, &payloads, now,
        )
        .await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_first_quick_result(
        &self,
        run_id: String,
        attempt: i64,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_first_quick_result(conn, &run_id, attempt, now)
            .await
    }

    /// Atomically defer the current verification and requeue its attempt.
    #[sole_writer::write(conn, now)]
    pub async fn record_verifier_deferral(
        &self,
        expected: RunRow,
        until_unix: f64,
        summary: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_verifier_deferral(conn, &expected, until_unix, summary, now)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn complete_pending_coder_cleanup(
        &self,
        session: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .complete_pending_coder_cleanup(conn, &session)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn complete_unlaunched_over_limit_coder_cleanup(
        &self,
        proof: crate::unlaunched_coder_cleanup::UnlaunchedOverLimitCleanupProof,
    ) -> std::result::Result<
        crate::controller_store::UnlaunchedOverLimitCleanupOutcome,
        OrderWriteError,
    > {
        self.controller
            .complete_unlaunched_over_limit_coder_cleanup(conn, proof)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn hold_contradictory_coder_cleanup(
        &self,
        hold: crate::unlaunched_coder_cleanup::ContradictoryCleanupHold,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .hold_contradictory_coder_cleanup(conn, hold)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn mark_pending_coder_cleanup_manual(
        &self,
        session: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .mark_pending_coder_cleanup_manual(conn, &session)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn release_coder_slot(
        &self,
        run_id: String,
        session: String,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .release_coder_slot(conn, &run_id, &session, now)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn upsert_pr_ci_observation(
        &self,
        req: UpsertPrCiObservationRequest,
    ) -> std::result::Result<order_up_core::expediter::ObservationUpsertOutcome, OrderWriteError>
    {
        let (observed, outcome) = self.controller.upsert_pr_ci_observation(conn, &req).await?;
        if outcome == order_up_core::expediter::ObservationUpsertOutcome::Accepted
            && req.checks_json != order_up_core::expediter::INVALID_CI_OBSERVATION_JSON
        {
            // PR observations can be replaced or deleted at the next poll.
            crate::review_escapes::forge(conn, &req.run_id, &observed).await?;
        }
        Ok(outcome)
    }

    #[sole_writer::write(conn)]
    pub async fn upsert_pr_owner_feedback(
        &self,
        req: UpsertPrOwnerFeedbackRequest,
    ) -> std::result::Result<order_up_core::expediter::ObservationUpsertOutcome, OrderWriteError>
    {
        let (observed, outcome) = self.controller.upsert_pr_owner_feedback(conn, &req).await?;
        if outcome == order_up_core::expediter::ObservationUpsertOutcome::Accepted
            && req.reviews_json != order_up_core::expediter::INVALID_OWNER_FEEDBACK_JSON
        {
            // PR observations can be replaced or deleted at the next poll.
            crate::review_escapes::forge(conn, &req.run_id, &observed).await?;
        }
        Ok(outcome)
    }

    #[sole_writer::write(conn)]
    pub async fn record_test_outcomes(
        &self,
        outcomes: Vec<RecordTestOutcomeRequest>,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.record_test_outcomes(conn, &outcomes).await
    }

    #[sole_writer::write(conn)]
    pub async fn upsert_pr_flake_check(
        &self,
        req: PrFlakeCheckRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.upsert_pr_flake_check(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn upsert_pr_flake_proposal(
        &self,
        source: String,
        proposal: String,
        issue: Option<String>,
        retry_after: f64,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .upsert_pr_flake_proposal(conn, &source, &proposal, issue.as_deref(), retry_after)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn record_change_identity(
        &self,
        req: RecordChangeIdentityRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.record_change_identity(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn mark_change_identity_reviewed(
        &self,
        req: MarkChangeIdentityReviewedRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .mark_change_identity_reviewed(conn, &req)
            .await
    }

    pub async fn git_was_queued(
        &self,
        run: &RunRow,
        head: &str,
    ) -> std::result::Result<bool, OrderWriteError> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM git_queue WHERE target=? AND source_head=?
             AND json_extract(json_extract(request,'$.review_receipt'),'$.run_id')=?
             AND json_extract(json_extract(request,'$.review_receipt'),'$.attempt')=?)",
        )
        .bind(&run.target_id)
        .bind(head)
        .bind(&run.id)
        .bind(run.attempt)
        .fetch_one(self.readers())
        .await?)
    }

    pub async fn active_git_queue(
        &self,
    ) -> std::result::Result<Vec<GitQueueEntry>, OrderWriteError> {
        sqlx::query(
            "SELECT * FROM git_queue WHERE state IN ('queued','building','verifying','landing') ORDER BY id",
        )
        .fetch_all(self.readers())
        .await?
        .into_iter()
        .map(crate::git_queue::decode)
        .collect()
    }

    pub async fn git_queue(&self) -> std::result::Result<Vec<GitQueueEntry>, OrderWriteError> {
        sqlx::query(
            "SELECT * FROM git_queue WHERE state IN ('queued','building','verifying','landing')
            OR id IN (SELECT id FROM git_queue ORDER BY id DESC LIMIT 100) ORDER BY id",
        )
        .fetch_all(self.readers())
        .await?
        .into_iter()
        .map(crate::git_queue::decode)
        .collect()
    }

    /// A mutation must respect a close held by any run for this PR or branch.
    /// Reconciliation still requires the exact publication below.
    pub async fn pr_action_blocked_by_close(
        &self,
        repository: &str,
        number: u64,
        run: &RunRow,
    ) -> std::result::Result<bool, OrderWriteError> {
        let mut conn = self.readers().acquire().await?;
        Ok(crate::controller_store::pr_mutation_blocked_by_close(
            &mut conn,
            Some(&run.id),
            &repository.to_ascii_lowercase(),
            number,
            &run.target_id,
            run.published_branch.as_deref().unwrap_or_default(),
        )
        .await?)
    }

    /// Only an existing hold for this exact publication permits read-only
    /// recovery of a superseded run. It never grants permission to PATCH.
    pub async fn has_pending_pr_close(
        &self,
        repository: &str,
        number: i64,
        run: &RunRow,
    ) -> std::result::Result<bool, OrderWriteError> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pending_pr_closes
             WHERE repository=? AND pr_number=? AND run_id=? AND target_id=? AND branch=?)",
        )
        .bind(repository)
        .bind(number)
        .bind(&run.id)
        .bind(&run.target_id)
        .bind(&run.published_branch)
        .fetch_one(self.readers())
        .await?)
    }

    /// Only the authenticated close path has verified the exact publication.
    /// Preserve history if an earlier controller already retired the run.
    #[sole_writer::write(conn, now)]
    pub async fn settle_owner_close(
        &self,
        expected: RunRow,
        receipt: UpsertDeliveryPrRequest,
    ) -> std::result::Result<bool, OrderWriteError> {
        let Some(finished_at) = receipt.closed_at.clone() else {
            return Ok(false);
        };
        if receipt.merged_at.is_some()
            || expected.identifier != receipt.issue_ref
            || expected.pr_url.as_ref() != Some(&receipt.url)
            || expected.head != expected.published_head
            || !matches!(
                expected.stage.as_str(),
                "pr_open" | "needs_you" | "interrupted" | "failed" | "closed"
            )
        {
            return Ok(false);
        }
        let released = sqlx::query(
            "DELETE FROM pending_pr_closes
             WHERE repository=? AND pr_number=? AND run_id=? AND branch=? AND target_id=?
             AND EXISTS (SELECT 1 FROM runs r WHERE r.id=pending_pr_closes.run_id
                AND r.stage=? AND r.cancel=0 AND r.attempt=? AND r.pr_url=?
                AND r.head=? AND r.published_head=r.head
                AND r.published_branch=pending_pr_closes.branch AND r.target_id=pending_pr_closes.target_id)",
        )
        .bind(&receipt.repository)
        .bind(receipt.number)
        .bind(&expected.id)
        .bind(expected.published_branch)
        .bind(expected.target_id)
        .bind(&expected.stage)
        .bind(expected.attempt)
        .bind(&receipt.url)
        .bind(expected.head)
        .execute(&mut *conn)
        .await?.rows_affected();
        if released == 0 {
            return Ok(false);
        }
        self.controller.persist_held_receipt(conn, &receipt).await?;
        if expected.stage != "closed" {
            let terminal = RecordTerminalPrRequest {
                run_id: expected.id,
                attempt: expected.attempt,
                expected_stage: expected.stage,
                expected_pr_url: expected.pr_url,
                merged_head: None,
                terminal_stage: "closed".into(),
                pr_url: receipt.url,
                opened_at: receipt.opened_at,
                finished_at,
            };
            if !self
                .controller
                .record_terminal_pr(conn, &terminal, now)
                .await?
            {
                return Err(OrderUpError::Conflict("Run changed during close".into()).into());
            }
        }
        Ok(true)
    }

    /// Commit the interlock before contacting GitHub. Only a fresh reservation
    /// may be released on definite rejection of this particular request.
    #[sole_writer::write(conn, _now)]
    pub async fn reserve_pr_close(
        &self,
        repository: String,
        number: i64,
        expected: RunRow,
    ) -> std::result::Result<bool, OrderWriteError> {
        // The builder probe and GitHub preflight can both await external I/O.
        // Serialize the final persisted policy check with the reservation.
        if !matches!(
            crate::expediter::read_execution_hold_strict(conn).await?,
            order_up_core::settings::ExecutionHoldState::Clear
        ) || !crate::controller_store::paseo_permits_pr_mutation(conn).await?
            || crate::controller_store::close_blocked_by_branch_update(
                conn,
                &expected,
                &repository,
                number,
            )
            .await?
        {
            return Err(OrderUpError::Conflict("Close authorization changed".into()).into());
        }
        // Intake can win the writer queue after the controller's scan but
        // before reservation. A queued revision may only have task metadata.
        let url = format!("https://github.com/{repository}/pull/{number}");
        let same_pr = |value: &str| {
            value
                .trim()
                .trim_end_matches('/')
                .eq_ignore_ascii_case(&url)
        };
        let active = OrderUpReadStore
            .active_runs_in_stages(conn, crate::ACTIVE_STAGES)
            .await?;
        for peer in active.iter().filter(|r| r.id != expected.id) {
            let same_branch = |branch: &str| {
                peer.target_id == expected.target_id
                    && expected.published_branch.as_deref() == Some(branch)
            };
            let revision = crate::controller_store::revision_identity(peer.task_spec.as_deref())?;
            if peer.pr_url.as_deref().is_some_and(same_pr)
                || peer.published_branch.as_deref().is_some_and(same_branch)
                || revision.is_some_and(|(pr, branch)| {
                    peer.feedback_parent.as_deref() == Some(expected.id.as_str())
                        || same_pr(&pr.canonical_url())
                        || same_branch(&branch)
                })
            {
                return Err(
                    OrderUpError::Conflict("Another run owns this PR or branch".into()).into(),
                );
            }
        }
        let inserted = sqlx::query(
            "INSERT INTO pending_pr_closes(repository, pr_number, run_id, target_id, branch)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT(repository, pr_number) DO NOTHING",
        )
        .bind(&repository)
        .bind(number)
        .bind(&expected.id)
        .bind(&expected.target_id)
        .bind(&expected.published_branch)
        .execute(&mut *conn)
        .await?
        .rows_affected();
        // A conflict rolls back the insert in this same writer transaction.
        let reserved: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pending_pr_closes p JOIN runs r ON r.id=p.run_id
             WHERE p.repository=? AND p.pr_number=? AND p.run_id=? AND p.branch=?
             AND r.published_head=? AND r.published_branch=p.branch AND r.target_id=p.target_id
             AND r.head=? AND r.pr_url=? AND r.attempt=? AND r.stage=? AND r.cancel=0 AND r.profile_hash=? AND r.identifier=?
             AND NOT EXISTS (SELECT 1 FROM order_up_delivery_prs o WHERE p.repository=o.repository AND p.pr_number=o.number AND o.merged_at IS NOT NULL)
             AND NOT EXISTS (SELECT 1 FROM runs other
                WHERE other.id!=r.id AND other.pr_url IS NOT NULL
                AND lower(rtrim(other.pr_url,'/'))=lower(r.pr_url)
                AND (other.created>=r.created OR (other.cancel=0 AND other.stage='pr_open')))
             AND NOT EXISTS (SELECT 1 FROM run_thread_events e
                WHERE e.run_id=r.id AND e.attempt=r.attempt
                AND e.kind IN ('superseded','replacement_linked'))
             AND NOT EXISTS (SELECT 1 FROM publication_claims c
                WHERE c.run_id!=r.id AND c.repository=p.repository COLLATE NOCASE AND c.branch=p.branch)
             AND NOT EXISTS (SELECT 1 FROM land_queue l
                WHERE ((p.repository=l.repository AND p.pr_number=l.pr_number) OR l.run_id=p.run_id)
                AND l.state IN ('queued','rebasing','verifying','waiting_checks','merging','blocked'))
             AND NOT EXISTS (SELECT 1 FROM git_queue g
                WHERE g.state IN ('queued','building','verifying','landing')
                AND ((g.target=p.target_id AND g.source_ref=p.branch)
                     OR json_extract(json_extract(g.request,'$.review_receipt'),'$.run_id')=p.run_id)))",
        )
        .bind(repository)
        .bind(number)
        .bind(expected.id)
        .bind(expected.published_branch)
        .bind(expected.published_head)
        .bind(expected.head)
        .bind(expected.pr_url)
        .bind(expected.attempt)
        .bind(expected.stage)
        .bind(expected.profile_hash)
        .bind(expected.identifier)
        .fetch_one(conn)
        .await?;
        if !reserved {
            return Err(
                OrderUpError::Conflict("PR ownership changed or landing is active".into()).into(),
            );
        }
        Ok(inserted == 1)
    }

    #[sole_writer::write(conn, _now)]
    pub async fn release_rejected_close(
        &self,
        run_id: String,
    ) -> std::result::Result<(), OrderWriteError> {
        sqlx::query("DELETE FROM pending_pr_closes WHERE run_id=?")
            .bind(run_id)
            .execute(conn)
            .await?;
        Ok(())
    }

    #[sole_writer::write(conn, now)]
    pub async fn enqueue_git(
        &self,
        request: GitEnqueue,
    ) -> std::result::Result<GitQueueEntry, OrderWriteError> {
        let proof = request.parse_review_receipt().ok();
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pending_pr_closes WHERE (target_id=? AND branch=?) OR run_id=?)
             OR EXISTS(SELECT 1 FROM runs r WHERE r.id=? AND
                (r.stage IN ('closed','merged') OR EXISTS (
                    SELECT 1 FROM order_up_delivery_prs d
                    WHERE lower(d.url)=lower(rtrim(r.pr_url,'/')) AND (d.closed_at IS NOT NULL OR d.merged_at IS NOT NULL))))",
        )
        .bind(&request.target)
        .bind(&request.source_ref)
        .bind(proof.as_ref().map(|p| &p.run_id))
        .bind(proof.as_ref().map(|p| &p.run_id))
        .fetch_one(&mut *conn)
        .await?;
        if blocked {
            return Err(OrderUpError::Conflict("PR closing or terminal".into()).into());
        }
        crate::git_queue::enqueue(conn, request, format_utc_seconds(now)).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn dequeue_git(&self, id: i64) -> std::result::Result<bool, OrderWriteError> {
        // Once landing intent is durable the push may already be in flight.
        let result = sqlx::query("UPDATE git_queue SET state='cancelled',updated_at=? WHERE id=? AND state IN ('queued','building','verifying')")
            .bind(format_utc_seconds(now)).bind(id).execute(conn).await?;
        Ok(result.rows_affected() == 1)
    }

    #[sole_writer::write(conn, now)]
    pub async fn advance_git(
        &self,
        from: GitQueueState,
        entry: GitQueueEntry,
    ) -> std::result::Result<bool, OrderWriteError> {
        crate::git_queue::advance(conn, from, entry, format_utc_seconds(now)).await
    }

    pub async fn enqueue_land_pr(
        &self,
        req: EnqueueLandRequest,
    ) -> std::result::Result<EnqueueLandOutcome, OrderWriteError> {
        let _guard = self
            .land_admission(&req.repository, req.pr_number)
            .try_lock_owned()
            .map_err(|_| {
                OrderWriteError::Domain(OrderUpError::InvalidInput(
                    "PR admission already in progress".into(),
                ))
            })?;
        self.enqueue_land_locked(req).await
    }

    #[sole_writer::write(conn, now)]
    async fn enqueue_land_locked(
        &self,
        req: EnqueueLandRequest,
    ) -> std::result::Result<EnqueueLandOutcome, OrderWriteError> {
        self.controller.enqueue_land_pr(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    #[tracing::instrument(skip_all, name = "db.land_state", fields(entry_id = req.id, state = ?req.state))]
    pub async fn update_land_queue_state(
        &self,
        req: UpdateLandQueueStateRequest,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .update_land_queue_state(conn, &req, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    #[tracing::instrument(skip_all, name = "db.land_state_cas", fields(entry_id = req.id, state = ?req.state))]
    pub async fn update_land_queue_state_if_effective_head(
        &self,
        req: UpdateLandQueueStateRequest,
        expected_effective_head: String,
    ) -> std::result::Result<LandQueueHeadGuardOutcome, OrderWriteError> {
        self.controller
            .update_land_queue_state_if_effective_head(conn, &req, &expected_effective_head, now)
            .await
    }

    /// Only the sole writer may turn final feedback evidence into merge
    /// intent. None means the ledger no longer authorizes this snapshot.
    #[sole_writer::write(conn, now)]
    pub async fn begin_feedback_guarded_merge(
        &self,
        req: UpdateLandQueueStateRequest,
        guard: FeedbackMergeGuard,
    ) -> std::result::Result<Option<LandQueueHeadGuardOutcome>, OrderWriteError> {
        if req.state != order_up_core::land_queue::LandQueueState::Merging
            || req.rebased_head.as_deref() != Some(guard.head.as_str())
        {
            return Err(
                OrderUpError::InvalidData("invalid guarded merge transition".into()).into(),
            );
        }
        let effective_head: Option<String> = sqlx::query_scalar(
            "SELECT COALESCE(rebased_head, queued_head) FROM land_queue
             WHERE id = ? AND state = 'waiting_checks'
             AND repository = ? COLLATE NOCASE AND pr_number = ?",
        )
        .bind(req.id)
        .bind(&guard.repository)
        .bind(
            i64::try_from(guard.pr_number)
                .map_err(|_| OrderUpError::InvalidData("invalid PR number".into()))?,
        )
        .fetch_optional(&mut *conn)
        .await?;
        let Some(actual_effective_head) = effective_head else {
            return Ok(Some(LandQueueHeadGuardOutcome::NotActive));
        };
        // Never apply a stale snapshot's hold to a replacement head.
        if actual_effective_head != guard.head {
            return Ok(Some(LandQueueHeadGuardOutcome::EffectiveHeadMismatch {
                actual_effective_head,
            }));
        }
        let authorized =
            crate::pr_advance::read_feedback_ledger(conn, &guard.repository, guard.pr_number)
                .await
                .is_ok_and(|ledger| guard.authorized(&ledger));
        if !authorized {
            return Ok(None);
        }
        Ok(Some(
            self.controller
                .update_land_queue_state_if_effective_head(conn, &req, &guard.head, now)
                .await?,
        ))
    }

    #[sole_writer::write(conn, _now)]
    #[tracing::instrument(skip_all, name = "db.land_setting_cas", fields(entry_id))]
    pub async fn set_setting_if_land_queue_effective_head(
        &self,
        entry_id: i64,
        expected_effective_head: String,
        key: String,
        value: Value,
    ) -> std::result::Result<LandQueueHeadGuardOutcome, OrderWriteError> {
        self.controller
            .set_setting_if_land_queue_effective_head(
                conn,
                entry_id,
                &expected_effective_head,
                &key,
                &value,
            )
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn resume_blocked_land_entry(
        &self,
        id: i64,
        base_branch: String,
        queued_head: String,
        stack_base: Option<String>,
        reason: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .resume_blocked_land_entry(
                conn,
                id,
                &base_branch,
                &queued_head,
                stack_base.as_deref(),
                &reason,
                now,
            )
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn requeue_dequeued_land_entry(
        &self,
        id: i64,
        queued_head: String,
        rebased_head: String,
        reason: String,
        max_recoveries: u32,
    ) -> std::result::Result<Option<u32>, OrderWriteError> {
        self.controller
            .requeue_dequeued_land_entry(
                conn,
                id,
                &queued_head,
                &rebased_head,
                &reason,
                max_recoveries,
                now,
            )
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn reconcile_dequeued_land_entry(
        &self,
        id: i64,
        new_state: order_up_core::land_queue::LandQueueState,
        rebased_head: Option<String>,
        reason: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .reconcile_dequeued_land_entry(
                conn,
                id,
                new_state,
                rebased_head.as_deref(),
                &reason,
                now,
            )
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn cancel_land_pr(
        &self,
        repository: String,
        pr_number: u64,
        reason: String,
    ) -> std::result::Result<Option<order_up_core::land_queue::LandQueueEntry>, OrderWriteError>
    {
        self.controller
            .cancel_land_pr(conn, &repository, pr_number, &reason, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_speculative_lane(
        &self,
        req: RecordSpeculativeLaneRequest,
    ) -> std::result::Result<Option<i64>, OrderWriteError> {
        self.controller
            .record_speculative_lane(conn, &req, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_verification_receipt(
        &self,
        req: RecordVerificationReceiptRequest,
    ) -> std::result::Result<Option<i64>, OrderWriteError> {
        self.controller
            .record_verification_receipt(conn, &req, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_review_check_hits(
        &self,
        target_id: String,
        hits: Vec<crate::review_checks::RecordReviewCheckHit>,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::review_checks::record_hits(conn, &target_id, &hits, now)
            .await
            .map_err(OrderWriteError::Domain)
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_coder_friction(
        &self,
        items: Vec<crate::coder_friction::RecordCoderFrictionRequest>,
    ) -> std::result::Result<usize, OrderWriteError> {
        crate::coder_friction::record_complaints(conn, &items, now)
            .await
            .map_err(OrderWriteError::Domain)
    }

    #[sole_writer::write(conn, now)]
    pub async fn mark_coder_friction_consolidated(
        &self,
        target_id: String,
        fingerprint: String,
        linked_issue_or_run: String,
    ) -> std::result::Result<u64, OrderWriteError> {
        crate::coder_friction::mark_consolidated(
            conn,
            &target_id,
            &fingerprint,
            &linked_issue_or_run,
            now,
        )
        .await
        .map_err(OrderWriteError::Domain)
    }

    #[sole_writer::write(conn, now)]
    pub async fn prune_expired_coder_friction(
        &self,
        target_id: String,
        retention_days: u32,
    ) -> std::result::Result<u64, OrderWriteError> {
        crate::coder_friction::prune_expired_uncorroborated(conn, &target_id, retention_days, now)
            .await
            .map_err(OrderWriteError::Domain)
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_phase_telemetry(
        &self,
        entries: Vec<RecordPhaseTelemetryRequest>,
    ) -> std::result::Result<u64, OrderWriteError> {
        self.controller
            .record_phase_telemetry(conn, &entries, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn update_speculative_lane_state(
        &self,
        id: i64,
        state: order_up_core::land_queue::SpeculativeLaneState,
        detail: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller
            .update_speculative_lane_state(conn, id, state, &detail, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn invalidate_speculative_lanes_for_entry(
        &self,
        entry_id: i64,
        detail: String,
    ) -> std::result::Result<u64, OrderWriteError> {
        self.controller
            .invalidate_speculative_lanes_for_entry(conn, entry_id, &detail, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn invalidate_interrupted_speculative_lanes(
        &self,
        detail: String,
    ) -> std::result::Result<u64, OrderWriteError> {
        self.controller
            .invalidate_interrupted_speculative_lanes(conn, &detail, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn invalidate_interrupted_speculative_lanes_for_repo(
        &self,
        repository: String,
        detail: String,
    ) -> std::result::Result<u64, OrderWriteError> {
        self.controller
            .invalidate_interrupted_speculative_lanes_for_repo(conn, &repository, &detail, now)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn upsert_delivery_pr(
        &self,
        req: UpsertDeliveryPrRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.upsert_delivery_pr(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn record_delivery_poll(
        &self,
        repository: String,
        number: i64,
        attempted: f64,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_delivery_poll(conn, &repository, number, attempted)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn record_delivery_rollout(
        &self,
        req: RecordDeliveryRolloutRequest,
    ) -> std::result::Result<bool, OrderWriteError> {
        self.controller.record_delivery_rollout(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn record_rollout_pr_links(
        &self,
        repository: String,
        revision: String,
        branch: String,
        urls: Vec<String>,
        next_lookup: f64,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_rollout_pr_links(conn, &repository, &revision, &branch, &urls, next_lookup)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn run_station_tick(
        &self,
        after_cursor: String,
        limit: usize,
        live_environments: Vec<String>,
    ) -> std::result::Result<StationTickOutcome, OrderWriteError> {
        self.controller
            .run_station_tick(conn, &after_cursor, limit, &live_environments, now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn run_offer_tick(
        &self,
        after_cursor: String,
        limit: usize,
    ) -> std::result::Result<OfferTickOutcome, OrderWriteError> {
        self.controller
            .run_offer_tick(conn, &after_cursor, limit, now)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn record_phase_activity(
        &self,
        req: PhaseActivityRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.record_phase_activity(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn clear_phase_activity(
        &self,
        req: PhaseActivityRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.clear_phase_activity(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn record_delivery_deployment(
        &self,
        req: RecordDeploymentRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.record_delivery_deployment(conn, &req).await
    }

    #[sole_writer::write(conn)]
    pub async fn record_browser_review_reply(
        &self,
        req: BrowserReviewReplyRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_browser_review_reply(conn, &req)
            .await
    }

    #[sole_writer::write(conn)]
    pub async fn record_browser_review_check(
        &self,
        req: BrowserReviewCheckRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller
            .record_browser_review_check(conn, &req)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_work_lesson(
        &self,
        req: RecordWorkLessonRequest,
    ) -> std::result::Result<String, OrderWriteError> {
        self.controller.record_work_lesson(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_work_lessons(
        &self,
        reqs: Vec<RecordWorkLessonRequest>,
    ) -> std::result::Result<Vec<String>, OrderWriteError> {
        self.controller.record_work_lessons(conn, &reqs, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn mark_work_lessons_consolidated(
        &self,
        lesson_ids: Vec<String>,
        consolidated_at: Option<String>,
    ) -> std::result::Result<u64, OrderWriteError> {
        self.controller
            .mark_work_lessons_consolidated(conn, &lesson_ids, consolidated_at.as_deref(), now)
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_eval_run(
        &self,
        req: RecordEvalRunRequest,
    ) -> std::result::Result<EvalRunRecord, OrderWriteError> {
        crate::evals::record_eval_run(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn cancel_in_progress_eval_runs(
        &self,
        reason: String,
    ) -> std::result::Result<u64, OrderWriteError> {
        crate::evals::cancel_in_progress_eval_runs(conn, &reason, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_session_usage(
        &self,
        req: RecordSessionUsageRequest,
    ) -> std::result::Result<String, OrderWriteError> {
        self.controller.record_session_usage(conn, &req, now).await
    }

    #[sole_writer::write(conn)]
    pub async fn claim_exit_interview(
        &self,
        candidate: crate::exit_interviews::Candidate,
        sampled: bool,
    ) -> std::result::Result<Option<String>, OrderWriteError> {
        let Some(authority) = crate::exit_interviews::Authority::current().await else {
            return Ok(None);
        };
        if authority.repository != candidate.repository
            || authority.forge_authority != candidate.forge_authority
            || !authority.permits(&candidate.target_id, &candidate.run_id)
        {
            return Ok(None);
        }
        Ok(crate::exit_interviews::claim(conn, &candidate, sampled).await?)
    }

    #[sole_writer::write(conn)]
    pub async fn finish_exit_interview(
        &self,
        evidence: String,
        candidate: crate::exit_interviews::Candidate,
        report: crate::exit_interviews::Report,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(crate::exit_interviews::finish(conn, &evidence, &candidate, report).await?)
    }

    #[sole_writer::write(conn)]
    pub async fn forget_exit_interviews(
        &self,
        authority: crate::exit_interviews::Authority,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(crate::exit_interviews::forget(conn, &authority).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_quality_score(
        &self,
        req: order_up_core::scorers::RecordQualityScoreRequest,
    ) -> std::result::Result<crate::scorers::RecordQualityScoreOutcome, OrderWriteError> {
        crate::scorers::record_quality_score_sql(conn, &req, now)
            .await
            .map_err(OrderWriteError::from)
    }

    #[sole_writer::write(conn, now)]
    pub async fn claim_quality_score_dispatch(
        &self,
        claim: crate::scorers::ClaimQualityScoreDispatchRequest,
    ) -> std::result::Result<crate::scorers::ClaimQualityScoreOutcome, OrderWriteError> {
        crate::scorers::claim_quality_score_dispatch_sql(conn, &claim, now)
            .await
            .map_err(OrderWriteError::from)
    }

    #[sole_writer::write(conn, now)]
    pub async fn finalize_quality_score_dispatch(
        &self,
        req: crate::scorers::FinalizeQualityScoreDispatchRequest,
    ) -> std::result::Result<crate::scorers::FinalizeQualityScoreOutcome, OrderWriteError> {
        crate::scorers::finalize_quality_score_dispatch_sql(conn, &req, now)
            .await
            .map_err(OrderWriteError::from)
    }

    #[sole_writer::write(conn, now)]
    pub async fn claim_next_pending_scorer_cleanup(
        &self,
        reconciler_owner: String,
        claim_ttl_secs: i64,
    ) -> std::result::Result<Option<crate::scorers::PendingScorerCleanup>, OrderWriteError> {
        crate::scorers::claim_next_pending_scorer_cleanup_sql(
            conn,
            &reconciler_owner,
            now,
            claim_ttl_secs,
        )
        .await
        .map_err(OrderWriteError::from)
    }

    #[sole_writer::write(conn, _now)]
    pub async fn mark_scorer_cleanup_complete(
        &self,
        id: String,
        lease_owner: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        crate::scorers::mark_scorer_cleanup_complete_sql(conn, &id, &lease_owner)
            .await
            .map_err(OrderWriteError::from)
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_empty_scorer_cleanup_lookup(
        &self,
        id: String,
        lease_owner: String,
        retry_delay_secs: i64,
        max_empty_attempts: u32,
    ) -> std::result::Result<bool, OrderWriteError> {
        crate::scorers::record_empty_scorer_cleanup_lookup_sql(
            conn,
            &id,
            &lease_owner,
            now,
            retry_delay_secs,
            max_empty_attempts,
        )
        .await
        .map_err(OrderWriteError::from)
    }

    #[sole_writer::write(conn, now)]
    pub async fn defer_failed_scorer_cleanup(
        &self,
        id: String,
        lease_owner: String,
        backoff_secs: i64,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::scorers::defer_failed_scorer_cleanup_sql(conn, &id, &lease_owner, now, backoff_secs)
            .await
            .map_err(OrderWriteError::from)
    }

    #[sole_writer::write(conn, _now)]
    pub async fn release_scorer_cleanup_claim(
        &self,
        id: String,
        lease_owner: String,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::scorers::release_scorer_cleanup_claim_sql(conn, &id, &lease_owner)
            .await
            .map_err(OrderWriteError::from)
    }

    #[cfg(any(test, feature = "test-support"))]
    #[sole_writer::write(conn, _now)]
    pub async fn drop_quality_scores_table_for_test(
        &self,
    ) -> std::result::Result<(), OrderWriteError> {
        sqlx::query("DROP TABLE IF EXISTS post_run_quality_scores")
            .execute(&mut *conn)
            .await
            .map_err(OrderWriteError::from)?;
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    #[sole_writer::write(conn, _now)]
    pub async fn clear_scorer_cleanup_schedule_for_test(
        &self,
    ) -> std::result::Result<(), OrderWriteError> {
        sqlx::query(
            "UPDATE post_run_quality_scores SET next_cleanup_at = NULL WHERE cleanup_pending = 1",
        )
        .execute(&mut *conn)
        .await
        .map_err(OrderWriteError::from)?;
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    #[sole_writer::write(conn, _now)]
    pub async fn set_run_pr_url_for_test(
        &self,
        run_id: String,
        pr_url: String,
    ) -> std::result::Result<(), OrderWriteError> {
        let url_write = crate::controller_store::PrUrlWrite::begin(conn, &run_id).await?;
        sqlx::query("UPDATE runs SET pr_url = ? WHERE id = ?")
            .bind(&pr_url)
            .bind(&run_id)
            .execute(&mut *conn)
            .await
            .map_err(OrderWriteError::from)?;
        url_write.finish(conn, &self.controller).await?;
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    #[sole_writer::write(conn, _now)]
    pub async fn exec_raw_sql_for_test(
        &self,
        sql: String,
    ) -> std::result::Result<(), OrderWriteError> {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&mut *conn)
            .await
            .map_err(OrderWriteError::from)?;
        Ok(())
    }

    #[sole_writer::write(conn, now)]
    pub async fn append_attempt_events(
        &self,
        run_id: String,
        attempt: i64,
        events: Vec<crate::harness::RecordAttemptEventRequest>,
    ) -> std::result::Result<usize, OrderWriteError> {
        crate::harness::append_attempt_events(conn, &run_id, attempt, &events, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn append_remote_coder_events(
        &self,
        run_id: String,
        attempt: i64,
        agent_id: String,
        events: Vec<crate::harness::RecordAttemptEventRequest>,
    ) -> std::result::Result<usize, OrderWriteError> {
        crate::harness::append_coder_events(conn, &run_id, attempt, &events, now, Some(&agent_id))
            .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_run_checkpoint(
        &self,
        req: crate::harness::RecordRunCheckpointRequest,
    ) -> std::result::Result<Option<String>, OrderWriteError> {
        crate::harness::record_run_checkpoint(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn update_checkpoint_verification(
        &self,
        checkpoint_id: String,
        verification_status: String,
        invalidation_reason: Option<String>,
    ) -> std::result::Result<bool, OrderWriteError> {
        crate::harness::update_checkpoint_verification(
            conn,
            &checkpoint_id,
            &verification_status,
            invalidation_reason.as_deref(),
            now,
        )
        .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_verifier_stage_receipt(
        &self,
        req: crate::harness::RecordVerifierStageReceiptRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::harness::record_verifier_stage_receipt(conn, &req, now).await
    }

    #[sole_writer::write(conn, now)]
    pub async fn queue_auto_recovery(
        &self,
        req: crate::harness::QueueAutoRecoveryRequest,
    ) -> std::result::Result<bool, OrderWriteError> {
        crate::harness::queue_auto_recovery(conn, &req, now).await
    }

    // --- Controller read-pool conveniences ---

    pub async fn list_unsent_outbox(&self, limit: i64) -> order_up_core::Result<Vec<OutboxRow>> {
        self.controller
            .list_unsent_outbox(self.db.readers(), limit)
            .await
    }

    pub async fn runs_in_stages(&self, stages: &[&str]) -> order_up_core::Result<Vec<RunRow>> {
        self.controller
            .runs_in_stages(self.db.readers(), stages)
            .await
    }

    pub async fn coding_session(
        &self,
        run_id: &str,
        attempt: i64,
    ) -> order_up_core::Result<Option<CodingSessionRow>> {
        self.controller
            .coding_session(self.db.readers(), run_id, attempt)
            .await
    }

    pub async fn rounds_for_run_kind(
        &self,
        run_id: &str,
        kind: &str,
    ) -> order_up_core::Result<Vec<RoundRow>> {
        self.controller
            .rounds_for_run_kind(self.db.readers(), run_id, kind)
            .await
    }

    pub async fn run_provider_assignments(
        &self,
    ) -> order_up_core::Result<
        std::collections::BTreeMap<(String, i64), crate::controller_store::RunProviderAssignment>,
    > {
        self.controller
            .run_provider_assignments(self.db.readers())
            .await
    }

    pub async fn pending_coder_cleanups(
        &self,
    ) -> order_up_core::Result<Vec<PendingCoderCleanupRow>> {
        self.controller
            .pending_coder_cleanups(self.db.readers())
            .await
    }

    pub(crate) async fn is_unlaunched_over_limit_coder_cleanup(
        &self,
        run_id: &str,
        attempt: i64,
        session: &str,
    ) -> order_up_core::Result<bool> {
        self.controller
            .is_unlaunched_over_limit_coder_cleanup(self.db.readers(), run_id, attempt, session)
            .await
    }

    pub async fn coding_slots_used(&self) -> order_up_core::Result<usize> {
        self.controller.coding_slots_used(self.db.readers()).await
    }

    pub async fn daily_starts_count(&self, utc_day_prefix: &str) -> order_up_core::Result<usize> {
        self.controller
            .daily_starts_count(self.db.readers(), utc_day_prefix)
            .await
    }

    pub async fn publication_claim(
        &self,
        run_id: &str,
    ) -> order_up_core::Result<Option<PublicationClaimRow>> {
        self.controller
            .publication_claim(self.db.readers(), run_id)
            .await
    }

    pub async fn all_publication_claims(&self) -> order_up_core::Result<Vec<PublicationClaimRow>> {
        self.controller
            .all_publication_claims(self.db.readers())
            .await
    }

    pub async fn next_due_abandoned_publication(
        &self,
        checked_before_unix: f64,
    ) -> order_up_core::Result<Option<AbandonedPublicationRow>> {
        self.controller
            .next_due_abandoned_publication(self.db.readers(), checked_before_unix)
            .await
    }

    pub async fn due_rollout_commits(
        &self,
        now_unix: f64,
        limit: i64,
    ) -> order_up_core::Result<Vec<(String, String, String, f64)>> {
        self.controller
            .due_rollout_commits(self.db.readers(), now_unix, limit)
            .await
    }

    pub async fn setting_value(&self, key: &str) -> order_up_core::Result<Option<Value>> {
        self.controller.setting_value(self.db.readers(), key).await
    }

    pub async fn daily_quality_scorer_usage(
        &self,
        target_id: &str,
        utc_day_prefix: &str,
    ) -> order_up_core::Result<crate::scorers::DailyScorerUsage> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        crate::scorers::daily_quality_scorer_usage_sql(&mut conn, target_id, utc_day_prefix).await
    }

    pub async fn list_quality_scorer_candidates(
        &self,
        target_id: &str,
        expected_repository: &str,
        expected_forge_authority: Option<&str>,
        since_iso: &str,
        rubric_keys: &[(String, String)],
        limit: i64,
    ) -> order_up_core::Result<Vec<crate::scorers::QualityScorerCandidate>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        crate::scorers::list_quality_scorer_candidates_sql(
            &mut conn,
            target_id,
            expected_repository,
            expected_forge_authority,
            since_iso,
            rubric_keys,
            limit,
        )
        .await
    }

    pub async fn list_pending_scorer_cleanups(
        &self,
        limit: i64,
    ) -> order_up_core::Result<Vec<crate::scorers::PendingScorerCleanup>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        crate::scorers::list_pending_scorer_cleanups_sql(&mut conn, self.now(), limit).await
    }

    pub async fn list_active_scorer_schema_paths(
        &self,
        limit: i64,
    ) -> order_up_core::Result<(std::collections::BTreeSet<String>, bool)> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        crate::scorers::list_active_scorer_schema_paths_sql(&mut conn, limit).await
    }

    pub async fn count_all_pending_scorer_cleanups(&self) -> order_up_core::Result<usize> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        crate::scorers::count_all_pending_scorer_cleanups_sql(&mut conn).await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn scorer_cleanup_attempts_for_test(&self, id: &str) -> order_up_core::Result<u32> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        let val: i64 =
            sqlx::query_scalar("SELECT cleanup_attempts FROM post_run_quality_scores WHERE id = ?")
                .bind(id)
                .fetch_one(&mut *conn)
                .await
                .map_err(|e| OrderUpError::Database(e.to_string()))?;
        Ok(val.max(0) as u32)
    }

    pub async fn list_quality_scores(
        &self,
        filter: &crate::scorers::ListQualityScoresFilter,
    ) -> order_up_core::Result<Vec<order_up_core::scorers::QualityScoreRecord>> {
        let mut conn = self
            .db
            .readers()
            .acquire()
            .await
            .map_err(|e| OrderUpError::Database(e.to_string()))?;
        crate::scorers::list_quality_scores_sql(&mut conn, filter).await
    }

    pub async fn setting_typed<T: serde::de::DeserializeOwned>(
        &self,
        key: &order_up_core::settings::SettingKey<T>,
    ) -> order_up_core::Result<Option<T>> {
        self.controller.setting_typed(self.db.readers(), key).await
    }

    pub async fn verifier_deferrals(&self) -> order_up_core::Result<BTreeMap<(String, i64), f64>> {
        self.controller.verifier_deferrals(self.db.readers()).await
    }

    pub async fn full_verification_pass_detail(
        &self,
        run_id: &str,
        attempt: i64,
        head: &str,
    ) -> order_up_core::Result<Option<String>> {
        self.controller
            .full_verification_pass_detail(self.db.readers(), run_id, attempt, head)
            .await
    }

    pub async fn passing_review_detail(
        &self,
        run_id: &str,
        attempt: i64,
        head: &str,
    ) -> order_up_core::Result<Option<String>> {
        self.controller
            .passing_review_detail(self.db.readers(), run_id, attempt, head)
            .await
    }

    pub async fn pr_evidence_records(
        &self,
        run_id: &str,
        attempt: i64,
        head: &str,
    ) -> order_up_core::Result<crate::controller_store::PrEvidenceRecords> {
        self.controller
            .pr_evidence_records(self.db.readers(), run_id, attempt, head, None)
            .await
    }

    /// Like [`Self::pr_evidence_records`], but restricted to one verifier execution
    /// generation. Use this when the result authorizes an action rather than a
    /// rendering, so a later generation's evidence cannot stand in for this one.
    pub async fn pr_evidence_records_at_generation(
        &self,
        run_id: &str,
        attempt: i64,
        head: &str,
        generation: i64,
    ) -> order_up_core::Result<crate::controller_store::PrEvidenceRecords> {
        self.controller
            .pr_evidence_records(self.db.readers(), run_id, attempt, head, Some(generation))
            .await
    }

    pub async fn owner_decisions(
        &self,
        issue_ref: &str,
    ) -> order_up_core::Result<Vec<crate::controller_store::OwnerDecision>> {
        self.controller
            .owner_decisions(self.db.readers(), issue_ref)
            .await
    }

    pub async fn review_revision_detail(
        &self,
        run_id: &str,
        from_attempt: i64,
    ) -> order_up_core::Result<Option<String>> {
        self.controller
            .review_revision_detail(self.db.readers(), run_id, from_attempt)
            .await
    }

    pub async fn land_conflict_detail(
        &self,
        run_id: &str,
        from_attempt: i64,
    ) -> order_up_core::Result<Option<String>> {
        self.controller
            .land_conflict_detail(self.db.readers(), run_id, from_attempt)
            .await
    }

    pub async fn active_land_conflict(
        &self,
        run_id: &str,
    ) -> order_up_core::Result<Option<(i64, String)>> {
        self.controller
            .active_land_conflict(self.db.readers(), run_id)
            .await
    }

    pub async fn retry_budgets(
        &self,
        limits: order_up_core::config::Limits,
    ) -> order_up_core::Result<order_up_core::model::RetryBudgets> {
        crate::controller_store::retry_budgets(self.db.readers(), limits).await
    }
    pub async fn retry_counts(
        &self,
        id: &str,
    ) -> order_up_core::Result<order_up_core::model::RetryCounts> {
        crate::controller_store::retry_counts(self.db.readers(), id).await
    }

    pub async fn count_land_conflicts(&self, run_id: &str) -> order_up_core::Result<i64> {
        self.controller
            .count_land_conflicts(self.db.readers(), run_id)
            .await
    }

    pub async fn prior_review_details_for_run(
        &self,
        run_id: &str,
        limit: i64,
    ) -> order_up_core::Result<Vec<(String, String)>> {
        self.controller
            .prior_review_details_for_run(self.db.readers(), run_id, limit)
            .await
    }

    pub async fn pr_flake_check_retry_after(
        &self,
        run_id: &str,
        attempt: i64,
        head: &str,
        check_id: i64,
        job_attempt: i64,
    ) -> order_up_core::Result<Option<f64>> {
        self.controller
            .pr_flake_check_retry_after(
                self.db.readers(),
                run_id,
                attempt,
                head,
                check_id,
                job_attempt,
            )
            .await
    }

    pub async fn pr_flake_proposal(
        &self,
        source: &str,
    ) -> order_up_core::Result<Option<PrFlakeProposalRow>> {
        self.controller
            .pr_flake_proposal(self.db.readers(), source)
            .await
    }

    pub async fn due_pr_flake_proposals(
        &self,
        now_unix: f64,
    ) -> order_up_core::Result<Vec<PrFlakeProposalRow>> {
        self.controller
            .due_pr_flake_proposals(self.db.readers(), now_unix)
            .await
    }

    pub async fn latest_passing_review_by_patch_id(
        &self,
        run_id: &str,
        patch_id: &str,
    ) -> order_up_core::Result<Option<order_up_core::land_queue::ChangeIdentityRecord>> {
        self.controller
            .latest_passing_review_by_patch_id(self.db.readers(), run_id, patch_id)
            .await
    }

    pub async fn change_identity_for_head(
        &self,
        run_id: &str,
        attempt: i64,
        head: &str,
    ) -> order_up_core::Result<Option<order_up_core::land_queue::ChangeIdentityRecord>> {
        self.controller
            .change_identity_for_head(self.db.readers(), run_id, attempt, head)
            .await
    }

    pub async fn get_land_queue_entry(
        &self,
        id: i64,
    ) -> order_up_core::Result<Option<order_up_core::land_queue::LandQueueEntry>> {
        self.controller
            .get_land_queue_entry(self.db.readers(), id)
            .await
    }

    pub async fn active_land_queue(
        &self,
    ) -> order_up_core::Result<Vec<order_up_core::land_queue::LandQueueEntry>> {
        self.controller.active_land_queue(self.db.readers()).await
    }

    pub async fn latest_land_entry_for_pr(
        &self,
        repository: &str,
        pr_number: u64,
    ) -> order_up_core::Result<Option<order_up_core::land_queue::LandQueueEntry>> {
        self.controller
            .latest_land_entry_for_pr(self.db.readers(), repository, pr_number)
            .await
    }

    pub async fn recent_dequeued_land_queue(
        &self,
        limit: i64,
    ) -> order_up_core::Result<Vec<order_up_core::land_queue::LandQueueEntry>> {
        self.controller
            .recent_dequeued_land_queue(self.db.readers(), limit)
            .await
    }

    pub async fn latest_passed_speculative_lane(
        &self,
        entry_id: i64,
    ) -> order_up_core::Result<Option<order_up_core::land_queue::SpeculativeLaneRecord>> {
        self.controller
            .latest_passed_speculative_lane(self.db.readers(), entry_id)
            .await
    }

    pub async fn latest_verification_receipt(
        &self,
        target_id: &str,
        base_sha: &str,
        tree_sha: &str,
        policy_hash: &str,
        profile_hash: &str,
    ) -> order_up_core::Result<Option<order_up_core::land_queue::VerificationReceipt>> {
        self.controller
            .latest_verification_receipt(
                self.db.readers(),
                target_id,
                base_sha,
                tree_sha,
                policy_hash,
                profile_hash,
            )
            .await
    }

    pub async fn list_work_lessons(
        &self,
        target_id: Option<&str>,
        unconsolidated_only: bool,
        limit: i64,
    ) -> order_up_core::Result<Vec<WorkLesson>> {
        self.controller
            .list_work_lessons(self.db.readers(), target_id, unconsolidated_only, limit)
            .await
    }

    pub async fn summarize_work_lessons(
        &self,
        target_id: Option<&str>,
        unconsolidated_only: bool,
    ) -> order_up_core::Result<WorkLessonSummary> {
        self.controller
            .summarize_work_lessons(self.db.readers(), target_id, unconsolidated_only)
            .await
    }

    pub async fn build_consolidation_brief(
        &self,
        target_id: Option<&str>,
        limit: i64,
    ) -> order_up_core::Result<ConsolidationBrief> {
        self.read_handle()
            .consolidation_brief_at(target_id, limit, self.now())
            .await
    }

    pub async fn run_session_usage(
        &self,
        run_id: &str,
        attempt: i64,
    ) -> order_up_core::Result<Vec<order_up_core::usage::SessionUsageRecord>> {
        self.controller
            .run_session_usage(self.db.readers(), run_id, attempt)
            .await
    }

    pub async fn count_failed_verification_rounds(
        &self,
        run_id: &str,
    ) -> order_up_core::Result<u64> {
        self.controller
            .count_failed_verification_rounds(self.db.readers(), run_id)
            .await
    }

    pub async fn summarize_session_usage(
        &self,
        target_id: Option<&str>,
    ) -> order_up_core::Result<order_up_core::usage::SessionUsageSummary> {
        self.read_handle().summarize_session_usage(target_id).await
    }

    pub async fn list_attempt_events(
        &self,
        run_id: &str,
        attempt: Option<i64>,
        limit: i64,
    ) -> order_up_core::Result<Vec<crate::harness::AttemptEventRow>> {
        self.read_handle()
            .list_attempt_events(run_id, attempt, limit)
            .await
    }

    pub async fn latest_attempt_recover_event(
        &self,
        run_id: &str,
        attempt: i64,
    ) -> order_up_core::Result<Option<crate::harness::AttemptEventRow>> {
        self.read_handle()
            .latest_attempt_recover_event(run_id, attempt)
            .await
    }

    pub async fn latest_run_checkpoint(
        &self,
        run_id: &str,
        max_attempt: Option<i64>,
    ) -> order_up_core::Result<Option<crate::harness::RunCheckpointRow>> {
        self.read_handle()
            .latest_run_checkpoint(run_id, max_attempt)
            .await
    }

    pub async fn list_run_checkpoints(
        &self,
        run_id: &str,
        limit: i64,
    ) -> order_up_core::Result<Vec<crate::harness::RunCheckpointRow>> {
        self.read_handle().list_run_checkpoints(run_id, limit).await
    }

    pub async fn list_verifier_stage_receipts(
        &self,
        run_id: &str,
        head: &str,
        tree: &str,
        stage_hash: &str,
        phase: &str,
    ) -> order_up_core::Result<Vec<crate::harness::VerifierStageReceiptRow>> {
        self.read_handle()
            .list_verifier_stage_receipts(run_id, head, tree, stage_hash, phase)
            .await
    }

    // --- Durable journaled operations (crash-safe replay via order-splits.wal) ---

    /// Submits a durable command to `sole-writer`'s WAL journal under its
    /// deterministic operation ID. Returns the durable [`Receipt`].
    pub async fn submit_durable_split(
        &self,
        command: DurableSplitCommand,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        let op_id = command.operation_id();
        let payload = command.encode().map_err(|_| SubmitError::Invalid)?;
        let receipt = self.db.mutations().durable().submit(op_id, payload).await?;
        Ok(receipt)
    }

    /// Queries the status of a previously submitted durable operation (both pending
    /// in-memory journal entries and committed `write_operation_receipts`).
    pub async fn durable_operation_status(&self, operation_id: Uuid) -> Result<Option<Receipt>> {
        self.db.mutations().durable().status(operation_id).await
    }

    /// Alias for [`Self::durable_operation_status`].
    pub async fn durable_split_status(&self, operation_id: Uuid) -> Result<Option<Receipt>> {
        self.durable_operation_status(operation_id).await
    }

    pub async fn begin_split(
        &self,
        req: BeginSplitRequest,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        let cmd = DurableSplitCommand::BeginSplit(req.clone());
        if self
            .durable_operation_status(cmd.operation_id())
            .await
            .ok()
            .flatten()
            .is_some()
        {
            return self.submit_and_wait_durable(cmd).await;
        }
        // Pre-flight stateless and read-only checks before journaling so invalid
        // user input or missing targets never poison `write_operation_receipts`
        // for `{order_id}/{expected_rev}/begin`.
        order_up_core::amendments::validate_kind_name(&req.kind)?;
        order_up_core::amendments::validate_reason(&req.reason)?;
        order_up_core::amendments::validate_split_fields(&req.title, req.description.as_deref())?;
        if cmd.encode().is_err() {
            return Err(OrderWriteError::Domain(OrderUpError::InvalidInput(
                "The split request is too large for the durable journal; shorten the description or reason."
                    .to_owned(),
            )));
        }
        let read = self.read_handle();
        let order = read
            .order(&req.order_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound("Order not found".to_owned()))?;
        let existing = read
            .order_splits(&req.order_id)
            .await?
            .into_iter()
            .find(|r| r.rev == req.expected_rev);
        if existing.is_none() {
            if order.state != order_up_core::model::OrderState::Open
                || order.route_rev != req.expected_rev
            {
                return Err(OrderWriteError::Domain(OrderUpError::RouteMoved(format!(
                    "The order's route is no longer at revision {}. Refresh the order and amend it again.",
                    req.expected_rev
                ))));
            }
            if !read.has_usable_kind(&req.kind).await? {
                return Err(OrderWriteError::Domain(OrderUpError::NotFound(format!(
                    "No usable kind is named {}.",
                    req.kind
                ))));
            }
        }
        self.submit_and_wait_durable(cmd).await
    }

    pub async fn record_split_issue(
        &self,
        req: RecordSplitIssueRequest,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        self.submit_and_wait_durable(DurableSplitCommand::RecordSplitIssue(req))
            .await
    }

    pub async fn finish_split(
        &self,
        req: FinishSplitRequest,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        let cmd = DurableSplitCommand::FinishSplit(req.clone());
        if self
            .durable_operation_status(cmd.operation_id())
            .await
            .ok()
            .flatten()
            .is_some()
        {
            return self.submit_and_wait_durable(cmd).await;
        }
        // Pre-flight stateless and read-only checks before journaling so invalid
        // inputs never poison `write_operation_receipts` for `{order_id}/{expected_rev}/finish`.
        order_up_core::amendments::validate_reason(&req.reason)?;
        if cmd.encode().is_err() {
            return Err(OrderWriteError::Domain(OrderUpError::InvalidInput(
                "The split finish request is too large for the durable journal; shorten the reason."
                    .to_owned(),
            )));
        }
        let read = self.read_handle();
        let existing = read
            .order_splits(&req.order_id)
            .await?
            .into_iter()
            .find(|r| r.rev == req.expected_rev);
        if let Some(receipt) = existing {
            if receipt.status == "abandoned" {
                return Err(OrderWriteError::Domain(OrderUpError::Conflict(format!(
                    "Split at revision {} was abandoned.",
                    req.expected_rev
                ))));
            }
            if receipt.status != "done" {
                let order = read
                    .order(&req.order_id)
                    .await?
                    .ok_or_else(|| OrderUpError::NotFound("Order not found".to_owned()))?;
                if order.state != order_up_core::model::OrderState::Open
                    || order.route_rev != req.expected_rev
                {
                    return Err(OrderWriteError::Domain(OrderUpError::RouteMoved(format!(
                        "The order's route is no longer at revision {}. Refresh the order and amend it again.",
                        req.expected_rev
                    ))));
                }
            }
        } else {
            return Err(OrderWriteError::Domain(OrderUpError::NotFound(format!(
                "No split receipt found for revision {}",
                req.expected_rev
            ))));
        }
        self.submit_and_wait_durable(cmd).await
    }

    pub async fn enqueue_outbox_durable(
        &self,
        req: EnqueueOutboxRequest,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        self.submit_and_wait_durable(DurableSplitCommand::EnqueueOutbox(req))
            .await
    }

    pub async fn mark_outbox_sent_durable(
        &self,
        outbox_id: i64,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        self.submit_and_wait_durable(DurableSplitCommand::MarkOutboxSent(MarkOutboxSentRequest {
            outbox_id,
        }))
        .await
    }

    pub async fn claim_publication_durable(
        &self,
        req: ClaimPublicationRequest,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        let cmd = DurableSplitCommand::ClaimPublication(req.clone());
        if self
            .durable_operation_status(cmd.operation_id())
            .await
            .map_err(|_| OrderWriteError::Write(WriteError::OutcomeUnknown))?
            .is_none()
        {
            self.preflight_publication_claim(&req).await?;
        }
        let receipt = self.submit_and_wait_durable(cmd).await?;
        // A successful replay skips the durable command handler. Serialize
        // admission with close reservation even if another caller journaled
        // the same operation between our preflight and submission.
        self.validate_publication_claim(req).await?;
        Ok(receipt)
    }

    async fn preflight_publication_claim(
        &self,
        req: &ClaimPublicationRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        let run = self
            .read_handle()
            .run_by_id(&req.run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))?;
        {
            let mut conn = self.readers().acquire().await?;
            self.controller
                .ensure_publication_admission(&mut conn, &run, &req.repository, &req.branch)
                .await?;
        }
        // Pre-flight run stage check before journaling so a stale/wrong-stage call
        // never permanently poisons `pub-claim:{run_id}/{head}` in `write_operation_receipts`.
        if run.is_cancelled() {
            if run.stage == "publishing" {
                return Err(OrderWriteError::Domain(OrderUpError::Conflict(
                    "Inspect the interrupted publication on GitHub before resuming it.".to_owned(),
                )));
            }
            return Err(OrderWriteError::Domain(OrderUpError::InvalidInput(
                "Run stopped by the owner".to_owned(),
            )));
        }
        if !matches!(
            run.stage.as_str(),
            "publish_queued" | "publication_retry" | "publishing"
        ) {
            return Err(OrderWriteError::Domain(OrderUpError::Conflict(
                "This publication request is no longer current".to_owned(),
            )));
        }
        Ok(())
    }

    #[sole_writer::write(conn, _now)]
    async fn validate_publication_claim(
        &self,
        req: ClaimPublicationRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        self.controller.validate_publication_claim(conn, &req).await
    }

    pub async fn complete_publication_durable(
        &self,
        req: CompletePublicationRequest,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        let cmd = DurableSplitCommand::CompletePublication(req.clone());
        if self
            .durable_operation_status(cmd.operation_id())
            .await
            .ok()
            .flatten()
            .is_some()
        {
            return self.submit_and_wait_durable(cmd).await;
        }
        if self.read_handle().run_by_id(&req.run_id).await?.is_none() {
            return Err(OrderWriteError::Domain(OrderUpError::NotFound(format!(
                "run `{}` not found",
                req.run_id
            ))));
        }
        self.submit_and_wait_durable(cmd).await
    }

    pub async fn abandon_publication_durable(
        &self,
        req: AbandonPublicationRequest,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        let cmd = DurableSplitCommand::AbandonPublication(req.clone());
        if self
            .durable_operation_status(cmd.operation_id())
            .await
            .ok()
            .flatten()
            .is_some()
        {
            return self.submit_and_wait_durable(cmd).await;
        }
        // Pre-flight reason and claim/stage validation before journaling so a short
        // reason or premature call never permanently poisons `pub-abandon:{run_id}/{head}`.
        let reason = req.reason.trim();
        if reason.len() < 8 || reason.len() > 500 {
            return Err(OrderWriteError::Domain(OrderUpError::InvalidInput(
                "Record how the operator confirmed the original write is no longer pending"
                    .to_owned(),
            )));
        }
        let claim = self.publication_claim(&req.run_id).await?.ok_or_else(|| {
            OrderUpError::InvalidInput(
                "Select the uncertain publication and its exact verified commit".to_owned(),
            )
        })?;
        let run = self
            .read_handle()
            .run_by_id(&req.run_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))?;
        if claim.head != req.head || run.stage != "publication_attention" {
            return Err(OrderWriteError::Domain(OrderUpError::InvalidInput(
                "Select the uncertain publication and its exact verified commit".to_owned(),
            )));
        }
        self.submit_and_wait_durable(cmd).await
    }

    async fn submit_and_wait_durable(
        &self,
        command: DurableSplitCommand,
    ) -> std::result::Result<Receipt, OrderWriteError> {
        let mut commits = self.subscribe_commits();
        let mut receipt = self.submit_durable_split(command).await?;
        let deadline = tokio::time::Instant::now() + self.queue_wait;
        while receipt.state == DurableState::Queued {
            if tokio::time::Instant::now() >= deadline {
                return Err(OrderWriteError::Write(WriteError::OutcomeUnknown));
            }
            if !matches!(
                tokio::time::timeout_at(deadline, commits.changed()).await,
                Ok(Ok(()))
            ) {
                return Err(OrderWriteError::Write(WriteError::OutcomeUnknown));
            }
            match self.durable_operation_status(receipt.operation_id).await {
                Ok(Some(next)) => receipt = next,
                Ok(None) => {}
                Err(_) => return Err(OrderWriteError::Write(WriteError::OutcomeUnknown)),
            }
        }
        if receipt.state == DurableState::Rejected {
            let code = receipt.error_code.as_deref().unwrap_or("rejected");
            return Err(match code {
                "route_moved" => OrderWriteError::Domain(OrderUpError::RouteMoved(
                    "The order's route moved before the durable operation applied. Refresh the order."
                        .to_owned(),
                )),
                "conflict" => OrderWriteError::Domain(OrderUpError::Conflict(
                    "The durable operation conflicts with existing state.".to_owned(),
                )),
                "not_found" => OrderWriteError::Domain(OrderUpError::NotFound(
                    "Target record not found.".to_owned(),
                )),
                "forbidden" => OrderWriteError::Domain(OrderUpError::Forbidden(
                    "Actor is not permitted for this operation.".to_owned(),
                )),
                "config" => OrderWriteError::Domain(OrderUpError::Config(
                    "Durable operation rejected by configuration.".to_owned(),
                )),
                "failed" => OrderWriteError::Domain(OrderUpError::Database(
                    "Durable operation failed after retries.".to_owned(),
                )),
                _ => OrderWriteError::Domain(OrderUpError::InvalidInput(format!(
                    "Durable operation rejected ({code})."
                ))),
            });
        }
        Ok(receipt)
    }

    /// Commit the owner record and derived verifier/cleanup events atomically.
    #[sole_writer::write(conn, now)]
    pub async fn record_sandbox_update(
        &self,
        attempt: order_up_core::sandbox::SandboxAttempt,
        update: order_up_core::sandbox::SandboxUpdate,
    ) -> std::result::Result<(), OrderWriteError> {
        let ns = now.unix_timestamp_nanos().clamp(0, i64::MAX as i128) as i64;
        crate::sandbox_receipts::record(conn, &attempt, &update, ns).await
    }

    /// Appends a validated, authorized batch of controller events and applies
    /// their interval, claim, capacity and test-case projections atomically.
    #[sole_writer::write(conn, now)]
    pub async fn ingest_controller_events(
        &self,
        batch: crate::controller_events::AuthorizedBatch,
    ) -> std::result::Result<crate::controller_events::BatchAck, OrderWriteError> {
        let received_at_ns = now.unix_timestamp_nanos().clamp(0, i64::MAX as i128) as i64;
        Ok(batch.ingest(conn, received_at_ns).await?)
    }

    /// Records the GitHub Actions jobs the controller observed on one poll as
    /// `observer = 'gate'` events. Idempotent per job and phase; callers treat
    /// failure as non-fatal telemetry loss.
    #[sole_writer::write(conn, now)]
    pub async fn record_observed_gate_jobs(
        &self,
        batch: crate::controller_events::ObservedGateBatch,
    ) -> std::result::Result<crate::controller_events::ObservedAck, OrderWriteError> {
        let now_ns = now.unix_timestamp_nanos().clamp(0, i64::MAX as i128) as i64;
        Ok(crate::controller_events::observed_record(conn, &batch, now_ns).await?)
    }

    /// Records a periodic Kubernetes namespace snapshot (`capacity_samples` and
    /// active Sandboxes / SandboxClaims) as idempotent `observer = 'controller'`
    /// events so remote Builder, Health and Fleet views stay fresh without
    /// hitting the Kubernetes API on page loads.
    #[sole_writer::write(conn, now)]
    pub async fn record_cluster_observation(
        &self,
        obs: crate::controller_events::ClusterObservation,
    ) -> std::result::Result<crate::controller_events::ClusterObservationAck, OrderWriteError> {
        let now_ns = now.unix_timestamp_nanos().clamp(0, i64::MAX as i128) as i64;
        Ok(crate::controller_events::cluster_record(conn, &obs, now_ns).await?)
    }

    /// Mints a scoped observer bearer token for `POST /api/v1/events` or
    /// `POST /api/v1/job-events`.
    #[sole_writer::write(conn, now)]
    pub async fn mint_observer_token(
        &self,
        observer: crate::controller_events::Observer,
        repo: String,
        run_id: Option<String>,
        attempt: Option<i64>,
        capability: crate::controller_events::TokenCapability,
        ttl_seconds: Option<i64>,
    ) -> std::result::Result<crate::controller_events::MintedObserverToken, OrderWriteError> {
        let created_at = format_utc_seconds(now);
        let expires_at = match ttl_seconds {
            Some(secs) if secs > 0 => {
                let expiry = now
                    .checked_add(time::Duration::seconds(secs))
                    .ok_or_else(|| {
                        OrderWriteError::Domain(OrderUpError::InvalidInput(
                            "ttl_seconds overflows timestamp range".to_owned(),
                        ))
                    })?;
                Some(format_utc_seconds(expiry))
            }
            Some(_) => {
                return Err(OrderWriteError::Domain(OrderUpError::InvalidInput(
                    "ttl_seconds must be positive".to_owned(),
                )));
            }
            None => None,
        };
        Ok(crate::controller_events::mint_token(
            conn,
            crate::controller_events::MintTokenParams {
                observer,
                repo: &repo,
                run_id: run_id.as_deref(),
                attempt,
                capability,
                expires_at: expires_at.as_deref(),
                created_at: &created_at,
            },
        )
        .await?)
    }

    /// Revokes all active observer bearer tokens bound to `run_id` (and optionally
    /// `attempt`). Called when a coding sandbox launch fails or an attempt ends.
    #[sole_writer::write(conn, now)]
    pub async fn revoke_observer_tokens_for_run(
        &self,
        run_id: String,
        attempt: Option<i64>,
    ) -> std::result::Result<u64, OrderWriteError> {
        let revoked_at = format_utc_seconds(now);
        Ok(
            crate::controller_events::revoke_tokens_for_run(conn, &run_id, attempt, &revoked_at)
                .await?,
        )
    }

    /// Revokes a single observer token by its SHA-256 `token_hash`, preserving
    /// sibling review units' observer grants on the same `(run_id, attempt)`.
    #[sole_writer::write(conn, now)]
    pub async fn revoke_observer_token(
        &self,
        token_hash: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        let revoked_at = format_utc_seconds(now);
        Ok(crate::controller_events::revoke_token_by_hash(conn, &token_hash, &revoked_at).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn link_replacement(
        &self,
        old_id: String,
        attempt: i64,
        new_id: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        Ok(crate::replacements::link(conn, &old_id, attempt, &new_id, now).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn insert_run_with_paseo_binding(
        &self,
        run_req: InsertRunRequest,
        binding_req: crate::paseo_threads::CreatePaseoBindingRequest,
    ) -> std::result::Result<crate::paseo_threads::InsertBoundRunOutcome, OrderWriteError> {
        Ok(crate::paseo_threads::insert_run_with_paseo_binding(
            &self.controller,
            conn,
            &run_req,
            &binding_req,
            now,
        )
        .await?)
    }

    /// Atomically inserts a Paseo-bound run and records its creation-time repository
    /// provenance in `run_provenance` when newly created (`!outcome.deduplicated`).
    #[sole_writer::write(conn, now)]
    pub async fn insert_run_with_paseo_binding_and_repository(
        &self,
        run_req: InsertRunRequest,
        binding_req: crate::paseo_threads::CreatePaseoBindingRequest,
        repository: String,
        forge_authority: Option<String>,
    ) -> std::result::Result<crate::paseo_threads::InsertBoundRunOutcome, OrderWriteError> {
        let target_id = run_req.target_id.clone();
        let outcome = crate::paseo_threads::insert_run_with_paseo_binding(
            &self.controller,
            conn,
            &run_req,
            &binding_req,
            now,
        )
        .await?;
        if !outcome.deduplicated {
            crate::scorers::record_run_repository_sql(
                conn,
                &outcome.run_id,
                &target_id,
                &repository,
                forge_authority.as_deref(),
                now,
            )
            .await
            .map_err(OrderWriteError::from)?;
        }
        Ok(outcome)
    }

    /// Atomically verifies mutable admission guards (`execution_hold`, `pr_auto_revise_state`
    /// ledger + durable `runs` history, active-run conflicts, cap, cooldown), looks up any
    /// parent Paseo binding (propagating DB errors), inserts the `pr-revise` run + provenance,
    /// updates `settings["pr_auto_revise_state"]` preserving all currently-open PRs, and
    /// records the parent timeline event — all inside one sole-writer SQLite transaction.
    #[sole_writer::write(conn, now)]
    pub async fn admit_auto_revise_run(
        &self,
        req: crate::pr_advance::AdmitAutoReviseRunRequest,
    ) -> std::result::Result<crate::pr_advance::AutoReviseAdmitOutcome, OrderWriteError> {
        crate::pr_advance::admit_auto_revise_run(&self.controller, conn, &req, now).await
    }

    /// Atomically persists a validated Workstream Expediter sweep into
    /// `settings["workstream_expediter"]` inside one sole-writer transaction,
    /// re-checking `execution_hold` and failing closed on corrupt ledger state.
    #[sole_writer::write(conn, now)]
    pub async fn record_expediter_sweep(
        &self,
        req: crate::expediter::RecordExpediterSweepRequest,
    ) -> std::result::Result<crate::expediter::ExpediterSweepOutcome, OrderWriteError> {
        crate::expediter::record_expediter_sweep(&self.controller, conn, &req, now).await
    }

    /// Recheck the exact sweep, hold and binding, reserving a first launch before dispatch.
    #[sole_writer::write(conn)]
    pub async fn prepare_expediter_dispatch(
        &self,
        expected: order_up_core::expediter::ExpediterState,
    ) -> std::result::Result<crate::ExpediterDispatch, OrderWriteError> {
        crate::expediter::prepare_expediter_dispatch(&self.controller, conn, &expected).await
    }

    /// Atomically persists the dedicated Paseo `"Order Up Expediter"`
    /// thread pointer and turn/rotation counters without clobbering concurrent sweep state.
    #[sole_writer::write(conn, _now)]
    pub async fn record_expediter_thread(
        &self,
        req: crate::expediter::RecordExpediterThreadRequest,
    ) -> std::result::Result<order_up_core::expediter::ExpediterState, OrderWriteError> {
        crate::expediter::record_expediter_thread(&self.controller, conn, &req).await
    }

    /// Atomically persists validated opt-in Active Expediter outcome audit records
    /// into `settings["workstream_expediter"].recent_actions`.
    #[sole_writer::write(conn, _now)]
    pub async fn record_expediter_actions(
        &self,
        req: crate::expediter::RecordExpediterActionsRequest,
    ) -> std::result::Result<Option<order_up_core::expediter::ExpediterState>, OrderWriteError>
    {
        crate::expediter::record_expediter_actions(&self.controller, conn, &req).await
    }

    /// Durably creates a new workflow proposal with retained private candidate
    /// reference and patch bytes.
    #[sole_writer::write(conn, _now)]
    pub async fn create_workflow_proposal(
        &self,
        req: crate::workflow_proposals::CreateWorkflowProposalRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::create_workflow_proposal(conn, &req).await?;
        Ok(())
    }

    /// Durably creates a permanently publication-denied `review_only` workflow
    /// proposal for restricted owner review and sanitized audit only.
    #[sole_writer::write(conn, _now)]
    pub async fn create_review_only_workflow_proposal(
        &self,
        req: crate::workflow_proposals::CreateWorkflowProposalRequest,
        sanitized_summary: String,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::create_review_only_workflow_proposal(
            conn,
            &req,
            &sanitized_summary,
        )
        .await?;
        Ok(())
    }

    /// Marks a workflow proposal as independently verified by the verifier role.
    #[sole_writer::write(conn, _now)]
    pub async fn mark_workflow_proposal_verified(
        &self,
        proposal_id: String,
        verified_at: u64,
        summary: String,
    ) -> std::result::Result<bool, OrderWriteError> {
        Ok(crate::workflow_proposals::mark_workflow_proposal_verified(
            conn,
            &proposal_id,
            verified_at,
            &summary,
        )
        .await?)
    }

    /// Atomically consumes a unique owner-signed event ID once for replay protection
    /// and stores the original signed event JSON for independent trusted publisher verification.
    #[sole_writer::write(conn, _now)]
    pub async fn consume_workflow_approval_event(
        &self,
        proposal_id: String,
        event_id: String,
        event_json: String,
        owner_pubkey: String,
        expires_at: u64,
        consumed_at: u64,
    ) -> std::result::Result<crate::workflow_proposals::ConsumeApprovalEventOutcome, OrderWriteError>
    {
        Ok(crate::workflow_proposals::consume_workflow_approval_event(
            conn,
            &proposal_id,
            &event_id,
            &event_json,
            &owner_pubkey,
            expires_at,
            consumed_at,
        )
        .await?)
    }

    /// Atomically claims an `approved` workflow proposal for single-flight publication
    /// (`approved -> publishing`) before any publisher I/O occurs.
    #[sole_writer::write(conn, _now)]
    pub async fn claim_workflow_proposal_for_publish(
        &self,
        proposal_id: String,
        claimed_at: u64,
    ) -> std::result::Result<crate::workflow_proposals::ClaimPublishOutcome, OrderWriteError> {
        Ok(
            crate::workflow_proposals::claim_workflow_proposal_for_publish(
                conn,
                &proposal_id,
                claimed_at,
            )
            .await?,
        )
    }

    /// Persists an explicit owner-scoped workflow proposal authorization for `(run_id, attempt)`.
    #[sole_writer::write(conn, _now)]
    pub async fn upsert_workflow_proposal_scope(
        &self,
        scope: order_up_core::workflow_proposals::WorkflowProposalScope,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::upsert_workflow_proposal_scope(conn, &scope).await?;
        Ok(())
    }

    /// Persists bounded metadata from a completed isolated `propose-workflow` job.
    #[sole_writer::write(conn, _now)]
    pub async fn upsert_pending_workflow_proposal_delivery(
        &self,
        pending: order_up_core::workflow_proposals::PendingWorkflowProposalDelivery,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::upsert_pending_workflow_proposal_delivery(conn, &pending)
            .await?;
        Ok(())
    }

    /// Records that `(run_id, attempt)` stopped solely to wait for explicit
    /// owner workflow-proposal scope authorization after pinning `base`.
    #[sole_writer::write(conn, _now)]
    pub async fn record_workflow_proposal_scope_wait(
        &self,
        run_id: String,
        attempt: i64,
        base: String,
        waited_at: u64,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::record_workflow_proposal_scope_wait(
            conn, &run_id, attempt, &base, waited_at,
        )
        .await?;
        Ok(())
    }

    /// Atomically continues a `workflow-proposal` run waiting solely for scope
    /// authorization on the same attempt and pinned base, at most once.
    #[sole_writer::write(conn, now)]
    pub async fn resume_workflow_proposal_after_scope(
        &self,
        run_id: String,
        attempt: i64,
        expected_base: String,
        resumed_at: u64,
    ) -> std::result::Result<bool, OrderWriteError> {
        let stamp = order_up_core::format_utc_seconds(now);
        Ok(
            crate::workflow_proposals::resume_workflow_proposal_after_scope(
                conn,
                &run_id,
                attempt,
                &expected_base,
                resumed_at,
                &stamp,
            )
            .await?,
        )
    }

    /// Revokes all active workflow proposal scopes and assignments for `run_id`.
    #[sole_writer::write(conn, _now)]
    pub async fn revoke_workflow_proposals_for_run(
        &self,
        run_id: String,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::revoke_workflow_proposals_for_run(conn, &run_id).await?;
        Ok(())
    }

    /// Persists or updates a trusted controller workflow proposal assignment.
    #[sole_writer::write(conn, _now)]
    pub async fn upsert_workflow_proposal_assignment(
        &self,
        assignment: order_up_core::workflow_proposals::WorkflowProposalAssignment,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::upsert_workflow_proposal_assignment(conn, &assignment).await?;
        Ok(())
    }

    /// Revokes a workflow proposal assignment so no further submissions or handoffs succeed.
    #[sole_writer::write(conn, _now)]
    pub async fn revoke_workflow_proposal_assignment(
        &self,
        run_id: String,
        attempt: String,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::revoke_workflow_proposal_assignment(conn, &run_id, &attempt)
            .await?;
        Ok(())
    }

    /// Marks a workflow proposal as published to a signed draft PR.
    #[sole_writer::write(conn, _now)]
    pub async fn mark_workflow_proposal_published(
        &self,
        proposal_id: String,
        published_head: String,
        published_pr_url: String,
        published_at: u64,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::mark_workflow_proposal_published(
            conn,
            &proposal_id,
            &published_head,
            &published_pr_url,
            published_at,
        )
        .await?;
        Ok(())
    }

    /// Records a typed failure on a workflow proposal while retaining its
    /// recoverable private candidate reference, tree, patch, and any pushed head.
    #[sole_writer::write(conn, _now)]
    pub async fn record_workflow_proposal_failure(
        &self,
        proposal_id: String,
        actor_role: order_up_core::workflow_proposals::WorkflowProposalActorRole,
        failure_kind: order_up_core::workflow_proposals::WorkflowProposalFailureKind,
        summary: String,
        partial_published_head: Option<String>,
        failed_at: u64,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::record_workflow_proposal_failure(
            conn,
            &proposal_id,
            actor_role,
            failure_kind,
            &summary,
            partial_published_head.as_deref(),
            failed_at,
        )
        .await?;
        Ok(())
    }

    /// Records an ambiguous publisher outcome (`publish_uncertain`) while retaining
    /// durable consumption and recoverability.
    #[sole_writer::write(conn, _now)]
    pub async fn record_workflow_proposal_ambiguous_publish(
        &self,
        proposal_id: String,
        failure_kind: order_up_core::workflow_proposals::WorkflowProposalFailureKind,
        summary: String,
        partial_published_head: Option<String>,
        recorded_at: u64,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::record_workflow_proposal_ambiguous_publish(
            conn,
            &proposal_id,
            failure_kind,
            &summary,
            partial_published_head.as_deref(),
            recorded_at,
        )
        .await?;
        Ok(())
    }

    /// Reconciles an ambiguous or partially pushed workflow proposal once the remote
    /// draft PR and signed head are confirmed externally (never replays or re-pushes).
    #[sole_writer::write(conn, _now)]
    pub async fn reconcile_workflow_proposal_publication(
        &self,
        proposal_id: String,
        observed_head: String,
        observed_pr_url: String,
        reconciled_at: u64,
    ) -> std::result::Result<bool, OrderWriteError> {
        Ok(
            crate::workflow_proposals::reconcile_workflow_proposal_publication(
                conn,
                &proposal_id,
                &observed_head,
                &observed_pr_url,
                reconciled_at,
            )
            .await?,
        )
    }

    /// Appends one audit entry for a workflow proposal.
    #[sole_writer::write(conn, _now)]
    pub async fn append_workflow_proposal_audit(
        &self,
        proposal_id: String,
        event_kind: String,
        actor_role: order_up_core::workflow_proposals::WorkflowProposalActorRole,
        failure_kind: Option<order_up_core::workflow_proposals::WorkflowProposalFailureKind>,
        summary: String,
        created_at: u64,
    ) -> std::result::Result<(), OrderWriteError> {
        crate::workflow_proposals::append_audit_entry(
            conn,
            &proposal_id,
            &event_kind,
            actor_role,
            failure_kind,
            &summary,
            created_at,
        )
        .await?;
        Ok(())
    }

    #[cfg(test)]
    /// Atomically revalidates live SQLite run, session, hold, ledger, question,
    /// queue/revision, and worker-progress evidence and records at most one
    /// factual, bounded `controller/note` row into `attempt_events` for the
    /// stall episode without mutating `runs`, `coding_sessions.deadline`,
    /// `outbox`, `settings["workstream_expediter"]`, or cooldowns.
    #[sole_writer::write(conn, _now)]
    pub(crate) async fn record_expediter_stall_inspection(
        &self,
        req: crate::expediter::stall::RecordExpediterStallInspectionRequest,
    ) -> std::result::Result<
        crate::expediter::stall::ExpediterStallInspectionOutcome,
        OrderWriteError,
    > {
        crate::expediter::stall::record_expediter_stall_inspection(
            conn,
            &req,
            &crate::expediter::stall::EventExpectation::WriterFixture,
        )
        .await
    }

    #[sole_writer::write(conn, now)]
    pub async fn save_run_background_workspace(
        &self,
        run_id: String,
        workspace_id: String,
        workspace_cwd: String,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(crate::paseo_threads::save_run_background_workspace(
            conn,
            &run_id,
            &workspace_id,
            &workspace_cwd,
            now,
        )
        .await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn mark_thread_card_placed(
        &self,
        run_id: String,
        card_message_id: String,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(
            crate::paseo_threads::mark_thread_card_placed(conn, &run_id, &card_message_id, now)
                .await?,
        )
    }

    #[sole_writer::write(conn, now)]
    pub async fn mark_thread_parent_unavailable(
        &self,
        run_id: String,
        reason: String,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(
            crate::paseo_threads::mark_thread_parent_unavailable(conn, &run_id, &reason, now)
                .await?,
        )
    }

    #[sole_writer::write(conn, now)]
    pub async fn reserve_tie_breaker_session(
        &self,
        req: crate::paseo_threads::RecordWorkerSessionRequest,
    ) -> std::result::Result<crate::paseo_threads::TieBreakerReservation, OrderWriteError> {
        Ok(crate::paseo_threads::reserve_tie_breaker_session(conn, &req, now).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_worker_session(
        &self,
        req: crate::paseo_threads::RecordWorkerSessionRequest,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(crate::paseo_threads::record_worker_session(conn, &req, now).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn update_worker_session_by_agent(
        &self,
        run_id: String,
        attempt: i64,
        role: String,
        agent_id: String,
        status: String,
        outcome: Option<String>,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(crate::paseo_threads::update_worker_session_by_agent(
            conn,
            &run_id,
            attempt,
            &role,
            &agent_id,
            &status,
            outcome.as_deref(),
            now,
        )
        .await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn record_paseo_pr_promotion(
        &self,
        run_id: String,
        attempt: i64,
        head: String,
        pr_url: String,
        summary: String,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(crate::paseo_threads::record_pr_promotion(
            conn, &run_id, attempt, &head, &pr_url, summary, now,
        )
        .await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn append_run_thread_event(
        &self,
        req: crate::paseo_threads::AppendRunThreadEventRequest,
    ) -> std::result::Result<Option<crate::paseo_threads::RunThreadEvent>, OrderWriteError> {
        Ok(crate::paseo_threads::append_run_thread_event(conn, &req, now).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn mark_thread_events_delivered(
        &self,
        run_id: String,
        event_ids: Vec<String>,
    ) -> std::result::Result<usize, OrderWriteError> {
        Ok(
            crate::paseo_threads::mark_thread_events_delivered(conn, &run_id, &event_ids, now)
                .await?,
        )
    }

    #[sole_writer::write(conn, now)]
    pub async fn mark_share(
        &self,
        owner: String,
        server: String,
        request: crate::share_digest::MarkShare,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(
            crate::share_digest::mark(&self.controller, conn, &owner, &server, request, now)
                .await?,
        )
    }

    #[sole_writer::write(conn, now)]
    pub async fn change_share(
        &self,
        change: crate::run_shares::Change,
    ) -> std::result::Result<crate::run_shares::RunShare, OrderWriteError> {
        Ok(crate::run_shares::apply(conn, change, now).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn create_run_question(
        &self,
        req: crate::paseo_threads::CreateRunQuestionRequest,
    ) -> std::result::Result<crate::paseo_threads::RunQuestion, OrderWriteError> {
        Ok(crate::paseo_threads::create_run_question(conn, &req, now).await?)
    }

    #[sole_writer::write(conn, now)]
    pub async fn answer_run_question(
        &self,
        req: crate::paseo_threads::AnswerRunQuestionRequest,
    ) -> std::result::Result<crate::paseo_threads::AnswerRunQuestionOutcome, OrderWriteError> {
        Ok(crate::paseo_threads::answer_run_question(conn, &req, now).await?)
    }

    #[sole_writer::write(conn, _now)]
    pub async fn upsert_provider_connection(
        &self,
        record: crate::provider_onboarding::StoredProviderConnection,
    ) -> std::result::Result<(), OrderWriteError> {
        Ok(crate::provider_onboarding::upsert_provider_connection(conn, &record).await?)
    }

    #[sole_writer::write(conn, _now)]
    pub async fn create_onboarding_session(
        &self,
        session: order_up_core::provider_onboarding::PersistedOnboardingSession,
        now_unix: i64,
    ) -> std::result::Result<
        crate::provider_onboarding::CreateOnboardingSessionOutcome,
        OrderWriteError,
    > {
        Ok(crate::provider_onboarding::create_onboarding_session(conn, &session, now_unix).await?)
    }

    #[sole_writer::write(conn, _now)]
    pub async fn update_onboarding_session(
        &self,
        expected_state: String,
        next: order_up_core::provider_onboarding::PersistedOnboardingSession,
    ) -> std::result::Result<bool, OrderWriteError> {
        Ok(
            crate::provider_onboarding::update_onboarding_session(conn, &expected_state, &next)
                .await?,
        )
    }
}

async fn run_write_migrations(conn: &mut sqlx::SqliteConnection) -> Result<()> {
    let has_migrations: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '_sqlx_migrations')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !has_migrations {
        let has_runs: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'runs')",
        )
        .fetch_one(&mut *conn)
        .await?;
        anyhow::ensure!(
            !has_runs,
            "database already contains order up tables without _sqlx_migrations; run `order-up migrate adopt-baseline` first"
        );
    }
    if let Some(migrator) = later_migrator(&mut *conn).await? {
        migrator.run(&mut *conn).await?;
    } else {
        MIGRATOR.run(&mut *conn).await?;
    }
    crate::controller_events::ensure_kitchen_identity(conn).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::config::{ProjectRegistry, TargetProfile};
    use order_up_core::digest::{FleetInstanceMeta, TARGET_REPOSITORIES_SETTING_KEY};
    use time::macros::datetime;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn sync_fleet_meta_persists_once_and_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("runs.sqlite3");
        let (wdb, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let handle = tokio::spawn(async move { writer.run(token).await });

        let mut reg = ProjectRegistry::default();
        reg.targets.insert(
            "order-up".to_owned(),
            TargetProfile {
                name: "order-up".to_owned(),
                project: "LAB".to_owned(),
                repository: "example/order-up".to_owned(),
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
        let meta = FleetInstanceMeta::from_registry(
            &reg,
            Some("operator"),
            Some("lab"),
            Some("https://order-up.example/"),
            datetime!(2026-12-12 10:00:00 UTC),
        );
        let mut commits = wdb.subscribe_commits();
        assert!(!commits.has_changed().unwrap());
        assert!(wdb.sync_fleet_meta(meta.clone()).await.unwrap());
        tokio::time::timeout(Duration::from_secs(2), commits.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(!wdb.subscribe_commits().has_changed().unwrap());

        // Same content with newer timestamp is a no-op write.
        let same_later = FleetInstanceMeta::from_registry(
            &reg,
            Some("operator"),
            Some("lab"),
            Some("https://order-up.example/"),
            datetime!(2026-12-12 11:00:00 UTC),
        );
        assert!(!wdb.sync_fleet_meta(same_later).await.unwrap());

        let rdb = wdb.read_handle();
        let loaded = rdb.fleet_meta().await.unwrap().expect("fleet_meta present");
        assert_eq!(loaded.owner.as_deref(), Some("operator"));
        assert_eq!(loaded.host_alias.as_deref(), Some("lab"));
        assert_eq!(
            loaded
                .target_repositories
                .get("order-up")
                .map(String::as_str),
            Some("example/order-up")
        );

        // Verify fallback when only target_repositories key exists.
        wdb.delete_setting("fleet_meta".to_owned()).await.unwrap();
        let fallback = rdb
            .fleet_meta()
            .await
            .unwrap()
            .expect("target_repositories fallback");
        assert_eq!(
            fallback
                .target_repositories
                .get("order-up")
                .map(String::as_str),
            Some("example/order-up")
        );
        // Ensure TARGET_REPOSITORIES_SETTING_KEY is populated.
        let _ = TARGET_REPOSITORIES_SETTING_KEY;

        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn begin_coding_assignment_selecting_observes_prior_assignment_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("runs.sqlite3");
        let (wdb, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let handle = tokio::spawn(async move { writer.run(token).await });

        let mut run_ids = Vec::new();
        for idx in 1..=2 {
            let inserted = wdb
                .insert_run(InsertRunRequest {
                    run_id: None,
                    issue_id: idx,
                    identifier: format!("SEL-{idx}"),
                    title: format!("Concurrent run {idx}"),
                    instructions: "Select an idle coder".to_owned(),
                    fingerprint: format!("fp-sel-{idx}"),
                    target_id: "order-up".to_owned(),
                    profile_hash: "ph-sel".to_owned(),
                    stage_id: String::new(),
                    stage_hash: None,
                    stage_spec: None,
                    task_spec: None,
                    feedback_parent: None,
                    attach_kind: None,
                    initial_stage: "preparing".to_owned(),
                    initial_summary: String::new(),
                })
                .await
                .unwrap();
            run_ids.push(inserted.run_id);
        }

        let assign = |db: OrderUpWriteDb, run_id: String| async move {
            let (_round_id, chosen) = db
                .begin_coding_assignment_selecting(move |busy| {
                    let provider = if busy.iter().any(|p| p == "claude") {
                        "codex".to_owned()
                    } else {
                        "claude".to_owned()
                    };
                    let model = if provider == "claude" {
                        "claude-opus".to_owned()
                    } else {
                        "gpt-5.4".to_owned()
                    };
                    Ok(CodingAssignmentSelection {
                        model: (provider.clone(), model.clone()),
                        session: RecordCodingSessionRequest {
                            run_id: run_id.clone(),
                            attempt: 1,
                            session: format!("sess-{run_id}"),
                            base: "a".repeat(40),
                            bundle: "/tmp/b".to_owned(),
                            provider: provider.clone(),
                            model,
                            preferences_json: "{}".to_owned(),
                            deadline_unix: 2_000_000_000.0,
                            agent_id: None,
                            coder_family: None,
                        },
                        round: RecordRoundRequest {
                            run_id,
                            attempt: 1,
                            round: 1,
                            kind: "coder_assignment".to_owned(),
                            head: None,
                            started: String::new(),
                            finished: None,
                            outcome: Some("assigned".to_owned()),
                            detail: None,
                            reviewer_provider: None,
                        },
                        output: provider,
                    })
                })
                .await
                .unwrap();
            chosen
        };

        let (p1, p2) = tokio::join!(
            assign(wdb.clone(), run_ids[0].clone()),
            assign(wdb.clone(), run_ids[1].clone())
        );
        let mut chosen = vec![p1, p2];
        chosen.sort();
        assert_eq!(chosen, vec!["claude", "codex"]);

        shutdown.cancel();
        let _ = handle.await;
    }
}
