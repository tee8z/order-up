//! Atomic sole-writer admission for bounded automatic `pr-revise` runs.
//!
//! All mutable admission guards (`execution_hold`, strict `pr_auto_revise_state`
//! ledger parsing, active-run conflict checks, durable `runs`-table accounting,
//! parent Paseo binding lookup, run + provenance insertion, ledger persistence,
//! and parent timeline event recording) run inside one SQLite write transaction.

use std::collections::BTreeSet;

use order_up_core::expediter::{
    decode_ci_observation, is_unknown_write_outcome_summary, validate_safe_identity,
    ActiveCiAuthorization, ExpediterConfig, ExpediterMode, ExpediterState,
    WORKSTREAM_EXPEDITER_SETTING_KEY,
};
use order_up_core::external_feedback::{
    external_feedback_ledger_key, is_valid_sha256_hex, sha256_hex, ExternalFeedbackDisposition,
    ExternalFeedbackLedger, FeedbackItemKey, QueuedFeedbackRevision,
};
use order_up_core::forge::{PrRef, RepoPath};
use order_up_core::land_queue::{FailureCard, FailureKind, LandQueueState};
use order_up_core::lessons::{
    parse_pr_revise_task, pr_review_inputs, pr_revise_inputs, run_task_kind, ParsedPrReviseTask,
    PR_REVIEW_TASK, PR_REVISE_TASK,
};
use order_up_core::pr_advance::{
    AutoReviseLedger, TargetPrAdvanceConfig, PR_AUTO_REVISE_SETTING_KEY,
};
use order_up_core::OrderUpError;
use serde_json::Value;
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;

use crate::controller_store::{
    ControllerStore, InsertRunRequest, LandQueueHeadGuardOutcome, RecordRunEventRequest,
    UpdateLandQueueStateRequest, ACTIVE_STAGES,
};
use crate::paseo_threads::{
    binding_for_run, insert_run_with_paseo_binding, CreatePaseoBindingRequest,
};
use crate::scorers::record_run_repository_sql;
use crate::write_db::OrderWriteError;

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

fn normalize_pr_url(url: &str) -> String {
    url.trim().trim_end_matches('/').to_ascii_lowercase()
}

/// Strictly validated automatic `pr-revise` task fields shared across admission,
/// durable `runs`-table recovery, and deduplication/collision checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StrictAutoReviseTask {
    pub(crate) pr_number: u64,
    pub(crate) repository: RepoPath,
    pub(crate) normalized_pr_url: String,
    pub(crate) head_branch: String,
    pub(crate) queued_head: String,
    pub(crate) batch_key: String,
}

pub(crate) fn parse_strict_auto_revise_task(
    task_spec: Option<&str>,
) -> order_up_core::Result<StrictAutoReviseTask> {
    let rv = match parse_pr_revise_task(task_spec) {
        ParsedPrReviseTask::Valid(rv) => rv,
        ParsedPrReviseTask::Invalid(reason) => {
            return Err(OrderUpError::InvalidData(format!(
                "invalid automatic pr-revise task_spec: {reason}"
            )));
        }
        ParsedPrReviseTask::NotRevise => {
            return Err(OrderUpError::InvalidData(
                "task_spec is not a valid automatic pr-revise task".to_owned(),
            ));
        }
    };
    let Some(queued_head) = rv.expected_head else {
        return Err(OrderUpError::InvalidData(
            "automatic pr-revise task_spec missing queued_head".to_owned(),
        ));
    };
    let Some(batch_key) = rv.auto_revise_batch_key else {
        return Err(OrderUpError::InvalidData(
            "automatic pr-revise task_spec missing auto_revise_batch_key".to_owned(),
        ));
    };

    let raw_spec = task_spec.ok_or_else(|| {
        OrderUpError::InvalidData("automatic pr-revise missing task_spec".to_owned())
    })?;
    let raw_val: Value = serde_json::from_str(raw_spec)
        .map_err(|e| OrderUpError::InvalidData(format!("automatic pr-revise JSON: {e}")))?;
    let raw_inputs = raw_val
        .get("inputs")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            OrderUpError::InvalidData("automatic pr-revise missing inputs object".to_owned())
        })?;
    if raw_inputs.get("kind").and_then(Value::as_str) != Some(PR_REVISE_TASK) {
        return Err(OrderUpError::InvalidData(
            "automatic pr-revise `kind` must match `pr-revise` verbatim".to_owned(),
        ));
    }
    if raw_inputs.get("head_branch").and_then(Value::as_str) != Some(rv.head_branch.as_str()) {
        return Err(OrderUpError::InvalidData(
            "automatic pr-revise `head_branch` must not have surrounding whitespace".to_owned(),
        ));
    }
    if raw_inputs
        .get("auto_revise_batch_key")
        .and_then(Value::as_str)
        != Some(batch_key.as_str())
    {
        return Err(OrderUpError::InvalidData(
            "automatic pr-revise `auto_revise_batch_key` must not have surrounding whitespace"
                .to_owned(),
        ));
    }
    if raw_inputs.get("queued_head").and_then(Value::as_str) != Some(queued_head.as_str()) {
        return Err(OrderUpError::InvalidData(
            "automatic pr-revise `queued_head` must match verbatim".to_owned(),
        ));
    }
    let raw_pr_url = raw_inputs
        .get("pr_url")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            OrderUpError::InvalidData("automatic pr-revise missing raw pr_url".to_owned())
        })?;
    if raw_pr_url != raw_pr_url.trim() {
        return Err(OrderUpError::InvalidData(
            "automatic pr-revise `pr_url` must not have surrounding whitespace".to_owned(),
        ));
    }
    let pr_ref = PrRef::parse_github_pr(raw_pr_url).ok_or_else(|| {
        OrderUpError::InvalidData(
            "automatic pr-revise `pr_url` must be a valid GitHub PR URL".to_owned(),
        )
    })?;
    if pr_ref.number() != rv.pr_number {
        return Err(OrderUpError::InvalidData(
            "automatic pr-revise `pr_number` must match `pr_url`".to_owned(),
        ));
    }
    let normalized_pr_url = pr_ref.canonical_url();

    Ok(StrictAutoReviseTask {
        pr_number: rv.pr_number,
        repository: pr_ref.repo().path().clone(),
        normalized_pr_url,
        head_branch: rv.head_branch,
        queued_head,
        batch_key,
    })
}

pub(crate) fn provenance_matches_repo(
    persisted_repo: Option<&str>,
    expected_repo: &RepoPath,
) -> bool {
    match persisted_repo {
        Some(raw) => RepoPath::parse(raw.trim()).as_ref() == Some(expected_repo),
        None => true,
    }
}

async fn has_run_provenance_table(
    conn: &mut SqliteConnection,
) -> std::result::Result<bool, OrderWriteError> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'run_provenance'",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(count > 0)
}

async fn existing_run_matches_auto_revise(
    conn: &mut SqliteConnection,
    has_provenance: bool,
    run_id: &str,
    batch_key: &str,
    normalized_pr_url: &str,
) -> std::result::Result<bool, OrderWriteError> {
    if run_id.is_empty() {
        return Ok(false);
    }
    let row = if has_provenance {
        sqlx::query(
            "SELECT r.task_spec, p.repository
             FROM runs r
             LEFT JOIN run_provenance p ON p.run_id = r.id
             WHERE r.id = ?",
        )
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
    } else {
        sqlx::query("SELECT task_spec, NULL AS repository FROM runs WHERE id = ?")
            .bind(run_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?
    };
    let Some(row) = row else {
        return Ok(false);
    };
    let existing_spec: Option<String> = row.try_get("task_spec").map_err(|_| {
        OrderUpError::InvalidData("corrupt auto-revise deduplication task_spec".to_owned())
    })?;
    let persisted_repo: Option<String> = row.try_get("repository").map_err(|_| {
        OrderUpError::InvalidData("corrupt auto-revise deduplication repository".to_owned())
    })?;
    Ok(existing_spec.is_some_and(|spec| {
        parse_strict_auto_revise_task(Some(&spec)).is_ok_and(|strict| {
            strict.batch_key == batch_key
                && strict.normalized_pr_url == normalized_pr_url
                && provenance_matches_repo(persisted_repo.as_deref(), &strict.repository)
        })
    }))
}

/// Expediter Active CI observation and accepted-sweep authorization guard
/// revalidated atomically inside [`admit_auto_revise_run`] before mutating the
/// ledger or inserting a child `pr-revise` run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpediterCiAdmitGuard {
    pub sweep_seq: u64,
    pub expected_last_sweep_at: i64,
    pub expected_fingerprint: String,
    pub expected_owner: String,
    pub expected_failed_identities: Vec<String>,
    pub ci_grace_secs: u64,
}

/// Unvalidated fields used to build a validated [`AdmitAutoReviseRunRequest`]
/// for an owner `CHANGES_REQUESTED` automatic revision.
#[derive(Debug)]
pub struct AdmitAutoReviseRunInput {
    pub run_req: InsertRunRequest,
    pub parent_run_id: String,
    pub parent_attempt: i64,
    pub target_id: String,
    pub pr_number: u64,
    pub normalized_pr_url: String,
    pub head_branch: String,
    pub tracked_head: String,
    pub batch_key: String,
    pub review_count: usize,
    pub max_auto_revisions_per_pr: u32,
    pub auto_revise_cooldown_secs: u64,
    pub repository: String,
    pub forge_authority: Option<String>,
    pub now_unix: i64,
}

/// Unvalidated fields used to build a validated [`AdmitAutoReviseRunRequest`]
/// for an opt-in Expediter `EnqueueReviseForCi` bounded CI revision.
#[derive(Debug)]
pub struct AdmitCiReviseRunInput {
    pub run_req: InsertRunRequest,
    pub parent_run_id: String,
    pub parent_attempt: i64,
    pub target_id: String,
    pub pr_number: u64,
    pub normalized_pr_url: String,
    pub head_branch: String,
    pub tracked_head: String,
    pub batch_key: String,
    pub ci_guard: ExpediterCiAdmitGuard,
    pub max_auto_revisions_per_pr: u32,
    pub auto_revise_cooldown_secs: u64,
    pub repository: String,
    pub forge_authority: Option<String>,
    pub now_unix: i64,
}

pub(crate) async fn read_feedback_ledger(
    conn: &mut SqliteConnection,
    repository: &str,
    pr_number: u64,
) -> order_up_core::Result<ExternalFeedbackLedger> {
    let key = external_feedback_ledger_key(repository, pr_number);
    match crate::expediter::setting_raw_text(conn, &key).await? {
        None => Ok(ExternalFeedbackLedger::new(repository, pr_number)),
        Some(raw) => ExternalFeedbackLedger::decode_strict(&raw, repository, pr_number),
    }
}

/// Evidence for transferring a waiting candidate to a bounded investigation.
/// The controller has just checked the snapshot against the forge.
#[derive(Debug)]
pub struct ExternalFeedbackAdmitGuard {
    pub entry_id: i64,
    pub expected_owner: String,
    pub snapshot_digest: String,
    pub expected_ledger: ExternalFeedbackLedger,
    pub defects:
        std::collections::BTreeMap<String, order_up_core::external_feedback::SubstantiatedDefect>,
}

impl ExternalFeedbackAdmitGuard {
    pub fn batch_key(&self) -> String {
        // Each item key already includes repo, PR, head, source, id and version.
        let keys = self.defects.keys().cloned().collect::<Vec<_>>().join(",");
        sha256_hex(format!("ext-fb-revise-v1|{keys}").as_bytes())
    }

    async fn matches_pending(
        &self,
        conn: &mut SqliteConnection,
        req: &AdmitAutoReviseRunRequest,
    ) -> bool {
        let Ok(ledger) = read_feedback_ledger(conn, &req.repository, req.pr_number).await else {
            return false;
        };
        ledger == self.expected_ledger
            && ledger
                .resolution_for(&req.tracked_head, &self.snapshot_digest)
                .is_none()
            && self.defects.iter().all(|(key, defect)| {
                let Some(record) = ledger.records.get(key) else {
                    return false;
                };
                matches!(
                    record.disposition,
                    ExternalFeedbackDisposition::PendingValidation(_)
                ) && record.head_sha == req.tracked_head
                    && record.kind == defect.kind
                    && record.feedback_id == defect.feedback_id
                    && record.version_digest == defect.version_digest
                    && FeedbackItemKey::new(
                        &req.repository,
                        req.pr_number,
                        &req.tracked_head,
                        record.kind,
                        record.feedback_id,
                        &record.version_digest,
                    )
                    .is_ok_and(|item| item.dedup_key() == *key)
            })
    }
}

#[derive(Debug)]
enum AutoReviseTrigger {
    OwnerChanges { review_count: usize },
    CiFailure(ExpediterCiAdmitGuard),
    ExternalFeedback(Box<ExternalFeedbackAdmitGuard>),
}

/// Validated, evidence-bound, non-`Clone` admission token consumed by
/// [`admit_auto_revise_run`]. Constructed exclusively through [`Self::try_new`],
/// [`Self::try_new_at_nanos`], [`Self::try_new_ci_at_nanos`], or
/// [`Self::try_new_external_at_nanos`], guaranteeing
/// policy bounds, consistent automatic `pr-revise` `task_spec`, exact head
/// pinning, and PR-URL identity before any database write runs.
///
/// Direct construction bypasses validation and fails to compile:
///
/// ```compile_fail
/// use order_up_db::{AdmitAutoReviseRunRequest, InsertRunRequest};
///
/// fn bypass(run_req: InsertRunRequest) {
///     let _ = AdmitAutoReviseRunRequest {
///         run_req,
///         parent_run_id: String::new(),
///         parent_attempt: 1,
///         target_id: String::new(),
///         pr_number: 1,
///         normalized_pr_url: String::new(),
///         head_branch: String::new(),
///         tracked_head: String::new(),
///         batch_key: String::new(),
///         max_auto_revisions_per_pr: 1,
///         auto_revise_cooldown_secs: 60,
///         repository: String::new(),
///         forge_authority: None,
///         now_unix: 0,
///         now_nanos: 0,
///     };
/// }
/// ```
///
/// A validated admission token is linear (not `Clone`) and cannot be submitted twice:
///
/// ```compile_fail
/// use order_up_db::{AdmitAutoReviseRunRequest, OrderUpWriteDb};
///
/// async fn double_submit(db: &OrderUpWriteDb, req: AdmitAutoReviseRunRequest) {
///     let _ = db.admit_auto_revise_run(req).await;
///     let _ = db.admit_auto_revise_run(req).await;
/// }
/// ```
#[derive(Debug)]
pub struct AdmitAutoReviseRunRequest {
    run_req: InsertRunRequest,
    parent_run_id: String,
    parent_attempt: i64,
    target_id: String,
    pr_number: u64,
    normalized_pr_url: String,
    head_branch: String,
    tracked_head: String,
    batch_key: String,
    trigger: AutoReviseTrigger,
    max_auto_revisions_per_pr: u32,
    auto_revise_cooldown_secs: u64,
    repository: String,
    forge_authority: Option<String>,
    now_unix: i64,
    now_nanos: i128,
}

impl AdmitAutoReviseRunRequest {
    pub fn try_new(input: AdmitAutoReviseRunInput) -> order_up_core::Result<Self> {
        let now_nanos = i128::from(input.now_unix) * 1_000_000_000;
        Self::try_new_at_nanos(input, now_nanos)
    }

    pub fn try_new_at_nanos(
        input: AdmitAutoReviseRunInput,
        now_nanos: i128,
    ) -> order_up_core::Result<Self> {
        if input.review_count == 0 {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires at least one triggering owner review".to_owned(),
            ));
        }
        Self::build_validated(
            input.run_req,
            input.parent_run_id,
            input.parent_attempt,
            input.target_id,
            input.pr_number,
            input.normalized_pr_url,
            input.head_branch,
            input.tracked_head,
            input.batch_key,
            AutoReviseTrigger::OwnerChanges {
                review_count: input.review_count,
            },
            input.max_auto_revisions_per_pr,
            input.auto_revise_cooldown_secs,
            input.repository,
            input.forge_authority,
            input.now_unix,
            now_nanos,
        )
    }

    pub fn try_new_external_at_nanos(
        input: AdmitAutoReviseRunInput,
        guard: ExternalFeedbackAdmitGuard,
        now_nanos: i128,
    ) -> order_up_core::Result<Self> {
        if guard.entry_id <= 0
            || guard.expected_owner.trim().is_empty()
            || !is_valid_sha256_hex(&guard.snapshot_digest)
            || guard.defects.is_empty()
            || guard.defects.len() != input.review_count
            || !guard.defects.keys().all(|k| is_valid_sha256_hex(k))
            || guard.batch_key() != input.batch_key
        {
            return Err(OrderUpError::InvalidData(
                "invalid external feedback admission evidence".into(),
            ));
        }
        Self::build_validated(
            input.run_req,
            input.parent_run_id,
            input.parent_attempt,
            input.target_id,
            input.pr_number,
            input.normalized_pr_url,
            input.head_branch,
            input.tracked_head,
            input.batch_key,
            AutoReviseTrigger::ExternalFeedback(Box::new(guard)),
            input.max_auto_revisions_per_pr,
            input.auto_revise_cooldown_secs,
            input.repository,
            input.forge_authority,
            input.now_unix,
            now_nanos,
        )
    }

    pub fn try_new_ci_at_nanos(
        mut input: AdmitCiReviseRunInput,
        now_nanos: i128,
    ) -> order_up_core::Result<Self> {
        ExpediterConfig {
            pr_ci_grace_secs: input.ci_guard.ci_grace_secs,
            ..ExpediterConfig::default()
        }
        .validate()?;
        if input.ci_guard.sweep_seq == 0 || input.ci_guard.expected_last_sweep_at <= 0 {
            return Err(OrderUpError::InvalidData(
                "expediter CI auto-revise requires positive sweep_seq and expected_last_sweep_at"
                    .to_owned(),
            ));
        }
        let trimmed_owner = input.ci_guard.expected_owner.trim();
        if trimmed_owner.is_empty() {
            return Err(OrderUpError::InvalidData(
                "expediter CI auto-revise requires non-empty expected_owner".to_owned(),
            ));
        }
        input.ci_guard.expected_owner = trimmed_owner.to_owned();
        let expected_auth = ActiveCiAuthorization {
            attempt: input.parent_attempt,
            normalized_pr_url: input.normalized_pr_url.clone(),
            tracked_head: input.tracked_head.clone(),
            batch_key: input.batch_key.clone(),
            failing_identities: input.ci_guard.expected_failed_identities.clone(),
        };
        expected_auth.validate()?;
        if input.ci_guard.expected_fingerprint
            != expected_auth.expected_fingerprint(&input.parent_run_id)
        {
            return Err(OrderUpError::InvalidData(
                "expediter CI auto-revise expected_fingerprint must match canonical Active authorization"
                    .to_owned(),
            ));
        }
        Self::build_validated(
            input.run_req,
            input.parent_run_id,
            input.parent_attempt,
            input.target_id,
            input.pr_number,
            input.normalized_pr_url,
            input.head_branch,
            input.tracked_head,
            input.batch_key,
            AutoReviseTrigger::CiFailure(input.ci_guard),
            input.max_auto_revisions_per_pr,
            input.auto_revise_cooldown_secs,
            input.repository,
            input.forge_authority,
            input.now_unix,
            now_nanos,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_validated(
        run_req: InsertRunRequest,
        parent_run_id: String,
        parent_attempt: i64,
        target_id: String,
        pr_number: u64,
        normalized_pr_url: String,
        head_branch: String,
        tracked_head: String,
        batch_key: String,
        trigger: AutoReviseTrigger,
        max_auto_revisions_per_pr: u32,
        auto_revise_cooldown_secs: u64,
        repository: String,
        forge_authority: Option<String>,
        now_unix: i64,
        now_nanos: i128,
    ) -> order_up_core::Result<Self> {
        TargetPrAdvanceConfig {
            auto_revise_on_owner_changes: true,
            max_auto_revisions_per_pr,
            auto_revise_cooldown_secs,
        }
        .validate()?;

        if parent_run_id.trim().is_empty() {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires non-empty parent_run_id".to_owned(),
            ));
        }
        if parent_attempt < 1 {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires parent_attempt >= 1".to_owned(),
            ));
        }
        if now_nanos.div_euclid(1_000_000_000) != i128::from(now_unix) {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission `now_nanos` must match `now_unix`".to_owned(),
            ));
        }
        if !order_up_core::is_valid_git_sha1(&tracked_head) {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires a valid 40-hex tracked_head".to_owned(),
            ));
        }
        if target_id.trim().is_empty() || run_req.target_id != target_id {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission target_id must match run_req.target_id".to_owned(),
            ));
        }
        if run_req.feedback_parent.as_deref() != Some(parent_run_id.as_str()) {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission feedback_parent must match parent_run_id".to_owned(),
            ));
        }
        if run_req.initial_stage != "queued" {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission run_req.initial_stage must be `queued`".to_owned(),
            ));
        }
        let expected_repo = RepoPath::parse(repository.trim()).ok_or_else(|| {
            OrderUpError::InvalidData(
                "auto-revise admission requires valid `<owner>/<name>` repository".to_owned(),
            )
        })?;
        let Some(expected_pr) = PrRef::parse_github_pr(&normalized_pr_url) else {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires valid canonical GitHub normalized_pr_url"
                    .to_owned(),
            ));
        };
        if normalized_pr_url != expected_pr.canonical_url()
            || expected_pr.number() != pr_number
            || *expected_pr.repo().path() != expected_repo
        {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission normalized_pr_url must match pr_number and repository"
                    .to_owned(),
            ));
        }

        let strict = parse_strict_auto_revise_task(run_req.task_spec.as_deref())?;
        if strict.pr_number != pr_number || strict.repository != expected_repo {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission pr_number/repository mismatch with task_spec".to_owned(),
            ));
        }
        if strict.normalized_pr_url != normalized_pr_url {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission pr_url mismatch with task_spec".to_owned(),
            ));
        }
        if strict.head_branch != head_branch {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission head_branch mismatch with task_spec".to_owned(),
            ));
        }
        if strict.queued_head != tracked_head {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission tracked_head must match automatic task_spec queued_head"
                    .to_owned(),
            ));
        }
        if strict.batch_key != batch_key {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission batch_key must match automatic task_spec batch key"
                    .to_owned(),
            ));
        }

        Ok(Self {
            run_req,
            parent_run_id,
            parent_attempt,
            target_id,
            pr_number,
            normalized_pr_url,
            head_branch,
            tracked_head,
            batch_key,
            trigger,
            max_auto_revisions_per_pr,
            auto_revise_cooldown_secs,
            repository,
            forge_authority,
            now_unix,
            now_nanos,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoReviseQueued {
    pub run_id: String,
    pub newly_inserted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoReviseConflict {
    pub run_id: String,
    pub identifier: String,
    pub stage: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoReviseCapReached {
    pub queued: u32,
    pub cap: u32,
    pub newly_notified: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoReviseCooldown {
    pub remaining_secs: i64,
}

/// Atomic outcome of [`admit_auto_revise_run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AutoReviseAdmitOutcome {
    Queued(AutoReviseQueued),
    HoldActive,
    HoldUnreadable(String),
    LedgerUnreadable(String),
    AuthorizationStale,
    ParentStale,
    ConflictingRun(AutoReviseConflict),
    LandQueueActive(String),
    AlreadyHandled,
    CapReached(AutoReviseCapReached),
    Cooldown(AutoReviseCooldown),
}

async fn has_blocking_run_question(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    require_table: bool,
) -> std::result::Result<bool, OrderWriteError> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'run_questions')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if !exists {
        return Ok(require_table);
    }
    let key_corrupt: bool = sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM run_questions
            WHERE typeof(run_id) != 'text' OR typeof(attempt) != 'integer' OR typeof(status) != 'text'
         )",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if key_corrupt {
        return Ok(true);
    }
    let statuses: Vec<String> =
        sqlx::query_scalar("SELECT status FROM run_questions WHERE run_id = ? AND attempt = ?")
            .bind(run_id)
            .bind(attempt)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
    Ok(statuses.iter().any(|s| {
        s == "pending"
            || !matches!(
                s.as_str(),
                "answered" | "cancelled" | "expired" | "dismissed"
            )
    }))
}

fn parse_strict_pr_url(raw: &str) -> Option<PrRef> {
    if raw.is_empty() || raw != raw.trim() {
        return None;
    }
    let pr = PrRef::parse(raw)?;
    if pr.repo().path().has_dot_segment() {
        return None;
    }
    let without_opt_slash = raw.strip_suffix('/').unwrap_or(raw);
    if without_opt_slash.to_ascii_lowercase() != pr.canonical_url() {
        return None;
    }
    Some(pr)
}

async fn land_queue_has_required_columns(
    conn: &mut SqliteConnection,
    trigger: &AutoReviseTrigger,
) -> std::result::Result<Option<bool>, OrderWriteError> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'land_queue')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if !exists {
        return Ok(None);
    }
    let cols: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info('land_queue')")
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    let has_all = [
        "id",
        "repository",
        "pr_number",
        "pr_url",
        "run_id",
        "state",
        "branch",
    ]
    .iter()
    .all(|req| cols.iter().any(|c| c == req));
    let transfer_ready = !matches!(trigger, AutoReviseTrigger::ExternalFeedback(_))
        // The transfer reads the identity and updates the candidate through
        // update_land_queue_state_if_effective_head in the same transaction.
        || [
            "target_id", "rebased_head", "queued_head", "patch_id", "reason",
            "failing_checks", "failure_card", "batch_id", "updated_at",
        ]
            .iter()
            .all(|req| cols.iter().any(|c| c == req));
    Ok(Some(has_all && transfer_ready))
}

pub async fn admit_auto_revise_run(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    req: &AdmitAutoReviseRunRequest,
    now: OffsetDateTime,
) -> std::result::Result<AutoReviseAdmitOutcome, OrderWriteError> {
    // 1. Re-check execution_hold using the shared strict raw-text decoder
    // (rejecting duplicate JSON keys recursively, fail-closed on active or malformed).
    match crate::expediter::read_execution_hold_strict(conn).await {
        Ok(order_up_core::settings::ExecutionHoldState::Clear) => {}
        Ok(order_up_core::settings::ExecutionHoldState::Active) => {
            return Ok(AutoReviseAdmitOutcome::HoldActive);
        }
        Ok(order_up_core::settings::ExecutionHoldState::Unreadable) => {
            return Ok(AutoReviseAdmitOutcome::HoldUnreadable(
                "invalid or duplicate-key execution_hold".to_owned(),
            ));
        }
        Err(err) => return Ok(AutoReviseAdmitOutcome::HoldUnreadable(err.to_string())),
    }

    // 2. Strictly parse settings["pr_auto_revise_state"] from raw JSON text
    // (rejecting duplicate keys recursively; fail-closed on corrupt/unreadable).
    let raw_ledger =
        match crate::expediter::setting_raw_text(conn, PR_AUTO_REVISE_SETTING_KEY).await {
            Ok(val) => val,
            Err(err) => return Ok(AutoReviseAdmitOutcome::LedgerUnreadable(err.to_string())),
        };
    let mut ledger = match raw_ledger.as_deref() {
        None => AutoReviseLedger::default(),
        Some(raw_text) => match order_up_core::expediter::parse_json_no_duplicate_keys(raw_text)
            .and_then(|val| AutoReviseLedger::try_parse(Some(&val)))
        {
            Ok(parsed) => parsed,
            Err(err) => return Ok(AutoReviseAdmitOutcome::LedgerUnreadable(err.to_string())),
        },
    };

    // 2a. For Active Expediter CI revisions, atomically verify durable current
    // Active sweep authorization BEFORE any mutation (including before cap
    // notifications or run insertion). Reject absent, corrupt, disabled,
    // superseded, already-consumed, or drifted (A->B) authorizations fail-closed.
    let active_auth_state: Option<(ExpediterState, usize)> = match &req.trigger {
        AutoReviseTrigger::OwnerChanges { .. } => None,
        AutoReviseTrigger::ExternalFeedback(guard) => {
            if !guard.matches_pending(conn, req).await {
                return Ok(AutoReviseAdmitOutcome::AuthorizationStale);
            }
            None
        }
        AutoReviseTrigger::CiFailure(ci_guard) => {
            let Ok(Some(raw_exp)) =
                crate::expediter::setting_raw_text(conn, WORKSTREAM_EXPEDITER_SETTING_KEY).await
            else {
                return Ok(AutoReviseAdmitOutcome::AuthorizationStale);
            };
            let Ok(exp_state) = ExpediterState::try_parse_str(Some(&raw_exp), None) else {
                return Ok(AutoReviseAdmitOutcome::AuthorizationStale);
            };
            if exp_state.config.mode != ExpediterMode::Active
                || exp_state.sweep_seq != ci_guard.sweep_seq
                || exp_state.last_sweep_at != Some(ci_guard.expected_last_sweep_at)
            {
                return Ok(AutoReviseAdmitOutcome::AuthorizationStale);
            }
            let Some(auth_idx) = exp_state.pending_active_proposals.iter().position(|entry| {
                entry.sweep_seq == ci_guard.sweep_seq
                    && entry.fingerprint == ci_guard.expected_fingerprint
                    && entry.run_id == req.parent_run_id
                    && entry.target_id == req.target_id
                    && entry.ci_authorization.attempt == req.parent_attempt
                    && entry.ci_authorization.normalized_pr_url == req.normalized_pr_url
                    && entry.ci_authorization.tracked_head == req.tracked_head
                    && entry.ci_authorization.batch_key == req.batch_key
                    && entry.ci_authorization.failing_identities
                        == ci_guard.expected_failed_identities
            }) else {
                return Ok(AutoReviseAdmitOutcome::AuthorizationStale);
            };
            Some((exp_state, auth_idx))
        }
    };

    // 2b. Verify PR observations are not tainted for this parent run, no pending/unresolved
    // or unreadable PR branch-update intent exists for `(parent_run_id, parent_attempt)`,
    // the parent run still owns this exact open PR (stage, attempt, head, branch, URL),
    // AND the triggering owner review batch is still live and valid in `pr_owner_feedback`.
    if crate::expediter::read_pr_watch_tainted_strict(conn)
        .await
        .is_run_tainted(&req.parent_run_id, req.parent_attempt)
    {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    }
    if crate::controller_store::has_pending_pr_branch_update_row(
        conn,
        &req.parent_run_id,
        req.parent_attempt,
    )
    .await?
    {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    }
    // Owner, CI and external feedback revisions serialize with close reservations.
    // After a restart, an unresolved close still owns each of these identities.
    if crate::controller_store::pr_mutation_blocked_by_close(
        conn,
        Some(&req.parent_run_id),
        req.repository.trim(),
        req.pr_number,
        &req.target_id,
        &req.head_branch,
    )
    .await?
    {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    }
    let parent_row = sqlx::query(
        "SELECT stage, attempt, cancel, target_id, pr_url, published_branch, published_head, head, summary
         FROM runs
         WHERE id = ?",
    )
    .bind(&req.parent_run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let Some(parent_row) = parent_row else {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    };
    let parent_stage: String = parent_row
        .try_get("stage")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run stage".to_owned()))?;
    let parent_attempt: i64 = parent_row
        .try_get("attempt")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run attempt".to_owned()))?;
    let parent_cancel: i64 = parent_row
        .try_get("cancel")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run cancel".to_owned()))?;
    let parent_target_id: String = parent_row
        .try_get("target_id")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run target_id".to_owned()))?;
    let parent_pr_url: Option<String> = parent_row
        .try_get("pr_url")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run pr_url".to_owned()))?;
    let parent_branch: Option<String> = parent_row
        .try_get("published_branch")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run published_branch".to_owned()))?;
    let parent_summary: String = parent_row
        .try_get::<Option<String>, _>("summary")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run summary".to_owned()))?
        .unwrap_or_default();
    let _parent_published_head: Option<String> = parent_row
        .try_get("published_head")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run published_head".to_owned()))?;
    let _parent_head: Option<String> = parent_row
        .try_get("head")
        .map_err(|_| OrderUpError::InvalidData("corrupt parent run head".to_owned()))?;
    let live_tracked_head = match crate::expediter::resolve_tracked_pr_head(&parent_row) {
        crate::expediter::ResolvedTrackedHead::Valid(h) => Some(h),
        crate::expediter::ResolvedTrackedHead::Absent
        | crate::expediter::ResolvedTrackedHead::InvalidOrUnreadable => None,
    };
    let parent_valid = parent_cancel == 0
        && parent_stage == "pr_open"
        && parent_attempt == req.parent_attempt
        && parent_target_id == req.target_id
        && !is_unknown_write_outcome_summary(&parent_summary)
        && parent_pr_url
            .as_deref()
            .is_some_and(|u| normalize_pr_url(u) == req.normalized_pr_url)
        && parent_branch.as_deref() == Some(req.head_branch.as_str())
        && live_tracked_head.as_deref() == Some(req.tracked_head.as_str());
    if !parent_valid {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    }
    let require_strict_tables = !matches!(req.trigger, AutoReviseTrigger::OwnerChanges { .. });
    if has_blocking_run_question(
        conn,
        &req.parent_run_id,
        req.parent_attempt,
        require_strict_tables,
    )
    .await?
    {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    }

    // Revalidate the live triggering evidence inside the write transaction so
    // replaced observations, withdrawn approvals, concurrent owner changes, or
    // recovered/un-graced CI never admit a stale revision.
    let has_owner_fb_table: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'pr_owner_feedback')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if !has_owner_fb_table {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    }
    let Some(fb_row) = sqlx::query(
        "SELECT head, pr_url, owner, observed, reviews
         FROM pr_owner_feedback
         WHERE run_id = ? AND attempt = ?",
    )
    .bind(&req.parent_run_id)
    .bind(req.parent_attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    else {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    };
    let crate::expediter::OwnerFbRow::Matched {
        head: fb_head,
        norm_pr_url: fb_url,
        state: crate::expediter::DecodedOwnerFb::Valid(valid_fb),
    } = crate::expediter::decode_owner_fb_sqlite_row(&fb_row)
    else {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    };
    let fb_timestamps_ok = fb_head == req.tracked_head
        && fb_url == req.normalized_pr_url
        && valid_fb.observed_nanos <= req.now_nanos
        && valid_fb
            .latest_submitted_nanos
            .is_none_or(|t| t <= req.now_nanos);
    if !fb_timestamps_ok {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    }
    match &req.trigger {
        AutoReviseTrigger::OwnerChanges { .. } => {
            let live_batch_matches = valid_fb.has_changes_requested
                && !valid_fb.changes_requested_review_ids.is_empty()
                && order_up_core::pr_advance::review_batch_key(
                    &req.normalized_pr_url,
                    &req.tracked_head,
                    &valid_fb.changes_requested_review_ids,
                ) == req.batch_key;
            if !live_batch_matches {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            }
        }
        AutoReviseTrigger::ExternalFeedback(guard) => {
            if valid_fb.has_changes_requested
                || !fb_row.try_get::<String, _>("owner").is_ok_and(|owner| {
                    owner
                        .trim()
                        .eq_ignore_ascii_case(guard.expected_owner.trim())
                })
            {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            }
        }
        AutoReviseTrigger::CiFailure(ci_guard) => {
            let Ok(fb_owner) = fb_row.try_get::<String, _>("owner") else {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            };
            if !fb_owner
                .trim()
                .eq_ignore_ascii_case(ci_guard.expected_owner.trim())
                || valid_fb.has_changes_requested
            {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            }
            let has_ci_table: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'pr_ci_observations')",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
            if !has_ci_table {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            }
            let Some(ci_row) = sqlx::query(
                "SELECT head, pr_url, observed, checks
                 FROM pr_ci_observations
                 WHERE run_id = ? AND attempt = ?",
            )
            .bind(&req.parent_run_id)
            .bind(req.parent_attempt)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?
            else {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            };
            let (Ok(ci_head), Ok(ci_pr_url), Ok(ci_observed), Ok(ci_checks_raw)) = (
                ci_row.try_get::<String, _>("head"),
                ci_row.try_get::<String, _>("pr_url"),
                ci_row.try_get::<String, _>("observed"),
                ci_row.try_get::<String, _>("checks"),
            ) else {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            };
            if ci_head != req.tracked_head || normalize_pr_url(&ci_pr_url) != req.normalized_pr_url
            {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            }
            let Some(valid_ci) = decode_ci_observation(&ci_observed, &ci_checks_raw) else {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            };
            if valid_ci.observed_nanos > req.now_nanos || valid_ci.active_failures.is_empty() {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            }
            let expected_hashes: BTreeSet<&str> = ci_guard
                .expected_failed_identities
                .iter()
                .map(String::as_str)
                .collect();
            let grace_nanos = i128::from(ci_guard.ci_grace_secs) * 1_000_000_000;
            let mut live_hashes: BTreeSet<String> = BTreeSet::new();
            for failure in &valid_ci.active_failures {
                let Some(ref hash) = failure.name_hash else {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                };
                if failure.completed_nanos > req.now_nanos {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                }
                if req
                    .now_nanos
                    .checked_sub(failure.completed_nanos)
                    .is_none_or(|elapsed| elapsed < grace_nanos)
                {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                }
                live_hashes.insert(hash.clone());
            }
            if live_hashes.len() != expected_hashes.len()
                || !live_hashes
                    .iter()
                    .all(|h| expected_hashes.contains(h.as_str()))
            {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            }
        }
    }

    // 3. Re-check active-run conflicts inside this write transaction (no TOCTOU window).
    // Any corrupt active-run column or unreadable JSON task_spec refuses admission fail-closed.
    let active_rows = sqlx::query(
        "SELECT id, identifier, target_id, stage, pr_url, published_branch, task_spec
         FROM runs
         WHERE cancel = 0 AND stage != 'pr_open'",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in &active_rows {
        let stage: String = row
            .try_get("stage")
            .map_err(|_| OrderUpError::InvalidData("corrupt active run stage column".to_owned()))?;
        if !ACTIVE_STAGES.contains(&stage.as_str()) {
            continue;
        }
        let task_spec: Option<String> = row.try_get("task_spec").map_err(|_| {
            OrderUpError::InvalidData("corrupt active run task_spec column".to_owned())
        })?;
        if let Some(raw_spec) = task_spec.as_deref() {
            order_up_core::expediter::parse_json_no_duplicate_keys(raw_spec).map_err(|_| {
                OrderUpError::InvalidData("corrupt active run task_spec JSON".to_owned())
            })?;
        }
        if pr_review_inputs(task_spec.as_deref()).is_some()
            || run_task_kind(task_spec.as_deref()).as_deref() == Some(PR_REVIEW_TASK)
        {
            continue;
        }
        let run_pr_url: Option<String> = row.try_get("pr_url").map_err(|_| {
            OrderUpError::InvalidData("corrupt active run pr_url column".to_owned())
        })?;
        let run_target_id: String = row.try_get("target_id").map_err(|_| {
            OrderUpError::InvalidData("corrupt active run target_id column".to_owned())
        })?;
        let run_branch: Option<String> = row.try_get("published_branch").map_err(|_| {
            OrderUpError::InvalidData("corrupt active run published_branch column".to_owned())
        })?;
        let same_url = run_pr_url
            .as_deref()
            .is_some_and(|u| normalize_pr_url(u) == req.normalized_pr_url);
        let same_branch = run_target_id == req.target_id
            && run_branch.as_deref() == Some(req.head_branch.as_str());
        let queued_revise = pr_revise_inputs(task_spec.as_deref()).is_some_and(|rv| {
            normalize_pr_url(&rv.pr_url) == req.normalized_pr_url
                || (run_target_id == req.target_id && rv.head_branch == req.head_branch)
        });
        if same_url || same_branch || queued_revise {
            let conflict_id: String = row.try_get("id").map_err(|_| {
                OrderUpError::InvalidData("corrupt conflicting run id column".to_owned())
            })?;
            let conflict_identifier: String = row.try_get("identifier").map_err(|_| {
                OrderUpError::InvalidData("corrupt conflicting run identifier column".to_owned())
            })?;
            return Ok(AutoReviseAdmitOutcome::ConflictingRun(AutoReviseConflict {
                run_id: conflict_id,
                identifier: conflict_identifier,
                stage,
            }));
        }
    }

    // 3b. Re-check active/blocked Land Queue ownership inside this same write
    // transaction using strict `(lower(repository), pr_number)`, `run_id`,
    // consistent `pr_url`, and `branch` identity checks so a concurrent
    // enrollment cannot leave the same PR both queued for landing and assigned
    // a new automatic revision.
    let expected_repo = RepoPath::parse(req.repository.trim()).ok_or_else(|| {
        OrderUpError::InvalidData("auto-revise admission invalid repository".to_owned())
    })?;
    match land_queue_has_required_columns(conn, &req.trigger).await? {
        None => {
            if require_strict_tables {
                return Ok(AutoReviseAdmitOutcome::ParentStale);
            }
        }
        Some(false) => {
            return Ok(AutoReviseAdmitOutcome::ParentStale);
        }
        Some(true) => {
            // Only the exact waiting entry can transfer ownership. All other active
            // entries still conflict, including a second entry for this same PR.
            let transfer = if let AutoReviseTrigger::ExternalFeedback(guard) = &req.trigger {
                let matches: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM land_queue WHERE id = ? AND state = 'waiting_checks'
             AND run_id = ? AND target_id = ? AND lower(repository) = lower(?)
             AND pr_number = ? AND branch = ? AND COALESCE(rebased_head, queued_head) = ?)",
        )
        .bind(guard.entry_id)
        .bind(&req.parent_run_id)
        .bind(&req.target_id)
        .bind(&req.repository)
        .bind(req.pr_number as i64)
        .bind(&req.head_branch)
        .bind(&req.tracked_head)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
                if !matches {
                    return Ok(AutoReviseAdmitOutcome::AuthorizationStale);
                }
                Some(guard.entry_id)
            } else {
                None
            };
            let lq_rows = sqlx::query(
                "SELECT id AS entry_id, repository, pr_number, pr_url, run_id, state, branch,
                        typeof(repository) AS repository_type,
                        typeof(pr_number) AS pr_number_type,
                        typeof(pr_url) AS pr_url_type,
                        typeof(run_id) AS run_id_type,
                        typeof(state) AS state_type,
                        typeof(branch) AS branch_type
                 FROM land_queue
                 WHERE state NOT IN ('merged', 'dequeued', 'cancelled')
                    OR typeof(state) != 'text'",
            )
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for row in lq_rows {
                let (
                    Ok(state_type),
                    Ok(repo_type),
                    Ok(num_type),
                    Ok(url_type),
                    Ok(run_id_type),
                    Ok(branch_type),
                ) = (
                    row.try_get::<String, _>("state_type"),
                    row.try_get::<String, _>("repository_type"),
                    row.try_get::<String, _>("pr_number_type"),
                    row.try_get::<String, _>("pr_url_type"),
                    row.try_get::<String, _>("run_id_type"),
                    row.try_get::<String, _>("branch_type"),
                )
                else {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                };
                if state_type != "text"
                    || repo_type != "text"
                    || num_type != "integer"
                    || url_type != "text"
                    || (run_id_type != "null" && run_id_type != "text")
                    || branch_type != "text"
                {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                }
                let (
                    Ok(lq_state),
                    Ok(lq_repo_raw),
                    Ok(lq_pr_num_raw),
                    Ok(lq_pr_url),
                    Ok(lq_run_id),
                    Ok(lq_branch),
                ) = (
                    row.try_get::<String, _>("state"),
                    row.try_get::<String, _>("repository"),
                    row.try_get::<i64, _>("pr_number"),
                    row.try_get::<String, _>("pr_url"),
                    row.try_get::<Option<String>, _>("run_id"),
                    row.try_get::<String, _>("branch"),
                )
                else {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                };
                if !matches!(
                    lq_state.as_str(),
                    "queued" | "blocked" | "rebasing" | "verifying" | "waiting_checks" | "merging"
                ) {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                }
                if let Some(ref rid) = lq_run_id {
                    if validate_safe_identity("land_queue.run_id", rid).is_err() {
                        return Ok(AutoReviseAdmitOutcome::ParentStale);
                    }
                }
                let Some(lq_repo) = RepoPath::parse(&lq_repo_raw).filter(|r| !r.has_dot_segment())
                else {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                };
                let Some(lq_pr_num) = u64::try_from(lq_pr_num_raw).ok().filter(|&n| n >= 1) else {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                };
                let Some(lq_url_ref) = parse_strict_pr_url(&lq_pr_url) else {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                };
                if *lq_url_ref.repo().path() != lq_repo || lq_url_ref.number() != lq_pr_num {
                    return Ok(AutoReviseAdmitOutcome::ParentStale);
                }
                let same_parent = lq_run_id.as_deref() == Some(req.parent_run_id.as_str());
                let same_repo_pr = lq_repo == expected_repo && lq_pr_num == req.pr_number;
                let same_repo_branch = lq_repo == expected_repo && lq_branch == req.head_branch;
                if same_parent
                    && same_repo_pr
                    && same_repo_branch
                    && transfer.is_some_and(|id| row.try_get::<i64, _>("entry_id").ok() == Some(id))
                {
                    continue;
                }
                if same_parent || same_repo_pr || same_repo_branch {
                    return Ok(AutoReviseAdmitOutcome::LandQueueActive(lq_state));
                }
            }
        }
    }

    // 3c. For Expediter Active CI admission, verify `parent_run_id` is still the
    // canonical `pr_open` observer for `normalized_pr_url` inside this write tx
    // so post-sweep observer replacement during forge inspection defers the
    // superseded authorization instead of binding a child run to a stale parent.
    if matches!(req.trigger, AutoReviseTrigger::CiFailure(_))
        && !crate::expediter::is_canonical_pr_open_observer_in_tx(
            conn,
            &req.parent_run_id,
            &req.normalized_pr_url,
            req.now_nanos,
        )
        .await?
    {
        return Ok(AutoReviseAdmitOutcome::AuthorizationStale);
    }

    // 4. Collect all currently-open `pr_open` PR URLs so pruning never evicts open PR caps.
    let mut open_pr_urls: BTreeSet<String> = BTreeSet::new();
    open_pr_urls.insert(req.normalized_pr_url.clone());
    let open_rows = sqlx::query(
        "SELECT pr_url FROM runs WHERE stage = 'pr_open' AND pr_url IS NOT NULL AND cancel = 0",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    for row in open_rows {
        let url: String = row
            .try_get("pr_url")
            .map_err(|_| OrderUpError::InvalidData("corrupt open run pr_url column".to_owned()))?;
        let norm = normalize_pr_url(&url);
        if !norm.is_empty() {
            open_pr_urls.insert(norm);
        }
    }

    // 5. Reconstruct durable auto-revise history from `runs` keyed strictly by normalized
    // PR URL (not target_id, so re-enrolling a repo under a new target ID preserves caps),
    // validated through `parse_strict_auto_revise_task` AND matched against any stored
    // `run_provenance.repository` so runs belonging to another repository cannot consume
    // this PR's budget or suppress its batches. Refuse admission fail-closed on corrupt
    // SQLite columns, unreadable task_spec JSON, corrupt provenance, or malformed `created`.
    let has_provenance = has_run_provenance_table(conn).await?;
    let mut handled_batches: BTreeSet<String> = BTreeSet::new();
    let mut durable_last_queued_at: i64 = 0;
    let hist_rows = if has_provenance {
        sqlx::query(
            "SELECT r.task_spec, r.created, p.repository
             FROM runs r
             LEFT JOIN run_provenance p ON p.run_id = r.id
             WHERE r.task_spec IS NOT NULL",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?
    } else {
        sqlx::query(
            "SELECT task_spec, created, NULL AS repository
             FROM runs
             WHERE task_spec IS NOT NULL",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?
    };
    for row in hist_rows {
        let raw_spec: String = row.try_get("task_spec").map_err(|_| {
            OrderUpError::InvalidData("corrupt auto-revise history task_spec column".to_owned())
        })?;
        order_up_core::expediter::parse_json_no_duplicate_keys(&raw_spec).map_err(|_| {
            OrderUpError::InvalidData("corrupt auto-revise history task_spec JSON".to_owned())
        })?;
        let persisted_repo: Option<String> = row.try_get("repository").map_err(|_| {
            OrderUpError::InvalidData("corrupt run_provenance.repository column".to_owned())
        })?;
        if !raw_spec.contains("auto_revise_batch_key") {
            continue;
        }
        let Ok(strict) = parse_strict_auto_revise_task(Some(&raw_spec)) else {
            continue;
        };
        if strict.normalized_pr_url != req.normalized_pr_url {
            continue;
        }
        if !provenance_matches_repo(persisted_repo.as_deref(), &strict.repository) {
            continue;
        }
        handled_batches.insert(strict.batch_key);
        let created: String = row.try_get("created").map_err(|_| {
            OrderUpError::InvalidData("corrupt auto-revise history created column".to_owned())
        })?;
        let dt = order_up_core::parse_strict_rfc3339_utc(&created).ok_or_else(|| {
            OrderUpError::InvalidData("malformed auto-revise history created timestamp".to_owned())
        })?;
        durable_last_queued_at = durable_last_queued_at.max(dt.unix_timestamp());
    }

    let ledger_rec = ledger.get(&req.normalized_pr_url);
    if let Some(rec) = ledger_rec {
        for batch in &rec.handled_batches {
            handled_batches.insert(batch.clone());
        }
    }
    let durable_count = u32::try_from(handled_batches.len()).unwrap_or(u32::MAX);
    let revisions_queued = ledger_rec
        .map_or(0, |r| r.revisions_queued)
        .max(durable_count);
    let last_queued_at = ledger_rec
        .map_or(0, |r| r.last_queued_at)
        .max(durable_last_queued_at);

    // 6. Enforce dedup, cap, and cooldown inside the transaction.
    if handled_batches.contains(&req.batch_key) {
        return Ok(AutoReviseAdmitOutcome::AlreadyHandled);
    }
    if revisions_queued >= req.max_auto_revisions_per_pr {
        let newly_notified = ledger.record_cap_notified(
            req.normalized_pr_url.clone(),
            req.batch_key.clone(),
            req.now_unix,
            &open_pr_urls,
        );
        if newly_notified {
            let next_val = serde_json::to_value(&ledger).map_err(|e| {
                OrderUpError::InvalidData(format!("encode auto-revise ledger: {e}"))
            })?;
            controller
                .set_setting(conn, PR_AUTO_REVISE_SETTING_KEY, &next_val)
                .await?;
            let _ = controller
                .record_run_event(
                    conn,
                    &RecordRunEventRequest {
                        run_id: req.parent_run_id.clone(),
                        stage: "pr_open".to_owned(),
                        summary: format!(
                            "Auto-revise cap reached for PR #{} ({revisions_queued}/{} automatic revisions used); awaiting manual revise or decision.",
                            req.pr_number, req.max_auto_revisions_per_pr
                        ),
                        stamp: None,
                        notice: None,
                        emit_outbox: false,
                    },
                    now,
                )
                .await?;
        }
        return Ok(AutoReviseAdmitOutcome::CapReached(AutoReviseCapReached {
            queued: revisions_queued,
            cap: req.max_auto_revisions_per_pr,
            newly_notified,
        }));
    }
    let cooldown = req.auto_revise_cooldown_secs as i64;
    let elapsed = req.now_unix.saturating_sub(last_queued_at);
    if last_queued_at > 0 && elapsed < cooldown {
        return Ok(AutoReviseAdmitOutcome::Cooldown(AutoReviseCooldown {
            remaining_secs: cooldown.saturating_sub(elapsed),
        }));
    }

    // 7. Look up parent Paseo binding inside the transaction; propagate DB errors so a
    // transient lookup failure never creates a permanently unbound revision.
    let parent_binding = binding_for_run(conn, &req.parent_run_id).await?;

    // 8. Insert the pr-revise run + repository provenance in the same transaction.
    let (inserted_run_id, newly_inserted) = if let Some(binding) = parent_binding {
        let outcome = insert_run_with_paseo_binding(
            controller,
            conn,
            &req.run_req,
            &CreatePaseoBindingRequest {
                owner: binding.owner,
                paseo_server_id: binding.paseo_server_id,
                conversation_agent_id: binding.conversation_agent_id,
                workspace_id: binding.workspace_id,
                submission_id: format!("auto-revise:{}", req.batch_key),
                mode: binding.mode,
            },
            now,
        )
        .await?;
        if outcome.deduplicated {
            if !existing_run_matches_auto_revise(
                conn,
                has_provenance,
                &outcome.run_id,
                &req.batch_key,
                &req.normalized_pr_url,
            )
            .await?
            {
                return Err(OrderWriteError::Domain(OrderUpError::Conflict(format!(
                    "paseo submission `auto-revise:{}` collides with unrelated run `{}`",
                    req.batch_key, outcome.run_id
                ))));
            }
        } else {
            record_run_repository_sql(
                conn,
                &outcome.run_id,
                &req.target_id,
                &req.repository,
                req.forge_authority.as_deref(),
                now,
            )
            .await?;
        }
        (outcome.run_id, !outcome.deduplicated)
    } else {
        let fallback_id = req.run_req.run_id.clone().unwrap_or_default();
        match controller
            .insert_with_provenance(
                conn,
                &req.run_req,
                &req.repository,
                req.forge_authority.as_deref(),
                now,
            )
            .await
        {
            Ok(outcome) => (outcome.run_id, true),
            Err(OrderWriteError::Domain(OrderUpError::Conflict(msg))) => {
                // Only treat a UNIQUE conflict as idempotent deduplication when the
                // existing row actually belongs to this exact automatic revision batch,
                // PR URL, and repository provenance; propagate unrelated run-ID collisions
                // without touching the ledger or consuming revision budget.
                if existing_run_matches_auto_revise(
                    conn,
                    has_provenance,
                    &fallback_id,
                    &req.batch_key,
                    &req.normalized_pr_url,
                )
                .await?
                {
                    (fallback_id, false)
                } else {
                    return Err(OrderWriteError::Domain(OrderUpError::Conflict(msg)));
                }
            }
            Err(err) => return Err(err),
        }
    };

    if let AutoReviseTrigger::ExternalFeedback(guard) = &req.trigger {
        // Candidate, child, dispositions and both budgets commit together.
        let id = guard.entry_id;
        let mut feedback = guard.expected_ledger.clone();
        if newly_inserted {
            feedback.revisions_queued = feedback.revisions_queued.saturating_add(1);
        }
        for (key, defect) in &guard.defects {
            let record = feedback.records.get_mut(key).ok_or_else(|| {
                OrderUpError::Conflict("pending feedback missing during admission".into())
            })?;
            record.updated_at = req.now_unix;
            record.disposition =
                ExternalFeedbackDisposition::ConfirmedRevisionQueued(QueuedFeedbackRevision {
                    category: defect.category,
                    severity: defect.severity,
                    verified_path: defect.file_path.clone(),
                    line_start: defect.line_start,
                    line_end: defect.line_end,
                    revision_run_id: inserted_run_id.clone(),
                    summary: format!(
                        "Investigate a possible {} at the verified location.",
                        defect.category.as_str()
                    ),
                    evaluated_at: req.now_unix,
                });
        }
        feedback.validate(&req.repository, req.pr_number)?;
        let key = external_feedback_ledger_key(&req.repository, req.pr_number);
        let value =
            serde_json::to_value(feedback).map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        controller.set_setting(conn, &key, &value).await?;
        let reason = format!("EXTERNAL_FEEDBACK_REVISION_QUEUED: queued investigation {inserted_run_id} for independent verification.");
        let mut card = FailureCard::new(
            FailureKind::Other,
            reason.clone(),
            format!(
                "order-up-pr queue add {} --repo {}",
                req.pr_number, req.repository
            ),
        );
        card.head = Some(req.tracked_head.clone());
        let update = UpdateLandQueueStateRequest {
            id,
            state: LandQueueState::Dequeued,
            rebased_head: None,
            patch_id: None,
            reason: Some(reason),
            failing_checks: Some(Vec::new()),
            batch_id: Some(None),
            failure_card: Some(card.enforce_bound()),
        };
        if controller
            .update_land_queue_state_if_effective_head(conn, &update, &req.tracked_head, now)
            .await?
            != LandQueueHeadGuardOutcome::Updated
        {
            // Roll back the child insertion as well as the queue transition.
            return Err(OrderUpError::Conflict(
                "feedback candidate changed during admission".into(),
            )
            .into());
        }
    }

    // 9. Atomically persist updated ledger (preserving all open PR entries),
    // consume the single-use Active sweep authorization if applicable, and
    // record parent event inside this same SQLite transaction.
    ledger.record_queued(
        req.normalized_pr_url.clone(),
        req.batch_key.clone(),
        inserted_run_id.clone(),
        req.now_unix,
        &open_pr_urls,
    );
    let next_val = serde_json::to_value(&ledger)
        .map_err(|e| OrderUpError::InvalidData(format!("encode auto-revise ledger: {e}")))?;
    controller
        .set_setting(conn, PR_AUTO_REVISE_SETTING_KEY, &next_val)
        .await?;

    if let Some((mut exp_state, auth_idx)) = active_auth_state {
        exp_state.pending_active_proposals.remove(auth_idx);
        let next_exp = serde_json::to_value(&exp_state)
            .map_err(|e| OrderUpError::InvalidData(format!("encode workstream_expediter: {e}")))?;
        controller
            .set_setting(conn, WORKSTREAM_EXPEDITER_SETTING_KEY, &next_exp)
            .await?;
    }

    if newly_inserted {
        let short_run: String = inserted_run_id.chars().take(8).collect();
        let short_head = &req.tracked_head[..req.tracked_head.len().min(12)];
        let event_summary = match &req.trigger {
            AutoReviseTrigger::OwnerChanges { review_count } => format!(
                "Auto-queued revision run {short_run} for PR #{} ({review_count} owner review(s) on `{short_head}`).",
                req.pr_number,
            ),
            AutoReviseTrigger::ExternalFeedback(guard) => format!(
                "Queued investigation {short_run} for PR #{} ({} external findings on {short_head}).",
                req.pr_number, guard.defects.len(),
            ),
            AutoReviseTrigger::CiFailure(guard) => format!(
                "Expediter auto-queued CI revision run {short_run} for PR #{} ({} failing required check(s) on `{short_head}`).",
                req.pr_number,
                guard.expected_failed_identities.len(),
            ),
        };
        let _ = controller
            .record_run_event(
                conn,
                &RecordRunEventRequest {
                    run_id: req.parent_run_id.clone(),
                    stage: "pr_open".to_owned(),
                    summary: event_summary,
                    stamp: None,
                    notice: None,
                    emit_outbox: false,
                },
                now,
            )
            .await?;
    }

    Ok(AutoReviseAdmitOutcome::Queued(AutoReviseQueued {
        run_id: inserted_run_id,
        newly_inserted,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn external_feedback_transfer_requires_queue_identity_and_head_columns() {
        use sqlx::Connection;
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        let trigger = AutoReviseTrigger::ExternalFeedback(Box::new(ExternalFeedbackAdmitGuard {
            entry_id: 1,
            expected_owner: "owner".into(),
            snapshot_digest: "a".repeat(64),
            expected_ledger: ExternalFeedbackLedger::new("example/demo", 42),
            defects: Default::default(),
        }));
        assert_eq!(
            land_queue_has_required_columns(&mut conn, &trigger)
                .await
                .unwrap(),
            None
        );
        sqlx::query(
            "CREATE TABLE land_queue (
            id INTEGER PRIMARY KEY, target_id TEXT, repository TEXT, pr_number INTEGER,
            pr_url TEXT, run_id TEXT, state TEXT, branch TEXT, queued_head TEXT)",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        assert_eq!(
            land_queue_has_required_columns(&mut conn, &trigger)
                .await
                .unwrap(),
            Some(false)
        );
        // A partial queue with both head columns still lacks the fields
        // needed to record a dequeue. Check the pre-failure-card schema too.
        sqlx::raw_sql(
            "ALTER TABLE land_queue ADD COLUMN rebased_head TEXT;
             ALTER TABLE land_queue ADD COLUMN patch_id TEXT;
             ALTER TABLE land_queue ADD COLUMN reason TEXT;
             ALTER TABLE land_queue ADD COLUMN failing_checks TEXT;
             ALTER TABLE land_queue ADD COLUMN batch_id TEXT;
             ALTER TABLE land_queue ADD COLUMN updated_at TEXT;",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        assert_eq!(
            land_queue_has_required_columns(&mut conn, &trigger)
                .await
                .unwrap(),
            Some(false)
        );
        sqlx::query("ALTER TABLE land_queue ADD COLUMN failure_card TEXT")
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(
            land_queue_has_required_columns(&mut conn, &trigger)
                .await
                .unwrap(),
            Some(true)
        );
    }

    #[test]
    fn provenance_matches_repo_rejects_blank_and_mismatched_rows() {
        let expected = RepoPath::parse("example/demo").unwrap();
        assert!(provenance_matches_repo(None, &expected));
        assert!(provenance_matches_repo(Some("example/demo"), &expected));
        assert!(provenance_matches_repo(Some("Example/Demo"), &expected));
        assert!(!provenance_matches_repo(Some(""), &expected));
        assert!(!provenance_matches_repo(Some("   "), &expected));
        assert!(!provenance_matches_repo(Some("other/repo"), &expected));
    }
}
