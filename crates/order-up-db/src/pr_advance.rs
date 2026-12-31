//! Atomic sole-writer admission for bounded automatic `pr-revise` runs.
//!
//! All mutable admission guards (`execution_hold`, strict `pr_auto_revise_state`
//! ledger parsing, active-run conflict checks, durable `runs`-table accounting,
//! parent Paseo binding lookup, run + provenance insertion, ledger persistence,
//! and parent timeline event recording) run inside one SQLite write transaction.

use std::collections::BTreeSet;

use order_up_core::forge::{PrRef, RepoPath};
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
    ControllerStore, InsertRunRequest, RecordRunEventRequest, ACTIVE_STAGES,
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
struct StrictAutoReviseTask {
    pr_number: u64,
    repository: RepoPath,
    normalized_pr_url: String,
    head_branch: String,
    queued_head: String,
    batch_key: String,
}

fn parse_strict_auto_revise_task(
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

fn provenance_matches_repo(persisted_repo: Option<&str>, expected_repo: &RepoPath) -> bool {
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

/// Unvalidated fields used to build a validated [`AdmitAutoReviseRunRequest`].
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

/// Validated, evidence-bound, non-`Clone` admission token consumed by
/// [`admit_auto_revise_run`]. Constructed exclusively through [`Self::try_new`],
/// guaranteeing policy bounds, consistent automatic `pr-revise` `task_spec`,
/// exact head pinning, and PR-URL identity before any database write runs.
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
///         review_count: 1,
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
    review_count: usize,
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
        TargetPrAdvanceConfig {
            auto_revise_on_owner_changes: true,
            max_auto_revisions_per_pr: input.max_auto_revisions_per_pr,
            auto_revise_cooldown_secs: input.auto_revise_cooldown_secs,
        }
        .validate()?;

        if input.parent_run_id.trim().is_empty() {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires non-empty parent_run_id".to_owned(),
            ));
        }
        if input.parent_attempt < 1 {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires parent_attempt >= 1".to_owned(),
            ));
        }
        if now_nanos.div_euclid(1_000_000_000) != i128::from(input.now_unix) {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission `now_nanos` must match `now_unix`".to_owned(),
            ));
        }
        if !order_up_core::is_valid_git_sha1(&input.tracked_head) {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires a valid 40-hex tracked_head".to_owned(),
            ));
        }
        if input.target_id.trim().is_empty() || input.run_req.target_id != input.target_id {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission target_id must match run_req.target_id".to_owned(),
            ));
        }
        if input.run_req.feedback_parent.as_deref() != Some(input.parent_run_id.as_str()) {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission feedback_parent must match parent_run_id".to_owned(),
            ));
        }
        if input.run_req.initial_stage != "queued" {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission run_req.initial_stage must be `queued`".to_owned(),
            ));
        }
        if input.review_count == 0 {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires at least one triggering owner review".to_owned(),
            ));
        }
        let expected_repo = RepoPath::parse(input.repository.trim()).ok_or_else(|| {
            OrderUpError::InvalidData(
                "auto-revise admission requires valid `<owner>/<name>` repository".to_owned(),
            )
        })?;
        let Some(expected_pr) = PrRef::parse_github_pr(&input.normalized_pr_url) else {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission requires valid canonical GitHub normalized_pr_url"
                    .to_owned(),
            ));
        };
        if input.normalized_pr_url != expected_pr.canonical_url()
            || expected_pr.number() != input.pr_number
            || *expected_pr.repo().path() != expected_repo
        {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission normalized_pr_url must match pr_number and repository"
                    .to_owned(),
            ));
        }

        let strict = parse_strict_auto_revise_task(input.run_req.task_spec.as_deref())?;
        if strict.pr_number != input.pr_number || strict.repository != expected_repo {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission pr_number/repository mismatch with task_spec".to_owned(),
            ));
        }
        if strict.normalized_pr_url != input.normalized_pr_url {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission pr_url mismatch with task_spec".to_owned(),
            ));
        }
        if strict.head_branch != input.head_branch {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission head_branch mismatch with task_spec".to_owned(),
            ));
        }
        if strict.queued_head != input.tracked_head {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission tracked_head must match automatic task_spec queued_head"
                    .to_owned(),
            ));
        }
        if strict.batch_key != input.batch_key {
            return Err(OrderUpError::InvalidData(
                "auto-revise admission batch_key must match automatic task_spec batch key"
                    .to_owned(),
            ));
        }

        Ok(Self {
            run_req: input.run_req,
            parent_run_id: input.parent_run_id,
            parent_attempt: input.parent_attempt,
            target_id: input.target_id,
            pr_number: input.pr_number,
            normalized_pr_url: input.normalized_pr_url,
            head_branch: input.head_branch,
            tracked_head: input.tracked_head,
            batch_key: input.batch_key,
            review_count: input.review_count,
            max_auto_revisions_per_pr: input.max_auto_revisions_per_pr,
            auto_revise_cooldown_secs: input.auto_revise_cooldown_secs,
            repository: input.repository,
            forge_authority: input.forge_authority,
            now_unix: input.now_unix,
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
    ParentStale,
    ConflictingRun(AutoReviseConflict),
    AlreadyHandled,
    CapReached(AutoReviseCapReached),
    Cooldown(AutoReviseCooldown),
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
    let parent_row = sqlx::query(
        "SELECT stage, attempt, cancel, target_id, pr_url, published_branch, published_head, head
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
        && parent_pr_url
            .as_deref()
            .is_some_and(|u| normalize_pr_url(u) == req.normalized_pr_url)
        && parent_branch.as_deref() == Some(req.head_branch.as_str())
        && live_tracked_head.as_deref() == Some(req.tracked_head.as_str());
    if !parent_valid {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
    }

    // Revalidate the live triggering owner review batch inside the transaction so
    // replaced observations, withdrawn approvals, or invalidated feedback never admit.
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
        "SELECT head, pr_url, observed, reviews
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
    let live_batch_matches = fb_head == req.tracked_head
        && fb_url == req.normalized_pr_url
        && valid_fb.observed_nanos <= req.now_nanos
        && valid_fb
            .latest_submitted_nanos
            .is_none_or(|t| t <= req.now_nanos)
        && valid_fb.has_changes_requested
        && !valid_fb.changes_requested_review_ids.is_empty()
        && order_up_core::pr_advance::review_batch_key(
            &req.normalized_pr_url,
            &req.tracked_head,
            &valid_fb.changes_requested_review_ids,
        ) == req.batch_key;
    if !live_batch_matches {
        return Ok(AutoReviseAdmitOutcome::ParentStale);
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

    // 9. Atomically persist updated ledger (preserving all open PR entries) + parent event.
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

    if newly_inserted {
        let short_run: String = inserted_run_id.chars().take(8).collect();
        let _ = controller
            .record_run_event(
                conn,
                &RecordRunEventRequest {
                    run_id: req.parent_run_id.clone(),
                    stage: "pr_open".to_owned(),
                    summary: format!(
                        "Auto-queued revision run {short_run} for PR #{} ({} owner review(s) on `{}`).",
                        req.pr_number,
                        req.review_count,
                        &req.tracked_head[..req.tracked_head.len().min(12)],
                    ),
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
