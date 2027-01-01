//! Atomic SQLite persistence for one-time owner-approved staging image builds,
//! concurrent deduplication, and uncertain-dispatch reconciliation.

use order_up_core::staging_image_builds::{
    ResolvedStagingImageBuildIntent, StagingImageBuildKind, StagingImageBuildStatus,
};
use order_up_core::OrderUpError;
use serde::{Deserialize, Serialize};
use sqlx::SqliteConnection;
use uuid::Uuid;

use crate::OrderWriteError;

/// Persisted one-time owner approval bound to one exact immutable build intent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingImageBuildApprovalRow {
    pub approval_id: String,
    pub request_id: String,
    pub build_key: String,
    pub intent_hash: String,
    pub kind: StagingImageBuildKind,
    pub repository: String,
    pub workflow: String,
    pub ref_name: String,
    pub git_ref: String,
    pub expected_sha: String,
    pub expected_worker_tree: Option<String>,
    pub expected_parent_digest: Option<String>,
    pub approved_by: String,
    pub origin_server_id: String,
    pub origin_agent_id: String,
    pub submission_id: String,
    pub approved_at: i64,
    pub expires_at: i64,
    pub consumed_at: Option<i64>,
    pub consumed_by_request_id: Option<String>,
}

/// Persisted staging image build record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingImageBuildRow {
    pub request_id: String,
    pub build_key: String,
    pub intent_hash: String,
    pub kind: StagingImageBuildKind,
    pub repository: String,
    pub workflow: String,
    pub ref_name: String,
    pub git_ref: String,
    pub expected_sha: String,
    pub expected_worker_tree: Option<String>,
    pub expected_parent_digest: Option<String>,
    pub status: StagingImageBuildStatus,
    pub approval_id: String,
    pub approved_by: String,
    pub dispatch_started_at: i64,
    pub dispatched_at: Option<i64>,
    pub run_id: Option<String>,
    pub run_attempt: Option<u32>,
    pub run_url: Option<String>,
    pub evidence_json: Option<String>,
    pub hold_reason: Option<String>,
    pub error_message: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone)]
pub struct RecordStagingImageBuildApprovalRequest {
    pub intent: ResolvedStagingImageBuildIntent,
    pub approved_by: String,
    pub origin_server_id: String,
    pub origin_agent_id: String,
    pub submission_id: String,
    pub now_unix: i64,
    pub ttl_secs: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReserveStagingImageBuildOutcome {
    Reserved(StagingImageBuildRow),
    ExistingSameRequest(StagingImageBuildRow),
    DeduplicatedActiveBuild(StagingImageBuildRow),
    RequestIdIntentDrift,
    ApprovalMissing,
    ApprovalIntentDrift,
    ApprovalExpired,
    ApprovalReplay,
    ApprovalOwnerMismatch,
}

#[derive(sqlx::FromRow)]
struct RawApprovalRow {
    approval_id: String,
    request_id: String,
    build_key: String,
    intent_hash: String,
    kind: String,
    repository: String,
    workflow: String,
    ref_name: String,
    git_ref: String,
    expected_sha: String,
    expected_worker_tree: Option<String>,
    expected_parent_digest: Option<String>,
    approved_by: String,
    origin_server_id: String,
    origin_agent_id: String,
    submission_id: String,
    approved_at: i64,
    expires_at: i64,
    consumed_at: Option<i64>,
    consumed_by_request_id: Option<String>,
}

impl RawApprovalRow {
    fn try_into_domain(self) -> Result<StagingImageBuildApprovalRow, OrderUpError> {
        let kind = StagingImageBuildKind::from_column(&self.kind).ok_or_else(|| {
            OrderUpError::InvalidData(format!("unknown staging build kind '{}'", self.kind))
        })?;
        Ok(StagingImageBuildApprovalRow {
            approval_id: self.approval_id,
            request_id: self.request_id,
            build_key: self.build_key,
            intent_hash: self.intent_hash,
            kind,
            repository: self.repository,
            workflow: self.workflow,
            ref_name: self.ref_name,
            git_ref: self.git_ref,
            expected_sha: self.expected_sha,
            expected_worker_tree: self.expected_worker_tree,
            expected_parent_digest: self.expected_parent_digest,
            approved_by: self.approved_by,
            origin_server_id: self.origin_server_id,
            origin_agent_id: self.origin_agent_id,
            submission_id: self.submission_id,
            approved_at: self.approved_at,
            expires_at: self.expires_at,
            consumed_at: self.consumed_at,
            consumed_by_request_id: self.consumed_by_request_id,
        })
    }
}

#[derive(sqlx::FromRow)]
struct RawBuildRow {
    request_id: String,
    build_key: String,
    intent_hash: String,
    kind: String,
    repository: String,
    workflow: String,
    ref_name: String,
    git_ref: String,
    expected_sha: String,
    expected_worker_tree: Option<String>,
    expected_parent_digest: Option<String>,
    status: String,
    approval_id: String,
    approved_by: String,
    dispatch_started_at: i64,
    dispatched_at: Option<i64>,
    run_id: Option<String>,
    run_attempt: Option<i64>,
    run_url: Option<String>,
    evidence_json: Option<String>,
    hold_reason: Option<String>,
    error_message: Option<String>,
    created_at: i64,
    updated_at: i64,
}

impl RawBuildRow {
    fn try_into_domain(self) -> Result<StagingImageBuildRow, OrderUpError> {
        let kind = StagingImageBuildKind::from_column(&self.kind).ok_or_else(|| {
            OrderUpError::InvalidData(format!("unknown staging build kind '{}'", self.kind))
        })?;
        let status = StagingImageBuildStatus::from_column(&self.status).ok_or_else(|| {
            OrderUpError::InvalidData(format!("unknown staging build status '{}'", self.status))
        })?;
        let run_attempt = match self.run_attempt {
            Some(v) => Some(u32::try_from(v).map_err(|_| {
                OrderUpError::InvalidData(format!("invalid run_attempt column value {v}"))
            })?),
            None => None,
        };
        Ok(StagingImageBuildRow {
            request_id: self.request_id,
            build_key: self.build_key,
            intent_hash: self.intent_hash,
            kind,
            repository: self.repository,
            workflow: self.workflow,
            ref_name: self.ref_name,
            git_ref: self.git_ref,
            expected_sha: self.expected_sha,
            expected_worker_tree: self.expected_worker_tree,
            expected_parent_digest: self.expected_parent_digest,
            status,
            approval_id: self.approval_id,
            approved_by: self.approved_by,
            dispatch_started_at: self.dispatch_started_at,
            dispatched_at: self.dispatched_at,
            run_id: self.run_id,
            run_attempt,
            run_url: self.run_url,
            evidence_json: self.evidence_json,
            hold_reason: self.hold_reason,
            error_message: self.error_message,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

const SELECT_BUILD_BY_REQUEST_ID: &str = "
    SELECT
        request_id, build_key, intent_hash, kind, repository, workflow, ref_name, git_ref,
        expected_sha, expected_worker_tree, expected_parent_digest, status, approval_id,
        approved_by, dispatch_started_at, dispatched_at, run_id, run_attempt, run_url,
        evidence_json, hold_reason, error_message, created_at, updated_at
    FROM staging_image_builds
    WHERE request_id = ?1
";

const SELECT_ACTIVE_BUILD_BY_KEY: &str = "
    SELECT
        request_id, build_key, intent_hash, kind, repository, workflow, ref_name, git_ref,
        expected_sha, expected_worker_tree, expected_parent_digest, status, approval_id,
        approved_by, dispatch_started_at, dispatched_at, run_id, run_attempt, run_url,
        evidence_json, hold_reason, error_message, created_at, updated_at
    FROM staging_image_builds
    WHERE build_key = ?1 AND status IN ('dispatching', 'dispatched', 'uncertain')
    LIMIT 1
";

const SELECT_APPROVAL_BY_REQUEST_ID: &str = "
    SELECT
        approval_id, request_id, build_key, intent_hash, kind, repository, workflow, ref_name,
        git_ref, expected_sha, expected_worker_tree, expected_parent_digest, approved_by,
        origin_server_id, origin_agent_id, submission_id, approved_at, expires_at,
        consumed_at, consumed_by_request_id
    FROM staging_image_build_approvals
    WHERE request_id = ?1
";

const SELECT_SUCCEEDED_BUZZ_AGENT_BUILDS: &str = "
    SELECT
        request_id, build_key, intent_hash, kind, repository, workflow, ref_name, git_ref,
        expected_sha, expected_worker_tree, expected_parent_digest, status, approval_id,
        approved_by, dispatch_started_at, dispatched_at, run_id, run_attempt, run_url,
        evidence_json, hold_reason, error_message, created_at, updated_at
    FROM staging_image_builds
    WHERE kind = 'buzz_agent'
      AND status = 'succeeded'
      AND evidence_json IS NOT NULL
      AND hold_reason IS NULL
    ORDER BY updated_at DESC
";

pub async fn get_staging_image_build(
    conn: &mut SqliteConnection,
    request_id: &str,
) -> Result<Option<StagingImageBuildRow>, OrderUpError> {
    let row = sqlx::query_as::<_, RawBuildRow>(SELECT_BUILD_BY_REQUEST_ID)
        .bind(request_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    row.map(RawBuildRow::try_into_domain).transpose()
}

pub async fn get_staging_image_build_approval(
    conn: &mut SqliteConnection,
    request_id: &str,
) -> Result<Option<StagingImageBuildApprovalRow>, OrderUpError> {
    let row = sqlx::query_as::<_, RawApprovalRow>(SELECT_APPROVAL_BY_REQUEST_ID)
        .bind(request_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    row.map(RawApprovalRow::try_into_domain).transpose()
}

pub async fn list_succeeded_buzz_agent_builds(
    conn: &mut SqliteConnection,
) -> Result<Vec<StagingImageBuildRow>, OrderUpError> {
    let rows = sqlx::query_as::<_, RawBuildRow>(SELECT_SUCCEEDED_BUZZ_AGENT_BUILDS)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
    rows.into_iter().map(RawBuildRow::try_into_domain).collect()
}

pub(crate) async fn record_approval(
    conn: &mut SqliteConnection,
    req: &RecordStagingImageBuildApprovalRequest,
) -> Result<StagingImageBuildApprovalRow, OrderWriteError> {
    let request_id = req.intent.request_id().as_str();
    let intent_hash = req.intent.intent_hash();
    let build_key = req.intent.build_key();
    if let Some(raw) = sqlx::query_as::<_, RawApprovalRow>(SELECT_APPROVAL_BY_REQUEST_ID)
        .bind(request_id)
        .fetch_optional(&mut *conn)
        .await?
    {
        let existing = raw.try_into_domain()?;
        if existing.intent_hash != intent_hash {
            return Err(OrderUpError::Conflict(
                "approval intent drift: request_id is already bound to a different build intent"
                    .to_owned(),
            )
            .into());
        }
        if existing.consumed_at.is_some() {
            return Err(OrderUpError::Conflict(
                "approval replay rejected: one-time approval for request_id was already consumed"
                    .to_owned(),
            )
            .into());
        }
        if existing.expires_at <= req.now_unix {
            return Err(OrderUpError::Forbidden(
                "approval expired for request_id; create a new request_id".to_owned(),
            )
            .into());
        }
        if existing.approved_by != req.approved_by {
            return Err(OrderUpError::Forbidden(
                "approval owner mismatch for request_id".to_owned(),
            )
            .into());
        }
        return Ok(existing);
    }

    let approval_id = Uuid::new_v4().hyphenated().to_string();
    let expires_at = req.now_unix.saturating_add(req.ttl_secs);
    sqlx::query(
        "INSERT INTO staging_image_build_approvals (
            approval_id, request_id, build_key, intent_hash, kind, repository, workflow,
            ref_name, git_ref, expected_sha, expected_worker_tree, expected_parent_digest,
            approved_by, origin_server_id, origin_agent_id, submission_id,
            approved_at, expires_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
    )
    .bind(&approval_id)
    .bind(request_id)
    .bind(&build_key)
    .bind(&intent_hash)
    .bind(req.intent.kind().as_str())
    .bind(req.intent.repository())
    .bind(req.intent.workflow())
    .bind(req.intent.ref_name())
    .bind(req.intent.git_ref())
    .bind(req.intent.expected_sha().as_str())
    .bind(req.intent.expected_worker_tree().map(|v| v.as_str()))
    .bind(req.intent.expected_parent_digest().map(|v| v.as_str()))
    .bind(&req.approved_by)
    .bind(&req.origin_server_id)
    .bind(&req.origin_agent_id)
    .bind(&req.submission_id)
    .bind(req.now_unix)
    .bind(expires_at)
    .execute(&mut *conn)
    .await?;

    Ok(StagingImageBuildApprovalRow {
        approval_id,
        request_id: request_id.to_owned(),
        build_key,
        intent_hash,
        kind: req.intent.kind(),
        repository: req.intent.repository().to_owned(),
        workflow: req.intent.workflow().to_owned(),
        ref_name: req.intent.ref_name().to_owned(),
        git_ref: req.intent.git_ref().to_owned(),
        expected_sha: req.intent.expected_sha().as_str().to_owned(),
        expected_worker_tree: req
            .intent
            .expected_worker_tree()
            .map(|v| v.as_str().to_owned()),
        expected_parent_digest: req
            .intent
            .expected_parent_digest()
            .map(|v| v.as_str().to_owned()),
        approved_by: req.approved_by.clone(),
        origin_server_id: req.origin_server_id.clone(),
        origin_agent_id: req.origin_agent_id.clone(),
        submission_id: req.submission_id.clone(),
        approved_at: req.now_unix,
        expires_at,
        consumed_at: None,
        consumed_by_request_id: None,
    })
}

/// Atomically checks idempotency, active `build_key` deduplication, and
/// one-time approval validity (intent hash, expiry, replay, owner), then
/// consumes the approval and reserves a `dispatching` row in one `BEGIN IMMEDIATE`
/// transaction.
pub(crate) async fn reserve_dispatch(
    conn: &mut SqliteConnection,
    intent: &ResolvedStagingImageBuildIntent,
    expected_owner: &str,
    now_unix: i64,
) -> Result<ReserveStagingImageBuildOutcome, OrderWriteError> {
    let request_id = intent.request_id().as_str();
    let intent_hash = intent.intent_hash();
    let build_key = intent.build_key();

    if let Some(raw) = sqlx::query_as::<_, RawBuildRow>(SELECT_BUILD_BY_REQUEST_ID)
        .bind(request_id)
        .fetch_optional(&mut *conn)
        .await?
    {
        let existing = raw.try_into_domain()?;
        if existing.intent_hash != intent_hash {
            return Ok(ReserveStagingImageBuildOutcome::RequestIdIntentDrift);
        }
        return Ok(ReserveStagingImageBuildOutcome::ExistingSameRequest(
            existing,
        ));
    }

    if let Some(raw) = sqlx::query_as::<_, RawBuildRow>(SELECT_ACTIVE_BUILD_BY_KEY)
        .bind(&build_key)
        .fetch_optional(&mut *conn)
        .await?
    {
        return Ok(ReserveStagingImageBuildOutcome::DeduplicatedActiveBuild(
            raw.try_into_domain()?,
        ));
    }

    let Some(raw_approval) = sqlx::query_as::<_, RawApprovalRow>(SELECT_APPROVAL_BY_REQUEST_ID)
        .bind(request_id)
        .fetch_optional(&mut *conn)
        .await?
    else {
        return Ok(ReserveStagingImageBuildOutcome::ApprovalMissing);
    };
    let approval = raw_approval.try_into_domain()?;
    if approval.intent_hash != intent_hash {
        return Ok(ReserveStagingImageBuildOutcome::ApprovalIntentDrift);
    }
    if approval.consumed_at.is_some() {
        return Ok(ReserveStagingImageBuildOutcome::ApprovalReplay);
    }
    if approval.expires_at <= now_unix {
        return Ok(ReserveStagingImageBuildOutcome::ApprovalExpired);
    }
    if approval.approved_by != expected_owner {
        return Ok(ReserveStagingImageBuildOutcome::ApprovalOwnerMismatch);
    }

    let updated = sqlx::query(
        "UPDATE staging_image_build_approvals
         SET consumed_at = ?1, consumed_by_request_id = ?2
         WHERE approval_id = ?3 AND consumed_at IS NULL",
    )
    .bind(now_unix)
    .bind(request_id)
    .bind(&approval.approval_id)
    .execute(&mut *conn)
    .await?;
    if updated.rows_affected() != 1 {
        return Ok(ReserveStagingImageBuildOutcome::ApprovalReplay);
    }

    sqlx::query(
        "INSERT INTO staging_image_builds (
            request_id, build_key, intent_hash, kind, repository, workflow, ref_name, git_ref,
            expected_sha, expected_worker_tree, expected_parent_digest, status, approval_id,
            approved_by, dispatch_started_at, created_at, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'dispatching', ?12, ?13, ?14, ?14, ?14)",
    )
    .bind(request_id)
    .bind(&build_key)
    .bind(&intent_hash)
    .bind(intent.kind().as_str())
    .bind(intent.repository())
    .bind(intent.workflow())
    .bind(intent.ref_name())
    .bind(intent.git_ref())
    .bind(intent.expected_sha().as_str())
    .bind(intent.expected_worker_tree().map(|v| v.as_str()))
    .bind(intent.expected_parent_digest().map(|v| v.as_str()))
    .bind(&approval.approval_id)
    .bind(&approval.approved_by)
    .bind(now_unix)
    .execute(&mut *conn)
    .await?;

    Ok(ReserveStagingImageBuildOutcome::Reserved(
        StagingImageBuildRow {
            request_id: request_id.to_owned(),
            build_key,
            intent_hash,
            kind: intent.kind(),
            repository: intent.repository().to_owned(),
            workflow: intent.workflow().to_owned(),
            ref_name: intent.ref_name().to_owned(),
            git_ref: intent.git_ref().to_owned(),
            expected_sha: intent.expected_sha().as_str().to_owned(),
            expected_worker_tree: intent.expected_worker_tree().map(|v| v.as_str().to_owned()),
            expected_parent_digest: intent
                .expected_parent_digest()
                .map(|v| v.as_str().to_owned()),
            status: StagingImageBuildStatus::Dispatching,
            approval_id: approval.approval_id,
            approved_by: approval.approved_by,
            dispatch_started_at: now_unix,
            dispatched_at: None,
            run_id: None,
            run_attempt: None,
            run_url: None,
            evidence_json: None,
            hold_reason: None,
            error_message: None,
            created_at: now_unix,
            updated_at: now_unix,
        },
    ))
}

pub(crate) async fn mark_dispatched(
    conn: &mut SqliteConnection,
    request_id: &str,
    run_id: Option<&str>,
    run_url: Option<&str>,
    now_unix: i64,
) -> Result<StagingImageBuildRow, OrderWriteError> {
    sqlx::query(
        "UPDATE staging_image_builds
         SET status = 'dispatched', dispatched_at = ?1, run_id = COALESCE(?2, run_id),
             run_url = COALESCE(?3, run_url), error_message = NULL, updated_at = ?1
         WHERE request_id = ?4 AND status = 'dispatching'",
    )
    .bind(now_unix)
    .bind(run_id)
    .bind(run_url)
    .bind(request_id)
    .execute(&mut *conn)
    .await?;
    fetch_build_conn(conn, request_id).await
}

pub(crate) async fn mark_uncertain(
    conn: &mut SqliteConnection,
    request_id: &str,
    error_message: &str,
    now_unix: i64,
) -> Result<StagingImageBuildRow, OrderWriteError> {
    sqlx::query(
        "UPDATE staging_image_builds
         SET status = 'uncertain', error_message = ?1, updated_at = ?2
         WHERE request_id = ?3 AND status = 'dispatching'",
    )
    .bind(error_message)
    .bind(now_unix)
    .bind(request_id)
    .execute(&mut *conn)
    .await?;
    fetch_build_conn(conn, request_id).await
}

pub(crate) async fn mark_failed(
    conn: &mut SqliteConnection,
    request_id: &str,
    error_message: &str,
    now_unix: i64,
) -> Result<StagingImageBuildRow, OrderWriteError> {
    sqlx::query(
        "UPDATE staging_image_builds
         SET status = 'failed', error_message = ?1, updated_at = ?2
         WHERE request_id = ?3 AND status IN ('dispatching', 'dispatched', 'uncertain')",
    )
    .bind(error_message)
    .bind(now_unix)
    .bind(request_id)
    .execute(&mut *conn)
    .await?;
    fetch_build_conn(conn, request_id).await
}

pub(crate) async fn record_observed_run(
    conn: &mut SqliteConnection,
    request_id: &str,
    run_id: &str,
    run_attempt: u32,
    run_url: &str,
    now_unix: i64,
) -> Result<StagingImageBuildRow, OrderWriteError> {
    sqlx::query(
        "UPDATE staging_image_builds
         SET status = 'dispatched', run_id = ?1, run_attempt = ?2, run_url = ?3,
             error_message = NULL, updated_at = ?4
         WHERE request_id = ?5 AND status IN ('dispatched', 'uncertain')",
    )
    .bind(run_id)
    .bind(i64::from(run_attempt))
    .bind(run_url)
    .bind(now_unix)
    .bind(request_id)
    .execute(&mut *conn)
    .await?;
    fetch_build_conn(conn, request_id).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_evidence_outcome(
    conn: &mut SqliteConnection,
    request_id: &str,
    run_id: &str,
    run_attempt: u32,
    run_url: &str,
    evidence_json: &str,
    hold_cleared: bool,
    hold_reason: Option<&str>,
    now_unix: i64,
) -> Result<StagingImageBuildRow, OrderWriteError> {
    let status = if hold_cleared {
        "succeeded"
    } else {
        "held_scan"
    };
    sqlx::query(
        "UPDATE staging_image_builds
         SET status = ?1, run_id = ?2, run_attempt = ?3, run_url = ?4,
             evidence_json = ?5, hold_reason = ?6, error_message = NULL, updated_at = ?7
         WHERE request_id = ?8 AND status IN ('dispatched', 'uncertain')",
    )
    .bind(status)
    .bind(run_id)
    .bind(i64::from(run_attempt))
    .bind(run_url)
    .bind(evidence_json)
    .bind(hold_reason)
    .bind(now_unix)
    .bind(request_id)
    .execute(&mut *conn)
    .await?;
    fetch_build_conn(conn, request_id).await
}

async fn fetch_build_conn(
    conn: &mut SqliteConnection,
    request_id: &str,
) -> Result<StagingImageBuildRow, OrderWriteError> {
    let raw = sqlx::query_as::<_, RawBuildRow>(SELECT_BUILD_BY_REQUEST_ID)
        .bind(request_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(|| {
            OrderUpError::NotFound(format!("staging image build '{request_id}' not found"))
        })?;
    Ok(raw.try_into_domain()?)
}
