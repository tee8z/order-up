//! Pure SQLite persistence for owner-authorized workflow draft proposals,
//! durable single-use approval event consumption, and append-only audit logs
//! (`0048_compatible_workflow_proposals`).

use order_up_core::workflow_proposals::{
    PendingWorkflowProposalDelivery, ScopeIds, WorkflowCandidateRef, WorkflowProposalActorRole,
    WorkflowProposalAssignment, WorkflowProposalAuditEntry, WorkflowProposalFailureKind,
    WorkflowProposalRecord, WorkflowProposalScope, WorkflowProposalState,
};
use order_up_core::{OrderUpError, Result};
use sqlx::{Row, SqliteConnection};
use uuid::Uuid;

/// Input to durably record a new workflow proposal with its retained private
/// candidate reference and patch bytes.
#[derive(Debug, Clone)]
pub struct CreateWorkflowProposalRequest {
    pub proposal_id: String,
    pub target_id: String,
    pub developer: String,
    pub owner_pubkey: String,
    pub agent_pubkey: String,
    pub channel_id: Uuid,
    pub thread_root: String,
    pub scope: ScopeIds,
    pub repository: String,
    pub base_ref: String,
    pub base: String,
    pub branch: String,
    pub paths: Vec<String>,
    pub candidate: WorkflowCandidateRef,
    pub retained_patch: Vec<u8>,
    pub created_at: u64,
    pub expires_at: u64,
}

/// Restricted persistence bundle accessible ONLY to the verifier and
/// trusted publisher roles (never returned to observers).
#[derive(Debug, Clone)]
pub struct RestrictedWorkflowProposalBundle {
    pub record: WorkflowProposalRecord,
    pub retained_patch: Vec<u8>,
    pub approved_event_json: Option<String>,
}

/// Outcome of attempting to atomically claim an `approved` proposal for
/// single-flight publication (`approved -> publishing`) before any publisher I/O.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimPublishOutcome {
    Claimed,
    AlreadyClaimedOrNotApproved,
}

/// Outcome of attempting to durably consume a verified approval event ID once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsumeApprovalEventOutcome {
    Consumed,
    AlreadyConsumed,
    ProposalNotFound,
    Ineligible,
}

/// Persists a new workflow proposal and appends its initial audit entry inside
/// the caller's sole-writer transaction.
pub async fn create_workflow_proposal(
    conn: &mut SqliteConnection,
    req: &CreateWorkflowProposalRequest,
) -> Result<()> {
    let paths_json = serde_json::to_string(&req.paths)
        .map_err(|e| OrderUpError::InvalidData(format!("encode workflow proposal paths: {e}")))?;
    sqlx::query(
        "INSERT INTO workflow_proposals (
            proposal_id, target_id, developer, owner_pubkey, agent_pubkey,
            channel_id, thread_root, kitchen, run_id, session, attempt, project,
            repository, base_ref, base, branch, paths_json,
            candidate_ref, candidate_tree, patch_sha256, retained_patch,
            state, created_at, expires_at
         ) VALUES (
            ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?
         )",
    )
    .bind(&req.proposal_id)
    .bind(&req.target_id)
    .bind(&req.developer)
    .bind(&req.owner_pubkey)
    .bind(&req.agent_pubkey)
    .bind(req.channel_id.to_string())
    .bind(&req.thread_root)
    .bind(&req.scope.kitchen)
    .bind(&req.scope.run)
    .bind(&req.scope.session)
    .bind(&req.scope.attempt)
    .bind(&req.scope.project)
    .bind(&req.repository)
    .bind(&req.base_ref)
    .bind(&req.base)
    .bind(&req.branch)
    .bind(&paths_json)
    .bind(&req.candidate.candidate_ref)
    .bind(&req.candidate.candidate_tree)
    .bind(&req.candidate.patch_sha256)
    .bind(&req.retained_patch)
    .bind(WorkflowProposalState::Proposed.as_str())
    .bind(req.created_at as i64)
    .bind(req.expires_at as i64)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    append_audit_entry(
        conn,
        &req.proposal_id,
        "proposal_created",
        WorkflowProposalActorRole::Controller,
        None,
        &format!(
            "Created isolated workflow proposal on `{}` branch `{}` ({} path(s), tree `{}`)",
            req.repository,
            req.branch,
            req.paths.len(),
            &req.candidate.candidate_tree[..req.candidate.candidate_tree.len().min(12)]
        ),
        req.created_at,
    )
    .await?;
    Ok(())
}

/// Persists a permanently publication-denied `review_only` workflow proposal
/// directly in `state = 'review_only'` with `last_failure_kind = 'policy'` and
/// a sanitized summary. Never enters `'proposed'` or `'verified'` state.
pub async fn create_review_only_workflow_proposal(
    conn: &mut SqliteConnection,
    req: &CreateWorkflowProposalRequest,
    sanitized_summary: &str,
) -> Result<()> {
    let paths_json = serde_json::to_string(&req.paths)
        .map_err(|e| OrderUpError::InvalidData(format!("encode workflow proposal paths: {e}")))?;
    let clipped = clip_summary(sanitized_summary);
    sqlx::query(
        "INSERT INTO workflow_proposals (
            proposal_id, target_id, developer, owner_pubkey, agent_pubkey,
            channel_id, thread_root, kitchen, run_id, session, attempt, project,
            repository, base_ref, base, branch, paths_json,
            candidate_ref, candidate_tree, patch_sha256, retained_patch,
            state, created_at, expires_at, last_failure_kind, last_failure_summary
         ) VALUES (
            ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?, ?
         )",
    )
    .bind(&req.proposal_id)
    .bind(&req.target_id)
    .bind(&req.developer)
    .bind(&req.owner_pubkey)
    .bind(&req.agent_pubkey)
    .bind(req.channel_id.to_string())
    .bind(&req.thread_root)
    .bind(&req.scope.kitchen)
    .bind(&req.scope.run)
    .bind(&req.scope.session)
    .bind(&req.scope.attempt)
    .bind(&req.scope.project)
    .bind(&req.repository)
    .bind(&req.base_ref)
    .bind(&req.base)
    .bind(&req.branch)
    .bind(&paths_json)
    .bind(&req.candidate.candidate_ref)
    .bind(&req.candidate.candidate_tree)
    .bind(&req.candidate.patch_sha256)
    .bind(&req.retained_patch)
    .bind(WorkflowProposalState::ReviewOnly.as_str())
    .bind(req.created_at as i64)
    .bind(req.expires_at as i64)
    .bind(WorkflowProposalFailureKind::Policy.as_str())
    .bind(&clipped)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    append_audit_entry(
        conn,
        &req.proposal_id,
        "proposal_review_only_recorded",
        WorkflowProposalActorRole::Verifier,
        Some(WorkflowProposalFailureKind::Policy),
        &clipped,
        req.created_at,
    )
    .await?;
    Ok(())
}

/// Marks a proposal as independently verified and appends an audit entry.
pub async fn mark_workflow_proposal_verified(
    conn: &mut SqliteConnection,
    proposal_id: &str,
    verified_at: u64,
    summary: &str,
) -> Result<bool> {
    let updated = sqlx::query(
        "UPDATE workflow_proposals
         SET state = ?, verified_at = ?, last_failure_kind = NULL, last_failure_summary = NULL
         WHERE proposal_id = ? AND state IN ('proposed', 'failed')",
    )
    .bind(WorkflowProposalState::Verified.as_str())
    .bind(verified_at as i64)
    .bind(proposal_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();

    if updated == 0 {
        return Ok(false);
    }

    append_audit_entry(
        conn,
        proposal_id,
        "candidate_verified",
        WorkflowProposalActorRole::Verifier,
        None,
        summary,
        verified_at,
    )
    .await?;
    Ok(true)
}

/// Atomically consumes a unique owner-signed event ID once and transitions the
/// proposal to `approved`. Refuses replay via `PRIMARY KEY (event_id)`.
pub async fn consume_workflow_approval_event(
    conn: &mut SqliteConnection,
    proposal_id: &str,
    event_id: &str,
    event_json: &str,
    owner_pubkey: &str,
    expires_at: u64,
    consumed_at: u64,
) -> Result<ConsumeApprovalEventOutcome> {
    let row = sqlx::query(
        "SELECT state, last_failure_kind FROM workflow_proposals WHERE proposal_id = ?",
    )
    .bind(proposal_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let Some(row) = row else {
        return Ok(ConsumeApprovalEventOutcome::ProposalNotFound);
    };
    let state: String = row.get("state");
    let last_failure_kind: Option<String> = row.get("last_failure_kind");
    if state == WorkflowProposalState::ReviewOnly.as_str()
        || state == WorkflowProposalState::Published.as_str()
        || (state == WorkflowProposalState::Failed.as_str()
            && last_failure_kind.as_deref() == Some(WorkflowProposalFailureKind::Policy.as_str()))
    {
        return Ok(ConsumeApprovalEventOutcome::Ineligible);
    }

    let inserted = sqlx::query(
        "INSERT OR IGNORE INTO workflow_proposal_consumed_events (
            event_id, proposal_id, owner_pubkey, expires_at, consumed_at
         ) VALUES (?, ?, ?, ?, ?)",
    )
    .bind(event_id)
    .bind(proposal_id)
    .bind(owner_pubkey)
    .bind(expires_at as i64)
    .bind(consumed_at as i64)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();

    if inserted == 0 {
        append_audit_entry(
            conn,
            proposal_id,
            "approval_replayed",
            WorkflowProposalActorRole::Owner,
            Some(WorkflowProposalFailureKind::Permission),
            &format!(
                "Rejected replayed owner approval event `{}`",
                &event_id[..event_id.len().min(16)]
            ),
            consumed_at,
        )
        .await?;
        return Ok(ConsumeApprovalEventOutcome::AlreadyConsumed);
    }

    let updated = sqlx::query(
        "UPDATE workflow_proposals
         SET state = ?, approved_event_id = ?, approved_event_json = ?, approved_at = ?
         WHERE proposal_id = ?
           AND state NOT IN (?, ?)",
    )
    .bind(WorkflowProposalState::Approved.as_str())
    .bind(event_id)
    .bind(event_json)
    .bind(consumed_at as i64)
    .bind(proposal_id)
    .bind(WorkflowProposalState::ReviewOnly.as_str())
    .bind(WorkflowProposalState::Published.as_str())
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();
    if updated == 0 {
        return Ok(ConsumeApprovalEventOutcome::Ineligible);
    }

    append_audit_entry(
        conn,
        proposal_id,
        "approval_consumed",
        WorkflowProposalActorRole::Owner,
        None,
        &format!(
            "Durably consumed single-use owner approval event `{}`",
            &event_id[..event_id.len().min(16)]
        ),
        consumed_at,
    )
    .await?;

    Ok(ConsumeApprovalEventOutcome::Consumed)
}

/// Atomically claims an `approved` workflow proposal for single-flight
/// publication (`approved -> publishing`) BEFORE any publisher I/O occurs.
/// Rechecks run currency, active trusted assignment, expiry, and exact allowed
/// paths inside the same SQLite write transaction so concurrent requests,
/// revocations, drift, and crash-restarted retries can never republish.
pub async fn claim_workflow_proposal_for_publish(
    conn: &mut SqliteConnection,
    proposal_id: &str,
    claimed_at: u64,
) -> Result<ClaimPublishOutcome> {
    let prop = sqlx::query(
        "SELECT
            state, approved_event_id, run_id, attempt, target_id, kitchen, session,
            agent_pubkey, channel_id, thread_root, repository, base_ref, base, branch,
            paths_json, expires_at
         FROM workflow_proposals
         WHERE proposal_id = ?",
    )
    .bind(proposal_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    let Some(prop) = prop else {
        return Ok(ClaimPublishOutcome::AlreadyClaimedOrNotApproved);
    };
    let state: String = prop.get("state");
    let approved_event_id: Option<String> = prop.get("approved_event_id");
    let expires_at = prop.get::<i64, _>("expires_at").max(0) as u64;
    if state != WorkflowProposalState::Approved.as_str()
        || approved_event_id.is_none()
        || claimed_at >= expires_at
    {
        return Ok(ClaimPublishOutcome::AlreadyClaimedOrNotApproved);
    }

    let run_id: String = prop.get("run_id");
    let attempt: String = prop.get("attempt");
    let target_id: String = prop.get("target_id");
    let kitchen: String = prop.get("kitchen");
    let session: String = prop.get("session");
    let agent_pubkey: String = prop.get("agent_pubkey");
    let channel_raw: String = prop.get("channel_id");
    let Ok(channel_id) = Uuid::parse_str(&channel_raw) else {
        return Ok(ClaimPublishOutcome::AlreadyClaimedOrNotApproved);
    };
    let thread_root: String = prop.get("thread_root");
    let repository: String = prop.get("repository");
    let base_ref: String = prop.get("base_ref");
    let base: String = prop.get("base");
    let branch: String = prop.get("branch");
    let paths_json: String = prop.get("paths_json");
    let Ok(paths): std::result::Result<Vec<String>, _> = serde_json::from_str(&paths_json) else {
        return Ok(ClaimPublishOutcome::AlreadyClaimedOrNotApproved);
    };

    // Recheck authoritative run currency inside the claim transaction when present.
    if let Some(run_row) = sqlx::query(
        "SELECT stage, cancel, attempt, base
         FROM runs
         WHERE id = ?",
    )
    .bind(&run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    {
        let run_stage: String = run_row.get("stage");
        let run_cancel: i64 = run_row.get("cancel");
        let run_attempt: i64 = run_row.get("attempt");
        let run_base: Option<String> = run_row.get("base");
        if run_cancel != 0
            || matches!(run_stage.as_str(), "cancelled" | "closed")
            || run_attempt.to_string() != attempt
            || run_base.as_deref().map(str::trim) != Some(base.as_str())
        {
            return Ok(ClaimPublishOutcome::AlreadyClaimedOrNotApproved);
        }
    }

    // Recheck active trusted assignment currency and exact allowed paths atomically.
    let Some(assignment) = get_workflow_proposal_assignment(conn, &run_id, &attempt).await? else {
        return Ok(ClaimPublishOutcome::AlreadyClaimedOrNotApproved);
    };
    let paths_allowed = !paths.is_empty()
        && paths
            .iter()
            .all(|p| assignment.allowed_paths.iter().any(|allowed| allowed == p));
    if !assignment.active
        || claimed_at >= assignment.expires_at
        || assignment.target_id != target_id
        || assignment.kitchen_id != kitchen
        || assignment.session_id != session
        || assignment.agent_pubkey != agent_pubkey
        || assignment.channel_id != channel_id
        || assignment.thread_root != thread_root
        || assignment.repository != repository
        || assignment.base_ref != base_ref
        || assignment.base != base
        || assignment.branch != branch
        || !paths_allowed
    {
        return Ok(ClaimPublishOutcome::AlreadyClaimedOrNotApproved);
    }

    let updated = sqlx::query(
        "UPDATE workflow_proposals
         SET state = ?
         WHERE proposal_id = ?
           AND state = ?
           AND approved_event_id IS NOT NULL",
    )
    .bind(WorkflowProposalState::Publishing.as_str())
    .bind(proposal_id)
    .bind(WorkflowProposalState::Approved.as_str())
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();

    if updated == 0 {
        return Ok(ClaimPublishOutcome::AlreadyClaimedOrNotApproved);
    }

    append_audit_entry(
        conn,
        proposal_id,
        "publish_claimed",
        WorkflowProposalActorRole::Publisher,
        None,
        "Atomically claimed approved workflow proposal for single-flight publisher handoff",
        claimed_at,
    )
    .await?;
    Ok(ClaimPublishOutcome::Claimed)
}

/// Records an explicit owner-scoped workflow proposal authorization for `(run_id, attempt)`.
/// Revokes any prior attempt's active scope for the same `run_id`.
pub async fn upsert_workflow_proposal_scope(
    conn: &mut SqliteConnection,
    scope: &WorkflowProposalScope,
) -> Result<()> {
    let paths_json = serde_json::to_string(&scope.allowed_paths)
        .map_err(|e| OrderUpError::InvalidData(format!("encode scope allowed_paths: {e}")))?;
    sqlx::query(
        "UPDATE workflow_proposal_scopes
         SET active = 0
         WHERE run_id = ? AND attempt != ?",
    )
    .bind(&scope.run_id)
    .bind(&scope.attempt)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    sqlx::query(
        "INSERT INTO workflow_proposal_scopes (
            run_id, attempt, target_id, repository, base_ref, base, branch,
            allowed_paths_json, expires_at, active
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(run_id, attempt) DO UPDATE SET
            target_id = excluded.target_id,
            repository = excluded.repository,
            base_ref = excluded.base_ref,
            base = excluded.base,
            branch = excluded.branch,
            allowed_paths_json = excluded.allowed_paths_json,
            expires_at = excluded.expires_at,
            active = excluded.active",
    )
    .bind(&scope.run_id)
    .bind(&scope.attempt)
    .bind(&scope.target_id)
    .bind(&scope.repository)
    .bind(&scope.base_ref)
    .bind(&scope.base)
    .bind(&scope.branch)
    .bind(&paths_json)
    .bind(scope.expires_at as i64)
    .bind(i64::from(scope.active))
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

/// Reads the explicit owner-scoped workflow proposal authorization for `(run_id, attempt)`.
pub async fn get_workflow_proposal_scope(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: &str,
) -> Result<Option<WorkflowProposalScope>> {
    let row = sqlx::query(
        "SELECT
            run_id, attempt, target_id, repository, base_ref, base, branch,
            allowed_paths_json, expires_at, active
         FROM workflow_proposal_scopes
         WHERE run_id = ? AND attempt = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let Some(row) = row else {
        return Ok(None);
    };
    let paths_json: String = row.get("allowed_paths_json");
    let allowed_paths: Vec<String> = serde_json::from_str(&paths_json)
        .map_err(|e| OrderUpError::InvalidData(format!("invalid scope allowed_paths_json: {e}")))?;
    Ok(Some(WorkflowProposalScope {
        run_id: row.get("run_id"),
        attempt: row.get("attempt"),
        target_id: row.get("target_id"),
        repository: row.get("repository"),
        base_ref: row.get("base_ref"),
        base: row.get("base"),
        branch: row.get("branch"),
        allowed_paths,
        expires_at: row.get::<i64, _>("expires_at").max(0) as u64,
        active: row.get::<i64, _>("active") != 0,
    }))
}

/// Revokes all active workflow proposal scopes and assignments for `run_id`
/// (called atomically on run cancellation, closure/replacement, or retry).
pub async fn revoke_workflow_proposals_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE workflow_proposal_scopes
         SET active = 0
         WHERE run_id = ? AND active != 0",
    )
    .bind(run_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    sqlx::query(
        "UPDATE workflow_proposal_assignments
         SET active = 0
         WHERE run_id = ? AND active != 0",
    )
    .bind(run_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    sqlx::query(
        "UPDATE workflow_proposal_scope_waits
         SET resumed_at = -1
         WHERE run_id = ? AND resumed_at IS NULL",
    )
    .bind(run_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

/// Records a trusted controller assignment binding a run/attempt, session,
/// agent, channel, thread, base, branch, and exact allowed paths.
/// Automatically revokes any prior attempt's active assignment for `run_id`.
pub async fn upsert_workflow_proposal_assignment(
    conn: &mut SqliteConnection,
    assignment: &WorkflowProposalAssignment,
) -> Result<()> {
    let paths_json = serde_json::to_string(&assignment.allowed_paths)
        .map_err(|e| OrderUpError::InvalidData(format!("encode assignment allowed_paths: {e}")))?;
    sqlx::query(
        "UPDATE workflow_proposal_assignments
         SET active = 0
         WHERE run_id = ? AND attempt != ?",
    )
    .bind(&assignment.run_id)
    .bind(&assignment.attempt)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    sqlx::query(
        "INSERT INTO workflow_proposal_assignments (
            run_id, attempt, target_id, kitchen_id, session_id, agent_pubkey,
            channel_id, thread_root, project, repository, base_ref, base, branch,
            allowed_paths_json, expires_at, active
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(run_id, attempt) DO UPDATE SET
            target_id = excluded.target_id,
            kitchen_id = excluded.kitchen_id,
            session_id = excluded.session_id,
            agent_pubkey = excluded.agent_pubkey,
            channel_id = excluded.channel_id,
            thread_root = excluded.thread_root,
            project = excluded.project,
            repository = excluded.repository,
            base_ref = excluded.base_ref,
            base = excluded.base,
            branch = excluded.branch,
            allowed_paths_json = excluded.allowed_paths_json,
            expires_at = excluded.expires_at,
            active = excluded.active",
    )
    .bind(&assignment.run_id)
    .bind(&assignment.attempt)
    .bind(&assignment.target_id)
    .bind(&assignment.kitchen_id)
    .bind(&assignment.session_id)
    .bind(&assignment.agent_pubkey)
    .bind(assignment.channel_id.to_string())
    .bind(&assignment.thread_root)
    .bind(&assignment.project)
    .bind(&assignment.repository)
    .bind(&assignment.base_ref)
    .bind(&assignment.base)
    .bind(&assignment.branch)
    .bind(&paths_json)
    .bind(assignment.expires_at as i64)
    .bind(i64::from(assignment.active))
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

/// Revokes a workflow proposal assignment so no further submissions or handoffs
/// can proceed under it.
pub async fn revoke_workflow_proposal_assignment(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE workflow_proposal_assignments
         SET active = 0
         WHERE run_id = ? AND attempt = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

/// Reads the trusted controller assignment for `(run_id, attempt)`.
pub async fn get_workflow_proposal_assignment(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: &str,
) -> Result<Option<WorkflowProposalAssignment>> {
    let row = sqlx::query(
        "SELECT
            run_id, attempt, target_id, kitchen_id, session_id, agent_pubkey,
            channel_id, thread_root, project, repository, base_ref, base, branch,
            allowed_paths_json, expires_at, active
         FROM workflow_proposal_assignments
         WHERE run_id = ? AND attempt = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    let Some(row) = row else {
        return Ok(None);
    };
    let channel_raw: String = row.get("channel_id");
    let channel_id = Uuid::parse_str(&channel_raw)
        .map_err(|e| OrderUpError::InvalidData(format!("invalid assignment channel_id: {e}")))?;
    let paths_json: String = row.get("allowed_paths_json");
    let allowed_paths: Vec<String> = serde_json::from_str(&paths_json).map_err(|e| {
        OrderUpError::InvalidData(format!("invalid assignment allowed_paths_json: {e}"))
    })?;
    Ok(Some(WorkflowProposalAssignment {
        run_id: row.get("run_id"),
        attempt: row.get("attempt"),
        target_id: row.get("target_id"),
        kitchen_id: row.get("kitchen_id"),
        session_id: row.get("session_id"),
        agent_pubkey: row.get("agent_pubkey"),
        channel_id,
        thread_root: row.get("thread_root"),
        project: row.get("project"),
        repository: row.get("repository"),
        base_ref: row.get("base_ref"),
        base: row.get("base"),
        branch: row.get("branch"),
        allowed_paths,
        expires_at: row.get::<i64, _>("expires_at").max(0) as u64,
        active: row.get::<i64, _>("active") != 0,
    }))
}

/// Persists bounded metadata from a completed isolated `propose-workflow` job so
/// private `ProposalStore` delivery can be recovered later without re-running the coder.
pub async fn upsert_pending_workflow_proposal_delivery(
    conn: &mut SqliteConnection,
    pending: &PendingWorkflowProposalDelivery,
) -> Result<()> {
    let paths_json = serde_json::to_string(&pending.paths)
        .map_err(|e| OrderUpError::InvalidData(format!("encode pending delivery paths: {e}")))?;
    let denied_paths_json = pending
        .denied_paths
        .as_ref()
        .map(|d| {
            serde_json::to_string(d).map_err(|e| {
                OrderUpError::InvalidData(format!("encode pending delivery denied_paths: {e}"))
            })
        })
        .transpose()?;
    sqlx::query(
        "INSERT INTO workflow_proposal_pending_deliveries (
            run_id, attempt, gk_proposal_id, repository, base_ref, base, branch,
            paths_json, denied_paths_json, candidate_tree, patch_sha256, patch_bytes, status,
            controller_proposal_id, last_error, created_at, updated_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(run_id, attempt) DO UPDATE SET
            gk_proposal_id = excluded.gk_proposal_id,
            repository = excluded.repository,
            base_ref = excluded.base_ref,
            base = excluded.base,
            branch = excluded.branch,
            paths_json = excluded.paths_json,
            denied_paths_json = excluded.denied_paths_json,
            candidate_tree = excluded.candidate_tree,
            patch_sha256 = excluded.patch_sha256,
            patch_bytes = excluded.patch_bytes,
            status = excluded.status,
            controller_proposal_id = excluded.controller_proposal_id,
            last_error = excluded.last_error,
            updated_at = excluded.updated_at",
    )
    .bind(&pending.run_id)
    .bind(&pending.attempt)
    .bind(&pending.gk_proposal_id)
    .bind(&pending.repository)
    .bind(&pending.base_ref)
    .bind(&pending.base)
    .bind(&pending.branch)
    .bind(&paths_json)
    .bind(&denied_paths_json)
    .bind(&pending.candidate_tree)
    .bind(&pending.patch_sha256)
    .bind(pending.patch_bytes as i64)
    .bind(&pending.status)
    .bind(&pending.controller_proposal_id)
    .bind(&pending.last_error)
    .bind(pending.created_at as i64)
    .bind(pending.updated_at as i64)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

/// Reads the persisted pending workflow proposal delivery for `(run_id, attempt)`.
pub async fn get_pending_workflow_proposal_delivery(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: &str,
) -> Result<Option<PendingWorkflowProposalDelivery>> {
    let row = sqlx::query(
        "SELECT
            run_id, attempt, gk_proposal_id, repository, base_ref, base, branch,
            paths_json, denied_paths_json, candidate_tree, patch_sha256, patch_bytes, status,
            controller_proposal_id, last_error, created_at, updated_at
         FROM workflow_proposal_pending_deliveries
         WHERE run_id = ? AND attempt = ?",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let Some(row) = row else {
        return Ok(None);
    };
    let paths_json: String = row.get("paths_json");
    let paths: Vec<String> = serde_json::from_str(&paths_json)
        .map_err(|e| OrderUpError::InvalidData(format!("invalid pending paths_json: {e}")))?;
    let denied_paths_raw: Option<String> = row.get("denied_paths_json");
    let denied_paths: Option<Vec<String>> = denied_paths_raw
        .as_deref()
        .map(|raw| {
            serde_json::from_str(raw).map_err(|e| {
                OrderUpError::InvalidData(format!("invalid pending denied_paths_json: {e}"))
            })
        })
        .transpose()?;
    Ok(Some(PendingWorkflowProposalDelivery {
        run_id: row.get("run_id"),
        attempt: row.get("attempt"),
        gk_proposal_id: row.get("gk_proposal_id"),
        repository: row.get("repository"),
        base_ref: row.get("base_ref"),
        base: row.get("base"),
        branch: row.get("branch"),
        paths,
        denied_paths,
        candidate_tree: row.get("candidate_tree"),
        patch_sha256: row.get("patch_sha256"),
        patch_bytes: row.get::<i64, _>("patch_bytes").max(0) as u64,
        status: row.get("status"),
        controller_proposal_id: row.get("controller_proposal_id"),
        last_error: row.get("last_error"),
        created_at: row.get::<i64, _>("created_at").max(0) as u64,
        updated_at: row.get::<i64, _>("updated_at").max(0) as u64,
    }))
}

/// Records that `(run_id, attempt)` stopped in `needs_you` solely because
/// explicit owner scope authorization was absent after pinning `base`.
/// Does not overwrite an already-resumed wait for the same `(run_id, attempt)`.
pub async fn record_workflow_proposal_scope_wait(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    base: &str,
    waited_at: u64,
) -> Result<()> {
    let attempt_str = attempt.to_string();
    sqlx::query(
        "INSERT OR IGNORE INTO workflow_proposal_scope_waits (
            run_id, attempt, base, waited_at, resumed_at
         ) VALUES (?, ?, ?, ?, NULL)",
    )
    .bind(run_id)
    .bind(&attempt_str)
    .bind(base)
    .bind(waited_at as i64)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

/// Atomically continues a `workflow-proposal` run that stopped in `needs_you`
/// solely for `workflow_proposal_scope_unavailable`, keeping the same `attempt`
/// and pinned `base`. Allowed at most ONCE per `(run_id, attempt)`.
pub async fn resume_workflow_proposal_after_scope(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    expected_base: &str,
    resumed_at: u64,
    stamp: &str,
) -> Result<bool> {
    let attempt_str = attempt.to_string();
    let Some(scope) = get_workflow_proposal_scope(conn, run_id, &attempt_str).await? else {
        return Ok(false);
    };
    if !scope.active || resumed_at >= scope.expires_at || scope.base != expected_base {
        return Ok(false);
    }

    let run_row = sqlx::query(
        "SELECT stage, cancel, attempt, base
         FROM runs
         WHERE id = ?",
    )
    .bind(run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    let Some(run_row) = run_row else {
        return Ok(false);
    };
    let stage: String = run_row.get("stage");
    let cancel: i64 = run_row.get("cancel");
    let run_attempt: i64 = run_row.get("attempt");
    let run_base: Option<String> = run_row.get("base");
    if stage != "needs_you"
        || cancel != 0
        || run_attempt != attempt
        || run_base.as_deref().map(str::trim) != Some(expected_base)
    {
        return Ok(false);
    }

    // Atomically consume the single scope-wait continuation for `(run_id, attempt)`.
    let claimed = sqlx::query(
        "UPDATE workflow_proposal_scope_waits
         SET resumed_at = ?
         WHERE run_id = ?
           AND attempt = ?
           AND base = ?
           AND resumed_at IS NULL",
    )
    .bind(resumed_at as i64)
    .bind(run_id)
    .bind(&attempt_str)
    .bind(expected_base)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();
    if claimed == 0 {
        return Ok(false);
    }

    let updated = sqlx::query(
        "UPDATE runs
         SET stage = 'queued',
             summary = 'Workflow proposal scope authorized; continuing same attempt.',
             updated = ?
         WHERE id = ?
           AND stage = 'needs_you'
           AND attempt = ?
           AND cancel = 0",
    )
    .bind(stamp)
    .bind(run_id)
    .bind(attempt)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();
    Ok(updated == 1)
}

/// Atomically records successful signed draft publication (`publishing -> published`)
/// while preserving the candidate ref.
pub async fn mark_workflow_proposal_published(
    conn: &mut SqliteConnection,
    proposal_id: &str,
    published_head: &str,
    published_pr_url: &str,
    published_at: u64,
) -> Result<bool> {
    let updated = sqlx::query(
        "UPDATE workflow_proposals
         SET state = ?, published_head = ?, published_pr_url = ?,
             last_failure_kind = NULL, last_failure_summary = NULL
         WHERE proposal_id = ?
           AND state = ?
           AND approved_event_id IS NOT NULL",
    )
    .bind(WorkflowProposalState::Published.as_str())
    .bind(published_head)
    .bind(published_pr_url)
    .bind(proposal_id)
    .bind(WorkflowProposalState::Publishing.as_str())
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();

    if updated == 0 {
        return Ok(false);
    }

    append_audit_entry(
        conn,
        proposal_id,
        "draft_published",
        WorkflowProposalActorRole::Publisher,
        None,
        &format!(
            "Published signed draft PR {published_pr_url} at `{}` (draft_only=true, merge_mode=human_manual)",
            &published_head[..published_head.len().min(12)]
        ),
        published_at,
    )
    .await?;
    Ok(true)
}

/// Atomically records a typed failure (`policy`, `permission`, `sign`, `push`, `pull_request`)
/// while retaining `candidate_ref`, `candidate_tree`, `patch_sha256`, `retained_patch`,
/// and any already-pushed `published_head` for recoverability. Never clobbers a
/// `published` proposal.
pub async fn record_workflow_proposal_failure(
    conn: &mut SqliteConnection,
    proposal_id: &str,
    actor_role: WorkflowProposalActorRole,
    failure_kind: WorkflowProposalFailureKind,
    summary: &str,
    partial_published_head: Option<&str>,
    failed_at: u64,
) -> Result<bool> {
    let clipped = clip_summary(summary);
    let updated = sqlx::query(
        "UPDATE workflow_proposals
         SET state = ?,
             published_head = COALESCE(?, published_head),
             last_failure_kind = ?,
             last_failure_summary = ?
         WHERE proposal_id = ?
           AND state NOT IN (?, ?)",
    )
    .bind(WorkflowProposalState::Failed.as_str())
    .bind(partial_published_head)
    .bind(failure_kind.as_str())
    .bind(&clipped)
    .bind(proposal_id)
    .bind(WorkflowProposalState::Published.as_str())
    .bind(WorkflowProposalState::ReviewOnly.as_str())
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();

    if updated == 0 {
        return Ok(false);
    }

    append_audit_entry(
        conn,
        proposal_id,
        "proposal_failed",
        actor_role,
        Some(failure_kind),
        &clipped,
        failed_at,
    )
    .await?;
    Ok(true)
}

/// Atomically records an ambiguous publisher outcome (`publishing -> publish_uncertain`)
/// while keeping the single-use approval durably consumed and preserving candidate +
/// pushed head for safe reconciliation.
pub async fn record_workflow_proposal_ambiguous_publish(
    conn: &mut SqliteConnection,
    proposal_id: &str,
    failure_kind: WorkflowProposalFailureKind,
    summary: &str,
    partial_published_head: Option<&str>,
    recorded_at: u64,
) -> Result<bool> {
    let clipped = clip_summary(summary);
    let updated = sqlx::query(
        "UPDATE workflow_proposals
         SET state = ?,
             published_head = COALESCE(?, published_head),
             last_failure_kind = ?,
             last_failure_summary = ?
         WHERE proposal_id = ?
           AND state = ?",
    )
    .bind(WorkflowProposalState::PublishUncertain.as_str())
    .bind(partial_published_head)
    .bind(failure_kind.as_str())
    .bind(&clipped)
    .bind(proposal_id)
    .bind(WorkflowProposalState::Publishing.as_str())
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();

    if updated == 0 {
        return Ok(false);
    }

    append_audit_entry(
        conn,
        proposal_id,
        "publish_uncertain",
        WorkflowProposalActorRole::Publisher,
        Some(failure_kind),
        &clipped,
        recorded_at,
    )
    .await?;
    Ok(true)
}

/// Reconciles an ambiguous or partially pushed workflow proposal once the
/// observed remote draft PR and signed head commit are confirmed externally.
/// Never replays approval consumption or re-triggers a push.
pub async fn reconcile_workflow_proposal_publication(
    conn: &mut SqliteConnection,
    proposal_id: &str,
    observed_head: &str,
    observed_pr_url: &str,
    reconciled_at: u64,
) -> Result<bool> {
    let updated = sqlx::query(
        "UPDATE workflow_proposals
         SET state = ?,
             published_head = ?,
             published_pr_url = ?,
             last_failure_kind = NULL,
             last_failure_summary = NULL
         WHERE proposal_id = ?
           AND approved_event_id IS NOT NULL
           AND state IN ('publishing', 'publish_uncertain', 'failed')",
    )
    .bind(WorkflowProposalState::Published.as_str())
    .bind(observed_head)
    .bind(observed_pr_url)
    .bind(proposal_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?
    .rows_affected();

    if updated == 0 {
        return Ok(false);
    }

    append_audit_entry(
        conn,
        proposal_id,
        "publication_reconciled",
        WorkflowProposalActorRole::Controller,
        None,
        &format!(
            "Reconciled ambiguous publication to draft PR {observed_pr_url} at `{}` without re-push or replay",
            &observed_head[..observed_head.len().min(12)]
        ),
        reconciled_at,
    )
    .await?;
    Ok(true)
}

/// Appends one entry to `workflow_proposal_audit`.
pub async fn append_audit_entry(
    conn: &mut SqliteConnection,
    proposal_id: &str,
    event_kind: &str,
    actor_role: WorkflowProposalActorRole,
    failure_kind: Option<WorkflowProposalFailureKind>,
    summary: &str,
    created_at: u64,
) -> Result<()> {
    let clipped = clip_summary(summary);
    sqlx::query(
        "INSERT INTO workflow_proposal_audit (
            proposal_id, event_kind, actor_role, failure_kind, summary, created_at
         ) VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(proposal_id)
    .bind(event_kind)
    .bind(actor_role.as_str())
    .bind(failure_kind.map(WorkflowProposalFailureKind::as_str))
    .bind(&clipped)
    .bind(created_at as i64)
    .execute(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    Ok(())
}

/// Reads sanitized workflow proposal metadata ONLY (never selects `retained_patch`
/// or raw approval event JSON). Safe for Observer role queries.
pub async fn get_workflow_proposal_metadata(
    conn: &mut SqliteConnection,
    proposal_id: &str,
) -> Result<Option<WorkflowProposalRecord>> {
    let row = sqlx::query(
        "SELECT
            proposal_id, target_id, developer, owner_pubkey, agent_pubkey,
            channel_id, thread_root, kitchen, run_id, session, attempt, project,
            repository, base_ref, base, branch, paths_json,
            candidate_ref, candidate_tree, patch_sha256,
            state, created_at, expires_at, verified_at, approved_event_id, approved_at,
            published_head, published_pr_url, last_failure_kind, last_failure_summary
         FROM workflow_proposals
         WHERE proposal_id = ?",
    )
    .bind(proposal_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    row.as_ref().map(decode_proposal_record).transpose()
}

/// Reads the full restricted bundle (including private `retained_patch` bytes
/// and original signed `approved_event_json`). Restricted to Verifier and
/// Trusted Publisher roles only.
pub async fn get_workflow_proposal_restricted(
    conn: &mut SqliteConnection,
    proposal_id: &str,
) -> Result<Option<RestrictedWorkflowProposalBundle>> {
    let row = sqlx::query(
        "SELECT
            proposal_id, target_id, developer, owner_pubkey, agent_pubkey,
            channel_id, thread_root, kitchen, run_id, session, attempt, project,
            repository, base_ref, base, branch, paths_json,
            candidate_ref, candidate_tree, patch_sha256, retained_patch,
            state, created_at, expires_at, verified_at, approved_event_id, approved_event_json,
            approved_at, published_head, published_pr_url, last_failure_kind, last_failure_summary
         FROM workflow_proposals
         WHERE proposal_id = ?",
    )
    .bind(proposal_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    let Some(row) = row else {
        return Ok(None);
    };
    let record = decode_proposal_record(&row)?;
    let retained_patch: Vec<u8> = row.get("retained_patch");
    let approved_event_json: Option<String> = row.get("approved_event_json");
    Ok(Some(RestrictedWorkflowProposalBundle {
        record,
        retained_patch,
        approved_event_json,
    }))
}

fn decode_proposal_record(row: &sqlx::sqlite::SqliteRow) -> Result<WorkflowProposalRecord> {
    let channel_raw: String = row.get("channel_id");
    let channel_id = Uuid::parse_str(&channel_raw)
        .map_err(|e| OrderUpError::InvalidData(format!("invalid proposal channel_id: {e}")))?;
    let paths_json: String = row.get("paths_json");
    let paths: Vec<String> = serde_json::from_str(&paths_json)
        .map_err(|e| OrderUpError::InvalidData(format!("invalid proposal paths_json: {e}")))?;
    let state_raw: String = row.get("state");
    let state = WorkflowProposalState::from_column(&state_raw).ok_or_else(|| {
        OrderUpError::InvalidData(format!("invalid proposal state `{state_raw}`"))
    })?;
    let failure_kind_raw: Option<String> = row.get("last_failure_kind");
    let last_failure_kind = match failure_kind_raw {
        Some(raw) => Some(
            WorkflowProposalFailureKind::from_column(&raw).ok_or_else(|| {
                OrderUpError::InvalidData(format!("invalid failure kind `{raw}`"))
            })?,
        ),
        None => None,
    };

    Ok(WorkflowProposalRecord {
        proposal_id: row.get("proposal_id"),
        target_id: row.get("target_id"),
        developer: row.get("developer"),
        owner_pubkey: row.get("owner_pubkey"),
        agent_pubkey: row.get("agent_pubkey"),
        channel_id,
        thread_root: row.get("thread_root"),
        scope: ScopeIds {
            kitchen: row.get("kitchen"),
            run: row.get("run_id"),
            session: row.get("session"),
            attempt: row.get("attempt"),
            project: row.get("project"),
        },
        repository: row.get("repository"),
        base_ref: row.get("base_ref"),
        base: row.get("base"),
        branch: row.get("branch"),
        paths,
        candidate: WorkflowCandidateRef {
            candidate_ref: row.get("candidate_ref"),
            candidate_tree: row.get("candidate_tree"),
            patch_sha256: row.get("patch_sha256"),
        },
        state,
        created_at: row.get::<i64, _>("created_at").max(0) as u64,
        expires_at: row.get::<i64, _>("expires_at").max(0) as u64,
        verified_at: row
            .get::<Option<i64>, _>("verified_at")
            .map(|v| v.max(0) as u64),
        approved_event_id: row.get("approved_event_id"),
        approved_at: row
            .get::<Option<i64>, _>("approved_at")
            .map(|v| v.max(0) as u64),
        published_head: row.get("published_head"),
        published_pr_url: row.get("published_pr_url"),
        last_failure_kind,
        last_failure_summary: row.get("last_failure_summary"),
    })
}

/// Lists all audit entries for one workflow proposal in chronological order.
pub async fn list_workflow_proposal_audit(
    conn: &mut SqliteConnection,
    proposal_id: &str,
) -> Result<Vec<WorkflowProposalAuditEntry>> {
    let rows = sqlx::query(
        "SELECT id, proposal_id, event_kind, actor_role, failure_kind, summary, created_at
         FROM workflow_proposal_audit
         WHERE proposal_id = ?
         ORDER BY id ASC",
    )
    .bind(proposal_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;

    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        let role_raw: String = row.get("actor_role");
        let actor_role = WorkflowProposalActorRole::from_column(&role_raw).ok_or_else(|| {
            OrderUpError::InvalidData(format!("invalid audit actor_role `{role_raw}`"))
        })?;
        let fk_raw: Option<String> = row.get("failure_kind");
        let failure_kind =
            match fk_raw {
                Some(raw) => Some(WorkflowProposalFailureKind::from_column(&raw).ok_or_else(
                    || OrderUpError::InvalidData(format!("invalid audit failure_kind `{raw}`")),
                )?),
                None => None,
            };
        entries.push(WorkflowProposalAuditEntry {
            id: row.get("id"),
            proposal_id: row.get("proposal_id"),
            event_kind: row.get("event_kind"),
            actor_role,
            failure_kind,
            summary: row.get("summary"),
            created_at: row.get::<i64, _>("created_at").max(0) as u64,
        });
    }
    Ok(entries)
}

/// Returns true if a run ID or PR URL belongs to a published or recorded
/// workflow proposal (used fail-closed to block ready promotion and auto-merge).
pub async fn is_workflow_proposal_pr_or_run(
    conn: &mut SqliteConnection,
    run_id: Option<&str>,
    pr_url: Option<&str>,
) -> Result<bool> {
    let table_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'workflow_proposals')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    if !table_exists {
        return Ok(false);
    }
    if let Some(rid) = run_id {
        let matched: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workflow_proposals WHERE run_id = ?)")
                .bind(rid)
                .fetch_one(&mut *conn)
                .await
                .map_err(|e| OrderUpError::Database(e.to_string()))?;
        if matched {
            return Ok(true);
        }
    }
    if let Some(url) = pr_url {
        let matched: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM workflow_proposals WHERE published_pr_url = ?)",
        )
        .bind(url)
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| OrderUpError::Database(e.to_string()))?;
        if matched {
            return Ok(true);
        }
    }
    Ok(false)
}

fn clip_summary(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| !c.is_control() || *c == ' ')
        .take(512)
        .collect();
    cleaned.trim().to_owned()
}
