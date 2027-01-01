//! Owner-approved, default-off staging image build dispatch and read-only
//! reconciliation.
//!
//! Uses the existing trusted owner gate (`VerifiedPaseoOrigin` with
//! `origin.owner == config.owner`, separate from merge / Land Queue, never an
//! agent boolean). Persists one-time approvals bound to exact immutable intent,
//! atomically deduplicates concurrent builds across `request_id`s, guards
//! against pre-dispatch ref drift, and reconciles uncertain dispatch outcomes
//! read-only without redispatching. Never promotes images.

use order_up_adapters::staging_image_build::DispatchOutcome;
use order_up_core::staging_image_builds::{
    parse_and_verify_evidence, sanitize_short_text, verify_observed_run_attribution,
    verify_persisted_buzz_agent_parent_evidence, BuzzAgentBuildIntent, CanonicalUuid, LowerHex40,
    PrivateWorkerBuildIntent, ResolvedStagingImageBuildIntent, Sha256Digest, StagingImageBuildKind,
    StagingImageBuildStatus, VerifiedStagingImageBuildEvidence, DEFAULT_APPROVAL_TTL_SECS,
    MAX_APPROVAL_TTL_SECS,
};
use order_up_db::staging_image_builds::{
    RecordStagingImageBuildApprovalRequest, ReserveStagingImageBuildOutcome,
    StagingImageBuildApprovalRow, StagingImageBuildRow,
};
use serde_json::{json, Value};
use time::OffsetDateTime;

use super::Controller;
use crate::paseo_origin::VerifiedPaseoOrigin;

const RUN_CORRELATION_CLOCK_SKEW_SECS: i64 = 60;

/// Typed controller error for staging image build operations, mapping cleanly
/// to HTTP status codes without exposing raw tokens or internal paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StagingImageBuildError {
    BadRequest {
        code: &'static str,
        message: String,
    },
    Forbidden {
        code: &'static str,
        message: String,
    },
    NotFound {
        code: &'static str,
        message: String,
    },
    Conflict {
        code: &'static str,
        message: String,
        active_request_id: Option<String>,
    },
    Upstream {
        code: &'static str,
        message: String,
    },
    Internal {
        code: &'static str,
        message: String,
    },
}

impl StagingImageBuildError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::BadRequest { code, .. }
            | Self::Forbidden { code, .. }
            | Self::NotFound { code, .. }
            | Self::Conflict { code, .. }
            | Self::Upstream { code, .. }
            | Self::Internal { code, .. } => code,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::BadRequest { message, .. }
            | Self::Forbidden { message, .. }
            | Self::NotFound { message, .. }
            | Self::Conflict { message, .. }
            | Self::Upstream { message, .. }
            | Self::Internal { message, .. } => message,
        }
    }

    pub fn to_error_json(&self) -> Value {
        let mut obj = json!({
            "error": self.message(),
            "code": self.code(),
        });
        if let Self::Conflict {
            active_request_id: Some(active_id),
            ..
        } = self
        {
            obj["active_request_id"] = json!(active_id);
        }
        obj
    }
}

impl std::fmt::Display for StagingImageBuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code(), self.message())
    }
}

impl std::error::Error for StagingImageBuildError {}

impl Controller {
    fn require_staging_image_builds_enabled(&self) -> Result<(), StagingImageBuildError> {
        if !self.deps.config.staging_image_builds.enabled
            || !self.staging_image_build_github.is_enabled()
        {
            return Err(StagingImageBuildError::Forbidden {
                code: "staging_image_builds_disabled",
                message: "staging image builds are disabled by default".to_owned(),
            });
        }
        Ok(())
    }

    fn require_staging_build_owner(
        &self,
        origin: Option<VerifiedPaseoOrigin>,
    ) -> Result<VerifiedPaseoOrigin, StagingImageBuildError> {
        let origin = origin.ok_or_else(|| StagingImageBuildError::Forbidden {
            code: "owner_authentication_required",
            message: "a signed trusted owner Paseo origin is required".to_owned(),
        })?;
        if origin.owner.is_empty() || origin.owner != self.deps.config.owner {
            return Err(StagingImageBuildError::Forbidden {
                code: "owner_mismatch",
                message: "only the configured owner can authorize staging image builds".to_owned(),
            });
        }
        Ok(origin)
    }

    /// Persists one-time explicit owner approval bound to one exact immutable
    /// staging image build request. Separate from merge / Land Queue approval.
    pub async fn approve_staging_image_build(
        &self,
        intent: ResolvedStagingImageBuildIntent,
        origin: Option<VerifiedPaseoOrigin>,
        ttl_secs: Option<i64>,
        now_unix: Option<i64>,
    ) -> Result<Value, StagingImageBuildError> {
        self.require_staging_image_builds_enabled()?;
        let origin = self.require_staging_build_owner(origin)?;
        let now = now_unix.unwrap_or_else(|| OffsetDateTime::now_utc().unix_timestamp());
        let ttl = ttl_secs
            .unwrap_or(DEFAULT_APPROVAL_TTL_SECS)
            .clamp(1, MAX_APPROVAL_TTL_SECS);

        let approval = self
            .deps
            .db
            .record_staging_image_build_approval(RecordStagingImageBuildApprovalRequest {
                intent,
                approved_by: origin.owner,
                origin_server_id: origin.server_id,
                origin_agent_id: origin.conversation_agent_id,
                submission_id: origin.submission_id,
                now_unix: now,
                ttl_secs: ttl,
            })
            .await
            .map_err(map_write_error)?;

        Ok(approval_to_json(&approval))
    }

    async fn require_verified_parent_buzz_agent_evidence(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
    ) -> Result<(), StagingImageBuildError> {
        let ResolvedStagingImageBuildIntent::PrivateWorker(pw) = intent else {
            return Ok(());
        };
        let expected_digest = pw.expected_parent_digest().as_str();
        let candidates = self
            .deps
            .db
            .read_handle()
            .list_succeeded_buzz_agent_builds()
            .await
            .map_err(|e| StagingImageBuildError::Internal {
                code: "db_read_failed",
                message: sanitize_short_text(&e.to_string(), 200),
            })?;
        for row in candidates {
            let Some(evidence_json) = row.evidence_json.as_deref() else {
                continue;
            };
            if verify_persisted_buzz_agent_parent_evidence(
                evidence_json,
                &row.request_id,
                &row.expected_sha,
                expected_digest,
            )
            .is_ok()
            {
                return Ok(());
            }
        }
        Err(StagingImageBuildError::Forbidden {
            code: "parent_evidence_required",
            message: format!(
                "private_worker dispatch requires persisted trusted successful buzz_agent evidence for expected_parent_digest '{expected_digest}' with complete zero-finding scan"
            ),
        })
    }

    /// Executes an owner-approved staging image build request:
    /// - verifies feature gate and trusted owner origin
    /// - for `private_worker`, verifies persisted trusted clean `buzz_agent`
    ///   parent evidence for `expected_parent_digest`
    /// - atomically checks idempotency, deduplicates concurrent builds across
    ///   `request_id`s, validates & consumes the one-time approval
    /// - guards against pre-dispatch ref HEAD drift on GitHub
    /// - dispatches via the dedicated GitHub App adapter (or marks `uncertain`
    ///   without redispatch on timeout/5xx/transport ambiguity).
    pub async fn build_staging_image(
        &self,
        intent: ResolvedStagingImageBuildIntent,
        origin: Option<VerifiedPaseoOrigin>,
        now_unix: Option<i64>,
    ) -> Result<Value, StagingImageBuildError> {
        self.require_staging_image_builds_enabled()?;
        let origin = self.require_staging_build_owner(origin)?;
        let now = now_unix.unwrap_or_else(|| OffsetDateTime::now_utc().unix_timestamp());

        if let Some(existing) = self
            .deps
            .db
            .read_handle()
            .get_staging_image_build(intent.request_id().as_str())
            .await
            .map_err(|e| StagingImageBuildError::Internal {
                code: "db_read_failed",
                message: sanitize_short_text(&e.to_string(), 200),
            })?
        {
            if existing.intent_hash != intent.intent_hash() {
                return Err(StagingImageBuildError::Conflict {
                    code: "request_id_intent_drift",
                    message: "request_id is already bound to a different staging build intent"
                        .to_owned(),
                    active_request_id: None,
                });
            }
            return Ok(build_row_to_json(&existing, true));
        }

        self.require_verified_parent_buzz_agent_evidence(&intent)
            .await?;

        let reserved = match self
            .deps
            .db
            .reserve_staging_image_build_dispatch(intent.clone(), origin.owner.clone(), now)
            .await
            .map_err(map_write_error)?
        {
            ReserveStagingImageBuildOutcome::Reserved(row) => row,
            ReserveStagingImageBuildOutcome::ExistingSameRequest(row) => {
                return Ok(build_row_to_json(&row, true));
            }
            ReserveStagingImageBuildOutcome::DeduplicatedActiveBuild(active) => {
                return Err(StagingImageBuildError::Conflict {
                    code: "duplicate_active_build",
                    message: format!(
                        "an active staging image build already exists for this exact build intent (active request_id={})",
                        active.request_id
                    ),
                    active_request_id: Some(active.request_id),
                });
            }
            ReserveStagingImageBuildOutcome::RequestIdIntentDrift => {
                return Err(StagingImageBuildError::Conflict {
                    code: "request_id_intent_drift",
                    message: "request_id is already bound to a different staging build intent"
                        .to_owned(),
                    active_request_id: None,
                });
            }
            ReserveStagingImageBuildOutcome::ApprovalMissing => {
                return Err(StagingImageBuildError::Forbidden {
                    code: "owner_approval_required",
                    message:
                        "explicit one-time owner approval is required for this immutable request_id"
                            .to_owned(),
                });
            }
            ReserveStagingImageBuildOutcome::ApprovalIntentDrift => {
                return Err(StagingImageBuildError::Conflict {
                    code: "approval_intent_drift",
                    message: "stored owner approval does not match this resolved build intent"
                        .to_owned(),
                    active_request_id: None,
                });
            }
            ReserveStagingImageBuildOutcome::ApprovalExpired => {
                return Err(StagingImageBuildError::Forbidden {
                    code: "approval_expired",
                    message: "one-time owner approval has expired".to_owned(),
                });
            }
            ReserveStagingImageBuildOutcome::ApprovalReplay => {
                return Err(StagingImageBuildError::Conflict {
                    code: "approval_replay",
                    message: "one-time owner approval has already been consumed".to_owned(),
                    active_request_id: None,
                });
            }
            ReserveStagingImageBuildOutcome::ApprovalOwnerMismatch => {
                return Err(StagingImageBuildError::Forbidden {
                    code: "approval_owner_mismatch",
                    message: "stored approval owner does not match authenticated owner".to_owned(),
                });
            }
        };

        // Pre-dispatch ref HEAD drift check BEFORE touching workflow_dispatch.
        match self.staging_image_build_github.read_ref_head(&intent).await {
            Ok(head) => {
                if head.head_sha != *intent.expected_sha() {
                    let msg = format!(
                        "pre-dispatch ref drift on {} {}: expected {}, observed {}",
                        intent.repository(),
                        intent.git_ref(),
                        intent.expected_sha().as_str(),
                        head.head_sha.as_str()
                    );
                    let _ = self
                        .deps
                        .db
                        .mark_staging_image_build_failed(
                            reserved.request_id.clone(),
                            msg.clone(),
                            now,
                        )
                        .await;
                    return Err(StagingImageBuildError::Conflict {
                        code: "pre_dispatch_ref_drift",
                        message: msg,
                        active_request_id: None,
                    });
                }
            }
            Err(err) => {
                let msg = format!(
                    "pre-dispatch ref HEAD verification failed: {}",
                    sanitize_short_text(&err.to_string(), 240)
                );
                let _ = self
                    .deps
                    .db
                    .mark_staging_image_build_failed(reserved.request_id.clone(), msg.clone(), now)
                    .await;
                return Err(StagingImageBuildError::Upstream {
                    code: "pre_dispatch_check_failed",
                    message: msg,
                });
            }
        }

        // Dispatch workflow once. Never redispatch on uncertain outcome.
        match self
            .staging_image_build_github
            .dispatch_workflow(&intent)
            .await
        {
            Ok(DispatchOutcome::Accepted {
                workflow_run_id,
                run_url,
            }) => {
                let updated = self
                    .deps
                    .db
                    .mark_staging_image_build_dispatched(
                        reserved.request_id,
                        workflow_run_id,
                        run_url,
                        now,
                    )
                    .await
                    .map_err(map_write_error)?;
                Ok(build_row_to_json(&updated, false))
            }
            Ok(DispatchOutcome::Uncertain(reason)) => {
                let sanitized = sanitize_short_text(&reason, 240);
                let updated = self
                    .deps
                    .db
                    .mark_staging_image_build_uncertain(reserved.request_id, sanitized, now)
                    .await
                    .map_err(map_write_error)?;
                Ok(build_row_to_json(&updated, false))
            }
            Ok(DispatchOutcome::Rejected(reason)) => {
                let sanitized = sanitize_short_text(&reason, 240);
                let _ = self
                    .deps
                    .db
                    .mark_staging_image_build_failed(reserved.request_id, sanitized.clone(), now)
                    .await;
                Err(StagingImageBuildError::Forbidden {
                    code: "dispatch_rejected",
                    message: sanitized,
                })
            }
            Err(err) => {
                let sanitized = format!(
                    "dispatch outcome uncertain: {}",
                    sanitize_short_text(&err.to_string(), 200)
                );
                let updated = self
                    .deps
                    .db
                    .mark_staging_image_build_uncertain(reserved.request_id, sanitized, now)
                    .await
                    .map_err(map_write_error)?;
                Ok(build_row_to_json(&updated, false))
            }
        }
    }

    /// Reads staging image build status and performs read-only reconciliation
    /// for active/uncertain builds without ever redispatching.
    pub async fn get_staging_image_build_status(
        &self,
        raw_request_id: &str,
        now_unix: Option<i64>,
    ) -> Result<Value, StagingImageBuildError> {
        let request_id = CanonicalUuid::parse(raw_request_id, "request_id").map_err(|e| {
            StagingImageBuildError::BadRequest {
                code: "invalid_request_id",
                message: e.to_string(),
            }
        })?;
        let Some(row) = self
            .deps
            .db
            .read_handle()
            .get_staging_image_build(request_id.as_str())
            .await
            .map_err(|e| StagingImageBuildError::Internal {
                code: "db_read_failed",
                message: sanitize_short_text(&e.to_string(), 200),
            })?
        else {
            return Err(StagingImageBuildError::NotFound {
                code: "build_not_found",
                message: format!("staging image build '{}' not found", request_id.as_str()),
            });
        };

        if !row.status.is_active()
            || !self.deps.config.staging_image_builds.enabled
            || !self.staging_image_build_github.is_enabled()
        {
            return Ok(build_row_to_json(&row, false));
        }

        let now = now_unix.unwrap_or_else(|| OffsetDateTime::now_utc().unix_timestamp());
        let reconciled = self
            .reconcile_staging_image_build_readonly(row, now)
            .await?;
        Ok(build_row_to_json(&reconciled, false))
    }

    async fn reconcile_staging_image_build_readonly(
        &self,
        row: StagingImageBuildRow,
        now_unix: i64,
    ) -> Result<StagingImageBuildRow, StagingImageBuildError> {
        let intent = reconstruct_intent_from_row(&row)?;
        let trusted_actors = self.staging_image_build_github.trusted_actors();
        let created_after = row
            .dispatch_started_at
            .saturating_sub(RUN_CORRELATION_CLOCK_SKEW_SECS);
        let Ok(runs) = self
            .staging_image_build_github
            .list_workflow_runs(&intent, created_after)
            .await
        else {
            // Read-only reconciliation failure preserves current state without redispatch.
            return Ok(row);
        };

        let mut attributed_runs = Vec::new();
        for run in runs {
            if let Some(bound_run_id) = row.run_id.as_deref() {
                if run.run_id != bound_run_id {
                    continue;
                }
            }
            if verify_observed_run_attribution(&run, &intent, trusted_actors).is_ok() {
                attributed_runs.push(run);
            }
        }

        // First look for an attributed run whose evidence artifact matches this exact request_id.
        for run in &attributed_runs {
            let Ok(Some(raw_json)) = self
                .staging_image_build_github
                .read_evidence_artifact(&intent, &run.run_id)
                .await
            else {
                continue;
            };
            match parse_and_verify_evidence(&raw_json, &intent, run, trusted_actors) {
                Ok(outcome) => {
                    let serialized = serde_json::to_string(&outcome.evidence).map_err(|e| {
                        StagingImageBuildError::Internal {
                            code: "evidence_serialize_failed",
                            message: e.to_string(),
                        }
                    })?;
                    return self
                        .deps
                        .db
                        .record_staging_image_build_evidence(
                            row.request_id,
                            outcome.evidence.run_id,
                            outcome.evidence.run_attempt,
                            run.html_url.clone(),
                            serialized,
                            outcome.hold_cleared,
                            outcome.hold_reason,
                            now_unix,
                        )
                        .await
                        .map_err(map_write_error);
                }
                Err(err) => {
                    // Check whether this artifact claimed OUR request_id with mismatched fields.
                    if evidence_claims_request_id(&raw_json, &row.request_id) {
                        let msg = format!(
                            "evidence attribution/verification rejected: {}",
                            sanitize_short_text(&err.to_string(), 240)
                        );
                        return self
                            .deps
                            .db
                            .mark_staging_image_build_failed(row.request_id, msg, now_unix)
                            .await
                            .map_err(map_write_error);
                    }
                }
            }
        }

        // If no evidence artifact is available yet, correlate a unique attributed in-progress run
        // (or already-correlated run_id) to move `uncertain` -> `dispatched` without redispatch.
        let correlated = if let Some(existing_run_id) = row.run_id.as_deref() {
            attributed_runs.iter().find(|r| r.run_id == existing_run_id)
        } else if attributed_runs.len() == 1 {
            attributed_runs.first()
        } else {
            None
        };

        if let Some(run) = correlated {
            if run.status == "completed" {
                let conclusion = run.conclusion.as_deref().unwrap_or("unknown");
                if conclusion != "success" {
                    let msg = format!(
                        "workflow run {} completed with conclusion '{}' and no valid evidence",
                        run.run_id,
                        sanitize_short_text(conclusion, 32)
                    );
                    return self
                        .deps
                        .db
                        .mark_staging_image_build_failed(row.request_id, msg, now_unix)
                        .await
                        .map_err(map_write_error);
                }
            }
            if row.status == StagingImageBuildStatus::Uncertain
                || row.run_id.as_deref() != Some(run.run_id.as_str())
                || row.run_attempt != Some(run.run_attempt)
            {
                return self
                    .deps
                    .db
                    .record_staging_image_build_observed_run(
                        row.request_id,
                        run.run_id.clone(),
                        run.run_attempt,
                        run.html_url.clone(),
                        now_unix,
                    )
                    .await
                    .map_err(map_write_error);
            }
        }

        Ok(row)
    }
}

fn evidence_claims_request_id(raw_json: &str, request_id: &str) -> bool {
    serde_json::from_str::<Value>(raw_json)
        .ok()
        .and_then(|v| {
            v.get("request_id")
                .and_then(Value::as_str)
                .map(|s| s == request_id)
        })
        .unwrap_or(false)
}

fn reconstruct_intent_from_row(
    row: &StagingImageBuildRow,
) -> Result<ResolvedStagingImageBuildIntent, StagingImageBuildError> {
    let request_id = CanonicalUuid::parse(&row.request_id, "request_id").map_err(|e| {
        StagingImageBuildError::Internal {
            code: "corrupt_build_row",
            message: e.to_string(),
        }
    })?;
    let expected_sha = LowerHex40::parse(&row.expected_sha, "expected_sha").map_err(|e| {
        StagingImageBuildError::Internal {
            code: "corrupt_build_row",
            message: e.to_string(),
        }
    })?;
    match row.kind {
        StagingImageBuildKind::BuzzAgent => Ok(ResolvedStagingImageBuildIntent::BuzzAgent(
            BuzzAgentBuildIntent::new(request_id, expected_sha),
        )),
        StagingImageBuildKind::PrivateWorker => {
            let wt = row
                .expected_worker_tree
                .as_deref()
                .ok_or_else(|| StagingImageBuildError::Internal {
                    code: "corrupt_build_row",
                    message: "private_worker build row missing expected_worker_tree".to_owned(),
                })
                .and_then(|s| {
                    LowerHex40::parse(s, "expected_worker_tree").map_err(|e| {
                        StagingImageBuildError::Internal {
                            code: "corrupt_build_row",
                            message: e.to_string(),
                        }
                    })
                })?;
            let pd = row
                .expected_parent_digest
                .as_deref()
                .ok_or_else(|| StagingImageBuildError::Internal {
                    code: "corrupt_build_row",
                    message: "private_worker build row missing expected_parent_digest".to_owned(),
                })
                .and_then(|s| {
                    Sha256Digest::parse(s, "expected_parent_digest").map_err(|e| {
                        StagingImageBuildError::Internal {
                            code: "corrupt_build_row",
                            message: e.to_string(),
                        }
                    })
                })?;
            Ok(ResolvedStagingImageBuildIntent::PrivateWorker(
                PrivateWorkerBuildIntent::new(request_id, expected_sha, wt, pd),
            ))
        }
    }
}

fn approval_to_json(approval: &StagingImageBuildApprovalRow) -> Value {
    json!({
        "ok": true,
        "approval_id": approval.approval_id,
        "request_id": approval.request_id,
        "kind": approval.kind.as_str(),
        "repository": approval.repository,
        "workflow": approval.workflow,
        "ref": approval.git_ref,
        "expected_sha": approval.expected_sha,
        "expected_worker_tree": approval.expected_worker_tree,
        "expected_parent_digest": approval.expected_parent_digest,
        "build_key": approval.build_key,
        "intent_hash": approval.intent_hash,
        "approved_by": approval.approved_by,
        "approved_at": approval.approved_at,
        "expires_at": approval.expires_at,
        "consumed_at": approval.consumed_at,
        "one_time": true,
    })
}

fn build_row_to_json(row: &StagingImageBuildRow, idempotent_replay: bool) -> Value {
    let evidence: Option<VerifiedStagingImageBuildEvidence> = row
        .evidence_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());
    let hold_cleared = row.status == StagingImageBuildStatus::Succeeded
        && evidence
            .as_ref()
            .and_then(|e| e.scan.as_ref())
            .is_some_and(|s| s.evaluate_hold().is_ok());
    let hold = !hold_cleared;
    let hold_reasons: Vec<String> = if hold_cleared {
        Vec::new()
    } else {
        match row.status {
            StagingImageBuildStatus::Dispatching | StagingImageBuildStatus::Dispatched => {
                vec!["evidence_pending".to_owned()]
            }
            StagingImageBuildStatus::Uncertain => vec!["dispatch_uncertain".to_owned()],
            StagingImageBuildStatus::HeldScan => evidence
                .as_ref()
                .and_then(|e| e.scan.as_ref())
                .map(|s| {
                    let codes = s.hold_reason_codes();
                    if codes.is_empty() {
                        vec!["scan_hold".to_owned()]
                    } else {
                        codes
                    }
                })
                .unwrap_or_else(|| vec!["scan_missing".to_owned()]),
            StagingImageBuildStatus::Failed => vec!["build_failed".to_owned()],
            StagingImageBuildStatus::Rejected => vec!["build_rejected".to_owned()],
            StagingImageBuildStatus::Succeeded => vec!["evidence_unverified".to_owned()],
        }
    };
    json!({
        "ok": !matches!(row.status, StagingImageBuildStatus::Failed | StagingImageBuildStatus::Rejected),
        "request_id": row.request_id,
        "build_key": row.build_key,
        "intent_hash": row.intent_hash,
        "kind": row.kind.as_str(),
        "repository": row.repository,
        "workflow": row.workflow,
        "ref": row.git_ref,
        "expected_sha": row.expected_sha,
        "expected_worker_tree": row.expected_worker_tree,
        "expected_parent_digest": row.expected_parent_digest,
        "status": row.status.wire_str(),
        "approval_state": "approved",
        "hold": hold,
        "hold_reasons": hold_reasons,
        "approval_id": row.approval_id,
        "approved_by": row.approved_by,
        "dispatch_started_at": row.dispatch_started_at,
        "dispatched_at": row.dispatched_at,
        "run_id": row.run_id,
        "run_attempt": row.run_attempt,
        "run_url": row.run_url,
        "evidence": evidence,
        "hold_cleared": hold_cleared,
        "hold_reason": row.hold_reason,
        "error": row.error_message,
        "promoted": false,
        "idempotent_replay": idempotent_replay,
        "created_at": row.created_at,
        "updated_at": row.updated_at,
    })
}

fn map_write_error(err: order_up_db::OrderWriteError) -> StagingImageBuildError {
    match err {
        order_up_db::OrderWriteError::Domain(order_up_core::OrderUpError::Conflict(msg)) => {
            StagingImageBuildError::Conflict {
                code: "conflict",
                message: msg,
                active_request_id: None,
            }
        }
        order_up_db::OrderWriteError::Domain(order_up_core::OrderUpError::Forbidden(msg)) => {
            StagingImageBuildError::Forbidden {
                code: "forbidden",
                message: msg,
            }
        }
        order_up_db::OrderWriteError::Domain(order_up_core::OrderUpError::InvalidInput(msg)) => {
            StagingImageBuildError::BadRequest {
                code: "invalid_input",
                message: msg,
            }
        }
        order_up_db::OrderWriteError::Domain(order_up_core::OrderUpError::NotFound(msg)) => {
            StagingImageBuildError::NotFound {
                code: "not_found",
                message: msg,
            }
        }
        other => StagingImageBuildError::Internal {
            code: "db_write_failed",
            message: sanitize_short_text(&other.to_string(), 200),
        },
    }
}
