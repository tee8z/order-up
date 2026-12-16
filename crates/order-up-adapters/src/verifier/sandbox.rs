//! Headless, credential-free verification through a dedicated SandboxClaim.
use super::{
    parse_control_record, RemoteCiVerifier, VerificationOutcome, Verifier, VerifierLimits,
    VerifierRequest, MAX_CONTROL_RECORD_BYTES,
};
use crate::cluster::{validate_k8s_dns_label, RemoteExecutionBackend};
use crate::{AdapterError, AdapterResult};
use async_trait::async_trait;
use order_up_core::sandbox::{
    SandboxAttempt, SandboxCompletion, SandboxDisposition, SandboxPlacement, SandboxUpdate,
    PLACEMENT_REFRESH_NS,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Controller-generated identity and the allowlisted inputs sent to a worker.
/// Contains no controller paths, credentials or candidate-supplied commands.
#[derive(Debug, Serialize, Deserialize)]
pub struct SandboxTask {
    pub task_id: String,
    /// Explicit Git sources resolve from the worker's read-only registry.
    /// Never send the controller's remote or a local checkout path in a claim.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_url: Option<String>,
    pub request: VerifierRequest,
}

impl SandboxTask {
    pub fn new(request: &VerifierRequest) -> AdapterResult<Self> {
        if !matches!(
            request.phase.as_str(),
            "quick" | "verification" | "scheduled" | "pre-release" | "regression-proof"
        ) || request.part.is_some()
            || request.payload.contains_key("policy_revision")
            || request.payload.contains_key("reviewed_pr")
        {
            return Err(AdapterError::refused(None, "Sandbox verification requires base policy. Verification policy changes require manual review"));
        }
        let text = |key: &str| {
            request
                .payload
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
        };
        let repository = text("repository");
        if repository.split('/').count() != 2
            || repository.split('/').any(|s| {
                matches!(s, "" | "." | "..")
                    || !s
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
            })
        {
            return Err(AdapterError::refused(
                None,
                "expected owner/repository for sandbox verification",
            ));
        }
        for (value, len) in [
            (request.head.as_str(), 40),
            (text("base"), 40),
            (text("stage_hash"), 64),
            (text("profile_hash"), 64),
        ] {
            if value.len() != len || !value.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err(AdapterError::refused(
                    None,
                    "invalid sandbox verification revision or policy digest",
                ));
            }
        }
        let repository_url = match request.payload.get("enrolled_git_source") {
            None => Some(format!("https://github.com/{repository}.git")),
            Some(Value::Bool(true)) => None,
            _ => {
                return Err(AdapterError::refused(
                    None,
                    "invalid sandbox source selection",
                ))
            }
        };
        let mut input = request.clone();
        input.payload.retain(|key, _| {
            matches!(
                key.as_str(),
                "repository"
                    | "enrolled_git_source"
                    | "base"
                    | "profile_hash"
                    | "stage_hash"
                    | "manifest"
                    | "stage"
                    | "tier"
                    | "run_id"
                    | "task_kind"
                    | "regression_test"
                    | "regression_workspace"
            )
        });
        Ok(Self {
            task_id: format!("verify-{}", Uuid::new_v4().simple()),
            repository_url,
            request: input,
        })
    }

    /// Bind the existing control record to this claim and its exact base policy.
    pub fn receipt(&self, control: Value) -> Value {
        json!({
            "task_id":self.task_id, "base": self.request.payload["base"],
            "stage_hash": self.request.payload["stage_hash"],
            "profile_hash": self.request.payload["profile_hash"], "control":control
        })
    }

    fn validate(&self, result: &SandboxResult) -> AdapterResult<VerificationOutcome> {
        if result.message.len() > MAX_CONTROL_RECORD_BYTES {
            return Err(AdapterError::malformed("oversized sandbox result"));
        }
        let receipt: Value = serde_json::from_str(&result.message)
            .map_err(|_| AdapterError::malformed("missing or malformed sandbox result"))?;
        let control = &receipt["control"];
        if receipt != self.receipt(control.clone()) {
            return Err(AdapterError::malformed(
                "sandbox result belongs to another claim or policy",
            ));
        }
        // A worker cannot reference bytes in a controller log. Validate
        // against an empty file both live and during recovery.
        let mut log = tempfile::tempfile()?;
        let mut evidence = parse_control_record(
            control.to_string().as_bytes(),
            &mut log,
            0,
            0,
            &self.request,
            result.exit_code,
        )?;
        if evidence.passed {
            Ok(VerificationOutcome::Passed(Some(evidence)))
        } else {
            evidence.tail = format!(
                "Sandbox verification failed at {}",
                evidence.failed_stage.as_deref().unwrap_or("unknown stage")
            );
            Ok(VerificationOutcome::StageFailed(evidence))
        }
    }
}

pub enum SandboxPoll {
    Active(SandboxPlacement),
    Finished(SandboxResult),
}

/// Kubernetes supplies the process exit code independently of the result bytes.
pub struct SandboxResult {
    pub exit_code: i32,
    pub message: String,
    pub worker: Option<String>,
    pub node_name: Option<String>,
}

/// Writes must acknowledge a durable local commit. An unknown outcome must
/// return an error so the worker remains available for reconciliation.
#[async_trait]
pub trait SandboxJournal: Send + Sync {
    async fn record(&self, attempt: &SandboxAttempt, update: SandboxUpdate) -> AdapterResult<()>;
    async fn pending(&self, after: &str) -> AdapterResult<Vec<(SandboxAttempt, bool)>>;
}

pub struct RemoteSandboxVerifier {
    backend: Arc<dyn RemoteExecutionBackend>,
    template: String,
    journal: Arc<dyn SandboxJournal>,
    active: Mutex<HashSet<String>>,
    cursor: Mutex<String>,
}

struct Active<'a>(&'a Mutex<HashSet<String>>, &'a str);

impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(self.1);
    }
}

fn now_ns() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp_nanos() as i64
}

fn cancelled() -> AdapterError {
    AdapterError::Cancelled {
        operation: "sandbox verification".into(),
    }
}

fn expired() -> AdapterError {
    AdapterError::unavailable("sandbox verification expired")
}

impl RemoteSandboxVerifier {
    pub fn new(
        backend: Arc<dyn RemoteExecutionBackend>,
        template: &str,
        journal: Arc<dyn SandboxJournal>,
    ) -> AdapterResult<Self> {
        validate_k8s_dns_label(template, "remote_verifier_template")?;
        Ok(Self {
            backend,
            template: template.to_owned(),
            journal,
            active: Mutex::default(),
            cursor: Mutex::default(),
        })
    }

    fn enter<'a>(&'a self, task_id: &'a str) -> Option<Active<'a>> {
        if self.active.lock().unwrap().insert(task_id.to_owned()) {
            Some(Active(&self.active, task_id))
        } else {
            None
        }
    }

    async fn cleanup(&self, attempt: &SandboxAttempt) {
        let Some(handle) = &attempt.claim else { return };
        // Failed DELETEs and unknown release commits stay on the retry list.
        if matches!(
            tokio::time::timeout(Duration::from_secs(5), self.backend.cancel_verifier(handle))
                .await,
            Ok(Ok(()))
        ) {
            let _ = self.journal.record(attempt, SandboxUpdate::Released).await;
        }
    }

    async fn finish(
        &self,
        attempt: &SandboxAttempt,
        task: &SandboxTask,
        result: AdapterResult<SandboxResult>,
    ) -> AdapterResult<VerificationOutcome> {
        let at = now_ns();
        let observed = result.as_ref().ok();
        let mut completion = SandboxCompletion {
            outcome: SandboxDisposition::InfraLoss,
            observed_at_ns: at,
            worker: observed.and_then(|r| r.worker.clone()),
            node_name: observed.and_then(|r| r.node_name.clone()),
            exit_code: observed.map(|r| r.exit_code),
            evidence: None,
        };
        let outcome = result.and_then(|r| {
            if at >= attempt.lease_expires_at_ns {
                return Err(expired());
            }
            task.validate(&r)
        });
        let outcome = match outcome {
            Ok(VerificationOutcome::Passed(Some(ref ev))) => {
                completion.outcome = SandboxDisposition::Passed;
                completion.evidence = Some(json!(ev));
                outcome
            }
            Ok(VerificationOutcome::StageFailed(ref ev)) => {
                completion.outcome = SandboxDisposition::StageFailed;
                completion.evidence = Some(json!(ev));
                outcome
            }
            Ok(VerificationOutcome::Passed(None)) => {
                Err(AdapterError::malformed("missing sandbox evidence"))
            }
            Err(err @ AdapterError::Cancelled { .. }) => {
                completion.outcome = SandboxDisposition::Cancelled;
                Err(err)
            }
            Err(err) => {
                if attempt.claim.is_none() {
                    completion.outcome = SandboxDisposition::Deferred;
                }
                Err(AdapterError::unavailable(format!(
                    "sandbox {:?}: {err}",
                    completion.outcome
                )))
            }
        };
        self.journal
            .record(attempt, SandboxUpdate::Finished(completion))
            .await?;
        self.cleanup(attempt).await;
        outcome
    }
}

#[async_trait]
impl Verifier for RemoteSandboxVerifier {
    async fn probe(&self, _: &str) -> AdapterResult<Option<Value>> {
        Ok(Some(json!({"protocol":2, "stages":true})))
    }

    async fn reconcile(&self) -> AdapterResult<()> {
        // One bounded page per sweep. Never create a claim, post status or
        // promote an interrupted run during replay.
        let after = self.cursor.lock().unwrap().clone();
        let pending = self.journal.pending(&after).await?;
        if pending.is_empty() {
            self.cursor.lock().unwrap().clear();
        }
        for (attempt, committed) in pending {
            *self.cursor.lock().unwrap() = attempt.task_id.clone();
            let Some(_guard) = self.enter(&attempt.task_id) else {
                continue;
            };
            if committed {
                self.cleanup(&attempt).await;
                continue;
            }
            let handle = attempt
                .claim
                .as_ref()
                .ok_or_else(|| AdapterError::malformed("unbound sandbox claim"))?;
            let request = serde_json::from_value(attempt.request.clone())
                .map_err(|_| AdapterError::malformed("invalid stored verifier request"))?;
            let mut task = SandboxTask::new(&request)?;
            task.task_id.clone_from(&attempt.task_id);
            let result = if now_ns() >= attempt.lease_expires_at_ns {
                Err(expired())
            } else {
                match self.backend.poll_verifier(handle).await {
                    Ok(SandboxPoll::Active(placement)) => {
                        let _ = self
                            .journal
                            .record(
                                &attempt,
                                SandboxUpdate::Observed {
                                    placement,
                                    observed_at_ns: now_ns(),
                                },
                            )
                            .await;
                        continue;
                    }
                    Ok(SandboxPoll::Finished(result)) => Ok(result),
                    Err(err @ AdapterError::SandboxLost(_)) => Err(err),
                    Err(_) => continue,
                }
            };
            // The outcome is historical only. A failed commit remains pending.
            let _ = self.finish(&attempt, &task, result).await;
        }
        Ok(())
    }

    async fn run(
        &self,
        request: &VerifierRequest,
        log_path: &Path,
        limits: VerifierLimits,
        cancel: CancellationToken,
    ) -> AdapterResult<VerificationOutcome> {
        let task = SandboxTask::new(request)?;
        let _guard = self
            .enter(&task.task_id)
            .ok_or_else(|| AdapterError::conflict(None, "duplicate sandbox task"))?;
        let started = OffsetDateTime::now_utc();
        let deadline = started + limits.timeout;
        let timer = tokio::time::sleep(limits.timeout);
        tokio::pin!(timer);
        let mut attempt = SandboxAttempt {
            task_id: task.task_id.clone(),
            request: json!(task.request),
            started_at_ns: started.unix_timestamp_nanos() as i64,
            lease_expires_at_ns: deadline.unix_timestamp_nanos() as i64,
            claim: None,
            claimed_at_ns: None,
        };
        let spawn = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(cancelled()),
            _ = &mut timer => Err(expired()),
            result = self.backend.spawn_verifier(&self.template, &task, deadline) => result,
        };
        let handle = match spawn {
            Ok(handle)
                if handle.task_id == task.task_id
                    && handle.claim_name == format!("worker-{}", task.task_id)
                    && !handle.namespace.is_empty()
                    && handle
                        .claim_uid
                        .as_deref()
                        .is_some_and(|uid| !uid.is_empty()) =>
            {
                handle
            }
            Ok(_) => {
                return self
                    .finish(
                        &attempt,
                        &task,
                        Err(AdapterError::malformed(
                            "unexpected verifier claim identity",
                        )),
                    )
                    .await
            }
            Err(err) => return self.finish(&attempt, &task, Err(err)).await,
        };
        attempt.claimed_at_ns = Some(now_ns());
        attempt.claim = Some(handle.clone());
        self.journal
            .record(&attempt, SandboxUpdate::Claimed)
            .await?;
        let poll = async {
            let mut previous: Option<(SandboxPlacement, i64)> = None;
            loop {
                match self.backend.poll_verifier(&handle).await {
                    Ok(SandboxPoll::Finished(result)) => return Ok(result),
                    Err(err @ AdapterError::SandboxLost(_)) => return Err(err),
                    Ok(SandboxPoll::Active(placement)) => {
                        let observed_at_ns = now_ns();
                        let changed = previous.as_ref().is_none_or(|(last, at)| {
                            last != &placement
                                || observed_at_ns.saturating_sub(*at) >= PLACEMENT_REFRESH_NS
                        });
                        // Observation failures must not turn into terminal verification evidence.
                        if changed
                            && self
                                .journal
                                .record(
                                    &attempt,
                                    SandboxUpdate::Observed {
                                        placement: placement.clone(),
                                        observed_at_ns,
                                    },
                                )
                                .await
                                .is_ok()
                        {
                            previous = Some((placement, observed_at_ns));
                        }
                    }
                    Err(_) => {}
                }
                tokio::time::sleep(limits.poll_interval.max(Duration::from_secs(1))).await;
            }
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(cancelled()),
            _ = &mut timer => Err(expired()),
            result = poll => result,
        };
        let outcome = self.finish(&attempt, &task, result).await;
        if let Err(err) = &outcome {
            RemoteCiVerifier::append_log(log_path, &format!("Sandbox verification failed: {err}"));
        }
        outcome
    }
}
