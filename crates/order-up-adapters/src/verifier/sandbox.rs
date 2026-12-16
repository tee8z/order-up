//! Headless, credential-free verification through a dedicated SandboxClaim.
//!
//! Every dispatch commits a durable intent with a stable claim name before the
//! create request leaves the owner. A lost, ambiguous or interrupted create is
//! resolved by looking that name up and checking its ownership labels, never by
//! creating a second claim. The claim name is derived from the verification
//! identity (owner, repository, run, attempt, gate, revision and policy) and a
//! dispatch number, so a restarted controller adopts the same claim or replays
//! the same receipt instead of dispatching again.
use super::{
    parse_control_record, RemoteCiVerifier, VerificationEvidence, VerificationOutcome, Verifier,
    VerifierLimits, VerifierRequest, MAX_CONTROL_RECORD_BYTES,
};
use crate::cluster::{validate_k8s_dns_label, RemoteExecutionBackend, WorkerTaskHandle};
use crate::{AdapterError, AdapterResult};
use async_trait::async_trait;
use order_up_core::sandbox::{
    SandboxAttempt, SandboxCompletion, SandboxCreate, SandboxDisposition, SandboxPlacement,
    SandboxUpdate, PLACEMENT_REFRESH_NS,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

/// Infrastructure losses tolerated for one verification attempt before it
/// needs an owner. Capacity deferrals do not count.
const MAX_INFRA_LOSSES: usize = 3;
/// Dispatch numbers available to one verification attempt (three digits).
const MAX_DISPATCHES: u32 = 1000;
const DEFERRAL_BASE: Duration = Duration::from_secs(15);
const DEFERRAL_MAX: Duration = Duration::from_secs(300);
const INFRA_RETRY: Duration = Duration::from_secs(30);
/// Upper bound for a claim to reach a running verifier container. Kept
/// separate from, and never longer than half of, the run deadline.
const PROVISION_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const LABEL_PREFIX: &str = "order-up.dev/";

/// Controller-generated identity and the allowlisted inputs sent to a worker.
/// Contains no controller paths, credentials or candidate-supplied commands.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxTask {
    pub task_id: String,
    /// Explicit Git sources resolve from the worker's read-only registry.
    /// Never send the controller's remote or a local checkout path in a claim.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_url: Option<String>,
    pub request: VerifierRequest,
}

/// Kubernetes label values: at most 63 characters, alphanumeric at both ends.
fn label_value(raw: &str) -> String {
    let clean: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || "-_.".contains(*c))
        .take(63)
        .collect();
    clean
        .trim_matches(|c: char| !c.is_ascii_alphanumeric())
        .to_owned()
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
        // The identity covers run, attempt, gate, revision and policy. The
        // same verification maps to the same claim names after a restart.
        let digest = Sha256::digest(json!(input).to_string().as_bytes());
        Ok(Self {
            task_id: format!("verify-{}-0", hex::encode(&digest[..12])),
            repository_url,
            request: input,
        })
    }

    /// The identity part of the task ID, shared by every dispatch.
    fn prefix(&self) -> &str {
        task_prefix(&self.task_id)
    }

    fn dispatch(&self, n: u32) -> Self {
        let mut task = self.clone();
        task.task_id = format!("{}-{n}", self.prefix());
        task
    }

    /// Ownership labels for the claim. Recovery adopts a claim only when every
    /// label matches the durable intent.
    pub fn labels(&self) -> BTreeMap<String, String> {
        let text = |key: &str| {
            self.request
                .payload
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
        };
        let (owner, repo) = text("repository").split_once('/').unwrap_or_default();
        let head = &self.request.head[..self.request.head.len().min(12)];
        let attempt = self.request.attempt.unwrap_or_default().to_string();
        let intent = self.prefix().trim_start_matches("verify-");
        [
            ("owner", owner),
            ("repo", repo),
            ("head", head),
            ("run", text("run_id")),
            ("attempt", attempt.as_str()),
            ("gate", self.request.phase.as_str()),
            ("intent", intent),
        ]
        .into_iter()
        .map(|(key, value)| (format!("{LABEL_PREFIX}{key}"), label_value(value)))
        .collect()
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

    fn owns(&self, handle: &WorkerTaskHandle, create: &SandboxCreate) -> bool {
        handle.task_id == self.task_id
            && handle.claim_name == format!("worker-{}", self.task_id)
            && !handle.namespace.is_empty()
            && handle.namespace == create.namespace
            && handle
                .claim_uid
                .as_deref()
                .is_some_and(|uid| !uid.is_empty())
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
    /// Every dispatch of one verification identity, in dispatch order.
    async fn dispatches(
        &self,
        prefix: &str,
    ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>>;
}

fn task_prefix(id: &str) -> &str {
    id.rsplit_once('-').map_or(id, |(prefix, _)| prefix)
}

pub struct RemoteSandboxVerifier {
    backend: Arc<dyn RemoteExecutionBackend>,
    template: String,
    journal: Arc<dyn SandboxJournal>,
    active: Mutex<BTreeMap<String, Weak<Operation>>>,
    cursor: Mutex<String>,
}

/// Serialize decisions for one verification identity, across all dispatches.
/// A foreground request interrupts only the sweep's read-only network calls.
/// Never interrupt an in-flight journal write or UID-bound cleanup.
#[derive(Default)]
struct Operation {
    serial: tokio::sync::Mutex<()>,
    foreground: CancellationToken,
    stop: CancellationToken,
}

/// What to do for one verification identity, decided from durable receipts.
enum Plan {
    Fresh(SandboxTask),
    /// An earlier dispatch is unfinished: a crashed owner, or an intent whose
    /// create outcome is still unknown. Resume it instead of dispatching.
    Adopt(SandboxTask, Box<SandboxAttempt>),
    /// The attempt already has a conclusive receipt. Never dispatch again.
    Replay(SandboxCompletion),
}

enum Lookup {
    Found(WorkerTaskHandle),
    Absent,
    /// The stable name is held by a claim this intent does not own.
    Foreign,
    Unknown(AdapterError),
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

fn deferral_backoff(deferrals: u32) -> Duration {
    DEFERRAL_BASE
        .saturating_mul(1 << deferrals.min(5))
        .min(DEFERRAL_MAX)
}

/// The API server refused the create, so no claim can exist.
fn definite_rejection(err: &AdapterError) -> bool {
    err.is_refused() || matches!(err.status_code(), Some(422 | 429))
}

/// Namespace quota or API throttling: wait for capacity. Any other refusal
/// (RBAC, invalid template or request) needs an owner.
fn capacity_signal(err: &AdapterError) -> bool {
    match err {
        AdapterError::Refused {
            status: Some(403),
            message,
        } => message.contains("exceeded quota"),
        AdapterError::Refused { .. }
        | AdapterError::Conflict {
            status: Some(422), ..
        } => false,
        _ => true,
    }
}

fn replay(completion: &SandboxCompletion) -> AdapterResult<VerificationOutcome> {
    let evidence: VerificationEvidence = completion
        .evidence
        .clone()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(|| AdapterError::malformed("stored sandbox evidence is unreadable"))?;
    Ok(match completion.outcome {
        SandboxDisposition::Passed => VerificationOutcome::Passed(Some(evidence)),
        _ => VerificationOutcome::StageFailed(evidence),
    })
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

    fn operation(&self, prefix: &str) -> Arc<Operation> {
        let mut active = self.active.lock().unwrap();
        active.retain(|_, op| op.strong_count() != 0);
        if let Some(op) = active.get(prefix).and_then(Weak::upgrade) {
            return op;
        }
        let op = Arc::new(Operation::default());
        active.insert(prefix.to_owned(), Arc::downgrade(&op));
        op
    }

    /// Choose the dispatch for this identity from its durable receipts.
    /// Returns the plan and the number of consecutive capacity deferrals.
    async fn plan(&self, base: &SandboxTask) -> AdapterResult<(Plan, u32)> {
        let prior = self
            .journal
            .dispatches(&format!("{}-", base.prefix()))
            .await?;
        let (mut losses, mut deferrals) = (0, 0);
        for n in 0..MAX_DISPATCHES {
            let task = base.dispatch(n);
            let Some((attempt, result)) = prior.iter().find(|(a, _)| a.task_id == task.task_id)
            else {
                return Ok((Plan::Fresh(task), deferrals));
            };
            // A historical result under a different pool or namespace cannot
            // authorize this configuration. Leave live old claims to recovery
            // and never reuse their dispatch numbers.
            if !attempt.create.as_ref().is_some_and(|create| {
                create.namespace == self.backend.verifier_namespace()
                    && create.template == self.template
            }) {
                if result.is_none() {
                    return Err(AdapterError::refused(
                        None,
                        "Pending verifier claim belongs to a previous sandbox configuration",
                    ));
                }
                continue;
            }
            match result.as_ref().map(|r| r.outcome) {
                None => return Ok((Plan::Adopt(task, Box::new(attempt.clone())), deferrals)),
                Some(SandboxDisposition::Passed | SandboxDisposition::StageFailed) => {
                    let completion = result.clone().expect("conclusive receipt");
                    return Ok((Plan::Replay(completion), deferrals));
                }
                Some(SandboxDisposition::Deferred) => deferrals += 1,
                Some(SandboxDisposition::InfraLoss) => (losses, deferrals) = (losses + 1, 0),
                Some(SandboxDisposition::Cancelled) => deferrals = 0,
            }
            if losses >= MAX_INFRA_LOSSES {
                return Err(AdapterError::refused(
                    None,
                    format!("Sandbox infrastructure was lost {losses} times for this verification attempt"),
                ));
            }
        }
        Err(AdapterError::refused(
            None,
            "Sandbox dispatch budget exhausted for this verification attempt",
        ))
    }

    async fn lookup(&self, task: &SandboxTask, attempt: &SandboxAttempt) -> Lookup {
        let Some(create) = &attempt.create else {
            // No proof of ownership for an unbound legacy intent.
            return Lookup::Foreign;
        };
        let deadline =
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(attempt.lease_expires_at_ns))
                .expect("an i64 nanosecond timestamp fits in OffsetDateTime");
        let find = self.backend.find_verifier(create, task, deadline);
        match tokio::time::timeout(LOOKUP_TIMEOUT, find).await {
            Ok(Ok(Some(handle))) if task.owns(&handle, create) => Lookup::Found(handle),
            Ok(Ok(Some(_))) => Lookup::Foreign,
            Ok(Ok(None)) => Lookup::Absent,
            Ok(Err(err)) if err.is_conflict() => Lookup::Foreign,
            Ok(Err(err)) => Lookup::Unknown(err),
            Err(_) => Lookup::Unknown(AdapterError::unavailable("verifier claim lookup timed out")),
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

    /// Commit the terminal record, then release the claim. Infrastructure
    /// outcomes become [`AdapterError::SandboxInfra`], never stage evidence.
    async fn finish(
        &self,
        attempt: &SandboxAttempt,
        task: &SandboxTask,
        result: AdapterResult<SandboxResult>,
        deferrals: u32,
    ) -> AdapterResult<VerificationOutcome> {
        let at = now_ns();
        let result = if attempt.cancel_requested {
            Err(cancelled())
        } else {
            result
        };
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
            Ok(VerificationOutcome::Passed(None)) => Err(AdapterError::SandboxInfra {
                retry_after: INFRA_RETRY,
                message: "Sandbox infrastructure loss: missing sandbox evidence".into(),
            }),
            Err(err @ AdapterError::Cancelled { .. }) => {
                completion.outcome = SandboxDisposition::Cancelled;
                Err(err)
            }
            Err(err) if attempt.claim.is_none() && !matches!(err, AdapterError::SandboxLost(_)) => {
                completion.outcome = SandboxDisposition::Deferred;
                if capacity_signal(&err) {
                    Err(AdapterError::SandboxInfra {
                        retry_after: deferral_backoff(deferrals),
                        message: format!(
                            "Waiting for sandbox capacity, no claim was created: {err}"
                        ),
                    })
                } else {
                    Err(err)
                }
            }
            Err(err) => Err(AdapterError::SandboxInfra {
                retry_after: INFRA_RETRY,
                message: format!("Sandbox infrastructure loss, not a verification failure: {err}"),
            }),
        };
        self.journal
            .record(attempt, SandboxUpdate::Finished(completion))
            .await?;
        self.cleanup(attempt).await;
        outcome
    }

    async fn note_cancellation(
        &self,
        attempt: &mut SandboxAttempt,
        cancel: &CancellationToken,
    ) -> AdapterResult<()> {
        if cancel.is_cancelled() && !attempt.cancel_requested {
            attempt.cancel_requested = true;
            self.journal
                .record(attempt, SandboxUpdate::CancelRequested)
                .await?;
        }
        Ok(())
    }

    /// Resume an adopted dispatch or create its claim, then supervise it.
    async fn dispatch(
        &self,
        task: SandboxTask,
        adopted: Option<SandboxAttempt>,
        limits: VerifierLimits,
        cancel: CancellationToken,
        deferrals: u32,
    ) -> AdapterResult<VerificationOutcome> {
        let resumed = adopted.is_some();
        let mut attempt = match adopted {
            Some(attempt) => attempt,
            None => {
                let started = now_ns();
                let attempt = SandboxAttempt {
                    task_id: task.task_id.clone(),
                    request: json!(task.request),
                    started_at_ns: started,
                    cancel_requested: false,
                    create: Some(SandboxCreate {
                        marker: uuid::Uuid::new_v4(),
                        namespace: self.backend.verifier_namespace().to_owned(),
                        template: self.template.clone(),
                    }),
                    lease_expires_at_ns: started
                        .saturating_add(limits.timeout.as_nanos().min(i64::MAX as u128) as i64),
                    claim: None,
                    claimed_at_ns: None,
                };
                // Durable intent before the create request leaves the owner.
                self.journal.record(&attempt, SandboxUpdate::Intent).await?;
                attempt
            }
        };
        let deadline =
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(attempt.lease_expires_at_ns))
                .map_err(|_| AdapterError::malformed("invalid sandbox lease"))?;
        let remaining = (deadline - OffsetDateTime::now_utc())
            .try_into()
            .unwrap_or(Duration::ZERO);
        let timer = tokio::time::sleep(remaining);
        tokio::pin!(timer);
        if attempt.claim.is_none() {
            let found = if resumed {
                // Never POST from a replay. A 404 can race an in-flight create
                // from the previous process. Keep the original name and lease.
                self.note_cancellation(&mut attempt, &cancel).await?;
                self.lookup(&task, &attempt).await
            } else {
                let create = attempt.create.as_ref().expect("fresh create intent");
                let spawn = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(cancelled()),
                    _ = &mut timer => Err(expired()),
                    result = self.backend.spawn_verifier(create, &task, deadline) => result,
                };
                match spawn {
                    Ok(handle) if task.owns(&handle, create) => Lookup::Found(handle),
                    Err(err) if definite_rejection(&err) => {
                        return self.finish(&attempt, &task, Err(err), deferrals).await;
                    }
                    _ => {
                        // Persist cancellation before a second network call.
                        self.note_cancellation(&mut attempt, &cancel).await?;
                        self.lookup(&task, &attempt).await
                    }
                }
            };
            self.note_cancellation(&mut attempt, &cancel).await?;
            match found {
                Lookup::Found(handle) => {
                    attempt.claimed_at_ns = Some(now_ns());
                    attempt.claim = Some(handle);
                    self.journal
                        .record(&attempt, SandboxUpdate::Claimed)
                        .await?;
                }
                Lookup::Unknown(_) | Lookup::Absent if attempt.cancel_requested => {
                    // Reconciliation will still search for a late claim.
                    return Err(cancelled());
                }
                Lookup::Unknown(err) => {
                    return Err(AdapterError::SandboxInfra {
                        retry_after: INFRA_RETRY,
                        message: format!(
                            "Sandbox claim lookup failed, retaining pending intent: {err}"
                        ),
                    })
                }
                Lookup::Absent if now_ns() < attempt.lease_expires_at_ns => {
                    return Err(AdapterError::SandboxInfra {
                        retry_after: INFRA_RETRY,
                        message: "Sandbox create outcome unknown, awaiting the original claim"
                            .into(),
                    });
                }
                Lookup::Absent | Lookup::Foreign => {
                    let cause =
                        AdapterError::SandboxLost("verifier claim absent at expiry or foreign");
                    return self.finish(&attempt, &task, Err(cause), deferrals).await;
                }
            }
        }
        if attempt.cancel_requested {
            return self
                .finish(&attempt, &task, Err(cancelled()), deferrals)
                .await;
        }
        let handle = attempt.claim.clone().expect("bound claim");
        let claimed_at = attempt.claimed_at_ns.unwrap_or(attempt.started_at_ns);
        let provision_by = claimed_at.saturating_add(
            PROVISION_TIMEOUT
                .min(limits.timeout / 2)
                .as_nanos()
                .min(i64::MAX as u128) as i64,
        );
        let poll = async {
            let mut previous: Option<(SandboxPlacement, i64)> = None;
            let mut provisioned = false;
            loop {
                match self.backend.poll_verifier(&handle).await {
                    Ok(SandboxPoll::Finished(result)) => return Ok(result),
                    Err(err @ AdapterError::SandboxLost(_)) => return Err(err),
                    Ok(SandboxPoll::Active(placement)) => {
                        let observed_at_ns = now_ns();
                        provisioned |= placement.running;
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
                        if !provisioned && observed_at_ns >= provision_by {
                            return Err(AdapterError::SandboxLost(
                                "verifier provisioning deadline exceeded",
                            ));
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
        self.note_cancellation(&mut attempt, &cancel).await?;
        self.finish(&attempt, &task, result, deferrals).await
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
        for (mut attempt, committed) in pending {
            *self.cursor.lock().unwrap() = attempt.task_id.clone();
            let op = self.operation(task_prefix(&attempt.task_id));
            let Ok(_guard) = op.serial.try_lock() else {
                continue;
            };
            if op.foreground.is_cancelled() {
                continue;
            }
            if committed {
                self.cleanup(&attempt).await;
                continue;
            }
            let request = serde_json::from_value(attempt.request.clone())
                .map_err(|_| AdapterError::malformed("invalid stored verifier request"))?;
            let mut task = SandboxTask::new(&request)?;
            task.task_id.clone_from(&attempt.task_id);
            if attempt.claim.is_none() {
                // Interrupted between intent and binding: the create may or
                // may not have landed. Adopt only a claim this intent owns.
                let found = tokio::select! {
                    biased;
                    _ = op.foreground.cancelled() => continue,
                    found = self.lookup(&task, &attempt) => found,
                };
                let cause = match found {
                    Lookup::Found(handle) => {
                        attempt.claimed_at_ns = Some(now_ns());
                        attempt.claim = Some(handle);
                        if self
                            .journal
                            .record(&attempt, SandboxUpdate::Claimed)
                            .await
                            .is_err()
                        {
                            continue;
                        }
                        None
                    }
                    Lookup::Absent if now_ns() < attempt.lease_expires_at_ns => continue,
                    Lookup::Absent => Some(AdapterError::SandboxLost(
                        "verifier claim absent at lease expiry",
                    )),
                    Lookup::Foreign => Some(AdapterError::SandboxLost(
                        "verifier claim name held by another owner",
                    )),
                    Lookup::Unknown(_) => continue,
                };
                if let Some(cause) = cause {
                    let _ = self.finish(&attempt, &task, Err(cause), 0).await;
                    continue;
                }
            }
            let handle = attempt
                .claim
                .clone()
                .ok_or_else(|| AdapterError::malformed("unbound sandbox claim"))?;
            let result = if attempt.cancel_requested {
                Err(cancelled())
            } else if now_ns() >= attempt.lease_expires_at_ns {
                Err(expired())
            } else {
                let observation = tokio::select! {
                    biased;
                    _ = op.foreground.cancelled() => continue,
                    observation = self.backend.poll_verifier(&handle) => observation,
                };
                match observation {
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
            let _ = self.finish(&attempt, &task, result, 0).await;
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
        let base = SandboxTask::new(request)?;
        let op = self.operation(base.prefix());
        op.foreground.cancel();
        let run = async {
            // Re-read the journal after taking over from a sweep or another
            // caller, even when our cancellation arrived during backoff.
            let _guard = op.serial.lock().await;
            match self.plan(&base).await? {
                (Plan::Replay(_) | Plan::Fresh(_), _) if op.stop.is_cancelled() => Err(cancelled()),
                (Plan::Replay(completion), _) => replay(&completion),
                (Plan::Fresh(task), deferrals) => {
                    self.dispatch(task, None, limits, op.stop.clone(), deferrals)
                        .await
                }
                (Plan::Adopt(task, attempt), deferrals) => {
                    self.dispatch(task, Some(*attempt), limits, op.stop.clone(), deferrals)
                        .await
                }
            }
        };
        tokio::pin!(run);
        let outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                op.stop.cancel();
                run.await
            }
            result = &mut run => result,
        };
        if let Err(err) = &outcome {
            let action = match err {
                AdapterError::SandboxInfra { .. } => "deferred",
                AdapterError::Cancelled { .. } => "cancelled",
                _ => "failed",
            };
            RemoteCiVerifier::append_log(
                log_path,
                &format!("Sandbox verification {action}: {err}"),
            );
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{WorkerClaimSummary, WorkerTaskRequest};
    use std::sync::atomic::{AtomicBool, Ordering};

    // One persisted attempt, interrupted while the background sweep is reading
    // either the claim (unbound) or the pod (bound).
    struct Recovery {
        task: SandboxTask,
        handle: WorkerTaskHandle,
        row: Mutex<(SandboxAttempt, Option<SandboxCompletion>)>,
        first_read: AtomicBool,
        released: AtomicBool,
    }

    impl Recovery {
        fn new(bound: bool) -> Arc<Self> {
            let request = serde_json::from_value(json!({
                "repository":"example/demo", "head":"a".repeat(40), "base":"b".repeat(40),
                "stage_hash":"c".repeat(64), "profile_hash":"d".repeat(64),
                "expected_stages":["unit"], "attempt":1, "run_id":"run"
            }))
            .unwrap();
            let task = SandboxTask::new(&request).unwrap();
            let handle = WorkerTaskHandle {
                claim_name: format!("worker-{}", task.task_id),
                task_id: task.task_id.clone(),
                claim_uid: Some("original".into()),
                sandbox_name: None,
                namespace: "kitchen".into(),
            };
            let at = now_ns();
            let attempt = SandboxAttempt {
                task_id: task.task_id.clone(),
                request: json!(task.request),
                started_at_ns: at,
                lease_expires_at_ns: at + 60_000_000_000,
                create: Some(SandboxCreate {
                    namespace: handle.namespace.clone(),
                    template: "checks".into(),
                    marker: uuid::Uuid::new_v4(),
                }),
                cancel_requested: false,
                claimed_at_ns: bound.then_some(at),
                claim: bound.then(|| handle.clone()),
            };
            Arc::new(Self {
                task,
                handle,
                row: Mutex::new((attempt, None)),
                first_read: AtomicBool::new(true),
                released: AtomicBool::new(false),
            })
        }

        async fn read(&self) {
            if self.first_read.swap(false, Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
        }
    }

    #[async_trait]
    impl SandboxJournal for Recovery {
        async fn record(
            &self,
            attempt: &SandboxAttempt,
            update: SandboxUpdate,
        ) -> AdapterResult<()> {
            let mut row = self.row.lock().unwrap();
            match update {
                SandboxUpdate::Claimed | SandboxUpdate::CancelRequested => row.0 = attempt.clone(),
                SandboxUpdate::Finished(result) => {
                    assert_eq!(&row.0, attempt);
                    assert!(row.1.replace(result).is_none());
                }
                SandboxUpdate::Released => assert!(self.released.load(Ordering::SeqCst)),
                _ => panic!("unexpected recovery update"),
            }
            Ok(())
        }

        async fn pending(&self, _: &str) -> AdapterResult<Vec<(SandboxAttempt, bool)>> {
            Ok(vec![(self.row.lock().unwrap().0.clone(), false)])
        }

        async fn dispatches(
            &self,
            _: &str,
        ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>> {
            Ok(vec![self.row.lock().unwrap().clone()])
        }
    }

    #[async_trait]
    impl RemoteExecutionBackend for Recovery {
        fn verifier_namespace(&self) -> &str {
            "kitchen"
        }
        async fn spawn_worker(&self, _: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
            unreachable!()
        }
        async fn worker_status(&self, _: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
            unreachable!()
        }
        async fn cancel_worker(&self, _: &str) -> AdapterResult<()> {
            unreachable!()
        }
        async fn spawn_verifier(
            &self,
            _: &SandboxCreate,
            _: &SandboxTask,
            _: OffsetDateTime,
        ) -> AdapterResult<WorkerTaskHandle> {
            panic!("recovery must never create a second claim")
        }

        async fn find_verifier(
            &self,
            _: &SandboxCreate,
            _: &SandboxTask,
            _: OffsetDateTime,
        ) -> AdapterResult<Option<WorkerTaskHandle>> {
            self.read().await;
            Ok(Some(self.handle.clone()))
        }

        async fn poll_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
            self.read().await;
            assert_eq!(handle, &self.handle);
            assert!(!self.row.lock().unwrap().0.cancel_requested);
            Ok(SandboxPoll::Finished(SandboxResult {
                worker: None,
                node_name: None,
                exit_code: 0,
                message: self
                    .task
                    .receipt(json!({
                        "head":self.task.request.head,"phase":self.task.request.phase,"passed":true
                    }))
                    .to_string(),
            }))
        }

        async fn cancel_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<()> {
            assert_eq!(handle, &self.handle);
            assert!(self.row.lock().unwrap().1.is_some());
            assert!(!self.released.swap(true, Ordering::SeqCst));
            Ok(())
        }
    }

    #[tokio::test]
    async fn sandbox_retry_and_cancellation_take_over_reconciliation() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        for (bound, cancel) in [(true, true), (false, true), (true, false), (false, false)] {
            let worker = Recovery::new(bound);
            let verifier =
                RemoteSandboxVerifier::new(worker.clone(), "checks", worker.clone()).unwrap();
            let token = CancellationToken::new();
            if cancel {
                token.cancel();
            }
            let retry = verifier.run(&worker.task.request, &log, VerifierLimits::default(), token);
            let (sweep, outcome) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(biased; verifier.reconcile(), retry)
            })
            .await
            .unwrap();
            sweep.unwrap();
            assert!(worker.released.load(Ordering::SeqCst));
            let (attempt, result) = worker.row.lock().unwrap().clone();
            assert_eq!(attempt.cancel_requested, cancel);
            if cancel {
                assert!(matches!(outcome, Err(AdapterError::Cancelled { .. })));
                assert_eq!(result.unwrap().outcome, SandboxDisposition::Cancelled);
            } else {
                assert!(
                    matches!(outcome, Ok(VerificationOutcome::Passed(_))),
                    "{outcome:?}"
                );
                assert_eq!(result.unwrap().outcome, SandboxDisposition::Passed);
                assert!(matches!(
                    verifier.plan(&worker.task).await.unwrap().0,
                    Plan::Replay(_)
                ));
                for changed in ["namespace", "template"] {
                    let mut other = attempt.clone();
                    let create = other.create.as_mut().unwrap();
                    if changed == "namespace" {
                        create.namespace = "other".into();
                    } else {
                        create.template = "other".into();
                    }
                    worker.row.lock().unwrap().0 = other;
                    let next = verifier.plan(&worker.task).await.unwrap().0;
                    assert!(
                        matches!(next, Plan::Fresh(task) if task.task_id == worker.task.dispatch(1).task_id)
                    );
                }
            }
        }
    }
}
