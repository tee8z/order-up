//! Shadow only. The controller's live ledger and Kubernetes remain authoritative.
//! A setting belongs to one kitchen database and one namespace. The sole writer
//! serializes refresh, reconciliation and reservation across concurrent callers.

use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use async_trait::async_trait;
use order_up_adapters::cluster::{
    classify_shadow_capacity, ClusterCapacityPolicy, ClusterCapacitySource, ClusterSnapshot,
    RemoteExecutionBackend, WorkerClaimSummary, WorkerTaskHandle, WorkerTaskRequest,
};
use order_up_adapters::verifier::{SandboxPoll, SandboxTask};
use order_up_adapters::{AdapterError, AdapterResult};
use order_up_core::capacity::{
    CapacityLimits, CapacityScope, CapacityUsage, CapacityVerdict, CapacityView, ReservationLedger,
    ReserveOutcome, ReserveRequest,
};
use order_up_core::sandbox::SandboxCreate;
use order_up_core::OrderUpError;
use order_up_db::{OrderUpWriteDb, OrderWriteError};
use serde::{Deserialize, Serialize};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

pub(crate) const MAX_BATCH: usize = 128;
const MAX_RETRIES: u8 = 3;

#[derive(Default, Serialize, Deserialize)]
struct Shadow {
    newest: Option<(i64, u32)>,
    coding: ReservationLedger,
    workers: ReservationLedger,
    head: Option<BlockedHead>,
}

#[derive(Serialize, Deserialize)]
struct BlockedHead {
    key: String,
    passed: bool,
    attempts: u8,
    retry_at: i64,
    // A quota change, new usage or expired hold lets the head try immediately.
    capacity: (CapacityLimits, CapacityUsage, CapacityUsage),
}

pub(crate) struct Candidate {
    pub request: ReserveRequest,
    pub live_admitted: bool,
    pub released: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Decision {
    Admit,
    Wait(CapacityVerdict),
    RetryLater,
    BehindHead,
    Expired,
}

impl Shadow {
    fn evaluate(
        &mut self,
        snapshot: &ClusterSnapshot,
        scope: CapacityScope,
        queue: &[Candidate],
        now: i64,
    ) -> Vec<Decision> {
        let deny = |reason: CapacityVerdict| {
            queue
                .iter()
                .filter(|c| !c.released)
                .map(|_| Decision::Wait(reason.clone()))
                .collect()
        };
        let Ok(time) = OffsetDateTime::parse(&snapshot.collected_at, &Rfc3339) else {
            return deny(CapacityVerdict::Unknown {
                reason: "invalid sample time".into(),
            });
        };
        let stamp = (time.unix_timestamp(), time.nanosecond());
        let age = now.saturating_sub(stamp.0);
        if age < 0
            || age.unsigned_abs() > ClusterCapacityPolicy::default().max_age_secs
            || self.newest.is_some_and(|latest| stamp < latest)
        {
            // Never retire a hold from an expired or out-of-order observation.
            return deny(CapacityVerdict::Stale {
                age_secs: age.unsigned_abs(),
            });
        }
        self.newest = Some(stamp);
        let observed = snapshot.observed_claims();
        self.coding.reconcile(&observed, now);
        self.workers.reconcile(&observed, now);
        let (ledger, other) = match scope {
            CapacityScope::Coding => (
                &mut self.coding,
                self.workers
                    .reserved_usage(CapacityScope::Verification, now),
            ),
            CapacityScope::Verification => (
                &mut self.workers,
                self.coding.reserved_usage(CapacityScope::Coding, now),
            ),
            _ => {
                return deny(CapacityVerdict::Unknown {
                    reason: "unsupported quota scope".into(),
                })
            }
        };
        let view = classify_shadow_capacity(snapshot, scope, other, now);
        if view.limits == CapacityLimits::default() {
            return deny(CapacityVerdict::Unknown {
                reason: "no applicable quota".into(),
            });
        }
        // Only the coding scheduler supplies an ordered queue. A verifier claim
        // is a single independent attempt and cannot reorder that queue.
        let mut previous = if scope == CapacityScope::Coding {
            self.head.take()
        } else {
            None
        };
        let mut blocked = None;
        let mut results = Vec::with_capacity(queue.len());
        for candidate in queue {
            let mut request = candidate.request.clone();
            let key = &request.idem_key;
            if candidate.released {
                ledger.release(key);
                continue;
            }
            // Preserve the original expiry even if the writer was backlogged.
            // Never issue a fresh hold after the verifier deadline.
            let elapsed = now.saturating_sub(request.now).max(0) as u64;
            request.ttl_secs = request.ttl_secs.saturating_sub(elapsed);
            request.now = now;
            let decision = if request.ttl_secs == 0 {
                Decision::Expired
            } else if observed
                .iter()
                .any(|c| c.scope == scope && &c.idem_key == key)
            {
                // Already included in namespace usage, even after restart.
                Decision::Admit
            } else {
                reserve_in_order(ledger, &view, request, &mut previous, &mut blocked)
            };
            results.push(decision);
        }
        if scope == CapacityScope::Coding {
            self.head = blocked;
        }
        results
    }
}

// Like local gate backfill, allow at most one successful pass. Only a resource
// fit failure permits a smaller candidate to pass. Never bypass another wait.
fn reserve_in_order(
    ledger: &mut ReservationLedger,
    view: &CapacityView,
    request: ReserveRequest,
    previous: &mut Option<BlockedHead>,
    blocked: &mut Option<BlockedHead>,
) -> Decision {
    if blocked.as_ref().is_some_and(|h| h.passed) {
        return Decision::BehindHead;
    }
    let capacity = (
        view.limits,
        view.usage,
        ledger.reserved_usage(view.scope, request.now),
    );
    let now = request.now;
    let key = request.idem_key.clone();
    // A replay of an earlier held ticket must leave the blocked head's
    // retry and bypass history intact until we reach that ticket.
    let prior = previous.take_if(|head| head.key == key);
    let mut head = prior.unwrap_or(BlockedHead {
        key,
        passed: false,
        attempts: 0,
        retry_at: now,
        capacity,
    });
    if head.capacity != capacity {
        head.capacity = capacity;
        head.attempts = 0;
    } else if head.attempts > MAX_RETRIES || now < head.retry_at {
        *blocked = Some(head);
        return Decision::RetryLater;
    }
    match ledger.reserve(view, request) {
        ReserveOutcome::AlreadyHeld(_) => Decision::Admit,
        ReserveOutcome::Reserved(_) => {
            if let Some(older) = blocked {
                older.passed = true;
            }
            Decision::Admit
        }
        ReserveOutcome::Denied(reason) => {
            if blocked.is_none() {
                // Provisioning and quota verdicts are re-evaluated on each
                // new observation. Only a shape mismatch consumes retries.
                if !matches!(&reason, CapacityVerdict::Saturated { dim }
                    if matches!(dim.as_str(), "cpu" | "memory" | "pods" | "concurrent"))
                {
                    head.passed = true;
                    head.attempts = 0;
                }
                head.retry_at = now.saturating_add(1 << head.attempts);
                head.attempts += 1;
                *blocked = Some(head);
            }
            Decision::Wait(reason)
        }
    }
}

async fn update<T: Send + 'static>(
    db: &OrderUpWriteDb,
    namespace: &str,
    edit: impl FnOnce(&mut Shadow) -> T + Send + 'static,
) -> Result<T, OrderWriteError> {
    let key = format!("quota_shadow:v1:{namespace}");
    db.update_setting_atomic(key, move |prev| {
        let invalid =
            |e: serde_json::Error| OrderUpError::InvalidData(format!("quota shadow: {e}"));
        let mut shadow = prev
            .map(serde_json::from_value)
            .transpose()
            .map_err(invalid)?
            .unwrap_or_default();
        let output = edit(&mut shadow);
        Ok((serde_json::to_value(shadow).map_err(invalid)?, output))
    })
    .await
}

pub(crate) async fn compare(
    db: &OrderUpWriteDb,
    snapshot: ClusterSnapshot,
    scope: CapacityScope,
    queue: Vec<Candidate>,
) {
    if snapshot.namespace.trim().is_empty() || queue.is_empty() {
        return;
    }
    let namespace = snapshot.namespace.clone();
    let clock = db.clone();
    let result = update(db, &namespace, move |state| {
        let decisions = state.evaluate(&snapshot, scope, &queue, clock.now().unix_timestamp());
        let differences = decisions
            .iter()
            .zip(queue.iter().filter(|c| !c.released))
            .filter(|(decision, candidate)| {
                (**decision == Decision::Admit) != candidate.live_admitted
            })
            .count();
        (decisions.len(), differences)
    })
    .await;
    match result {
        Ok((count, differences)) => {
            tracing::debug!(?scope, count, differences, "cluster quota shadow")
        }
        Err(_) => tracing::warn!(?scope, "cluster quota shadow write failed"),
    }
}

/// Observe the exact worker claim ID generated by the sandbox verifier. Keep
/// observation failures, DB contention and quota decisions out of its result.
pub(crate) struct ShadowBackend<B> {
    pub namespace: String,
    pub client: Arc<B>,
    pub db: Arc<OrderUpWriteDb>,
}

impl<B> ShadowBackend<B> {
    fn release(&self, key: String) {
        // sole-writer tries its bounded queue on the first poll. Once admitted
        // it completes the write even if the reply receiver drops. Never wait
        // for the writer inside a real verifier's spawn or DELETE timeout.
        let release = std::pin::pin!(update(&self.db, &self.namespace, move |state| {
            state.workers.release(&key);
        }));
        if let Poll::Ready(Err(_)) = release.poll(&mut Context::from_waker(Waker::noop())) {
            // Queue full or closed. The original hold will expire on its own.
            tracing::warn!("cluster quota shadow release unavailable");
        }
    }
}

#[async_trait]
impl<B: RemoteExecutionBackend + ClusterCapacitySource> RemoteExecutionBackend
    for ShadowBackend<B>
{
    async fn spawn_worker(&self, req: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
        self.client.spawn_worker(req).await
    }

    async fn worker_status(&self, name: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
        self.client.worker_status(name).await
    }

    async fn cancel_worker(&self, name: &str) -> AdapterResult<()> {
        self.client.cancel_worker(name).await
    }

    async fn poll_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
        self.client.poll_verifier(handle).await
    }

    fn verifier_namespace(&self) -> &str {
        self.client.verifier_namespace()
    }

    async fn find_verifier(
        &self,
        create: &SandboxCreate,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<Option<WorkerTaskHandle>> {
        // Adoption keeps the original hold. A missing claim leaves it to expire.
        self.client.find_verifier(create, task, deadline).await
    }

    async fn spawn_verifier(
        &self,
        create: &SandboxCreate,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<WorkerTaskHandle> {
        let key = format!("worker-{}", task.task_id);
        let observe = async {
            let Ok(snapshot) = self.client.snapshot().await else {
                tracing::warn!("cluster quota shadow observation failed");
                return;
            };
            let policy = ClusterCapacityPolicy::default();
            let now = self.db.now().unix_timestamp();
            let remaining = deadline.unix_timestamp().saturating_sub(now);
            if snapshot.namespace != self.namespace || remaining <= 0 {
                return;
            }
            let candidate = Candidate {
                request: ReserveRequest {
                    idem_key: key.clone(),
                    scope: CapacityScope::Verification,
                    shape: policy.unit_shape,
                    now,
                    ttl_secs: policy.max_age_secs.min(remaining as u64),
                },
                live_admitted: true,
                released: false,
            };
            compare(
                &self.db,
                snapshot,
                CapacityScope::Verification,
                vec![candidate],
            )
            .await;
        };
        // Start the real POST first. If it finishes before the sample, drop
        // observation immediately so shadow I/O never delays claim creation.
        let mut spawn = self.client.spawn_verifier(create, task, deadline);
        let result = tokio::select! {
            biased;
            result = &mut spawn => result,
            () = observe => spawn.await,
        };
        // A definite rejection cannot leave a live claim. An ambiguous
        // transport failure may have created one, so keep the short TTL.
        if matches!(
            &result,
            Err(AdapterError::Refused { .. } | AdapterError::Conflict { .. })
        ) || result
            .as_ref()
            .is_err_and(|err| err.status_code() == Some(429))
        {
            self.release(key);
        }
        result
    }

    async fn cancel_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<()> {
        // The real backend checks namespace, task ID and the claim UID on
        // DELETE. Name-only worker cancellation must never release this hold.
        self.client.cancel_verifier(handle).await?;
        self.release(handle.claim_name.clone());
        Ok(())
    }
}

#[cfg(test)]
mod tests;
