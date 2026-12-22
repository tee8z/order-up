//! Periodic Kubernetes cluster metrics recorder (Phase 1).
//!
//! Remote `order-up-server` Builder and Health views read exclusively from
//! persisted SQLite tables (`capacity_samples`, `execution_intervals`,
//! `worker_claims`). This module converts a `ClusterSnapshot` into an
//! idempotent [`ClusterObservation`] and writes it via the sole writer.
//!
//! Recording is strictly best-effort telemetry: timeouts or errors are logged
//! at `warn` and never fail or stall a controller tick.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use order_up_adapters::cluster::ClusterSnapshot;
use order_up_db::controller_events::{
    ClusterCapacityObservation, ClusterObservation, ClusterObservationAck, ObservedClusterClaim,
    ObservedClusterSandbox,
};
use order_up_db::OrderUpWriteDb;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// Upper bound on recording one periodic cluster snapshot into SQLite.
const RECORD_TIMEOUT: Duration = Duration::from_secs(10);

fn parse_ns(raw: Option<&str>) -> Option<i64> {
    let at = OffsetDateTime::parse(raw?, &Rfc3339).ok()?;
    i64::try_from(at.unix_timestamp_nanos())
        .ok()
        .filter(|n| *n > 0)
}

fn to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

fn bytes_to_mib(bytes: u64) -> i64 {
    to_i64(bytes / (1024 * 1024))
}

/// Stable namespace-scoped `repo` identifier for cluster-observed intervals and
/// capacity samples so adding/removing targets in `projects.toml` never breaks
/// open heartbeats or leaks cross-repo Sandboxes under an arbitrary target ACL.
pub(crate) fn cluster_repo_scope(namespace: &str) -> String {
    format!("cluster/{}", namespace.trim())
}

/// Convert a [`ClusterSnapshot`] into a [`ClusterObservation`] suitable for
/// durable SQLite projection.
pub(crate) fn observation_from_snapshot(snapshot: &ClusterSnapshot) -> ClusterObservation {
    let quotas = &snapshot.quotas;
    let (slots_total, slots_used) = if let Some(pods_hard) = quotas.pods_hard {
        (Some(to_i64(pods_hard)), Some(to_i64(quotas.pods_used)))
    } else {
        match (quotas.sandboxes_hard, quotas.worker_claims_hard) {
            (Some(a), Some(b)) => (
                Some(to_i64(a.saturating_add(b))),
                Some(to_i64(
                    quotas
                        .sandboxes_used
                        .saturating_add(quotas.worker_claims_used),
                )),
            ),
            (Some(a), None) => (Some(to_i64(a)), Some(to_i64(quotas.sandboxes_used))),
            (None, Some(b)) => (Some(to_i64(b)), Some(to_i64(quotas.worker_claims_used))),
            (None, None) => (
                None,
                Some(to_i64(
                    quotas
                        .sandboxes_used
                        .saturating_add(quotas.worker_claims_used),
                )),
            ),
        }
    };

    // Prefer actual live pod usage from `metrics.k8s.io` when metrics-server has
    // measured running pods (or the namespace has zero active pods); otherwise
    // fall back to ResourceQuota requested usage so metrics-server startup
    // doesn't mask allocated usage as 0.
    let live_pod_metrics = snapshot
        .pod_metrics
        .as_ref()
        .filter(|m| m.pods_measured > 0 || quotas.pods_used == 0);
    let used_cpu_millis = live_pod_metrics
        .map(|m| to_i64(m.cpu_used_millicores))
        .or_else(|| quotas.cpu_used_millicores.map(to_i64));
    let used_mem_mib = live_pod_metrics
        .map(|m| bytes_to_mib(m.memory_used_bytes))
        .or_else(|| quotas.memory_used_bytes.map(bytes_to_mib));

    let capacity = ClusterCapacityObservation {
        quota_cpu_millis: quotas.cpu_hard_millicores.map(to_i64),
        used_cpu_millis,
        quota_mem_mib: quotas.memory_hard_bytes.map(bytes_to_mib),
        used_mem_mib,
        slots_total,
        slots_used,
    };

    // Identify Sandboxes backed by a SandboxClaim so they are not double-counted
    // alongside the claim itself, while preserving their pod/node placement.
    let claim_backed_sandboxes: BTreeSet<&str> = snapshot
        .worker_claims
        .iter()
        .filter_map(|c| c.sandbox_name.as_deref())
        .chain(
            snapshot
                .sandboxes
                .iter()
                .filter(|sb| sb.owner_claim.is_some())
                .map(|sb| sb.name.as_str()),
        )
        .collect();

    let mut sandbox_placement: BTreeMap<&str, (Option<&str>, Option<&str>)> = BTreeMap::new();
    let mut sandboxes = Vec::new();
    for sb in &snapshot.sandboxes {
        if !sb.is_active()
            || sb.deleting
            || sb.operating_mode.as_deref() == Some("Suspended")
            || sb.container_state.as_deref() == Some("terminated")
        {
            continue;
        }
        sandbox_placement.insert(
            sb.name.as_str(),
            (sb.pod_name.as_deref(), sb.node_name.as_deref()),
        );
        if claim_backed_sandboxes.contains(sb.name.as_str()) {
            continue;
        }
        sandboxes.push(ObservedClusterSandbox {
            name: sb.name.clone(),
            created_at_ns: parse_ns(sb.created_at.as_deref()),
            pod_name: sb.pod_name.clone(),
            node_name: sb.node_name.clone(),
            pod_phase: sb.pod_phase.clone(),
            container_state: sb.container_state.clone(),
            waiting_reason: sb.waiting_reason.clone(),
            cpu_millicores: sb.cpu_millicores.map(to_i64),
            mem_mib: sb.memory_bytes.map(bytes_to_mib),
        });
    }

    let mut worker_claims = Vec::new();
    for claim in &snapshot.worker_claims {
        // Skip Order Up's own verifier/managed claims (tracked directly by sandbox_receipts)
        // so periodic polls never race with intent/claimed/release writes.
        if claim.deleting || claim.order_up_managed {
            continue;
        }
        let (pod_name, node_name) = claim
            .sandbox_name
            .as_deref()
            .and_then(|name| sandbox_placement.get(name).copied())
            .unwrap_or((None, None));
        worker_claims.push(ObservedClusterClaim {
            uid: claim.uid.clone(),
            name: claim.name.clone(),
            pool: claim.pool.clone(),
            pod_name: pod_name.map(ToOwned::to_owned),
            node_name: node_name.map(ToOwned::to_owned),
            ready: claim.ready.clone(),
            reason: claim.reason.clone(),
            created_at_ns: parse_ns(claim.created_at.as_deref()),
        });
    }

    ClusterObservation {
        namespace: snapshot.namespace.clone(),
        repo: cluster_repo_scope(&snapshot.namespace),
        capacity,
        sandboxes,
        worker_claims,
    }
}

/// Record one [`ClusterSnapshot`] into SQLite. Never returns an error: failures
/// are logged at `warn` so telemetry issues cannot stall controller ticks.
pub(crate) async fn record_snapshot(
    db: &OrderUpWriteDb,
    snapshot: &ClusterSnapshot,
) -> Option<ClusterObservationAck> {
    let obs = observation_from_snapshot(snapshot);
    match tokio::time::timeout(RECORD_TIMEOUT, db.record_cluster_observation(obs)).await {
        Ok(Ok(ack)) => Some(ack),
        Ok(Err(error)) => {
            tracing::warn!(
                namespace = %snapshot.namespace,
                %error,
                "failed to persist periodic cluster observation"
            );
            None
        }
        Err(_) => {
            tracing::warn!(
                namespace = %snapshot.namespace,
                timeout_secs = RECORD_TIMEOUT.as_secs(),
                "timed out persisting periodic cluster observation"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::cluster::{
        ClusterQuotaSummary, NamespacePodMetrics, SandboxSummary, WorkerClaimSummary,
    };

    #[test]
    fn observation_prefers_live_pod_metrics_dedups_claim_sandboxes_and_skips_managed_claims() {
        let mut snap = ClusterSnapshot {
            namespace: "agent-ns-dev".into(),
            collected_at: "2026-12-17T12:00:00Z".into(),
            quotas: ClusterQuotaSummary {
                pods_used: 3,
                pods_hard: Some(25),
                cpu_used_millicores: Some(4000),
                cpu_hard_millicores: Some(30000),
                memory_used_bytes: Some(18 * 1024 * 1024 * 1024),
                memory_hard_bytes: Some(130 * 1024 * 1024 * 1024),
                ..Default::default()
            },
            sandboxes: vec![
                SandboxSummary {
                    name: "sb-primary-1".into(),
                    session_id: Some("sess-1".into()),
                    channel_id: None,
                    thread_root: None,
                    agent_pubkey: None,
                    operating_mode: Some("Running".into()),
                    lifecycle: Some("running".into()),
                    ended_reason: None,
                    checkpoint: None,
                    checkpoint_source: None,
                    pod_name: Some("sb-primary-1-pod".into()),
                    pod_phase: Some("Running".into()),
                    container_state: Some("running".into()),
                    waiting_reason: None,
                    node_name: Some("ip-10-0-1-10".into()),
                    owner_claim: None,
                    cpu_millicores: Some(450),
                    memory_bytes: Some(2048 * 1024 * 1024),
                    created_at: Some("2026-12-17T11:50:00Z".into()),
                    deleting: false,
                },
                SandboxSummary {
                    name: "sb-worker-abc".into(),
                    session_id: None,
                    channel_id: None,
                    thread_root: None,
                    agent_pubkey: None,
                    operating_mode: Some("Running".into()),
                    lifecycle: Some("running".into()),
                    ended_reason: None,
                    checkpoint: None,
                    checkpoint_source: None,
                    pod_name: Some("sb-worker-abc-pod".into()),
                    pod_phase: Some("Running".into()),
                    container_state: Some("running".into()),
                    waiting_reason: None,
                    node_name: Some("ip-10-0-1-20".into()),
                    owner_claim: Some("worker-abc".into()),
                    cpu_millicores: Some(300),
                    memory_bytes: Some(1024 * 1024 * 1024),
                    created_at: Some("2026-12-17T11:55:00Z".into()),
                    deleting: false,
                },
                SandboxSummary {
                    name: "sb-ended".into(),
                    session_id: None,
                    channel_id: None,
                    thread_root: None,
                    agent_pubkey: None,
                    operating_mode: Some("Suspended".into()),
                    lifecycle: Some("ended".into()),
                    ended_reason: Some("completed".into()),
                    checkpoint: None,
                    checkpoint_source: None,
                    pod_name: None,
                    pod_phase: None,
                    container_state: None,
                    waiting_reason: None,
                    node_name: None,
                    owner_claim: None,
                    cpu_millicores: None,
                    memory_bytes: None,
                    created_at: None,
                    deleting: false,
                },
            ],
            worker_claims: vec![
                WorkerClaimSummary {
                    uid: Some("claim-uid-1".into()),
                    name: "worker-abc".into(),
                    task: Some("abc".into()),
                    pool: Some("agent-worker".into()),
                    sandbox_name: Some("sb-worker-abc".into()),
                    ready: Some("True".into()),
                    reason: None,
                    shutdown_time: None,
                    created_at: Some("2026-12-17T11:55:00Z".into()),
                    order_up_managed: false,
                    deleting: false,
                },
                WorkerClaimSummary {
                    uid: Some("claim-uid-managed".into()),
                    name: "worker-verifier-1".into(),
                    task: Some("verifier-1".into()),
                    pool: Some("order-up-verifier".into()),
                    sandbox_name: None,
                    ready: Some("True".into()),
                    reason: None,
                    shutdown_time: None,
                    created_at: Some("2026-12-17T11:56:00Z".into()),
                    order_up_managed: true,
                    deleting: false,
                },
            ],
            pod_metrics: None,
            ..Default::default()
        };

        // Without metrics.k8s.io -> falls back to ResourceQuota requests.
        let obs = observation_from_snapshot(&snap);
        assert_eq!(obs.repo, "cluster/agent-ns-dev");
        assert_eq!(obs.capacity.slots_used, Some(3));
        assert_eq!(obs.capacity.slots_total, Some(25));
        assert_eq!(obs.capacity.used_cpu_millis, Some(4000));
        assert_eq!(obs.capacity.quota_cpu_millis, Some(30000));
        assert_eq!(obs.capacity.used_mem_mib, Some(18 * 1024));
        assert_eq!(obs.capacity.quota_mem_mib, Some(130 * 1024));
        // Only the primary Sandbox is in obs.sandboxes (sb-worker-abc is claim-backed).
        assert_eq!(obs.sandboxes.len(), 1);
        assert_eq!(obs.sandboxes[0].name, "sb-primary-1");
        assert_eq!(obs.sandboxes[0].node_name.as_deref(), Some("ip-10-0-1-10"));
        // Only the unmanaged claim is in obs.worker_claims, inheriting its backing Sandbox's node.
        assert_eq!(obs.worker_claims.len(), 1);
        assert_eq!(obs.worker_claims[0].name, "worker-abc");
        assert_eq!(
            obs.worker_claims[0].pod_name.as_deref(),
            Some("sb-worker-abc-pod")
        );
        assert_eq!(
            obs.worker_claims[0].node_name.as_deref(),
            Some("ip-10-0-1-20")
        );

        // A terminating pod can still be Running while its sandbox is suspended.
        let mut suspended = snap.clone();
        suspended.sandboxes[0].operating_mode = Some("Suspended".into());
        assert!(observation_from_snapshot(&suspended).sandboxes.is_empty());
        let mut ended = snap.clone();
        ended.sandboxes[0].container_state = Some("terminated".into());
        assert!(observation_from_snapshot(&ended).sandboxes.is_empty());

        // Empty pod_metrics while pods_used > 0 still falls back to quota requests.
        snap.pod_metrics = Some(NamespacePodMetrics {
            pods_measured: 0,
            cpu_used_millicores: 0,
            memory_used_bytes: 0,
        });
        let obs_empty_metrics = observation_from_snapshot(&snap);
        assert_eq!(obs_empty_metrics.capacity.used_cpu_millis, Some(4000));

        // Measured pod_metrics -> prefers actual live CPU/memory usage.
        snap.pod_metrics = Some(NamespacePodMetrics {
            pods_measured: 2,
            cpu_used_millicores: 925,
            memory_used_bytes: 3072 * 1024 * 1024,
        });
        let obs_live = observation_from_snapshot(&snap);
        assert_eq!(obs_live.capacity.used_cpu_millis, Some(925));
        assert_eq!(obs_live.capacity.used_mem_mib, Some(3072));
        assert_eq!(obs_live.capacity.quota_cpu_millis, Some(30000));
        assert_eq!(obs_live.capacity.quota_mem_mib, Some(130 * 1024));
    }
}
