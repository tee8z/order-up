//! Controller-produced `observer = 'controller'` events for Kubernetes
//! namespace capacity and active Sandboxes / SandboxClaims (Phase 1 cluster metrics).
//!
//! Remote Builder (`order_up_db::builder::snapshot`) and Health
//! (`order_up_db::health::report`) read exclusively from persisted SQLite tables
//! (`capacity_samples`, `execution_intervals`, `worker_claims`) so UI requests
//! never stall on Kubernetes API calls. This module bridges periodic
//! `ClusterSnapshot` observations into those exact tables through the shared
//! allowlist, redaction and projection pipeline, with bucketed idempotent
//! `source_event_id`s and bounded retention.
//!
//! Nothing here reads or writes `verification_receipts` or `land_queue`.

use std::collections::BTreeSet;

use serde::Serialize;
use serde_json::{json, Value};
use sqlx::{Row, SqliteConnection};

use super::{db_err, decode_event, sha256_hex, AuthorizedBatch, ControllerEvent, SCHEMA_VERSION};

/// `execution_intervals.provider` marking live cluster Sandboxes/claims observed
/// from Kubernetes namespace state.
pub const CLUSTER_PROVIDER: &str = "kubernetes";

/// Bucket interval for `capacity_samples` point events (30 seconds).
const CAPACITY_BUCKET_NS: i64 = 30_000_000_000;

/// Heartbeats are bucketed so long-running Sandboxes stay fresh inside the
/// 5-minute Builder staleness window without writing a row on every poll.
const HEARTBEAT_BUCKET_NS: i64 = 120_000_000_000;

/// Retention window for periodic `k8s1-cap-*` capacity samples (7 days).
const CAPACITY_RETENTION_NS: i64 = 7 * 24 * 3_600 * 1_000_000_000;

/// Upper bound on active Sandboxes or claims persisted per poll.
const MAX_OBSERVED_WORKERS: usize = 128;

/// Namespace capacity metrics extracted from one `ClusterSnapshot`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterCapacityObservation {
    pub quota_cpu_millis: Option<i64>,
    pub used_cpu_millis: Option<i64>,
    pub quota_mem_mib: Option<i64>,
    pub used_mem_mib: Option<i64>,
    pub slots_total: Option<i64>,
    pub slots_used: Option<i64>,
}

/// One active primary Sandbox observed in the developer's Kubernetes namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedClusterSandbox {
    pub name: String,
    pub created_at_ns: Option<i64>,
    pub pod_name: Option<String>,
    pub node_name: Option<String>,
    pub pod_phase: Option<String>,
    pub container_state: Option<String>,
    pub waiting_reason: Option<String>,
    pub cpu_millicores: Option<i64>,
    pub mem_mib: Option<i64>,
}

/// One active headless worker `SandboxClaim` observed in the namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedClusterClaim {
    pub uid: Option<String>,
    pub name: String,
    pub pool: Option<String>,
    pub pod_name: Option<String>,
    pub node_name: Option<String>,
    pub ready: Option<String>,
    pub reason: Option<String>,
    pub created_at_ns: Option<i64>,
}

/// Complete point-in-time cluster observation ready for durable SQLite projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterObservation {
    pub namespace: String,
    pub repo: String,
    pub capacity: ClusterCapacityObservation,
    pub sandboxes: Vec<ObservedClusterSandbox>,
    pub worker_claims: Vec<ObservedClusterClaim>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct ClusterObservationAck {
    pub recorded: usize,
    pub already_recorded: usize,
    pub closed: usize,
    pub pruned_capacity: usize,
}

fn digest(base: &str) -> String {
    sha256_hex(base.as_bytes())[..40].to_owned()
}

pub fn sandbox_interval_id(namespace: &str, name: &str, created_at_ns: Option<i64>) -> String {
    format!(
        "k8s-sb-{}",
        digest(&format!(
            "k8s-sb\n{namespace}\n{name}\n{}",
            created_at_ns.unwrap_or(0)
        ))
    )
}

pub fn claim_interval_id(namespace: &str, claim: &ObservedClusterClaim) -> String {
    let key = claim
        .uid
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(&claim.name);
    format!(
        "k8s-claim-{}",
        digest(&format!(
            "k8s-claim\n{namespace}\n{key}\n{}",
            claim.created_at_ns.unwrap_or(0)
        ))
    )
}

async fn stored(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
    repo: &str,
    source_event_id: &str,
) -> sqlx::Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM controller_events
         WHERE kitchen_id = ? AND repo = ? AND COALESCE(run_id, '') = ''
           AND observer = 'controller' AND source_event_id = ?)",
    )
    .bind(kitchen_id)
    .bind(repo)
    .bind(source_event_id)
    .fetch_one(conn)
    .await
}

struct EventEmitter<'a> {
    events: Vec<ControllerEvent>,
    kitchen_id: &'a str,
}

impl<'a> EventEmitter<'a> {
    fn new(kitchen_id: &'a str) -> Self {
        Self {
            events: Vec::new(),
            kitchen_id,
        }
    }

    fn push(
        &mut self,
        repo: &str,
        kind: &str,
        source_event_id: String,
        interval_id: Option<String>,
        source_time_ns: i64,
        payload: Value,
    ) -> Result<(), order_up_core::OrderUpError> {
        let raw = json!({
            "schema_version": SCHEMA_VERSION,
            "observer": "controller",
            "kind": kind,
            "source_event_id": source_event_id,
            "interval_id": interval_id,
            "kitchen_id": self.kitchen_id,
            "repo": repo,
            "source_time_ns": source_time_ns.max(1),
            "payload": payload,
        });
        let decoded = decode_event(raw).map_err(|e| {
            order_up_core::OrderUpError::Database(format!(
                "invalid controller cluster observation event: {e}"
            ))
        })?;
        self.events.push(decoded);
        Ok(())
    }
}

/// Record namespace capacity metrics and active Sandboxes / SandboxClaims into
/// `controller_events`, `capacity_samples`, `execution_intervals`, and `worker_claims`.
///
/// Idempotent within each 30s capacity bucket and 120s heartbeat bucket (or immediately
/// on pod placement/state change). Safe to call from every periodic controller tick.
pub(crate) async fn record(
    conn: &mut SqliteConnection,
    obs: &ClusterObservation,
    now_ns: i64,
) -> Result<ClusterObservationAck, order_up_core::OrderUpError> {
    let mut ack = ClusterObservationAck::default();
    // Databases that predate kitchen identity record nothing.
    let kitchen_id: Option<String> =
        sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id = 1")
            .fetch_optional(&mut *conn)
            .await
            .ok()
            .flatten();
    let Some(kitchen_id) = kitchen_id else {
        return Ok(ack);
    };

    let now_ns = now_ns.max(1);
    let repo = if obs.repo.trim().is_empty() {
        obs.namespace.trim()
    } else {
        obs.repo.trim()
    };
    if repo.is_empty() {
        return Ok(ack);
    }

    let mut emitter = EventEmitter::new(&kitchen_id);

    // 1. Capacity point sample (scope = "kitchen" so Health and Builder both pick it up).
    let cap_bucket = now_ns / CAPACITY_BUCKET_NS;
    let cap_source_id = format!("k8s1-cap-{cap_bucket}");
    if stored(conn, &kitchen_id, repo, &cap_source_id)
        .await
        .map_err(db_err)?
    {
        ack.already_recorded += 1;
    } else {
        let mut cap_obj = serde_json::Map::new();
        cap_obj.insert("scope".to_owned(), json!("kitchen"));
        if let Some(v) = obs.capacity.quota_cpu_millis.filter(|v| *v >= 0) {
            cap_obj.insert("quota_cpu_millis".to_owned(), json!(v));
        }
        if let Some(v) = obs.capacity.used_cpu_millis.filter(|v| *v >= 0) {
            cap_obj.insert("used_cpu_millis".to_owned(), json!(v));
        }
        if let Some(v) = obs.capacity.quota_mem_mib.filter(|v| *v >= 0) {
            cap_obj.insert("quota_mem_mib".to_owned(), json!(v));
        }
        if let Some(v) = obs.capacity.used_mem_mib.filter(|v| *v >= 0) {
            cap_obj.insert("used_mem_mib".to_owned(), json!(v));
        }
        if let Some(v) = obs.capacity.slots_total.filter(|v| *v >= 0) {
            cap_obj.insert("slots_total".to_owned(), json!(v));
        }
        if let Some(v) = obs.capacity.slots_used.filter(|v| *v >= 0) {
            cap_obj.insert("slots_used".to_owned(), json!(v));
        }
        emitter.push(
            repo,
            "point",
            cap_source_id,
            None,
            now_ns,
            json!({
                "runtime": "remote",
                "provider": CLUSTER_PROVIDER,
                "capacity": Value::Object(cap_obj),
            }),
        )?;
    }

    // 2. Active primary Sandboxes.
    let hb_bucket = now_ns / HEARTBEAT_BUCKET_NS;
    let mut active_ids: BTreeSet<String> = BTreeSet::new();

    for sb in obs.sandboxes.iter().take(MAX_OBSERVED_WORKERS) {
        if sb.name.trim().is_empty() {
            continue;
        }
        let interval_id = sandbox_interval_id(&obs.namespace, &sb.name, sb.created_at_ns);
        active_ids.insert(interval_id.clone());

        let is_provisioning = sb.pod_phase.as_deref() == Some("Pending")
            || sb.container_state.as_deref() == Some("waiting")
            || sb.container_state.is_none();
        let interval_kind = if is_provisioning {
            "provision"
        } else {
            "coding"
        };
        let status = if is_provisioning && sb.waiting_reason.as_deref() == Some("Unschedulable") {
            "queued"
        } else {
            "active"
        };
        let mut payload = json!({
            "runtime": "remote",
            "provider": CLUSTER_PROVIDER,
            "role": "agent",
            "interval_kind": interval_kind,
            "status": status,
        });
        if let Some(pod) = sb.pod_name.as_deref().filter(|s| !s.is_empty()) {
            payload["worker"] = json!(pod);
        }
        if let Some(node) = sb.node_name.as_deref().filter(|s| !s.is_empty()) {
            payload["node_name"] = json!(node);
        }
        if let Some(reason) = sb.waiting_reason.as_deref().filter(|s| !s.is_empty()) {
            payload["queue_reason"] = json!(reason);
        }
        if let Some(cpu) = sb.cpu_millicores.filter(|v| *v >= 0) {
            payload["measured_cpu_millis"] = json!(cpu);
        }
        if let Some(mem) = sb.mem_mib.filter(|v| *v >= 0) {
            payload["measured_mem_mib"] = json!(mem);
        }

        let start_id = format!("k8s1-{interval_id}-start");
        let started_at = sb
            .created_at_ns
            .map(|t| t.clamp(1, now_ns))
            .unwrap_or(now_ns);
        if !stored(conn, &kitchen_id, repo, &start_id)
            .await
            .map_err(db_err)?
        {
            emitter.push(
                repo,
                "start",
                start_id,
                Some(interval_id.clone()),
                started_at,
                payload.clone(),
            )?;
        } else {
            ack.already_recorded += 1;
        }

        let state_fp = &digest(&format!(
            "{}|{}|{}|{}|{}",
            sb.pod_name.as_deref().unwrap_or(""),
            sb.node_name.as_deref().unwrap_or(""),
            interval_kind,
            status,
            sb.waiting_reason.as_deref().unwrap_or(""),
        ))[..12];
        let hb_id = format!("k8s1-{interval_id}-hb-{hb_bucket}-{state_fp}");
        if !stored(conn, &kitchen_id, repo, &hb_id)
            .await
            .map_err(db_err)?
        {
            emitter.push(repo, "heartbeat", hb_id, Some(interval_id), now_ns, payload)?;
        } else {
            ack.already_recorded += 1;
        }
    }

    // 3. Active headless worker SandboxClaims (skip claims already managed by sandbox_receipts).
    for claim in obs.worker_claims.iter().take(MAX_OBSERVED_WORKERS) {
        if claim.name.trim().is_empty() {
            continue;
        }
        if let Some(uid) = claim.uid.as_deref().filter(|s| !s.is_empty()) {
            let managed_externally: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM execution_intervals
                 WHERE kitchen_id = ?1 AND claim_uid = ?2
                   AND interval_id NOT GLOB 'k8s-claim-*')",
            )
            .bind(&kitchen_id)
            .bind(uid)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
            if managed_externally {
                continue;
            }
        }
        let interval_id = claim_interval_id(&obs.namespace, claim);
        active_ids.insert(interval_id.clone());

        let ready = claim.ready.as_deref() == Some("True");
        let interval_kind = if ready { "verify" } else { "provision" };
        let role = claim
            .pool
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("worker");
        let mut payload = json!({
            "runtime": "remote",
            "provider": CLUSTER_PROVIDER,
            "role": role,
            "interval_kind": interval_kind,
            "status": "active",
            "claim_name": claim.name,
        });
        if let Some(uid) = claim.uid.as_deref().filter(|s| !s.is_empty()) {
            payload["claim_uid"] = json!(uid);
        }
        if let Some(pod) = claim.pod_name.as_deref().filter(|s| !s.is_empty()) {
            payload["worker"] = json!(pod);
        }
        if let Some(node) = claim.node_name.as_deref().filter(|s| !s.is_empty()) {
            payload["node_name"] = json!(node);
        }
        if !ready {
            if let Some(reason) = claim.reason.as_deref().filter(|s| !s.is_empty()) {
                payload["queue_reason"] = json!(reason);
            }
        }

        let start_id = format!("k8s1-{interval_id}-start");
        let started_at = claim
            .created_at_ns
            .map(|t| t.clamp(1, now_ns))
            .unwrap_or(now_ns);
        if !stored(conn, &kitchen_id, repo, &start_id)
            .await
            .map_err(db_err)?
        {
            emitter.push(
                repo,
                "start",
                start_id,
                Some(interval_id.clone()),
                started_at,
                payload.clone(),
            )?;
        } else {
            ack.already_recorded += 1;
        }

        let state_fp = &digest(&format!(
            "{}|{}|{}|{}",
            claim.pod_name.as_deref().unwrap_or(""),
            claim.node_name.as_deref().unwrap_or(""),
            interval_kind,
            claim.reason.as_deref().unwrap_or(""),
        ))[..12];
        let hb_id = format!("k8s1-{interval_id}-hb-{hb_bucket}-{state_fp}");
        if !stored(conn, &kitchen_id, repo, &hb_id)
            .await
            .map_err(db_err)?
        {
            emitter.push(repo, "heartbeat", hb_id, Some(interval_id), now_ns, payload)?;
        } else {
            ack.already_recorded += 1;
        }
    }

    // 4. Close any previously observed cluster intervals that are no longer active.
    // Skip closing if either input exceeded MAX_OBSERVED_WORKERS so truncated polls
    // never prematurely end still-running sandboxes or claims.
    let truncated = obs.sandboxes.len() > MAX_OBSERVED_WORKERS
        || obs.worker_claims.len() > MAX_OBSERVED_WORKERS;
    if !truncated {
        let open_rows = sqlx::query(
            "SELECT interval_id, repo, claim_uid, claim_name FROM execution_intervals
             WHERE kitchen_id = ?1 AND finished_at_ns IS NULL
               AND (interval_id GLOB 'k8s-sb-*' OR interval_id GLOB 'k8s-claim-*')",
        )
        .bind(&kitchen_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        for row in open_rows {
            let interval_id: String = row.try_get("interval_id").map_err(db_err)?;
            if active_ids.contains(&interval_id) {
                continue;
            }
            let open_repo: String = row.try_get("repo").map_err(db_err)?;
            let claim_uid: Option<String> = row.try_get("claim_uid").map_err(db_err)?;
            let claim_name: Option<String> = row.try_get("claim_name").map_err(db_err)?;
            let end_id = format!("k8s1-{interval_id}-end");
            if stored(conn, &kitchen_id, &open_repo, &end_id)
                .await
                .map_err(db_err)?
            {
                ack.already_recorded += 1;
                continue;
            }
            let mut payload = json!({
                "runtime": "remote",
                "provider": CLUSTER_PROVIDER,
                "end_reason": "ended",
            });
            // Never release a shared worker_claims row if a controller-managed
            // verifier/run interval owns this claim_uid.
            if let Some(uid) = claim_uid.as_deref().filter(|s| !s.is_empty()) {
                let owned_externally: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM execution_intervals
                     WHERE kitchen_id = ?1 AND claim_uid = ?2
                       AND interval_id NOT GLOB 'k8s-claim-*')",
                )
                .bind(&kitchen_id)
                .bind(uid)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
                if !owned_externally {
                    payload["claim_uid"] = json!(uid);
                    if let Some(name) = claim_name.as_deref().filter(|s| !s.is_empty()) {
                        payload["claim_name"] = json!(name);
                    }
                }
            }
            emitter.push(
                &open_repo,
                "end",
                end_id,
                Some(interval_id),
                now_ns,
                payload,
            )?;
            ack.closed += 1;
        }
    }

    if !emitter.events.is_empty() {
        let batch_ack = AuthorizedBatch::collected(kitchen_id.clone(), emitter.events)?
            .ingest(conn, now_ns)
            .await?;
        ack.recorded = batch_ack.accepted;
        ack.already_recorded += batch_ack.duplicates;
    }

    // 5. Bound periodic capacity_samples and cluster heartbeat growth to the
    // retention window using B-tree index-friendly range bounds on
    // `(observer, source_event_id)` (`'-'` = 0x2D, `'.'` = 0x2E).
    let cutoff = now_ns.saturating_sub(CAPACITY_RETENTION_NS);
    let pruned = sqlx::query(
        "DELETE FROM capacity_samples
         WHERE kitchen_id = ?1 AND observed_at_ns < ?2
           AND event_id IN (
               SELECT event_id FROM controller_events
               WHERE observer = 'controller'
                 AND source_event_id >= 'k8s1-cap-' AND source_event_id < 'k8s1-cap.'
                 AND kitchen_id = ?1
           )",
    )
    .bind(&kitchen_id)
    .bind(cutoff)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    ack.pruned_capacity = pruned.rows_affected() as usize;
    if ack.pruned_capacity > 0 {
        sqlx::query(
            "DELETE FROM controller_events
             WHERE observer = 'controller'
               AND source_event_id >= 'k8s1-cap-' AND source_event_id < 'k8s1-cap.'
               AND kitchen_id = ?1
               AND source_time_ns < ?2",
        )
        .bind(&kitchen_id)
        .bind(cutoff)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }
    // Prune old periodic cluster heartbeat events (keep start/end and recent heartbeats).
    sqlx::query(
        "DELETE FROM controller_events
         WHERE observer = 'controller'
           AND source_event_id >= 'k8s1-k8s-' AND source_event_id < 'k8s1-k8s.'
           AND kitchen_id = ?1
           AND kind = 'heartbeat'
           AND source_time_ns < ?2",
    )
    .bind(&kitchen_id)
    .bind(cutoff)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(ack)
}
