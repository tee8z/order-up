//! Periodic Kubernetes cluster metrics persistence (Phase 1):
//! capacity_samples projection, Node -> Pod placement updates, idempotent
//! re-polls, closing ended Sandboxes, skipping externally managed claims,
//! 7-day retention pruning, and fresh remote Builder + Health projections.

use order_up_core::builder::{Activity, Coverage};
use order_up_db::controller_events::ObserverScope;
use order_up_db::controller_events::{
    ClusterCapacityObservation, ClusterObservation, ObservedClusterClaim, ObservedClusterSandbox,
};
use order_up_db::OrderUpWriteDb;
use sqlx::SqlitePool;
use tempfile::TempDir;
use time::macros::datetime;
use time::{Duration, OffsetDateTime};

const REPO: &str = "acme/widgets";
const NS: &str = "agent-ns-dev";

fn ns(at: OffsetDateTime) -> i64 {
    at.unix_timestamp_nanos() as i64
}

fn t0() -> OffsetDateTime {
    datetime!(2026-12-17 12:00:00 UTC)
}

async fn open(dir: &TempDir) -> (OrderUpWriteDb, sole_writer::Writer) {
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("o.sqlite3"), 32, None)
        .await
        .unwrap();
    db.mutations().clock().pin(Some(t0()));
    (db, writer)
}

fn at(db: &OrderUpWriteDb, when: OffsetDateTime) {
    db.mutations().clock().pin(Some(when));
}

async fn count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
        .fetch_one(pool)
        .await
        .unwrap()
}

fn sample_capacity(slots_used: i64, used_cpu: i64, used_mem: i64) -> ClusterCapacityObservation {
    ClusterCapacityObservation {
        quota_cpu_millis: Some(30_000),
        used_cpu_millis: Some(used_cpu),
        quota_mem_mib: Some(130 * 1024),
        used_mem_mib: Some(used_mem),
        slots_total: Some(25),
        slots_used: Some(slots_used),
    }
}

#[tokio::test]
async fn cluster_observation_populates_remote_builder_and_health_and_closes_ended_sandboxes() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = tokio::spawn(writer.run(cancel.clone()));
    let readers = db.read_handle().readers().clone();

    // 1. First poll: one Pending sandbox (unscheduled) + one Running sandbox on node-a.
    let created = ns(t0() - Duration::minutes(5));
    let obs1 = ClusterObservation {
        namespace: NS.into(),
        repo: REPO.into(),
        capacity: sample_capacity(2, 1250, 4096),
        sandboxes: vec![
            ObservedClusterSandbox {
                name: "sb-pending".into(),
                created_at_ns: Some(created),
                pod_name: Some("sb-pending-pod".into()),
                node_name: None,
                pod_phase: Some("Pending".into()),
                container_state: Some("waiting".into()),
                waiting_reason: Some("Unschedulable".into()),
                cpu_millicores: None,
                mem_mib: None,
            },
            ObservedClusterSandbox {
                name: "sb-running".into(),
                created_at_ns: Some(created),
                pod_name: Some("sb-running-pod".into()),
                node_name: Some("ip-10-0-1-42".into()),
                pod_phase: Some("Running".into()),
                container_state: Some("running".into()),
                waiting_reason: None,
                cpu_millicores: Some(850),
                mem_mib: Some(2048),
            },
        ],
        worker_claims: vec![],
    };
    let ack1 = db.record_cluster_observation(obs1.clone()).await.unwrap();
    assert!(ack1.recorded >= 3);
    assert_eq!(ack1.closed, 0);

    // Repeating within the same 30s bucket is strictly idempotent.
    let ack_dup = db.record_cluster_observation(obs1).await.unwrap();
    assert_eq!(ack_dup.recorded, 0);
    assert!(ack_dup.already_recorded >= 3);

    // Remote Builder sees fresh capacity + 2 workers (1 queued/unscheduled, 1 running on ip-10-0-1-42).
    let (board, _) = order_up_db::builder::snapshot(&readers, ns(t0()), 0)
        .await
        .unwrap();
    assert_eq!(board.coverage, Coverage::Fresh);
    assert_eq!(board.capacity.coverage, Coverage::Fresh);
    assert_eq!(board.capacity.scope.as_deref(), Some("kitchen"));
    assert_eq!(board.capacity.slots_used, Some(2));
    assert_eq!(board.capacity.slots_total, Some(25));
    assert_eq!(board.capacity.used_cpu_millis, Some(1250));
    assert_eq!(board.capacity.quota_cpu_millis, Some(30_000));
    assert_eq!(board.capacity.used_mem_mib, Some(4096));
    assert_eq!(board.total, 2);
    assert_eq!(board.activity, Activity::Managed);
    assert!(board
        .workers
        .iter()
        .any(|w| w.pod.as_deref() == Some("sb-running-pod")
            && w.node_name.as_deref() == Some("ip-10-0-1-42")));

    assert_eq!(board.coding, 1);
    let (stale, _) = order_up_db::builder::snapshot(&readers, ns(t0() + Duration::minutes(6)), 0)
        .await
        .unwrap();
    assert_eq!(stale.coverage, Coverage::Stale);
    assert_eq!(stale.activity, Activity::Idle);
    assert_eq!(
        (
            stale.running,
            stale.coding,
            stale.queued,
            stale.provisioning
        ),
        (0, 0, 0, 0)
    );
    assert_eq!(stale.workers.len(), 2);
    assert!(stale.workers.iter().all(|w| w.stale));

    // Remote Health sees fresh capacity_samples and computes utilization WITHOUT
    // inflating delivery/attempt counts from provider = 'kubernetes' intervals.
    let health = order_up_db::health::report(&readers, ns(t0()), 1)
        .await
        .unwrap();
    assert_eq!(health.coverage, Coverage::Fresh);
    assert_eq!(health.attempts, 0);
    assert_eq!(health.unique_deliveries, 0);
    let util = health.utilization.expect("utilization should be populated");
    assert_eq!(util.capacity_coverage, Coverage::Fresh);
    assert_eq!(util.slots_total, 25);

    // 2. 45s later: sb-pending transitions to Running on ip-10-0-1-99 with a new pod;
    // sb-running ends/disappears.
    let t1 = t0() + Duration::seconds(45);
    at(&db, t1);
    let obs2 = ClusterObservation {
        namespace: NS.into(),
        repo: REPO.into(),
        capacity: sample_capacity(1, 600, 1536),
        sandboxes: vec![ObservedClusterSandbox {
            name: "sb-pending".into(),
            created_at_ns: Some(created),
            pod_name: Some("sb-pending-pod-2".into()),
            node_name: Some("ip-10-0-1-99".into()),
            pod_phase: Some("Running".into()),
            container_state: Some("running".into()),
            waiting_reason: None,
            cpu_millicores: Some(600),
            mem_mib: Some(1536),
        }],
        worker_claims: vec![],
    };
    let ack2 = db.record_cluster_observation(obs2).await.unwrap();
    assert_eq!(ack2.closed, 1);

    let (board2, completed2) = order_up_db::builder::snapshot(&readers, ns(t1), 0)
        .await
        .unwrap();
    assert!(
        completed2.is_empty(),
        "synthetic cluster intervals must not pollute recent completions"
    );
    assert_eq!(board2.total, 1);
    assert_eq!(board2.capacity.slots_used, Some(1));
    assert_eq!(board2.capacity.used_cpu_millis, Some(600));
    assert_eq!(board2.workers.len(), 1);
    assert_eq!(board2.workers[0].pod.as_deref(), Some("sb-pending-pod-2"));
    assert_eq!(board2.workers[0].node_name.as_deref(), Some("ip-10-0-1-99"));
    assert_eq!(board2.workers[0].state, "running");
    assert_eq!(board2.workers[0].reason, None);

    // Even after closing sb-running, Health still counts 0 synthetic delivery attempts.
    let health2 = order_up_db::health::report(&readers, ns(t1), 1)
        .await
        .unwrap();
    assert_eq!(health2.attempts, 0);
    assert_eq!(health2.unique_deliveries, 0);

    // 3. 8 days later: old capacity samples AND old cluster heartbeats are pruned automatically.
    let t_old_prune = t0() + Duration::days(8);
    at(&db, t_old_prune);
    let obs3 = ClusterObservation {
        namespace: NS.into(),
        repo: REPO.into(),
        capacity: sample_capacity(0, 0, 0),
        sandboxes: vec![],
        worker_claims: vec![],
    };
    let ack3 = db.record_cluster_observation(obs3).await.unwrap();
    assert_eq!(ack3.pruned_capacity, 2);
    let (idle, _) =
        order_up_db::builder::snapshot(&readers, ns(t_old_prune + Duration::minutes(7)), 0)
            .await
            .unwrap();
    assert_eq!(idle.coverage, Coverage::Stale);
    at(&db, t_old_prune + Duration::minutes(8));
    db.record_cluster_observation(ClusterObservation {
        namespace: NS.into(),
        repo: REPO.into(),
        capacity: sample_capacity(0, 0, 0),
        sandboxes: vec![],
        worker_claims: vec![],
    })
    .await
    .unwrap();
    let (idle, _) =
        order_up_db::builder::snapshot(&readers, ns(t_old_prune + Duration::minutes(8)), 0)
            .await
            .unwrap();
    assert_eq!(idle.coverage, Coverage::Fresh);
    assert_eq!(idle.total, 0);
    assert_eq!(idle.activity, Activity::Idle);
    assert_eq!(
        count(&readers, "SELECT COUNT(*) FROM capacity_samples").await,
        2
    );
    assert_eq!(
        count(
            &readers,
            "SELECT COUNT(*) FROM controller_events WHERE observer = 'controller' AND kind = 'heartbeat'"
        )
        .await,
        0
    );

    cancel.cancel();
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn cluster_observation_records_unmanaged_worker_claims_and_skips_externally_managed_ones() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = open(&dir).await;
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = tokio::spawn(writer.run(cancel.clone()));
    let readers = db.read_handle().readers().clone();

    // Seed an externally managed claim (as sandbox_receipts would) with claim_uid = "uid-managed".
    let kid = order_up_db::controller_events::kitchen_id(&readers)
        .await
        .unwrap()
        .unwrap();
    let managed_event = order_up_db::controller_events::decode_batch(
        serde_json::json!({
            "events": [{
                "schema_version": 1,
                "observer": "verifier",
                "kind": "start",
                "source_event_id": "v-managed-1",
                "interval_id": "verify-managed-1",
                "kitchen_id": kid,
                "repo": REPO,
                "source_time_ns": ns(t0()),
                "payload": {
                    "runtime": "remote",
                    "interval_kind": "verify",
                    "claim_uid": "uid-managed",
                    "claim_name": "worker-managed",
                    "worker": "worker-managed-pod",
                    "node_name": "ip-10-0-1-11"
                }
            }]
        })
        .to_string()
        .as_bytes(),
    )
    .unwrap();
    db.ingest_controller_events(managed_event.authorize(ObserverScope::owner(kid)).unwrap())
        .await
        .unwrap();

    // Cluster observation sees both the managed claim and an external agent-worker claim.
    let obs = ClusterObservation {
        namespace: NS.into(),
        repo: REPO.into(),
        capacity: sample_capacity(2, 500, 1024),
        sandboxes: vec![],
        worker_claims: vec![
            ObservedClusterClaim {
                uid: Some("uid-managed".into()),
                name: "worker-managed".into(),
                pool: Some("order-up-verifier".into()),
                pod_name: Some("worker-managed-pod".into()),
                node_name: Some("ip-10-0-1-11".into()),
                ready: Some("True".into()),
                reason: None,
                created_at_ns: Some(ns(t0())),
            },
            ObservedClusterClaim {
                uid: Some("uid-external".into()),
                name: "worker-ext".into(),
                pool: Some("agent-worker".into()),
                pod_name: Some("worker-ext-pod".into()),
                node_name: Some("ip-10-0-1-22".into()),
                ready: Some("True".into()),
                reason: None,
                created_at_ns: Some(ns(t0())),
            },
        ],
    };
    db.record_cluster_observation(obs).await.unwrap();

    // Only one k8s-claim-* interval should be added (for uid-external); uid-managed stays single.
    assert_eq!(
        count(
            &readers,
            "SELECT COUNT(*) FROM execution_intervals WHERE interval_id LIKE 'k8s-claim-%'"
        )
        .await,
        1
    );
    let (board, _) = order_up_db::builder::snapshot(&readers, ns(t0()), 0)
        .await
        .unwrap();
    assert_eq!(board.total, 2);

    cancel.cancel();
    handle.await.unwrap().unwrap();
}
