use super::*;
use order_up_adapters::cluster::{build_cluster_snapshot, ClusterQuotaSummary};
use order_up_core::capacity::CapacityScope::{Coding, Verification};
use serde_json::json;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[path = "demand_tests.rs"]
mod demand_tests;
#[path = "timing_tests.rs"]
mod timing_tests;

const NOW: i64 = 1_800_000_000;

fn time(at: i64) -> String {
    OffsetDateTime::from_unix_timestamp(at)
        .unwrap()
        .format(&Rfc3339)
        .unwrap()
}

fn sample(at: i64, slots: u64) -> ClusterSnapshot {
    ClusterSnapshot {
        namespace: "dev".into(),
        collected_at: time(at),
        quotas: ClusterQuotaSummary {
            worker_claims_hard: Some(slots),
            sandboxes_hard: Some(slots),
            pods_hard: Some(slots),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn ticket(key: &str, scope: CapacityScope, pods: u32) -> Candidate {
    let mut shape = ClusterCapacityPolicy::default().unit_shape;
    shape.pods = pods;
    Candidate {
        request: ReserveRequest {
            idem_key: key.into(),
            scope,
            shape,
            now: NOW,
            ttl_secs: 120,
        },
        live_admitted: true,
        released: false,
    }
}

async fn reserve(db: &OrderUpWriteDb, namespace: &str, key: &'static str) -> Decision {
    update(db, namespace, move |state| {
        state
            .evaluate(
                &sample(NOW, 1),
                Verification,
                &[ticket(key, Verification, 1)],
                NOW,
            )
            .remove(0)
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn last_unit_is_atomic_and_survives_restart_until_released() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(writer.run(cancel.clone()));
    let (a, b) = tokio::join!(reserve(&db, "dev", "a"), reserve(&db, "dev", "b"));
    let winner = match (a, b) {
        (Decision::Admit, Decision::Wait(CapacityVerdict::Saturated { .. })) => "a",
        (Decision::Wait(CapacityVerdict::Saturated { .. }), Decision::Admit) => "b",
        other => panic!("expected one admission, got {other:?}"),
    };
    assert_eq!(reserve(&db, "dev", winner).await, Decision::Admit);
    assert_eq!(reserve(&db, "other", "c").await, Decision::Admit);
    cancel.cancel();
    handle.await.unwrap().unwrap();
    drop(db);

    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(writer.run(cancel.clone()));
    assert!(matches!(reserve(&db, "dev", "c").await, Decision::Wait(_)));
    for expected in [true, false] {
        let released = update(&db, "dev", move |s| s.workers.release(winner).is_some())
            .await
            .unwrap();
        assert_eq!(released, expected);
    }
    assert_eq!(reserve(&db, "dev", "c").await, Decision::Admit);
    cancel.cancel();
    handle.await.unwrap().unwrap();
}

#[test]
fn observed_pending_claim_replaces_hold_once_even_when_pod_appears() {
    let mut state = Shadow::default();
    let worker = ticket("worker-a", Verification, 1);
    assert_eq!(
        state.evaluate(&sample(NOW, 3), Verification, &[worker], NOW),
        [Decision::Admit]
    );
    let ordinary = json!({"metadata":{"name":"ordinary"},"status":{"phase":"Running"}});
    let pending = json!({
        "metadata":{"name":"worker-pod","ownerReferences":[{"kind":"Sandbox","name":"sb-a"}]},
        "status":{"phase":"Pending"}
    });
    for pods in [vec![ordinary.clone()], vec![ordinary, pending]] {
        let snap = build_cluster_snapshot(
            "dev",
            time(NOW + 1),
            &[],
            &[json!({
                "metadata":{"name":"worker-a"},
                "status":{"sandbox":{"name":"sb-a"}}
            })],
            &pods,
            &[json!({
                "metadata":{"name":"kitchen"},
                "status":{"hard":{"pods":"3"},"used":{"pods":"1"}}
            })],
            None,
        );
        assert_eq!(snap.quotas.pod_demand, Some(2));
        let queue = [
            ticket("worker-a", Verification, 1),
            ticket("worker-b", Verification, 1),
            ticket("worker-c", Verification, 1),
        ];
        let result = state.evaluate(&snap, Verification, &queue, NOW + 1);
        assert_eq!(
            result,
            [
                Decision::Admit,
                Decision::Admit,
                Decision::Wait(CapacityVerdict::Saturated { dim: "pods".into() })
            ]
        );
        assert_eq!(state.workers.reserved_count(Verification, NOW + 1), 1);
    }
}

#[test]
fn changing_shared_pod_quota_and_expiring_holds_affect_admission() {
    let mut state = Shadow::default();
    let queue = [ticket("worker", Verification, 1)];
    assert_eq!(
        state.evaluate(&sample(NOW, 1), Coding, &[ticket("coder", Coding, 1)], NOW),
        [Decision::Admit]
    );
    assert!(
        matches!(state.evaluate(&sample(NOW,1), Verification, &queue, NOW)[0],
        Decision::Wait(CapacityVerdict::QuotaExhausted { ref dim, .. }) if dim == "pods")
    );
    assert_eq!(
        state.evaluate(&sample(NOW + 1, 2), Verification, &queue, NOW + 1),
        [Decision::Admit]
    );
    let mut next = ticket("new", Verification, 1);
    next.request.now = NOW + 121;
    assert_eq!(
        state.evaluate(&sample(NOW + 121, 1), Verification, &[next], NOW + 121),
        [Decision::Admit]
    );
    assert_eq!(state.coding.reserved_count(Coding, NOW + 121), 0);
}

#[test]
fn stale_sample_cannot_confirm_or_replace_live_holds() {
    let mut state = Shadow::default();
    let queue = [ticket("worker", Verification, 1)];
    state.evaluate(&sample(NOW, 1), Verification, &queue, NOW);
    for at in [NOW - 1, NOW - 121, NOW + 10] {
        let mut snap = sample(at, 2);
        snap.worker_claims
            .push(serde_json::from_value(json!({"name":"worker","deleting":false})).unwrap());
        assert!(matches!(
            state.evaluate(&snap, Verification, &queue, NOW)[0],
            Decision::Wait(CapacityVerdict::Stale { .. })
        ));
        assert_eq!(state.workers.reserved_count(Verification, NOW), 1);
    }
}

#[test]
fn one_smaller_ticket_can_pass_and_retries_stop_until_capacity_changes() {
    let mut state = Shadow::default();
    let queue = [
        ticket("large", Coding, 3),
        ticket("small", Coding, 1),
        ticket("later", Coding, 1),
    ];
    assert_eq!(
        state.evaluate(&sample(NOW, 2), Coding, &queue, NOW),
        [
            Decision::Wait(CapacityVerdict::Saturated { dim: "pods".into() }),
            Decision::Admit,
            Decision::BehindHead
        ]
    );
    let mut state: Shadow = serde_json::from_value(serde_json::to_value(state).unwrap()).unwrap();
    let queue = [ticket("large", Coding, 3), ticket("later", Coding, 1)];
    // After the backfill changes usage, allow one initial try and three retries.
    for delta in [1, 2, 4, 8] {
        let now = NOW + delta;
        let result = state.evaluate(&sample(now, 2), Coding, &queue, now);
        assert!(matches!(result[0], Decision::Wait(_)));
        assert_eq!(result[1], Decision::BehindHead);
    }
    let now = NOW + 30;
    assert_eq!(
        state.evaluate(&sample(now, 2), Coding, &queue, now),
        [Decision::RetryLater, Decision::BehindHead]
    );
    assert_eq!(
        state.evaluate(&sample(now, 4), Coding, &queue, now)[0],
        Decision::Admit
    );
}

struct Claims;

#[async_trait]
impl ClusterCapacitySource for Claims {
    async fn snapshot(&self) -> AdapterResult<ClusterSnapshot> {
        // A slow observation must never hold up a real admission.
        std::future::pending().await
    }
}

#[async_trait]
impl RemoteExecutionBackend for Claims {
    fn verifier_namespace(&self) -> &str {
        "dev"
    }

    async fn spawn_worker(&self, _: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
        panic!("unexpected generic worker dispatch")
    }

    async fn worker_status(&self, _: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
        panic!("unexpected generic worker lookup")
    }

    async fn cancel_worker(&self, _: &str) -> AdapterResult<()> {
        panic!("must never fall back to name-only deletion")
    }

    async fn spawn_verifier(
        &self,
        create: &SandboxCreate,
        task: &SandboxTask,
        _: OffsetDateTime,
    ) -> AdapterResult<WorkerTaskHandle> {
        assert_eq!(create.template, "dedicated");
        tokio::task::yield_now().await;
        match task.task_id.as_str() {
            "reject" => Err(AdapterError::refused(Some(403), "quota exhausted")),
            "lost" => Err(AdapterError::unavailable("ambiguous transport error")),
            id => Ok(WorkerTaskHandle {
                namespace: "dev".into(),
                claim_name: format!("worker-{id}"),
                claim_uid: Some("uid".into()),
                task_id: id.into(),
                sandbox_name: None,
            }),
        }
    }

    async fn poll_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
        assert_eq!(handle.claim_uid.as_deref(), Some("uid"));
        Ok(SandboxPoll::Active(
            order_up_core::sandbox::SandboxPlacement {
                worker: Some("pod".into()),
                node_name: Some("node-a".into()),
                running: true,
                waiting_reason: None,
            },
        ))
    }

    async fn cancel_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<()> {
        if handle.claim_uid.as_deref() == Some("uid") {
            Ok(())
        } else {
            Err(AdapterError::conflict(Some(409), "replaced claim"))
        }
    }
}

async fn launch(backend: &ShadowBackend<Claims>, id: &str) -> AdapterResult<WorkerTaskHandle> {
    let task = SandboxTask {
        task_id: id.into(),
        repository_url: None,
        request: serde_json::from_value(json!({"head":"revision"})).unwrap(),
    };
    tokio::time::timeout(
        Duration::from_millis(500),
        backend.spawn_verifier(
            &SandboxCreate {
                namespace: backend.verifier_namespace().into(),
                template: "dedicated".into(),
                marker: uuid::Uuid::new_v4(),
            },
            &task,
            backend.db.now() + Duration::from_secs(60),
        ),
    )
    .await
    .expect("shadow observation delayed the launch")
}

#[tokio::test]
async fn forwarding_preserves_placement_and_requires_uid_bound_release() {
    let dir = tempfile::tempdir().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("runs.sqlite3"), 16, None)
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(writer.run(cancel.clone()));
    let backend = ShadowBackend {
        client: Arc::new(Claims),
        db: Arc::new(db),
        namespace: "dev".into(),
    };
    let db = &backend.db;

    assert_eq!(reserve(db, "dev", "worker-a").await, Decision::Admit);
    let claim = launch(&backend, "a").await.unwrap();
    let SandboxPoll::Active(placement) = backend.poll_verifier(&claim).await.unwrap() else {
        panic!("expected active placement")
    };
    assert_eq!(placement.node_name.as_deref(), Some("node-a"));
    let mut replaced = claim.clone();
    replaced.claim_uid = Some("replacement".into());
    assert!(backend
        .cancel_verifier(&replaced)
        .await
        .unwrap_err()
        .is_conflict());
    assert!(matches!(
        reserve(db, "dev", "other").await,
        Decision::Wait(_)
    ));
    backend.cancel_verifier(&claim).await.unwrap();

    assert_eq!(reserve(db, "dev", "worker-reject").await, Decision::Admit);
    assert!(launch(&backend, "reject").await.unwrap_err().is_refused());
    assert_eq!(reserve(db, "dev", "worker-lost").await, Decision::Admit);
    assert!(launch(&backend, "lost").await.unwrap_err().is_retryable());
    assert!(matches!(
        reserve(db, "dev", "other").await,
        Decision::Wait(_)
    ));
    cancel.cancel();
    handle.await.unwrap().unwrap();
}
