use super::*;

#[test]
fn primary_session_keeps_the_last_pod_while_its_reservation_retires() {
    let mut state = Shadow::default();
    assert_eq!(
        state.evaluate(&sample(NOW, 1), Coding, &[ticket("run-a", Coding, 1)], NOW),
        [Decision::Admit]
    );
    let session = json!({"metadata":{"name":"session-a","annotations":{
        "buzz.block.xyz/session-id":"run-a", "buzz.block.xyz/initial-pod-uid":"uid-a"
    }}});
    let owned = json!({"metadata":{"name":"owned","ownerReferences":[
        {"kind":"Sandbox","name":"session-a"}
    ]},"status":{"phase":"Pending"}});
    let initial = json!({"metadata":{"name":"initial","uid":"uid-a"},"status":{"phase":"Running"}});
    for pods in [vec![], vec![owned], vec![initial]] {
        let snapshot = build_cluster_snapshot(
            "dev",
            time(NOW + 1),
            std::slice::from_ref(&session),
            &[],
            &pods,
            &[
                json!({"metadata":{"name":"kitchen"},"status":{"hard":{"pods":"1"},"used":{"pods":"0"}}}),
            ],
            None,
        );
        assert_eq!(snapshot.quotas.pod_demand, Some(1));
        assert_eq!(
            snapshot.quotas.pods_used, 0,
            "live quota status must not change"
        );
        let result = state.evaluate(
            &snapshot,
            Verification,
            &[ticket("worker-b", Verification, 1)],
            NOW + 1,
        );
        assert!(
            matches!(&result[..], [Decision::Wait(CapacityVerdict::QuotaExhausted { dim, .. })] if dim == "pods")
        );
        assert_eq!(state.coding.reserved_count(Coding, NOW + 1), 0);
        assert_eq!(state.workers.reserved_count(Verification, NOW + 1), 0);
    }
    assert_eq!(
        state.evaluate(
            &sample(NOW + 2, 1),
            Verification,
            &[ticket("worker-b", Verification, 1)],
            NOW + 2
        ),
        [Decision::Admit]
    );
}

#[test]
fn worker_claim_and_sandbox_share_demand_during_status_lag() {
    let sessions = [
        json!({"metadata":{"name":"sb-a","ownerReferences":[{"kind":"SandboxClaim","name":"worker-a"}]}}),
        json!({"metadata":{"name":"ended","annotations":{"buzz.block.xyz/lifecycle":"ended"}}}),
        json!({"metadata":{"name":"deleting","deletionTimestamp":"now"}}),
    ];
    for status in [json!({}), json!({"sandbox":{"name":"sb-a"}})] {
        let claims = [
            json!({"metadata":{"name":"worker-a"},"status":status}),
            json!({"metadata":{"name":"worker-b"}}),
        ];
        let pod = json!({"metadata":{"name":"a","ownerReferences":[{"kind":"Sandbox","name":"sb-a"}]},
                         "status":{"phase":"Running"}});
        for pods in [vec![], vec![pod]] {
            let snap =
                build_cluster_snapshot("dev", time(NOW), &sessions, &claims, &pods, &[], None);
            assert_eq!(snap.quotas.pod_demand, Some(2));
        }
    }
}
