use super::*;
use order_up_gate::rollout::RolloutGuard;
use tokio::sync::Notify;

const PR: u64 = 762;

fn request() -> Value {
    json!({"action":"pr_verify", "repository":"example/demo", "pr_number":PR})
}

fn register_head(h: &TestHarness, contents: &str) -> String {
    let branch = "feat/rollout";
    let head = push_file_commit(
        &h.bare_repo,
        branch,
        Some("origin/main"),
        "src/widget.rs",
        contents,
        "feat: widget",
    );
    register_open_pr(&h.github, PR, branch, &head);
    head
}

fn terminal(job: &Value) -> Value {
    let result: Value =
        serde_json::from_slice(&std::fs::read(job["result_path"].as_str().unwrap()).unwrap())
            .unwrap();
    assert_eq!(result["job_id"], job["job_id"]);
    assert_eq!(result["head"], job["head"]);
    result
}

#[tokio::test]
async fn rollout_blocks_new_admission_and_preserves_duplicate_and_receipt_reuse() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true).with_verification_gate(started.clone(), release.clone()),
        None,
    )
    .await;
    register_head(&h, "pub fn widget() {}\n");
    let switch = RolloutGuard::switchover(&h.state_dir).unwrap().unwrap();
    let err = h.controller.handle_rpc(request()).await.unwrap_err();
    assert!(err.to_string().contains("switchover"), "{err}");
    assert!(h.verifier.calls.lock().unwrap().is_empty());
    assert!(h.controller.active_pr_verify_jobs(None).await.is_empty());
    drop(switch);

    let job = h.controller.handle_rpc(request()).await.unwrap();
    assert_eq!(job["status"], "started");
    tokio::time::timeout(Duration::from_secs(15), started.notified())
        .await
        .unwrap();
    let duplicate = h.controller.handle_rpc(request()).await.unwrap();
    assert_eq!(duplicate["status"], "already_running");
    assert_eq!(duplicate["job_id"], job["job_id"]);
    assert_eq!(duplicate["result_path"], job["result_path"]);
    assert!(RolloutGuard::switchover(&h.state_dir).unwrap().is_none());
    release.notify_one();
    h.controller.drain_pr_verify_tasks().await;
    let switch = RolloutGuard::switchover(&h.state_dir).unwrap().unwrap();
    let finished = terminal(&job);
    assert_eq!(finished["outcome"], "passed");
    assert!(finished["receipt_id"].is_number());
    drop(switch);

    let calls = h.verifier.calls.lock().unwrap().len();
    let reused = h.controller.handle_rpc(request()).await.unwrap();
    h.controller.drain_pr_verify_tasks().await;
    assert_eq!(terminal(&reused)["outcome"], "reused");
    assert_eq!(terminal(&reused)["receipt_id"], finished["receipt_id"]);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), calls);
}

#[tokio::test]
async fn rollout_protects_superseded_cleanup_and_separates_cancel_from_failure() {
    let started = Arc::new(Notify::new());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut verifier = MockVerifier::blocking_until_cancelled(started.clone());
    verifier.cancellation_cleanup = Some((entered.clone(), release.clone()));
    verifier.pass = false;
    let h = setup_harness_custom(CoderBehavior::AddFeatureAndTest, verifier, None).await;
    register_head(&h, "pub fn first() {}\n");
    let first = h.controller.handle_rpc(request()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), started.notified())
        .await
        .unwrap();
    h.verifier
        .block_until_cancelled
        .store(false, Ordering::SeqCst);
    register_head(&h, "pub fn second() {}\n");
    let replacement = h.controller.handle_rpc(request()).await.unwrap();
    assert_ne!(first["head"], replacement["head"]);
    tokio::time::timeout(Duration::from_secs(15), entered.notified())
        .await
        .unwrap();
    // The deterministic mock holds the cancelled task outside the active map.
    // Let the replacement finish before testing exclusive admission.
    tokio::time::timeout(Duration::from_secs(15), async {
        while !h.controller.active_pr_verify_jobs(None).await.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(terminal(&replacement)["outcome"], "failed");
    assert!(!Path::new(first["result_path"].as_str().unwrap()).exists());
    assert!(RolloutGuard::switchover(&h.state_dir).unwrap().is_none());
    release.notify_one();
    h.controller.drain_pr_verify_tasks().await;
    let _switch = RolloutGuard::switchover(&h.state_dir).unwrap().unwrap();
    let cancelled = terminal(&first);
    assert_eq!(cancelled["outcome"], "cancelled");
    assert!(cancelled["receipt_id"].is_null());
    assert_eq!(h.verifier.cancelled_calls.load(Ordering::SeqCst), 1);
    assert!(h
        .db
        .read_handle()
        .list_verification_receipts(Some("example/demo"), None, Some(PR), 10)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn rollout_unreadable_admission_refuses_before_dispatch() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    register_head(&h, "pub fn widget() {}\n");
    std::fs::create_dir_all(
        h.state_dir
            .join(".local/state/order-up-autodeploy/pr-verification.lock"),
    )
    .unwrap();
    let err = h.controller.handle_rpc(request()).await.unwrap_err();
    assert!(err.to_string().contains("verification admission"), "{err}");
    assert!(h.verifier.calls.lock().unwrap().is_empty());
}
