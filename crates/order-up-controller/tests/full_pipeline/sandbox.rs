use super::*;
use order_up_adapters::cluster::{
    RemoteExecutionBackend, WorkerClaimSummary, WorkerTaskHandle, WorkerTaskRequest,
};
use order_up_adapters::verifier::{RemoteSandboxVerifier, SandboxResult, SandboxTask};
use order_up_controller::config::RemoteVerifier;
use order_up_core::config::RuntimeMode;
use order_up_core::land_queue::{VerificationReceiptSource, VerificationTier};

#[derive(Default)]
struct Worker {
    mode: &'static str,
    receipt: Mutex<Option<Value>>,
    deleted: AtomicBool,
}

#[async_trait]
impl RemoteExecutionBackend for Worker {
    async fn spawn_worker(&self, _: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
        panic!("must never use a coding worker")
    }

    async fn worker_status(&self, _: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
        unreachable!()
    }

    async fn spawn_verifier(
        &self,
        template: &str,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<WorkerTaskHandle> {
        assert_eq!(template, "isolated-verifier");
        assert_eq!(task.repository_url, "https://github.com/example/demo.git");
        assert_eq!(task.request.payload["manifest"], ".order-up.toml");
        assert!(!task.request.payload.contains_key("bundle"));
        assert!(!task.request.payload.contains_key("token"));
        if self.mode.is_empty() {
            assert!((7190..=7200).contains(&(deadline - OffsetDateTime::now_utc()).whole_seconds()));
        }
        let mut receipt = task
            .receipt(json!({"head": task.request.head,"phase": task.request.phase,"passed":true}));
        match self.mode {
            "sha" => receipt["control"]["head"] = json!("b".repeat(40)),
            "base" => receipt["base"] = json!("c".repeat(40)),
            "policy" => receipt["stage_hash"] = json!("d".repeat(64)),
            "stale" => receipt["task_id"] = json!("another-claim"),
            _ => {}
        }
        *self.receipt.lock().unwrap() = Some(receipt);
        Ok(WorkerTaskHandle {
            claim_name: format!("worker-{}", task.task_id),
            task_id: task.task_id.clone(),
            namespace: "test".to_owned(),
            sandbox_name: None,
        })
    }

    async fn verifier_result(&self, _: &WorkerTaskHandle) -> AdapterResult<Option<SandboxResult>> {
        match self.mode {
            "expired" => std::future::pending().await,
            "lost" => Err(AdapterError::unavailable("claim lost")),
            _ => Ok(Some(SandboxResult {
                exit_code: 0,
                message: self.receipt.lock().unwrap().take().unwrap().to_string(),
            })),
        }
    }

    async fn cancel_worker(&self, _: &str) -> AdapterResult<()> {
        self.deleted.store(true, Ordering::SeqCst);
        Ok(())
    }
}

pub(super) fn verifier() -> Arc<dyn Verifier> {
    Arc::new(RemoteSandboxVerifier::new(Arc::new(Worker::default()), "isolated-verifier").unwrap())
}

#[tokio::test]
async fn remote_sandbox_refuses_mismatched_or_stale_results_and_fails_expired_or_lost_claims() {
    let dir = TempDir::new().unwrap();
    let req: VerifierRequest = serde_json::from_value(json!({
        "repository":"example/demo","head":"a".repeat(40),"base":"b".repeat(40),
        "manifest":".order-up.toml","stage_hash":"c".repeat(64),"profile_hash":"d".repeat(64),
        "expected_stages":["unit"],"token":"must never be forwarded"
    }))
    .unwrap();
    for mode in ["sha", "policy", "base", "stale", "expired", "lost"] {
        let worker = Arc::new(Worker {
            mode,
            ..Default::default()
        });
        let verifier = RemoteSandboxVerifier::new(worker.clone(), "isolated-verifier").unwrap();
        let outcome = verifier
            .run(
                &req,
                &dir.path().join("log"),
                VerifierLimits {
                    timeout: Duration::from_millis(50),
                    ..Default::default()
                },
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let VerificationOutcome::StageFailed(ev) = outcome else {
            panic!("{mode} returned a pass")
        };
        assert!(!ev.passed);
        assert_eq!(ev.head, req.head);
        assert!(worker.deleted.load(Ordering::SeqCst));
        if matches!(mode, "expired" | "lost") {
            assert!(ev.tail.contains(mode), "{}", ev.tail);
        }
    }
}

#[tokio::test]
async fn remote_sandbox_records_a_pr_receipt_from_base_policy_and_posts_commit_status() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(false),
        Some(
            r#"version = 2
[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]
hours = 2
"#,
        ),
        1,
        1,
        0,
        |config| {
            config.runtime = RuntimeMode::Remote;
            config.remote_verifier = RemoteVerifier::Sandbox;
            config.remote_verifier_template = Some("isolated-verifier".into());
            config.github_write_enabled = true;
        },
    )
    .await;
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/sandbox",
        Some(&base),
        "src/new.rs",
        "pub fn answer() {}\n",
        "new feature",
    );
    let tree = git_stdout(&h.bare_repo, &["rev-parse", &format!("{head}^{{tree}}")]);
    register_open_pr(&h.github, 667, "feat/sandbox", &head);
    let started = h
        .controller
        .handle_rpc(json!({"action":"pr_verify","repository":"example/demo","pr_number":667}))
        .await
        .unwrap();
    assert_eq!(started["status"], "started");
    h.controller.drain_pr_verify_tasks().await;
    let receipts =
        h.db.read_handle()
            .list_verification_receipts(Some("example/demo"), Some(&tree), Some(667), 10)
            .await
            .unwrap();
    assert_eq!(receipts.len(), 1);
    let receipt = &receipts[0];
    let policy =
        order_up_controller::stages::plan_from_repo(&TokioCommandRunner, &h.bare_repo, &base, None)
            .await
            .unwrap();
    assert_eq!(receipt.base_sha, base);
    assert_eq!(receipt.commit_sha, head);
    assert_eq!(receipt.tree_sha, tree);
    assert_eq!(receipt.policy_hash, policy.hash);
    assert_eq!(receipt.passed_stages, ["unit"]);
    assert_eq!(receipt.tier, VerificationTier::Pr);
    assert_eq!(receipt.source, VerificationReceiptSource::PrVerify);
    assert!(h
        .github
        .statuses
        .lock()
        .unwrap()
        .contains(&(head, "success".to_owned())));
    close_writer(h.writer).await;
}
