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
        if self.mode == "git" {
            assert!(task.repository_url.is_none());
            assert_eq!(task.request.payload["enrolled_git_source"], true);
        } else {
            assert_eq!(
                task.repository_url.as_deref(),
                Some("https://github.com/example/demo.git")
            );
        }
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
async fn remote_sandbox_git_source_skips_forge_status_and_refuses_forge_ci() {
    for backend in [RemoteVerifier::ForgeCi, RemoteVerifier::Sandbox] {
        let h = git_approval_harness().await;
        let queued = h
            .controller
            .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap();
        let (stage, summary) = run_until_stage(&h, id, "verification_queued", 10).await;
        assert_eq!(stage, "verification_queued", "{summary}");
        let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        let mut context = h.controller.pipeline_context();
        context.config.runtime = RuntimeMode::Remote;
        context.config.remote_verifier = backend;
        context.config.github_write_enabled = true;
        let worker = Arc::new(Worker {
            mode: "git",
            ..Default::default()
        });
        if backend == RemoteVerifier::Sandbox {
            context.verifier =
                Arc::new(RemoteSandboxVerifier::new(worker.clone(), "isolated-verifier").unwrap());
        }
        context
            .step_run(&run, CancellationToken::new())
            .await
            .unwrap();
        let result = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        if backend == RemoteVerifier::Sandbox {
            assert_eq!(result.stage, "review_queued", "{}", result.summary);
            assert!(worker.deleted.load(Ordering::SeqCst));
        } else {
            assert_eq!(result.stage, "needs_you", "{}", result.summary);
            assert!(result.summary.contains("remote_verifier"));
            assert!(h.verifier.calls.lock().unwrap().is_empty());
        }
        assert!(h.github.statuses.lock().unwrap().is_empty());
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn remote_sandbox_scheduled_and_pre_release_use_enrolled_git_source() {
    use order_up_controller::nightly::{
        run_target_trigger_stages, NightlyRunnerDeps, NightlyTargetRunOutcome,
    };
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(false),
        Some(
            r#"version = 2
[stages.full]
name = "Full checks"
trigger = ["scheduled", "pre-release"]
argv = ["true"]
"#,
        ),
    )
    .await;
    let ctx = h.controller.pipeline_context();
    let mut profile = ctx.config.load_registry().targets["demo"].clone();
    profile.merge.land = order_up_core::git_queue::LandStrategy::FastForward;
    profile.merge.remote = Some(h.bare_repo.display().to_string());
    let worker = Arc::new(Worker {
        mode: "git",
        ..Default::default()
    });
    let mut deps = NightlyRunnerDeps {
        config: ctx.config,
        db: ctx.db,
        verifier: Arc::new(
            RemoteSandboxVerifier::new(worker.clone(), "isolated-verifier").unwrap(),
        ),
        git: ctx.git,
        runner: ctx.runner,
        inputs_dir: ctx.inputs_dir,
    };
    // A stale override must never take precedence over the enrolled source.
    deps.config
        .repositories
        .insert("demo".into(), "/missing/old-checkout".into());
    deps.config.runtime = RuntimeMode::Remote;
    deps.config.remote_verifier = RemoteVerifier::ForgeCi;
    let outcome = run_target_trigger_stages(
        &deps,
        "demo",
        &profile,
        "scheduled",
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(
        matches!(&outcome, NightlyTargetRunOutcome::Error { summary, .. } if summary.contains("remote_verifier")),
        "{outcome:?}"
    );
    assert!(!worker.deleted.load(Ordering::SeqCst));
    deps.config.remote_verifier = RemoteVerifier::Sandbox;
    for trigger in ["scheduled", "pre-release"] {
        let outcome =
            run_target_trigger_stages(&deps, "demo", &profile, trigger, CancellationToken::new())
                .await
                .unwrap();
        assert!(
            matches!(outcome, NightlyTargetRunOutcome::Passed { .. }),
            "{outcome:?}"
        );
        assert!(worker.deleted.swap(false, Ordering::SeqCst));
    }
    close_writer(h.writer).await;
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
