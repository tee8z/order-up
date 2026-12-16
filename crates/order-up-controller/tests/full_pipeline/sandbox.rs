use super::*;
use order_up_adapters::cluster::{
    RemoteExecutionBackend, WorkerClaimSummary, WorkerTaskHandle, WorkerTaskRequest,
};
use order_up_adapters::verifier::{
    RemoteSandboxVerifier, SandboxJournal, SandboxPoll, SandboxResult, SandboxTask,
};
use order_up_controller::config::RemoteVerifier;
use order_up_controller::sandbox::OwnerJournal;
use order_up_core::config::RuntimeMode;
use order_up_core::land_queue::{VerificationReceiptSource, VerificationTier};
use order_up_core::sandbox::{SandboxAttempt, SandboxDisposition, SandboxPlacement, SandboxUpdate};

#[derive(Default)]
struct Worker {
    mode: &'static str,
    receipt: Mutex<Option<Value>>,
    deleted: AtomicBool,
    fail_delete: AtomicBool,
    fail_lookup: AtomicBool,
    task: Mutex<String>,
    spawns: std::sync::atomic::AtomicUsize,
    reads: std::sync::atomic::AtomicUsize,
    deletes: std::sync::atomic::AtomicUsize,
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
        self.spawns.fetch_add(1, Ordering::SeqCst);
        *self.task.lock().unwrap() = task.task_id.clone();
        if self.mode == "deferred" {
            return Err(AdapterError::unavailable("admission unavailable"));
        }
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
            "stage_failed" => {
                receipt["control"]["passed"] = json!(false);
                receipt["control"]["failed_stage"] = json!("unit");
                receipt["control"]["phase_durations_ms"] = json!({"unit":123});
            }
            "profile" => receipt["profile_hash"] = json!("e".repeat(64)),
            "sha" => receipt["control"]["head"] = json!("b".repeat(40)),
            "base" => receipt["base"] = json!("c".repeat(40)),
            "policy" => receipt["stage_hash"] = json!("d".repeat(64)),
            "stale" => receipt["task_id"] = json!("another-claim"),
            _ => {}
        }
        *self.receipt.lock().unwrap() = Some(receipt);
        Ok(WorkerTaskHandle {
            claim_name: format!("worker-{}", task.task_id),
            claim_uid: Some(format!("uid-{}", task.task_id)),
            task_id: task.task_id.clone(),
            namespace: "test".to_owned(),
            sandbox_name: None,
        })
    }

    async fn poll_verifier(&self, _: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
        if self.fail_lookup.load(Ordering::SeqCst) {
            return Err(AdapterError::unavailable("temporary API failure"));
        }
        self.reads.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            "expired" => std::future::pending().await,
            "lost" => Err(AdapterError::SandboxLost("claim lost")),
            "active" => Ok(SandboxPoll::Active(running_placement())),
            _ => Ok(SandboxPoll::Finished(SandboxResult {
                worker: Some("verifier-pod".to_owned()),
                node_name: Some("node-a".to_owned()),
                exit_code: if self.mode == "stage_failed" { 20 } else { 0 },
                message: self.receipt.lock().unwrap().as_ref().unwrap().to_string(),
            })),
        }
    }

    async fn cancel_worker(&self, _: &str) -> AdapterResult<()> {
        panic!("must require UID for verifier cleanup")
    }

    async fn cancel_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<()> {
        assert_eq!(handle.claim_uid, Some(format!("uid-{}", handle.task_id)));
        self.deletes.fetch_add(1, Ordering::SeqCst);
        if self.fail_delete.load(Ordering::SeqCst) {
            return Err(AdapterError::unavailable("DELETE failed"));
        }
        self.deleted.store(true, Ordering::SeqCst);
        Ok(())
    }
}

fn with_worker(worker: Arc<Worker>, db: Arc<OrderUpWriteDb>) -> RemoteSandboxVerifier {
    RemoteSandboxVerifier::new(worker, "isolated-verifier", Arc::new(OwnerJournal(db))).unwrap()
}

pub(super) fn verifier(db: Arc<OrderUpWriteDb>) -> Arc<dyn Verifier> {
    Arc::new(with_worker(Arc::new(Worker::default()), db))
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
            context.verifier = Arc::new(with_worker(worker.clone(), h.db.clone()));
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
        verifier: Arc::new(with_worker(worker.clone(), h.db.clone())),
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

fn request() -> VerifierRequest {
    serde_json::from_value(json!({
        "repository":"example/demo","head":"a".repeat(40),"base":"b".repeat(40),
        "manifest":".order-up.toml","stage_hash":"c".repeat(64),"profile_hash":"d".repeat(64),
        "expected_stages":["unit"],"token":"must never be forwarded", "attempt":1, "run_id":"run"
    }))
    .unwrap()
}

#[tokio::test]
async fn remote_sandbox_refuses_mismatched_or_stale_results_and_fails_expired_or_lost_claims() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("owner.sqlite3"), 16, None)
        .await
        .unwrap();
    let db = Arc::new(db);
    for mode in [
        "sha",
        "policy",
        "profile",
        "base",
        "stale",
        "expired",
        "lost",
        "deferred",
        "stage_failed",
    ] {
        let worker = Arc::new(Worker {
            mode,
            ..Default::default()
        });
        let verifier = with_worker(worker.clone(), db.clone());
        let outcome = verifier
            .run(
                &request(),
                &dir.path().join("log"),
                VerifierLimits {
                    timeout: if mode == "expired" {
                        Duration::from_millis(200)
                    } else {
                        Duration::from_secs(30)
                    },
                    ..Default::default()
                },
                CancellationToken::new(),
            )
            .await;
        let task = worker.task.lock().unwrap().clone();
        let (attempt, result, released) = db
            .read_handle()
            .sandbox_receipt(&task)
            .await
            .unwrap()
            .unwrap();
        let result = result.unwrap();
        assert_eq!(attempt.request["head"], "a".repeat(40));
        assert!(attempt.request.get("token").is_none());
        assert_eq!(released.is_some(), mode != "deferred");
        assert_eq!(worker.deleted.load(Ordering::SeqCst), mode != "deferred");
        if mode == "stage_failed" {
            assert!(matches!(outcome, Ok(VerificationOutcome::StageFailed(_))));
            assert_eq!(result.outcome, SandboxDisposition::StageFailed);
            let ev = result.evidence.unwrap();
            assert_eq!(ev["failed_stage"], "unit");
            assert_eq!(ev["phase_durations_ms"]["unit"], 123);
        } else {
            assert!(outcome.unwrap_err().is_retryable(), "{mode}");
            assert_eq!(
                result.outcome,
                if mode == "deferred" {
                    SandboxDisposition::Deferred
                } else {
                    SandboxDisposition::InfraLoss
                }
            );
            assert!(result.evidence.is_none());
        }
    }
    close_writer(writer).await;
}

fn running_placement() -> SandboxPlacement {
    SandboxPlacement {
        worker: Some("verifier-pod".into()),
        node_name: Some("node-a".into()),
        running: true,
        waiting_reason: None,
    }
}

struct ObservingJournal {
    owner: OwnerJournal,
    observed: tokio::sync::Notify,
}

#[async_trait]
impl SandboxJournal for ObservingJournal {
    async fn record(&self, attempt: &SandboxAttempt, update: SandboxUpdate) -> AdapterResult<()> {
        let observed = matches!(update, SandboxUpdate::Observed { .. });
        self.owner.record(attempt, update).await?;
        if observed {
            self.observed.notify_one();
        }
        Ok(())
    }

    async fn pending(&self, after: &str) -> AdapterResult<Vec<(SandboxAttempt, bool)>> {
        self.owner.pending(after).await
    }
}

#[tokio::test]
async fn remote_sandbox_records_live_placement_before_result_and_rejects_stale_updates() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("live.sqlite3"), 16, None)
        .await
        .unwrap();
    let db = Arc::new(db);
    let journal = Arc::new(ObservingJournal {
        owner: OwnerJournal(db.clone()),
        observed: tokio::sync::Notify::new(),
    });
    let worker = Arc::new(Worker {
        mode: "active",
        ..Default::default()
    });
    let verifier =
        RemoteSandboxVerifier::new(worker.clone(), "isolated-verifier", journal.clone()).unwrap();
    let cancel = CancellationToken::new();
    let req = request();
    let log = dir.path().join("log");
    let run = verifier.run(&req, &log, VerifierLimits::default(), cancel.clone());
    tokio::pin!(run);
    tokio::select! {
        result = &mut run => panic!("unexpected completion: {result:?}"),
        seen = tokio::time::timeout(std::time::Duration::from_secs(5),journal.observed.notified()) => seen.unwrap(),
    }
    let task = worker.task.lock().unwrap().clone();
    let (attempt, result, released) = db
        .read_handle()
        .sandbox_receipt(&task)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_none() && released.is_none());
    assert!(!worker.deleted.load(Ordering::SeqCst));
    let now = OffsetDateTime::now_utc().unix_timestamp_nanos() as i64;
    let (page, completed) = order_up_db::builder::snapshot(db.readers(), now, 0)
        .await
        .unwrap();
    assert!(completed.is_empty());
    assert_eq!(page.running, 1);
    assert_eq!(page.workers[0].node_name.as_deref(), Some("node-a"));
    assert_eq!(page.workers[0].pod.as_deref(), Some("verifier-pod"));
    assert_eq!(page.workers[0].role, "verifier");
    let observation = |at| SandboxUpdate::Observed {
        placement: running_placement(),
        observed_at_ns: at,
    };
    db.record_sandbox_update(attempt.clone(), observation(now + 1_000_000))
        .await
        .unwrap();
    let (repeat, _) = order_up_db::builder::snapshot(db.readers(), now, 0)
        .await
        .unwrap();
    assert_eq!(page, repeat);
    let mut wrong_uid = attempt.clone();
    wrong_uid.claim.as_mut().unwrap().claim_uid = Some("replaced".into());
    assert!(db
        .record_sandbox_update(wrong_uid, observation(now))
        .await
        .is_err());
    assert!(db
        .record_sandbox_update(attempt.clone(), observation(attempt.lease_expires_at_ns))
        .await
        .is_err());
    cancel.cancel();
    assert!(matches!(run.await, Err(AdapterError::Cancelled { .. })));
    assert!(db
        .record_sandbox_update(attempt, observation(now))
        .await
        .is_err());
    let (after, _) = order_up_db::builder::snapshot(db.readers(), now, 0)
        .await
        .unwrap();
    assert_eq!(after.total, 0);
    close_writer(writer).await;
}

struct CrashJournal {
    owner: OwnerJournal,
    after_commit: bool,
}

#[async_trait]
impl SandboxJournal for CrashJournal {
    async fn record(&self, attempt: &SandboxAttempt, update: SandboxUpdate) -> AdapterResult<()> {
        if matches!(update, SandboxUpdate::Finished(_)) {
            if self.after_commit {
                self.owner.record(attempt, update).await?;
            }
            return Err(AdapterError::unavailable("interrupted at commit"));
        }
        self.owner.record(attempt, update).await
    }

    async fn pending(&self, after: &str) -> AdapterResult<Vec<(SandboxAttempt, bool)>> {
        self.owner.pending(after).await
    }
}

#[tokio::test]
async fn remote_sandbox_reopens_across_commit_crashes_and_delete_failure() {
    for fault in ["before", "after", "delete"] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("owner.sqlite3");
        let worker = Arc::new(Worker {
            mode: "pass",
            ..Default::default()
        });
        let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
        let db = Arc::new(db);
        let verifier = if fault == "delete" {
            worker.fail_delete.store(true, Ordering::SeqCst);
            with_worker(worker.clone(), db.clone())
        } else {
            RemoteSandboxVerifier::new(
                worker.clone(),
                "isolated-verifier",
                Arc::new(CrashJournal {
                    owner: OwnerJournal(db.clone()),
                    after_commit: fault == "after",
                }),
            )
            .unwrap()
        };
        let result = verifier
            .run(
                &request(),
                &dir.path().join("log"),
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await;
        assert_eq!(
            matches!(result, Ok(VerificationOutcome::Passed(_))),
            fault == "delete"
        );
        let task = worker.task.lock().unwrap().clone();
        assert_eq!(
            worker.deletes.load(Ordering::SeqCst),
            usize::from(fault == "delete")
        );
        let (attempt, prior, released) = db
            .read_handle()
            .sandbox_receipt(&task)
            .await
            .unwrap()
            .unwrap();
        assert!(released.is_none());
        assert_eq!(prior.is_some(), fault != "before");
        assert_eq!(
            attempt.claim.as_ref().unwrap().claim_uid,
            Some(format!("uid-{task}"))
        );
        assert_eq!(attempt.request["base"], "b".repeat(40));
        assert_eq!(attempt.request["stage_hash"], "c".repeat(64));
        assert_eq!(attempt.request["profile_hash"], "d".repeat(64));
        drop(verifier);
        close_writer(writer).await;
        drop(db);
        let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
        let db = Arc::new(db);
        worker.fail_delete.store(false, Ordering::SeqCst);
        let verifier = with_worker(worker.clone(), db.clone());
        if fault == "before" {
            worker.fail_lookup.store(true, Ordering::SeqCst);
            verifier.reconcile().await.unwrap();
            assert!(!worker.deleted.load(Ordering::SeqCst));
            assert!(db
                .read_handle()
                .sandbox_receipt(&task)
                .await
                .unwrap()
                .unwrap()
                .1
                .is_none());
            worker.fail_lookup.store(false, Ordering::SeqCst);
        }
        verifier.reconcile().await.unwrap();
        verifier.reconcile().await.unwrap();
        let (reopened, completion, released) = db
            .read_handle()
            .sandbox_receipt(&task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reopened, attempt);
        let completion = completion.unwrap();
        if let Some(prior) = prior {
            assert_eq!(prior, completion);
        }
        assert_eq!(completion.outcome, SandboxDisposition::Passed);
        assert_eq!(completion.node_name.as_deref(), Some("node-a"));
        assert_eq!(
            completion.evidence.as_ref().unwrap()["head"],
            request().head
        );
        assert!(completion.observed_at_ns >= attempt.claimed_at_ns.unwrap());
        assert!(released.unwrap() >= completion.observed_at_ns);
        assert_eq!(worker.spawns.load(Ordering::SeqCst), 1);
        assert_eq!(
            worker.reads.load(Ordering::SeqCst),
            if fault == "before" { 2 } else { 1 }
        );
        assert_eq!(
            worker.deletes.load(Ordering::SeqCst),
            if fault == "delete" { 2 } else { 1 }
        );
        db.record_sandbox_update(attempt.clone(), SandboxUpdate::Finished(completion.clone()))
            .await
            .unwrap();
        let mut other = attempt.clone();
        other.request["base"] = json!("f".repeat(40));
        assert!(db
            .record_sandbox_update(other, SandboxUpdate::Finished(completion.clone()))
            .await
            .is_err());
        let mut stale = completion;
        stale.outcome = SandboxDisposition::InfraLoss;
        stale.evidence = None;
        assert!(db
            .record_sandbox_update(attempt, SandboxUpdate::Finished(stale))
            .await
            .is_err());
        close_writer(writer).await;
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

#[tokio::test]
async fn remote_sandbox_replay_rejects_late_evidence_without_polling_expired_worker() {
    use order_up_core::sandbox::SandboxCompletion;
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("owner.sqlite3"), 16, None)
        .await
        .unwrap();
    let db = Arc::new(db);
    let worker = Arc::new(Worker::default());
    let task = SandboxTask::new(&request()).unwrap();
    let attempt = SandboxAttempt {
        task_id: task.task_id.clone(),
        request: json!(task.request),
        started_at_ns: 1,
        claimed_at_ns: Some(2),
        lease_expires_at_ns: 3,
        claim: Some(WorkerTaskHandle {
            namespace: "test".into(),
            claim_name: format!("worker-{}", task.task_id),
            claim_uid: Some(format!("uid-{}", task.task_id)),
            task_id: task.task_id.clone(),
            sandbox_name: None,
        }),
    };
    db.record_sandbox_update(attempt.clone(), SandboxUpdate::Claimed)
        .await
        .unwrap();
    let late = SandboxCompletion {
        outcome: SandboxDisposition::Passed,
        observed_at_ns: 4,
        worker: None,
        node_name: None,
        exit_code: Some(0),
        evidence: Some(json!({"head":request().head,"passed":true})),
    };
    assert!(db
        .record_sandbox_update(attempt.clone(), SandboxUpdate::Finished(late))
        .await
        .is_err());
    assert!(db
        .record_sandbox_update(attempt, SandboxUpdate::Released)
        .await
        .is_err());
    with_worker(worker.clone(), db.clone())
        .reconcile()
        .await
        .unwrap();
    let (_, result, released) = db
        .read_handle()
        .sandbox_receipt(&task.task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.unwrap().outcome, SandboxDisposition::InfraLoss);
    assert!(released.is_some());
    assert_eq!(worker.reads.load(Ordering::SeqCst), 0);
    close_writer(writer).await;
}
