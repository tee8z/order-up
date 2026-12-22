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
use order_up_core::sandbox::{
    PendingSandboxClaimItem, PendingSandboxCursor, SandboxAttempt, SandboxCompletion,
    SandboxCreate, SandboxDisposition, SandboxPlacement, SandboxUpdate,
};

#[derive(Default)]
struct Worker {
    mode: &'static str,
    receipt: Mutex<Option<Value>>,
    deleted: AtomicBool,
    fail_delete: AtomicBool,
    fail_lookup: AtomicBool,
    /// The stable claim name is held by a claim with other ownership labels.
    foreign: AtomicBool,
    task: Mutex<String>,
    creates: Mutex<BTreeMap<String, (SandboxCreate, OffsetDateTime)>>,
    /// Claims that exist in the namespace, by task ID, with their UID.
    live: Mutex<BTreeMap<String, String>>,
    spawns: std::sync::atomic::AtomicUsize,
    reads: std::sync::atomic::AtomicUsize,
    deletes: std::sync::atomic::AtomicUsize,
    lookups: std::sync::atomic::AtomicUsize,
    created: tokio::sync::Notify,
    cleaning_up: tokio::sync::Notify,
    allow_cleanup: tokio::sync::Notify,
    capacity: Option<usize>,
}

impl Worker {
    fn with(mode: &'static str) -> Arc<Self> {
        Arc::new(Self {
            mode,
            ..Default::default()
        })
    }

    fn handle(&self, task_id: &str) -> WorkerTaskHandle {
        WorkerTaskHandle {
            claim_name: format!("worker-{task_id}"),
            claim_uid: Some(format!("uid-{task_id}")),
            task_id: task_id.to_owned(),
            namespace: "test".to_owned(),
            sandbox_name: None,
        }
    }

    fn live(&self) -> usize {
        self.live.lock().unwrap().len()
    }
}

#[async_trait]
impl RemoteExecutionBackend for Worker {
    fn verifier_namespace(&self) -> &str {
        "test"
    }

    async fn spawn_worker(&self, _: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
        panic!("must never use a coding worker")
    }

    async fn worker_status(&self, _: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
        unreachable!()
    }

    async fn spawn_verifier(
        &self,
        create: &SandboxCreate,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<WorkerTaskHandle> {
        assert_eq!(create.template, "isolated-verifier");
        assert_eq!(create.namespace, "test");
        self.creates
            .lock()
            .unwrap()
            .insert(task.task_id.clone(), (create.clone(), deadline));
        self.spawns.fetch_add(1, Ordering::SeqCst);
        *self.task.lock().unwrap() = task.task_id.clone();
        if self.mode == "invalid" {
            return Err(AdapterError::conflict(Some(422), "invalid template"));
        }
        if self.mode == "deferred" || self.capacity.is_some_and(|limit| self.live() >= limit) {
            return Err(AdapterError::refused(Some(403), "exceeded quota"));
        }
        if task.request.payload.contains_key("enrolled_git_source") {
            assert!(task.repository_url.is_none());
            assert_eq!(task.request.payload["enrolled_git_source"], true);
        } else {
            assert_ne!(self.mode, "git");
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
        let labels = task.labels();
        let (owner, repo) = task.request.payload["repository"]
            .as_str()
            .unwrap()
            .split_once('/')
            .unwrap();
        assert_eq!(labels["order-up.dev/owner"], owner);
        assert_eq!(labels["order-up.dev/repo"], repo);
        assert_eq!(labels["order-up.dev/head"], &task.request.head[..12]);
        assert_eq!(labels["order-up.dev/gate"], task.request.phase.as_str());
        assert_eq!(
            labels["order-up.dev/run"],
            task.request.payload["run_id"].as_str().unwrap()
        );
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
            // A completion produced for the previous dispatch of this attempt.
            "prior" => {
                let (prefix, n) = task.task_id.rsplit_once('-').unwrap();
                let n: u32 = n.parse().unwrap();
                receipt["task_id"] = json!(format!("{prefix}-{}", n.saturating_sub(1)));
            }
            _ => {}
        }
        *self.receipt.lock().unwrap() = Some(receipt);
        self.live
            .lock()
            .unwrap()
            .insert(task.task_id.clone(), format!("uid-{}", task.task_id));
        self.created.notify_one();
        match self.mode {
            // Kubernetes accepted the POST, but the response never arrived.
            "ambiguous" => Err(AdapterError::unavailable("connection reset after create")),
            "hang" => std::future::pending().await,
            _ => Ok(self.handle(&task.task_id)),
        }
    }

    async fn find_verifier(
        &self,
        create: &SandboxCreate,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<Option<WorkerTaskHandle>> {
        assert_eq!(
            self.creates.lock().unwrap().get(&task.task_id),
            Some(&(create.clone(), deadline))
        );
        self.lookups.fetch_add(1, Ordering::SeqCst);
        if self.fail_lookup.load(Ordering::SeqCst) {
            return Err(AdapterError::unavailable("temporary API failure"));
        }
        if self.foreign.load(Ordering::SeqCst) {
            return Err(AdapterError::conflict(Some(409), "replacement claim"));
        }
        Ok(self
            .live
            .lock()
            .unwrap()
            .contains_key(&task.task_id)
            .then(|| self.handle(&task.task_id)))
    }

    async fn poll_verifier(&self, _: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
        if self.fail_lookup.load(Ordering::SeqCst) {
            return Err(AdapterError::unavailable("temporary API failure"));
        }
        self.reads.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            "expired" => std::future::pending().await,
            "lost" => Err(AdapterError::SandboxLost("claim lost")),
            "evicted" => Err(AdapterError::SandboxLost("verifier pod lost or replaced")),
            "active" => Ok(SandboxPoll::Active(running_placement())),
            "pending" => Ok(SandboxPoll::Active(SandboxPlacement {
                waiting_reason: Some("Unschedulable".into()),
                ..Default::default()
            })),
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
        if self.mode == "pause_cleanup" {
            self.cleaning_up.notify_one();
            self.allow_cleanup.notified().await;
        }
        if self.fail_delete.load(Ordering::SeqCst) {
            return Err(AdapterError::unavailable("DELETE failed"));
        }
        self.live.lock().unwrap().remove(&handle.task_id);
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
        let cfg = Arc::make_mut(&mut context.config);
        cfg.runtime = RuntimeMode::Remote;
        cfg.remote_verifier = backend;
        cfg.github_write_enabled = true;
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
    {
        let cfg = Arc::make_mut(&mut deps.config);
        cfg.repositories
            .insert("demo".into(), "/missing/old-checkout".into());
        cfg.runtime = RuntimeMode::Remote;
        cfg.remote_verifier = RemoteVerifier::ForgeCi;
    }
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
    Arc::make_mut(&mut deps.config).remote_verifier = RemoteVerifier::Sandbox;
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
    request_for("run")
}

/// A distinct run is a distinct verification identity and claim name.
fn request_for(run: &str) -> VerifierRequest {
    serde_json::from_value(json!({
        "repository":"example/demo","head":"a".repeat(40),"base":"b".repeat(40),
        "manifest":".order-up.toml","stage_hash":"c".repeat(64),"profile_hash":"d".repeat(64),
        "expected_stages":["unit"],"token":"must never be forwarded", "attempt":1, "run_id":run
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
        "evicted",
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
                &request_for(mode),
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
            let err = outcome.unwrap_err();
            assert!(err.is_retryable(), "{mode}");
            let log = std::fs::read_to_string(dir.path().join("log")).unwrap();
            assert!(log
                .lines()
                .last()
                .unwrap()
                .starts_with("Sandbox verification deferred:"));
            // Infrastructure outcomes never look like a verification failure.
            let AdapterError::SandboxInfra { message, .. } = &err else {
                panic!("{mode}: {err:?}");
            };
            assert!(
                message.contains(if mode == "deferred" {
                    "Waiting for sandbox capacity"
                } else {
                    "not a verification failure"
                }),
                "{mode}: {message}"
            );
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

    async fn pending(
        &self,
        after: PendingSandboxCursor,
    ) -> AdapterResult<Vec<PendingSandboxClaimItem>> {
        self.owner.pending(after).await
    }

    async fn dispatches(
        &self,
        prefix: &str,
    ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>> {
        self.owner.dispatches(prefix).await
    }
}

#[tokio::test]
async fn remote_sandbox_owner_cancel_releases_the_quick_gate_and_prevents_the_next_claim() {
    let manifest = r#"version = 2
[stages.quick]
name = "Quick"
trigger = ["quick"]
argv = ["true"]
[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
"#;
    // Stop both during an active worker and after its quick pass is durable,
    // while the controller is still waiting for Kubernetes to release the UID.
    for mode in ["active", "pause_cleanup"] {
        let h = setup_harness_custom(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            Some(manifest),
        )
        .await;
        let queued = h
            .controller
            .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap();
        let (stage, summary) = run_until_stage(&h, id, "verification_queued", 10).await;
        assert_eq!(stage, "verification_queued", "{summary}");
        let read = h.db.read_handle();
        let run = read.run_by_id(id).await.unwrap().unwrap();
        let mut context = h.controller.pipeline_context();
        let cfg = Arc::make_mut(&mut context.config);
        cfg.runtime = RuntimeMode::Remote;
        cfg.remote_verifier = RemoteVerifier::Sandbox;
        cfg.github_write_enabled = true;
        let worker = Worker::with(mode);
        let journal = Arc::new(ObservingJournal {
            owner: OwnerJournal(h.db.clone()),
            observed: tokio::sync::Notify::new(),
        });
        context.verifier = Arc::new(
            RemoteSandboxVerifier::new(worker.clone(), "isolated-verifier", journal.clone())
                .unwrap(),
        );

        let shutdown = CancellationToken::new();
        let sibling = shutdown.child_token();
        let step = context.step_run(&run, shutdown.clone());
        tokio::pin!(step);
        let ready = if mode == "active" {
            journal.observed.notified()
        } else {
            worker.cleaning_up.notified()
        };
        tokio::select! {
            early = &mut step => panic!("verification finished before owner stop: {early:?}"),
            result = tokio::time::timeout(Duration::from_secs(10), ready) => result.unwrap(),
        }
        assert_eq!(worker.live(), 1);
        h.controller
            .handle_rpc(json!({"action":"cancel", "run_id":id}))
            .await
            .unwrap();
        worker.allow_cleanup.notify_one();
        tokio::time::timeout(Duration::from_secs(5), step)
            .await
            .unwrap()
            .unwrap();

        let stopped = read.run_by_id(id).await.unwrap().unwrap();
        assert_eq!(stopped.stage, "cancelled", "{}", stopped.summary);
        assert_eq!(stopped.attempt, run.attempt);
        assert!(!sibling.is_cancelled());
        assert_eq!(worker.live(), 0);
        assert_eq!(worker.spawns.load(Ordering::SeqCst), 1);
        assert_eq!(worker.deletes.load(Ordering::SeqCst), 1);
        let task_id = worker.task.lock().unwrap().clone();
        let (attempt, completion, released) =
            read.sandbox_receipt(&task_id).await.unwrap().unwrap();
        assert_eq!(attempt.request["phase"], "quick");
        assert_eq!(
            completion.unwrap().outcome,
            if mode == "active" {
                SandboxDisposition::Cancelled
            } else {
                SandboxDisposition::Passed
            }
        );
        assert!(released.is_some());
        assert!(read
            .list_verification_receipts(Some("example/demo"), None, None, 10)
            .await
            .unwrap()
            .is_empty());
        assert!(h
            .github
            .statuses
            .lock()
            .unwrap()
            .iter()
            .all(|(_, state)| state == "pending"));
        close_writer(h.writer).await;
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

    async fn pending(
        &self,
        after: PendingSandboxCursor,
    ) -> AdapterResult<Vec<PendingSandboxClaimItem>> {
        self.owner.pending(after).await
    }

    async fn dispatches(
        &self,
        prefix: &str,
    ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>> {
        self.owner.dispatches(prefix).await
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
        create: None,
        cancel_requested: false,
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

#[tokio::test]
async fn remote_sandbox_restart_between_post_and_uid_recovers_late_claim_once() {
    for cancelled in [false, true] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("owner.sqlite3");
        let worker = Worker::with("hang");
        let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
        let db = Arc::new(db);
        let log = dir.path().join("log");
        let request = request();
        let cancel = CancellationToken::new();
        {
            let verifier = with_worker(worker.clone(), db.clone());
            let run = verifier.run(&request, &log, VerifierLimits::default(), cancel.clone());
            tokio::pin!(run);
            tokio::select! {
                early = &mut run => panic!("unexpected POST response: {early:?}"),
                created = tokio::time::timeout(Duration::from_secs(5), worker.created.notified()) => created.unwrap(),
            }
            if cancelled {
                worker.fail_lookup.store(true, Ordering::SeqCst);
                cancel.cancel();
                assert!(matches!(run.await, Err(AdapterError::Cancelled { .. })));
                assert!(std::fs::read_to_string(&log)
                    .unwrap()
                    .starts_with("Sandbox verification cancelled:"));
            }
            // Otherwise drop the future before the API server answers.
        }
        let id = worker.task.lock().unwrap().clone();
        let (intent, result, released) = db
            .read_handle()
            .sandbox_receipt(&id)
            .await
            .unwrap()
            .unwrap();
        assert!(intent.claim.is_none() && result.is_none() && released.is_none());
        assert_eq!(intent.cancel_requested, cancelled);
        let create = intent.create.unwrap();
        assert!(!create.marker.is_nil());
        assert_eq!(create, worker.creates.lock().unwrap()[&id].0);
        close_writer(writer).await;
        drop(db);
        let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
        let db = Arc::new(db);
        let verifier = with_worker(worker.clone(), db.clone());
        worker.fail_lookup.store(false, Ordering::SeqCst);
        // The first name lookup races the POST. A transient 404 is not proof
        // that the old request will never produce a live claim.
        let uid = worker.live.lock().unwrap().remove(&id).unwrap();
        verifier.reconcile().await.unwrap();
        assert!(db
            .read_handle()
            .sandbox_receipt(&id)
            .await
            .unwrap()
            .unwrap()
            .1
            .is_none());
        worker.live.lock().unwrap().insert(id.clone(), uid.clone());
        // The cursor may need to wrap before it revisits this intent.
        for _ in 0..3 {
            verifier.reconcile().await.unwrap();
        }
        let (bound, result, released) = db
            .read_handle()
            .sandbox_receipt(&id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bound.claim.unwrap().claim_uid, Some(uid));
        let expected = if cancelled {
            SandboxDisposition::Cancelled
        } else {
            SandboxDisposition::Passed
        };
        assert_eq!(result.unwrap().outcome, expected);
        assert!(released.is_some());
        assert_eq!(worker.live(), 0);
        assert_eq!(worker.deletes.load(Ordering::SeqCst), 1);
        assert_eq!(worker.reads.load(Ordering::SeqCst), usize::from(!cancelled));
        if !cancelled {
            let replay = verifier
                .run(&request, &log, VerifierLimits::default(), cancel)
                .await;
            assert!(matches!(replay, Ok(VerificationOutcome::Passed(_))));
        }
        assert_eq!(worker.spawns.load(Ordering::SeqCst), 1);
        close_writer(writer).await;
    }
}

#[tokio::test]
async fn remote_sandbox_capacity_waits_and_recovers_after_cancelling_a_live_gate() {
    for (limit, mode) in [(4, "active"), (2, "pending")] {
        let dir = TempDir::new().unwrap();
        let (db, writer) = OrderUpWriteDb::open(&dir.path().join("owner.sqlite3"), 16, None)
            .await
            .unwrap();
        let db = Arc::new(db);
        let worker = Arc::new(Worker {
            mode,
            capacity: Some(limit),
            ..Default::default()
        });
        let journal = Arc::new(ObservingJournal {
            owner: OwnerJournal(db.clone()),
            observed: tokio::sync::Notify::new(),
        });
        let verifier =
            RemoteSandboxVerifier::new(worker.clone(), "isolated-verifier", journal.clone())
                .unwrap();
        let log = dir.path().join("log");
        let requests: Vec<_> = (0..=limit)
            .map(|i| request_for(&format!("gate-{i}")))
            .collect();
        let mut held = Vec::new();
        for (index, req) in requests.iter().enumerate() {
            if index == limit {
                let deferred = verifier
                    .run(
                        req,
                        &log,
                        VerifierLimits::default(),
                        CancellationToken::new(),
                    )
                    .await;
                assert!(matches!(deferred, Err(AdapterError::SandboxInfra { .. })));
                assert_eq!(worker.live(), limit);
                let (token, running): (CancellationToken, _) = held.pop().unwrap();
                token.cancel();
                assert!(matches!(running.await, Err(AdapterError::Cancelled { .. })));
                assert_eq!(worker.live(), limit - 1);
            }
            let token = CancellationToken::new();
            let mut running = verifier.run(req, &log, VerifierLimits::default(), token.clone());
            tokio::select! {
                early = &mut running => panic!("expected a live gate: {early:?}"),
                seen = tokio::time::timeout(Duration::from_secs(5), journal.observed.notified()) => seen.unwrap(),
            }
            held.push((token, running));
        }
        assert_eq!(worker.live(), limit);
        for (token, running) in held {
            token.cancel();
            assert!(matches!(running.await, Err(AdapterError::Cancelled { .. })));
        }
        assert_eq!(worker.live(), 0);
        assert_eq!(worker.deletes.load(Ordering::SeqCst), limit + 1);
        assert!(db
            .read_handle()
            .pending_sandbox_claims(PendingSandboxCursor::start())
            .await
            .unwrap()
            .is_empty());
        let records = db
            .read_handle()
            .sandbox_dispatches("verify-")
            .await
            .unwrap();
        // A refused create is journaled but never ran a verifier.
        let now = OffsetDateTime::now_utc().unix_timestamp_nanos() as i64;
        let page = order_up_db::controller_events::query_intervals(
            db.readers(),
            &order_up_db::controller_events::IntervalQuery {
                from_ns: now - 3_600_000_000_000,
                to_ns: now,
                repo: None,
                run_id: None,
                limit: None,
                now_ns: now,
                stale_after_ns: 60_000_000_000,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            page.intervals
                .iter()
                .filter(|row| row.kind == "verify")
                .count(),
            limit + 1
        );
        let outcomes: Vec<_> = records
            .into_iter()
            .map(|(_, completion)| completion.unwrap().outcome)
            .collect();
        assert_eq!(outcomes.len(), limit + 2);
        assert_eq!(
            outcomes
                .iter()
                .filter(|&&o| o == SandboxDisposition::Deferred)
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|&&o| o == SandboxDisposition::Cancelled)
                .count(),
            limit + 1
        );
        close_writer(writer).await;
    }
}

#[tokio::test]
async fn remote_sandbox_rejects_prior_dispatch_then_recovers_ambiguous_create() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("owner.sqlite3"), 16, None)
        .await
        .unwrap();
    let db = Arc::new(db);
    for mode in ["evicted", "prior", "ambiguous", "invalid"] {
        let worker = Worker::with(mode);
        let req = if mode == "invalid" {
            request_for(mode)
        } else {
            request()
        };
        let result = with_worker(worker.clone(), db.clone())
            .run(
                &req,
                &dir.path().join("log"),
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await;
        match mode {
            "invalid" => {
                assert_eq!(result.unwrap_err().status_code(), Some(422));
                assert_eq!(worker.lookups.load(Ordering::SeqCst), 0);
            }
            "ambiguous" => {
                assert!(matches!(result, Ok(VerificationOutcome::Passed(_))));
                assert_eq!(worker.lookups.load(Ordering::SeqCst), 1);
            }
            _ => assert!(matches!(result, Err(AdapterError::SandboxInfra { .. }))),
        }
        assert_eq!(worker.live(), 0);
        assert_eq!(worker.spawns.load(Ordering::SeqCst), 1);
    }
    close_writer(writer).await;
}
