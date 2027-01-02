use std::sync::atomic::AtomicBool;

use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec};
use order_up_adapters::error::{AdapterError, AdapterResult};

use super::*;

#[derive(Default)]
struct ReviewCheckFaults {
    fail_ls_tree: AtomicBool,
    fail_diff_name_only: AtomicBool,
    ls_tree_calls: AtomicUsize,
    fail_ls_tree_on_call: AtomicUsize,
    ls_tree_gate_on_call: AtomicUsize,
    ls_tree_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
}

struct FaultInjectingRunner {
    inner: TokioCommandRunner,
    faults: Arc<ReviewCheckFaults>,
}

#[async_trait]
impl CommandRunner for FaultInjectingRunner {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        if spec.program == "git" {
            let is_ls_tree = spec.args.iter().any(|arg| arg == "ls-tree");
            if is_ls_tree {
                let call = self.faults.ls_tree_calls.fetch_add(1, Ordering::SeqCst) + 1;
                let gate_on = self.faults.ls_tree_gate_on_call.load(Ordering::SeqCst);
                if gate_on != 0 && call == gate_on {
                    let gate = self.faults.ls_tree_gate.lock().unwrap().clone();
                    if let Some((started, release)) = gate {
                        started.notify_one();
                        release.notified().await;
                    }
                }
                let fail_on = self.faults.fail_ls_tree_on_call.load(Ordering::SeqCst);
                if self.faults.fail_ls_tree.load(Ordering::SeqCst)
                    || (fail_on != 0 && call == fail_on)
                {
                    return Err(AdapterError::CommandFailed {
                        program: "git".to_owned(),
                        code: Some(128),
                        stderr_tail:
                            "fatal: injected git ls-tree failure in /private/fixture-checkout"
                                .to_owned(),
                    });
                }
            }
            let is_diff_name_only = spec.args.iter().any(|arg| arg == "diff")
                && spec.args.iter().any(|arg| arg == "--name-only");
            if is_diff_name_only && self.faults.fail_diff_name_only.load(Ordering::SeqCst) {
                return Err(AdapterError::CommandFailed {
                    program: "git".to_owned(),
                    code: Some(128),
                    stderr_tail:
                        "fatal: injected git diff --name-only failure in /private/fixture-checkout"
                            .to_owned(),
                });
            }
        }
        self.inner.run(spec).await
    }

    async fn run_tail(&self, spec: CommandSpec, tail_bytes: usize) -> AdapterResult<CommandOutput> {
        self.inner.run_tail(spec, tail_bytes).await
    }
}

struct ReviewChecksHarness {
    _tmp: TempDir,
    bare_repo: PathBuf,
    state_dir: PathBuf,
    projects_file: PathBuf,
    controller: Controller,
    db: Arc<OrderUpWriteDb>,
    writer: Writer,
    github: Arc<MockGitHub>,
    paseo: Arc<MockPaseo>,
    faults: Arc<ReviewCheckFaults>,
    _db_dir: TempDir,
}

async fn setup_review_checks_harness(
    manifest: &str,
    fallback_manifest: Option<(&str, &str)>,
) -> ReviewChecksHarness {
    setup_review_checks_harness_with(manifest, fallback_manifest, MockVerifier::new(true), |_| {})
        .await
}

async fn setup_review_checks_harness_with(
    manifest: &str,
    fallback_manifest: Option<(&str, &str)>,
    verifier: MockVerifier,
    customize: impl FnOnce(&mut ControllerConfig),
) -> ReviewChecksHarness {
    let tmp = TempDir::new().unwrap();
    let bare = create_bare_seed_repo_with_manifest(tmp.path(), manifest);
    let state_dir = tmp.path().join("state");
    let inputs_dir = state_dir.join("inputs");
    std::fs::create_dir_all(&inputs_dir).unwrap();

    let mut manifest_line = String::new();
    if let Some((rel_path, content)) = fallback_manifest {
        let full = tmp.path().join(rel_path);
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&full, content).unwrap();
        manifest_line = format!("manifest = \"{rel_path}\"\n");
    }

    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        format!(
            r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual merge and rollout."
auto_open_pr = false
{manifest_line}"#
        ),
    )
    .unwrap();

    let key_file = tmp.path().join("lific.key");
    std::fs::write(&key_file, "test-key\n").unwrap();
    let metrics_path = tmp.path().join("kitchen.prom");

    let db_dir = pipeline_db_dir();
    let db_path = db_dir.path().join("runs.sqlite3");
    let (wdb, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let db = Arc::new(wdb);

    let mut repositories = BTreeMap::new();
    repositories.insert("demo".to_owned(), bare.to_string_lossy().into_owned());

    let mut config = ControllerConfig {
        state: state_dir.clone(),
        runtime: order_up_core::config::RuntimeMode::Local,
        linear: None,
        lific_url: Some("http://127.0.0.1:1".to_owned()),
        key_file: Some(key_file),
        owner: "operator".to_owned(),
        report_project: "LAB".to_owned(),
        default_task_project: Some("LAB".to_owned()),
        host_alias: None,
        public_url: None,
        limits: Limits::default(),
        live_environments: vec!["production".to_owned()],
        metrics_path: Some(metrics_path),
        ntfy: None,
        buzz: None,
        pr_repair_after: BTreeMap::new(),
        repositories,
        projects_file: Some(projects_file.clone()),
        deployment_sources_file: None,
        monitoring_file: None,
        agents_policy_file: None,
        types_dir: None,
        min_free_disk_bytes: 0,
        signing_key: None,
        builder_slot_helper: None,
        tick_seconds: 1,
        land_batch_size: 1,
        land_coalesce_secs: 0,
        land_speculative_lanes: 1,
        land_flaky_retries: 1,
        land_exec_error_retries: order_up_core::land_queue::DEFAULT_EXEC_ERROR_RETRIES,
        land_conflict_recoveries: order_up_core::land_queue::DEFAULT_CONFLICT_RECOVERIES,
        github_write_enabled: false,
        land_dry_run: false,
        remote_ci_require_checks: false,
        remote_ci_required_actions_check: None,
        remote_verifier: Default::default(),
        remote_verifier_template: None,
        sandbox_templates: BTreeMap::new(),
        max_concurrent_verifiers: order_up_controller::config::DEFAULT_MAX_CONCURRENT_VERIFIERS,
        artifact_proxy_url: None,
        artifact_hmac_key_file: None,
        mirror_push_url: None,
        status_per_stage: false,
        buzz_agents_file: None,
        provider_families: BTreeMap::new(),
        remote_paseo_cwd: None,
        remote_paseo_workspace: None,
        cluster: None,
        builder_watcher: None,
        expediter: None,
        expediter_stall_inspections: false,
        plugin_dir: None,
        paseo_npm_url: None,
        recovery_policy: order_up_controller::RecoveryPolicy::default(),
        loop_guard: order_up_controller::LoopGuardPolicy::default(),
        review_fanout: order_up_controller::ReviewFanoutPolicy::default(),
        worktree_hygiene: order_up_controller::WorktreeHygieneConfig::default(),
        nightly_interval_secs: order_up_core::nightly::DEFAULT_NIGHTLY_INTERVAL_SECS,
        dreams_scheduler_enabled: true,
        quality_scorers_enabled: false,
        job_events: None,
        external_feedback: Default::default(),
        workflow_proposals: Default::default(),
    };
    customize(&mut config);

    let issue = Issue {
        id: 92,
        identifier: "LAB-92".to_owned(),
        project_id: 1,
        title: "Add mul helper with unit test".to_owned(),
        description: Some(
            "Add a pure `pub fn mul(a: i32, b: i32) -> i32` function and unit test without removing existing tests."
                .to_owned(),
        ),
        status: "todo".to_owned(),
        seq: Some(1),
        source: None,
        labels: Vec::new(),
        waits: Vec::new(),
        extra: Map::new(),
    };

    let tracker = Arc::new(MockTracker::new(issue));
    let github = Arc::new(MockGitHub::new());
    *github.bare_repo.lock().unwrap() = Some(bare.clone());
    let paseo = Arc::new(MockPaseo::new(CoderBehavior::AddFeatureAndTest));
    let verifier = Arc::new(verifier);
    let faults = Arc::new(ReviewCheckFaults::default());
    let runner: Arc<dyn CommandRunner> = Arc::new(FaultInjectingRunner {
        inner: TokioCommandRunner::new(),
        faults: Arc::clone(&faults),
    });
    let git = GitOps::new(runner.clone());
    let channel = Arc::new(CapturingChannel::new());

    let deps = ControllerDeps {
        config: Arc::new(config),
        db: db.clone(),
        tracker,
        github: github.clone(),
        paseo: paseo.clone(),
        verifier,
        git,
        runner,
        channels: vec![channel],
        inputs_dir: Arc::from(inputs_dir),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    };

    ReviewChecksHarness {
        _tmp: tmp,
        bare_repo: bare,
        state_dir,
        projects_file,
        controller: Controller::new(deps),
        db,
        writer,
        github,
        paseo,
        faults,
        _db_dir: db_dir,
    }
}

async fn advance_to_review_queued(h: &ReviewChecksHarness) -> String {
    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    for _ in 0..12 {
        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        if row.stage == "review_queued" {
            return run_id;
        }
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
    }
    let final_row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    panic!(
        "run {run_id} did not reach review_queued (stage={}, summary={})",
        final_row.stage, final_row.summary
    );
}

async fn seed_pr_review_queued_run(h: &ReviewChecksHarness, run_id: &str) {
    let profile_hash = h
        .controller
        .config()
        .load_registry()
        .targets
        .get("demo")
        .unwrap()
        .digest();
    let work_dir = h.state_dir.join("work").join(run_id).join("1");
    std::fs::create_dir_all(work_dir.parent().unwrap()).unwrap();
    git_cmd(
        work_dir.parent().unwrap(),
        &[
            "clone",
            h.bare_repo.to_str().unwrap(),
            work_dir.to_str().unwrap(),
        ],
    );
    let base = git_stdout(&work_dir, &["rev-parse", "HEAD"]);
    std::fs::write(
        work_dir.join("src/lib.rs"),
        "pub fn add(a: i32, b: i32) -> i32 { a + b }\npub fn mul(a: i32, b: i32) -> i32 { a * b }\n",
    )
    .unwrap();
    git_cmd(&work_dir, &["add", "src/lib.rs"]);
    git_cmd(&work_dir, &["commit", "-m", "candidate change"]);
    let head = git_stdout(&work_dir, &["rev-parse", "HEAD"]);
    let tree = git_stdout(&work_dir, &["rev-parse", "HEAD^{tree}"]);

    h.db.insert_run(order_up_db::InsertRunRequest {
        run_id: Some(run_id.to_owned()),
        issue_id: 9201,
        identifier: "LAB-9201".to_owned(),
        title: "Read-only PR review".to_owned(),
        instructions: "Review candidate change".to_owned(),
        fingerprint: format!("fp-{run_id}"),
        target_id: "demo".to_owned(),
        profile_hash,
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: Some(
            json!({
                "inputs": {
                    "kind": order_up_core::lessons::PR_REVIEW_TASK,
                    "pr_number": 44
                }
            })
            .to_string(),
        ),
        feedback_parent: None,
        attach_kind: None,
        initial_stage: "review_queued".to_owned(),
        initial_summary: "Ready for review".to_owned(),
    })
    .await
    .unwrap();
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run_id.to_owned(),
        base: Some(base.clone()),
        head: Some(head),
        tree: Some(tree),
        ..Default::default()
    })
    .await
    .unwrap();
    h.db.record_coding_session(order_up_db::RecordCodingSessionRequest {
        run_id: run_id.to_owned(),
        attempt: 1,
        session: Uuid::new_v4().to_string(),
        base,
        bundle: "bundle".to_owned(),
        provider: "claude".to_owned(),
        model: "claude-sonnet-4-6".to_owned(),
        preferences_json: "{}".to_owned(),
        deadline_unix: 0.0,
        agent_id: None,
        coder_family: Some("anthropic".to_owned()),
    })
    .await
    .unwrap();
}

const MANIFEST_WITH_SRC_CHECK: &str = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[[review_checks]]
id = "no-unsafe-math"
paths = ["src/**"]
check = "Verify integer arithmetic cannot silently overflow."
why = "Prevents arithmetic regressions in core helpers."
"#;

const MANIFEST_WITH_DOCS_CHECK: &str = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[[review_checks]]
id = "docs-links-only"
paths = ["docs/**"]
check = "Verify all documentation links resolve."
why = "Keeps documentation links valid."
"#;

const MANIFEST_NO_CHECKS: &str = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]
"#;

const MALFORMED_MANIFEST: &str = r#"version = 2

[[review_checks]]
id = "INVALID ID WITH SPACES"
paths = ["src/**"]
check = "bad"
why = "bad"
"#;

// Check both the persisted summary and the notices queued for the tracker.
async fn assert_safe_refusal(
    h: &ReviewChecksHarness,
    run: &order_up_core::model::RunRow,
    category: &str,
) {
    assert_eq!(run.stage, "needs_you");
    assert!(run.summary.contains(category), "{}", run.summary);
    assert!(run.summary.contains("review checks"));
    let outbox = h.db.list_unsent_outbox(100).await.unwrap();
    if run.issue_id > 0 {
        assert!(
            outbox.iter().any(|entry| {
                entry.issue_id == run.issue_id && entry.content.contains(&run.summary)
            }),
            "the tracker must receive the actionable refusal"
        );
    } else {
        assert!(
            outbox.is_empty(),
            "trackerless reviews must not post notices"
        );
    }
    for text in std::iter::once(&run.summary).chain(outbox.iter().map(|entry| &entry.content)) {
        for private in [
            "injected git",
            "/private/fixture-checkout",
            "manifests/demo.toml",
            h.projects_file.parent().unwrap().to_str().unwrap(),
            "projects.toml",
            "INVALID ID WITH SPACES",
            "review_checks[0]",
            "TOML parse error",
            "broken toml",
        ] {
            assert!(
                !text.contains(private),
                "internal diagnostics escaped the review boundary"
            );
        }
    }
}

#[tokio::test]
async fn unreadable_base_manifest_fails_closed_before_review() {
    let h = setup_review_checks_harness(MANIFEST_WITH_SRC_CHECK, None).await;
    let run_id = advance_to_review_queued(&h).await;

    // Inject a git ls-tree failure right before review runs.
    h.faults.fail_ls_tree.store(true, Ordering::SeqCst);

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    h.controller
        .pipeline_context()
        .step_run(&row, CancellationToken::new())
        .await
        .unwrap();

    let after =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after.stage, "needs_you",
        "unreadable base manifest must block review instead of accepting zero checks; summary={}",
        after.summary
    );
    assert_safe_refusal(&h, &after, "Base-branch stage policy").await;
    assert!(
        h.paseo.review_prompts.lock().unwrap().is_empty(),
        "reviewer must not be launched when base manifest cannot be read"
    );
    assert!(
        h.paseo.review_schemas.lock().unwrap().is_empty(),
        "no review schema may be issued when base manifest cannot be read"
    );
    assert!(
        h.db.rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty(),
        "no review round may be recorded or accepted"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn malformed_base_manifest_fails_closed_before_review() {
    let h = setup_review_checks_harness(MALFORMED_MANIFEST, None).await;
    let run_id = Uuid::new_v4().to_string();
    seed_pr_review_queued_run(&h, &run_id).await;

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    h.controller
        .pipeline_context()
        .step_run(&row, CancellationToken::new())
        .await
        .unwrap();

    let after =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after.stage, "needs_you",
        "malformed base manifest must block review instead of accepting zero checks; summary={}",
        after.summary
    );
    assert_safe_refusal(&h, &after, "Base-branch stage policy").await;
    assert!(
        h.paseo.review_prompts.lock().unwrap().is_empty(),
        "reviewer must not be launched when base manifest is malformed"
    );
    assert!(
        h.db.rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty(),
        "no review round may be recorded or accepted"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn failed_diff_name_only_fails_closed_before_review() {
    let h = setup_review_checks_harness(MANIFEST_WITH_SRC_CHECK, None).await;
    let run_id = advance_to_review_queued(&h).await;

    // Inject a git diff --name-only failure right before review runs.
    h.faults.fail_diff_name_only.store(true, Ordering::SeqCst);

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    h.controller
        .pipeline_context()
        .step_run(&row, CancellationToken::new())
        .await
        .unwrap();

    let after =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after.stage, "needs_you",
        "failed diff_name_only must block review when base review_checks exist; summary={}",
        after.summary
    );
    assert_safe_refusal(&h, &after, "changed paths").await;
    assert!(
        h.paseo.review_prompts.lock().unwrap().is_empty(),
        "reviewer must not be launched when changed paths cannot be read"
    );
    assert!(
        h.paseo.review_schemas.lock().unwrap().is_empty(),
        "no review schema may be issued when changed paths cannot be read"
    );
    assert!(
        h.db.rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty(),
        "no review round may be recorded or accepted"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn matching_paths_enforces_required_checks_and_rejects_incomplete_checklist() {
    // Sub-case A: reviewer returns a passing verdict omitting the required check -> rejected.
    {
        let h = setup_review_checks_harness(MANIFEST_WITH_SRC_CHECK, None).await;
        let run_id = advance_to_review_queued(&h).await;

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            after.stage, "needs_you",
            "incomplete checklist verdict must never be accepted; summary={}",
            after.summary
        );
        assert!(
            after.summary.contains("missing review_checks"),
            "expected missing review_checks rejection, got: {}",
            after.summary
        );
        assert!(
            h.db.rounds_for_run_kind(&run_id, "review")
                .await
                .unwrap()
                .is_empty(),
            "incomplete checklist must not record an accepted review round"
        );

        let prompts = h.paseo.review_prompts.lock().unwrap().clone();
        assert_eq!(prompts.len(), 1);
        assert!(prompts[0].contains("## Triggered review checks"));
        assert!(prompts[0].contains("[no-unsafe-math]"));

        let schemas = h.paseo.review_schemas.lock().unwrap().clone();
        assert_eq!(schemas.len(), 1);
        let required_checks = schemas[0]["properties"]["review_checks"]["required"]
            .as_array()
            .expect("schema must require review_checks.no-unsafe-math");
        assert!(required_checks.contains(&json!("no-unsafe-math")));

        close_writer(h.writer).await;
    }

    // Sub-case B: reviewer returns only 1 of 2 triggered checks (partial checklist) -> rejected.
    {
        let two_checks_manifest = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[[review_checks]]
id = "no-unsafe-math"
paths = ["src/**"]
check = "Verify integer arithmetic cannot silently overflow."
why = "Prevents arithmetic regressions in core helpers."

[[review_checks]]
id = "preserve-public-api"
paths = ["src/**"]
check = "Verify existing public functions keep their signature."
why = "Prevents breaking callers."
"#;
        let h = setup_review_checks_harness(two_checks_manifest, None).await;
        *h.paseo.review_verdict.lock().unwrap() = Some(json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "All tests preserved."
            },
            "within_task_scope": true,
            "review_checks": {
                "no-unsafe-math": {
                    "result": "pass",
                    "proof": "mul helper is pure."
                }
            }
        }));
        let run_id = advance_to_review_queued(&h).await;
        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            after.stage, "needs_you",
            "partially incomplete checklist must never be accepted; summary={}",
            after.summary
        );
        assert!(
            after.summary.contains("review_checks key mismatch"),
            "expected review_checks key mismatch rejection, got: {}",
            after.summary
        );
        assert!(
            h.db.rounds_for_run_kind(&run_id, "review")
                .await
                .unwrap()
                .is_empty(),
            "partially incomplete checklist must not record an accepted review round"
        );

        close_writer(h.writer).await;
    }

    // Sub-case C: reviewer returns the complete required checklist -> accepted & hits recorded.
    {
        let h = setup_review_checks_harness(MANIFEST_WITH_SRC_CHECK, None).await;
        *h.paseo.review_verdict.lock().unwrap() = Some(json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "All tests preserved."
            },
            "within_task_scope": true,
            "review_checks": {
                "no-unsafe-math": {
                    "result": "pass",
                    "proof": "mul helper is pure and covered by unit test."
                }
            }
        }));
        let run_id = advance_to_review_queued(&h).await;

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(after.stage, "ready", "summary={}", after.summary);
        let rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
        assert_eq!(rounds.len(), 1);
        assert_eq!(rounds[0].outcome.as_deref(), Some("pass"));

        let hits =
            h.db.read_handle()
                .list_review_check_hits(Some("demo"), 50)
                .await
                .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].check_id, "no-unsafe-math");
        assert_eq!(hits[0].trigger_count, 1);
        assert_eq!(hits[0].fail_count, 0);

        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn nonmatching_paths_and_valid_no_check_repositories_succeed() {
    // Sub-case A: in-tree manifest with review_checks for `docs/**`, diff touches only `src/lib.rs`.
    {
        let h = setup_review_checks_harness(MANIFEST_WITH_DOCS_CHECK, None).await;
        let run_id = advance_to_review_queued(&h).await;

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(after.stage, "ready", "summary={}", after.summary);
        let prompts = h.paseo.review_prompts.lock().unwrap().clone();
        assert_eq!(prompts.len(), 1);
        assert!(!prompts[0].contains("## Triggered review checks"));
        let schemas = h.paseo.review_schemas.lock().unwrap().clone();
        assert!(schemas[0]["properties"].get("review_checks").is_none());

        let hits =
            h.db.read_handle()
                .list_review_check_hits(Some("demo"), 50)
                .await
                .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].check_id, "docs-links-only");
        assert_eq!(hits[0].trigger_count, 0);

        close_writer(h.writer).await;
    }

    // Sub-case B: genuinely absent manifest (no in-tree `.order-up.toml`, no fallback).
    {
        let h = setup_review_checks_harness("", None).await;
        let run_id = Uuid::new_v4().to_string();
        seed_pr_review_queued_run(&h, &run_id).await;

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(after.stage, "done", "summary={}", after.summary);
        let rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
        assert_eq!(rounds.len(), 1);
        assert_eq!(rounds[0].outcome.as_deref(), Some("pass"));
        let schemas = h.paseo.review_schemas.lock().unwrap().clone();
        assert_eq!(schemas.len(), 1);
        assert!(schemas[0]["properties"].get("review_checks").is_none());

        close_writer(h.writer).await;
    }

    // Sub-case C: valid in-tree manifest declaring zero `[[review_checks]]`.
    {
        let h = setup_review_checks_harness(MANIFEST_NO_CHECKS, None).await;
        let run_id = advance_to_review_queued(&h).await;

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(after.stage, "ready", "summary={}", after.summary);
        let rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
        assert_eq!(rounds.len(), 1);
        assert_eq!(rounds[0].outcome.as_deref(), Some("pass"));
        let schemas = h.paseo.review_schemas.lock().unwrap().clone();
        assert_eq!(schemas.len(), 1);
        assert!(schemas[0]["properties"].get("review_checks").is_none());

        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn fallback_manifest_enforces_checks_and_fails_closed_when_unreadable_or_malformed() {
    let fallback_src = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[[review_checks]]
id = "fallback-guard"
paths = ["src/**"]
check = "Verify fallback review policy is enforced."
why = "Out-of-tree target manifests must enforce review_checks."
"#;

    // Sub-case A: valid fallback manifest matching path rejects incomplete checklist, accepts complete checklist.
    {
        let h = setup_review_checks_harness("", Some(("manifests/demo.toml", fallback_src))).await;
        let run_id = advance_to_review_queued(&h).await;

        // Default MockPaseo verdict omits `review_checks` -> rejected.
        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        let rejected =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(rejected.stage, "needs_you", "summary={}", rejected.summary);
        assert!(rejected.summary.contains("missing review_checks"));
        assert!(h
            .db
            .rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty());

        let schemas = h.paseo.review_schemas.lock().unwrap().clone();
        assert_eq!(schemas.len(), 1);
        assert!(schemas[0]["properties"]["review_checks"]["required"]
            .as_array()
            .unwrap()
            .contains(&json!("fallback-guard")));

        close_writer(h.writer).await;
    }

    {
        let h = setup_review_checks_harness("", Some(("manifests/demo.toml", fallback_src))).await;
        *h.paseo.review_verdict.lock().unwrap() = Some(json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "All tests preserved."
            },
            "within_task_scope": true,
            "review_checks": {
                "fallback-guard": {
                    "result": "pass",
                    "proof": "Fallback manifest check evaluated and passed."
                }
            }
        }));
        let run_id = advance_to_review_queued(&h).await;
        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        let accepted =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(accepted.stage, "ready", "summary={}", accepted.summary);

        close_writer(h.writer).await;
    }

    // Sub-case B: valid fallback manifest with non-matching path succeeds cleanly.
    {
        let h = setup_review_checks_harness(
            "",
            Some(("manifests/demo.toml", MANIFEST_WITH_DOCS_CHECK)),
        )
        .await;
        let run_id = advance_to_review_queued(&h).await;
        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        let accepted =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(accepted.stage, "ready", "summary={}", accepted.summary);

        close_writer(h.writer).await;
    }

    // Sub-case C: deleted/unreadable fallback manifest right before review fails closed.
    {
        let h = setup_review_checks_harness("", Some(("manifests/demo.toml", fallback_src))).await;
        let run_id = advance_to_review_queued(&h).await;
        let fallback_path = h
            .projects_file
            .parent()
            .unwrap()
            .join("manifests/demo.toml");
        std::fs::remove_file(&fallback_path).unwrap();

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            after.stage, "needs_you",
            "deleted fallback manifest must fail closed; summary={}",
            after.summary
        );
        assert_safe_refusal(&h, &after, "unreadable").await;
        assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
        assert!(h
            .db
            .rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty());

        close_writer(h.writer).await;
    }

    // Sub-case D: malformed fallback manifest right before review fails closed.
    {
        let h = setup_review_checks_harness("", Some(("manifests/demo.toml", fallback_src))).await;
        let run_id = advance_to_review_queued(&h).await;
        let fallback_path = h
            .projects_file
            .parent()
            .unwrap()
            .join("manifests/demo.toml");
        std::fs::write(&fallback_path, MALFORMED_MANIFEST).unwrap();

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            after.stage, "needs_you",
            "malformed fallback manifest must fail closed; summary={}",
            after.summary
        );
        assert_safe_refusal(&h, &after, "Base-branch stage policy").await;
        assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
        assert!(h
            .db
            .rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty());

        close_writer(h.writer).await;
    }

    // Sub-case E: malformed in-tree manifest fails closed even when a valid fallback is configured.
    {
        let h = setup_review_checks_harness(
            MALFORMED_MANIFEST,
            Some(("manifests/demo.toml", fallback_src)),
        )
        .await;
        let run_id = Uuid::new_v4().to_string();
        seed_pr_review_queued_run(&h, &run_id).await;

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            after.stage, "needs_you",
            "malformed in-tree manifest must not fall back or accept zero checks; summary={}",
            after.summary
        );
        assert_safe_refusal(&h, &after, "Base-branch stage policy").await;
        assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
        assert!(h
            .db
            .rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty());

        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn fallback_manifest_policy_drift_after_verification_fails_closed() {
    let fallback_src = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[[review_checks]]
id = "fallback-guard"
paths = ["src/**"]
check = "Verify fallback review policy is enforced."
why = "Out-of-tree target manifests must enforce review_checks."
"#;

    let h = setup_review_checks_harness("", Some(("manifests/demo.toml", fallback_src))).await;
    let run_id = advance_to_review_queued(&h).await;

    // Mutate the out-of-tree fallback manifest AFTER verification to drop `[[review_checks]]`
    // while keeping valid TOML and identical stages.
    let fallback_path = h
        .projects_file
        .parent()
        .unwrap()
        .join("manifests/demo.toml");
    std::fs::write(&fallback_path, MANIFEST_NO_CHECKS).unwrap();

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    h.controller
        .pipeline_context()
        .step_run(&row, CancellationToken::new())
        .await
        .unwrap();

    let after =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after.stage, "needs_you",
        "fallback policy drift after verification must fail closed instead of accepting zero checks; summary={}",
        after.summary
    );
    assert_safe_refusal(&h, &after, "stage policy changed after packaging").await;
    assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
    assert!(h
        .db
        .rounds_for_run_kind(&run_id, "review")
        .await
        .unwrap()
        .is_empty());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn corrupt_or_unenrolled_target_registry_fails_closed_before_review() {
    let fallback_src = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[[review_checks]]
id = "fallback-guard"
paths = ["src/**"]
check = "Verify fallback review policy is enforced."
why = "Out-of-tree target manifests must enforce review_checks."
"#;

    // Sub-case A: corrupt projects.toml right before review -> strict registry load fails closed.
    {
        let h = setup_review_checks_harness("", Some(("manifests/demo.toml", fallback_src))).await;
        let run_id = advance_to_review_queued(&h).await;
        std::fs::write(&h.projects_file, "version = [broken toml").unwrap();

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            after.stage, "needs_you",
            "corrupt target registry must fail closed before review; summary={}",
            after.summary
        );
        assert_safe_refusal(&h, &after, "target registry").await;
        assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
        assert!(h
            .db
            .rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty());

        close_writer(h.writer).await;
    }

    // Sub-case B: target removed from projects.toml right before review -> fails closed.
    {
        let h = setup_review_checks_harness("", Some(("manifests/demo.toml", fallback_src))).await;
        let run_id = advance_to_review_queued(&h).await;
        std::fs::write(
            &h.projects_file,
            r#"version = 2

[targets.other]
name = "Other"
project = "LAB"
repository = "example/other"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual merge and rollout."
auto_open_pr = false
"#,
        )
        .unwrap();

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            after.stage, "needs_you",
            "unenrolled target must fail closed instead of dropping fallback manifest; summary={}",
            after.summary
        );
        assert_safe_refusal(&h, &after, "not enrolled").await;
        assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
        assert!(h
            .db
            .rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty());

        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn carry_forward_forces_fresh_review_when_required_checks_added_and_allows_when_covered() {
    let fallback_with_check = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[[review_checks]]
id = "fallback-guard"
paths = ["src/**", "fixture-private-path/**"]
check = "Verify fallback review policy is enforced for fixture-private-rule."
why = "Keep the guard for token=fixture-private-rationale"
"#;
    let fallback_tightened_check = r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[[review_checks]]
id = "fallback-guard"
paths = ["src/**", "fixture-private-path/**"]
check = "Verify fallback review policy AND check integer overflow bounds."
why = "Keep the guard for token=fixture-private-rationale"
"#;

    let h = setup_review_checks_harness_with(
        "",
        Some(("manifests/demo.toml", MANIFEST_NO_CHECKS)),
        MockVerifier::new(true),
        |cfg| {
            cfg.limits.max_attempts = 6;
        },
    )
    .await;
    let fallback_path = h
        .projects_file
        .parent()
        .unwrap()
        .join("manifests/demo.toml");

    // Attempt 1: valid fallback manifest with zero review_checks -> review passes cleanly.
    let run_id = advance_to_review_queued(&h).await;
    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    h.controller
        .pipeline_context()
        .step_run(&row, CancellationToken::new())
        .await
        .unwrap();
    let after1 =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after1.stage, "ready",
        "attempt 1 summary={}",
        after1.summary
    );
    assert_eq!(h.paseo.review_prompts.lock().unwrap().len(), 1);

    // Advance `main` on a disjoint file AND add a required `[[review_checks]]` to the fallback manifest.
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "README.md",
        "# Disjoint update 1\n",
        "docs: disjoint advance 1",
    );
    std::fs::write(&fallback_path, fallback_with_check).unwrap();

    async fn retry_after_ready(h: &ReviewChecksHarness, run_id: &str) {
        let cur = h.db.read_handle().run_by_id(run_id).await.unwrap().unwrap();
        if cur.stage == "ready" {
            h.db.record_run_event(order_up_db::RecordRunEventRequest {
                run_id: run_id.to_owned(),
                stage: "needs_you".to_owned(),
                summary: "Rebase requested after base advanced.".to_owned(),
                stamp: None,
                notice: None,
                emit_outbox: false,
            })
            .await
            .unwrap();
        }
        h.controller
            .handle_rpc(json!({"action": "retry", "run_id": run_id}))
            .await
            .unwrap();
    }

    // Attempt 2: identical patch rebased onto newer `main`. With the default verdict (no `review_checks`),
    // CarryForward MUST NOT reuse attempt 1's check-less verdict; it must force fresh review, which
    // rejects the incomplete verdict.
    retry_after_ready(&h, &run_id).await;
    for _ in 0..12 {
        let cur =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        if cur.stage == "review_queued" {
            break;
        }
        h.controller
            .pipeline_context()
            .step_run(&cur, CancellationToken::new())
            .await
            .unwrap();
    }
    let row2 =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(row2.stage, "review_queued", "summary={}", row2.summary);
    h.controller
        .pipeline_context()
        .step_run(&row2, CancellationToken::new())
        .await
        .unwrap();
    let after2 =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after2.stage, "needs_you",
        "attempt 2 must force fresh review and reject incomplete verdict rather than carrying forward; summary={}",
        after2.summary
    );
    assert!(after2.summary.contains("missing review_checks"));
    assert_eq!(
        h.paseo.review_prompts.lock().unwrap().len(),
        2,
        "attempt 2 must launch a fresh review with the newly added check"
    );

    // Attempt 3: the receipt must bind the definitions without persisting their text.
    *h.paseo.review_verdict.lock().unwrap() = Some(json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "All tests preserved."
        },
        "within_task_scope": true,
        "review_checks": {
            "fallback-guard": {
                "result": "pass",
                "proof": "Verified against fallback-guard."
            }
        }
    }));
    retry_after_ready(&h, &run_id).await;
    for _ in 0..16 {
        let cur =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        if cur.stage == "ready" {
            break;
        }
        h.controller
            .pipeline_context()
            .step_run(&cur, CancellationToken::new())
            .await
            .unwrap();
    }
    let after3 =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after3.stage, "ready",
        "attempt 3 summary={}",
        after3.summary
    );
    assert_eq!(h.paseo.review_prompts.lock().unwrap().len(), 3);
    let detail =
        h.db.passing_review_detail(&run_id, after3.attempt, after3.head.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
    assert!(!detail.contains("fixture-private-"));
    let receipt: Value = serde_json::from_str(&detail).unwrap();
    assert!(receipt.get("triggered_review_checks").is_none());
    let digest = receipt["triggered_review_checks_sha256"].as_str().unwrap();
    assert_eq!(digest.len(), 64);
    assert!(digest.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(
        receipt["verdict"]["review_checks"]["fallback-guard"]["result"],
        "pass"
    );
    let hits =
        h.db.read_handle()
            .list_review_check_hits(Some("demo"), 50)
            .await
            .unwrap();
    assert_eq!(hits.len(), 1);
    assert!(!hits[0].why.contains("fixture-private-rationale"));
    assert!(hits[0].why.contains("[REDACTED]"));

    // Attempt 4: disjoint `main` advance with IDENTICAL `fallback-guard` check -> CarryForward succeeds
    // with zero additional review launches!
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "NOTES.md",
        "# Disjoint update 2\n",
        "docs: disjoint advance 2",
    );
    retry_after_ready(&h, &run_id).await;
    for _ in 0..16 {
        let cur =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        if cur.stage == "ready" {
            break;
        }
        h.controller
            .pipeline_context()
            .step_run(&cur, CancellationToken::new())
            .await
            .unwrap();
    }
    let after4 =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after4.stage, "ready",
        "attempt 4 summary={}",
        after4.summary
    );
    assert!(
        after4.summary.contains("carried forward"),
        "expected carry-forward when exact triggered checks were already covered; summary={}",
        after4.summary
    );
    assert_eq!(
        h.paseo.review_prompts.lock().unwrap().len(),
        3,
        "attempt 4 must carry forward without launching a new review"
    );
    let carried =
        h.db.passing_review_detail(&run_id, after4.attempt, after4.head.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
    assert!(carried.contains(digest));
    assert!(!carried.contains("fixture-private-"));

    // Attempt 5: tighten `fallback-guard` check wording on another disjoint advance ->
    // CarryForward MUST be declined and fresh review must launch.
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "CHANGELOG.md",
        "# Disjoint update 3\n",
        "docs: disjoint advance 3",
    );
    std::fs::write(&fallback_path, fallback_tightened_check).unwrap();
    retry_after_ready(&h, &run_id).await;
    for _ in 0..16 {
        let cur =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        if cur.stage == "ready" {
            break;
        }
        h.controller
            .pipeline_context()
            .step_run(&cur, CancellationToken::new())
            .await
            .unwrap();
    }
    let after5 =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after5.stage, "ready",
        "attempt 5 summary={}",
        after5.summary
    );
    assert!(
        !after5.summary.contains("carried forward"),
        "tightened check definition must force fresh review; summary={}",
        after5.summary
    );
    assert_eq!(
        h.paseo.review_prompts.lock().unwrap().len(),
        4,
        "attempt 5 must launch a fresh review when check text changed"
    );
    let updated =
        h.db.passing_review_detail(&run_id, after5.attempt, after5.head.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
    let updated: Value = serde_json::from_str(&updated).unwrap();
    assert_ne!(
        updated["triggered_review_checks_sha256"].as_str().unwrap(),
        digest
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn concurrent_remote_verify_and_review_fails_closed_before_and_after_verify_completes() {
    // Helper to prepare a remote ForgeCi candidate at `verification_queued`.
    async fn setup_remote_at_verification_queued(
        verifier: MockVerifier,
    ) -> (ReviewChecksHarness, String, String) {
        let h = setup_review_checks_harness_with(MANIFEST_WITH_SRC_CHECK, None, verifier, |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.remote_verifier = order_up_controller::config::RemoteVerifier::ForgeCi;
        })
        .await;
        let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let head = push_file_commit(
            &h.bare_repo,
            "order-up/concurrent-review-checks",
            Some(&base),
            "src/parallel.rs",
            "pub fn double(x: i32) -> i32 { x * 2 }\n",
            "feat: add double helper",
        );
        *h.github.head_sha.lock().unwrap() = head.clone();
        *h.paseo.remote_candidate.lock().unwrap() =
            Some(order_up_adapters::paseo::RemoteCandidateRef {
                head: head.clone(),
                branch: "order-up/concurrent-review-checks".into(),
                pr_url: Some("https://github.com/example/demo/pull/144".into()),
            });
        let queued = h
            .controller
            .handle_rpc(json!({
                "action": "enqueue_run",
                "target_id": "demo",
                "title": "Concurrent review checks test",
                "instructions": "Add a pure double helper and verify the change."
            }))
            .await
            .unwrap();
        let run_id = queued["run_id"].as_str().unwrap().to_owned();
        for _ in 0..8 {
            let cur =
                h.db.read_handle()
                    .run_by_id(&run_id)
                    .await
                    .unwrap()
                    .unwrap();
            if cur.stage == "verification_queued" {
                break;
            }
            h.controller
                .pipeline_context()
                .step_run(&cur, CancellationToken::new())
                .await
                .unwrap();
        }
        let cur =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(cur.stage, "verification_queued", "summary={}", cur.summary);
        (h, run_id, head)
    }

    // Sub-case A: review evidence resolution fails BEFORE verification finishes ->
    // cancels in-flight verification and lands in `needs_you` with zero review launches/rounds.
    {
        let verify_started = Arc::new(tokio::sync::Notify::new());
        let verify_release = Arc::new(tokio::sync::Notify::new());
        let verifier = MockVerifier::new(true)
            .with_verification_gate(verify_started.clone(), verify_release.clone());
        let (h, run_id, head) = setup_remote_at_verification_queued(verifier).await;

        // Reset counter before `step_verify`: call #1 is `step_verify`'s own base manifest read,
        // call #2 is `execute_fresh_review`'s `resolve_triggered_review_checks`.
        h.faults.ls_tree_calls.store(0, Ordering::SeqCst);
        h.faults.fail_ls_tree_on_call.store(2, Ordering::SeqCst);

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        let ctx = h.controller.pipeline_context();
        tokio::time::timeout(
            Duration::from_secs(5),
            ctx.step_run(&row, CancellationToken::new()),
        )
        .await
        .expect("concurrent review error must cancel verification instead of hanging")
        .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(after.stage, "needs_you", "summary={}", after.summary);
        assert_safe_refusal(&h, &after, "Base-branch stage policy").await;
        assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
        assert!(h
            .db
            .rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty());
        assert!(
            h.db.full_verification_pass_detail(&run_id, 1, &head)
                .await
                .unwrap()
                .is_none(),
            "cancelled verification must not be recorded as passed"
        );

        close_writer(h.writer).await;
    }

    // Sub-case B: verification finishes `Passed` BEFORE review evidence resolution fails ->
    // records verification pass, then fails review into `needs_you` with zero review launches/rounds.
    {
        let verify_started = Arc::new(tokio::sync::Notify::new());
        let verify_release = Arc::new(tokio::sync::Notify::new());
        let ls_tree_started = Arc::new(tokio::sync::Notify::new());
        let ls_tree_release = Arc::new(tokio::sync::Notify::new());
        let verifier = MockVerifier::new(true)
            .with_verification_gate(verify_started.clone(), verify_release.clone());
        let (h, run_id, head) = setup_remote_at_verification_queued(verifier).await;

        h.faults.ls_tree_calls.store(0, Ordering::SeqCst);
        h.faults.ls_tree_gate_on_call.store(2, Ordering::SeqCst);
        h.faults.fail_ls_tree_on_call.store(2, Ordering::SeqCst);
        *h.faults.ls_tree_gate.lock().unwrap() =
            Some((ls_tree_started.clone(), ls_tree_release.clone()));

        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        let ctx = h.controller.pipeline_context();
        let step_task = tokio::spawn(async move {
            ctx.step_run(&row, CancellationToken::new()).await.unwrap();
        });

        // Wait until BOTH verification and concurrent review's manifest read are in flight.
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(verify_started.notified(), ls_tree_started.notified());
        })
        .await
        .expect("both verification and concurrent review must be in flight");

        // Let verification pass FIRST, give the select loop time to record `verify_res = Some(Passed)`,
        // then release the review manifest read to fail.
        verify_release.notify_one();
        tokio::time::sleep(Duration::from_millis(80)).await;
        ls_tree_release.notify_one();

        tokio::time::timeout(Duration::from_secs(5), step_task)
            .await
            .expect("concurrent step should complete promptly")
            .unwrap();

        let after =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(after.stage, "needs_you", "summary={}", after.summary);
        assert_safe_refusal(&h, &after, "Base-branch stage policy").await;
        assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
        assert!(h
            .db
            .rounds_for_run_kind(&run_id, "review")
            .await
            .unwrap()
            .is_empty());
        assert!(
            h.db.full_verification_pass_detail(&run_id, 1, &head)
                .await
                .unwrap()
                .is_some(),
            "verification that completed before review failed must have its pass evidence recorded"
        );

        close_writer(h.writer).await;
    }
}
