//! Integration tests for fail-closed PR observation refresh invalidation,
//! persistence-failure handling, same-second conflict invalidation, and clean
//! recovery through [`order_up_controller::pr_watch::watch_open_prs`] into the
//! Expediter read/evaluation boundary.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use async_trait::async_trait;
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::github::{
    BranchPrMatch, CheckRunSummary, CiFailureReason, CreateDraftPrRequest, FlakyTestMatch, GitHub,
    LandingPrInfo, OpenOrderUpPr, OwnerReview, OwnerReviewSummary, PrLifecycleReceipt,
    PrMergeMethod, PullRequestState, PullRequestView, RequiredCiReport,
};
use order_up_adapters::tracker::NoopTracker;
use order_up_controller::pr_watch::watch_open_prs;
use order_up_core::config::ProjectRegistry;
use order_up_core::expediter::{
    evaluate_expediter_sweep, ExpediterActionKind, ExpediterConfig, ExpediterMode,
    ExpediterTargetPolicy, PR_WATCH_OBSERVATIONS_TAINTED_KEY,
};
use order_up_core::parse_strict_rfc3339_utc;
use order_up_db::controller_store::pending_pr_branch_update_key;
use order_up_db::{
    ExpediterSweepOutcome, InsertRunRequest, OrderUpWriteDb, RecordExpediterSweepInput,
    RecordExpediterSweepRequest, UpdateRunFieldsRequest,
};
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

const TARGET_ID: &str = "demo";
const REPO: &str = "acme/demo";
const OWNER: &str = "operator";

fn test_registry() -> ProjectRegistry {
    ProjectRegistry::from_toml_str(
        "version = 2\n[targets.demo]\nname = \"Demo\"\nproject = \"DEMO\"\nrepository = \"acme/demo\"\nbranch = \"main\"\ndeployment = \"Open a PR for review.\"\n",
    )
    .unwrap()
}

fn shadow_config() -> ExpediterConfig {
    ExpediterConfig {
        mode: ExpediterMode::Shadow,
        ..ExpediterConfig::default()
    }
}

fn ts(raw: &str) -> OffsetDateTime {
    parse_strict_rfc3339_utc(raw).expect("valid test timestamp")
}

fn check_job(
    database_id: u64,
    workflow_run_id: u64,
    attempt: u64,
    status: &str,
    conclusion: Option<&str>,
    completed_at: Option<&str>,
) -> CheckRunSummary {
    CheckRunSummary {
        database_id,
        name: "cargo-test".to_owned(),
        status: status.to_owned(),
        conclusion: conclusion.map(str::to_owned),
        completed_at: completed_at.map(str::to_owned),
        details_url: format!("https://example.invalid/{database_id}"),
        workflow_run_id: Some(workflow_run_id),
        run_attempt: Some(attempt),
    }
}

fn failing_ci_report(database_id: u64, completed_at: &str) -> RequiredCiReport {
    let failed = check_job(
        database_id,
        77,
        1,
        "COMPLETED",
        Some("FAILURE"),
        Some(completed_at),
    );
    let mut groups = BTreeMap::new();
    groups.insert("cargo-test".to_owned(), vec![failed.clone()]);
    RequiredCiReport {
        single_job_failures: vec![failed],
        groups,
    }
}

fn recovered_rerun_ci_report(
    failed_id: u64,
    passed_id: u64,
    failed_at: &str,
    passed_at: &str,
) -> RequiredCiReport {
    let failed = check_job(
        failed_id,
        88,
        1,
        "COMPLETED",
        Some("FAILURE"),
        Some(failed_at),
    );
    let passed = check_job(
        passed_id,
        88,
        2,
        "COMPLETED",
        Some("SUCCESS"),
        Some(passed_at),
    );
    let mut groups = BTreeMap::new();
    groups.insert("cargo-test".to_owned(), vec![failed, passed]);
    RequiredCiReport {
        single_job_failures: Vec::new(),
        groups,
    }
}

fn clean_ci_report() -> RequiredCiReport {
    RequiredCiReport::default()
}

fn empty_reviews() -> OwnerReviewSummary {
    OwnerReviewSummary {
        reviews: Vec::new(),
        approved_at: None,
        ignored_non_owner: 0,
    }
}

fn changes_requested_reviews(id: u64, body: &str, submitted_at: &str) -> OwnerReviewSummary {
    OwnerReviewSummary {
        reviews: vec![OwnerReview {
            id,
            state: "CHANGES_REQUESTED".to_owned(),
            body: body.to_owned(),
            submitted_at: submitted_at.to_owned(),
            comments: Vec::new(),
        }],
        approved_at: None,
        ignored_non_owner: 0,
    }
}

#[derive(Clone)]
struct PerPrScript {
    view_res: Result<PullRequestView, String>,
    reviews_res: Result<OwnerReviewSummary, String>,
    ci_res: Result<RequiredCiReport, String>,
}

struct ScriptedPrWatchGitHub {
    by_pr_url: Mutex<BTreeMap<String, PerPrScript>>,
    by_pr_number: Mutex<BTreeMap<u64, PerPrScript>>,
    flaky_calls: AtomicUsize,
}

impl ScriptedPrWatchGitHub {
    fn new() -> Self {
        Self {
            by_pr_url: Mutex::new(BTreeMap::new()),
            by_pr_number: Mutex::new(BTreeMap::new()),
            flaky_calls: AtomicUsize::new(0),
        }
    }

    fn set_pr(&self, pr_number: u64, script: PerPrScript) {
        let url = format!("https://github.com/{REPO}/pull/{pr_number}");
        self.by_pr_url.lock().unwrap().insert(url, script.clone());
        self.by_pr_number.lock().unwrap().insert(pr_number, script);
    }

    fn flaky_calls(&self) -> usize {
        self.flaky_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl GitHub for ScriptedPrWatchGitHub {
    async fn view_pr(&self, url: &str) -> AdapterResult<PullRequestView> {
        let res = self
            .by_pr_url
            .lock()
            .unwrap()
            .get(url)
            .map(|s| s.view_res.clone())
            .unwrap_or_else(|| Err(format!("unscripted view_pr for {url}")));
        res.map_err(AdapterError::unavailable)
    }

    async fn owner_reviews(
        &self,
        _repository: &str,
        number: u64,
        _head: &str,
        _owner: &str,
    ) -> AdapterResult<OwnerReviewSummary> {
        let res = self
            .by_pr_number
            .lock()
            .unwrap()
            .get(&number)
            .map(|s| s.reviews_res.clone())
            .unwrap_or_else(|| Err(format!("unscripted owner_reviews for #{number}")));
        res.map_err(AdapterError::unavailable)
    }

    async fn required_ci_checks(
        &self,
        _repository: &str,
        number: u64,
        _head: &str,
    ) -> AdapterResult<RequiredCiReport> {
        let res = self
            .by_pr_number
            .lock()
            .unwrap()
            .get(&number)
            .map(|s| s.ci_res.clone())
            .unwrap_or_else(|| Err(format!("unscripted required_ci_checks for #{number}")));
        res.map_err(AdapterError::unavailable)
    }

    async fn fetch_pr_lifecycle(
        &self,
        _repository: &str,
        _number: u64,
        _observed_at: OffsetDateTime,
    ) -> AdapterResult<PrLifecycleReceipt> {
        Err(AdapterError::refused(None, "unexpected"))
    }

    async fn find_branch_pr(
        &self,
        _repository: &str,
        _base_ref: &str,
        _branch: &str,
        _head: &str,
    ) -> AdapterResult<Option<BranchPrMatch>> {
        Ok(None)
    }

    async fn list_open_order_up_prs(&self, _repository: &str) -> AdapterResult<Vec<OpenOrderUpPr>> {
        Ok(Vec::new())
    }

    async fn create_draft_pr(&self, _req: &CreateDraftPrRequest) -> AdapterResult<String> {
        Err(AdapterError::refused(None, "unexpected"))
    }

    async fn set_commit_status(
        &self,
        _repository: &str,
        _head: &str,
        _state: &str,
        _context: &str,
        _description: &str,
    ) -> AdapterResult<()> {
        Ok(())
    }

    async fn diagnose_ci_failure(
        &self,
        _repository: &str,
        _head: &str,
        _check: &CheckRunSummary,
    ) -> AdapterResult<Option<CiFailureReason>> {
        Ok(None)
    }

    async fn investigate_flaky_rerun(
        &self,
        _repository: &str,
        _head: &str,
        _check: &CheckRunSummary,
    ) -> AdapterResult<Vec<FlakyTestMatch>> {
        self.flaky_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }

    async fn inspect_pr_for_landing(
        &self,
        _repository: &str,
        _number: u64,
    ) -> AdapterResult<LandingPrInfo> {
        Err(AdapterError::refused(None, "unexpected"))
    }

    async fn merge_pr(
        &self,
        _repository: &str,
        _number: u64,
        _expected_head_sha: &str,
        _method: PrMergeMethod,
        _commit_body: Option<&str>,
    ) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "unexpected"))
    }

    async fn open_pr_for_head_branch(
        &self,
        _repository: &str,
        _branch: &str,
    ) -> AdapterResult<Option<u64>> {
        Ok(None)
    }

    async fn mark_pr_ready(
        &self,
        _repository: &str,
        _number: u64,
        _expected_head_sha: &str,
    ) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "unexpected"))
    }

    async fn update_pr_body(
        &self,
        _repository: &str,
        _number: u64,
        _body: &str,
    ) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "unexpected"))
    }

    async fn comment_pr(&self, _repository: &str, _number: u64, _body: &str) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "unexpected"))
    }
}

fn open_pr_view(pr_number: u64, head: &str) -> PullRequestView {
    PullRequestView {
        url: format!("https://github.com/{REPO}/pull/{pr_number}"),
        state: PullRequestState::Open,
        head_ref_oid: head.to_owned(),
        created_at: None,
        merged_at: None,
        closed_at: None,
    }
}

async fn seed_open_pr_run(
    db: &OrderUpWriteDb,
    run_id: &str,
    issue_id: i64,
    pr_number: u64,
    head: &str,
    updated_at: &str,
) {
    let pr_url = format!("https://github.com/{REPO}/pull/{pr_number}");
    db.insert_run(InsertRunRequest {
        run_id: Some(run_id.to_owned()),
        issue_id,
        identifier: format!("DEMO-{issue_id}"),
        title: format!("PR #{pr_number}"),
        instructions: "Exercise PR watch freshness".to_owned(),
        fingerprint: format!("fp-{run_id}"),
        target_id: TARGET_ID.to_owned(),
        profile_hash: "profile-hash".to_owned(),
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: None,
        feedback_parent: None,
        attach_kind: None,
        initial_stage: "pr_open".to_owned(),
        initial_summary: "Open PR".to_owned(),
    })
    .await
    .unwrap();
    db.update_run_fields(UpdateRunFieldsRequest {
        run_id: run_id.to_owned(),
        head: Some(head.to_owned()),
        tree: Some("b".repeat(40)),
        base: Some("c".repeat(40)),
        pr_url: Some(pr_url),
        published_head: Some(head.to_owned()),
        published_branch: Some(format!("order-up/demo-{pr_number}")),
        ..Default::default()
    })
    .await
    .unwrap();
    db.exec_raw_sql_for_test(format!(
        "UPDATE runs SET updated = '{updated_at}', created = '{updated_at}' WHERE id = '{run_id}'"
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn watch_open_prs_failed_ci_refresh_invalidates_prior_evidence_then_recovers() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("watch.sqlite3"), 32, None)
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

    let reg = test_registry();
    let cfg = shadow_config();
    let tracker = NoopTracker;
    let gh = ScriptedPrWatchGitHub::new();

    let head_fail = "a".repeat(40);
    let head_clean = "d".repeat(40);
    seed_open_pr_run(
        &db,
        "run-fail-ci",
        101,
        101,
        &head_fail,
        "2026-12-30T09:50:00Z",
    )
    .await;
    seed_open_pr_run(
        &db,
        "run-clean-ci",
        102,
        102,
        &head_clean,
        "2026-12-30T05:00:00Z",
    )
    .await;

    // 1. Initial valid refresh with fractional failing timestamp and clean stale PR.
    gh.set_pr(
        101,
        PerPrScript {
            view_res: Ok(open_pr_view(101, &head_fail)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(failing_ci_report(501, "2026-12-30T10:00:00.900Z")),
        },
    );
    gh.set_pr(
        102,
        PerPrScript {
            view_res: Ok(open_pr_view(102, &head_clean)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:01:00Z"))
        .await
        .unwrap();

    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    // 0.8s before exact 600s grace boundary: failing PR withheld, clean stale PR eligible.
    let early = evaluate_expediter_sweep(
        &inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        inputs.hold_active,
        ts("2026-12-30T10:10:00.100Z"),
    );
    assert_eq!(early.proposals.len(), 1);
    assert_eq!(early.proposals[0].run_id, "run-clean-ci");
    assert_eq!(
        early.proposals[0].action,
        ExpediterActionKind::NudgeOwnerOrAutoLand
    );

    // At exact 600s fractional grace boundary: both PRs eligible.
    let ready = evaluate_expediter_sweep(
        &inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        inputs.hold_active,
        ts("2026-12-30T10:10:00.900Z"),
    );
    assert_eq!(ready.proposals.len(), 2);
    assert!(ready
        .proposals
        .iter()
        .any(|p| p.run_id == "run-fail-ci" && p.action == ExpediterActionKind::EnqueueReviseForCi));
    assert!(ready.proposals.iter().any(
        |p| p.run_id == "run-clean-ci" && p.action == ExpediterActionKind::NudgeOwnerOrAutoLand
    ));

    // 2. Same-second CI refresh failure invalidates both cached CI rows fail-closed.
    gh.set_pr(
        101,
        PerPrScript {
            view_res: Ok(open_pr_view(101, &head_fail)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Err("github 502 on required checks".to_owned()),
        },
    );
    gh.set_pr(
        102,
        PerPrScript {
            view_res: Ok(open_pr_view(102, &head_clean)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Err("github 502 on required checks".to_owned()),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:01:00Z"))
        .await
        .unwrap();

    let after_same_sec_err = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(after_same_sec_err
        .run_inputs
        .iter()
        .all(|r| r.ci_observation_invalid));
    let blocked = evaluate_expediter_sweep(
        &after_same_sec_err.run_inputs,
        &BTreeMap::new(),
        &cfg,
        after_same_sec_err.hold_active,
        ts("2026-12-30T10:10:00.900Z"),
    );
    assert!(
        blocked.proposals.is_empty(),
        "failed CI refresh must invalidate prior evidence instead of leaving stale eligibility"
    );

    // 3. Valid recovery in a strictly newer UTC second restores eligibility cleanly.
    gh.set_pr(
        101,
        PerPrScript {
            view_res: Ok(open_pr_view(101, &head_fail)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(failing_ci_report(501, "2026-12-30T10:00:00.900Z")),
        },
    );
    gh.set_pr(
        102,
        PerPrScript {
            view_res: Ok(open_pr_view(102, &head_clean)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:02:00Z"))
        .await
        .unwrap();

    let recovered = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(recovered
        .run_inputs
        .iter()
        .all(|r| !r.ci_observation_invalid));
    let recovered_plan = evaluate_expediter_sweep(
        &recovered.run_inputs,
        &BTreeMap::new(),
        &cfg,
        recovered.hold_active,
        ts("2026-12-30T10:10:00.900Z"),
    );
    assert_eq!(recovered_plan.proposals.len(), 2);

    // 4. Newer-second CI refresh failure invalidates cached evidence again.
    gh.set_pr(
        101,
        PerPrScript {
            view_res: Ok(open_pr_view(101, &head_fail)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Err("github timeout".to_owned()),
        },
    );
    gh.set_pr(
        102,
        PerPrScript {
            view_res: Ok(open_pr_view(102, &head_clean)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Err("github timeout".to_owned()),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:03:00Z"))
        .await
        .unwrap();

    let after_newer_err = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(after_newer_err
        .run_inputs
        .iter()
        .all(|r| r.ci_observation_invalid));
    let blocked_again = evaluate_expediter_sweep(
        &after_newer_err.run_inputs,
        &BTreeMap::new(),
        &cfg,
        after_newer_err.hold_active,
        ts("2026-12-30T10:10:00.900Z"),
    );
    assert!(blocked_again.proposals.is_empty());

    shutdown.cancel();
    writer_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_open_prs_ci_persistence_failure_invalidates_or_surfaces_error_then_recovers() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("persist-ci.sqlite3"), 32, None)
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

    let reg = test_registry();
    let cfg = shadow_config();
    let tracker = NoopTracker;
    let gh = ScriptedPrWatchGitHub::new();

    let head = "e".repeat(40);
    seed_open_pr_run(
        &db,
        "run-ci-persist",
        201,
        201,
        &head,
        "2026-12-30T09:50:00Z",
    )
    .await;

    // 1. Seed valid failing CI observation.
    gh.set_pr(
        201,
        PerPrScript {
            view_res: Ok(open_pr_view(201, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(failing_ci_report(601, "2026-12-30T10:00:00Z")),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:01:00Z"))
        .await
        .unwrap();
    let initial = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert_eq!(
        evaluate_expediter_sweep(
            &initial.run_inputs,
            &BTreeMap::new(),
            &cfg,
            initial.hold_active,
            ts("2026-12-30T10:11:00Z"),
        )
        .proposals
        .len(),
        1
    );

    // 2. Fail normal CI persistence while allowing invalidation fallback:
    // watch_open_prs must poison the prior cached row, skip flaky-rerun side effects, and return Err.
    db.exec_raw_sql_for_test(
        "CREATE TRIGGER fail_non_invalid_ci_update
         BEFORE UPDATE ON pr_ci_observations
         WHEN NEW.checks != '{\"__invalid__\":{\"active_failure\":\"invalid\"}}'
         BEGIN
             SELECT RAISE(ABORT, 'injected ci persistence failure');
         END;"
            .to_owned(),
    )
    .await
    .unwrap();
    gh.set_pr(
        201,
        PerPrScript {
            view_res: Ok(open_pr_view(201, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(recovered_rerun_ci_report(
                601,
                602,
                "2026-12-30T10:01:00Z",
                "2026-12-30T10:01:30Z",
            )),
        },
    );
    let err = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:02:00Z"))
        .await
        .expect_err("CI observation persistence failure must not be silently discarded");
    assert!(
        err.to_string().contains("injected ci persistence failure"),
        "unexpected error: {err}"
    );
    assert_eq!(
        gh.flaky_calls(),
        0,
        "flaky-rerun investigation must be skipped when CI observation persistence fails"
    );

    let after_fallback = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(after_fallback.run_inputs[0].ci_observation_invalid);
    assert!(
        evaluate_expediter_sweep(
            &after_fallback.run_inputs,
            &BTreeMap::new(),
            &cfg,
            after_fallback.hold_active,
            ts("2026-12-30T10:11:00Z"),
        )
        .proposals
        .is_empty(),
        "stale CI failure must not remain eligible after persistence failure"
    );

    // 3. Drop trigger -> newer-second refresh recovers cleanly.
    db.exec_raw_sql_for_test("DROP TRIGGER fail_non_invalid_ci_update;".to_owned())
        .await
        .unwrap();
    gh.set_pr(
        201,
        PerPrScript {
            view_res: Ok(open_pr_view(201, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(failing_ci_report(601, "2026-12-30T10:00:00Z")),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:03:00Z"))
        .await
        .unwrap();
    let recovered = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(!recovered.run_inputs[0].ci_observation_invalid);
    assert_eq!(
        evaluate_expediter_sweep(
            &recovered.run_inputs,
            &BTreeMap::new(),
            &cfg,
            recovered.hold_active,
            ts("2026-12-30T10:11:00Z"),
        )
        .proposals
        .len(),
        1
    );

    // 4. Seed an unrelated healthy PR #202 alongside #201, then block ALL updates on
    // #201's CI row (so both normal write and invalidation fallback fail).
    // watch_open_prs must:
    // - surface Err loudly and skip #201's flaky investigation,
    // - persist scoped durable taint for ("run-ci-persist", 1),
    // - suppress stale #201 proposals in both planner and writer while preserving unrelated #202,
    // - NOT clear durable taint if a recovery watch skips #201 on unreadable pending-update state,
    // - clear taint and recover #201 ONLY after a genuine refresh succeeds.
    let healthy_head = "c".repeat(40);
    seed_open_pr_run(
        &db,
        "run-healthy-202",
        202,
        202,
        &healthy_head,
        "2026-12-30T05:00:00Z",
    )
    .await;
    gh.set_pr(
        202,
        PerPrScript {
            view_res: Ok(open_pr_view(202, &healthy_head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let pre_taint_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let sweep_ts = ts("2026-12-30T10:15:00Z");
    let pre_taint_plan = evaluate_expediter_sweep(
        &pre_taint_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        pre_taint_inputs.hold_active,
        sweep_ts,
    );
    assert!(
        pre_taint_plan
            .proposals
            .iter()
            .any(|p| p.run_id == "run-ci-persist"),
        "expected pre-taint CI proposal for run-ci-persist"
    );

    db.exec_raw_sql_for_test(
        "CREATE TRIGGER fail_all_ci_updates
         BEFORE UPDATE ON pr_ci_observations
         WHEN OLD.run_id = 'run-ci-persist'
         BEGIN
             SELECT RAISE(ABORT, 'injected total ci write failure');
         END;"
            .to_owned(),
    )
    .await
    .unwrap();
    gh.set_pr(
        201,
        PerPrScript {
            view_res: Ok(open_pr_view(201, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(recovered_rerun_ci_report(
                601,
                603,
                "2026-12-30T10:03:00Z",
                "2026-12-30T10:03:30Z",
            )),
        },
    );
    let total_err = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:04:00Z"))
        .await
        .expect_err("total CI update failure must surface error");
    assert!(total_err
        .to_string()
        .contains("injected total ci write failure"));
    assert_eq!(gh.flaky_calls(), 0);
    assert_eq!(
        db.setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
            .await
            .unwrap(),
        Some(serde_json::json!({
            "tainted": true,
            "runs": [{ "run_id": "run-ci-persist", "attempt": 1 }]
        })),
        "total observation persistence + invalidation failure must persist scoped durable taint"
    );
    let tainted_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let tainted_201 = tainted_inputs
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-ci-persist")
        .unwrap();
    let healthy_202 = tainted_inputs
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-healthy-202")
        .unwrap();
    assert!(tainted_201.ci_observation_invalid);
    assert!(tainted_201.owner_feedback_invalid);
    assert!(!healthy_202.ci_observation_invalid);
    assert!(!healthy_202.owner_feedback_invalid);
    let tainted_plan = evaluate_expediter_sweep(
        &tainted_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        tainted_inputs.hold_active,
        sweep_ts,
    );
    assert!(
        tainted_plan
            .proposals
            .iter()
            .all(|p| p.run_id != "run-ci-persist"),
        "tainted observations must suppress stale #201 proposals"
    );
    assert!(
        tainted_plan
            .proposals
            .iter()
            .any(|p| p.run_id == "run-healthy-202"),
        "unrelated healthy PR #202 must remain eligible while #201 is scoped-tainted"
    );
    let stale_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan: pre_taint_plan.clone(),
            terminal_runs_count: 0,
            now_unix: sweep_ts.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        sweep_ts.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(tainted_rec) =
        db.record_expediter_sweep(stale_req).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert!(
        tainted_rec
            .new_proposals
            .iter()
            .all(|p| p.run_id != "run-ci-persist"),
        "writer must drop pre-planned stale #201 proposal while observations are tainted"
    );

    // 4b. Skipped recovery watch: drop the CI trigger, but insert an unreadable
    // `pending_pr_branch_update` row for #201 so watch_open_prs skips #201.
    // Durable taint MUST NOT be cleared and stale #201 evidence MUST remain ineligible!
    db.exec_raw_sql_for_test("DROP TRIGGER fail_all_ci_updates;".to_owned())
        .await
        .unwrap();
    let corrupt_pending_key = pending_pr_branch_update_key("run-ci-persist", 1);
    db.set_setting(
        corrupt_pending_key.clone(),
        serde_json::json!({ "corrupted": true }),
    )
    .await
    .unwrap();
    let skipped_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:04:30Z"))
        .await
        .unwrap();
    assert!(!skipped_out.observations_fully_refreshed);
    assert!(skipped_out.durable_taint_active);
    assert_eq!(gh.flaky_calls(), 0);
    assert_eq!(
        db.setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
            .await
            .unwrap(),
        Some(serde_json::json!({
            "tainted": true,
            "runs": [{ "run_id": "run-ci-persist", "attempt": 1 }]
        })),
        "skipped recovery watch on unreadable pending-update state must NOT clear durable taint"
    );
    let still_tainted = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let still_201 = still_tainted
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-ci-persist")
        .unwrap();
    assert!(still_201.ci_observation_invalid);
    assert!(still_201.owner_feedback_invalid);
    assert!(evaluate_expediter_sweep(
        &still_tainted.run_inputs,
        &BTreeMap::new(),
        &cfg,
        still_tainted.hold_active,
        sweep_ts,
    )
    .proposals
    .iter()
    .all(|p| p.run_id != "run-ci-persist"));

    // 5. Clear corrupt pending-update row -> genuine refresh succeeds, clears durable taint,
    // runs flaky-rerun investigation, and subsequent sweeps recover cleanly.
    db.delete_setting(corrupt_pending_key).await.unwrap();
    let recovered_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:05:00Z"))
        .await
        .unwrap();
    assert!(recovered_out.observations_fully_refreshed);
    assert!(!recovered_out.durable_taint_active);
    assert_eq!(gh.flaky_calls(), 1);
    assert!(
        db.setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
            .await
            .unwrap()
            .is_none(),
        "genuine watch_open_prs refresh must clear durable taint"
    );
    let post_taint_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let post_201 = post_taint_inputs
        .run_inputs
        .iter()
        .find(|r| r.run_id == "run-ci-persist")
        .unwrap();
    assert!(!post_201.ci_observation_invalid);
    assert!(!post_201.owner_feedback_invalid);
    assert!(
        post_201.failing_ci_checks.is_empty(),
        "recovered rerun CI report should clear active failing checks"
    );
    let recovered_plan = evaluate_expediter_sweep(
        &post_taint_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        post_taint_inputs.hold_active,
        ts("2026-12-30T14:00:00Z"),
    );
    let prop_201 = recovered_plan
        .proposals
        .iter()
        .find(|p| p.run_id == "run-ci-persist")
        .expect("after genuine refresh clears taint, eligible #201 proposal must recover");
    assert_eq!(prop_201.action, ExpediterActionKind::NudgeOwnerOrAutoLand);

    shutdown.cancel();
    writer_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_open_prs_view_pr_and_owner_feedback_failures_invalidate_and_skip_side_effects() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("owner-fb.sqlite3"), 32, None)
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

    let reg = test_registry();
    let cfg = shadow_config();
    let tracker = NoopTracker;
    let gh = ScriptedPrWatchGitHub::new();

    let head = "f".repeat(40);
    seed_open_pr_run(&db, "run-owner-fb", 301, 301, &head, "2026-12-30T05:00:00Z").await;

    // 1. Seed valid clean CI + valid owner CHANGES_REQUESTED feedback.
    gh.set_pr(
        301,
        PerPrScript {
            view_res: Ok(open_pr_view(301, &head)),
            reviews_res: Ok(changes_requested_reviews(
                101,
                "Please tighten the boundary",
                "2026-12-30T10:00:00Z",
            )),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let out1 = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:01:00Z"))
        .await
        .unwrap();
    assert_eq!(out1.owner_changes.len(), 1);
    let lessons_before = db
        .read_handle()
        .list_work_lessons(Some(TARGET_ID), false, 50)
        .await
        .unwrap();
    assert_eq!(lessons_before.len(), 1);

    let initial = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(!initial.run_inputs[0].owner_feedback_invalid);
    assert!(initial.run_inputs[0].has_unhandled_owner_changes);

    // 2. owner_reviews refresh failure invalidates pr_owner_feedback fail-closed
    // while leaving CI observation intact and suppressing stale clean-PR proposals.
    gh.set_pr(
        301,
        PerPrScript {
            view_res: Ok(open_pr_view(301, &head)),
            reviews_res: Err("github 503 on reviews".to_owned()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let out2 = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:02:00Z"))
        .await
        .unwrap();
    assert!(out2.owner_changes.is_empty());
    let after_rev_err = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(after_rev_err.run_inputs[0].owner_feedback_invalid);
    assert!(!after_rev_err.run_inputs[0].ci_observation_invalid);
    assert!(
        evaluate_expediter_sweep(
            &after_rev_err.run_inputs,
            &BTreeMap::new(),
            &cfg,
            after_rev_err.hold_active,
            ts("2026-12-30T10:15:00Z"),
        )
        .proposals
        .is_empty(),
        "invalidated owner feedback must suppress stale PR proposals"
    );

    // 3. Valid recovery restores clean owner feedback (empty reviews -> stale review eligible).
    gh.set_pr(
        301,
        PerPrScript {
            view_res: Ok(open_pr_view(301, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:03:00Z"))
        .await
        .unwrap();
    let recovered = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(!recovered.run_inputs[0].owner_feedback_invalid);
    assert_eq!(
        evaluate_expediter_sweep(
            &recovered.run_inputs,
            &BTreeMap::new(),
            &cfg,
            recovered.hold_active,
            ts("2026-12-30T10:15:00Z"),
        )
        .proposals
        .len(),
        1
    );

    // 4. Owner feedback persistence failure must invalidate prior row, skip lessons & owner_changes, and return Err.
    db.exec_raw_sql_for_test(
        "CREATE TRIGGER fail_non_invalid_owner_update
         BEFORE UPDATE ON pr_owner_feedback
         WHEN NEW.reviews != '{\"invalid\":true}'
         BEGIN
             SELECT RAISE(ABORT, 'injected owner persistence failure');
         END;"
            .to_owned(),
    )
    .await
    .unwrap();
    gh.set_pr(
        301,
        PerPrScript {
            view_res: Ok(open_pr_view(301, &head)),
            reviews_res: Ok(changes_requested_reviews(
                103,
                "Should not become a work lesson when persistence fails",
                "2026-12-30T10:03:30Z",
            )),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let err = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:04:00Z"))
        .await
        .expect_err("owner feedback persistence failure must return Err");
    assert!(err
        .to_string()
        .contains("injected owner persistence failure"));
    let lessons_after_fail = db
        .read_handle()
        .list_work_lessons(Some(TARGET_ID), false, 50)
        .await
        .unwrap();
    assert_eq!(
        lessons_after_fail.len(),
        1,
        "work lessons must not be recorded when owner feedback persistence fails"
    );
    let after_persist_err = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(after_persist_err.run_inputs[0].owner_feedback_invalid);
    assert!(evaluate_expediter_sweep(
        &after_persist_err.run_inputs,
        &BTreeMap::new(),
        &cfg,
        after_persist_err.hold_active,
        ts("2026-12-30T10:15:00Z"),
    )
    .proposals
    .is_empty());

    // 5. Drop trigger, recover, then verify view_pr failure invalidates BOTH caches.
    db.exec_raw_sql_for_test("DROP TRIGGER fail_non_invalid_owner_update;".to_owned())
        .await
        .unwrap();
    gh.set_pr(
        301,
        PerPrScript {
            view_res: Ok(open_pr_view(301, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:05:00Z"))
        .await
        .unwrap();

    gh.set_pr(
        301,
        PerPrScript {
            view_res: Err("github view_pr 500".to_owned()),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:06:00Z"))
        .await
        .unwrap();
    let after_view_err = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(after_view_err.run_inputs[0].owner_feedback_invalid);
    assert!(after_view_err.run_inputs[0].ci_observation_invalid);
    assert!(evaluate_expediter_sweep(
        &after_view_err.run_inputs,
        &BTreeMap::new(),
        &cfg,
        after_view_err.hold_active,
        ts("2026-12-30T10:15:00Z"),
    )
    .proposals
    .is_empty());

    // 6. Verify empty, short, and 40-byte non-hex head_ref_oid values ALL preserve tracked
    // `published_head`, invalidate BOTH caches fail-closed, emit zero proposals, and recover cleanly.
    let non_hex_40 = "z".repeat(40);
    for (idx, bad_oid) in ["", "short-head", non_hex_40.as_str()]
        .into_iter()
        .enumerate()
    {
        let recover_min = 7 + idx * 2;
        let bad_min = 8 + idx * 2;
        gh.set_pr(
            301,
            PerPrScript {
                view_res: Ok(open_pr_view(301, &head)),
                reviews_res: Ok(empty_reviews()),
                ci_res: Ok(clean_ci_report()),
            },
        );
        watch_open_prs(
            &db,
            &gh,
            &tracker,
            &reg,
            OWNER,
            ts(&format!("2026-12-30T10:{recover_min:02}:00Z")),
        )
        .await
        .unwrap();

        gh.set_pr(
            301,
            PerPrScript {
                view_res: Ok(open_pr_view(301, bad_oid)),
                reviews_res: Ok(empty_reviews()),
                ci_res: Ok(clean_ci_report()),
            },
        );
        watch_open_prs(
            &db,
            &gh,
            &tracker,
            &reg,
            OWNER,
            ts(&format!("2026-12-30T10:{bad_min:02}:00Z")),
        )
        .await
        .unwrap();

        assert_eq!(
            db.read_handle()
                .run_by_id("run-owner-fb")
                .await
                .unwrap()
                .unwrap()
                .published_head
                .as_deref(),
            Some(head.as_str()),
            "invalid head_ref_oid {bad_oid:?} must preserve tracked published_head"
        );
        let after_bad_oid = db
            .read_handle()
            .collect_expediter_inputs(&reg)
            .await
            .unwrap();
        assert!(
            after_bad_oid.run_inputs[0].owner_feedback_invalid,
            "invalid head_ref_oid {bad_oid:?} must invalidate owner feedback"
        );
        assert!(
            after_bad_oid.run_inputs[0].ci_observation_invalid,
            "invalid head_ref_oid {bad_oid:?} must invalidate CI observation"
        );
        assert!(
            evaluate_expediter_sweep(
                &after_bad_oid.run_inputs,
                &BTreeMap::new(),
                &cfg,
                after_bad_oid.hold_active,
                ts("2026-12-30T10:30:00Z"),
            )
            .proposals
            .is_empty(),
            "invalid head_ref_oid {bad_oid:?} must suppress stale proposals"
        );
    }

    // 7. Final valid recovery restores both caches cleanly.
    gh.set_pr(
        301,
        PerPrScript {
            view_res: Ok(open_pr_view(301, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:15:00Z"))
        .await
        .unwrap();
    let final_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(!final_inputs.run_inputs[0].owner_feedback_invalid);
    assert!(!final_inputs.run_inputs[0].ci_observation_invalid);
    assert_eq!(
        evaluate_expediter_sweep(
            &final_inputs.run_inputs,
            &BTreeMap::new(),
            &cfg,
            final_inputs.hold_active,
            ts("2026-12-30T10:30:00Z"),
        )
        .proposals
        .len(),
        1
    );

    shutdown.cancel();
    writer_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_open_prs_same_second_conflicting_refresh_invalidates_until_newer_second() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("same-sec.sqlite3"), 32, None)
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

    let reg = test_registry();
    let cfg = shadow_config();
    let tracker = NoopTracker;
    let gh = ScriptedPrWatchGitHub::new();

    let head = "1".repeat(40);
    seed_open_pr_run(&db, "run-same-sec", 401, 401, &head, "2026-12-30T05:00:00Z").await;

    // 1. First observation at 10:01:00.200Z: clean CI and empty owner reviews.
    gh.set_pr(
        401,
        PerPrScript {
            view_res: Ok(open_pr_view(401, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let out_init = watch_open_prs(
        &db,
        &gh,
        &tracker,
        &reg,
        OWNER,
        ts("2026-12-30T10:01:00.200Z"),
    )
    .await
    .unwrap();
    assert!(out_init.owner_changes.is_empty());
    assert_eq!(gh.flaky_calls(), 0);

    // 2. Conflicting observation in the exact same UTC second (10:01:00.800Z -> InvalidatedConflict):
    // both tables must fail closed AND downstream side effects (owner_changes, work lessons,
    // flaky-rerun investigation) must NOT run on rejected evidence.
    gh.set_pr(
        401,
        PerPrScript {
            view_res: Ok(open_pr_view(401, &head)),
            reviews_res: Ok(changes_requested_reviews(
                401,
                "Conflicting same-second review",
                "2026-12-30T10:01:00Z",
            )),
            ci_res: Ok(recovered_rerun_ci_report(
                701,
                702,
                "2026-12-30T10:00:10Z",
                "2026-12-30T10:00:40Z",
            )),
        },
    );
    let out_conflict = watch_open_prs(
        &db,
        &gh,
        &tracker,
        &reg,
        OWNER,
        ts("2026-12-30T10:01:00.800Z"),
    )
    .await
    .unwrap();
    assert!(
        out_conflict.owner_changes.is_empty(),
        "conflicting same-second owner feedback must not emit owner_changes"
    );
    assert!(
        db.read_handle()
            .list_work_lessons(Some(TARGET_ID), false, 50)
            .await
            .unwrap()
            .is_empty(),
        "conflicting same-second owner feedback must not record work lessons"
    );
    assert_eq!(
        gh.flaky_calls(),
        0,
        "conflicting same-second CI observation must not trigger flaky investigation"
    );

    let conflicted = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(conflicted.run_inputs[0].ci_observation_invalid);
    assert!(conflicted.run_inputs[0].owner_feedback_invalid);
    assert!(evaluate_expediter_sweep(
        &conflicted.run_inputs,
        &BTreeMap::new(),
        &cfg,
        conflicted.hold_active,
        ts("2026-12-30T10:15:00Z"),
    )
    .proposals
    .is_empty());

    // 3. Stale older observation (10:00:59.000Z -> IgnoredStale): also ZERO side effects.
    let out_stale = watch_open_prs(
        &db,
        &gh,
        &tracker,
        &reg,
        OWNER,
        ts("2026-12-30T10:00:59.000Z"),
    )
    .await
    .unwrap();
    assert!(
        out_stale.owner_changes.is_empty(),
        "stale owner feedback must not emit owner_changes"
    );
    assert!(
        db.read_handle()
            .list_work_lessons(Some(TARGET_ID), false, 50)
            .await
            .unwrap()
            .is_empty(),
        "stale owner feedback must not record work lessons"
    );
    assert_eq!(
        gh.flaky_calls(),
        0,
        "stale CI observation must not trigger flaky investigation"
    );

    // 4. Strictly newer UTC second (10:01:01.000Z -> Accepted) recovers both caches AND runs
    // downstream side effects once; identical same-second replay (10:01:01.500Z -> IdenticalTie)
    // skips duplicate downstream side effects.
    let out_accepted = watch_open_prs(
        &db,
        &gh,
        &tracker,
        &reg,
        OWNER,
        ts("2026-12-30T10:01:01.000Z"),
    )
    .await
    .unwrap();
    assert_eq!(
        out_accepted.owner_changes.len(),
        1,
        "accepted owner feedback must emit owner_changes"
    );
    assert_eq!(
        db.read_handle()
            .list_work_lessons(Some(TARGET_ID), false, 50)
            .await
            .unwrap()
            .len(),
        1,
        "accepted owner feedback must record work lesson"
    );
    assert_eq!(
        gh.flaky_calls(),
        1,
        "accepted CI observation must run flaky-rerun investigation"
    );

    let out_tie = watch_open_prs(
        &db,
        &gh,
        &tracker,
        &reg,
        OWNER,
        ts("2026-12-30T10:01:01.500Z"),
    )
    .await
    .unwrap();
    assert!(
        out_tie.owner_changes.is_empty(),
        "identical same-second tie must not re-emit owner_changes"
    );
    assert_eq!(
        gh.flaky_calls(),
        1,
        "identical same-second tie must not re-run flaky-rerun investigation"
    );

    // 5. Clean recovery in strictly newer second (10:01:02.000Z) restores clean-PR eligibility.
    gh.set_pr(
        401,
        PerPrScript {
            view_res: Ok(open_pr_view(401, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    watch_open_prs(
        &db,
        &gh,
        &tracker,
        &reg,
        OWNER,
        ts("2026-12-30T10:01:02.000Z"),
    )
    .await
    .unwrap();
    let recovered = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(!recovered.run_inputs[0].ci_observation_invalid);
    assert!(!recovered.run_inputs[0].owner_feedback_invalid);
    assert_eq!(
        evaluate_expediter_sweep(
            &recovered.run_inputs,
            &BTreeMap::new(),
            &cfg,
            recovered.hold_active,
            ts("2026-12-30T10:15:00Z"),
        )
        .proposals
        .len(),
        1
    );

    shutdown.cancel();
    writer_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_open_prs_rejected_invalidation_retains_taint_until_genuine_recovery() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("rej-inv.sqlite3"), 32, None)
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

    let reg = test_registry();
    let cfg = shadow_config();
    let tracker = NoopTracker;
    let gh = ScriptedPrWatchGitHub::new();

    let head_a = "a".repeat(40);
    let head_b = "b".repeat(40);
    seed_open_pr_run(
        &db,
        "run-rej-inv",
        501,
        501,
        &head_a,
        "2026-12-30T05:00:00Z",
    )
    .await;

    // 1. Seed valid failing CI observation + empty owner feedback at 10:03:00Z.
    gh.set_pr(
        501,
        PerPrScript {
            view_res: Ok(open_pr_view(501, &head_a)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(failing_ci_report(5011, "2026-12-30T10:00:00Z")),
        },
    );
    let init_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:03:00Z"))
        .await
        .unwrap();
    assert!(init_out.observations_fully_refreshed);
    assert!(!init_out.durable_taint_active);
    let pre_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert_eq!(
        evaluate_expediter_sweep(
            &pre_inputs.run_inputs,
            &BTreeMap::new(),
            &cfg,
            pre_inputs.hold_active,
            ts("2026-12-30T10:15:00Z"),
        )
        .proposals
        .len(),
        1
    );

    // 2. Fail BOTH CI persistence and CI invalidation at 10:04:00Z -> scoped durable taint.
    db.exec_raw_sql_for_test(
        "CREATE TRIGGER fail_all_ci_updates_501
         BEFORE UPDATE ON pr_ci_observations
         WHEN OLD.run_id = 'run-rej-inv'
         BEGIN
             SELECT RAISE(ABORT, 'injected total ci failure 501');
         END;"
            .to_owned(),
    )
    .await
    .unwrap();
    let err = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:04:00Z"))
        .await
        .expect_err("total CI update failure must surface error");
    assert!(err.to_string().contains("injected total ci failure 501"));
    let expected_taint = Some(serde_json::json!({
        "tainted": true,
        "runs": [{ "run_id": "run-rej-inv", "attempt": 1 }]
    }));
    assert_eq!(
        db.setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
            .await
            .unwrap(),
        expected_taint
    );
    db.exec_raw_sql_for_test("DROP TRIGGER fail_all_ci_updates_501;".to_owned())
        .await
        .unwrap();

    // 3a. IgnoredStale rejected invalidation on view_pr error (older timestamp 10:02:00Z):
    // must NOT count as recovery or clear durable taint.
    gh.set_pr(
        501,
        PerPrScript {
            view_res: Err("github view_pr 503".to_owned()),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let stale_view_out =
        watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:02:00Z"))
            .await
            .unwrap();
    assert!(!stale_view_out.observations_fully_refreshed);
    assert!(stale_view_out.durable_taint_active);
    assert_eq!(
        db.setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
            .await
            .unwrap(),
        expected_taint,
        "IgnoredStale view_pr invalidation must retain existing durable taint"
    );
    let after_stale_view = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(evaluate_expediter_sweep(
        &after_stale_view.run_inputs,
        &BTreeMap::new(),
        &cfg,
        after_stale_view.hold_active,
        ts("2026-12-30T10:15:00Z"),
    )
    .proposals
    .is_empty());

    // 3b. IgnoredStale rejected refresh + invalidation in normal open-PR path (10:02:30Z):
    // must ALSO retain durable taint.
    gh.set_pr(
        501,
        PerPrScript {
            view_res: Ok(open_pr_view(501, &head_a)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Err("github ci 503".to_owned()),
        },
    );
    let stale_ci_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:02:30Z"))
        .await
        .unwrap();
    assert!(!stale_ci_out.observations_fully_refreshed);
    assert!(stale_ci_out.durable_taint_active);
    assert_eq!(
        db.setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
            .await
            .unwrap(),
        expected_taint,
        "IgnoredStale open-PR refresh/invalidation must retain existing durable taint"
    );

    // 3c. UnmatchedRun rejected invalidation: mutate published_head to head_b right after
    // owner-feedback invalidation so the paired CI invalidation returns UnmatchedRun.
    // Must STILL retain existing durable taint until genuine recovery.
    db.exec_raw_sql_for_test(format!(
        "CREATE TRIGGER mutate_head_after_owner_inv_501
         AFTER UPDATE ON pr_owner_feedback
         WHEN NEW.run_id = 'run-rej-inv'
         BEGIN
             UPDATE runs SET published_head = '{head_b}' WHERE id = 'run-rej-inv';
         END;"
    ))
    .await
    .unwrap();
    gh.set_pr(
        501,
        PerPrScript {
            view_res: Err("github view_pr 503".to_owned()),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let unmatched_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:04:30Z"))
        .await
        .unwrap();
    assert!(!unmatched_out.observations_fully_refreshed);
    assert!(unmatched_out.durable_taint_active);
    assert_eq!(
        db.setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
            .await
            .unwrap(),
        expected_taint,
        "UnmatchedRun CI invalidation must retain existing durable taint"
    );
    let after_unmatched = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(evaluate_expediter_sweep(
        &after_unmatched.run_inputs,
        &BTreeMap::new(),
        &cfg,
        after_unmatched.hold_active,
        ts("2026-12-30T10:15:00Z"),
    )
    .proposals
    .is_empty());

    // 4. Genuine refresh on head_b at strictly newer 10:05:00Z clears durable taint and recovers.
    db.exec_raw_sql_for_test("DROP TRIGGER mutate_head_after_owner_inv_501;".to_owned())
        .await
        .unwrap();
    gh.set_pr(
        501,
        PerPrScript {
            view_res: Ok(open_pr_view(501, &head_b)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let recovered_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:05:00Z"))
        .await
        .unwrap();
    assert!(recovered_out.observations_fully_refreshed);
    assert!(!recovered_out.durable_taint_active);
    assert!(db
        .setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
        .await
        .unwrap()
        .is_none());
    let recovered = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(!recovered.run_inputs[0].ci_observation_invalid);
    assert!(!recovered.run_inputs[0].owner_feedback_invalid);
    let plan = evaluate_expediter_sweep(
        &recovered.run_inputs,
        &BTreeMap::new(),
        &cfg,
        recovered.hold_active,
        ts("2026-12-30T14:00:00Z"),
    );
    assert_eq!(plan.proposals.len(), 1);
    assert_eq!(
        plan.proposals[0].action,
        ExpediterActionKind::NudgeOwnerOrAutoLand
    );

    shutdown.cancel();
    writer_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_open_prs_corrupt_blob_published_head_fails_closed_without_panicking() {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("blob-watch.sqlite3"), 32, None)
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

    let reg = test_registry();
    let cfg = shadow_config();
    let tracker = NoopTracker;
    let gh = ScriptedPrWatchGitHub::new();

    let head = "d".repeat(40);
    seed_open_pr_run(
        &db,
        "run-blob-watch",
        502,
        502,
        &head,
        "2026-12-30T05:00:00Z",
    )
    .await;
    gh.set_pr(
        502,
        PerPrScript {
            view_res: Ok(open_pr_view(502, &head)),
            reviews_res: Ok(empty_reviews()),
            ci_res: Ok(clean_ci_report()),
        },
    );
    let initial_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:01:00Z"))
        .await
        .unwrap();
    assert!(initial_out.observations_fully_refreshed);

    // Corrupt published_head to a SQLite BLOB: neither run_by_id nor watch_open_prs may panic
    // or silently fall back to `head`.
    db.exec_raw_sql_for_test(
        "UPDATE runs SET published_head = X'deadbeef' WHERE id = 'run-blob-watch';".to_owned(),
    )
    .await
    .unwrap();
    assert!(
        db.read_handle().run_by_id("run-blob-watch").await.is_err(),
        "run_by_id must fail closed on BLOB published_head instead of coercing to None"
    );
    assert!(
        watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:02:00Z"))
            .await
            .is_err(),
        "watch_open_prs must return Err rather than panicking on BLOB published_head"
    );
    let corrupt_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(corrupt_inputs.run_inputs[0].ci_observation_invalid);
    assert!(corrupt_inputs.run_inputs[0].owner_feedback_invalid);
    assert!(evaluate_expediter_sweep(
        &corrupt_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        corrupt_inputs.hold_active,
        ts("2026-12-30T14:00:00Z"),
    )
    .proposals
    .is_empty());

    // Repair published_head -> watcher and Expediter recover cleanly.
    db.exec_raw_sql_for_test(format!(
        "UPDATE runs SET published_head = '{head}' WHERE id = 'run-blob-watch';"
    ))
    .await
    .unwrap();
    let recovered_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:03:00Z"))
        .await
        .unwrap();
    assert!(recovered_out.observations_fully_refreshed);
    let recovered_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    assert!(!recovered_inputs.run_inputs[0].ci_observation_invalid);
    assert!(!recovered_inputs.run_inputs[0].owner_feedback_invalid);
    assert_eq!(
        evaluate_expediter_sweep(
            &recovered_inputs.run_inputs,
            &BTreeMap::new(),
            &cfg,
            recovered_inputs.hold_active,
            ts("2026-12-30T14:00:00Z"),
        )
        .proposals
        .len(),
        1
    );

    shutdown.cancel();
    writer_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_open_prs_clear_taint_skipped_pending_update_blocks_expediter_until_resolved_and_refreshed(
) {
    let dir = TempDir::new().unwrap();
    let (db, writer) = OrderUpWriteDb::open(&dir.path().join("pending-skip.sqlite3"), 32, None)
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let writer_handle = tokio::spawn(writer.run(shutdown.clone()));

    let reg = test_registry();
    let cfg = shadow_config();
    let tracker = NoopTracker;
    let gh = ScriptedPrWatchGitHub::new();

    let head_a = "e".repeat(40);
    let head_b = "f".repeat(40);
    seed_open_pr_run(
        &db,
        "run-pending-601",
        601,
        601,
        &head_a,
        "2026-12-30T05:00:00Z",
    )
    .await;
    seed_open_pr_run(
        &db,
        "run-healthy-602",
        602,
        602,
        &head_b,
        "2026-12-30T05:00:00Z",
    )
    .await;

    for (pr_num, head, job_id) in [(601, &head_a, 6011), (602, &head_b, 6021)] {
        gh.set_pr(
            pr_num,
            PerPrScript {
                view_res: Ok(open_pr_view(pr_num, head)),
                reviews_res: Ok(empty_reviews()),
                ci_res: Ok(failing_ci_report(job_id, "2026-12-30T10:00:00Z")),
            },
        );
    }

    // 1. Clean initial watch populates valid failing CI observations on both PRs with Clear taint.
    let init_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:01:00Z"))
        .await
        .unwrap();
    assert!(init_out.observations_fully_refreshed);
    assert!(!init_out.durable_taint_active);
    assert!(db
        .setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
        .await
        .unwrap()
        .is_none());

    // 2. Introduce pending branch-update intent for #601 with taint still Clear; watcher skips #601
    // and refreshes #602. Earlier #601 observations must NOT remain eligible for Expediter!
    let pending_key = pending_pr_branch_update_key("run-pending-601", 1);
    db.set_setting(
        pending_key.clone(),
        serde_json::json!({
            "run_id": "run-pending-601",
            "attempt": 1,
            "repository": REPO,
            "pr_number": 601,
            "pr_url": format!("https://github.com/{REPO}/pull/601"),
            "expected_head": head_a,
            "status": "awaiting_confirmation",
            "created_at": "2026-12-30T10:01:30Z",
            "updated_at": "2026-12-30T10:01:30Z",
            "error": null
        }),
    )
    .await
    .unwrap();
    let skipped_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:02:00Z"))
        .await
        .unwrap();
    assert!(!skipped_out.observations_fully_refreshed);
    assert!(!skipped_out.durable_taint_active);
    assert!(db
        .setting_value(PR_WATCH_OBSERVATIONS_TAINTED_KEY)
        .await
        .unwrap()
        .is_none());

    let sweep_ts = ts("2026-12-30T10:15:00Z");
    let inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let plan = evaluate_expediter_sweep(
        &inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        inputs.hold_active,
        sweep_ts,
    );
    assert_eq!(plan.proposals.len(), 1);
    assert_eq!(plan.proposals[0].run_id, "run-healthy-602");

    let rec_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg.clone(),
            plan,
            terminal_runs_count: 0,
            now_unix: sweep_ts.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        sweep_ts.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(rec) = db.record_expediter_sweep(rec_req).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(rec.new_proposals.len(), 1);
    assert_eq!(rec.new_proposals[0].run_id, "run-healthy-602");

    // 3. Clear pending intent and genuinely refresh #601 -> #601 immediately regains eligibility
    // with zero wasted cooldown while #602 remains on cooldown.
    db.delete_setting(pending_key).await.unwrap();
    let refreshed_out = watch_open_prs(&db, &gh, &tracker, &reg, OWNER, ts("2026-12-30T10:05:00Z"))
        .await
        .unwrap();
    assert!(refreshed_out.observations_fully_refreshed);
    let rec_inputs = db
        .read_handle()
        .collect_expediter_inputs(&reg)
        .await
        .unwrap();
    let rec_plan = evaluate_expediter_sweep(
        &rec_inputs.run_inputs,
        &BTreeMap::new(),
        &cfg,
        rec_inputs.hold_active,
        sweep_ts,
    );
    let final_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            observed_thread: None,
            config: cfg,
            plan: rec_plan,
            terminal_runs_count: 0,
            now_unix: sweep_ts.unix_timestamp(),
            target_policies: ExpediterTargetPolicy::map_from_registry(&reg),
            pass_heads: Default::default(),
        },
        sweep_ts.unix_timestamp_nanos(),
    )
    .unwrap();
    let ExpediterSweepOutcome::Recorded(final_rec) =
        db.record_expediter_sweep(final_req).await.unwrap()
    else {
        panic!("expected Recorded");
    };
    assert_eq!(final_rec.new_proposals.len(), 1);
    assert_eq!(final_rec.new_proposals[0].run_id, "run-pending-601");
    assert_eq!(
        final_rec.new_proposals[0].action,
        ExpediterActionKind::EnqueueReviseForCi
    );

    shutdown.cancel();
    writer_handle.await.unwrap().unwrap();
}
