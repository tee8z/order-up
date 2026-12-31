use std::collections::{HashMap, VecDeque};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::github::{
    BranchPrMatch, CheckRunSummary, CiFailureReason, CreateDraftPrRequest, FlakyTestMatch, GitHub,
    HeadCommitLineage, LandingChecksSummary, LandingPrInfo, OpenOrderUpPr, OwnerReviewSummary,
    PrBranchUpdateAccepted, PrBranchUpdateInfo, PrLifecycleReceipt, PrMergeMethod,
    PullRequestState, PullRequestView, RequiredCiReport,
};
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::paseo_origin::{
    load_or_create_origin_secret, sign_origin_context, OriginContextPayload, HEADER_ORIGIN_CONTEXT,
    HEADER_ORIGIN_PROOF, HEADER_SUBMISSION_ID,
};
use order_up_controller::{Controller, ControllerConfig, ControllerDeps};
use order_up_core::config::{Limits, ProjectRegistry, TargetProfile};
use order_up_db::{
    paseo_threads::CreatePaseoBindingRequest, EnqueueLandRequest, InsertRunRequest, OrderUpWriteDb,
    UpdateRunFieldsRequest,
};
use order_up_server::router::{router, LOCAL_API_HEADER};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use sole_writer::Writer;
use tempfile::TempDir;
use time::macros::datetime;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use uuid::Uuid;

fn write_mock_paseo_cli(dir: &Path, agents: &[Uuid]) -> std::path::PathBuf {
    let bin_dir = dir.join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let script_path = bin_dir.join("paseo");
    let ls_entries: Vec<String> = agents
        .iter()
        .map(|id| {
            format!(r#"{{"id":"{id}","background":false,"workspaceId":"wks_{id}","labels":{{}}}}"#)
        })
        .collect();
    let inspect_arms: Vec<String> = agents
        .iter()
        .map(|id| {
            format!(
                r#"  if [ "$arg3" = "{id}" ]; then
    printf '{{"Id":"%s","Status":"idle","Provider":"codex","Model":"gpt-5","Cwd":"/tmp/repo","Archived":false,"PendingPermissions":[]}}\n' "$arg3"
    exit 0
  fi"#
            )
        })
        .collect();
    let script = format!(
        r#"#!/bin/sh
set -eu
cmd=""
sub=""
arg3=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --home|--host) shift 2 ;;
    --json) shift ;;
    *)
      if [ -z "$cmd" ]; then cmd="$1"
      elif [ -z "$sub" ]; then sub="$1"
      elif [ -z "$arg3" ]; then arg3="$1"
      fi
      shift
      ;;
  esac
done
if [ "$cmd" = "agent" ] && [ "$sub" = "inspect" ]; then
{inspect_arms}
  echo "agent not found" >&2
  exit 1
elif [ "$cmd" = "agent" ] && [ "$sub" = "ls" ]; then
  printf '[{}]\n'
  exit 0
elif [ "$cmd" = "providers" ]; then
  printf '[]\n'
  exit 0
fi
exit 1
"#,
        ls_entries.join(","),
        inspect_arms = inspect_arms.join("\n"),
    );
    fs::write(&script_path, script).unwrap();
    let mut perms = fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).unwrap();
    bin_dir
}

#[derive(Clone)]
struct ScriptedBranchUpdateGitHub {
    inspect_queue: Arc<Mutex<VecDeque<AdapterResult<PrBranchUpdateInfo>>>>,
    default_info: Arc<Mutex<PrBranchUpdateInfo>>,
    update_queue: Arc<Mutex<VecDeque<AdapterResult<PrBranchUpdateAccepted>>>>,
    pause_preflight: Arc<Mutex<Option<Arc<tokio::sync::Barrier>>>>,
    mutation_on_preflight: Arc<Mutex<Option<(OrderUpWriteDb, String)>>>,
    lifecycle_failure: Arc<Mutex<bool>>,
    lifecycle_time: Arc<Mutex<Option<time::OffsetDateTime>>>,
    close_error: Arc<Mutex<Option<AdapterError>>>,
    closes: Arc<Mutex<Vec<(String, u64)>>>,
    update_calls: Arc<Mutex<Vec<(String, u64, String)>>>,
    open_pr_for_base: Arc<Mutex<Option<u64>>>,
    read_only: Arc<Mutex<bool>>,
}

impl ScriptedBranchUpdateGitHub {
    fn new(info: PrBranchUpdateInfo) -> Self {
        Self {
            inspect_queue: Arc::new(Mutex::new(VecDeque::new())),
            default_info: Arc::new(Mutex::new(info)),
            update_queue: Arc::new(Mutex::new(VecDeque::new())),
            pause_preflight: Default::default(),
            mutation_on_preflight: Default::default(),
            lifecycle_failure: Default::default(),
            lifecycle_time: Default::default(),
            close_error: Default::default(),
            closes: Default::default(),
            update_calls: Arc::new(Mutex::new(Vec::new())),
            open_pr_for_base: Arc::new(Mutex::new(None)),
            read_only: Arc::new(Mutex::new(false)),
        }
    }

    fn clear_calls(&self) {
        self.update_calls.lock().unwrap().clear();
    }

    fn calls(&self) -> Vec<(String, u64, String)> {
        self.update_calls.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl GitHub for ScriptedBranchUpdateGitHub {
    fn is_read_only_for(&self, _repository: &str) -> bool {
        *self.read_only.lock().unwrap()
    }

    async fn view_pr(&self, _url: &str) -> AdapterResult<PullRequestView> {
        Err(AdapterError::refused(None, "unexpected view_pr"))
    }

    async fn fetch_pr_lifecycle(
        &self,
        _repository: &str,
        _number: u64,
        _observed_at: time::OffsetDateTime,
    ) -> AdapterResult<PrLifecycleReceipt> {
        if *self.lifecycle_failure.lock().unwrap() {
            return Err(AdapterError::unavailable("missing close receipt"));
        }
        let _observed_at = self.lifecycle_time.lock().unwrap().unwrap_or(_observed_at);
        Ok(PrLifecycleReceipt {
            repository: _repository.into(),
            number: _number,
            opened_at: _observed_at - time::Duration::hours(1),
            closed_at: Some(_observed_at),
            merged_at: None,
            url: format!("https://github.com/{_repository}/pull/{_number}"),
            observed_at: _observed_at,
        })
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
        Err(AdapterError::refused(None, "unexpected create_draft_pr"))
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

    async fn required_ci_checks(
        &self,
        _repository: &str,
        _number: u64,
        _head: &str,
    ) -> AdapterResult<RequiredCiReport> {
        Ok(RequiredCiReport::default())
    }

    async fn diagnose_ci_failure(
        &self,
        _repository: &str,
        _head: &str,
        _check: &CheckRunSummary,
    ) -> AdapterResult<Option<CiFailureReason>> {
        Ok(None)
    }

    async fn owner_reviews(
        &self,
        _repository: &str,
        _number: u64,
        _head: &str,
        _owner: &str,
    ) -> AdapterResult<OwnerReviewSummary> {
        Ok(OwnerReviewSummary::default())
    }

    async fn investigate_flaky_rerun(
        &self,
        _repository: &str,
        _head: &str,
        _check: &CheckRunSummary,
    ) -> AdapterResult<Vec<FlakyTestMatch>> {
        Ok(Vec::new())
    }

    async fn inspect_pr_for_landing(
        &self,
        _repository: &str,
        _number: u64,
    ) -> AdapterResult<LandingPrInfo> {
        let info = self.default_info.lock().unwrap().clone();
        Ok(LandingPrInfo {
            url: info.url,
            number: info.number,
            state: info.state,
            is_draft: info.is_draft,
            is_cross_repository: info.is_cross_repository,
            head_ref_name: info.head_ref_name,
            base_ref_name: info.base_ref_name,
            head_ref_oid: info.head_ref_oid,
            mergeable: info.mergeable,
            merge_state_status: info.merge_state_status,
            review_decision: order_up_adapters::github::LandingReviewDecision::NoneRequired,
            checks: LandingChecksSummary::default(),
            changed_files: Some(1),
            additions: Some(1),
            deletions: Some(0),
            files: vec!["src/lib.rs".to_owned()],
            files_truncated: false,
            all_commits_signed: info.all_commits_signed,
            unresolved_review_threads: Some(0),
            squash_commit_body: None,
        })
    }

    async fn merge_pr(
        &self,
        _repository: &str,
        _number: u64,
        _expected_head_sha: &str,
        _method: PrMergeMethod,
        _commit_body: Option<&str>,
    ) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "unexpected merge_pr"))
    }

    async fn open_pr_for_head_branch(
        &self,
        _repository: &str,
        _branch: &str,
    ) -> AdapterResult<Option<u64>> {
        Ok(*self.open_pr_for_base.lock().unwrap())
    }

    async fn mark_pr_ready(
        &self,
        _repository: &str,
        _number: u64,
        _expected_head_sha: &str,
    ) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "unexpected mark_pr_ready"))
    }

    async fn inspect_pr_for_branch_update(
        &self,
        _repository: &str,
        _number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        if let Some(next) = self.inspect_queue.lock().unwrap().pop_front() {
            return next;
        }
        Ok(self.default_info.lock().unwrap().clone())
    }

    async fn inspect_pr_for_close(
        &self,
        repo: &str,
        number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        if self.inspect_queue.lock().unwrap().len() == 1 {
            let pause = self.pause_preflight.lock().unwrap().take();
            if let Some(barrier) = pause {
                barrier.wait().await;
                barrier.wait().await;
            }
        }
        if self.inspect_queue.lock().unwrap().len() == 2 {
            let cancel = self.mutation_on_preflight.lock().unwrap().take();
            if let Some((db, run_id)) = cancel {
                let snapshot = db.read_handle().run_by_id(&run_id).await.unwrap().unwrap();
                let err = retry_snapshot(&db, &snapshot).await.unwrap_err();
                assert!(err.to_string().contains("PR close pending reconciliation"));
                let err = db.request_cancel(run_id).await.unwrap_err();
                assert!(err.to_string().contains("PR close pending reconciliation"));
            }
        }
        self.inspect_pr_for_branch_update(repo, number).await
    }
    async fn close_pr(&self, repo: &str, number: u64) -> AdapterResult<()> {
        self.closes.lock().unwrap().push((repo.into(), number));
        self.close_error.lock().unwrap().take().map_or(Ok(()), Err)
    }
    async fn update_pr_branch(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> AdapterResult<PrBranchUpdateAccepted> {
        self.update_calls.lock().unwrap().push((
            repository.to_owned(),
            number,
            expected_head_sha.to_owned(),
        ));
        if let Some(next) = self.update_queue.lock().unwrap().pop_front() {
            return next;
        }
        Ok(PrBranchUpdateAccepted {
            accepted: true,
            message: Some("Updating pull request branch.".to_owned()),
        })
    }

    async fn update_pr_body(
        &self,
        _repository: &str,
        _number: u64,
        _body: &str,
    ) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "unexpected update_pr_body"))
    }

    async fn comment_pr(&self, _repository: &str, _number: u64, _body: &str) -> AdapterResult<()> {
        Err(AdapterError::refused(None, "unexpected comment_pr"))
    }
}

fn base_pr_info(
    head: &str,
    base: &str,
    is_draft: bool,
    behind_by: Option<u64>,
) -> PrBranchUpdateInfo {
    base_pr_info_with_parents(head, base, is_draft, behind_by, vec![base.to_owned()])
}

fn base_pr_info_with_parents(
    head: &str,
    base: &str,
    is_draft: bool,
    behind_by: Option<u64>,
    head_commit_parents: Vec<String>,
) -> PrBranchUpdateInfo {
    let total_parent_count = head_commit_parents.len() as u64;
    base_pr_info_with_head_commit(
        head,
        base,
        is_draft,
        behind_by,
        Some(HeadCommitLineage {
            oid: head.to_owned(),
            parents: head_commit_parents,
            total_parent_count,
            parents_has_next_page: false,
        }),
    )
}

fn base_pr_info_with_head_commit(
    head: &str,
    base: &str,
    is_draft: bool,
    behind_by: Option<u64>,
    head_commit: Option<HeadCommitLineage>,
) -> PrBranchUpdateInfo {
    PrBranchUpdateInfo {
        url: "https://github.com/acme/demo/pull/42".to_owned(),
        number: 42,
        state: PullRequestState::Open,
        is_draft,
        is_cross_repository: Some(false),
        default_branch_name: Some("main".to_owned()),
        head_ref_name: "order-up/update-branch-test".to_owned(),
        head_ref_oid: head.to_owned(),
        base_ref_name: "main".to_owned(),
        base_ref_oid: Some(base.to_owned()),
        mergeable: "MERGEABLE".to_owned(),
        merge_state_status: if behind_by.unwrap_or(0) > 0 {
            "BEHIND".to_owned()
        } else {
            "CLEAN".to_owned()
        },
        behind_by,
        auto_merge_enabled: Some(false),
        in_merge_queue: Some(false),
        all_commits_signed: Some(true),
        head_commit,
    }
}

struct UpdateBranchHarness {
    _tmp: TempDir,
    app: axum::Router,
    controller: Arc<Controller>,
    state_dir: std::path::PathBuf,
    projects_toml: std::path::PathBuf,
    paseo_home: std::path::PathBuf,
    mock_bin: std::path::PathBuf,
    write_db: OrderUpWriteDb,
    writer: Writer,
    github: ScriptedBranchUpdateGitHub,
    profile: TargetProfile,
    secret: String,
    owner_chat: Uuid,
    other_chat: Uuid,
}

impl UpdateBranchHarness {
    fn restarted_controller(&self) -> Controller {
        let mut cfg: ControllerConfig = serde_json::from_value(json!({
            "state": self.state_dir,
            "owner": "tee8z",
            "projects_file": self.projects_toml,
            "runtime": "remote",
            "remote_paseo_cwd": "/tmp/assistant",
        }))
        .unwrap();
        cfg.github_write_enabled = true;
        cfg.remote_ci_require_checks = true;
        let mut deps = ControllerDeps::production(cfg, Arc::new(self.write_db.clone())).unwrap();
        deps.github = Arc::new(self.github.clone());
        deps.paseo = Arc::new(order_up_adapters::paseo::PaseoCliClient::new(
            Arc::new(order_up_adapters::command::TokioCommandRunner::new()),
            order_up_adapters::paseo::PaseoConfig::new(&self.paseo_home)
                .with_cli_path(self.mock_bin.join("paseo")),
        ));
        Controller::new(deps)
    }
}

async fn setup_harness(initial_info: PrBranchUpdateInfo) -> UpdateBranchHarness {
    let tmp = TempDir::new().unwrap();
    let paseo_home = tmp.path().join(".paseo");
    fs::create_dir_all(&paseo_home).unwrap();
    fs::write(
        paseo_home.join("config.json"),
        json!({ "serverId": "srv_update_branch_test" }).to_string(),
    )
    .unwrap();
    let secret = load_or_create_origin_secret(&paseo_home).unwrap();

    let owner_chat = Uuid::new_v4();
    let other_chat = Uuid::new_v4();
    let mock_bin = write_mock_paseo_cli(tmp.path(), &[owner_chat, other_chat]);

    let projects_toml = tmp.path().join("projects.toml");
    fs::write(
        &projects_toml,
        r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "acme/demo"
branch = "main"
deployment = "Open a PR for review."
auto_open_pr = true

[targets.demo.merge]
mode = "approval"
approvers = ["person:tee8z"]
"#,
    )
    .unwrap();
    let registry =
        ProjectRegistry::from_toml_str(&fs::read_to_string(&projects_toml).unwrap()).unwrap();
    let profile = registry.targets.get("demo").unwrap().clone();

    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let db_path = state_dir.join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 32, Some(metrics.clone()))
        .await
        .unwrap();
    write_db
        .mutations()
        .clock()
        .pin(Some(datetime!(2026-12-30 18:00:00 UTC)));
    write_db
        .set_setting(
            "paseo_release".to_owned(),
            json!({
                "running": "0.17.4",
                "verified": "0.17.4",
                "verified_match": true,
                "refused_clients": []
            }),
        )
        .await
        .unwrap();

    let github = ScriptedBranchUpdateGitHub::new(initial_info);

    let mut cfg: ControllerConfig = serde_json::from_value(json!({
        "state": state_dir,
        "owner": "tee8z",
        "projects_file": projects_toml,
        "runtime": "remote",
        "remote_paseo_cwd": "/tmp/assistant",
    }))
    .unwrap();
    cfg.github_write_enabled = true;
    cfg.remote_ci_require_checks = true;
    let mut deps = ControllerDeps::production(cfg, Arc::new(write_db.clone())).unwrap();
    deps.github = Arc::new(github.clone());
    deps.paseo = Arc::new(order_up_adapters::paseo::PaseoCliClient::new(
        Arc::new(order_up_adapters::command::TokioCommandRunner::new()),
        order_up_adapters::paseo::PaseoConfig::new(&paseo_home)
            .with_cli_path(mock_bin.join("paseo")),
    ));
    let controller = Arc::new(Controller::new(deps));

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(1_798_653_600.0),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });
    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: Some(controller.clone()),
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_toml.clone()),
        fallback_registry: registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: Some("lab".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-30 18:00:00 UTC)),
        metrics,
    });
    let app = router(state);
    UpdateBranchHarness {
        _tmp: tmp,
        app,
        controller,
        state_dir,
        projects_toml,
        paseo_home,
        mock_bin,
        write_db,
        writer,
        github,
        profile,
        secret,
        owner_chat,
        other_chat,
    }
}

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

#[allow(clippy::too_many_arguments)]
async fn seed_run(
    h: &UpdateBranchHarness,
    head: &str,
    base: &str,
    stage: &str,
    branch: &str,
    task_spec: Option<String>,
    feedback_parent: Option<String>,
    stage_id: &str,
) -> String {
    static NEXT_ISSUE_ID: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(100);
    let issue_id = NEXT_ISSUE_ID.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let run_id = Uuid::new_v4().to_string();
    h.write_db
        .insert_run_with_paseo_binding(
            InsertRunRequest {
                run_id: Some(run_id.clone()),
                issue_id,
                identifier: format!("DEMO-{issue_id}"),
                title: "Update branch synthetic fixture".to_owned(),
                instructions: "Test update_branch".to_owned(),
                fingerprint: format!("fp-update-branch-{run_id}"),
                target_id: "demo".to_owned(),
                profile_hash: h.profile.digest(),
                stage_id: stage_id.to_owned(),
                stage_hash: Some("stage-hash".to_owned()),
                stage_spec: None,
                task_spec,
                feedback_parent,
                attach_kind: None,
                initial_stage: stage.to_owned(),
                initial_summary: "Draft PR open".to_owned(),
            },
            CreatePaseoBindingRequest {
                owner: "tee8z".to_owned(),
                paseo_server_id: "srv_update_branch_test".to_owned(),
                conversation_agent_id: h.owner_chat.to_string(),
                workspace_id: Some(format!("wks_{}", h.owner_chat)),
                submission_id: format!("sub-{}", &run_id[..8]),
                mode: "direct".to_owned(),
            },
        )
        .await
        .unwrap();
    h.write_db
        .update_run_fields(UpdateRunFieldsRequest {
            run_id: run_id.clone(),
            base: Some(base.to_owned()),
            head: Some(head.to_owned()),
            tree: Some("3".repeat(40)),
            pr_url: Some("https://github.com/acme/demo/pull/42".to_owned()),
            published_head: Some(head.to_owned()),
            published_branch: Some(branch.to_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
    run_id
}

fn signed_headers(secret: &str, chat: Uuid, submission: &str) -> Vec<(String, String)> {
    let payload = OriginContextPayload {
        v: 1,
        owner: "tee8z".to_owned(),
        server_id: "srv_update_branch_test".to_owned(),
        agent_id: chat.to_string(),
        workspace_id: Some(format!("wks_{chat}")),
        issued_at: Some(1_798_653_600),
    };
    let (ctx, proof) = sign_origin_context(&payload, secret);
    vec![
        (HEADER_ORIGIN_CONTEXT.to_owned(), ctx),
        (HEADER_ORIGIN_PROOF.to_owned(), proof),
        (HEADER_SUBMISSION_ID.to_owned(), submission.to_owned()),
    ]
}

async fn post_rpc(
    app: &axum::Router,
    body: &Value,
    extra_headers: &[(String, String)],
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/rpc")
        .header(header::HOST, "127.0.0.1:8741")
        .header(header::CONTENT_TYPE, "application/json")
        .header(LOCAL_API_HEADER, "1");
    for (k, v) in extra_headers {
        builder = builder.header(k.as_str(), v.as_str());
    }
    let req = builder.body(Body::from(body.to_string())).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn get_run_detail(app: &axum::Router, run_id: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/v1/runs/{run_id}"))
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

#[tokio::test]
async fn update_branch_positive_confirms_fresh_head_preserves_draft_and_invalidates_approvals() {
    let head_old = "1".repeat(40);
    let head_new = "2".repeat(40);
    let base_old = "0".repeat(40);
    let base_new = "9".repeat(40);

    let h = setup_harness(base_pr_info(&head_old, &base_old, true, Some(2))).await;
    let run_id = seed_run(
        &h,
        &head_old,
        &base_old,
        "pr_open",
        "order-up/update-branch-test",
        None,
        None,
        "",
    )
    .await;

    // Seed prior human approval and land authorization on the old head.
    let approval_key = format!("git-approval:{run_id}:1:{head_old}");
    let auth_key = format!("land-authorization:{run_id}:1:{head_old}:person:tee8z");
    h.write_db
        .set_setting(
            approval_key.clone(),
            json!({"decision": "approve", "head": head_old}),
        )
        .await
        .unwrap();
    h.write_db
        .set_setting(auth_key.clone(), json!({"source_head": head_old}))
        .await
        .unwrap();

    // Pre-flight inspect returns behind_by = 2 (draft=true); post-update inspect returns fresh
    // merge commit incorporating both head_old and base_old (draft=true).
    {
        let mut q = h.github.inspect_queue.lock().unwrap();
        q.push_back(Ok(base_pr_info(&head_old, &base_old, true, Some(2))));
        q.push_back(Ok(base_pr_info_with_parents(
            &head_new,
            &base_new,
            true,
            Some(0),
            vec![head_old.clone(), base_old.clone()],
        )));
    }

    let hdrs = signed_headers(&h.secret, h.owner_chat, "sub-pos-12345");
    let (status, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
        &hdrs,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["action"], "update_branch");
    assert_eq!(body["status"], "updated");
    assert_eq!(body["confirmed"], true);
    assert_eq!(body["previous_head"], head_old);
    assert_eq!(body["head"], head_new);
    assert_eq!(body["new_head"], head_new);
    assert_eq!(body["is_draft"], true);
    assert_eq!(body["changed"], true);
    assert_eq!(body["requires_fresh_ci"], true);
    assert_eq!(body["requires_fresh_review"], true);
    assert_eq!(body["approvals_invalidated"], true);
    assert_eq!(body["invalidated_approval_count"], 2);

    // GitHub update_pr_branch was called exactly once with expected_head_sha.
    assert_eq!(
        h.github.calls(),
        vec![("acme/demo".to_owned(), 42, head_old.clone())]
    );

    // DB run head advanced, tree cleared, stage preserved, approvals invalidated, nothing queued.
    let updated_run = h
        .write_db
        .read_handle()
        .run_by_id(&run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated_run.head.as_deref(), Some(head_new.as_str()));
    assert_eq!(
        updated_run.published_head.as_deref(),
        Some(head_new.as_str())
    );
    assert_eq!(updated_run.tree, None);
    assert_eq!(updated_run.base.as_deref(), Some(base_new.as_str()));
    assert_eq!(updated_run.stage, "pr_open");
    assert!(h
        .write_db
        .setting_value(&approval_key)
        .await
        .unwrap()
        .is_none());
    assert!(h.write_db.setting_value(&auth_key).await.unwrap().is_none());
    assert!(h.write_db.active_land_queue().await.unwrap().is_empty());
    assert!(h.write_db.active_git_queue().await.unwrap().is_empty());

    // Audit trail recorded actor and run in run_thread_events.
    let snapshot = h
        .write_db
        .read_handle()
        .run_thread_snapshot(&run_id, 0)
        .await
        .unwrap()
        .unwrap();
    let audit = snapshot
        .events
        .iter()
        .find(|e| e.kind == "pr_branch_updated")
        .expect("expected pr_branch_updated audit event");
    let payload: Value = serde_json::from_str(&audit.payload_json).unwrap();
    assert_eq!(payload["actor_owner"], "tee8z");
    assert_eq!(payload["conversation_agent_id"], h.owner_chat.to_string());
    assert_eq!(payload["submission_id"], "sub-pos-12345");
    assert_eq!(payload["run_id"], run_id);
    assert_eq!(payload["previous_head"], head_old);
    assert_eq!(payload["new_head"], head_new);

    // GET /api/v1/runs/{id} (consumed by run_pr) returns the confirmed new head.
    let (get_st, detail) = get_run_detail(&h.app, &run_id).await;
    assert_eq!(get_st, StatusCode::OK, "detail={detail}");
    assert_eq!(detail["run"]["head"], head_new);
    assert_eq!(detail["run"]["published_head"], head_new);
    assert_eq!(detail["run"]["tree"], Value::Null);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn update_branch_noop_when_already_up_to_date_does_not_write_or_invalidate() {
    let head = "1".repeat(40);
    let base = "0".repeat(40);
    let h = setup_harness(base_pr_info(&head, &base, false, Some(0))).await;
    let run_id = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/update-branch-test",
        None,
        None,
        "",
    )
    .await;
    let approval_key = format!("git-approval:{run_id}:1:{head}");
    h.write_db
        .set_setting(
            approval_key.clone(),
            json!({"decision": "approve", "head": head}),
        )
        .await
        .unwrap();

    let hdrs = signed_headers(&h.secret, h.owner_chat, "sub-noop-1234");
    let (status, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &hdrs,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["action"], "update_branch");
    assert_eq!(body["status"], "up_to_date");
    assert_eq!(body["changed"], false);
    assert_eq!(body["requires_fresh_ci"], false);
    assert_eq!(body["requires_fresh_review"], false);
    assert_eq!(body["approvals_invalidated"], false);
    assert!(h.github.calls().is_empty());
    assert!(h
        .write_db
        .setting_value(&approval_key)
        .await
        .unwrap()
        .is_some());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn update_branch_denied_and_stale_outcomes_fail_closed_without_mutation() {
    let head = "1".repeat(40);
    let base = "0".repeat(40);
    let h = setup_harness(base_pr_info(&head, &base, true, Some(1))).await;
    let run_id = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/update-branch-test",
        None,
        None,
        "",
    )
    .await;
    let owner_hdrs = signed_headers(&h.secret, h.owner_chat, "sub-deny-1234");

    // 1. Missing signed origin headers -> denied.
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &[],
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(h.github.calls().is_empty());

    // 2. Forged HMAC proof -> 403 Forbidden.
    let mut forged = owner_hdrs.clone();
    forged[1].1 = "0".repeat(64);
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &forged,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert!(h.github.calls().is_empty());

    // 3. Different conversation -> denied.
    let other_hdrs = signed_headers(&h.secret, h.other_chat, "sub-other-123");
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &other_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(h.github.calls().is_empty());

    // 4. Arbitrary extra fields (text/repository/branch/owner/url) -> denied.
    let (st, _) = post_rpc(
        &h.app,
        &json!({
            "action": "update_branch",
            "run_id": run_id,
            "head": head,
            "repository": "evil/repo"
        }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 5. Fork PR -> denied.
    {
        let mut info = base_pr_info(&head, &base, true, Some(1));
        info.is_cross_repository = Some(true);
        h.github.inspect_queue.lock().unwrap().push_back(Ok(info));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 6. Merge conflicts -> denied.
    {
        let mut info = base_pr_info(&head, &base, true, Some(1));
        info.mergeable = "CONFLICTING".to_owned();
        info.merge_state_status = "DIRTY".to_owned();
        h.github.inspect_queue.lock().unwrap().push_back(Ok(info));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 7. GitHub auto-merge enabled -> denied.
    {
        let mut info = base_pr_info(&head, &base, false, Some(1));
        info.auto_merge_enabled = Some(true);
        h.github.inspect_queue.lock().unwrap().push_back(Ok(info));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 8. Unsigned commits -> denied.
    {
        let mut info = base_pr_info(&head, &base, false, Some(1));
        info.all_commits_signed = Some(false);
        h.github.inspect_queue.lock().unwrap().push_back(Ok(info));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 9. Stale live head on GitHub -> denied.
    {
        let mut info = base_pr_info(&"9".repeat(40), &base, true, Some(1));
        info.head_ref_oid = "9".repeat(40);
        h.github.inspect_queue.lock().unwrap().push_back(Ok(info));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 10. Changed base ref (stacked / non-default base) -> denied.
    {
        let mut info = base_pr_info(&head, &base, true, Some(1));
        info.base_ref_name = "order-up/parent-branch".to_owned();
        h.github.inspect_queue.lock().unwrap().push_back(Ok(info));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 11. Pinned parent run (`feedback_parent` set) and release task_spec -> denied.
    let pinned_run = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/pinned-child",
        None,
        Some(run_id.clone()),
        "",
    )
    .await;
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": pinned_run, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let release_run = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/release-work",
        Some(json!({"kind": "release"}).to_string()),
        None,
        "",
    )
    .await;
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": release_run, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 11b. Default branch write target (`published_branch == "main"`) -> denied.
    let default_branch_run = seed_run(&h, &head, &base, "pr_open", "main", None, None, "").await;
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": default_branch_run, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(h.github.calls().is_empty());

    // 11c. GitHub 422 stale expected_head_sha conflict -> denied without mutating DB head.
    {
        h.github
            .inspect_queue
            .lock()
            .unwrap()
            .push_back(Ok(base_pr_info(&head, &base, true, Some(1))));
        h.github
            .update_queue
            .lock()
            .unwrap()
            .push_back(Err(AdapterError::conflict(
                None,
                "expected head sha didn't match current ref",
            )));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    let unchanged = h
        .write_db
        .read_handle()
        .run_by_id(&run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged.head.as_deref(), Some(head.as_str()));
    h.github.clear_calls();

    // 11d. Concurrent active run on the same PR -> denied.
    let _concurrent = seed_run(
        &h,
        &head,
        &base,
        "coding",
        "order-up/update-branch-test",
        None,
        None,
        "",
    )
    .await;
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 12. Queued in Land Queue -> denied.
    h.write_db
        .enqueue_land_pr(EnqueueLandRequest {
            repository: "acme/demo".to_owned(),
            target_id: "demo".to_owned(),
            pr_number: 42,
            pr_url: "https://github.com/acme/demo/pull/42".to_owned(),
            branch: "order-up/update-branch-test".to_owned(),
            base_branch: "main".to_owned(),
            queued_head: head.clone(),
            patch_id: None,
            run_id: Some(run_id.clone()),
            queued_by: "person:tee8z".to_owned(),
            depends_on_pr: None,
        })
        .await
        .unwrap();
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 13. Outdated Paseo peer -> denied.
    h.write_db
        .set_setting(
            "paseo_release".to_owned(),
            json!({ "running": "0.16.0", "verified": "0.17.4", "verified_match": false }),
        )
        .await
        .unwrap();
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn update_branch_ambiguous_outcomes_unknown_preflight_and_pending_confirmation() {
    let head = "1".repeat(40);
    let base = "0".repeat(40);
    let h = setup_harness(base_pr_info(&head, &base, true, Some(1))).await;
    let run_id = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/update-branch-test",
        None,
        None,
        "",
    )
    .await;
    let owner_hdrs = signed_headers(&h.secret, h.owner_chat, "sub-ambig-123");

    // 1. Pre-flight unknown mergeability -> fail closed, no write.
    {
        let mut info = base_pr_info(&head, &base, true, Some(1));
        info.mergeable = "UNKNOWN".to_owned();
        h.github.inspect_queue.lock().unwrap().push_back(Ok(info));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    // 2. GitHub accepts 202, but re-inspection still shows old head -> pending (not confirmed).
    h.github.clear_calls();
    {
        let mut q = h.github.inspect_queue.lock().unwrap();
        q.push_back(Ok(base_pr_info(&head, &base, true, Some(2))));
        q.push_back(Ok(base_pr_info(&head, &base, true, Some(2))));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["action"], "update_branch");
    assert_eq!(body["status"], "pending");
    assert_eq!(body["confirmed"], false);
    assert_eq!(body["new_head"], Value::Null);
    assert_eq!(body["head"], head);
    assert_eq!(body["requires_fresh_ci"], true);
    assert_eq!(body["requires_fresh_review"], true);

    // Run head was NOT overwritten while unconfirmed; pending audit event recorded.
    let run = h
        .write_db
        .read_handle()
        .run_by_id(&run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.head.as_deref(), Some(head.as_str()));

    // 3. GitHub accepts 202, and re-inspection fails transiently -> pending (not confirmed),
    // and repeat call performs read-only reconciliation without issuing a second GitHub write!
    h.github.clear_calls();
    let owner_hdrs_2 = signed_headers(&h.secret, h.owner_chat, "sub-ambig-456");
    {
        let mut q = h.github.inspect_queue.lock().unwrap();
        q.push_back(Err(AdapterError::unavailable("transient github error")));
    }
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head }),
        &owner_hdrs_2,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["action"], "update_branch");
    assert_eq!(body["status"], "pending");
    assert_eq!(body["confirmed"], false);
    assert_eq!(body["new_head"], Value::Null);
    assert!(
        h.github.calls().is_empty(),
        "repeat call while pending must never issue a second GitHub write"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn update_branch_delayed_confirmation_across_stopped_draft_hold_restart_and_run_pr_api() {
    let head_old = "1".repeat(40);
    let head_new = "2".repeat(40);
    let base_old = "0".repeat(40);
    let base_new = "9".repeat(40);

    let h = setup_harness(base_pr_info(&head_old, &base_old, true, Some(2))).await;
    // Stopped draft run in `needs_you` (not polled by `watch_open_prs`).
    let run_id = seed_run(
        &h,
        &head_old,
        &base_old,
        "needs_you",
        "order-up/update-branch-test",
        None,
        None,
        "",
    )
    .await;

    let approval_key = format!("git-approval:{run_id}:1:{head_old}");
    let auth_key = format!("land-authorization:{run_id}:1:{head_old}:person:tee8z");
    h.write_db
        .set_setting(
            approval_key.clone(),
            json!({"decision": "approve", "head": head_old}),
        )
        .await
        .unwrap();
    h.write_db
        .set_setting(auth_key.clone(), json!({"source_head": head_old}))
        .await
        .unwrap();

    // 1. Initial call: GitHub returns 202 Accepted, immediate re-inspect still sees head_old -> pending.
    {
        let mut q = h.github.inspect_queue.lock().unwrap();
        q.push_back(Ok(base_pr_info(&head_old, &base_old, true, Some(2))));
        q.push_back(Ok(base_pr_info(&head_old, &base_old, true, Some(2))));
    }
    let hdrs = signed_headers(&h.secret, h.owner_chat, "sub-delay-001");
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
        &hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["action"], "update_branch");
    assert_eq!(body["status"], "pending");
    assert_eq!(body["confirmed"], false);
    assert_eq!(h.github.calls().len(), 1);

    // run_pr API (`GET /api/v1/runs/{id}`) truthfully still shows head_old while pending.
    let (get_st, detail) = get_run_detail(&h.app, &run_id).await;
    assert_eq!(get_st, StatusCode::OK);
    assert_eq!(detail["run"]["head"], head_old);

    // 2. Stale approval / publish_pr / merge_pr are blocked while pending.
    let (pub_st, pub_body) = post_rpc(
        &h.app,
        &json!({ "action": "publish_pr", "run_id": run_id, "head": head_old }),
        &[],
    )
    .await;
    assert_eq!(pub_st, StatusCode::BAD_REQUEST, "body={pub_body}");
    assert!(
        pub_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("branch update is pending"),
        "expected pending block, got {pub_body}"
    );

    // 3. Repeat update_branch call while still unchanged -> returns pending with ZERO repeat write.
    {
        h.github
            .inspect_queue
            .lock()
            .unwrap()
            .push_back(Ok(base_pr_info(&head_old, &base_old, true, Some(2))));
    }
    let hdrs_repeat = signed_headers(&h.secret, h.owner_chat, "sub-delay-002");
    let (st, repeat_body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
        &hdrs_repeat,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={repeat_body}");
    assert_eq!(repeat_body["status"], "pending");
    assert_eq!(
        h.github.calls().len(),
        1,
        "repeat call must never retry GitHub write"
    );

    // 4. Execution hold (`git_pause`) defers reconciliation without mutating run or approvals.
    h.write_db
        .set_setting("git_pause".to_owned(), json!(true))
        .await
        .unwrap();
    let deferred = h
        .controller
        .reconcile_pending_branch_updates()
        .await
        .unwrap();
    assert_eq!(deferred, 0);
    assert_eq!(
        h.write_db
            .read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap()
            .head
            .as_deref(),
        Some(head_old.as_str())
    );
    h.write_db
        .delete_setting("git_pause".to_owned())
        .await
        .unwrap();

    // 5. Simulate controller restart after hold clears; GitHub now surfaces the merge commit
    // incorporating both head_old and base_old. Read-only reconciliation confirms it!
    {
        h.github
            .inspect_queue
            .lock()
            .unwrap()
            .push_back(Ok(base_pr_info_with_parents(
                &head_new,
                &base_new,
                true,
                Some(0),
                vec![head_old.clone(), base_old.clone()],
            )));
    }
    let restarted = h.restarted_controller();
    let confirmed = restarted.reconcile_pending_branch_updates().await.unwrap();
    assert_eq!(confirmed, 1);
    assert_eq!(
        h.github.calls().len(),
        1,
        "restart reconciliation must be read-only and never retry GitHub write"
    );

    // 6. Verify run_pr API (`GET /api/v1/runs/{id}`) now returns head_new, tree cleared,
    // old approvals invalidated, and pending intent cleared.
    let (get_st, detail_after) = get_run_detail(&h.app, &run_id).await;
    assert_eq!(get_st, StatusCode::OK);
    assert_eq!(detail_after["run"]["head"], head_new);
    assert_eq!(detail_after["run"]["published_head"], head_new);
    assert_eq!(detail_after["run"]["tree"], Value::Null);
    assert_eq!(detail_after["run"]["stage"], "needs_you");
    assert!(h
        .write_db
        .setting_value(&approval_key)
        .await
        .unwrap()
        .is_none());
    assert!(h.write_db.setting_value(&auth_key).await.unwrap().is_none());
    assert!(h
        .write_db
        .pending_pr_branch_update(&run_id, 1)
        .await
        .unwrap()
        .is_none());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn update_branch_rejects_unrelated_head_movement_and_ambiguous_write_without_retrying() {
    let head_old = "1".repeat(40);
    let head_unrelated = "7".repeat(40);
    let base_old = "0".repeat(40);

    let h = setup_harness(base_pr_info(&head_old, &base_old, true, Some(2))).await;
    let run_id = seed_run(
        &h,
        &head_old,
        &base_old,
        "pr_open",
        "order-up/update-branch-test",
        None,
        None,
        "",
    )
    .await;
    let approval_key = format!("git-approval:{run_id}:1:{head_old}");
    h.write_db
        .set_setting(
            approval_key.clone(),
            json!({"decision": "approve", "head": head_old}),
        )
        .await
        .unwrap();

    // 1. Ambiguous transport error from update_pr_branch -> returns pending, persists intent, never retries.
    {
        h.github
            .inspect_queue
            .lock()
            .unwrap()
            .push_back(Ok(base_pr_info(&head_old, &base_old, true, Some(2))));
        h.github
            .update_queue
            .lock()
            .unwrap()
            .push_back(Err(AdapterError::unavailable("connection reset")));
    }
    let hdrs = signed_headers(&h.secret, h.owner_chat, "sub-unrel-001");
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
        &hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["action"], "update_branch");
    assert_eq!(body["status"], "pending");
    assert_eq!(h.github.calls().len(), 1);

    // 2. GitHub moves to an unrelated single-parent commit (does NOT incorporate base_old).
    // Reconciliation must NEVER trust head_unrelated into runs.head, must invalidate old approval,
    // and must block repeat writes.
    {
        h.github
            .inspect_queue
            .lock()
            .unwrap()
            .push_back(Ok(base_pr_info_with_parents(
                &head_unrelated,
                &base_old,
                true,
                Some(2),
                vec![head_old.clone()],
            )));
    }
    let confirmed = h
        .controller
        .reconcile_pending_branch_updates()
        .await
        .unwrap();
    assert_eq!(confirmed, 0);

    let (get_st, detail) = get_run_detail(&h.app, &run_id).await;
    assert_eq!(get_st, StatusCode::OK);
    assert_eq!(
        detail["run"]["head"], head_old,
        "unrelated head must never become trusted in runs.head"
    );
    assert!(
        h.write_db
            .setting_value(&approval_key)
            .await
            .unwrap()
            .is_none(),
        "stale approval must be invalidated when unrelated head is observed"
    );

    // 3. Repeat update_branch call is refused without issuing another GitHub write.
    let hdrs_2 = signed_headers(&h.secret, h.owner_chat, "sub-unrel-002");
    let (st, err_body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
        &hdrs_2,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={err_body}");
    assert_eq!(h.github.calls().len(), 1);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn update_branch_refuses_unknown_peer_and_malformed_or_nested_pinned_task_metadata() {
    let head = "1".repeat(40);
    let base = "0".repeat(40);
    let h = setup_harness(base_pr_info(&head, &base, true, Some(1))).await;
    let hdrs = signed_headers(&h.secret, h.owner_chat, "sub-meta-001");

    // 1. Malformed JSON task_spec -> refused.
    let malformed_run = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/malformed-spec",
        Some("{not-valid-json".to_owned()),
        None,
        "",
    )
    .await;
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": malformed_run, "head": head }),
        &hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 2. Non-object JSON task_spec -> refused.
    let array_spec_run = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/array-spec",
        Some("[\"implement\"]".to_owned()),
        None,
        "",
    )
    .await;
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": array_spec_run, "head": head }),
        &hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 3. Nested pinned-parent metadata -> refused.
    let nested_pinned_run = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/nested-pinned",
        Some(json!({ "kind": "implement", "meta": { "parent_pr": 19 } }).to_string()),
        None,
        "",
    )
    .await;
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": nested_pinned_run, "head": head }),
        &hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 4. Nested release metadata -> refused.
    let nested_release_run = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/nested-release",
        Some(json!({ "kind": "implement", "labels": [{ "release_tag": "v1.2.3" }] }).to_string()),
        None,
        "",
    )
    .await;
    let (st, _) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": nested_release_run, "head": head }),
        &hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 5. Unknown/missing paseo_release peer -> refused.
    let clean_run = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        "order-up/update-branch-test",
        None,
        None,
        "",
    )
    .await;
    h.write_db
        .delete_setting("paseo_release".to_owned())
        .await
        .unwrap();
    let (st, body) = post_rpc(
        &h.app,
        &json!({ "action": "update_branch", "run_id": clean_run, "head": head }),
        &hdrs,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={body}");
    assert!(h.github.calls().is_empty());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn update_branch_immediate_and_delayed_confirmation_reject_invalid_parent_proofs_without_extra_writes(
) {
    let head_old = "1".repeat(40);
    let head_new = "2".repeat(40);
    let base_pinned = "0".repeat(40);
    let base_unpinned = "9".repeat(40);
    let extra_parent = "8".repeat(40);

    let invalid_fresh_cases: Vec<(&str, PrBranchUpdateInfo)> = vec![
        (
            "wrong parent order [base, previous_head]",
            base_pr_info_with_parents(
                &head_new,
                &base_pinned,
                true,
                Some(0),
                vec![base_pinned.clone(), head_old.clone()],
            ),
        ),
        (
            "changed unpinned base even when behind_by == 0",
            base_pr_info_with_parents(
                &head_new,
                &base_unpinned,
                true,
                Some(0),
                vec![head_old.clone(), base_unpinned.clone()],
            ),
        ),
        (
            "extra third parent (octopus merge)",
            base_pr_info_with_parents(
                &head_new,
                &base_pinned,
                true,
                Some(0),
                vec![head_old.clone(), base_pinned.clone(), extra_parent.clone()],
            ),
        ),
        (
            "truncated parent pagination (has_next_page = true)",
            base_pr_info_with_head_commit(
                &head_new,
                &base_pinned,
                true,
                Some(0),
                Some(HeadCommitLineage {
                    oid: head_new.clone(),
                    parents: vec![head_old.clone(), base_pinned.clone()],
                    total_parent_count: 2,
                    parents_has_next_page: true,
                }),
            ),
        ),
        (
            "missing head_commit metadata (e.g. missing/mismatched oid or malformed parent entry)",
            base_pr_info_with_head_commit(&head_new, &base_pinned, true, Some(0), None),
        ),
        (
            "mismatched head_commit.oid != headRefOid",
            base_pr_info_with_head_commit(
                &head_new,
                &base_pinned,
                true,
                Some(0),
                Some(HeadCommitLineage {
                    oid: extra_parent.clone(),
                    parents: vec![head_old.clone(), base_pinned.clone()],
                    total_parent_count: 2,
                    parents_has_next_page: false,
                }),
            ),
        ),
    ];

    // 1. Immediate confirmation path: every invalid parent proof fails closed on the initial RPC,
    // invalidates stale approvals, preserves runs.head, and refuses repeat RPCs with zero extra writes.
    for (idx, (label, bad_fresh)) in invalid_fresh_cases.iter().enumerate() {
        let h = setup_harness(base_pr_info(&head_old, &base_pinned, true, Some(2))).await;
        let run_id = seed_run(
            &h,
            &head_old,
            &base_pinned,
            "pr_open",
            "order-up/update-branch-test",
            None,
            None,
            "",
        )
        .await;
        let approval_key = format!("git-approval:{run_id}:1:{head_old}");
        h.write_db
            .set_setting(
                approval_key.clone(),
                json!({ "decision": "approve", "head": head_old }),
            )
            .await
            .unwrap();

        {
            let mut q = h.github.inspect_queue.lock().unwrap();
            q.push_back(Ok(base_pr_info(&head_old, &base_pinned, true, Some(2))));
            q.push_back(Ok(bad_fresh.clone()));
        }
        let hdrs = signed_headers(&h.secret, h.owner_chat, &format!("sub-imm-{idx}"));
        let (st, body) = post_rpc(
            &h.app,
            &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
            &hdrs,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "immediate confirmation must reject {label}; body={body}"
        );
        assert_eq!(
            h.github.calls().len(),
            1,
            "immediate rejection of {label} must not issue extra GitHub writes"
        );
        let run = h
            .write_db
            .read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            run.head.as_deref(),
            Some(head_old.as_str()),
            "immediate rejection of {label} must keep runs.head unchanged"
        );
        assert!(
            h.write_db
                .setting_value(&approval_key)
                .await
                .unwrap()
                .is_none(),
            "immediate rejection of {label} must invalidate prior approvals"
        );

        // Repeat RPC must remain refused with ZERO extra GitHub writes.
        let hdrs_2 = signed_headers(&h.secret, h.owner_chat, &format!("sub-imm-rep-{idx}"));
        let (st_2, body_2) = post_rpc(
            &h.app,
            &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
            &hdrs_2,
        )
        .await;
        assert_eq!(
            st_2,
            StatusCode::BAD_REQUEST,
            "repeat call after immediate rejection of {label} must stay refused; body={body_2}"
        );
        assert_eq!(h.github.calls().len(), 1);
        close_writer(h.writer).await;
    }

    // 2. Delayed confirmation path: initial 202 returns `pending`, then delayed read-only
    // reconciliation observes the invalid parent proof and fails closed without extra writes.
    for (idx, (label, bad_fresh)) in invalid_fresh_cases.iter().enumerate() {
        let h = setup_harness(base_pr_info(&head_old, &base_pinned, true, Some(2))).await;
        let run_id = seed_run(
            &h,
            &head_old,
            &base_pinned,
            "pr_open",
            "order-up/update-branch-test",
            None,
            None,
            "",
        )
        .await;
        let approval_key = format!("git-approval:{run_id}:1:{head_old}");
        h.write_db
            .set_setting(
                approval_key.clone(),
                json!({ "decision": "approve", "head": head_old }),
            )
            .await
            .unwrap();

        {
            let mut q = h.github.inspect_queue.lock().unwrap();
            q.push_back(Ok(base_pr_info(&head_old, &base_pinned, true, Some(2))));
            q.push_back(Ok(base_pr_info(&head_old, &base_pinned, true, Some(2))));
            q.push_back(Ok(bad_fresh.clone()));
        }
        let hdrs = signed_headers(&h.secret, h.owner_chat, &format!("sub-del-{idx}"));
        let (st, body) = post_rpc(
            &h.app,
            &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
            &hdrs,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "body={body}");
        assert_eq!(body["status"], "pending");
        assert_eq!(h.github.calls().len(), 1);

        let confirmed = h
            .controller
            .reconcile_pending_branch_updates()
            .await
            .unwrap();
        assert_eq!(confirmed, 0, "delayed confirmation must reject {label}");
        assert_eq!(
            h.github.calls().len(),
            1,
            "delayed rejection of {label} must not issue extra GitHub writes"
        );
        let run = h
            .write_db
            .read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.head.as_deref(), Some(head_old.as_str()));
        assert!(h
            .write_db
            .setting_value(&approval_key)
            .await
            .unwrap()
            .is_none());

        // Subsequent RPC sees unresolved intent and refuses with ZERO extra GitHub writes.
        let hdrs_2 = signed_headers(&h.secret, h.owner_chat, &format!("sub-del-rep-{idx}"));
        let (st_2, body_2) = post_rpc(
            &h.app,
            &json!({ "action": "update_branch", "run_id": run_id, "head": head_old }),
            &hdrs_2,
        )
        .await;
        assert_eq!(
            st_2,
            StatusCode::BAD_REQUEST,
            "repeat call after delayed rejection of {label} must stay refused; body={body_2}"
        );
        assert_eq!(h.github.calls().len(), 1);
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn close_pr_requires_owner_exact_publication_and_confirmed_unmerged_state() {
    let head = "1".repeat(40);
    let base = "2".repeat(40);
    let open = base_pr_info(&head, &base, true, Some(0));
    let h = setup_harness(open.clone()).await;
    let id = seed_run(
        &h,
        &head,
        &base,
        "pr_open",
        &open.head_ref_name,
        None,
        None,
        "",
    )
    .await;
    let body = json!({"action":"close_pr","run_id":id,"head":head});
    let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
    let other = signed_headers(&h.secret, h.other_chat, "sub-close-54321");
    for headers in [&[][..], &other[..]] {
        assert_eq!(
            post_rpc(&h.app, &body, headers).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    for (field, value) in [
        ("pr_url", json!(open.url)),
        ("head", json!("abc")),
        ("head", json!(base)),
    ] {
        let mut invalid = body.clone();
        invalid[field] = value;
        assert_eq!(
            post_rpc(&h.app, &invalid, &owner).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    let guard = h
        .write_db
        .land_admission("ACME/demo", 42)
        .lock_owned()
        .await;
    assert_eq!(
        post_rpc(&h.app, &body, &owner).await.0,
        StatusCode::BAD_REQUEST
    );
    drop(guard);
    for invalid in [
        PrBranchUpdateInfo {
            state: PullRequestState::Merged,
            ..open.clone()
        },
        PrBranchUpdateInfo {
            head_ref_oid: base.clone(),
            ..open.clone()
        },
        PrBranchUpdateInfo {
            head_ref_name: "order-up/other".into(),
            ..open.clone()
        },
        PrBranchUpdateInfo {
            number: 41,
            ..open.clone()
        },
        PrBranchUpdateInfo {
            is_cross_repository: None,
            ..open.clone()
        },
        PrBranchUpdateInfo {
            in_merge_queue: Some(true),
            ..open.clone()
        },
        PrBranchUpdateInfo {
            auto_merge_enabled: Some(true),
            ..open.clone()
        },
    ] {
        h.github
            .inspect_queue
            .lock()
            .unwrap()
            .push_back(Ok(invalid));
        assert_eq!(
            post_rpc(&h.app, &body, &owner).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    // Capture a landing request while the PR is open, then resume it
    // after close has released the per-PR admission guard.
    let stale_land = close_land_request(&open, &head, &id);
    // The head moves between initial inspection and the last pre-write check.
    h.github.inspect_queue.lock().unwrap().extend([
        Ok(open.clone()),
        Ok(PrBranchUpdateInfo {
            head_ref_oid: base.clone(),
            ..open.clone()
        }),
    ]);
    assert_eq!(
        post_rpc(&h.app, &body, &owner).await.0,
        StatusCode::BAD_REQUEST
    );
    assert!(h.github.closes.lock().unwrap().is_empty());
    // A successful PATCH with an open readback must not settle the run.
    assert_eq!(
        post_rpc(&h.app, &body, &owner).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        get_run_detail(&h.app, &id).await.1["run"]["stage"],
        "pr_open"
    );
    assert!(h
        .write_db
        .enqueue_land_pr(stale_land.clone())
        .await
        .is_err());
    h.github
        .inspect_queue
        .lock()
        .unwrap()
        .extend([Ok(open.clone()), Ok(open.clone())]);
    *h.github.default_info.lock().unwrap() = PrBranchUpdateInfo {
        state: PullRequestState::Closed,
        ..open
    };
    for (changed, expected_status) in [(true, "closed"), (false, "already_closed")] {
        let (status, result) = post_rpc(&h.app, &body, &owner).await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["confirmed"], true);
        assert_eq!(result["status"], expected_status);
        assert_eq!(result["changed"], changed);
        assert_eq!(result["run_id"], id);
        assert_eq!(result["head"], head);
        assert_eq!(result["merged"], false);
        assert_eq!(
            get_run_detail(&h.app, &id).await.1["run"]["stage"],
            "closed"
        );
    }
    assert!(h.write_db.enqueue_land_pr(stale_land).await.is_err());
    assert!(h.write_db.active_land_queue().await.unwrap().is_empty());
    assert_eq!(
        *h.github.closes.lock().unwrap(),
        vec![("acme/demo".into(), 42); 2]
    );
    assert!(h.github.calls().is_empty());
    close_writer(h.writer).await;
}

fn close_land_request(open: &PrBranchUpdateInfo, head: &str, id: &str) -> EnqueueLandRequest {
    EnqueueLandRequest {
        repository: "acme/demo".into(),
        target_id: "demo".into(),
        pr_number: 42,
        pr_url: open.url.clone(),
        branch: open.head_ref_name.clone(),
        base_branch: "main".into(),
        queued_head: head.to_owned(),
        patch_id: None,
        run_id: Some(id.to_owned()),
        queued_by: "tee8z".into(),
        depends_on_pr: None,
    }
}

async fn close_fixture(stage: &str) -> (UpdateBranchHarness, Value, EnqueueLandRequest) {
    let head = "1".repeat(40);
    let base = "2".repeat(40);
    let open = base_pr_info(&head, &base, true, Some(0));
    let h = setup_harness(open.clone()).await;
    let id = seed_run(&h, &head, &base, stage, &open.head_ref_name, None, None, "").await;
    (
        h,
        json!({"action":"close_pr","run_id":id,"head":head}),
        close_land_request(&open, &head, &id),
    )
}

#[tokio::test]
async fn close_pr_and_branch_update_exclude_each_other_across_runs_and_restart() {
    use order_up_db::{PendingPrBranchUpdate, PendingPrBranchUpdateStatus};

    let (h, _, request) = close_fixture("pr_open").await;
    let run = h
        .write_db
        .read_handle()
        .run_by_id(request.run_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    let unrelated = PendingPrBranchUpdate {
        run_id: "sibling".into(),
        attempt: 1,
        target_id: run.target_id.clone(),
        profile_hash: run.profile_hash.clone(),
        repository: "Acme/Demo".into(),
        pr_url: "https://github.com/Acme/Demo/pull/43".into(),
        pr_number: 43,
        branch: "order-up/other".into(),
        base_branch: "main".into(),
        previous_head: request.queued_head.clone(),
        expected_base_oid: "2".repeat(40),
        expected_is_draft: true,
        actor_owner: "tee8z".into(),
        server_id: "srv_test".into(),
        conversation_agent_id: h.owner_chat.to_string(),
        submission_id: "sub-update-12345".into(),
        status: PendingPrBranchUpdateStatus::Pending,
        observed_head: None,
        reason: None,
    };
    let conflicts = [
        PendingPrBranchUpdate {
            run_id: run.id.clone(),
            ..unrelated.clone()
        },
        PendingPrBranchUpdate {
            pr_number: 42,
            pr_url: request.pr_url.clone(),
            ..unrelated.clone()
        },
        PendingPrBranchUpdate {
            branch: request.branch.clone(),
            ..unrelated.clone()
        },
    ];
    let db = &h.write_db;
    for intent in &conflicts {
        db.create_pending_pr_branch_update(intent.clone())
            .await
            .unwrap();
        let err = db
            .reserve_pr_close(request.repository.clone(), 42, run.clone())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Close authorization changed"),
            "{err}"
        );
        assert!(!db
            .has_pending_pr_close(&request.repository, 42, &run)
            .await
            .unwrap());
        db.clear_pending_pr_branch_update(intent.run_id.clone(), intent.attempt)
            .await
            .unwrap();
    }

    let key = order_up_db::controller_store::pending_pr_branch_update_key("sibling", 1);
    db.set_setting(key.clone(), json!({"run_id":"sibling"}))
        .await
        .unwrap();
    let err = db
        .reserve_pr_close(request.repository.clone(), 42, run.clone())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Malformed pending"), "{err}");
    db.delete_setting(key).await.unwrap();

    db.create_pending_pr_branch_update(unrelated.clone())
        .await
        .unwrap();
    assert!(db
        .reserve_pr_close(request.repository.clone(), 42, run.clone())
        .await
        .unwrap());
    db.clear_pending_pr_branch_update(unrelated.run_id.clone(), unrelated.attempt)
        .await
        .unwrap();
    let path = h.state_dir.join("runs.sqlite3");
    close_writer(h.writer).await;
    drop((h.app, h.controller, h.write_db));
    let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
    for intent in conflicts {
        let err = db
            .create_pending_pr_branch_update(intent)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("PR close pending reconciliation"),
            "{err}"
        );
        assert!(db
            .list_pending_pr_branch_updates()
            .await
            .unwrap()
            .is_empty());
    }
    db.create_pending_pr_branch_update(unrelated).await.unwrap();
    assert!(db
        .has_pending_pr_close(&request.repository, 42, &run)
        .await
        .unwrap());
    close_writer(writer).await;
}

#[tokio::test]
async fn close_pr_failed_readback_blocks_stale_and_restarted_landing() {
    let (h, body, mut stale) = close_fixture("pr_open").await;
    let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
    let open = h.github.default_info.lock().unwrap().clone();
    h.github.inspect_queue.lock().unwrap().extend([
        Ok(open.clone()),
        Ok(open),
        Err(AdapterError::unavailable("readback failed")),
    ]);
    assert_eq!(
        post_rpc(&h.app, &body, &owner).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(h.github.closes.lock().unwrap().len(), 1);
    assert_eq!(
        get_run_detail(&h.app, body["run_id"].as_str().unwrap())
            .await
            .1["run"]["stage"],
        "pr_open"
    );
    assert!(h.write_db.enqueue_land_pr(stale.clone()).await.is_err());
    let id = stale.run_id.clone().unwrap();
    let run = h
        .write_db
        .read_handle()
        .run_by_id(&id)
        .await
        .unwrap()
        .unwrap();
    let mut sibling = stale.clone();
    h.write_db
        .mutations()
        .clock()
        .pin(Some(datetime!(2026-12-30 18:01:00 UTC)));
    sibling.run_id = Some(
        seed_run(
            &h,
            &stale.queued_head,
            &"2".repeat(40),
            "pr_open",
            &stale.branch,
            None,
            None,
            "",
        )
        .await,
    );
    let revisions = [true, false].map(|same_url| revision_request(&h, &stale, same_url));
    let malformed = [
        r#"{"inputs":{"kind":"pr-revise"}}"#,
        r#"{"inputs":{"kind":"pr-revise","kind":"other"}}"#,
        r#"{"inputs":{"kind":"pr-revise","pr_number":42,"pr_url":"https://github.com/acme/demo/pulls/42","head_branch":"order-up/other"}}"#,
    ].map(|spec| {
        let mut req = revision_request(&h, &stale, true);
        req.feedback_parent = Some(id.clone());
        req.task_spec = Some(spec.into());
        req
    });
    let mut publisher = revision_request(&h, &stale, true);
    publisher.task_spec = None;
    publisher.initial_stage = "publish_queued".into();
    let publisher = h.write_db.insert_run(publisher).await.unwrap().run_id;
    let path = h.state_dir.join("runs.sqlite3");
    close_writer(h.writer).await;
    drop((h.app, h.controller, h.write_db));
    let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
    for req in malformed {
        let child = req.run_id.clone().unwrap();
        let err = db.insert_run(req).await.unwrap_err();
        assert!(err.to_string().contains("Cannot establish"), "{err}");
        assert!(db.read_handle().run_by_id(&child).await.unwrap().is_none());
    }
    let err = db
        .claim_publication_durable(order_up_db::ClaimPublicationRequest {
            run_id: publisher.clone(),
            repository: "Acme/Demo".into(),
            base_ref: "main".into(),
            branch: stale.branch.clone(),
            head: stale.queued_head.clone(),
        })
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("PR close pending reconciliation"),
        "{err}"
    );
    assert!(db.publication_claim(&publisher).await.unwrap().is_none());
    let blocked = db
        .read_handle()
        .run_by_id(&publisher)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(blocked.stage, "publish_queued");
    assert!(blocked.published_branch.is_none());
    for revision in revisions {
        let id = revision.run_id.clone().unwrap();
        let err = db.insert_run(revision).await.unwrap_err();
        assert!(err.to_string().contains("PR close pending reconciliation"));
        assert!(db.read_handle().run_by_id(&id).await.unwrap().is_none());
    }
    assert!(db.enqueue_land_pr(stale.clone()).await.is_err());
    let late = db
        .complete_publication_durable(order_up_db::CompletePublicationRequest {
            run_id: id.clone(),
            pr_url: "https://github.com/acme/demo/pull/43".into(),
            summary: "Delayed completion".into(),
        })
        .await;
    assert!(matches!(
        late,
        Err(order_up_db::OrderWriteError::Domain(
            order_up_core::OrderUpError::Conflict(_)
        ))
    ));
    assert_eq!(
        db.read_handle()
            .run_by_id(&id)
            .await
            .unwrap()
            .unwrap()
            .pr_url,
        run.pr_url
    );
    assert!(db
        .has_pending_pr_close("acme/demo", 42, &run)
        .await
        .unwrap());
    for (stage, head) in [
        ("merged", stale.queued_head.clone()),
        ("closed", "3".repeat(40)),
        ("closed", stale.queued_head.clone()),
    ] {
        let stamp = order_up_core::format_utc_seconds(datetime!(2026-12-30 18:02:00 UTC));
        let terminal = order_up_db::RecordTerminalPrRequest {
            run_id: id.clone(),
            attempt: run.attempt,
            expected_stage: "pr_open".into(),
            expected_pr_url: run.pr_url.clone(),
            merged_head: Some(head),
            terminal_stage: stage.into(),
            pr_url: stale.pr_url.clone(),
            opened_at: run.created.clone(),
            finished_at: stamp.clone(),
        };
        let receipt = order_up_db::UpsertDeliveryPrRequest {
            issue_ref: run.identifier.clone(),
            repository: stale.repository.clone(),
            number: 42,
            opened_at: run.created.clone(),
            merged_at: (stage == "merged").then(|| stamp.clone()),
            closed_at: Some(stamp.clone()),
            url: stale.pr_url.clone(),
            observed_at: stamp,
        };
        assert!(!db
            .settle_terminal_pr(terminal, Some(receipt))
            .await
            .unwrap());
        assert!(db
            .has_pending_pr_close("acme/demo", 42, &run)
            .await
            .unwrap());
        assert_eq!(
            db.read_handle()
                .run_by_id(&id)
                .await
                .unwrap()
                .unwrap()
                .stage,
            "pr_open"
        );
        assert!(db.enqueue_land_pr(sibling.clone()).await.is_err());
    }
    stale.run_id = None;
    stale.repository.make_ascii_uppercase();
    assert!(db.enqueue_land_pr(stale.clone()).await.is_err());
    assert!(db
        .enqueue_git(order_up_core::git_queue::GitEnqueue {
            target: stale.target_id,
            target_ref: stale.base_branch,
            source_ref: stale.branch,
            source_head: stale.queued_head,
            enqueued_by: stale.queued_by,
            review_receipt: "{}".into(),
            approval: None
        })
        .await
        .is_err());
    assert!(db.active_land_queue().await.unwrap().is_empty());
    assert!(db.active_git_queue().await.unwrap().is_empty());
    close_writer(writer).await;
}

#[tokio::test]
async fn close_pr_ambiguous_write_survives_refused_retry_until_confirmed() {
    let (h, body, stale) = close_fixture("pr_open").await;
    let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
    let order_up_db::EnqueueLandOutcome::Queued(entry) =
        h.write_db.enqueue_land_pr(stale.clone()).await.unwrap()
    else {
        panic!("expected fresh entry")
    };
    assert!(h
        .write_db
        .update_land_queue_state(order_up_db::UpdateLandQueueStateRequest {
            id: entry.id,
            state: order_up_core::land_queue::LandQueueState::Dequeued,
            rebased_head: Some(entry.queued_head.clone()),
            patch_id: None,
            reason: None,
            failing_checks: None,
            batch_id: None,
            failure_card: None
        })
        .await
        .unwrap());
    let recover = || {
        h.write_db.requeue_dequeued_land_entry(
            entry.id,
            entry.queued_head.clone(),
            entry.queued_head.clone(),
            "recover".into(),
            2,
        )
    };
    for error in [
        AdapterError::unavailable("lost response"),
        AdapterError::refused(Some(403), "denied"),
    ] {
        *h.github.close_error.lock().unwrap() = Some(error);
        assert_eq!(
            post_rpc(&h.app, &body, &owner).await.0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(recover().await.unwrap(), None);
        assert!(h.write_db.enqueue_land_pr(stale.clone()).await.is_err());
    }
    h.github.default_info.lock().unwrap().state = PullRequestState::Closed;
    let (status, result) = post_rpc(&h.app, &body, &owner).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["status"], "already_closed");
    assert_eq!(result["changed"], false);
    assert_eq!(h.github.closes.lock().unwrap().len(), 2);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM pending_pr_closes")
            .fetch_one(h.write_db.readers())
            .await
            .unwrap(),
        0
    );
    assert!(h.write_db.enqueue_land_pr(stale).await.is_err());
    assert_eq!(recover().await.unwrap(), None);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn close_pr_definite_first_rejection_preserves_open_run_and_landing() {
    let (h, body, request) = close_fixture("pr_open").await;
    let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
    *h.github.close_error.lock().unwrap() = Some(AdapterError::refused(Some(403), "denied"));
    assert_eq!(
        post_rpc(&h.app, &body, &owner).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        get_run_detail(&h.app, body["run_id"].as_str().unwrap())
            .await
            .1["run"]["stage"],
        "pr_open"
    );
    h.write_db.enqueue_land_pr(request).await.unwrap();
    close_writer(h.writer).await;
}

async fn retry_snapshot(
    db: &OrderUpWriteDb,
    run: &order_up_core::model::RunRow,
) -> Result<(), order_up_db::OrderWriteError> {
    db.queue_retry(
        run.id.clone(),
        5,
        5,
        Default::default(),
        run.profile_hash.clone(),
        run.fingerprint.clone(),
    )
    .await
}

#[tokio::test]
async fn close_pr_serializes_needs_you_retry_and_cancellation_with_final_preflight() {
    let (h, body, request) = close_fixture("needs_you").await;
    let id = request.run_id.unwrap();
    let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
    let open = h.github.default_info.lock().unwrap().clone();
    *h.github.mutation_on_preflight.lock().unwrap() = Some((h.write_db.clone(), id.clone()));
    h.github.inspect_queue.lock().unwrap().extend([
        Ok(open.clone()),
        Ok(open.clone()),
        Ok(PrBranchUpdateInfo {
            state: PullRequestState::Closed,
            ..open
        }),
    ]);
    let (status, result) = post_rpc(&h.app, &body, &owner).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert!(h.github.mutation_on_preflight.lock().unwrap().is_none());
    assert_eq!(
        get_run_detail(&h.app, &id).await.1["run"]["stage"],
        "closed"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM pending_pr_closes")
            .fetch_one(h.write_db.readers())
            .await
            .unwrap(),
        0
    );
    close_writer(h.writer).await;

    // The opposite ordering must reject even a previously loaded snapshot.
    for retry in [true, false] {
        let (h, _, request) = close_fixture("needs_you").await;
        let id = request.run_id.unwrap();
        let snapshot = h
            .write_db
            .read_handle()
            .run_by_id(&id)
            .await
            .unwrap()
            .unwrap();
        if retry {
            retry_snapshot(&h.write_db, &snapshot).await.unwrap();
        } else {
            h.write_db.request_cancel(id).await.unwrap();
        }
        assert!(h
            .write_db
            .reserve_pr_close(request.repository, 42, snapshot)
            .await
            .is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM pending_pr_closes")
                .fetch_one(h.write_db.readers())
                .await
                .unwrap(),
            0
        );
        close_writer(h.writer).await;
    }
}

async fn replacement_run(h: &UpdateBranchHarness) -> String {
    let id = seed_run(
        h,
        &"3".repeat(40),
        &"2".repeat(40),
        "failed",
        "order-up/replacement",
        None,
        None,
        "",
    )
    .await;
    h.write_db
        .update_run_fields(UpdateRunFieldsRequest {
            run_id: id.clone(),
            pr_url: Some("https://github.com/acme/demo/pull/43".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    id
}

async fn supersede_waiting(h: &UpdateBranchHarness, replacement: &str) -> bool {
    use order_up_core::needs_you::{NeedsYouResolution, Superseded};
    let stop = order_up_db::needs_you::waiting(h.write_db.readers())
        .await
        .unwrap()
        .pop()
        .unwrap();
    h.write_db
        .reconcile_needs_you(
            stop,
            Arc::new(|_| false),
            order_up_db::needs_you::Observation::Close(NeedsYouResolution::Superseded(
                Superseded {
                    replacement_run_id: replacement.into(),
                    replacement_identifier: "DEMO-99".into(),
                    replacement_stage: "pr_open".into(),
                },
            )),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn close_pr_supersession_before_reservation_rejects_stale_snapshot() {
    for manual in [true, false] {
        let (h, body, request) = close_fixture("needs_you").await;
        let id = request.run_id.unwrap();
        let snapshot = h
            .write_db
            .read_handle()
            .run_by_id(&id)
            .await
            .unwrap()
            .unwrap();
        let replacement = replacement_run(&h).await;
        if manual {
            assert!(!h
                .write_db
                .link_replacement(id.clone(), snapshot.attempt, replacement)
                .await
                .unwrap());
            assert!(h
                .write_db
                .is_run_superseded(&id, snapshot.attempt)
                .await
                .unwrap());
        } else {
            assert!(supersede_waiting(&h, &replacement).await);
        }
        assert!(h
            .write_db
            .reserve_pr_close(request.repository, 42, snapshot)
            .await
            .is_err());
        let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
        assert_eq!(
            post_rpc(&h.app, &body, &owner).await.0,
            StatusCode::BAD_REQUEST
        );
        assert!(h.github.closes.lock().unwrap().is_empty());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM pending_pr_closes")
                .fetch_one(h.write_db.readers())
                .await
                .unwrap(),
            0
        );
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn close_pr_failed_readback_blocks_link_sweep_and_merge_retirement() {
    let (h, body, stale) = close_fixture("needs_you").await;
    let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
    let id = stale.run_id.clone().unwrap();
    let run = h
        .write_db
        .read_handle()
        .run_by_id(&id)
        .await
        .unwrap()
        .unwrap();
    let replacement = replacement_run(&h).await;
    assert_eq!(
        post_rpc(&h.app, &body, &owner).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(h.github.closes.lock().unwrap().len(), 1);
    assert!(h
        .write_db
        .link_replacement(id.clone(), run.attempt, replacement.clone())
        .await
        .is_err());
    assert!(!supersede_waiting(&h, &replacement).await);
    assert!(h.write_db.enqueue_land_pr(stale.clone()).await.is_err());
    // A separate merge on the same PR normally retires stopped siblings.
    h.write_db
        .update_run_fields(UpdateRunFieldsRequest {
            run_id: replacement.clone(),
            pr_url: run.pr_url.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    h.write_db
        .record_run_event(order_up_db::RecordRunEventRequest {
            run_id: replacement,
            stage: "merged".into(),
            summary: "Mock replacement".into(),
            stamp: None,
            notice: None,
            emit_outbox: false,
        })
        .await
        .unwrap();
    assert_eq!(
        h.write_db
            .read_handle()
            .run_by_id(&id)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "needs_you"
    );
    assert!(!h
        .write_db
        .is_run_superseded(&id, run.attempt)
        .await
        .unwrap());
    assert!(h
        .write_db
        .has_pending_pr_close("acme/demo", 42, &run)
        .await
        .unwrap());
    assert!(h.write_db.enqueue_land_pr(stale).await.is_err());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn close_pr_recovers_legacy_supersession_read_only_after_restart() {
    use order_up_controller::paseo_origin::VerifiedPaseoOrigin;
    use order_up_controller::rpc::{ControllerRpcRequest, TrustedRpcOrigin};
    use sqlx::Connection;
    for retired in [true, false] {
        let (mut h, body, stale) = close_fixture("needs_you").await;
        let id = stale.run_id.clone().unwrap();
        let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
        *h.github.close_error.lock().unwrap() = Some(AdapterError::unavailable("lost response"));
        assert_eq!(
            post_rpc(&h.app, &body, &owner).await.0,
            StatusCode::BAD_REQUEST
        );
        let run = h
            .write_db
            .read_handle()
            .run_by_id(&id)
            .await
            .unwrap()
            .unwrap();
        h.write_db
            .mutations()
            .clock()
            .pin(Some(datetime!(2026-12-30 18:01:00 UTC)));
        let replacement = seed_run(
            &h,
            &stale.queued_head,
            &"2".repeat(40),
            "pr_open",
            &stale.branch,
            None,
            None,
            "",
        )
        .await;
        let mut newer = stale.clone();
        newer.run_id = Some(replacement.clone());
        let owners = h
            .write_db
            .read_handle()
            .runs_for_canonical_pr("acme/demo", 42)
            .await
            .unwrap();
        assert_eq!(owners[0].id, replacement);
        assert!(owners[0].created > run.created);
        let observed = datetime!(2026-12-30 18:02:00 UTC);
        h.write_db
            .upsert_delivery_pr(order_up_db::UpsertDeliveryPrRequest {
                issue_ref: run.identifier.clone(),
                repository: "acme/demo".into(),
                number: 42,
                opened_at: run.created.clone(),
                merged_at: None,
                closed_at: None,
                url: stale.pr_url.clone(),
                observed_at: order_up_core::format_utc_seconds(observed),
            })
            .await
            .unwrap();
        // Reproduce the previous writer's persisted event and history stage.
        h.write_db
            .append_run_thread_event(order_up_db::paseo_threads::AppendRunThreadEventRequest {
                run_id: id.clone(),
                attempt: run.attempt,
                stage: run.stage.clone(),
                event_id: format!("legacy-{id}"),
                kind: if retired {
                    "superseded"
                } else {
                    "replacement_linked"
                }
                .into(),
                summary: "Legacy replacement".into(),
                payload_json: json!({"replacement_run_id":replacement}).to_string(),
                record_in_history: false,
            })
            .await
            .unwrap();
        close_writer(h.writer).await;
        let path = h.state_dir.join("runs.sqlite3");
        if retired {
            let mut conn = sqlx::SqliteConnection::connect_with(
                &sqlx::sqlite::SqliteConnectOptions::new().filename(&path),
            )
            .await
            .unwrap();
            sqlx::query("UPDATE runs SET stage='closed', summary='Legacy supersession' WHERE id=?")
                .bind(&id)
                .execute(&mut conn)
                .await
                .unwrap();
            conn.close().await.unwrap();
        }
        (h.write_db, h.writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
        let controller = h.restarted_controller();
        let reconcile = || {
            controller.handle_rpc_with_origin(
                ControllerRpcRequest::from_value(body.clone()).unwrap(),
                TrustedRpcOrigin {
                    verified_paseo_origin: Some(VerifiedPaseoOrigin {
                        owner: "tee8z".into(),
                        server_id: "srv_update_branch_test".into(),
                        conversation_agent_id: h.owner_chat.to_string(),
                        workspace_id: Some(format!("wks_{}", h.owner_chat)),
                        submission_id: "sub-close-12345".into(),
                    }),
                    paseo_thread: None,
                },
            )
        };
        assert!(reconcile().await.is_err());
        assert!(h.write_db.enqueue_land_pr(stale.clone()).await.is_err());
        assert!(h.write_db.enqueue_land_pr(newer.clone()).await.is_err());
        h.github.default_info.lock().unwrap().state = PullRequestState::Merged;
        assert!(reconcile().await.is_err());
        assert!(h
            .write_db
            .has_pending_pr_close("acme/demo", 42, &run)
            .await
            .unwrap());
        h.github.default_info.lock().unwrap().state = PullRequestState::Closed;
        // A newer open receipt must roll back settlement, even for an
        // already retired run. A tie in the same second favors confirmed closure.
        *h.github.lifecycle_time.lock().unwrap() = Some(observed - time::Duration::seconds(1));
        assert!(reconcile().await.is_err());
        assert!(h
            .write_db
            .has_pending_pr_close("acme/demo", 42, &run)
            .await
            .unwrap());
        assert!(h.write_db.enqueue_land_pr(newer.clone()).await.is_err());
        assert_eq!(
            h.write_db
                .read_handle()
                .run_by_id(&id)
                .await
                .unwrap()
                .unwrap()
                .stage,
            if retired { "closed" } else { "needs_you" }
        );
        *h.github.lifecycle_time.lock().unwrap() = Some(observed);
        let result = reconcile().await.unwrap();
        assert!(sqlx::query_scalar::<_, bool>(
            "SELECT closed_at IS NOT NULL AND merged_at IS NULL FROM order_up_delivery_prs
             WHERE issue_ref=? AND repository='acme/demo' AND number=42"
        )
        .bind(&run.identifier)
        .fetch_one(h.write_db.readers())
        .await
        .unwrap());
        assert_eq!(result["status"], "already_closed");
        assert_eq!(result["changed"], false);
        assert_eq!(result["merged"], false);
        assert_eq!(h.github.closes.lock().unwrap().len(), 1);
        assert!(!h
            .write_db
            .has_pending_pr_close("acme/demo", 42, &run)
            .await
            .unwrap());
        let settled = h
            .write_db
            .read_handle()
            .run_by_id(&id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.stage, "closed");
        if retired {
            assert_eq!(settled.summary, "Legacy supersession");
        }
        assert!(h.write_db.enqueue_land_pr(stale).await.is_err());
        assert!(h.write_db.enqueue_land_pr(newer).await.is_err());
        assert_eq!(
            h.write_db
                .read_handle()
                .run_by_id(&replacement)
                .await
                .unwrap()
                .unwrap()
                .stage,
            "pr_open"
        );
        assert!(reconcile().await.is_err());
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn close_pr_closed_during_preflight_never_patches_or_releases_unconfirmed_landing() {
    for missing in [true, false] {
        let (h, body, stale) = close_fixture("pr_open").await;
        let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
        let open = h.github.default_info.lock().unwrap().clone();
        h.github.inspect_queue.lock().unwrap().push_back(Ok(open));
        h.github.default_info.lock().unwrap().state = PullRequestState::Closed;
        *h.github.lifecycle_failure.lock().unwrap() = missing;
        let (status, result) = post_rpc(&h.app, &body, &owner).await;
        if missing {
            assert_eq!(status, StatusCode::BAD_REQUEST);
        } else {
            assert_eq!(status, StatusCode::OK, "{result}");
            assert_eq!(result["status"], "already_closed");
            assert_eq!(result["changed"], false);
            assert_eq!(result["merged"], false);
        }
        assert!(h.github.closes.lock().unwrap().is_empty());
        assert!(h.write_db.enqueue_land_pr(stale.clone()).await.is_err());
        let path = h.state_dir.join("runs.sqlite3");
        close_writer(h.writer).await;
        drop((h.app, h.controller, h.write_db));
        let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
        let run = db
            .read_handle()
            .run_by_id(stale.run_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.stage, if missing { "pr_open" } else { "closed" });
        assert_eq!(
            db.has_pending_pr_close("acme/demo", 42, &run)
                .await
                .unwrap(),
            missing
        );
        assert!(db.enqueue_land_pr(stale).await.is_err());
        close_writer(writer).await;
    }
}

#[tokio::test]
async fn close_pr_serializes_new_owner_and_retains_merged_or_unreadable_preflight() {
    for merged in [true, false] {
        let (h, body, stale) = close_fixture("pr_open").await;
        let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
        h.write_db
            .mutations()
            .clock()
            .pin(Some(datetime!(2026-12-30 17:59:00 UTC)));
        let older = seed_run(
            &h,
            &stale.queued_head,
            &"2".repeat(40),
            "failed",
            &stale.branch,
            None,
            None,
            "",
        )
        .await;
        h.write_db
            .mutations()
            .clock()
            .pin(Some(datetime!(2026-12-30 18:01:00 UTC)));
        let other = replacement_run(&h).await;
        let open = h.github.default_info.lock().unwrap().clone();
        let observation = if merged {
            Ok(PrBranchUpdateInfo {
                state: PullRequestState::Merged,
                ..open.clone()
            })
        } else {
            Err(AdapterError::unavailable("interrupted read"))
        };
        h.github
            .inspect_queue
            .lock()
            .unwrap()
            .extend([Ok(open), observation]);
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        *h.github.pause_preflight.lock().unwrap() = Some(barrier.clone());
        let publish = || {
            h.write_db.update_run_fields(UpdateRunFieldsRequest {
                run_id: other.clone(),
                pr_url: Some(stale.pr_url.clone()),
                published_branch: Some(stale.branch.clone()),
                published_head: Some(stale.queued_head.clone()),
                head: Some(stale.queued_head.clone()),
                ..Default::default()
            })
        };
        let transfer = async {
            barrier.wait().await;
            let branch_only = h
                .write_db
                .update_run_fields(UpdateRunFieldsRequest {
                    run_id: other.clone(),
                    stage: Some("pr_open".into()),
                    published_branch: Some(stale.branch.clone()),
                    ..Default::default()
                })
                .await;
            assert!(branch_only.is_err());
            for same_url in [true, false] {
                let revision = revision_request(&h, &stale, same_url);
                assert!(h.write_db.insert_run(revision).await.is_err());
            }
            let result = publish().await;
            let durable = h
                .write_db
                .complete_publication_durable(order_up_db::CompletePublicationRequest {
                    run_id: other.clone(),
                    pr_url: stale.pr_url.clone(),
                    summary: "Conflicting completion".into(),
                })
                .await;
            let unchanged = h
                .write_db
                .complete_publication_durable(order_up_db::CompletePublicationRequest {
                    run_id: older.clone(),
                    pr_url: stale.pr_url.clone(),
                    summary: "Reactivation".into(),
                })
                .await;
            let promoted = h
                .write_db
                .update_run_fields(UpdateRunFieldsRequest {
                    run_id: older.clone(),
                    stage: Some("pr_open".into()),
                    ..Default::default()
                })
                .await;
            let event = h
                .write_db
                .record_run_event(order_up_db::RecordRunEventRequest {
                    run_id: older.clone(),
                    stage: "pr_open".into(),
                    summary: "Reactivation".into(),
                    stamp: None,
                    notice: None,
                    emit_outbox: false,
                })
                .await;
            barrier.wait().await;
            (result, durable, unchanged, promoted, event)
        };
        let ((status, _), (transfer, durable, unchanged, promoted, event)) =
            tokio::time::timeout(std::time::Duration::from_secs(20), async {
                tokio::join!(post_rpc(&h.app, &body, &owner), transfer)
            })
            .await
            .unwrap();
        assert!(matches!(
            unchanged,
            Err(order_up_db::OrderWriteError::Domain(
                order_up_core::OrderUpError::Conflict(_)
            ))
        ));
        assert!(promoted.is_err());
        assert!(event.is_err());
        assert_eq!(
            h.write_db
                .read_handle()
                .run_by_id(&older)
                .await
                .unwrap()
                .unwrap()
                .stage,
            "failed"
        );
        assert!(matches!(
            durable,
            Err(order_up_db::OrderWriteError::Domain(
                order_up_core::OrderUpError::Conflict(_)
            ))
        ));
        assert_eq!(
            h.write_db
                .read_handle()
                .run_by_id(&other)
                .await
                .unwrap()
                .unwrap()
                .stage,
            "failed"
        );
        assert!(transfer
            .unwrap_err()
            .to_string()
            .contains("PR admission already in progress"));
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            h.write_db
                .read_handle()
                .run_by_id(&other)
                .await
                .unwrap()
                .unwrap()
                .pr_url
                .as_deref(),
            Some("https://github.com/acme/demo/pull/43")
        );
        publish().await.unwrap();
        // With the newer owner published, even an open observation cannot
        // authorize a second write by the original holder.
        assert_eq!(
            post_rpc(&h.app, &body, &owner).await.0,
            StatusCode::BAD_REQUEST
        );
        assert!(h.github.closes.lock().unwrap().is_empty());
        let path = h.state_dir.join("runs.sqlite3");
        close_writer(h.writer).await;
        drop((h.app, h.controller, h.write_db));
        let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
        let run = db
            .read_handle()
            .run_by_id(stale.run_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!(db
            .has_pending_pr_close("acme/demo", 42, &run)
            .await
            .unwrap());
        assert!(db.enqueue_land_pr(stale.clone()).await.is_err());
        assert!(db
            .enqueue_land_pr(EnqueueLandRequest {
                run_id: Some(other),
                ..stale
            })
            .await
            .is_err());
        close_writer(writer).await;
    }
}

fn revision_request(
    h: &UpdateBranchHarness,
    pr: &EnqueueLandRequest,
    same_url: bool,
) -> InsertRunRequest {
    let id = Uuid::new_v4().to_string();
    let spec = json!({"inputs":{
        "kind":"pr-revise",
        "pr_number":if same_url {42} else {44},
        "pr_url":if same_url {pr.pr_url.as_str()} else {"https://github.com/acme/demo/pull/44"},
        "head_branch": if same_url {"order-up/different"} else {pr.branch.as_str()}
    }})
    .to_string();
    assert!(order_up_core::lessons::pr_revise_inputs(Some(&spec)).is_some());
    InsertRunRequest {
        run_id: Some(id.clone()),
        issue_id: 9001,
        identifier: "DEMO-9001".into(),
        title: "Revision".into(),
        instructions: "Revision".into(),
        fingerprint: id,
        target_id: "demo".into(),
        profile_hash: h.profile.digest(),
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: Some(spec),
        feedback_parent: None,
        attach_kind: None,
        initial_stage: "queued".into(),
        initial_summary: "Queued".into(),
    }
}

#[tokio::test]
async fn close_pr_accepts_mixed_case_repository_without_changing_publication() {
    let (h, body, request) = close_fixture("pr_open").await;
    let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
    let mut open = h.github.default_info.lock().unwrap().clone();
    open.url = "https://github.com/Acme/Demo/pull/42".into();
    h.github
        .inspect_queue
        .lock()
        .unwrap()
        .extend([Ok(open.clone()), Ok(open.clone())]);
    *h.github.default_info.lock().unwrap() = PrBranchUpdateInfo {
        state: PullRequestState::Closed,
        ..open
    };
    let (status, result) = post_rpc(&h.app, &body, &owner).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["pr_url"], request.pr_url);
    assert_eq!(h.github.closes.lock().unwrap().len(), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn close_pr_rejects_queued_revision_with_ambiguous_identity() {
    for task in [
        r#"{"inputs":{"kind":"pr-revise","pr_number":42}}"#,
        r#"{"inputs":{"kind":"pr-revise","pr_number":42,"pr_url":"https://github.com/acme/demo/pull/43","head_branch":"order-up/other"}}"#,
        r#"{"inputs":{"kind":"pr-revise","kind":"other"}}"#,
    ] {
        let (h, _, request) = close_fixture("pr_open").await;
        let run = h
            .write_db
            .read_handle()
            .run_by_id(request.run_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        let mut revision = revision_request(&h, &request, true);
        revision.task_spec = Some(task.into());
        h.write_db.insert_run(revision).await.unwrap();
        let err = h
            .write_db
            .reserve_pr_close(request.repository, 42, run.clone())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Cannot establish"), "{err}");
        assert!(!h
            .write_db
            .has_pending_pr_close("acme/demo", 42, &run)
            .await
            .unwrap());
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn close_pr_reservation_rechecks_queued_revision_before_publication() {
    for same_url in [true, false] {
        let (h, _, stale) = close_fixture("pr_open").await;
        let run = h
            .write_db
            .read_handle()
            .run_by_id(stale.run_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        let revision = h
            .write_db
            .insert_run(revision_request(&h, &stale, same_url))
            .await
            .unwrap();
        assert!(h
            .write_db
            .read_handle()
            .run_by_id(&revision.run_id)
            .await
            .unwrap()
            .unwrap()
            .pr_url
            .is_none());
        assert!(h
            .write_db
            .reserve_pr_close(stale.repository, 42, run.clone())
            .await
            .is_err());
        assert!(!h
            .write_db
            .has_pending_pr_close("acme/demo", 42, &run)
            .await
            .unwrap());
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn close_pr_rejects_ambiguous_raw_policy_at_reservation() {
    use sqlx::Connection;
    for (key, raw) in [
        ("execution_hold", r#"{"enabled":true,"enabled":false}"#),
        (
            "paseo_release",
            r#"{"running":"v1","verified":"v1","verified_match":false,"verified_match":true,"refused_clients":[]}"#,
        ),
        (
            "paseo_release",
            r#"{"running":"v1","verified":"v1","verified_match":true,"refused_clients":null}"#,
        ),
        (
            "paseo_release",
            r#"{"running":"v1","verified":"v1","verified_match":true}"#,
        ),
    ] {
        let (h, body, request) = close_fixture("pr_open").await;
        let run = h
            .write_db
            .read_handle()
            .run_by_id(request.run_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        let mut conn = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new().filename(h.state_dir.join("runs.sqlite3")),
        )
        .await
        .unwrap();
        sqlx::query("INSERT INTO settings(key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value")
            .bind(key).bind(raw).execute(&mut conn).await.unwrap();
        conn.close().await.unwrap();
        let err = h
            .write_db
            .reserve_pr_close(request.repository, 42, run.clone())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Close authorization changed"),
            "{err}"
        );
        if key == "paseo_release" {
            assert!(!h.write_db.paseo_permits_pr_mutation().await.unwrap());
        }
        let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
        assert_ne!(post_rpc(&h.app, &body, &owner).await.0, StatusCode::OK);
        assert!(h.github.closes.lock().unwrap().is_empty());
        assert!(!h
            .write_db
            .has_pending_pr_close("acme/demo", 42, &run)
            .await
            .unwrap());
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn reconcile_pr_close_requires_a_hold_owner_and_verified_closed_head_without_writing() {
    let (h, body, request) = close_fixture("pr_open").await;
    let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
    let other = signed_headers(&h.secret, h.other_chat, "sub-close-54321");
    let run = h
        .write_db
        .read_handle()
        .run_by_id(request.run_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    let mut recovery = body.clone();
    recovery["action"] = json!("reconcile_pr_close");
    recovery["closed_head"] = json!("4".repeat(40));
    assert_ne!(post_rpc(&h.app, &recovery, &owner).await.0, StatusCode::OK);
    *h.github.close_error.lock().unwrap() = Some(AdapterError::unavailable("lost response"));
    assert_ne!(post_rpc(&h.app, &body, &owner).await.0, StatusCode::OK);
    let mut info = h.github.default_info.lock().unwrap().clone();
    info.head_ref_oid = "4".repeat(40);
    for state in [PullRequestState::Open, PullRequestState::Merged] {
        info.state = state;
        *h.github.default_info.lock().unwrap() = info.clone();
        assert_ne!(post_rpc(&h.app, &recovery, &owner).await.0, StatusCode::OK);
    }
    info.state = PullRequestState::Closed;
    *h.github.default_info.lock().unwrap() = info.clone();
    assert_ne!(post_rpc(&h.app, &body, &owner).await.0, StatusCode::OK);
    assert_ne!(post_rpc(&h.app, &recovery, &other).await.0, StatusCode::OK);
    h.github.inspect_queue.lock().unwrap().extend([
        Ok(info.clone()),
        Ok(PrBranchUpdateInfo {
            head_ref_oid: "5".repeat(40),
            ..info
        }),
    ]);
    assert_ne!(post_rpc(&h.app, &recovery, &owner).await.0, StatusCode::OK);
    assert!(h
        .write_db
        .has_pending_pr_close("acme/demo", 42, &run)
        .await
        .unwrap());
    let (status, result) = post_rpc(&h.app, &recovery, &owner).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["action"], "reconcile_pr_close");
    assert_eq!(result["closed_head"], recovery["closed_head"]);
    assert_eq!(result["head"], body["head"]);
    assert_eq!(result["changed"], false);
    assert_eq!(result["status"], "already_closed");
    assert_eq!(h.github.closes.lock().unwrap().len(), 1);
    assert!(!h
        .write_db
        .has_pending_pr_close("acme/demo", 42, &run)
        .await
        .unwrap());
    let settled = h
        .write_db
        .read_handle()
        .run_by_id(&run.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled.stage, "closed");
    assert_eq!(settled.published_head, run.published_head);
    assert!(h.write_db.enqueue_land_pr(request).await.is_err());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn close_pr_rechecks_authorization_after_preflight() {
    for (key, value) in [
        ("execution_hold", json!({"enabled":true})),
        ("paseo_release", json!({"verified_match":false})),
    ] {
        let (h, body, request) = close_fixture("pr_open").await;
        let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
        let open = h.github.default_info.lock().unwrap().clone();
        h.github
            .inspect_queue
            .lock()
            .unwrap()
            .extend([Ok(open.clone()), Ok(open)]);
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        *h.github.pause_preflight.lock().unwrap() = Some(barrier.clone());
        let pause = async {
            barrier.wait().await;
            h.write_db.set_setting(key.into(), value).await.unwrap();
            barrier.wait().await;
        };
        let ((status, _), ()) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            tokio::join!(post_rpc(&h.app, &body, &owner), pause)
        })
        .await
        .expect("preflight never reached");
        assert_eq!(
            status,
            if key == "execution_hold" {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::CONFLICT
            }
        );
        assert!(h.github.closes.lock().unwrap().is_empty());
        assert!(h.write_db.enqueue_land_pr(request).await.is_err());
        let run = h
            .write_db
            .read_handle()
            .run_by_id(body["run_id"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!(h
            .write_db
            .reserve_pr_close("acme/demo".into(), 42, run)
            .await
            .is_err());
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn close_pr_checks_receipts_across_issue_links() {
    for merged in [true, false] {
        let (h, body, request) = close_fixture("pr_open").await;
        let owner = signed_headers(&h.secret, h.owner_chat, "sub-close-12345");
        let now = datetime!(2026-12-30 18:02:00 UTC);
        let stamp = order_up_core::format_utc_seconds(now);
        h.write_db
            .upsert_delivery_pr(order_up_db::UpsertDeliveryPrRequest {
                issue_ref: "OTHER-42".into(),
                repository: "ACME/DEMO".into(),
                number: 42,
                opened_at: stamp.clone(),
                merged_at: merged.then(|| stamp.clone()),
                closed_at: None,
                url: request.pr_url.clone(),
                observed_at: stamp,
            })
            .await
            .unwrap();
        h.github.default_info.lock().unwrap().state = PullRequestState::Closed;
        *h.github.lifecycle_time.lock().unwrap() = Some(now - time::Duration::seconds(1));
        assert_eq!(
            post_rpc(&h.app, &body, &owner).await.0,
            StatusCode::CONFLICT
        );
        assert!(h.github.closes.lock().unwrap().is_empty());
        assert!(h.write_db.enqueue_land_pr(request).await.is_err());
        close_writer(h.writer).await;
    }
}
