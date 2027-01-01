use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_adapters::error::AdapterResult;
use order_up_adapters::staging_image_build::{
    DispatchOutcome, RefHeadSnapshot, StagingImageBuildAdapterConfig, StagingImageBuildGitHub,
};
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::paseo_origin::{
    load_or_create_origin_secret, sign_origin_context, OriginContextPayload, HEADER_ORIGIN_CONTEXT,
    HEADER_ORIGIN_PROOF, HEADER_SUBMISSION_ID,
};
use order_up_controller::{Controller, ControllerConfig, ControllerDeps};
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::staging_image_builds::{
    LowerHex40, ObservedWorkflowRun, ResolvedStagingImageBuildIntent, BUZZ_AGENT_REPOSITORY,
    PRIVATE_WORKER_REPOSITORY,
};
use order_up_db::OrderUpWriteDb;
use order_up_server::router::{router, LOCAL_API_HEADER, LOCAL_API_TOKEN_HEADER};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use sole_writer::Writer;
use tempfile::TempDir;
use time::macros::datetime;
use tower::ServiceExt;
use uuid::Uuid;

const SAMPLE_SHA: &str = "0123456789abcdef0123456789abcdef01234567";
const OTHER_SHA: &str = "abcdef0123456789abcdef0123456789abcdef01";
const SAMPLE_TREE: &str = "fedcba9876543210fedcba9876543210fedcba98";
const OTHER_TREE: &str = "111122223333444455556666777788889999aaaa";
const SAMPLE_DIGEST: &str =
    "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const SAMPLE_ECR_DIGEST: &str =
    "sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
const API_TOKEN: &str = "staging-build-test-token-0123456789abcdef";

fn write_mock_paseo_cli(dir: &Path, owner_chat: Uuid, worker_chat: Uuid) -> std::path::PathBuf {
    let bin_dir = dir.join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let script_path = bin_dir.join("paseo");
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
  if [ "$arg3" = "{owner_chat}" ]; then
    printf '{{"Id":"%s","Status":"idle","Provider":"codex","Model":"gpt-5","Cwd":"/tmp/repo","Archived":false,"PendingPermissions":[]}}\n' "$arg3"
    exit 0
  fi
  if [ "$arg3" = "{worker_chat}" ]; then
    printf '{{"Id":"%s","Status":"running","Provider":"codex","Model":"gpt-5","Cwd":"/tmp/repo","Archived":false,"PendingPermissions":[]}}\n' "$arg3"
    exit 0
  fi
  echo "agent not found" >&2
  exit 1
elif [ "$cmd" = "agent" ] && [ "$sub" = "ls" ]; then
  printf '[{{"id":"{owner_chat}","background":false,"workspaceId":"wks_owner","labels":{{}}}},{{"id":"{worker_chat}","background":true,"workspaceId":"wks_worker","labels":{{"order-up":"worker"}}}}]\n'
  exit 0
fi
exit 1
"#
    );
    fs::write(&script_path, script).unwrap();
    let mut perms = fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).unwrap();
    bin_dir
}

#[derive(Clone)]
struct ScriptedStagingGitHub {
    enabled: bool,
    trusted_actors: BTreeSet<String>,
    ref_head: Arc<Mutex<String>>,
    dispatch_outcomes: Arc<Mutex<VecDeque<DispatchOutcome>>>,
    dispatch_calls: Arc<Mutex<Vec<ResolvedStagingImageBuildIntent>>>,
    runs: Arc<Mutex<Vec<ObservedWorkflowRun>>>,
    artifacts: Arc<Mutex<BTreeMap<String, String>>>,
}

impl ScriptedStagingGitHub {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            trusted_actors: BTreeSet::from(["voltage-staging-builder[bot]".to_owned()]),
            ref_head: Arc::new(Mutex::new(SAMPLE_SHA.to_owned())),
            dispatch_outcomes: Arc::new(Mutex::new(VecDeque::new())),
            dispatch_calls: Arc::new(Mutex::new(Vec::new())),
            runs: Arc::new(Mutex::new(Vec::new())),
            artifacts: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn dispatch_count(&self) -> usize {
        self.dispatch_calls.lock().unwrap().len()
    }
}

#[async_trait]
impl StagingImageBuildGitHub for ScriptedStagingGitHub {
    fn is_enabled(&self) -> bool {
        self.enabled
    }

    fn trusted_actors(&self) -> &BTreeSet<String> {
        &self.trusted_actors
    }

    async fn read_ref_head(
        &self,
        _intent: &ResolvedStagingImageBuildIntent,
    ) -> AdapterResult<RefHeadSnapshot> {
        let sha = self.ref_head.lock().unwrap().clone();
        Ok(RefHeadSnapshot {
            head_sha: LowerHex40::parse(&sha, "head_sha").unwrap(),
        })
    }

    async fn dispatch_workflow(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
    ) -> AdapterResult<DispatchOutcome> {
        self.dispatch_calls.lock().unwrap().push(intent.clone());
        let outcome = self
            .dispatch_outcomes
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(DispatchOutcome::Accepted {
                workflow_run_id: None,
                run_url: None,
            });
        Ok(outcome)
    }

    async fn list_workflow_runs(
        &self,
        _intent: &ResolvedStagingImageBuildIntent,
        _created_after_unix: i64,
    ) -> AdapterResult<Vec<ObservedWorkflowRun>> {
        Ok(self.runs.lock().unwrap().clone())
    }

    async fn read_evidence_artifact(
        &self,
        _intent: &ResolvedStagingImageBuildIntent,
        run_id: &str,
    ) -> AdapterResult<Option<String>> {
        Ok(self.artifacts.lock().unwrap().get(run_id).cloned())
    }
}

struct StagingBuildHarness {
    _tmp: TempDir,
    app: axum::Router,
    write_db: OrderUpWriteDb,
    controller: Arc<Controller>,
    builder: Arc<BuilderConfig>,
    projects_toml: std::path::PathBuf,
    registry: ProjectRegistry,
    metrics: Arc<ServerMetrics>,
    github: ScriptedStagingGitHub,
    secret: String,
    owner_chat: Uuid,
    worker_chat: Uuid,
    _writer: Writer,
}

async fn setup_harness(enabled: bool) -> StagingBuildHarness {
    let tmp = TempDir::new().unwrap();
    let paseo_home = tmp.path().join(".paseo");
    fs::create_dir_all(&paseo_home).unwrap();
    fs::write(
        paseo_home.join("config.json"),
        json!({ "serverId": "srv_staging_build_test" }).to_string(),
    )
    .unwrap();
    let secret = load_or_create_origin_secret(&paseo_home).unwrap();

    let owner_chat = Uuid::new_v4();
    let worker_chat = Uuid::new_v4();
    let mock_bin = write_mock_paseo_cli(tmp.path(), owner_chat, worker_chat);

    let projects_toml = tmp.path().join("projects.toml");
    fs::write(&projects_toml, "version = 2\n[targets]\n").unwrap();
    let registry =
        ProjectRegistry::from_toml_str(&fs::read_to_string(&projects_toml).unwrap()).unwrap();

    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let db_path = state_dir.join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 32, Some(metrics.clone()))
        .await
        .unwrap();
    let pinned_now = datetime!(2027-01-01 12:00:00 UTC);
    write_db.mutations().clock().pin(Some(pinned_now));

    let jwt_path = tmp.path().join("app.jwt");
    fs::write(&jwt_path, "eyJhbGciOiJSUzI1NiJ9.fixture.sig\n").unwrap();
    let mut installation_ids = BTreeMap::new();
    installation_ids.insert(BUZZ_AGENT_REPOSITORY.to_owned(), 1001);
    installation_ids.insert(PRIVATE_WORKER_REPOSITORY.to_owned(), 1002);

    let mut cfg: ControllerConfig = serde_json::from_value(json!({
        "state": state_dir,
        "owner": "tee8z",
        "projects_file": projects_toml,
        "runtime": "remote",
        "remote_paseo_cwd": "/tmp/assistant",
    }))
    .unwrap();
    cfg.staging_image_builds = StagingImageBuildAdapterConfig {
        enabled,
        api_base_url: "http://127.0.0.1:9".to_owned(),
        app_id: Some(12345),
        app_jwt_file: Some(jwt_path),
        installation_ids,
        trusted_actors: BTreeSet::from(["voltage-staging-builder[bot]".to_owned()]),
        timeout_secs: 5,
        max_artifact_bytes: 65536,
    };

    let github = ScriptedStagingGitHub::new(enabled);
    let mut deps = ControllerDeps::production(cfg, Arc::new(write_db.clone())).unwrap();
    deps.paseo = Arc::new(order_up_adapters::paseo::PaseoCliClient::new(
        Arc::new(order_up_adapters::command::TokioCommandRunner::new()),
        order_up_adapters::paseo::PaseoConfig::new(&paseo_home)
            .with_cli_path(mock_bin.join("paseo")),
    ));
    let controller =
        Arc::new(Controller::new(deps).with_staging_image_build_github(Arc::new(github.clone())));

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(pinned_now.unix_timestamp() as f64),
        allowed_hosts: vec![],
        paseo_url: None,
        paseo_cgroup: None,
    });
    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: Some(controller.clone()),
        api_write_token: Some(API_TOKEN.to_owned()),
        forecasts: None,
        builder: builder.clone(),
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_toml.clone()),
        fallback_registry: registry.clone(),
        limits: Limits::default(),
        live_environments: vec!["staging".to_owned()],
        allowed_hosts: vec![],
        paseo_url: None,
        host_alias: Some("staging-test".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(pinned_now),
        metrics: metrics.clone(),
    });
    let app = router(state);
    StagingBuildHarness {
        _tmp: tmp,
        app,
        write_db,
        controller,
        builder,
        projects_toml,
        registry,
        metrics,
        github,
        secret,
        owner_chat,
        worker_chat,
        _writer: writer,
    }
}

impl StagingBuildHarness {
    fn set_now(&mut self, dt: time::OffsetDateTime) {
        let state = AppState::new(AppStateInner {
            db: self.write_db.read_handle(),
            writer: Some(self.write_db.clone()),
            controller: Some(self.controller.clone()),
            api_write_token: Some(API_TOKEN.to_owned()),
            forecasts: None,
            builder: self.builder.clone(),
            logs_dir: None,
            bundled_benchmarks: None,
            projects_file: Some(self.projects_toml.clone()),
            fallback_registry: self.registry.clone(),
            limits: Limits::default(),
            live_environments: vec!["staging".to_owned()],
            allowed_hosts: vec![],
            paseo_url: None,
            host_alias: Some("staging-test".to_owned()),
            public_url: None,
            fleet: None,
            fixed_now: Some(dt),
            metrics: self.metrics.clone(),
        });
        self.app = router(state);
    }

    fn signed_origin_headers(&self, owner: &str, agent_id: Uuid) -> (String, String, String) {
        let payload = OriginContextPayload {
            v: 1,
            owner: owner.to_owned(),
            server_id: "srv_staging_build_test".to_owned(),
            agent_id: agent_id.to_string(),
            workspace_id: None,
            issued_at: Some(time::OffsetDateTime::now_utc().unix_timestamp()),
        };
        let (ctx, proof) = sign_origin_context(&payload, &self.secret);
        let sub = format!("sub-{}", Uuid::new_v4());
        (ctx, proof, sub)
    }

    async fn post_raw(
        &self,
        uri: &str,
        body: String,
        origin: Option<(&str, Uuid)>,
    ) -> (StatusCode, Value) {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(header::HOST, "127.0.0.1:8741")
            .header(header::CONTENT_TYPE, "application/json")
            .header(LOCAL_API_HEADER, "1")
            .header(LOCAL_API_TOKEN_HEADER, API_TOKEN);
        if let Some((owner, agent)) = origin {
            let (ctx, proof, sub) = self.signed_origin_headers(owner, agent);
            builder = builder
                .header(HEADER_ORIGIN_CONTEXT, ctx)
                .header(HEADER_ORIGIN_PROOF, proof)
                .header(HEADER_SUBMISSION_ID, sub);
        }
        let req = builder.body(Body::from(body)).unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let parsed = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes)}));
        (status, parsed)
    }

    async fn seed_buzz_agent_parent(&self, digest: &str, critical: u64, low: u64, run_id: &str) {
        let req_id = Uuid::new_v4().hyphenated().to_string();
        let body = buzz_agent_body(&req_id, SAMPLE_SHA);
        assert_eq!(
            self.post_raw(
                "/v1/staging-image-builds/approvals",
                body.clone(),
                Some(("tee8z", self.owner_chat)),
            )
            .await
            .0,
            StatusCode::CREATED
        );
        assert_eq!(
            self.post_raw(
                "/v1/staging-image-builds",
                body,
                Some(("tee8z", self.owner_chat)),
            )
            .await
            .0,
            StatusCode::ACCEPTED
        );
        self.github.runs.lock().unwrap().push(ObservedWorkflowRun {
            run_id: run_id.to_owned(),
            run_attempt: 1,
            repository: BUZZ_AGENT_REPOSITORY.to_owned(),
            workflow_path: ".github/workflows/images.yml".to_owned(),
            head_branch: "main".to_owned(),
            head_sha: SAMPLE_SHA.to_owned(),
            actor_login: "voltage-staging-builder[bot]".to_owned(),
            event: "workflow_dispatch".to_owned(),
            status: "completed".to_owned(),
            conclusion: Some("success".to_owned()),
            html_url: format!("https://github.com/{BUZZ_AGENT_REPOSITORY}/actions/runs/{run_id}"),
            created_at_unix: datetime!(2027-01-01 12:00:01 UTC).unix_timestamp(),
        });
        self.github.artifacts.lock().unwrap().insert(
            run_id.to_owned(),
            json!({
                "schema_version": 1,
                "request_id": req_id,
                "kind": "buzz_agent",
                "repository": BUZZ_AGENT_REPOSITORY,
                "workflow": ".github/workflows/images.yml",
                "ref": "refs/heads/main",
                "sha": SAMPLE_SHA,
                "run_id": run_id,
                "run_attempt": 1,
                "tag": "gk-parent",
                "digest": digest,
                "ecr_digest": digest,
                "scan": {
                    "status": "complete",
                    "severity_counts": {
                        "critical": critical,
                        "high": 0,
                        "medium": 0,
                        "low": low,
                        "informational": 0,
                        "undefined": 0
                    },
                    "requires_follow_up": false
                }
            })
            .to_string(),
        );
        let (st, j) = self.get_status(&req_id).await;
        assert_eq!(st, StatusCode::OK);
        if critical == 0 && low == 0 {
            assert_eq!(j["status"], "succeeded");
        } else {
            assert_eq!(j["status"], "held");
        }
        // Reset dispatch count and mock runs so subsequent private_worker tests start clean.
        self.github.dispatch_calls.lock().unwrap().clear();
        self.github.runs.lock().unwrap().clear();
        self.github.artifacts.lock().unwrap().clear();
    }

    async fn get_status(&self, request_id: &str) -> (StatusCode, Value) {
        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("/v1/staging-image-builds/{request_id}"))
            .header(header::HOST, "127.0.0.1:8741")
            .body(Body::empty())
            .unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let parsed = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes)}));
        (status, parsed)
    }
}

fn buzz_agent_body(request_id: &str, sha: &str) -> String {
    json!({
        "kind": "buzz_agent",
        "expected_sha": sha,
        "request_id": request_id,
    })
    .to_string()
}

fn private_worker_body(request_id: &str, sha: &str, tree: &str, parent: &str) -> String {
    json!({
        "kind": "private_worker",
        "expected_sha": sha,
        "request_id": request_id,
        "expected_worker_tree": tree,
        "expected_parent_digest": parent,
    })
    .to_string()
}

#[tokio::test]
async fn disabled_by_default_rejects_approval_and_dispatch() {
    let h = setup_harness(false).await;
    let req_id = Uuid::new_v4().hyphenated().to_string();
    let body = buzz_agent_body(&req_id, SAMPLE_SHA);

    let (st1, j1) = h
        .post_raw(
            "/v1/staging-image-builds/approvals",
            body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st1, StatusCode::FORBIDDEN);
    assert_eq!(j1["code"], "staging_image_builds_disabled");

    let (st2, j2) = h
        .post_raw(
            "/v1/staging-image-builds",
            body,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st2, StatusCode::FORBIDDEN);
    assert_eq!(j2["code"], "staging_image_builds_disabled");
    assert_eq!(h.github.dispatch_count(), 0);
}

#[tokio::test]
async fn denied_access_rejects_missing_origin_worker_agent_and_agent_booleans() {
    let h = setup_harness(true).await;
    let req_id = Uuid::new_v4().hyphenated().to_string();
    let body = buzz_agent_body(&req_id, SAMPLE_SHA);

    // Missing signed owner origin headers -> 403.
    let (st, j) = h
        .post_raw("/v1/staging-image-builds/approvals", body.clone(), None)
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(j["code"], "owner_authentication_required");

    // Background worker agent cannot impersonate human owner -> 403.
    let (st, _) = h
        .post_raw(
            "/v1/staging-image-builds/approvals",
            body.clone(),
            Some(("tee8z", h.worker_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Different owner identity -> 403.
    let (st, _) = h
        .post_raw(
            "/v1/staging-image-builds/approvals",
            body.clone(),
            Some(("intruder", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Agent-supplied approval boolean is rejected at boundary -> 400.
    let with_bool = json!({
        "kind": "buzz_agent",
        "expected_sha": SAMPLE_SHA,
        "request_id": req_id,
        "approved": true,
    })
    .to_string();
    let (st, _) = h
        .post_raw(
            "/v1/staging-image-builds",
            with_bool,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Dispatch without persisted owner approval -> 403.
    let (st, j) = h
        .post_raw(
            "/v1/staging-image-builds",
            body,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(j["code"], "owner_approval_required");

    // Wrong local API token -> 403.
    let req = Request::builder()
        .method(Method::POST)
        .uri("/v1/staging-image-builds")
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(LOCAL_API_TOKEN_HEADER, "wrong-token")
        .body(Body::from(buzz_agent_body(&req_id, SAMPLE_SHA)))
        .unwrap();
    let resp = h.app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(h.github.dispatch_count(), 0);
}

#[tokio::test]
async fn workflow_ref_input_negatives_and_duplicate_keys_rejected() {
    let h = setup_harness(true).await;
    let req_id = Uuid::new_v4().hyphenated().to_string();

    for bad in [
        format!(
            r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{req_id}","workflow":".github/workflows/other.yml"}}"#
        ),
        format!(
            r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{req_id}","ref":"refs/heads/dev"}}"#
        ),
        format!(
            r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{req_id}","inputs":{{"ci_rust":"true"}}}}"#
        ),
        format!(
            r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","expected_sha":"{OTHER_SHA}","request_id":"{req_id}"}}"#
        ),
        format!(
            r#"{{"kind":"private_worker","expected_sha":"{SAMPLE_SHA}","request_id":"{req_id}","expected_worker_tree":"{SAMPLE_TREE}"}}"#
        ),
        format!(
            r#"{{"kind":"unknown_kind","expected_sha":"{SAMPLE_SHA}","request_id":"{req_id}"}}"#
        ),
    ] {
        let (st, _) = h
            .post_raw(
                "/v1/staging-image-builds",
                bad,
                Some(("tee8z", h.owner_chat)),
            )
            .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
    }
    assert_eq!(h.github.dispatch_count(), 0);
}

#[tokio::test]
async fn approval_expiry_drift_and_replay_are_rejected() {
    let mut h = setup_harness(true).await;

    // 1. Expired approval is rejected.
    let expired_id = Uuid::new_v4().hyphenated().to_string();
    let expired_body = buzz_agent_body(&expired_id, SAMPLE_SHA);
    let (st, _) = h
        .post_raw(
            "/v1/staging-image-builds/approvals",
            expired_body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);

    // Advance clock past 600s TTL.
    h.set_now(datetime!(2027-01-01 12:15:00 UTC));
    let (st, j) = h
        .post_raw(
            "/v1/staging-image-builds",
            expired_body,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(j["code"], "approval_expired");

    // 2. Intent drift against stored approval is rejected.
    h.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 0, "400001")
        .await;
    let drift_id = Uuid::new_v4().hyphenated().to_string();
    let (st, _) = h
        .post_raw(
            "/v1/staging-image-builds/approvals",
            private_worker_body(&drift_id, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, j) = h
        .post_raw(
            "/v1/staging-image-builds",
            private_worker_body(&drift_id, SAMPLE_SHA, OTHER_TREE, SAMPLE_DIGEST),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(j["code"], "approval_intent_drift");
    assert_eq!(h.github.dispatch_count(), 0);

    // 3. After dispatch consumes the approval, re-approving same request_id is rejected as replay.
    let (st, _) = h
        .post_raw(
            "/v1/staging-image-builds",
            private_worker_body(&drift_id, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(h.github.dispatch_count(), 1);

    let (st, _) = h
        .post_raw(
            "/v1/staging-image-builds/approvals",
            private_worker_body(&drift_id, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::CONFLICT);
}

#[tokio::test]
async fn concurrent_duplicates_with_different_request_ids_are_atomically_deduped() {
    let h = setup_harness(true).await;
    h.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 0, "400002")
        .await;
    let id1 = Uuid::new_v4().hyphenated().to_string();
    let id2 = Uuid::new_v4().hyphenated().to_string();
    let body1 = private_worker_body(&id1, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);
    let body2 = private_worker_body(&id2, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);

    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            body1.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            body2.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let (r1, r2) = tokio::join!(
        h.post_raw(
            "/v1/staging-image-builds",
            body1.clone(),
            Some(("tee8z", h.owner_chat)),
        ),
        h.post_raw(
            "/v1/staging-image-builds",
            body2,
            Some(("tee8z", h.owner_chat)),
        ),
    );
    let statuses = [r1.0, r2.0];
    assert!(statuses.contains(&StatusCode::ACCEPTED));
    assert!(statuses.contains(&StatusCode::CONFLICT));
    let loser = if r1.0 == StatusCode::CONFLICT {
        &r1.1
    } else {
        &r2.1
    };
    assert_eq!(loser["code"], "duplicate_active_build");
    assert!(loser["active_request_id"].is_string());
    assert_eq!(h.github.dispatch_count(), 1);

    // Re-submitting the winning request_id is idempotent and does not redispatch.
    let winner_body = if r1.0 == StatusCode::ACCEPTED {
        body1
    } else {
        private_worker_body(&id2, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST)
    };
    let (st_replay, j_replay) = h
        .post_raw(
            "/v1/staging-image-builds",
            winner_body,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st_replay, StatusCode::OK);
    assert_eq!(j_replay["idempotent_replay"], true);
    assert_eq!(h.github.dispatch_count(), 1);
}

#[tokio::test]
async fn pre_dispatch_ref_drift_blocks_workflow_dispatch() {
    let h = setup_harness(true).await;
    *h.github.ref_head.lock().unwrap() = OTHER_SHA.to_owned();

    let req_id = Uuid::new_v4().hyphenated().to_string();
    let body = buzz_agent_body(&req_id, SAMPLE_SHA);
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let (st, j) = h
        .post_raw(
            "/v1/staging-image-builds",
            body,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(j["code"], "pre_dispatch_ref_drift");
    assert_eq!(h.github.dispatch_count(), 0);
}

#[tokio::test]
async fn timeout_marks_uncertain_and_reconciles_readonly_without_redispatch() {
    let h = setup_harness(true).await;
    h.github
        .dispatch_outcomes
        .lock()
        .unwrap()
        .push_back(DispatchOutcome::Uncertain(
            "workflow_dispatch timed out".to_owned(),
        ));

    let req_id = Uuid::new_v4().hyphenated().to_string();
    let body = buzz_agent_body(&req_id, SAMPLE_SHA);
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );

    let (st, j) = h
        .post_raw(
            "/v1/staging-image-builds",
            body,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(j["status"], "uncertain");
    assert_eq!(h.github.dispatch_count(), 1);

    // Another request_id for the same build is STILL blocked while uncertain.
    let other_id = Uuid::new_v4().hyphenated().to_string();
    let other_body = buzz_agent_body(&other_id, SAMPLE_SHA);
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            other_body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    let (st_dup, j_dup) = h
        .post_raw(
            "/v1/staging-image-builds",
            other_body,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st_dup, StatusCode::CONFLICT);
    assert_eq!(j_dup["code"], "duplicate_active_build");
    assert_eq!(j_dup["active_request_id"], req_id);
    assert_eq!(h.github.dispatch_count(), 1);

    // Simulate attributed in-progress run appearing on GitHub; GET reconciles read-only.
    h.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "555001".to_owned(),
        run_attempt: 1,
        repository: BUZZ_AGENT_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/images.yml".to_owned(),
        head_branch: "main".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "in_progress".to_owned(),
        conclusion: None,
        html_url: "https://github.com/voltagecloud/ghost-kitchen/actions/runs/555001".to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:05 UTC).unix_timestamp(),
    });
    let (st_mid, j_mid) = h.get_status(&req_id).await;
    assert_eq!(st_mid, StatusCode::OK);
    assert_eq!(j_mid["status"], "dispatched");
    assert_eq!(j_mid["run_id"], "555001");
    assert_eq!(h.github.dispatch_count(), 1);

    // Now complete the run with clean verified evidence artifact.
    h.github.runs.lock().unwrap()[0].status = "completed".to_owned();
    h.github.runs.lock().unwrap()[0].conclusion = Some("success".to_owned());
    h.github.artifacts.lock().unwrap().insert(
        "555001".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": req_id,
            "kind": "buzz_agent",
            "repository": "voltagecloud/ghost-kitchen",
            "workflow": ".github/workflows/images.yml",
            "ref": "refs/heads/main",
            "sha": SAMPLE_SHA,
            "run_id": "555001",
            "run_attempt": 1,
            "tag": "staging-buzz-20270101",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "complete",
                "severity_counts": {
                    "critical": 0,
                    "high": 0,
                    "medium": 0,
                    "low": 0,
                    "informational": 0,
                    "undefined": 0
                },
                "requires_follow_up": false
            }
        })
        .to_string(),
    );

    let (st_done, j_done) = h.get_status(&req_id).await;
    assert_eq!(st_done, StatusCode::OK);
    assert_eq!(j_done["status"], "succeeded");
    assert_eq!(j_done["hold_cleared"], true);
    assert_eq!(j_done["promoted"], false);
    assert_eq!(j_done["evidence"]["digest"], SAMPLE_DIGEST);
    assert_eq!(j_done["evidence"]["ecr_digest"], SAMPLE_DIGEST);
    assert_eq!(j_done["evidence"]["scan"]["status"], "complete");
    assert_eq!(h.github.dispatch_count(), 1);
}

#[tokio::test]
async fn scan_failures_and_untrusted_actor_never_clear_hold() {
    let h = setup_harness(true).await;
    h.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 0, "400003")
        .await;
    let req_id = Uuid::new_v4().hyphenated().to_string();
    let body = private_worker_body(&req_id, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);

    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds",
            body,
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );

    // 1. Untrusted actor run is ignored.
    h.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "777001".to_owned(),
        run_attempt: 1,
        repository: PRIVATE_WORKER_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/build-private-staging-worker.yml".to_owned(),
        head_branch: "master".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "untrusted-actor".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/voltage-terraform/actions/runs/777001"
            .to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:05 UTC).unix_timestamp(),
    });
    h.github.artifacts.lock().unwrap().insert(
        "777001".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": req_id,
            "kind": "private_worker",
            "repository": "voltagecloud/voltage-terraform",
            "workflow": ".github/workflows/build-private-staging-worker.yml",
            "ref": "refs/heads/master",
            "sha": SAMPLE_SHA,
            "run_id": "777001",
            "run_attempt": 1,
            "tag": "staging-worker-spoof",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "COMPLETE",
                "severity_counts": {
                    "CRITICAL": 0,
                    "HIGH": 0,
                    "MEDIUM": 0,
                    "LOW": 0,
                    "INFORMATIONAL": 0,
                    "UNDEFINED": 0
                },
                "requires_follow_up": false
            }
        })
        .to_string(),
    );
    let (st_untrusted, j_untrusted) = h.get_status(&req_id).await;
    assert_eq!(st_untrusted, StatusCode::OK);
    assert_eq!(j_untrusted["status"], "dispatched");
    assert_eq!(j_untrusted["hold_cleared"], false);

    // 2. Trusted actor run with flagged scan holds and never clears hold.
    h.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "777002".to_owned(),
        run_attempt: 1,
        repository: PRIVATE_WORKER_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/build-private-staging-worker.yml".to_owned(),
        head_branch: "master".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/voltage-terraform/actions/runs/777002"
            .to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:10 UTC).unix_timestamp(),
    });
    h.github.artifacts.lock().unwrap().insert(
        "777002".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": req_id,
            "kind": "private_worker",
            "repository": "voltagecloud/voltage-terraform",
            "workflow": ".github/workflows/build-private-staging-worker.yml",
            "ref": "refs/heads/master",
            "sha": SAMPLE_SHA,
            "run_id": "777002",
            "run_attempt": 1,
            "tag": "staging-worker-20270101",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "COMPLETE",
                "severity_counts": {
                    "CRITICAL": 1,
                    "HIGH": 0,
                    "MEDIUM": 0,
                    "LOW": 0,
                    "INFORMATIONAL": 0,
                    "UNDEFINED": 0
                },
                "requires_follow_up": false
            }
        })
        .to_string(),
    );

    let (st_held, j_held) = h.get_status(&req_id).await;
    assert_eq!(st_held, StatusCode::OK);
    assert_eq!(j_held["status"], "held");
    assert_eq!(j_held["hold"], true);
    assert_eq!(j_held["hold_cleared"], false);
    assert_eq!(j_held["promoted"], false);
    assert_eq!(j_held["evidence"]["scan"]["status"], "complete");
    assert_eq!(j_held["evidence"]["scan"]["severity_counts"]["critical"], 1);
    assert!(j_held["hold_reason"]
        .as_str()
        .unwrap()
        .contains("critical=1"));
}

#[tokio::test]
async fn terraform_uppercase_complete_normalizes_and_sparse_or_null_counts_hold() {
    // 1. Terraform uppercase COMPLETE with all 6 zero keys clears hold and normalizes lowercase.
    let h = setup_harness(true).await;
    h.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 0, "400004")
        .await;
    let req_clean = Uuid::new_v4().hyphenated().to_string();
    let body_clean = private_worker_body(&req_clean, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            body_clean.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds",
            body_clean,
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    h.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "888001".to_owned(),
        run_attempt: 1,
        repository: PRIVATE_WORKER_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/build-private-staging-worker.yml".to_owned(),
        head_branch: "master".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/voltage-terraform/actions/runs/888001"
            .to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:05 UTC).unix_timestamp(),
    });
    h.github.artifacts.lock().unwrap().insert(
        "888001".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": req_clean,
            "kind": "private_worker",
            "repository": "voltagecloud/voltage-terraform",
            "workflow": ".github/workflows/build-private-staging-worker.yml",
            "ref": "refs/heads/master",
            "sha": SAMPLE_SHA,
            "run_id": "888001",
            "run_attempt": 1,
            "tag": "staging-worker-clean",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "COMPLETE",
                "severity_counts": {
                    "CRITICAL": 0,
                    "HIGH": 0,
                    "MEDIUM": 0,
                    "LOW": 0,
                    "INFORMATIONAL": 0,
                    "UNDEFINED": 0
                },
                "requires_follow_up": false
            }
        })
        .to_string(),
    );
    let (st_ok, j_ok) = h.get_status(&req_clean).await;
    assert_eq!(st_ok, StatusCode::OK);
    assert_eq!(j_ok["status"], "succeeded");
    assert_eq!(j_ok["hold_cleared"], true);
    assert_eq!(j_ok["promoted"], false);
    assert_eq!(j_ok["evidence"]["scan"]["status"], "complete");
    assert_eq!(j_ok["evidence"]["scan"]["severity_counts"]["critical"], 0);
    assert_eq!(j_ok["evidence"]["scan"]["severity_counts"]["undefined"], 0);

    // 2. Terraform sparse severity_counts ({}) NEVER infers clean -> conservative hold.
    let h2 = setup_harness(true).await;
    h2.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 0, "400005")
        .await;
    let req_sparse = Uuid::new_v4().hyphenated().to_string();
    let body_sparse = private_worker_body(&req_sparse, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);
    assert_eq!(
        h2.post_raw(
            "/v1/staging-image-builds/approvals",
            body_sparse.clone(),
            Some(("tee8z", h2.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h2.post_raw(
            "/v1/staging-image-builds",
            body_sparse,
            Some(("tee8z", h2.owner_chat)),
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    h2.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "888002".to_owned(),
        run_attempt: 1,
        repository: PRIVATE_WORKER_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/build-private-staging-worker.yml".to_owned(),
        head_branch: "master".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/voltage-terraform/actions/runs/888002"
            .to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:05 UTC).unix_timestamp(),
    });
    h2.github.artifacts.lock().unwrap().insert(
        "888002".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": req_sparse,
            "kind": "private_worker",
            "repository": "voltagecloud/voltage-terraform",
            "workflow": ".github/workflows/build-private-staging-worker.yml",
            "ref": "refs/heads/master",
            "sha": SAMPLE_SHA,
            "run_id": "888002",
            "run_attempt": 1,
            "tag": "staging-worker-sparse",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "COMPLETE",
                "severity_counts": {},
                "requires_follow_up": false
            }
        })
        .to_string(),
    );
    let (st_sp, j_sp) = h2.get_status(&req_sparse).await;
    assert_eq!(st_sp, StatusCode::OK);
    assert_eq!(j_sp["status"], "held");
    assert_eq!(j_sp["hold"], true);
    assert_eq!(j_sp["hold_cleared"], false);
    assert!(j_sp["hold_reason"]
        .as_str()
        .unwrap()
        .contains("incomplete/sparse"));

    // 3. Terraform digest != ecr_digest rejects evidence and fails build.
    let h3 = setup_harness(true).await;
    h3.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 0, "400006")
        .await;
    let req_mismatch = Uuid::new_v4().hyphenated().to_string();
    let body_mismatch = private_worker_body(&req_mismatch, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);
    assert_eq!(
        h3.post_raw(
            "/v1/staging-image-builds/approvals",
            body_mismatch.clone(),
            Some(("tee8z", h3.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h3.post_raw(
            "/v1/staging-image-builds",
            body_mismatch,
            Some(("tee8z", h3.owner_chat)),
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    h3.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "888003".to_owned(),
        run_attempt: 1,
        repository: PRIVATE_WORKER_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/build-private-staging-worker.yml".to_owned(),
        head_branch: "master".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/voltage-terraform/actions/runs/888003"
            .to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:05 UTC).unix_timestamp(),
    });
    h3.github.artifacts.lock().unwrap().insert(
        "888003".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": req_mismatch,
            "kind": "private_worker",
            "repository": "voltagecloud/voltage-terraform",
            "workflow": ".github/workflows/build-private-staging-worker.yml",
            "ref": "refs/heads/master",
            "sha": SAMPLE_SHA,
            "run_id": "888003",
            "run_attempt": 1,
            "tag": "staging-worker-mismatch",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_ECR_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "COMPLETE",
                "severity_counts": {
                    "CRITICAL": 0,
                    "HIGH": 0,
                    "MEDIUM": 0,
                    "LOW": 0,
                    "INFORMATIONAL": 0,
                    "UNDEFINED": 0
                },
                "requires_follow_up": false
            }
        })
        .to_string(),
    );
    let (st_mm, j_mm) = h3.get_status(&req_mismatch).await;
    assert_eq!(st_mm, StatusCode::OK);
    assert_eq!(j_mm["status"], "failed");
    assert_eq!(j_mm["hold_cleared"], false);
    assert!(j_mm["error"]
        .as_str()
        .unwrap()
        .contains("digest does not match ecr_digest"));
}

#[tokio::test]
async fn private_worker_parent_gate_tests_missing_wrong_held_and_clean_parents() {
    // 1. Missing parent -> 403 parent_evidence_required, zero dispatches.
    let h = setup_harness(true).await;
    let req_missing = Uuid::new_v4().hyphenated().to_string();
    let body_missing = private_worker_body(&req_missing, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            body_missing.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    let (st, j) = h
        .post_raw(
            "/v1/staging-image-builds",
            body_missing,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(j["code"], "parent_evidence_required");
    assert_eq!(h.github.dispatch_count(), 0);

    // Caller-provided parent proof field is rejected at boundary -> 400.
    let with_proof = json!({
        "kind": "private_worker",
        "expected_sha": SAMPLE_SHA,
        "request_id": req_missing,
        "expected_worker_tree": SAMPLE_TREE,
        "expected_parent_digest": SAMPLE_DIGEST,
        "parent_evidence": {"digest": SAMPLE_DIGEST}
    })
    .to_string();
    let (st_proof, _) = h
        .post_raw(
            "/v1/staging-image-builds",
            with_proof,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st_proof, StatusCode::BAD_REQUEST);

    // 2. Wrong parent digest (clean buzz_agent exists, but for SAMPLE_ECR_DIGEST != SAMPLE_DIGEST) -> 403.
    h.seed_buzz_agent_parent(SAMPLE_ECR_DIGEST, 0, 0, "410001")
        .await;
    let (st_wrong, j_wrong) = h
        .post_raw(
            "/v1/staging-image-builds",
            private_worker_body(&req_missing, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st_wrong, StatusCode::FORBIDDEN);
    assert_eq!(j_wrong["code"], "parent_evidence_required");
    assert_eq!(h.github.dispatch_count(), 0);

    // 3. Held parent (exact digest SAMPLE_DIGEST, but low=1 finding -> held) -> 403.
    h.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 1, "410002")
        .await;
    let (st_held, j_held) = h
        .post_raw(
            "/v1/staging-image-builds",
            private_worker_body(&req_missing, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st_held, StatusCode::FORBIDDEN);
    assert_eq!(j_held["code"], "parent_evidence_required");
    assert_eq!(h.github.dispatch_count(), 0);

    // 4. Clean parent (exact digest SAMPLE_DIGEST, all 6 explicit zeros) -> 202 Accepted!
    h.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 0, "410003")
        .await;
    let (st_ok, j_ok) = h
        .post_raw(
            "/v1/staging-image-builds",
            private_worker_body(&req_missing, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st_ok, StatusCode::ACCEPTED);
    assert_eq!(j_ok["status"], "dispatched");
    assert_eq!(h.github.dispatch_count(), 1);
}

#[tokio::test]
async fn workflow_run_id_binding_and_source_attribution_enforced() {
    let h = setup_harness(true).await;
    h.github
        .dispatch_outcomes
        .lock()
        .unwrap()
        .push_back(DispatchOutcome::Accepted {
            workflow_run_id: Some("999001".to_owned()),
            run_url: Some(
                "https://github.com/voltagecloud/ghost-kitchen/actions/runs/999001".to_owned(),
            ),
        });

    let req_id = Uuid::new_v4().hyphenated().to_string();
    let body = buzz_agent_body(&req_id, SAMPLE_SHA);
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    let (st, j) = h
        .post_raw(
            "/v1/staging-image-builds",
            body,
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(j["run_id"], "999001");

    // Different run_id (999002) and wrong source repository are both ignored.
    h.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "999002".to_owned(),
        run_attempt: 1,
        repository: BUZZ_AGENT_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/images.yml".to_owned(),
        head_branch: "main".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/ghost-kitchen/actions/runs/999002".to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:05 UTC).unix_timestamp(),
    });
    h.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "999001".to_owned(),
        run_attempt: 1,
        repository: "evil/ghost-kitchen".to_owned(),
        workflow_path: ".github/workflows/images.yml".to_owned(),
        head_branch: "main".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/evil/ghost-kitchen/actions/runs/999001".to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:05 UTC).unix_timestamp(),
    });
    let (st_ign, j_ign) = h.get_status(&req_id).await;
    assert_eq!(st_ign, StatusCode::OK);
    assert_eq!(j_ign["status"], "dispatched");
    assert_eq!(j_ign["hold"], true);
}

fn run_ghost_kitchen_310_client_validator(
    raw_json: &str,
    expected_request_id: &str,
    expected_kind: &str,
    expected_pins_json: &str,
) -> std::result::Result<String, String> {
    // Exact client validator extracted verbatim from voltagecloud/ghost-kitchen#310 at 47f3d58c.
    const VALIDATOR_JS: &str = r#"
const lowercaseUuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const lowercaseSha = /^[0-9a-f]{40}$/;
const stagingImageBuildKinds = Object.freeze({
  buzz_agent: Object.freeze({
    repository: "voltagecloud/ghost-kitchen",
    workflow: ".github/workflows/images.yml",
    ref: "refs/heads/main",
    privatePins: false,
  }),
  private_worker: Object.freeze({
    repository: "voltagecloud/voltage-terraform",
    workflow: ".github/workflows/build-private-staging-worker.yml",
    ref: "refs/heads/master",
    privatePins: true,
  }),
});
const digestPattern = /^sha256:[0-9a-f]{64}$/;
const tagPattern = /^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$/;
const decimalIdPattern = /^[1-9][0-9]{0,19}$/;
const scanStatuses = new Set(["complete", "in_progress", "pending", "failed", "unsupported", "unavailable"]);
const scanSeverityKeys = ["critical", "high", "medium", "low", "informational", "undefined"];
const buildStates = new Set(["pending_approval", "queued", "dispatched", "running", "succeeded", "held", "failed", "rejected"]);
const approvalStates = new Set(["missing", "pending", "approved", "expired", "revoked"]);
const holdReasonPattern = /^[a-z0-9_.:/-]{1,80}$/;

function isCanonicalUuid(value) {
  return typeof value === "string" && lowercaseUuid.test(value) && value !== "00000000-0000-0000-0000-000000000000";
}

function validateStagingImageEvidence(evidence, expectedRequestId, expectedKind, expectedPins) {
  const invalid = (reason) => { throw new Error(`Invalid staging-image-build-v1 evidence: ${reason}`); };
  if (!evidence || typeof evidence !== "object" || Array.isArray(evidence)) invalid("expected object");
  if (evidence.schema_version !== 1) invalid("unsupported schema_version");
  if (!isCanonicalUuid(evidence.request_id) || evidence.request_id !== expectedRequestId) invalid("request_id mismatch");
  const spec = Object.hasOwn(stagingImageBuildKinds, evidence.kind) ? stagingImageBuildKinds[evidence.kind] : null;
  if (!spec || (expectedKind && evidence.kind !== expectedKind)) invalid("kind mismatch");
  const allowedKeys = new Set([
    "schema_version", "request_id", "kind", "repository", "workflow", "ref",
    "sha", "run_id", "run_attempt", "tag", "digest", "ecr_digest", "scan",
    ...(spec.privatePins ? ["worker_tree", "parent_digest"] : []),
  ]);
  for (const key of Object.keys(evidence)) {
    if (!allowedKeys.has(key)) invalid(`unexpected field ${key}`);
  }
  if (evidence.repository !== spec.repository) invalid("repository mismatch");
  if (evidence.workflow !== spec.workflow) invalid("workflow mismatch");
  if (evidence.ref !== spec.ref) invalid("ref mismatch");
  if (typeof evidence.sha !== "string" || !lowercaseSha.test(evidence.sha)) invalid("invalid sha");
  if (expectedPins?.expected_sha && evidence.sha !== expectedPins.expected_sha) invalid("sha drift");
  if (typeof evidence.run_id !== "string" || !decimalIdPattern.test(evidence.run_id)) invalid("invalid run_id");
  if (!Number.isSafeInteger(evidence.run_attempt) || evidence.run_attempt < 1) invalid("invalid run_attempt");
  if (typeof evidence.tag !== "string" || !tagPattern.test(evidence.tag)) invalid("invalid tag");
  if (typeof evidence.digest !== "string" || !digestPattern.test(evidence.digest)) invalid("invalid digest");
  if (typeof evidence.ecr_digest !== "string" || !digestPattern.test(evidence.ecr_digest)) invalid("invalid ecr_digest");
  if (evidence.digest !== evidence.ecr_digest) invalid("digest mismatch between built image and ECR");

  const sanitized = {
    schema_version: 1, request_id: evidence.request_id, kind: evidence.kind,
    repository: evidence.repository, workflow: evidence.workflow, ref: evidence.ref,
    sha: evidence.sha, run_id: evidence.run_id, run_attempt: evidence.run_attempt,
    tag: evidence.tag, digest: evidence.digest, ecr_digest: evidence.ecr_digest,
  };
  if (spec.privatePins) {
    if (typeof evidence.worker_tree !== "string" || !lowercaseSha.test(evidence.worker_tree)) invalid("invalid worker_tree");
    if (typeof evidence.parent_digest !== "string" || !digestPattern.test(evidence.parent_digest)) invalid("invalid parent_digest");
    if (expectedPins?.expected_worker_tree && evidence.worker_tree !== expectedPins.expected_worker_tree) invalid("worker_tree mismatch");
    if (expectedPins?.expected_parent_digest && evidence.parent_digest !== expectedPins.expected_parent_digest) invalid("parent_digest mismatch");
    sanitized.worker_tree = evidence.worker_tree;
    sanitized.parent_digest = evidence.parent_digest;
  }
  const scan = evidence.scan;
  if (!scan || typeof scan !== "object" || Array.isArray(scan)) invalid("missing scan");
  const scanKeys = Object.keys(scan);
  if (scanKeys.length !== 3 || !scanKeys.every(k => ["status", "severity_counts", "requires_follow_up"].includes(k))) {
    invalid("invalid scan shape");
  }
  if (typeof scan.status !== "string" || !scanStatuses.has(scan.status)) invalid("invalid scan status");
  if (typeof scan.requires_follow_up !== "boolean") invalid("invalid scan requires_follow_up");
  const counts = scan.severity_counts;
  if (!counts || typeof counts !== "object" || Array.isArray(counts)) invalid("invalid scan severity_counts");
  const countKeys = Object.keys(counts);
  if (countKeys.length !== scanSeverityKeys.length || !countKeys.every(k => scanSeverityKeys.includes(k))) {
    invalid("invalid scan severity_counts keys");
  }
  const cleanCounts = {};
  for (const key of scanSeverityKeys) {
    if (!Number.isSafeInteger(counts[key]) || counts[key] < 0) invalid(`invalid severity count ${key}`);
    cleanCounts[key] = counts[key];
  }
  const scanClear = scan.status === "complete" &&
    scan.requires_follow_up === false &&
    cleanCounts.critical === 0 &&
    cleanCounts.high === 0;
  sanitized.scan = { status: scan.status, severity_counts: cleanCounts, requires_follow_up: scan.requires_follow_up };
  return { evidence: sanitized, scanClear };
}

function stagingImageBuildStatus(raw, expectedRequestId, expectedKind = null, expectedPins = null) {
  const invalid = () => {
    throw new Error("Invalid staging image build status. Reconcile the same request_id before retrying.");
  };
  if (!isCanonicalUuid(expectedRequestId)) invalid();
  if (typeof raw !== "string" || Buffer.byteLength(raw) > 65536) invalid();
  let parsed;
  try { parsed = JSON.parse(raw); } catch { invalid(); }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) invalid();
  const { request_id, kind, status, approval_state, hold, hold_reasons, evidence } = parsed;
  if (request_id !== expectedRequestId ||
      !Object.hasOwn(stagingImageBuildKinds, kind) ||
      (expectedKind && kind !== expectedKind) ||
      !buildStates.has(status) ||
      !approvalStates.has(approval_state) ||
      typeof hold !== "boolean" ||
      !Array.isArray(hold_reasons) ||
      hold_reasons.length > 16 ||
      !hold_reasons.every(reason => typeof reason === "string" && holdReasonPattern.test(reason))) {
    invalid();
  }
  let sanitizedEvidence = null;
  let scanClear = false;
  if (evidence !== null && evidence !== undefined) {
    ({ evidence: sanitizedEvidence, scanClear } = validateStagingImageEvidence(
      evidence, expectedRequestId, kind, expectedPins,
    ));
  }
  if (!scanClear && hold !== true) invalid();
  return JSON.stringify({
    request_id, kind, status, approval_state,
    hold: scanClear ? hold : true,
    hold_reasons,
    evidence: sanitizedEvidence,
  });
}

const [raw, reqId, kind, pinsJson] = process.argv.slice(1);
const pins = pinsJson ? JSON.parse(pinsJson) : null;
process.stdout.write(stagingImageBuildStatus(raw, reqId, kind || null, pins));
"#;

    let output = std::process::Command::new("node")
        .arg("-e")
        .arg(VALIDATOR_JS)
        .arg(raw_json)
        .arg(expected_request_id)
        .arg(expected_kind)
        .arg(expected_pins_json)
        .output()
        .expect("node must be available to run Ghost Kitchen #310 client validator");
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).to_string())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).to_string())
    }
}

#[tokio::test]
async fn ghost_kitchen_310_client_validator_accepts_aligned_and_documents_mismatches() {
    let h = setup_harness(true).await;

    // A. Pending POST + GET for buzz_agent passes 47f3d58c client validator.
    let gk_id = Uuid::new_v4().hyphenated().to_string();
    let gk_body = buzz_agent_body(&gk_id, SAMPLE_SHA);
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            gk_body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    let (st_post, j_post) = h
        .post_raw(
            "/v1/staging-image-builds",
            gk_body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await;
    assert_eq!(st_post, StatusCode::ACCEPTED);
    let validated_post =
        run_ghost_kitchen_310_client_validator(&j_post.to_string(), &gk_id, "buzz_agent", &gk_body)
            .expect("POST pending response must pass Ghost Kitchen #310 client validator");
    let vp: Value = serde_json::from_str(&validated_post).unwrap();
    assert_eq!(vp["status"], "dispatched");
    assert_eq!(vp["hold"], true);

    let (st_get_pending, j_get_pending) = h.get_status(&gk_id).await;
    assert_eq!(st_get_pending, StatusCode::OK);
    run_ghost_kitchen_310_client_validator(&j_get_pending.to_string(), &gk_id, "buzz_agent", "")
        .expect("GET pending response must pass Ghost Kitchen #310 client validator");

    // B. Succeeded buzz_agent passes 47f3d58c client validator.
    h.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "610001".to_owned(),
        run_attempt: 1,
        repository: BUZZ_AGENT_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/images.yml".to_owned(),
        head_branch: "main".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/ghost-kitchen/actions/runs/610001".to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:05 UTC).unix_timestamp(),
    });
    h.github.artifacts.lock().unwrap().insert(
        "610001".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": gk_id,
            "kind": "buzz_agent",
            "repository": BUZZ_AGENT_REPOSITORY,
            "workflow": ".github/workflows/images.yml",
            "ref": "refs/heads/main",
            "sha": SAMPLE_SHA,
            "run_id": "610001",
            "run_attempt": 1,
            "tag": "gk-clean",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "complete",
                "severity_counts": {
                    "critical": 0, "high": 0, "medium": 0,
                    "low": 0, "informational": 0, "undefined": 0
                },
                "requires_follow_up": false
            }
        })
        .to_string(),
    );
    let (st_ok, j_ok) = h.get_status(&gk_id).await;
    assert_eq!(st_ok, StatusCode::OK);
    let validated_ok =
        run_ghost_kitchen_310_client_validator(&j_ok.to_string(), &gk_id, "buzz_agent", &gk_body)
            .expect("GET succeeded buzz_agent must pass Ghost Kitchen #310 client validator");
    let vok: Value = serde_json::from_str(&validated_ok).unwrap();
    assert_eq!(vok["status"], "succeeded");
    assert_eq!(vok["hold"], false);

    // C. Held private_worker (6-key non-zero finding) passes 47f3d58c client validator with hold=true.
    let pw_held_id = Uuid::new_v4().hyphenated().to_string();
    let pw_held_body = private_worker_body(&pw_held_id, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds/approvals",
            pw_held_body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.post_raw(
            "/v1/staging-image-builds",
            pw_held_body.clone(),
            Some(("tee8z", h.owner_chat)),
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    h.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "610002".to_owned(),
        run_attempt: 1,
        repository: PRIVATE_WORKER_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/build-private-staging-worker.yml".to_owned(),
        head_branch: "master".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/voltage-terraform/actions/runs/610002"
            .to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:10 UTC).unix_timestamp(),
    });
    h.github.artifacts.lock().unwrap().insert(
        "610002".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": pw_held_id,
            "kind": "private_worker",
            "repository": PRIVATE_WORKER_REPOSITORY,
            "workflow": ".github/workflows/build-private-staging-worker.yml",
            "ref": "refs/heads/master",
            "sha": SAMPLE_SHA,
            "run_id": "610002",
            "run_attempt": 1,
            "tag": "worker-held",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "COMPLETE",
                "severity_counts": {
                    "CRITICAL": 0, "HIGH": 0, "MEDIUM": 1,
                    "LOW": 0, "INFORMATIONAL": 0, "UNDEFINED": 0
                },
                "requires_follow_up": false
            }
        })
        .to_string(),
    );
    let (st_pw_held, j_pw_held) = h.get_status(&pw_held_id).await;
    assert_eq!(st_pw_held, StatusCode::OK);
    let validated_held = run_ghost_kitchen_310_client_validator(
        &j_pw_held.to_string(),
        &pw_held_id,
        "private_worker",
        &pw_held_body,
    )
    .expect("GET held private_worker must pass Ghost Kitchen #310 client validator");
    let vheld: Value = serde_json::from_str(&validated_held).unwrap();
    assert_eq!(vheld["status"], "held");
    assert_eq!(vheld["hold"], true);

    // D. Documented failing client fixture #1: truthful `status: "uncertain"` after dispatch timeout.
    let h_unc = setup_harness(true).await;
    h_unc
        .github
        .dispatch_outcomes
        .lock()
        .unwrap()
        .push_back(DispatchOutcome::Uncertain("timed out".to_owned()));
    let unc_id = Uuid::new_v4().hyphenated().to_string();
    let unc_body = buzz_agent_body(&unc_id, SAMPLE_SHA);
    assert_eq!(
        h_unc
            .post_raw(
                "/v1/staging-image-builds/approvals",
                unc_body.clone(),
                Some(("tee8z", h_unc.owner_chat)),
            )
            .await
            .0,
        StatusCode::CREATED
    );
    let (st_unc, j_unc) = h_unc
        .post_raw(
            "/v1/staging-image-builds",
            unc_body.clone(),
            Some(("tee8z", h_unc.owner_chat)),
        )
        .await;
    assert_eq!(st_unc, StatusCode::ACCEPTED);
    assert_eq!(j_unc["status"], "uncertain");
    assert_eq!(j_unc["hold"], true);
    let unc_err = run_ghost_kitchen_310_client_validator(
        &j_unc.to_string(),
        &unc_id,
        "buzz_agent",
        &unc_body,
    )
    .expect_err("unmodified 47f3d58c client omits 'uncertain' from buildStates");
    assert!(unc_err.contains("Invalid staging image build status"));

    // E. Documented failing client fixture #2: Terraform sparse severity_counts ({}) held truthfully.
    let h_sp = setup_harness(true).await;
    h_sp.seed_buzz_agent_parent(SAMPLE_DIGEST, 0, 0, "410099")
        .await;
    let sp_id = Uuid::new_v4().hyphenated().to_string();
    let sp_body = private_worker_body(&sp_id, SAMPLE_SHA, SAMPLE_TREE, SAMPLE_DIGEST);
    assert_eq!(
        h_sp.post_raw(
            "/v1/staging-image-builds/approvals",
            sp_body.clone(),
            Some(("tee8z", h_sp.owner_chat)),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h_sp.post_raw(
            "/v1/staging-image-builds",
            sp_body.clone(),
            Some(("tee8z", h_sp.owner_chat)),
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    h_sp.github.runs.lock().unwrap().push(ObservedWorkflowRun {
        run_id: "610003".to_owned(),
        run_attempt: 1,
        repository: PRIVATE_WORKER_REPOSITORY.to_owned(),
        workflow_path: ".github/workflows/build-private-staging-worker.yml".to_owned(),
        head_branch: "master".to_owned(),
        head_sha: SAMPLE_SHA.to_owned(),
        actor_login: "voltage-staging-builder[bot]".to_owned(),
        event: "workflow_dispatch".to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        html_url: "https://github.com/voltagecloud/voltage-terraform/actions/runs/610003"
            .to_owned(),
        created_at_unix: datetime!(2027-01-01 12:00:10 UTC).unix_timestamp(),
    });
    h_sp.github.artifacts.lock().unwrap().insert(
        "610003".to_owned(),
        json!({
            "schema_version": 1,
            "request_id": sp_id,
            "kind": "private_worker",
            "repository": PRIVATE_WORKER_REPOSITORY,
            "workflow": ".github/workflows/build-private-staging-worker.yml",
            "ref": "refs/heads/master",
            "sha": SAMPLE_SHA,
            "run_id": "610003",
            "run_attempt": 1,
            "tag": "worker-sparse",
            "digest": SAMPLE_DIGEST,
            "ecr_digest": SAMPLE_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "COMPLETE",
                "severity_counts": {},
                "requires_follow_up": false
            }
        })
        .to_string(),
    );
    let (st_sp, j_sp) = h_sp.get_status(&sp_id).await;
    assert_eq!(st_sp, StatusCode::OK);
    assert_eq!(j_sp["status"], "held");
    assert_eq!(j_sp["hold"], true);
    let sp_err = run_ghost_kitchen_310_client_validator(
        &j_sp.to_string(),
        &sp_id,
        "private_worker",
        &sp_body,
    )
    .expect_err("unmodified 47f3d58c client rejects sparse severity_counts in evidence.scan");
    assert!(sp_err.contains("invalid scan severity_counts keys"));
}
