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
            .unwrap_or(DispatchOutcome::Accepted);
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
            "ecr_digest": SAMPLE_ECR_DIGEST,
            "scan": {
                "status": "passed",
                "severity_counts": {"critical": 0, "high": 0, "medium": 2},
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
    assert_eq!(j_done["evidence"]["ecr_digest"], SAMPLE_ECR_DIGEST);
    assert_eq!(h.github.dispatch_count(), 1);
}

#[tokio::test]
async fn scan_failures_and_untrusted_actor_never_clear_hold() {
    let h = setup_harness(true).await;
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
            "ecr_digest": SAMPLE_ECR_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "passed",
                "severity_counts": {"critical": 0, "high": 0},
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
            "ecr_digest": SAMPLE_ECR_DIGEST,
            "worker_tree": SAMPLE_TREE,
            "parent_digest": SAMPLE_DIGEST,
            "scan": {
                "status": "passed",
                "severity_counts": {"critical": 1, "high": 0},
                "requires_follow_up": false
            }
        })
        .to_string(),
    );

    let (st_held, j_held) = h.get_status(&req_id).await;
    assert_eq!(st_held, StatusCode::OK);
    assert_eq!(j_held["status"], "held_scan");
    assert_eq!(j_held["hold_cleared"], false);
    assert_eq!(j_held["promoted"], false);
    assert!(j_held["hold_reason"]
        .as_str()
        .unwrap()
        .contains("critical=1"));
}
