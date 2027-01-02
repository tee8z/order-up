//! Offline end-to-end tests for controller workflow-proposal HTTP handlers,
//! production `Controller::new(deps)` wiring, concrete `HttpGitHubClient`
//! read-only remote-base and forge-evidence adapters, `ControllerPrivateProposalStoreSource`
//! (Ghost Kitchen `31bf619c` `ProposalStore` format), and real
//! `POST /api/v1/workflow-proposals/scopes` + `PendingJobBind` +
//! `POST /api/v1/job-events/bind-thread` registration.

mod support;

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Path as AxumPath, State as AxumState};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::{get, post};
use axum::Json;
use axum::Router;
use http_body_util::BodyExt;
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::github_http::{HttpGitHubClient, HttpGitHubConfig};
use order_up_adapters::paseo::{
    AgentInspection, AgentLogs, FindSessionQuery, LaunchCoderRequest, LaunchReviewRequest,
    ObserveReviewQuery, ObservedSession, Paseo, ProviderFailure, ProviderInfo, ProviderModel,
    ReviewInventoryEntry,
};
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::workflow_proposals::{
    PublishedWorkflowDraft, WorkflowProposalDetailResponse, WorkflowProposalOwnerReviewResponse,
};
use order_up_controller::{Controller, ControllerConfig, PendingJobBind};
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::workflow_proposals::{
    bip340, is_valid_proposal_id, sha256_hex, sign_v2_event_with_secret, NostrWorkflowDraftEvent,
    ScopeIds, SignedWorkflowDraftPayloadV2, WorkflowProposalMetadata, WorkflowProposalScope,
    WorkflowProposalState, MERGE_MODE, PURPOSE_V2, VERSION_V2,
};
use order_up_db::{InsertRunRequest, OrderUpWriteDb, UpdateRunFieldsRequest};
use order_up_server::router::{router, LOCAL_API_HEADER, LOCAL_API_TOKEN_HEADER};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde::Deserialize;
use serde_json::{json, Value};
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use uuid::Uuid;

const API_WRITE_TOKEN: &str = "test-workflow-api-token";
const PUBLISHER_TOKEN: &str = "dedicated-trusted-publisher-token";
const OWNER_SECRET: [u8; 32] = [0x11; 32];
const AGENT_SECRET: [u8; 32] = [0x22; 32];
const FIXED_NOW_UNIX: i64 = 1_800_000_000;

const SAFE_WORKFLOW_YAML: &str = r#"name: CI
on:
  pull_request:
    branches:
      - main
  workflow_dispatch:

permissions:
  contents: read

jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
      - run: echo ok
"#;

/// Strict mirror of Ghost Kitchen `#311` (`47e023a8`) `ExpectedLaunchPayload`
/// in `crates/buzz-sandbox-reaper/src/workflow_publisher/contract.rs`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct GhostKitchen311ExpectedLaunch {
    developer: String,
    #[allow(dead_code)]
    owner: String,
    #[allow(dead_code)]
    agent: String,
    #[allow(dead_code)]
    channel_id: Uuid,
    #[allow(dead_code)]
    thread_root: String,
    scope: ScopeIds,
    repository: String,
    base_ref: String,
    base: String,
    branch: String,
    paths: Vec<String>,
    #[serde(default)]
    max_expires: Option<u64>,
}

/// Strict mirror of Ghost Kitchen `#311` (`47e023a8`) `PublishWorkflowProposalRequest`
/// in `crates/buzz-sandbox-reaper/src/workflow_publisher/contract.rs`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceivedPeerWireRequest {
    proposal_id: String,
    candidate_ref: String,
    #[allow(dead_code)]
    candidate_tree: String,
    #[allow(dead_code)]
    patch_sha256: String,
    #[allow(dead_code)]
    patch_hex: String,
    approval_event: NostrWorkflowDraftEvent,
    proposal_created_at: u64,
    expected_launch: GhostKitchen311ExpectedLaunch,
    #[allow(dead_code)]
    commit_message: String,
    #[allow(dead_code)]
    pr_title: String,
    #[allow(dead_code)]
    pr_body: String,
    draft_only: bool,
    merge_mode: String,
}

#[derive(Clone)]
enum FakePeerMode {
    Succeed {
        head: String,
        pr_url: String,
        delay_ms: u64,
    },
    Ambiguous {
        pushed_head: String,
    },
    TypedError {
        status: u16,
        code: String,
        error: String,
    },
}

#[derive(Clone)]
struct FakePeerState {
    expected_bearer: String,
    mode: Arc<Mutex<FakePeerMode>>,
    received: Arc<Mutex<Vec<ReceivedPeerWireRequest>>>,
}

async fn fake_peer_publish(
    AxumState(state): AxumState<FakePeerState>,
    headers: HeaderMap,
    Json(req): Json<ReceivedPeerWireRequest>,
) -> (StatusCode, Json<Value>) {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if auth != format!("Bearer {}", state.expected_bearer) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "code": "permission_denied", "error": "invalid bearer" })),
        );
    }
    state.received.lock().unwrap().push(req);
    let mode = state.mode.lock().unwrap().clone();
    match mode {
        FakePeerMode::Succeed {
            head,
            pr_url,
            delay_ms,
        } => {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            (
                StatusCode::OK,
                Json(json!({
                    "head_commit": head,
                    "pr_url": pr_url,
                    "draft_only": true,
                    "merge_mode": MERGE_MODE,
                })),
            )
        }
        FakePeerMode::Ambiguous { pushed_head } => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({
                "code": "ambiguous_outcome",
                "error": "upstream timed out after push",
                "pushed_head": pushed_head,
            })),
        ),
        FakePeerMode::TypedError {
            status,
            code,
            error,
        } => (
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
            Json(json!({
                "code": code,
                "error": error,
                "pushed_head": Value::Null,
            })),
        ),
    }
}

async fn spawn_fake_publisher_peer(mode: FakePeerMode) -> (String, FakePeerState) {
    let state = FakePeerState {
        expected_bearer: PUBLISHER_TOKEN.to_owned(),
        mode: Arc::new(Mutex::new(mode)),
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .route("/v1/workflow-proposals/publish", post(fake_peer_publish))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

#[derive(Clone, Default)]
struct FakeGitHubPr {
    number: u64,
    branch: String,
    base_ref: String,
    head_commit: String,
    head_parents: Vec<String>,
    head_tree: String,
    head_signed: bool,
    is_draft: bool,
    is_open: bool,
}

#[derive(Clone)]
struct FakeGitHubState {
    remote_base: Arc<Mutex<String>>,
    pr: Arc<Mutex<Option<FakeGitHubPr>>>,
}

async fn fake_gh_get_ref(
    AxumState(state): AxumState<FakeGitHubState>,
    AxumPath((_owner, _repo, _branch)): AxumPath<(String, String, String)>,
) -> (StatusCode, Json<Value>) {
    let sha = state.remote_base.lock().unwrap().clone();
    (
        StatusCode::OK,
        Json(json!({
            "ref": "refs/heads/main",
            "object": {
                "type": "commit",
                "sha": sha,
            }
        })),
    )
}

async fn fake_gh_list_pulls(
    AxumState(state): AxumState<FakeGitHubState>,
    AxumPath((owner, repo)): AxumPath<(String, String)>,
) -> (StatusCode, Json<Value>) {
    let full = format!("{owner}/{repo}");
    let pr = state.pr.lock().unwrap().clone();
    let items = match pr {
        Some(p) => vec![json!({
            "number": p.number,
            "state": if p.is_open { "open" } else { "closed" },
            "draft": p.is_draft,
            "head": {
                "ref": p.branch,
                "sha": p.head_commit,
                "repo": { "full_name": full },
            },
            "base": {
                "ref": p.base_ref,
                "repo": { "full_name": full },
            }
        })],
        None => Vec::new(),
    };
    (StatusCode::OK, Json(Value::Array(items)))
}

async fn fake_gh_get_commit(
    AxumState(state): AxumState<FakeGitHubState>,
    AxumPath((_owner, _repo, sha)): AxumPath<(String, String, String)>,
) -> (StatusCode, Json<Value>) {
    let pr = state.pr.lock().unwrap().clone();
    let Some(p) = pr.filter(|p| p.head_commit == sha) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "message": "Not Found" })),
        );
    };
    let parents: Vec<Value> = p
        .head_parents
        .iter()
        .map(|parent| json!({ "sha": parent }))
        .collect();
    (
        StatusCode::OK,
        Json(json!({
            "sha": p.head_commit,
            "parents": parents,
            "commit": {
                "tree": { "sha": p.head_tree },
                "verification": { "verified": p.head_signed },
            }
        })),
    )
}

async fn spawn_fake_github(initial_base: String) -> (String, FakeGitHubState) {
    let state = FakeGitHubState {
        remote_base: Arc::new(Mutex::new(initial_base)),
        pr: Arc::new(Mutex::new(None)),
    };
    let app = Router::new()
        .route(
            "/repos/{owner}/{repo}/git/ref/heads/{branch}",
            get(fake_gh_get_ref),
        )
        .route("/repos/{owner}/{repo}/pulls", get(fake_gh_list_pulls))
        .route(
            "/repos/{owner}/{repo}/commits/{sha}",
            get(fake_gh_get_commit),
        )
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

fn git(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .expect("run git");
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_repo_and_stage_workflow(repo: &Path) -> (String, String, Vec<u8>) {
    std::fs::create_dir_all(repo).unwrap();
    git(repo, &["init", "-b", "main"]);
    git(repo, &["config", "commit.gpgsign", "false"]);
    std::fs::write(repo.join("README.md"), "hello\n").unwrap();
    std::fs::write(
        repo.join(".order-up.toml"),
        "version = 2\n\n[stages.unit]\nname = \"Unit tests\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\n",
    )
    .unwrap();
    git(repo, &["add", "."]);
    git(repo, &["commit", "-m", "initial"]);
    let base = git(repo, &["rev-parse", "HEAD"]);

    let wf_path = repo.join(".github/workflows/ci.yml");
    std::fs::create_dir_all(wf_path.parent().unwrap()).unwrap();
    std::fs::write(&wf_path, SAFE_WORKFLOW_YAML).unwrap();
    git(repo, &["add", "-A"]);
    let tree = git(repo, &["write-tree"]);
    let patch = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "diff",
            "--binary",
            "--cached",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "HEAD",
        ])
        .output()
        .unwrap()
        .stdout;
    git(repo, &["reset", "--hard", "HEAD"]);
    git(repo, &["clean", "-fd"]);
    (base, tree, patch)
}

/// Writes a Ghost Kitchen `31bf619c` `ProposalStore` artifact pair
/// (`<64-hex>.json` + `<64-hex>.patch`) into `<root>/<run_id>/<attempt>/`
/// and returns the derived 64-hex `proposal_id`.
#[allow(clippy::too_many_arguments)]
fn write_ghost_kitchen_proposal_store_artifact(
    root: &Path,
    run_id: &str,
    attempt: &str,
    repository: &str,
    base_ref: &str,
    base: &str,
    branch: &str,
    paths: &[&str],
    candidate_tree: &str,
    patch_bytes: &[u8],
) -> String {
    let patch_sha256 = sha256_hex(patch_bytes);
    let proposal_id =
        sha256_hex(format!("{repository}\0{base}\0{candidate_tree}\0{patch_sha256}").as_bytes());
    let job_dir = root.join(run_id).join(attempt);
    std::fs::create_dir_all(&job_dir).unwrap();
    let meta = json!({
        "status": "proposed",
        "proposal_id": proposal_id,
        "repository": repository,
        "base_ref": base_ref,
        "base": base,
        "branch": branch,
        "run": run_id,
        "paths": paths,
        "candidate_tree": candidate_tree,
        "patch_sha256": patch_sha256,
        "patch_bytes": patch_bytes.len(),
        "draft_only": true,
        "created_at": FIXED_NOW_UNIX,
        "reviews": [],
    });
    std::fs::write(job_dir.join(format!("{proposal_id}.patch")), patch_bytes).unwrap();
    std::fs::write(
        job_dir.join(format!("{proposal_id}.json")),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    proposal_id
}

fn write_fake_receiver_script(dir: &Path) -> PathBuf {
    let script = dir.join("fake-buzz-job-receiver");
    std::fs::write(&script, "#!/bin/sh\nprintf '{\"ok\":true}\\n'\n").unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    script
}

struct TestHarness {
    _tmp: TempDir,
    state: AppState,
    db: OrderUpWriteDb,
    controller: Arc<Controller>,
    cfg: ControllerConfig,
    github_url: String,
    gh_state: FakeGitHubState,
    private_artifact_dir: PathBuf,
    run_id: String,
    base: String,
    tree: String,
    patch: Vec<u8>,
    cancel: CancellationToken,
}

fn build_app_state(
    tmp_path: &Path,
    projects_path: PathBuf,
    write_db: &OrderUpWriteDb,
    controller: Arc<Controller>,
    metrics: Arc<ServerMetrics>,
) -> AppState {
    build_app_state_at(
        tmp_path,
        projects_path,
        write_db,
        controller,
        metrics,
        FIXED_NOW_UNIX,
    )
}

fn build_app_state_at(
    tmp_path: &Path,
    projects_path: PathBuf,
    write_db: &OrderUpWriteDb,
    controller: Arc<Controller>,
    metrics: Arc<ServerMetrics>,
    now_unix: i64,
) -> AppState {
    let builder = Arc::new(BuilderConfig {
        home: tmp_path.to_path_buf(),
        policy: tmp_path.join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(now_unix as f64),
        allowed_hosts: vec!["127.0.0.1".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });

    AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: Some(controller),
        api_write_token: Some(API_WRITE_TOKEN.to_owned()),
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_path),
        fallback_registry: ProjectRegistry::default(),
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["127.0.0.1".to_owned()],
        paseo_url: None,
        host_alias: None,
        public_url: None,
        fleet: None,
        fixed_now: Some(OffsetDateTime::from_unix_timestamp(now_unix).unwrap()),
        metrics,
    })
}

async fn setup_server(
    publisher_url: Option<String>,
    enable_proposals: bool,
    enable_private_artifacts: bool,
) -> TestHarness {
    let tmp = TempDir::new().unwrap();
    let repo_dir = tmp.path().join("repo");
    let (base, tree, patch) = init_repo_and_stage_workflow(&repo_dir);
    let (github_url, gh_state) = spawn_fake_github(base.clone()).await;

    let token_path = tmp.path().join("publisher.token");
    std::fs::write(&token_path, format!("{PUBLISHER_TOKEN}\n")).unwrap();
    let private_artifact_dir = tmp.path().join("controller-private-artifacts");
    std::fs::create_dir_all(&private_artifact_dir).unwrap();
    let receiver_cli = write_fake_receiver_script(tmp.path());
    let je_state_dir = tmp.path().join("je-state");
    std::fs::create_dir_all(&je_state_dir).unwrap();
    let je_key_file = tmp.path().join("je.key");
    std::fs::write(&je_key_file, "11".repeat(32)).unwrap();

    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        format!(
            r#"version = 2

[targets.order-up]
name = "order-up"
project = "OU"
repository = "tee8z/order-up"
branch = "main"
deployment = "local"

[targets.order-up.workflow_proposals]
enabled = {enable_proposals}
max_approval_lifetime_secs = 3600
"#
        ),
    )
    .unwrap();

    let db_path = tmp.path().join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 32, Some(metrics.clone()))
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    tokio::spawn({
        let cancel = cancel.clone();
        async move { writer.run(cancel).await }
    });

    let run_id = "6dc176ae-7aa3-43b0-bcbf-bcd382b55819".to_owned();
    write_db
        .insert_run(InsertRunRequest {
            run_id: Some(run_id.clone()),
            issue_id: 42,
            identifier: "OU-42".into(),
            title: "Workflow proposal test".into(),
            instructions: "Propose CI workflow".into(),
            fingerprint: "fp-42".into(),
            target_id: "order-up".into(),
            profile_hash: "ph-42".into(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: Some(json!({ "inputs": { "kind": "workflow-proposal" } }).to_string()),
            feedback_parent: None,
            attach_kind: Some("workflow-proposal".into()),
            initial_stage: "coding".into(),
            initial_summary: String::new(),
        })
        .await
        .unwrap();
    write_db
        .update_run_fields(UpdateRunFieldsRequest {
            run_id: run_id.clone(),
            stage: None,
            head: None,
            tree: None,
            agent_id: None,
            summary: None,
            pr_url: None,
            base: Some(base.clone()),
            published_head: None,
            published_branch: None,
            stage_hash: None,
        })
        .await
        .unwrap();

    let owner_pk = hex::encode(bip340::xonly_pubkey_from_secret(&OWNER_SECRET).unwrap());
    let cfg: ControllerConfig = serde_json::from_value(json!({
        "state": tmp.path().join("state"),
        "runtime": "local",
        "owner": "tee8z",
        "projects_file": projects_path,
        "repositories": {
            "order-up": repo_dir,
        },
        "job_events": {
            "receiver_cli_path": receiver_cli,
            "state_dir": je_state_dir,
            "key_file": je_key_file,
            "chat_owner_pubkey": owner_pk,
            "manager_pubkey": "aa".repeat(32),
            "relay_url": "wss://relay.example.test",
            "namespace": "test-ns"
        },
        "workflow_proposals": {
            "enabled": enable_proposals,
            "developer": "tee8z",
            "enrolled_owner_pubkey": owner_pk,
            "publisher_url": publisher_url,
            "publisher_token_file": if publisher_url.is_some() { Some(token_path) } else { None },
            "private_artifact_dir": if enable_private_artifacts { Some(&private_artifact_dir) } else { None },
        }
    }))
    .unwrap();
    let mut deps = support::build_hermetic_controller_deps(
        cfg.clone(),
        Arc::new(write_db.clone()),
        tmp.path(),
    );
    deps.runner = Arc::new(order_up_adapters::command::TokioCommandRunner);
    deps.github = Arc::new(
        HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: github_url.clone(),
            read_only: true,
            ..Default::default()
        })
        .unwrap(),
    );

    // Production constructor ONLY — no `with_workflow_proposal_hooks` overrides!
    let controller = Arc::new(Controller::new(deps));
    let state = build_app_state(
        tmp.path(),
        projects_path,
        &write_db,
        Arc::clone(&controller),
        metrics,
    );

    TestHarness {
        _tmp: tmp,
        state,
        db: write_db,
        controller,
        cfg,
        github_url,
        gh_state,
        private_artifact_dir,
        run_id,
        base,
        tree,
        patch,
        cancel,
    }
}

async fn send_full(
    state: &AppState,
    method: Method,
    uri: &str,
    body: Option<Value>,
    authenticated: bool,
) -> (StatusCode, HeaderMap, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:8741");
    if authenticated {
        builder = builder
            .header(LOCAL_API_HEADER, "1")
            .header(LOCAL_API_TOKEN_HEADER, API_WRITE_TOKEN);
    }
    let req = if let Some(payload) = body {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(serde_json::to_vec(&payload).unwrap()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = router(state.clone()).oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, json)
}

async fn send(
    state: &AppState,
    method: Method,
    uri: &str,
    body: Option<Value>,
    authenticated: bool,
) -> (StatusCode, Value) {
    let (status, _, json) = send_full(state, method, uri, body, authenticated).await;
    (status, json)
}

/// Authorizes an explicit owner-scoped workflow proposal via
/// `POST /api/v1/workflow-proposals/scopes`, registers a `PendingJobBind`
/// carrying that scope, and binds it through the real
/// `POST /api/v1/job-events/bind-thread` handler.
async fn authorize_and_bind_workflow_job(
    h: &TestHarness,
    agent_pk: &str,
    channel_id: Uuid,
    thread_root: &str,
) -> WorkflowProposalScope {
    let (status, scope_json) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": h.run_id,
            "attempt": 1,
            "base": h.base,
            "allowed_paths": [".github/workflows/ci.yml"],
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "scope_json={scope_json}");
    let scope: WorkflowProposalScope = serde_json::from_value(scope_json).unwrap();

    let bind = PendingJobBind::new(
        agent_pk.to_owned(),
        channel_id.to_string(),
        "kitchen-1".to_owned(),
        h.run_id.clone(),
        1,
        "session-1".to_owned(),
        "tee8z/order-up".to_owned(),
        "order-up".to_owned(),
    )
    .with_workflow_proposal(scope.clone());
    let nonce = h.controller.job_bind_store().register(bind).unwrap();

    let (status, bind_json) = send(
        &h.state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": nonce,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind_json={bind_json}");
    scope
}

fn make_approval_event(
    h: &TestHarness,
    created_at: u64,
    aux: [u8; 32],
) -> order_up_core::workflow_proposals::NostrWorkflowDraftEvent {
    let owner_pk = hex::encode(bip340::xonly_pubkey_from_secret(&OWNER_SECRET).unwrap());
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let payload = SignedWorkflowDraftPayloadV2 {
        version: VERSION_V2,
        purpose: PURPOSE_V2.into(),
        developer: "tee8z".into(),
        owner: owner_pk,
        agent: agent_pk,
        channel_id: Uuid::from_bytes([0x33; 16]),
        thread_root: "44".repeat(32),
        scope: ScopeIds {
            kitchen: "kitchen-1".into(),
            run: h.run_id.clone(),
            session: "session-1".into(),
            attempt: "1".into(),
            project: "order-up".into(),
        },
        repository: "tee8z/order-up".into(),
        base_ref: "main".into(),
        base: h.base.clone(),
        paths: vec![".github/workflows/ci.yml".into()],
        candidate_tree: h.tree.clone(),
        patch_sha256: sha256_hex(&h.patch),
        branch: "order-up/pa-6dc176ae-6dc176ae".into(),
        expires: (FIXED_NOW_UNIX as u64) + 1800,
        draft_only: true,
        merge_mode: MERGE_MODE.into(),
    };
    sign_v2_event_with_secret(&OWNER_SECRET, &payload, created_at, &aux).unwrap()
}

#[tokio::test]
async fn default_off_and_ordinary_jobs_unchanged() {
    let h = setup_server(None, false, false).await;
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x33; 16]);
    let thread_root = "44".repeat(32);

    // Default-off refuses explicit scope authorization.
    let (status, _) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": h.run_id,
            "attempt": 1,
            "base": h.base,
            "allowed_paths": [".github/workflows/ci.yml"],
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Ordinary job binds cleanly through `POST /api/v1/job-events/bind-thread`
    // without creating any workflow proposal assignment.
    let ordinary_bind = PendingJobBind::new(
        agent_pk.clone(),
        channel_id.to_string(),
        "kitchen-1".to_owned(),
        h.run_id.clone(),
        1,
        "ordinary-session".to_owned(),
        "tee8z/order-up".to_owned(),
        "OU".to_owned(),
    );
    let nonce = h
        .controller
        .job_bind_store()
        .register(ordinary_bind)
        .unwrap();
    let (status, bind_json) = send(
        &h.state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": nonce,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind_json={bind_json}");
    assert!(h
        .db
        .read_handle()
        .get_workflow_proposal_assignment(&h.run_id, "1")
        .await
        .unwrap()
        .is_none());

    h.cancel.cancel();
}

#[tokio::test]
async fn exact_wire_payload_ghost_kitchen_artifact_intake_and_competing_handoffs() {
    let published_head = "e".repeat(40);
    let pr_url = "https://github.com/tee8z/order-up/pull/555";
    let (peer_url, peer_state) = spawn_fake_publisher_peer(FakePeerMode::Succeed {
        head: published_head.clone(),
        pr_url: pr_url.to_owned(),
        delay_ms: 80,
    })
    .await;

    let h = setup_server(Some(peer_url), true, true).await;
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x33; 16]);
    let thread_root = "44".repeat(32);

    // Reject stale attempt and out-of-scope path at scope authorization time.
    let (status, _) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": h.run_id,
            "attempt": 2,
            "base": h.base,
            "allowed_paths": [".github/workflows/ci.yml"],
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": h.run_id,
            "attempt": 1,
            "base": h.base,
            "allowed_paths": [".github/CODEOWNERS"],
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Register trusted assignment via production scope + PendingJobBind + bind_thread path.
    let _scope = authorize_and_bind_workflow_job(&h, &agent_pk, channel_id, &thread_root).await;

    // Write real Ghost Kitchen 31bf619c ProposalStore `<64-hex>.{json,patch}` files
    // into controller-private job directory.
    let gk_proposal_id = write_ghost_kitchen_proposal_store_artifact(
        &h.private_artifact_dir,
        &h.run_id,
        "1",
        "tee8z/order-up",
        "main",
        &h.base,
        "order-up/pa-6dc176ae-6dc176ae",
        &[".github/workflows/ci.yml"],
        &h.tree,
        &h.patch,
    );

    // Untrusted submission with wrong session_id rejected.
    let (status, _) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(json!({
            "run_id": h.run_id,
            "kitchen_id": "kitchen-1",
            "session_id": "rogue-session",
            "agent_pubkey": agent_pk,
            "channel_id": channel_id,
            "thread_root": thread_root,
            "paths": [".github/workflows/ci.yml"],
            "candidate_tree": h.tree,
            "artifact_ref": gk_proposal_id,
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Path traversal / non-64-hex artifact_ref rejected by ControllerPrivateProposalStoreSource.
    let (status, _) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(json!({
            "run_id": h.run_id,
            "kitchen_id": "kitchen-1",
            "session_id": "session-1",
            "agent_pubkey": agent_pk,
            "channel_id": channel_id,
            "thread_root": thread_root,
            "paths": [".github/workflows/ci.yml"],
            "candidate_tree": h.tree,
            "artifact_ref": "../escape",
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Valid private ProposalStore artifact intake bound to trusted assignment.
    let (status, created_json) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(json!({
            "run_id": h.run_id,
            "kitchen_id": "kitchen-1",
            "session_id": "session-1",
            "agent_pubkey": agent_pk,
            "channel_id": channel_id,
            "thread_root": thread_root,
            "paths": [".github/workflows/ci.yml"],
            "candidate_tree": h.tree,
            "artifact_ref": gk_proposal_id,
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body={created_json}");
    let created: WorkflowProposalMetadata = serde_json::from_value(created_json).unwrap();
    assert!(is_valid_proposal_id(&created.proposal_id));

    // Observer GET returns sanitized metadata ONLY.
    let (status, detail_json) = send(
        &h.state,
        Method::GET,
        &format!("/api/v1/workflow-proposals/{}", created.proposal_id),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let raw = detail_json.to_string();
    assert!(!raw.contains("retained_patch") && !raw.contains("patch_hex"));
    let _detail: WorkflowProposalDetailResponse = serde_json::from_value(detail_json).unwrap();

    // Restricted owner review GET surfaces exact digest and bounded diff preview prior to approval.
    let (status, review_json) = send(
        &h.state,
        Method::GET,
        &format!("/api/v1/workflow-proposals/{}/review", created.proposal_id),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "review_json={review_json}");
    let review: WorkflowProposalOwnerReviewResponse = serde_json::from_value(review_json).unwrap();
    assert_eq!(review.patch_sha256, sha256_hex(&h.patch));
    assert!(review.patch_utf8.contains(".github/workflows/ci.yml"));

    // Approve once.
    let ev = make_approval_event(&h, FIXED_NOW_UNIX as u64, [0x77; 32]);
    let (status, _) = send(
        &h.state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/approve", created.proposal_id),
        Some(json!({ "event": ev })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Competing concurrent handoffs: exactly ONE succeeds, ONE fails closed, peer gets 1 request.
    let handoff_uri = format!("/api/v1/workflow-proposals/{}/handoff", created.proposal_id);
    let handoff_body = json!({
        "commit_message": "ci: add workflow check",
        "pr_title": "ci: add workflow check",
        "pr_body": "Draft only",
    });
    let ((s1, b1), (s2, b2)) = tokio::join!(
        send(
            &h.state,
            Method::POST,
            &handoff_uri,
            Some(handoff_body.clone()),
            true
        ),
        send(
            &h.state,
            Method::POST,
            &handoff_uri,
            Some(handoff_body),
            true
        ),
    );
    let mut statuses = [s1, s2];
    statuses.sort();
    assert_eq!(
        statuses,
        [StatusCode::OK, StatusCode::FORBIDDEN],
        "b1={b1}, b2={b2}"
    );

    let winner_body = if s1 == StatusCode::OK { b1 } else { b2 };
    let published: PublishedWorkflowDraft = serde_json::from_value(winner_body).unwrap();
    assert_eq!(published.head_commit, published_head);
    assert_eq!(published.pr_url, pr_url);

    // Verify exact #402 wire payload fields received by fake peer.
    let peer_reqs = peer_state.received.lock().unwrap();
    assert_eq!(peer_reqs.len(), 1);
    let wire = &peer_reqs[0];
    assert_eq!(wire.proposal_id, created.proposal_id);
    assert_eq!(
        wire.candidate_ref,
        format!(
            "refs/order-up/private/workflow-proposals/{}",
            created.proposal_id
        )
    );
    assert_eq!(wire.proposal_created_at, FIXED_NOW_UNIX as u64);
    assert_eq!(wire.expected_launch.developer, "tee8z");
    assert_eq!(wire.expected_launch.repository, "tee8z/order-up");
    assert_eq!(wire.expected_launch.base_ref, "main");
    assert_eq!(wire.expected_launch.base, h.base);
    assert_eq!(wire.expected_launch.branch, "order-up/pa-6dc176ae-6dc176ae");
    assert_eq!(wire.expected_launch.paths, vec![".github/workflows/ci.yml"]);
    assert_eq!(wire.expected_launch.scope.project, "order-up");
    assert_eq!(
        wire.expected_launch.max_expires,
        Some((FIXED_NOW_UNIX as u64) + 1800)
    );
    assert_eq!(wire.approval_event.id, ev.id);
    assert!(wire.draft_only);
    assert_eq!(wire.merge_mode, MERGE_MODE);

    h.cancel.cancel();
}

#[tokio::test]
async fn drift_restart_cancel_revocation_and_github_http_forge_reconciliation() {
    let pushed_head = "c".repeat(40);
    let (peer_url, peer_state) = spawn_fake_publisher_peer(FakePeerMode::Ambiguous {
        pushed_head: pushed_head.clone(),
    })
    .await;
    let h = setup_server(Some(peer_url), true, false).await;
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x33; 16]);
    let thread_root = "44".repeat(32);

    let _scope = authorize_and_bind_workflow_job(&h, &agent_pk, channel_id, &thread_root).await;

    // Private artifact intake fails closed when `private_artifact_dir` is disabled (None).
    let (status, _) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(json!({
            "run_id": h.run_id,
            "kitchen_id": "kitchen-1",
            "session_id": "session-1",
            "agent_pubkey": agent_pk,
            "channel_id": channel_id,
            "thread_root": thread_root,
            "paths": [".github/workflows/ci.yml"],
            "candidate_tree": h.tree,
            "artifact_ref": "a".repeat(64),
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, created_json) = send(
        &h.state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(json!({
            "run_id": h.run_id,
            "kitchen_id": "kitchen-1",
            "session_id": "session-1",
            "agent_pubkey": agent_pk,
            "channel_id": channel_id,
            "thread_root": thread_root,
            "paths": [".github/workflows/ci.yml"],
            "candidate_tree": h.tree,
            "patch_hex": hex::encode(&h.patch),
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let created: WorkflowProposalMetadata = serde_json::from_value(created_json).unwrap();
    let ev = make_approval_event(&h, FIXED_NOW_UNIX as u64, [0x88; 32]);
    let (status, _) = send(
        &h.state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/approve", created.proposal_id),
        Some(json!({ "event": ev })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Remote base drift detected via concrete `HttpGitHubClient` (`GET /repos/.../git/ref/heads/main`).
    *h.gh_state.remote_base.lock().unwrap() = "9".repeat(40);
    let (status, drift_body) = send(
        &h.state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/handoff", created.proposal_id),
        Some(json!({
            "commit_message": "ci: add check",
            "pr_title": "ci: add check",
            "pr_body": "Draft only",
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(drift_body["code"], "permission_denied");
    *h.gh_state.remote_base.lock().unwrap() = h.base.clone();

    // Ambiguous peer outcome -> 504 `publish_uncertain`.
    let (status, amb_body) = send(
        &h.state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/handoff", created.proposal_id),
        Some(json!({
            "commit_message": "ci: add check",
            "pr_title": "ci: add check",
            "pr_body": "Draft only",
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(amb_body["code"], "publish_uncertain");

    // Simulate controller restart: fresh `Controller::new(deps)` on the same SQLite DB
    // must NEVER republish an already-claimed/uncertain proposal!
    let mut restart_deps = support::build_hermetic_controller_deps(
        h.cfg.clone(),
        Arc::new(h.db.clone()),
        h._tmp.path(),
    );
    restart_deps.runner = Arc::new(order_up_adapters::command::TokioCommandRunner);
    restart_deps.github = Arc::new(
        HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: h.github_url.clone(),
            read_only: true,
            ..Default::default()
        })
        .unwrap(),
    );
    let restarted_controller = Arc::new(Controller::new(restart_deps));
    let restarted_state = build_app_state(
        h._tmp.path(),
        h._tmp.path().join("projects.toml"),
        &h.db,
        restarted_controller,
        Arc::new(ServerMetrics::default()),
    );

    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/handoff", created.proposal_id),
        Some(json!({
            "commit_message": "ci: add check",
            "pr_title": "ci: add check",
            "pr_body": "Draft only",
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(peer_state.received.lock().unwrap().len(), 1);

    // Reconciliation via concrete `HttpGitHubClient` rejects wrong parent OID != pinned base.
    *h.gh_state.pr.lock().unwrap() = Some(FakeGitHubPr {
        number: 556,
        branch: "order-up/pa-6dc176ae-6dc176ae".into(),
        base_ref: "main".into(),
        head_commit: pushed_head.clone(),
        head_parents: vec!["8".repeat(40)],
        head_tree: h.tree.clone(),
        head_signed: true,
        is_draft: true,
        is_open: true,
    });
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!(
            "/api/v1/workflow-proposals/{}/reconcile",
            created.proposal_id
        ),
        Some(json!({})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Reconciliation rejects unsigned commit.
    *h.gh_state.pr.lock().unwrap() = Some(FakeGitHubPr {
        number: 556,
        branch: "order-up/pa-6dc176ae-6dc176ae".into(),
        base_ref: "main".into(),
        head_commit: pushed_head.clone(),
        head_parents: vec![h.base.clone()],
        head_tree: h.tree.clone(),
        head_signed: false,
        is_draft: true,
        is_open: true,
    });
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!(
            "/api/v1/workflow-proposals/{}/reconcile",
            created.proposal_id
        ),
        Some(json!({})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Independent `HttpGitHubClient` evidence with exact parent == pinned base,
    // signed head, matching tree, branch, draft=true, and canonical PR URL reconciles!
    *h.gh_state.pr.lock().unwrap() = Some(FakeGitHubPr {
        number: 556,
        branch: "order-up/pa-6dc176ae-6dc176ae".into(),
        base_ref: "main".into(),
        head_commit: pushed_head.clone(),
        head_parents: vec![h.base.clone()],
        head_tree: h.tree.clone(),
        head_signed: true,
        is_draft: true,
        is_open: true,
    });
    let (status, rec_json) = send(
        &restarted_state,
        Method::POST,
        &format!(
            "/api/v1/workflow-proposals/{}/reconcile",
            created.proposal_id
        ),
        Some(json!({})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={rec_json}");
    let reconciled: WorkflowProposalMetadata = serde_json::from_value(rec_json).unwrap();
    assert_eq!(reconciled.state, WorkflowProposalState::Published);
    assert_eq!(
        reconciled.published_pr_url.as_deref(),
        Some("https://github.com/tee8z/order-up/pull/556")
    );

    // Verify typed `policy_denied` peer error maps distinctly to 422 `policy_rejected`.
    *peer_state.mode.lock().unwrap() = FakePeerMode::TypedError {
        status: 422,
        code: "policy_denied".into(),
        error: "peer policy check refused\n\x07control-chars".into(),
    };
    let (status, p2_json) = send(
        &restarted_state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(json!({
            "run_id": h.run_id,
            "kitchen_id": "kitchen-1",
            "session_id": "session-1",
            "agent_pubkey": agent_pk,
            "channel_id": channel_id,
            "thread_root": thread_root,
            "paths": [".github/workflows/ci.yml"],
            "candidate_tree": h.tree,
            "patch_hex": hex::encode(&h.patch),
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let p2: WorkflowProposalMetadata = serde_json::from_value(p2_json).unwrap();
    let ev2 = make_approval_event(&h, (FIXED_NOW_UNIX as u64) + 1, [0x99; 32]);
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/approve", p2.proposal_id),
        Some(json!({ "event": ev2 })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, err_json) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/handoff", p2.proposal_id),
        Some(json!({
            "commit_message": "ci: add check",
            "pr_title": "ci: add check",
            "pr_body": "Draft only",
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(err_json["code"], "policy_rejected");
    assert!(!err_json["error"].as_str().unwrap().contains('\x07'));

    // Cancelling the run atomically revokes both the scope and assignment in DB!
    h.db.request_cancel(h.run_id.clone()).await.unwrap();
    let revoked_scope =
        h.db.read_handle()
            .get_workflow_proposal_scope(&h.run_id, "1")
            .await
            .unwrap()
            .unwrap();
    assert!(!revoked_scope.active);
    let revoked_assignment =
        h.db.read_handle()
            .get_workflow_proposal_assignment(&h.run_id, "1")
            .await
            .unwrap()
            .unwrap();
    assert!(!revoked_assignment.active);

    // Submissions after run cancellation are refused.
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(json!({
            "run_id": h.run_id,
            "kitchen_id": "kitchen-1",
            "session_id": "session-1",
            "agent_pubkey": agent_pk,
            "channel_id": channel_id,
            "thread_root": thread_root,
            "paths": [".github/workflows/ci.yml"],
            "candidate_tree": h.tree,
            "patch_hex": hex::encode(&h.patch),
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    h.cancel.cancel();
}

#[derive(Clone, Default)]
struct FakeProposalPaseo {
    launched: Arc<Mutex<Vec<(Uuid, LaunchCoderRequest)>>>,
    status_by_agent: Arc<Mutex<HashMap<Uuid, String>>>,
    logs_by_agent: Arc<Mutex<HashMap<Uuid, Vec<Value>>>>,
}

#[async_trait]
impl Paseo for FakeProposalPaseo {
    async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
        Ok(vec![ProviderInfo {
            provider: "bifrost".to_owned(),
            available: Some(true),
            extra: Default::default(),
        }])
    }

    async fn provider_models(&self, _provider: &str) -> AdapterResult<Vec<ProviderModel>> {
        Ok(vec![ProviderModel {
            id: "buzz".to_owned(),
            label: "buzz".to_owned(),
        }])
    }

    async fn inspect_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
        let status = self
            .status_by_agent
            .lock()
            .unwrap()
            .get(&agent_id)
            .cloned()
            .unwrap_or_else(|| "running".to_owned());
        Ok(AgentInspection {
            id: agent_id.to_string(),
            status,
            provider: "bifrost".to_owned(),
            model: "buzz".to_owned(),
            cwd: "/tmp".to_owned(),
            archived: false,
            pending_permissions: false,
            last_usage: None,
            created_at: None,
            updated_at: None,
            workspace_id: None,
            background: false,
            labels: std::collections::BTreeMap::new(),
        })
    }

    async fn wait_provider_failure(
        &self,
        _agent_id: Uuid,
    ) -> AdapterResult<Option<ProviderFailure>> {
        Ok(None)
    }

    async fn stop_agent(&self, _agent_id: Uuid) -> AdapterResult<()> {
        Ok(())
    }

    async fn stop_run(&self, _run_id: Uuid) -> AdapterResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
        Ok(Vec::new())
    }

    async fn review_sessions(&self, _run_id: Uuid, _session: Uuid) -> AdapterResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn find_coder(&self, query: &FindSessionQuery) -> AdapterResult<Option<ObservedSession>> {
        let launched = self.launched.lock().unwrap();
        let found = launched
            .iter()
            .rev()
            .find(|(_, req)| req.run_id == query.run_id && req.session == query.session)
            .map(|(id, _)| *id);
        let Some(id) = found else {
            return Ok(None);
        };
        let status = self
            .status_by_agent
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .unwrap_or_else(|| "running".to_owned());
        Ok(Some(ObservedSession::Found {
            id,
            status,
            recovered_verdict: None,
            remote_candidate: None,
            failure: None,
        }))
    }

    async fn observe_review(
        &self,
        _query: &ObserveReviewQuery,
    ) -> AdapterResult<Option<ObservedSession>> {
        Ok(None)
    }

    async fn agent_logs(&self, agent_id: Uuid, _tail: usize) -> AdapterResult<AgentLogs> {
        let items = self
            .logs_by_agent
            .lock()
            .unwrap()
            .get(&agent_id)
            .cloned()
            .unwrap_or_default();
        Ok(AgentLogs {
            agent_id: Some(agent_id.to_string()),
            items,
        })
    }

    async fn launch_coder(&self, req: &LaunchCoderRequest) -> AdapterResult<Uuid> {
        let id = Uuid::new_v4();
        self.launched.lock().unwrap().push((id, req.clone()));
        self.status_by_agent
            .lock()
            .unwrap()
            .insert(id, "running".to_owned());
        Ok(id)
    }

    async fn launch_structured_review(&self, _req: &LaunchReviewRequest) -> AdapterResult<Value> {
        Err(AdapterError::refused(None, "not used in proposal test"))
    }
}

fn extract_bind_nonce_from_prompt(prompt: &str) -> String {
    let sample = order_up_adapters::buzz::format_job_bind_marker("NONCE");
    let (prefix, _) = sample.split_once("NONCE").unwrap();
    let start = prompt
        .find(prefix)
        .expect("prompt must contain bind marker")
        + prefix.len();
    prompt[start..]
        .chars()
        .take_while(|c| c.is_ascii_hexdigit())
        .collect()
}

#[derive(Clone)]
struct FakeSandboxManagerState {
    expected_bearer: String,
    ack_workflow_proposal_only: Arc<Mutex<bool>>,
    starts: Arc<Mutex<Vec<Value>>>,
    stops: Arc<Mutex<Vec<Value>>>,
}

async fn fake_manager_start(
    AxumState(state): AxumState<FakeSandboxManagerState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if auth != format!("Bearer {}", state.expected_bearer) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "error": "invalid manager bearer token" })),
        );
    }
    let idx = {
        let mut starts = state.starts.lock().unwrap();
        starts.push(body.clone());
        starts.len()
    };
    let has_wp = body
        .get("job_events")
        .and_then(|j| j.get("workflow_proposal"))
        .is_some();
    let ack = has_wp && *state.ack_workflow_proposal_only.lock().unwrap();
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "sandbox_name": format!("sb-wp-{idx}"),
            "namespace": "test-ns",
            "pod_uid": format!("pod-{idx}"),
            "workflow_proposal_only": ack,
        })),
    )
}

async fn fake_manager_stop(
    AxumState(state): AxumState<FakeSandboxManagerState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if auth != format!("Bearer {}", state.expected_bearer) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "error": "invalid manager bearer token" })),
        );
    }
    state.stops.lock().unwrap().push(body.clone());
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "sandbox_name": body.get("sandbox_name").and_then(Value::as_str).unwrap_or("sb"),
            "namespace": "test-ns",
            "state": "stopped",
        })),
    )
}

async fn spawn_fake_sandbox_manager(token: &str) -> (String, FakeSandboxManagerState) {
    let state = FakeSandboxManagerState {
        expected_bearer: token.to_owned(),
        ack_workflow_proposal_only: Arc::new(Mutex::new(true)),
        starts: Arc::new(Mutex::new(Vec::new())),
        stops: Arc::new(Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .route("/v1/jobs/start", post(fake_manager_start))
        .route("/v1/jobs/stop", post(fake_manager_stop))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

#[tokio::test]
async fn pipeline_proposal_dispatch_prompt_missing_handoff_recovery_drift_and_ordinary_regression()
{
    let tmp = TempDir::new().unwrap();
    let repo_dir = tmp.path().join("repo");
    let (base, tree, patch) = init_repo_and_stage_workflow(&repo_dir);
    let (github_url, _gh_state) = spawn_fake_github(base.clone()).await;
    let manager_token = "direct-sandbox-manager-test-token";
    let (manager_url, manager_state) = spawn_fake_sandbox_manager(manager_token).await;

    let private_artifact_dir = tmp.path().join("controller-private-artifacts");
    std::fs::create_dir_all(&private_artifact_dir).unwrap();
    let manager_token_file = tmp.path().join("manager.token");
    std::fs::write(&manager_token_file, format!("{manager_token}\n")).unwrap();

    let owner_pk = hex::encode(bip340::xonly_pubkey_from_secret(&OWNER_SECRET).unwrap());
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x33; 16]);
    let thread_root = "44".repeat(32);

    let agents_file = tmp.path().join("buzz-paseo-agents.json");
    std::fs::write(
        &agents_file,
        serde_json::to_vec(&json!([{
            "id": "bifrost",
            "label": "Buzz Agent 1",
            "agent": agent_pk,
            "channel": channel_id.to_string(),
            "family": "anthropic",
            "models": ["buzz"]
        }]))
        .unwrap(),
    )
    .unwrap();

    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.order-up]
name = "order-up"
project = "OU"
repository = "tee8z/order-up"
branch = "main"
deployment = "remote"

[targets.order-up.workflow_proposals]
enabled = true
max_approval_lifetime_secs = 3600
"#,
    )
    .unwrap();

    let db_path = tmp.path().join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 32, Some(metrics.clone()))
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    tokio::spawn({
        let cancel = cancel.clone();
        async move { writer.run(cancel).await }
    });

    let cfg: ControllerConfig = serde_json::from_value(json!({
        "state": tmp.path().join("state"),
        "runtime": "remote",
        "owner": "tee8z",
        "projects_file": projects_path,
        "buzz_agents_file": agents_file,
        "repositories": {
            "order-up": repo_dir,
        },
        "job_events": {
            "chat_owner_pubkey": owner_pk,
            "manager_pubkey": "aa".repeat(32),
            "relay_url": "wss://relay.example.test",
            "namespace": "test-ns",
            "isolated": true,
            "sandbox_manager_url": manager_url,
            "sandbox_manager_token_file": manager_token_file,
            "ingest_url": "http://127.0.0.1:8741/api/v1/job-events"
        },
        "workflow_proposals": {
            "enabled": true,
            "developer": "tee8z",
            "enrolled_owner_pubkey": owner_pk,
            "private_artifact_dir": private_artifact_dir,
        }
    }))
    .unwrap();

    let fake_paseo = Arc::new(FakeProposalPaseo::default());
    let mut deps = support::build_hermetic_controller_deps(
        cfg.clone(),
        Arc::new(write_db.clone()),
        tmp.path(),
    );
    struct AlwaysReadyVerifier;
    #[async_trait]
    impl order_up_adapters::verifier::Verifier for AlwaysReadyVerifier {
        async fn probe(&self, _probe_name: &str) -> AdapterResult<Option<Value>> {
            Ok(Some(json!({ "protocol": 2, "stages": true })))
        }
        async fn run(
            &self,
            _request: &order_up_adapters::verifier::VerifierRequest,
            _work_dir: &Path,
            _limits: order_up_adapters::verifier::VerifierLimits,
            _cancel: CancellationToken,
        ) -> AdapterResult<order_up_adapters::verifier::VerificationOutcome> {
            Err(AdapterError::refused(
                None,
                "verifier run unused in proposal test",
            ))
        }
    }

    let runner: Arc<dyn order_up_adapters::command::CommandRunner> =
        Arc::new(order_up_adapters::command::TokioCommandRunner);
    deps.git = order_up_adapters::git::GitOps::new(runner.clone());
    deps.runner = runner;
    deps.paseo = fake_paseo.clone();
    deps.verifier = Arc::new(AlwaysReadyVerifier);
    deps.github = Arc::new(
        HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: github_url.clone(),
            read_only: true,
            ..Default::default()
        })
        .unwrap(),
    );

    let controller = Arc::new(Controller::new(deps));
    controller.startup_recover().await.unwrap();
    let state = build_app_state(
        tmp.path(),
        projects_path,
        &write_db,
        Arc::clone(&controller),
        metrics,
    );

    // 1. Real intake via POST /api/v1/runs rejects mixed PR/task modes with `workflow-proposal`.
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "kind": "workflow-proposal",
            "title": "Mixed PR mode",
            "instructions": "Should be rejected when pr_number is also supplied.",
            "pr_number": 99,
        })),
        true,
    )
    .await;
    assert_ne!(status, StatusCode::OK);
    assert_ne!(status, StatusCode::CREATED);

    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "kind": "workflow-proposal",
            "title": "Mixed task mode",
            "instructions": "Should be rejected when specialized task payload is supplied.",
            "task": { "kind": "regression-fix", "test": "t", "workspace": "." },
        })),
        true,
    )
    .await;
    assert_ne!(status, StatusCode::OK);
    assert_ne!(status, StatusCode::CREATED);

    // 2. Real intake via POST /api/v1/runs (NO manual insert_run or base patching!):
    //    First tick pins `base` in production code, records scope wait, stops in `needs_you`.
    let (status, enq_json) = send(
        &state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "kind": "workflow-proposal",
            "title": "Scoped workflow proposal via real intake",
            "instructions": "Update CI workflow safely with pinned actions only.",
        })),
        true,
    )
    .await;
    assert!(
        status == StatusCode::OK || status == StatusCode::CREATED,
        "enq_json={enq_json}"
    );
    let scoped_run = enq_json["run_id"]
        .as_str()
        .expect("run_id returned from POST /api/v1/runs")
        .to_owned();
    let scoped_branch = order_up_core::workflow_proposals::expected_branch_for_run(&scoped_run);

    controller.run_tick(cancel.clone(), true).await.unwrap();
    assert!(
        fake_paseo.launched.lock().unwrap().is_empty(),
        "unscoped workflow-proposal run must never launch a coder"
    );
    let waiting_run = write_db
        .read_handle()
        .run_by_id(&scoped_run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(waiting_run.stage, "needs_you");
    assert_eq!(waiting_run.attempt, 1);
    assert_eq!(
        waiting_run.base.as_deref(),
        Some(base.as_str()),
        "production dispatch must pin base before stopping for scope"
    );
    assert!(waiting_run.summary.contains("missing, expired, revoked"));

    // 3. Authorize explicit scope on the production-pinned base and continue EXACTLY ONCE
    //    on the same attempt.
    let (status, scope_json) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": scoped_run,
            "attempt": 1,
            "base": base,
            "allowed_paths": [".github/workflows/ci.yml"],
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "scope_json={scope_json}");

    let (status, cont_json) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{scoped_run}/continue"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "cont_json={cont_json}");
    assert_eq!(cont_json["stage"], "queued");
    assert_eq!(cont_json["attempt"], 1);

    // Second continuation on the same attempt fails closed!
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{scoped_run}/continue"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 4. Dispatch after continuation: verify full assembled prompt has NO conflicting
    //    WorkerPublishes / sign / push / PR / publication_unavailable instructions.
    controller.run_tick(cancel.clone(), true).await.unwrap();
    let (scoped_agent_id, scoped_prompt) = {
        let launched = fake_paseo.launched.lock().unwrap();
        assert_eq!(launched.len(), 1);
        (launched[0].0, launched[0].1.prompt.clone())
    };
    assert!(
        scoped_prompt.contains("buzz-job-git status")
            && scoped_prompt.contains("buzz-job-git propose-workflow")
            && scoped_prompt.contains("order-up-workflow-proposal")
            && scoped_prompt.contains(".github/workflows/ci.yml"),
        "proposal prompt must instruct propose-workflow flow"
    );
    for forbidden in [
        "You publish this change",
        "Make a signed commit",
        "Signed-off-by",
        "publication_unavailable",
        "order-up-result",
        "do not change protected paths",
        "buzz-job-git publish -m",
        "order-up-assumptions",
    ] {
        assert!(
            !scoped_prompt.contains(forbidden),
            "assembled proposal prompt must NOT contain `{forbidden}`"
        );
    }

    // 5. Strict fake direct sandbox manager: verify `job_events.workflow_proposal`
    //    and `workflow_proposal_only=true` start acknowledgement!
    let nonce = extract_bind_nonce_from_prompt(&scoped_prompt);
    let (status, bind_json) = send(
        &state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": nonce,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bind_json={bind_json}");
    {
        let starts = manager_state.starts.lock().unwrap();
        assert_eq!(starts.len(), 1);
        let wp = &starts[0]["job_events"]["workflow_proposal"];
        assert_eq!(wp["base"], base);
        assert_eq!(wp["paths"], json!([".github/workflows/ci.yml"]));
        assert_eq!(wp["expires_at"], (FIXED_NOW_UNIX as u64) + 1800);
        assert_eq!(starts[0]["job_events"]["allow_open_revision"], false);
        assert_eq!(starts[0]["job_events"]["isolated"], true);
    }
    let bound_assignment = write_db
        .read_handle()
        .get_workflow_proposal_assignment(&scoped_run, "1")
        .await
        .unwrap()
        .expect("bind-thread must register workflow proposal assignment");
    assert_eq!(bound_assignment.project, "order-up");

    // 6. Delayed private delivery recovery without re-running coder + strong owner auth
    //    (GET and HEAD + Cache-Control: no-store) on `/review`.
    let patch_sha256 = sha256_hex(&patch);
    let gk_proposal_id =
        sha256_hex(format!("tee8z/order-up\0{base}\0{tree}\0{patch_sha256}").as_bytes());
    let worker_meta = json!({
        "status": "proposed",
        "proposal_id": gk_proposal_id,
        "repository": "tee8z/order-up",
        "base_ref": "main",
        "base": base,
        "branch": scoped_branch,
        "run": scoped_run,
        "paths": [".github/workflows/ci.yml"],
        "candidate_tree": tree,
        "patch_sha256": patch_sha256,
        "patch_bytes": patch.len(),
        "draft_only": true,
        "created_at": FIXED_NOW_UNIX,
        "reviews": [],
    });
    fake_paseo.logs_by_agent.lock().unwrap().insert(
        scoped_agent_id,
        vec![json!({
            "type": "assistant_message",
            "text": format!(
                "Retained proposal.\n```order-up-workflow-proposal\n{}\n```",
                serde_json::to_string(&worker_meta).unwrap()
            ),
        })],
    );
    fake_paseo
        .status_by_agent
        .lock()
        .unwrap()
        .insert(scoped_agent_id, "idle".to_owned());

    controller.run_tick(cancel.clone(), true).await.unwrap();
    let awaiting_run = write_db
        .read_handle()
        .run_by_id(&scoped_run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(awaiting_run.stage, "needs_you");
    assert!(awaiting_run
        .summary
        .contains("awaiting private ProposalStore delivery"));

    let written_id = write_ghost_kitchen_proposal_store_artifact(
        &private_artifact_dir,
        &scoped_run,
        "1",
        "tee8z/order-up",
        "main",
        &base,
        &scoped_branch,
        &[".github/workflows/ci.yml"],
        &tree,
        &patch,
    );
    assert_eq!(written_id, gk_proposal_id);

    let (status, ingested_json) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{scoped_run}/ingest"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ingested_json={ingested_json}");
    let ingested: WorkflowProposalMetadata = serde_json::from_value(ingested_json).unwrap();
    assert_eq!(ingested.state, WorkflowProposalState::Verified);
    assert_eq!(fake_paseo.launched.lock().unwrap().len(), 1);

    // Observer GET works unauthenticated and exposes ZERO patch bytes.
    let (status, _, obs_json) = send_full(
        &state,
        Method::GET,
        &format!("/api/v1/workflow-proposals/{}", ingested.proposal_id),
        None,
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!obs_json.to_string().contains("patch_utf8"));

    // Private `/review` fails closed for unauthenticated GET and HEAD.
    let review_uri = format!("/api/v1/workflow-proposals/{}/review", ingested.proposal_id);
    let (status, _, _) = send_full(&state, Method::GET, &review_uri, None, false).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = send_full(&state, Method::HEAD, &review_uri, None, false).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Authenticated GET and HEAD succeed with `Cache-Control: no-store`.
    let (status, headers, rev_json) = send_full(&state, Method::GET, &review_uri, None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let rev: WorkflowProposalOwnerReviewResponse = serde_json::from_value(rev_json).unwrap();
    assert_eq!(rev.patch_sha256, patch_sha256);
    assert!(rev.patch_utf8.contains(".github/workflows/ci.yml"));

    let (status, head_headers, _) = send_full(&state, Method::HEAD, &review_uri, None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        head_headers
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );

    // 7. Fake manager declining `workflow_proposal_only=true`: bind fails closed AND
    //    calls `POST /v1/jobs/stop` for cleanup, registering NO assignment.
    *manager_state.ack_workflow_proposal_only.lock().unwrap() = false;
    let (status, declined_enq) = send(
        &state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "kind": "workflow-proposal",
            "title": "Unacknowledged manager proposal",
            "instructions": "Must fail closed when sandbox manager omits workflow_proposal_only=true.",
        })),
        true,
    )
    .await;
    assert!(status == StatusCode::OK || status == StatusCode::CREATED);
    let declined_run = declined_enq["run_id"].as_str().unwrap().to_owned();
    controller.run_tick(cancel.clone(), true).await.unwrap();
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": declined_run,
            "attempt": 1,
            "base": base,
            "allowed_paths": [".github/workflows/ci.yml"],
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{declined_run}/continue"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    controller.run_tick(cancel.clone(), true).await.unwrap();
    let dec_prompt = fake_paseo
        .launched
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .1
        .prompt
        .clone();
    let dec_nonce = extract_bind_nonce_from_prompt(&dec_prompt);
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": dec_nonce,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(
        manager_state.stops.lock().unwrap().len(),
        1,
        "unacknowledged workflow_proposal_only start must stop sandbox for cleanup"
    );
    assert!(write_db
        .read_handle()
        .get_workflow_proposal_assignment(&declined_run, "1")
        .await
        .unwrap()
        .is_none());

    // 8. Ordinary job regression via real `POST /api/v1/runs`: rejects scope auth,
    //    keeps WorkerPublishes + protected paths + publish prompt, omits
    //    `job_events.workflow_proposal`, and registers NO assignment.
    let (status, ord_enq) = send(
        &state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "title": "Ordinary feature task via real intake",
            "instructions": "Update README documentation with normal ordinary job flow.",
        })),
        true,
    )
    .await;
    assert!(status == StatusCode::OK || status == StatusCode::CREATED);
    let ordinary_run = ord_enq["run_id"].as_str().unwrap().to_owned();

    // Ordinary run cannot authorize a workflow-proposal scope.
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": ordinary_run,
            "attempt": 1,
            "base": base,
            "allowed_paths": [".github/workflows/ci.yml"],
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    controller.run_tick(cancel.clone(), true).await.unwrap();
    let ord_prompt = fake_paseo
        .launched
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .1
        .prompt
        .clone();
    assert!(ord_prompt.contains("You publish this change"));
    assert!(ord_prompt.contains("do not change protected paths"));
    assert!(ord_prompt.contains("buzz-job-git publish -m"));
    assert!(!ord_prompt.contains("buzz-job-git propose-workflow"));
    let ord_nonce = extract_bind_nonce_from_prompt(&ord_prompt);
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": ord_nonce,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    {
        let starts = manager_state.starts.lock().unwrap();
        let last_start = starts.last().unwrap();
        assert!(
            last_start["job_events"].get("workflow_proposal").is_none(),
            "ordinary job wire must omit job_events.workflow_proposal"
        );
    }
    assert!(write_db
        .read_handle()
        .get_workflow_proposal_assignment(&ordinary_run, "1")
        .await
        .unwrap()
        .is_none());

    cancel.cancel();
}

const SYNTHETIC_OIDC_DEPLOY_WORKFLOW_BASE: &str = r#"name: Deploy Staging
on:
  workflow_dispatch:

permissions:
  contents: read
  id-token: write

jobs:
  deploy:
    runs-on: ubuntu-latest
    environment: staging
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
      - uses: aws-actions/configure-aws-credentials@e3dd6a429d7300a6a4c196c26e071d42e0343502
        with:
          role-to-assume: arn:aws:iam::111122223333:role/staging-deploy
          aws-region: us-east-1
      - run: echo "deploy v1"
"#;

const SYNTHETIC_OIDC_DEPLOY_WORKFLOW_EDITED: &str = r#"name: Deploy Staging
on:
  workflow_dispatch:

permissions:
  contents: read
  id-token: write

jobs:
  deploy:
    runs-on: ubuntu-latest
    environment: staging
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
      - uses: aws-actions/configure-aws-credentials@e3dd6a429d7300a6a4c196c26e071d42e0343502
        with:
          role-to-assume: arn:aws:iam::111122223333:role/staging-deploy
          aws-region: us-east-1
      - run: echo "deploy v2"
"#;

/// Writes a Ghost Kitchen `#311` `ReviewOnlyProposalCollector` artifact pair
/// (`<private_review_dir>/review-only/<run_id>/<attempt>/<64-hex>.{json,patch}`).
#[allow(clippy::too_many_arguments)]
fn write_review_only_proposal_store_artifact(
    private_review_dir: &Path,
    run_id: &str,
    attempt: &str,
    meta_attempt: Option<&str>,
    status: &str,
    repository: &str,
    base_ref: &str,
    base: &str,
    branch: &str,
    paths: &[&str],
    candidate_tree: &str,
    patch_bytes: &[u8],
    reviews: Value,
) -> String {
    let patch_sha256 = sha256_hex(patch_bytes);
    let proposal_id =
        sha256_hex(format!("{repository}\0{base}\0{candidate_tree}\0{patch_sha256}").as_bytes());
    let job_dir = private_review_dir
        .join("review-only")
        .join(run_id)
        .join(attempt);
    std::fs::create_dir_all(&job_dir).unwrap();
    let mut meta = json!({
        "status": status,
        "proposal_id": proposal_id,
        "repository": repository,
        "base_ref": base_ref,
        "base": base,
        "branch": branch,
        "run": run_id,
        "paths": paths,
        "candidate_tree": candidate_tree,
        "patch_sha256": patch_sha256,
        "patch_bytes": patch_bytes.len(),
        "draft_only": true,
        "created_at": FIXED_NOW_UNIX,
        "reviews": reviews,
    });
    if let Some(att) = meta_attempt {
        meta["attempt"] = json!(att);
    }
    std::fs::write(job_dir.join(format!("{proposal_id}.patch")), patch_bytes).unwrap();
    std::fs::write(
        job_dir.join(format!("{proposal_id}.json")),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    proposal_id
}

#[tokio::test]
async fn review_only_immediate_delayed_restart_private_review_and_tampering_end_to_end() {
    let tmp = TempDir::new().unwrap();
    let repo_dir = tmp.path().join("repo");
    std::fs::create_dir_all(repo_dir.join(".github/workflows")).unwrap();
    git(&repo_dir, &["init", "-b", "main"]);
    git(&repo_dir, &["config", "user.name", "Test"]);
    git(&repo_dir, &["config", "user.email", "test@example.com"]);
    git(&repo_dir, &["config", "commit.gpgsign", "false"]);
    std::fs::write(
        repo_dir.join(".order-up.toml"),
        "version = 2\n\n[stages.unit]\nname = \"Unit tests\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\n",
    )
    .unwrap();
    std::fs::write(
        repo_dir.join(".github/workflows/deploy.yml"),
        SYNTHETIC_OIDC_DEPLOY_WORKFLOW_BASE,
    )
    .unwrap();
    git(&repo_dir, &["add", "."]);
    git(
        &repo_dir,
        &["commit", "-m", "add existing oidc deploy workflow"],
    );
    let base = git(&repo_dir, &["rev-parse", "HEAD"]);

    std::fs::write(
        repo_dir.join(".github/workflows/deploy.yml"),
        SYNTHETIC_OIDC_DEPLOY_WORKFLOW_EDITED,
    )
    .unwrap();
    git(&repo_dir, &["add", ".github/workflows/deploy.yml"]);
    let oidc_tree = git(&repo_dir, &["write-tree"]);
    let diff_out = Command::new("git")
        .args(["diff", "--cached", "--binary"])
        .current_dir(&repo_dir)
        .output()
        .unwrap();
    assert!(diff_out.status.success());
    let oidc_patch = diff_out.stdout;
    git(&repo_dir, &["reset", "--hard", "HEAD"]);

    let oidc_sha = sha256_hex(&oidc_patch);
    let oidc_gk_id =
        sha256_hex(format!("tee8z/order-up\0{base}\0{oidc_tree}\0{oidc_sha}").as_bytes());

    let (github_url, _gh_state) = spawn_fake_github(base.clone()).await;
    let (pub_url, pub_state) = spawn_fake_publisher_peer(FakePeerMode::Succeed {
        head: "a".repeat(40),
        pr_url: "https://github.com/tee8z/order-up/pull/999".into(),
        delay_ms: 0,
    })
    .await;
    let manager_token = "direct-sandbox-manager-test-token";
    let (manager_url, _mgr_state) = spawn_fake_sandbox_manager(manager_token).await;
    let fake_paseo = Arc::new(FakeProposalPaseo::default());

    let owner_pk = hex::encode(bip340::xonly_pubkey_from_secret(&OWNER_SECRET).unwrap());
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x77; 16]);
    let thread_root = "e".repeat(64);

    let private_artifact_dir = tmp.path().join("private-proposal-store");
    let private_review_dir = tmp.path().join("private-review-only-store");
    std::fs::create_dir_all(&private_artifact_dir).unwrap();
    std::fs::create_dir_all(&private_review_dir).unwrap();
    let pub_token_file = tmp.path().join("pub.token");
    std::fs::write(&pub_token_file, PUBLISHER_TOKEN).unwrap();
    let manager_token_file = tmp.path().join("manager.token");
    std::fs::write(&manager_token_file, format!("{manager_token}\n")).unwrap();
    let agents_file = tmp.path().join("buzz-paseo-agents.json");
    std::fs::write(
        &agents_file,
        serde_json::to_vec(&json!([{
            "id": "bifrost",
            "label": "Buzz Agent 1",
            "agent": agent_pk,
            "channel": channel_id.to_string(),
            "family": "anthropic",
            "models": ["buzz"]
        }]))
        .unwrap(),
    )
    .unwrap();
    let projects_path = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_path,
        r#"version = 2

[targets.order-up]
name = "order-up"
project = "OU"
repository = "tee8z/order-up"
branch = "main"
deployment = "remote"

[targets.order-up.workflow_proposals]
enabled = true
max_approval_lifetime_secs = 3600
"#,
    )
    .unwrap();

    let db_path = tmp.path().join("runs.sqlite3");
    let metrics = Arc::new(ServerMetrics::default());
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 64, Some(metrics.clone()))
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    let writer_cancel = cancel.clone();
    tokio::spawn(async move {
        let _ = writer.run(writer_cancel).await;
    });

    struct AlwaysReadyVerifier;
    #[async_trait]
    impl order_up_adapters::verifier::Verifier for AlwaysReadyVerifier {
        async fn probe(&self, _probe_name: &str) -> AdapterResult<Option<Value>> {
            Ok(Some(json!({ "protocol": 2, "stages": true })))
        }
        async fn run(
            &self,
            _request: &order_up_adapters::verifier::VerifierRequest,
            _work_dir: &Path,
            _limits: order_up_adapters::verifier::VerifierLimits,
            _cancel: CancellationToken,
        ) -> AdapterResult<order_up_adapters::verifier::VerificationOutcome> {
            Err(AdapterError::refused(
                None,
                "verifier run unused in review_only proposal test",
            ))
        }
    }

    let test_now_unix = write_db.now().unix_timestamp().max(0) as u64;

    let build_controller_and_state = |db: &OrderUpWriteDb, paseo: Arc<FakeProposalPaseo>| {
        let cfg: ControllerConfig = serde_json::from_value(json!({
            "state": tmp.path().join("state"),
            "runtime": "remote",
            "owner": "tee8z",
            "projects_file": projects_path,
            "buzz_agents_file": agents_file,
            "repositories": {
                "order-up": repo_dir,
            },
            "job_events": {
                "chat_owner_pubkey": owner_pk,
                "manager_pubkey": "aa".repeat(32),
                "relay_url": "wss://relay.example.test",
                "namespace": "test-ns",
                "isolated": true,
                "sandbox_manager_url": manager_url,
                "sandbox_manager_token_file": manager_token_file,
                "ingest_url": "http://127.0.0.1:8741/api/v1/job-events"
            },
            "workflow_proposals": {
                "enabled": true,
                "developer": "tee8z",
                "enrolled_owner_pubkey": owner_pk,
                "publisher_url": pub_url,
                "publisher_token_file": pub_token_file,
                "private_artifact_dir": private_artifact_dir,
                "private_review_dir": private_review_dir,
            }
        }))
        .unwrap();
        let mut deps =
            support::build_hermetic_controller_deps(cfg, Arc::new(db.clone()), tmp.path());
        let runner: Arc<dyn order_up_adapters::command::CommandRunner> =
            Arc::new(order_up_adapters::command::TokioCommandRunner);
        deps.git = order_up_adapters::git::GitOps::new(runner.clone());
        deps.runner = runner;
        deps.paseo = paseo;
        deps.verifier = Arc::new(AlwaysReadyVerifier);
        deps.github = Arc::new(
            HttpGitHubClient::new(HttpGitHubConfig {
                api_base_url: github_url.clone(),
                read_only: true,
                ..Default::default()
            })
            .unwrap(),
        );
        let controller = Arc::new(Controller::new(deps));
        let state = build_app_state_at(
            tmp.path(),
            projects_path.clone(),
            db,
            Arc::clone(&controller),
            metrics.clone(),
            test_now_unix as i64,
        );
        (controller, state)
    };

    let (controller, state) = build_controller_and_state(&write_db, fake_paseo.clone());
    controller.startup_recover().await.unwrap();

    let reviews_json = json!([{
        "path": ".github/workflows/deploy.yml",
        "passed": false,
        "reason": "publication_policy_denied",
    }]);

    // === PART A: Immediate review_only intake on existing OIDC deployment workflow ===
    let (status, enq_a) = send(
        &state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "kind": "workflow-proposal",
            "title": "Immediate OIDC deploy workflow edit",
            "instructions": "Update echo message in existing deploy.yml.",
        })),
        true,
    )
    .await;
    assert!(status == StatusCode::OK || status == StatusCode::CREATED);
    let run_a = enq_a["run_id"].as_str().unwrap().to_owned();
    let branch_a = order_up_core::workflow_proposals::expected_branch_for_run(&run_a);

    controller.run_tick(cancel.clone(), true).await.unwrap();
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": run_a,
            "attempt": 1,
            "base": base,
            "allowed_paths": [".github/workflows/deploy.yml"],
            "expires_at": test_now_unix + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_a}/continue"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    controller.run_tick(cancel.clone(), true).await.unwrap();

    let (agent_a, req_a) = fake_paseo.launched.lock().unwrap().last().unwrap().clone();
    let nonce_a = extract_bind_nonce_from_prompt(&req_a.prompt);
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": nonce_a,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Private ReviewOnlyProposalCollector files are ALREADY present under
    // `<private_review_dir>/review-only/<run>/<attempt>/` before worker finishes.
    let written_a = write_review_only_proposal_store_artifact(
        &private_review_dir,
        &run_a,
        "1",
        Some("1"),
        "review_only",
        "tee8z/order-up",
        "main",
        &base,
        &branch_a,
        &[".github/workflows/deploy.yml"],
        &oidc_tree,
        &oidc_patch,
        reviews_json.clone(),
    );
    assert_eq!(written_a, oidc_gk_id);

    let worker_meta_a = json!({
        "status": "review_only",
        "proposal_id": oidc_gk_id,
        "repository": "tee8z/order-up",
        "base_ref": "main",
        "base": base,
        "branch": branch_a,
        "run": run_a,
        "paths": [".github/workflows/deploy.yml"],
        "candidate_tree": oidc_tree,
        "patch_sha256": oidc_sha,
        "patch_bytes": oidc_patch.len(),
        "draft_only": true,
        "created_at": FIXED_NOW_UNIX,
        "reviews": reviews_json,
    });
    fake_paseo.logs_by_agent.lock().unwrap().insert(
        agent_a,
        vec![json!({
            "type": "assistant_message",
            "text": format!(
                "Private review only.\n```order-up-workflow-proposal\n{}\n```",
                serde_json::to_string(&worker_meta_a).unwrap()
            ),
        })],
    );
    fake_paseo
        .status_by_agent
        .lock()
        .unwrap()
        .insert(agent_a, "idle".to_owned());

    controller.run_tick(cancel.clone(), true).await.unwrap();
    let pending_a = write_db
        .read_handle()
        .get_pending_workflow_proposal_delivery(&run_a, "1")
        .await
        .unwrap()
        .expect("pending delivery must be recorded");
    assert_eq!(pending_a.status, "review_only");
    let pid_a = pending_a
        .controller_proposal_id
        .clone()
        .expect("controller proposal id must be set");

    // Observer GET exposes sanitized metadata only (no patch bytes, no raw findings).
    let (status, _, obs_a) = send_full(
        &state,
        Method::GET,
        &format!("/api/v1/workflow-proposals/{pid_a}"),
        None,
        false,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let detail_a: WorkflowProposalDetailResponse = serde_json::from_value(obs_a.clone()).unwrap();
    assert_eq!(detail_a.proposal.state, WorkflowProposalState::ReviewOnly);
    assert!(!obs_a.to_string().contains("patch_utf8"));
    assert!(!obs_a.to_string().contains("deploy v2"));

    // Owner-authenticated GET/HEAD `/review` recovers exact patch with `Cache-Control: no-store`.
    let review_uri_a = format!("/api/v1/workflow-proposals/{pid_a}/review");
    let (status, _, _) = send_full(&state, Method::GET, &review_uri_a, None, false).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = send_full(&state, Method::HEAD, &review_uri_a, None, false).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, headers_a, rev_a_json) =
        send_full(&state, Method::GET, &review_uri_a, None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers_a
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let rev_a: WorkflowProposalOwnerReviewResponse = serde_json::from_value(rev_a_json).unwrap();
    assert_eq!(rev_a.proposal.state, WorkflowProposalState::ReviewOnly);
    assert_eq!(rev_a.patch_sha256, oidc_sha);
    assert_eq!(rev_a.patch_bytes, oidc_patch.len());
    assert!(rev_a.patch_utf8.contains("deploy v2"));

    let (status, head_headers_a, _) =
        send_full(&state, Method::HEAD, &review_uri_a, None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        head_headers_a
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );

    // Permanently ineligible: even a valid owner-signed kind 24212 approval fails closed!
    let valid_sig_a = sign_v2_event_with_secret(
        &OWNER_SECRET,
        &SignedWorkflowDraftPayloadV2 {
            version: VERSION_V2,
            purpose: PURPOSE_V2.into(),
            developer: "tee8z".into(),
            owner: owner_pk.clone(),
            agent: agent_pk.clone(),
            channel_id,
            thread_root: thread_root.clone(),
            scope: ScopeIds {
                kitchen: "test-kitchen".into(),
                run: run_a.clone(),
                session: "sess".into(),
                attempt: "1".into(),
                project: "order-up".into(),
            },
            repository: "tee8z/order-up".into(),
            base_ref: "main".into(),
            base: base.clone(),
            paths: vec![".github/workflows/deploy.yml".into()],
            candidate_tree: oidc_tree.clone(),
            patch_sha256: oidc_sha.clone(),
            branch: branch_a.clone(),
            expires: test_now_unix + 1200,
            draft_only: true,
            merge_mode: MERGE_MODE.into(),
        },
        test_now_unix + 5,
        &[0x33; 32],
    )
    .unwrap();
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{pid_a}/approve"),
        Some(json!({ "event": valid_sig_a })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{pid_a}/handoff"),
        Some(json!({
            "commit_message": "ci: deploy",
            "pr_title": "ci: deploy",
            "pr_body": "body",
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(pub_state.received.lock().unwrap().is_empty());
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{pid_a}/reconcile"),
        Some(json!({})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_a}/continue"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // === PART B: Delayed review_only intake across simulated controller restart + replay ===
    let (status, enq_b) = send(
        &state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "kind": "workflow-proposal",
            "title": "Delayed OIDC deploy workflow edit across restart",
            "instructions": "Update echo message in existing deploy.yml.",
        })),
        true,
    )
    .await;
    assert!(status == StatusCode::OK || status == StatusCode::CREATED);
    let run_b = enq_b["run_id"].as_str().unwrap().to_owned();
    let branch_b = order_up_core::workflow_proposals::expected_branch_for_run(&run_b);

    controller.run_tick(cancel.clone(), true).await.unwrap();
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": run_b,
            "attempt": 1,
            "base": base,
            "allowed_paths": [".github/workflows/deploy.yml"],
            "expires_at": test_now_unix + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_b}/continue"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    controller.run_tick(cancel.clone(), true).await.unwrap();

    let (agent_b, req_b) = fake_paseo.launched.lock().unwrap().last().unwrap().clone();
    let nonce_b = extract_bind_nonce_from_prompt(&req_b.prompt);
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": nonce_b,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Worker completes BEFORE private files arrive.
    let worker_meta_b = json!({
        "status": "review_only",
        "proposal_id": oidc_gk_id,
        "repository": "tee8z/order-up",
        "base_ref": "main",
        "base": base,
        "branch": branch_b,
        "run": run_b,
        "paths": [".github/workflows/deploy.yml"],
        "candidate_tree": oidc_tree,
        "patch_sha256": oidc_sha,
        "patch_bytes": oidc_patch.len(),
        "draft_only": true,
        "created_at": FIXED_NOW_UNIX,
        "reviews": reviews_json,
    });
    fake_paseo.logs_by_agent.lock().unwrap().insert(
        agent_b,
        vec![json!({
            "type": "assistant_message",
            "text": format!(
                "Private review only.\n```order-up-workflow-proposal\n{}\n```",
                serde_json::to_string(&worker_meta_b).unwrap()
            ),
        })],
    );
    fake_paseo
        .status_by_agent
        .lock()
        .unwrap()
        .insert(agent_b, "idle".to_owned());

    controller.run_tick(cancel.clone(), true).await.unwrap();
    let pending_b = write_db
        .read_handle()
        .get_pending_workflow_proposal_delivery(&run_b, "1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending_b.status, "awaiting_delivery_review_only");
    assert_eq!(
        pending_b.denied_paths.as_deref(),
        Some(&[".github/workflows/deploy.yml".to_owned()][..])
    );
    let waiting_b = write_db
        .read_handle()
        .run_by_id(&run_b)
        .await
        .unwrap()
        .unwrap();
    assert!(waiting_b
        .summary
        .contains("<private_review_dir>/review-only/"));

    // Simulate controller restart with brand-new Controller & AppState on the same SQLite DB.
    drop(controller);
    drop(state);
    let (_restarted_controller, restarted_state) =
        build_controller_and_state(&write_db, fake_paseo.clone());
    _restarted_controller.startup_recover().await.unwrap();

    // Wrong store: placing the review_only artifact in `private_artifact_dir` (publishable store)
    // must NOT be read by delayed review_only recovery (zero fallback!).
    let wrong_dir_b = private_artifact_dir.join(&run_b).join("1");
    std::fs::create_dir_all(&wrong_dir_b).unwrap();
    std::fs::write(wrong_dir_b.join(format!("{oidc_gk_id}.patch")), &oidc_patch).unwrap();
    std::fs::write(
        wrong_dir_b.join(format!("{oidc_gk_id}.json")),
        serde_json::to_vec(&json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch_b,
            "run": run_b,
            "attempt": "1",
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "created_at": FIXED_NOW_UNIX,
            "reviews": reviews_json,
        }))
        .unwrap(),
    )
    .unwrap();

    // Ingest before review-only files arrive in `<private_review_dir>/review-only/` returns 403
    // WITHOUT failing the pending delivery.
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_b}/ingest"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        write_db
            .read_handle()
            .get_pending_workflow_proposal_delivery(&run_b, "1")
            .await
            .unwrap()
            .unwrap()
            .status,
        "awaiting_delivery_review_only"
    );

    // Deliver private files into `<private_review_dir>/review-only/` with canonical attempt "1"
    // and ingest on restarted controller.
    let written_b = write_review_only_proposal_store_artifact(
        &private_review_dir,
        &run_b,
        "1",
        Some("1"),
        "review_only",
        "tee8z/order-up",
        "main",
        &base,
        &branch_b,
        &[".github/workflows/deploy.yml"],
        &oidc_tree,
        &oidc_patch,
        reviews_json.clone(),
    );
    assert_eq!(written_b, oidc_gk_id);

    let (status, ingested_b_json) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_b}/ingest"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "ingested_b={ingested_b_json}");
    let ingested_b: WorkflowProposalMetadata = serde_json::from_value(ingested_b_json).unwrap();
    assert_eq!(ingested_b.state, WorkflowProposalState::ReviewOnly);

    // Re-ingest replay returns the exact same permanent review_only proposal idempotently.
    let (status, replay_b_json) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_b}/ingest"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let replay_b: WorkflowProposalMetadata = serde_json::from_value(replay_b_json).unwrap();
    assert_eq!(replay_b.proposal_id, ingested_b.proposal_id);
    assert_eq!(replay_b.state, WorkflowProposalState::ReviewOnly);

    // === PART C: Tampering (status mismatch between completion JSON and private store) fails closed ===
    let (status, enq_c) = send(
        &restarted_state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "kind": "workflow-proposal",
            "title": "Tampered status mismatch test",
            "instructions": "Must fail closed when worker says proposed and store says review_only.",
        })),
        true,
    )
    .await;
    assert!(status == StatusCode::OK || status == StatusCode::CREATED);
    let run_c = enq_c["run_id"].as_str().unwrap().to_owned();
    let branch_c = order_up_core::workflow_proposals::expected_branch_for_run(&run_c);
    _restarted_controller
        .run_tick(cancel.clone(), true)
        .await
        .unwrap();
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": run_c,
            "attempt": 1,
            "base": base,
            "allowed_paths": [".github/workflows/deploy.yml"],
            "expires_at": test_now_unix + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_c}/continue"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    _restarted_controller
        .run_tick(cancel.clone(), true)
        .await
        .unwrap();
    let (agent_c, req_c) = fake_paseo.launched.lock().unwrap().last().unwrap().clone();
    let nonce_c = extract_bind_nonce_from_prompt(&req_c.prompt);
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": nonce_c,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Private store says review_only inside publishable store, while worker claims proposed -> mismatch!
    let wrong_c_dir = private_artifact_dir.join(&run_c).join("1");
    std::fs::create_dir_all(&wrong_c_dir).unwrap();
    std::fs::write(wrong_c_dir.join(format!("{oidc_gk_id}.patch")), &oidc_patch).unwrap();
    std::fs::write(
        wrong_c_dir.join(format!("{oidc_gk_id}.json")),
        serde_json::to_vec(&json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch_c,
            "run": run_c,
            "attempt": "1",
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "created_at": FIXED_NOW_UNIX,
            "reviews": reviews_json,
        }))
        .unwrap(),
    )
    .unwrap();
    let tampered_worker_meta_c = json!({
        "status": "proposed",
        "proposal_id": oidc_gk_id,
        "repository": "tee8z/order-up",
        "base_ref": "main",
        "base": base,
        "branch": branch_c,
        "run": run_c,
        "paths": [".github/workflows/deploy.yml"],
        "candidate_tree": oidc_tree,
        "patch_sha256": oidc_sha,
        "patch_bytes": oidc_patch.len(),
        "draft_only": true,
        "created_at": FIXED_NOW_UNIX,
        "reviews": [],
    });
    fake_paseo.logs_by_agent.lock().unwrap().insert(
        agent_c,
        vec![json!({
            "type": "assistant_message",
            "text": format!(
                "Claimed proposed.\n```order-up-workflow-proposal\n{}\n```",
                serde_json::to_string(&tampered_worker_meta_c).unwrap()
            ),
        })],
    );
    fake_paseo
        .status_by_agent
        .lock()
        .unwrap()
        .insert(agent_c, "idle".to_owned());
    _restarted_controller
        .run_tick(cancel.clone(), true)
        .await
        .unwrap();
    let pending_c = write_db
        .read_handle()
        .get_pending_workflow_proposal_delivery(&run_c, "1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending_c.status, "failed");
    assert!(pending_c.controller_proposal_id.is_none());

    // === PART D: Altered denied paths on delayed recovery + mixed reviews with checked_dimensions ===
    // Build a mixed 2-workflow candidate: safe ci.yml (passing with #311 checked_dimensions)
    // + OIDC deploy.yml (denied with publication_policy_denied).
    std::fs::write(
        repo_dir.join(".github/workflows/ci.yml"),
        SAFE_WORKFLOW_YAML,
    )
    .unwrap();
    std::fs::write(
        repo_dir.join(".github/workflows/deploy.yml"),
        SYNTHETIC_OIDC_DEPLOY_WORKFLOW_EDITED,
    )
    .unwrap();
    git(
        &repo_dir,
        &[
            "add",
            ".github/workflows/ci.yml",
            ".github/workflows/deploy.yml",
        ],
    );
    let mixed_tree = git(&repo_dir, &["write-tree"]);
    let mixed_diff = Command::new("git")
        .args(["diff", "--cached", "--binary"])
        .current_dir(&repo_dir)
        .output()
        .unwrap();
    assert!(mixed_diff.status.success());
    let mixed_patch = mixed_diff.stdout;
    git(&repo_dir, &["reset", "--hard", "HEAD"]);
    git(&repo_dir, &["clean", "-fd"]);

    let mixed_sha = sha256_hex(&mixed_patch);
    let mixed_gk_id =
        sha256_hex(format!("tee8z/order-up\0{base}\0{mixed_tree}\0{mixed_sha}").as_bytes());
    let checked_dims = json!([
        "permissions",
        "triggers",
        "runner",
        "external_actions",
        "reusable_workflows",
        "oidc",
        "environments",
        "pr_push_safety"
    ]);
    let mixed_reviews_worker = json!([
        {
            "path": ".github/workflows/ci.yml",
            "passed": true,
            "checked_dimensions": checked_dims,
        },
        {
            "path": ".github/workflows/deploy.yml",
            "passed": false,
            "reason": "publication_policy_denied",
        }
    ]);
    // Tampered private reviews swap which path is denied!
    let altered_denied_reviews_private = json!([
        {
            "path": ".github/workflows/ci.yml",
            "passed": false,
            "reason": "publication_policy_denied",
        },
        {
            "path": ".github/workflows/deploy.yml",
            "passed": true,
            "checked_dimensions": checked_dims,
        }
    ]);

    let (status, enq_d) = send(
        &restarted_state,
        Method::POST,
        "/api/v1/runs",
        Some(json!({
            "target_id": "order-up",
            "kind": "workflow-proposal",
            "title": "Mixed review altered denied_paths after restart",
            "instructions": "Must fail closed when private denied_paths differ from persisted worker binding.",
        })),
        true,
    )
    .await;
    assert!(status == StatusCode::OK || status == StatusCode::CREATED);
    let run_d = enq_d["run_id"].as_str().unwrap().to_owned();
    let branch_d = order_up_core::workflow_proposals::expected_branch_for_run(&run_d);
    _restarted_controller
        .run_tick(cancel.clone(), true)
        .await
        .unwrap();
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        "/api/v1/workflow-proposals/scopes",
        Some(json!({
            "run_id": run_d,
            "attempt": 1,
            "base": base,
            "allowed_paths": [".github/workflows/ci.yml", ".github/workflows/deploy.yml"],
            "expires_at": test_now_unix + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_d}/continue"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    _restarted_controller
        .run_tick(cancel.clone(), true)
        .await
        .unwrap();
    let (agent_d, req_d) = fake_paseo.launched.lock().unwrap().last().unwrap().clone();
    let nonce_d = extract_bind_nonce_from_prompt(&req_d.prompt);
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        "/api/v1/job-events/bind-thread",
        Some(json!({
            "nonce": nonce_d,
            "agent": agent_pk,
            "channel_id": channel_id.to_string(),
            "thread_root": thread_root,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Worker completes with mixed reviews BEFORE private files arrive.
    let worker_meta_d = json!({
        "status": "review_only",
        "proposal_id": mixed_gk_id,
        "repository": "tee8z/order-up",
        "base_ref": "main",
        "base": base,
        "branch": branch_d,
        "run": run_d,
        "paths": [".github/workflows/ci.yml", ".github/workflows/deploy.yml"],
        "candidate_tree": mixed_tree,
        "patch_sha256": mixed_sha,
        "patch_bytes": mixed_patch.len(),
        "draft_only": true,
        "created_at": FIXED_NOW_UNIX,
        "reviews": mixed_reviews_worker,
    });
    fake_paseo.logs_by_agent.lock().unwrap().insert(
        agent_d,
        vec![json!({
            "type": "assistant_message",
            "text": format!(
                "Mixed review_only.\n```order-up-workflow-proposal\n{}\n```",
                serde_json::to_string(&worker_meta_d).unwrap()
            ),
        })],
    );
    fake_paseo
        .status_by_agent
        .lock()
        .unwrap()
        .insert(agent_d, "idle".to_owned());
    _restarted_controller
        .run_tick(cancel.clone(), true)
        .await
        .unwrap();
    let pending_d = write_db
        .read_handle()
        .get_pending_workflow_proposal_delivery(&run_d, "1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending_d.status, "awaiting_delivery_review_only");
    assert_eq!(
        pending_d.denied_paths.as_deref(),
        Some(&[".github/workflows/deploy.yml".to_owned()][..])
    );

    // Deliver private artifact with ALTERED denied_paths -> delayed ingest MUST fail closed!
    write_review_only_proposal_store_artifact(
        &private_review_dir,
        &run_d,
        "1",
        Some("1"),
        "review_only",
        "tee8z/order-up",
        "main",
        &base,
        &branch_d,
        &[".github/workflows/ci.yml", ".github/workflows/deploy.yml"],
        &mixed_tree,
        &mixed_patch,
        altered_denied_reviews_private,
    );
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_d}/ingest"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let failed_d = write_db
        .read_handle()
        .get_pending_workflow_proposal_delivery(&run_d, "1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed_d.status, "failed");
    assert!(failed_d.controller_proposal_id.is_none());

    // === PART E: Missing persisted denied_paths binding on delayed review_only recovery fails closed ===
    let mut missing_binding = failed_d.clone();
    missing_binding.status = "awaiting_delivery_review_only".to_owned();
    missing_binding.denied_paths = None;
    write_db
        .upsert_pending_workflow_proposal_delivery(missing_binding)
        .await
        .unwrap();
    let (status, _) = send(
        &restarted_state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/runs/{run_d}/ingest"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        write_db
            .read_handle()
            .get_pending_workflow_proposal_delivery(&run_d, "1")
            .await
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );

    cancel.cancel();
}
