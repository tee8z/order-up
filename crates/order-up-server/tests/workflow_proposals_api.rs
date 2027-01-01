//! End-to-end authenticated HTTP handler tests for workflow draft proposals
//! against an isolated local fake trusted publisher peer, verifying:
//! - exact #402 wire payload (`proposal_created_at`, `expected_launch`, typed errors)
//! - trusted assignment binding & private artifact intake
//! - competing concurrent handoffs (single-flight atomic claim)
//! - restart/crash recovery in `publishing` & independent read-only forge reconciliation
//! - drift rejection (remote base, active attempt, revoked assignment)

mod support;

use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::State as AxumState;
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use http_body_util::BodyExt;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::workflow_proposals::{
    ObservedForgeDraftEvidence, PrivateCandidateArtifactSource, PublishedWorkflowDraft,
    ReadOnlyForgeEvidence, RemoteBaseChecker, TrustedPublisherHttpRequest,
    WorkflowProposalDetailResponse,
};
use order_up_controller::{Controller, ControllerConfig};
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::workflow_proposals::{
    bip340, is_valid_proposal_id, sha256_hex, sign_v2_event_with_secret, ScopeIds,
    SignedWorkflowDraftPayloadV2, WorkflowProposalAssignment, WorkflowProposalMetadata,
    WorkflowProposalState, MERGE_MODE, PURPOSE_V2, VERSION_V2,
};
use order_up_db::{InsertRunRequest, OrderUpWriteDb, UpdateRunFieldsRequest};
use order_up_server::router::{router, LOCAL_API_HEADER, LOCAL_API_TOKEN_HEADER};
use order_up_server::state::{AppState, AppStateInner, ServerMetrics};
use serde_json::{json, Value};
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use uuid::Uuid;

const OWNER_SECRET: [u8; 32] = [0x11; 32];
const AGENT_SECRET: [u8; 32] = [0x22; 32];
const PUBLISHER_TOKEN: &str = "trusted-publisher-isolated-test-token";
const API_WRITE_TOKEN: &str = "local-api-write-token";
const FIXED_NOW_UNIX: i64 = 1_800_000_010;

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
      - name: Run tests
        run: cargo test --locked --workspace
"#;

#[derive(Clone)]
struct FakePeerState {
    expected_token: String,
    mode: Arc<Mutex<FakePeerMode>>,
    received: Arc<Mutex<Vec<TrustedPublisherHttpRequest>>>,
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

async fn fake_peer_publish(
    AxumState(peer): AxumState<FakePeerState>,
    headers: HeaderMap,
    Json(req): Json<TrustedPublisherHttpRequest>,
) -> (StatusCode, Json<Value>) {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if auth != format!("Bearer {}", peer.expected_token) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"code": "permission_denied", "error": "invalid bearer token"})),
        );
    }

    if !is_valid_proposal_id(&req.proposal_id)
        || req.candidate_ref
            != format!(
                "refs/order-up/private/workflow-proposals/{}",
                req.proposal_id
            )
        || req.approval_event.verify_signature().is_err()
        || !req.draft_only
        || req.merge_mode != MERGE_MODE
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"code": "permission_denied", "error": "invalid request contract"})),
        );
    }
    let Ok(patch_bytes) = hex::decode(&req.patch_hex) else {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"code": "policy_denied", "error": "invalid patch hex"})),
        );
    };
    if sha256_hex(&patch_bytes) != req.patch_sha256 {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"code": "policy_denied", "error": "patch digest mismatch"})),
        );
    }

    peer.received.lock().unwrap().push(req);
    let mode = peer.mode.lock().unwrap().clone();
    match mode {
        FakePeerMode::Succeed {
            head,
            pr_url,
            delay_ms,
        } => {
            if delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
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
                "error": "GitHub draft PR response timed out after branch push",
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
                "pushed_head": null,
            })),
        ),
    }
}

async fn spawn_fake_publisher_peer(mode: FakePeerMode) -> (String, FakePeerState) {
    let state = FakePeerState {
        expected_token: PUBLISHER_TOKEN.to_owned(),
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

struct FakeRemoteBase(Arc<Mutex<String>>);

#[async_trait]
impl RemoteBaseChecker for FakeRemoteBase {
    async fn current_remote_base(
        &self,
        _repository: &str,
        _base_ref: &str,
    ) -> Result<String, String> {
        Ok(self.0.lock().unwrap().clone())
    }
}

struct FakeArtifactSource(Arc<Mutex<HashMap<String, Vec<u8>>>>);

#[async_trait]
impl PrivateCandidateArtifactSource for FakeArtifactSource {
    async fn fetch_private_patch(
        &self,
        _assignment: &WorkflowProposalAssignment,
        artifact_ref: &str,
    ) -> Result<Vec<u8>, String> {
        self.0
            .lock()
            .unwrap()
            .get(artifact_ref)
            .cloned()
            .ok_or_else(|| "artifact not found".to_owned())
    }
}

struct FakeForgeEvidence(Arc<Mutex<Option<ObservedForgeDraftEvidence>>>);

#[async_trait]
impl ReadOnlyForgeEvidence for FakeForgeEvidence {
    async fn observe_draft_pr(
        &self,
        _repository: &str,
        _branch: &str,
        _expected_pr_url: Option<&str>,
    ) -> Result<Option<ObservedForgeDraftEvidence>, String> {
        Ok(self.0.lock().unwrap().clone())
    }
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

struct TestHarness {
    _tmp: TempDir,
    state: AppState,
    db: OrderUpWriteDb,
    controller: Arc<Controller>,
    run_id: String,
    base: String,
    tree: String,
    patch: Vec<u8>,
    remote_base: Arc<Mutex<String>>,
    forge_evidence: Arc<Mutex<Option<ObservedForgeDraftEvidence>>>,
    cancel: CancellationToken,
}

async fn setup_server(publisher_url: Option<String>, enable_proposals: bool) -> TestHarness {
    let tmp = TempDir::new().unwrap();
    let repo_dir = tmp.path().join("repo");
    let (base, tree, patch) = init_repo_and_stage_workflow(&repo_dir);

    let token_path = tmp.path().join("publisher.token");
    std::fs::write(&token_path, format!("{PUBLISHER_TOKEN}\n")).unwrap();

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
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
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
        "workflow_proposals": {
            "enabled": enable_proposals,
            "developer": "tee8z",
            "enrolled_owner_pubkey": owner_pk,
            "publisher_url": publisher_url,
            "publisher_token_file": if publisher_url.is_some() { Some(token_path) } else { None },
        }
    }))
    .unwrap();
    let mut deps =
        support::build_hermetic_controller_deps(cfg, Arc::new(write_db.clone()), tmp.path());
    deps.runner = Arc::new(order_up_adapters::command::TokioCommandRunner);

    let remote_base = Arc::new(Mutex::new(base.clone()));
    let forge_evidence = Arc::new(Mutex::new(None));
    let mut artifacts = HashMap::new();
    artifacts.insert("artifact://job-1/patch".to_owned(), patch.clone());
    let artifact_source = Arc::new(FakeArtifactSource(Arc::new(Mutex::new(artifacts))));

    let controller = Arc::new(Controller::new(deps).with_workflow_proposal_hooks(
        Some(artifact_source),
        Some(Arc::new(FakeRemoteBase(Arc::clone(&remote_base)))),
        Some(Arc::new(FakeForgeEvidence(Arc::clone(&forge_evidence)))),
    ));

    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    controller
        .register_workflow_proposal_assignment(WorkflowProposalAssignment {
            run_id: run_id.clone(),
            attempt: "1".into(),
            target_id: "order-up".into(),
            kitchen_id: "kitchen-1".into(),
            session_id: "session-1".into(),
            agent_pubkey: agent_pk,
            channel_id: Uuid::from_bytes([0x33; 16]),
            thread_root: "44".repeat(32),
            repository: "tee8z/order-up".into(),
            base_ref: "main".into(),
            base: base.clone(),
            branch: "order-up/pa-6dc176ae-6dc176ae".into(),
            allowed_paths: vec![".github/workflows/ci.yml".into()],
            expires_at: (FIXED_NOW_UNIX as u64) + 1800,
            active: true,
        })
        .await
        .unwrap();

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(FIXED_NOW_UNIX as f64),
        allowed_hosts: vec!["127.0.0.1".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });

    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: Some(Arc::clone(&controller)),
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
        fixed_now: Some(OffsetDateTime::from_unix_timestamp(FIXED_NOW_UNIX).unwrap()),
        metrics,
    });

    TestHarness {
        _tmp: tmp,
        state,
        db: write_db,
        controller,
        run_id,
        base,
        tree,
        patch,
        remote_base,
        forge_evidence,
        cancel,
    }
}

async fn send(
    state: &AppState,
    method: Method,
    uri: &str,
    body: Option<Value>,
    authenticated: bool,
) -> (StatusCode, Value) {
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
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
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
            project: "OU".into(),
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
async fn exact_wire_payload_artifact_intake_and_competing_handoffs() {
    let published_head = "e".repeat(40);
    let pr_url = "https://github.com/tee8z/order-up/pull/555";
    let (peer_url, peer_state) = spawn_fake_publisher_peer(FakePeerMode::Succeed {
        head: published_head.clone(),
        pr_url: pr_url.to_owned(),
        delay_ms: 80,
    })
    .await;

    let h = setup_server(Some(peer_url), true).await;
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x33; 16]);
    let thread_root = "44".repeat(32);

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
            "artifact_ref": "artifact://job-1/patch",
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Valid private artifact intake bound to trusted assignment.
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
            "artifact_ref": "artifact://job-1/patch",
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
    assert_eq!(
        wire.expected_launch.max_expires,
        (FIXED_NOW_UNIX as u64) + 1800
    );
    assert_eq!(wire.approval_event.id, ev.id);
    assert!(wire.draft_only);
    assert_eq!(wire.merge_mode, MERGE_MODE);

    h.cancel.cancel();
}

#[tokio::test]
async fn drift_restart_typed_peer_errors_and_independent_forge_reconciliation() {
    let pushed_head = "c".repeat(40);
    let (peer_url, peer_state) = spawn_fake_publisher_peer(FakePeerMode::Ambiguous {
        pushed_head: pushed_head.clone(),
    })
    .await;
    let h = setup_server(Some(peer_url), true).await;
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x33; 16]);
    let thread_root = "44".repeat(32);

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

    // Remote base drift before handoff fails closed.
    *h.remote_base.lock().unwrap() = "9".repeat(40);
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
    *h.remote_base.lock().unwrap() = h.base.clone();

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

    // Restart/retry handoff after ambiguous outcome must NEVER republish.
    let (status, _) = send(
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
    assert_eq!(peer_state.received.lock().unwrap().len(), 1);

    // Reconciliation without independent forge evidence fails closed (never trusts caller).
    let (status, _) = send(
        &h.state,
        Method::POST,
        &format!(
            "/api/v1/workflow-proposals/{}/reconcile",
            created.proposal_id
        ),
        Some(json!({ "hint_pr_url": "https://github.com/tee8z/order-up/pull/556" })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Independent forge evidence with matching repo, branch, base, signed head, tree, and draft=true reconciles!
    *h.forge_evidence.lock().unwrap() = Some(ObservedForgeDraftEvidence {
        repository: "tee8z/order-up".into(),
        branch: "order-up/pa-6dc176ae-6dc176ae".into(),
        base_ref: "main".into(),
        head_commit: pushed_head.clone(),
        head_signed: true,
        head_tree: h.tree.clone(),
        is_draft: true,
        is_open: true,
        pr_url: "https://github.com/tee8z/order-up/pull/556".into(),
    });
    let (status, rec_json) = send(
        &h.state,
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
    let p2: WorkflowProposalMetadata = serde_json::from_value(p2_json).unwrap();
    let ev2 = make_approval_event(&h, (FIXED_NOW_UNIX as u64) + 1, [0x99; 32]);
    let (status, _) = send(
        &h.state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/approve", p2.proposal_id),
        Some(json!({ "event": ev2 })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, err_json) = send(
        &h.state,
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

    // Revoking assignment prevents further submissions.
    h.db.revoke_workflow_proposal_assignment(h.run_id.clone(), "1".into())
        .await
        .unwrap();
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
            "patch_hex": hex::encode(&h.patch),
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let _ = h.controller;
    h.cancel.cancel();
}
