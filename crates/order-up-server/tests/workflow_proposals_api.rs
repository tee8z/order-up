//! End-to-end authenticated HTTP handler tests for workflow draft proposals
//! against an isolated local fake trusted publisher peer.

mod support;

use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::State as AxumState;
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use http_body_util::BodyExt;
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::workflow_proposals::{
    PublishedWorkflowDraft, TrustedPublisherHttpRequest, WorkflowProposalDetailResponse,
};
use order_up_controller::{Controller, ControllerConfig};
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::workflow_proposals::{
    bip340, sha256_hex, sign_v2_event_with_secret, ScopeIds, SignedWorkflowDraftPayloadV2,
    WorkflowProposalMetadata, WorkflowProposalState, MERGE_MODE, PURPOSE_V2, VERSION_V2,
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
    Succeed { head: String, pr_url: String },
    Ambiguous { pushed_head: String },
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
            Json(json!({"code": "unauthorized", "error": "invalid bearer token"})),
        );
    }

    // Independent peer verification: verify original signed Nostr event & patch digest.
    if req.approval_event.verify_signature().is_err() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"code": "invalid_signature", "error": "bad owner signature"})),
        );
    }
    let Ok(patch_bytes) = hex::decode(&req.patch_hex) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"code": "bad_patch", "error": "invalid hex"})),
        );
    };
    if sha256_hex(&patch_bytes) != req.patch_sha256 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"code": "patch_mismatch", "error": "patch digest mismatch"})),
        );
    }
    if !req.draft_only || req.merge_mode != MERGE_MODE {
        return (
            StatusCode::FORBIDDEN,
            Json(
                json!({"code": "draft_only_required", "error": "must be draft_only + human_manual"}),
            ),
        );
    }

    peer.received.lock().unwrap().push(req);
    let mode = peer.mode.lock().unwrap().clone();
    match mode {
        FakePeerMode::Succeed { head, pr_url } => (
            StatusCode::OK,
            Json(json!({
                "head_commit": head,
                "pr_url": pr_url,
                "draft_only": true,
                "merge_mode": MERGE_MODE,
            })),
        ),
        FakePeerMode::Ambiguous { pushed_head } => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({
                "code": "ambiguous_outcome",
                "error": "GitHub draft PR response timed out after branch push",
                "pushed_head": pushed_head,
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

async fn setup_server(
    publisher_url: Option<String>,
    enable_proposals: bool,
) -> (
    TempDir,
    AppState,
    String,
    String,
    String,
    Vec<u8>,
    CancellationToken,
) {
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
    let (write_db, writer) = OrderUpWriteDb::open(&db_path, 16, Some(metrics.clone()))
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    tokio::spawn({
        let cancel = cancel.clone();
        async move { writer.run(cancel).await }
    });

    // Insert an authoritative run with pinned base commit.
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
    let controller = Arc::new(Controller::new(deps));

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
        writer: Some(write_db),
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
        fixed_now: Some(OffsetDateTime::from_unix_timestamp(FIXED_NOW_UNIX).unwrap()),
        metrics,
    });

    (tmp, state, run_id, base, tree, patch, cancel)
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

#[tokio::test]
async fn real_handlers_and_http_publisher_client_end_to_end_against_fake_peer() {
    let published_head = "e".repeat(40);
    let pr_url = "https://github.com/tee8z/order-up/pull/555";
    let (peer_url, peer_state) = spawn_fake_publisher_peer(FakePeerMode::Succeed {
        head: published_head.clone(),
        pr_url: pr_url.to_owned(),
    })
    .await;

    let (_tmp, state, run_id, base, tree, patch, cancel) = setup_server(Some(peer_url), true).await;
    let owner_pk = hex::encode(bip340::xonly_pubkey_from_secret(&OWNER_SECRET).unwrap());
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x33; 16]);
    let thread_root = "44".repeat(32);

    let submit_body = json!({
        "run_id": run_id,
        "kitchen_id": "kitchen-1",
        "session_id": "session-1",
        "agent_pubkey": agent_pk,
        "channel_id": channel_id,
        "thread_root": thread_root,
        "paths": [".github/workflows/ci.yml"],
        "candidate_tree": tree,
        "patch_hex": hex::encode(&patch),
        "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
    });

    // Unauthenticated POST rejected by write_security_guard.
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(submit_body.clone()),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Worker cannot supply extra authority fields (`deny_unknown_fields`).
    let mut spoofed = submit_body.clone();
    spoofed["owner"] = json!(owner_pk);
    let (status, _) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(spoofed),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // Authenticated proposal submission binds authoritative run/target/base/branch and verifies.
    let (status, created_json) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(submit_body),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body={created_json}");
    let created: WorkflowProposalMetadata = serde_json::from_value(created_json).unwrap();
    assert_eq!(created.state, WorkflowProposalState::Verified);
    assert_eq!(created.repository, "tee8z/order-up");
    assert_eq!(created.base, base);
    assert_eq!(created.branch, "order-up/pa-6dc176ae-6dc176ae");

    // Observer GET returns ONLY sanitized metadata + audit (ZERO patch bytes or raw approval).
    let (status, detail_json) = send(
        &state,
        Method::GET,
        &format!("/api/v1/workflow-proposals/{}", created.proposal_id),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let detail_raw = detail_json.to_string();
    assert!(!detail_raw.contains("retained_patch"));
    assert!(!detail_raw.contains("patch_hex"));
    assert!(!detail_raw.contains("approved_event_json"));
    let detail: WorkflowProposalDetailResponse = serde_json::from_value(detail_json).unwrap();
    assert_eq!(detail.proposal.proposal_id, created.proposal_id);
    assert_eq!(detail.audit.len(), 2);

    // Owner signs v2 kind 24212 event post-proposal and submits via /approve.
    let payload = SignedWorkflowDraftPayloadV2 {
        version: VERSION_V2,
        purpose: PURPOSE_V2.into(),
        developer: "tee8z".into(),
        owner: owner_pk,
        agent: agent_pk,
        channel_id,
        thread_root,
        scope: ScopeIds {
            kitchen: "kitchen-1".into(),
            run: run_id.clone(),
            session: "session-1".into(),
            attempt: "1".into(),
            project: "OU".into(),
        },
        repository: "tee8z/order-up".into(),
        base_ref: "main".into(),
        base: base.clone(),
        paths: vec![".github/workflows/ci.yml".into()],
        candidate_tree: tree.clone(),
        patch_sha256: sha256_hex(&patch),
        branch: "order-up/pa-6dc176ae-6dc176ae".into(),
        expires: (FIXED_NOW_UNIX as u64) + 1800,
        draft_only: true,
        merge_mode: MERGE_MODE.into(),
    };
    let approval_event =
        sign_v2_event_with_secret(&OWNER_SECRET, &payload, FIXED_NOW_UNIX as u64, &[0x77; 32])
            .unwrap();

    let (status, approved_json) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/approve", created.proposal_id),
        Some(json!({ "event": approval_event })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={approved_json}");
    let approved: WorkflowProposalMetadata = serde_json::from_value(approved_json).unwrap();
    assert_eq!(approved.state, WorkflowProposalState::Approved);

    // Replay of the exact same approval event is refused durably.
    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/approve", created.proposal_id),
        Some(json!({ "event": approval_event })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Handoff dispatches original signed event + private patch to the separate authenticated peer.
    let (status, pub_json) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/handoff", created.proposal_id),
        Some(json!({
            "commit_message": "ci: add workflow check",
            "pr_title": "ci: add workflow check",
            "pr_body": "Draft only",
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body={pub_json}");
    let published: PublishedWorkflowDraft = serde_json::from_value(pub_json).unwrap();
    assert_eq!(published.head_commit, published_head);
    assert_eq!(published.pr_url, pr_url);
    assert!(published.draft_only);
    assert_eq!(published.merge_mode, MERGE_MODE);

    // Verify the fake peer received the original signed event and exact patch bytes.
    let peer_reqs = peer_state.received.lock().unwrap();
    assert_eq!(peer_reqs.len(), 1);
    assert_eq!(peer_reqs[0].approval_event.id, approval_event.id);
    assert_eq!(peer_reqs[0].patch_hex, hex::encode(&patch));
    assert!(peer_reqs[0].draft_only);

    cancel.cancel();
}

#[tokio::test]
async fn ambiguous_peer_outcome_recovers_via_reconcile_and_missing_peer_fails_closed() {
    let pushed_head = "c".repeat(40);
    let (peer_url, _) = spawn_fake_publisher_peer(FakePeerMode::Ambiguous {
        pushed_head: pushed_head.clone(),
    })
    .await;
    let (_tmp, state, run_id, base, tree, patch, cancel) = setup_server(Some(peer_url), true).await;
    let owner_pk = hex::encode(bip340::xonly_pubkey_from_secret(&OWNER_SECRET).unwrap());
    let agent_pk = hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap());
    let channel_id = Uuid::from_bytes([0x33; 16]);
    let thread_root = "44".repeat(32);

    let (status, created_json) = send(
        &state,
        Method::POST,
        "/api/v1/workflow-proposals",
        Some(json!({
            "run_id": run_id,
            "kitchen_id": "kitchen-1",
            "session_id": "session-1",
            "agent_pubkey": agent_pk,
            "channel_id": channel_id,
            "thread_root": thread_root,
            "paths": [".github/workflows/ci.yml"],
            "candidate_tree": tree,
            "patch_hex": hex::encode(&patch),
            "expires_at": (FIXED_NOW_UNIX as u64) + 1800,
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let created: WorkflowProposalMetadata = serde_json::from_value(created_json).unwrap();

    let payload = SignedWorkflowDraftPayloadV2 {
        version: VERSION_V2,
        purpose: PURPOSE_V2.into(),
        developer: "tee8z".into(),
        owner: owner_pk,
        agent: agent_pk,
        channel_id,
        thread_root,
        scope: ScopeIds {
            kitchen: "kitchen-1".into(),
            run: run_id,
            session: "session-1".into(),
            attempt: "1".into(),
            project: "OU".into(),
        },
        repository: "tee8z/order-up".into(),
        base_ref: "main".into(),
        base,
        paths: vec![".github/workflows/ci.yml".into()],
        candidate_tree: tree,
        patch_sha256: sha256_hex(&patch),
        branch: "order-up/pa-6dc176ae-6dc176ae".into(),
        expires: (FIXED_NOW_UNIX as u64) + 1800,
        draft_only: true,
        merge_mode: MERGE_MODE.into(),
    };
    let ev = sign_v2_event_with_secret(&OWNER_SECRET, &payload, FIXED_NOW_UNIX as u64, &[0x88; 32])
        .unwrap();

    let (status, _) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/approve", created.proposal_id),
        Some(json!({ "event": ev })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Peer returns 504 ambiguous outcome -> 504 + `publish_uncertain` state.
    let (status, err_json) = send(
        &state,
        Method::POST,
        &format!("/api/v1/workflow-proposals/{}/handoff", created.proposal_id),
        Some(json!({
            "commit_message": "ci: add workflow check",
            "pr_title": "ci: add workflow check",
            "pr_body": "Draft only",
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(err_json["code"], "publish_uncertain");
    assert_eq!(err_json["pushed_head"], pushed_head);

    // Reconcile recovers cleanly without re-pushing or replaying.
    let (status, rec_json) = send(
        &state,
        Method::POST,
        &format!(
            "/api/v1/workflow-proposals/{}/reconcile",
            created.proposal_id
        ),
        Some(json!({
            "observed_head": pushed_head,
            "observed_pr_url": "https://github.com/tee8z/order-up/pull/556",
        })),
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
    cancel.cancel();

    // Missing remote publisher endpoint fails closed with no fallback to worker launcher.
    let (_tmp2, state_no_peer, _, _, _, _, cancel2) = setup_server(None, true).await;
    let (status, body) = send(
        &state_no_peer,
        Method::POST,
        "/api/v1/workflow-proposals/wfp-missing/handoff",
        Some(json!({
            "commit_message": "ci: test",
            "pr_title": "ci: test",
            "pr_body": "body",
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["code"], "permission_denied");
    cancel2.cancel();
}
