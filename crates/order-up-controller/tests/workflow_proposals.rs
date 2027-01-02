//! Isolated offline end-to-end tests for controller-side owner-authorized
//! workflow draft proposals.

use std::path::Path;
use std::process::Command;
use std::sync::Mutex;

use async_trait::async_trait;
use order_up_adapters::command::TokioCommandRunner;
use order_up_core::config::{MergePolicy, TargetProfile, TargetWorkflowProposalsConfig};
use order_up_core::model::RunRow;
use order_up_core::workflow_proposals::{
    bip340, expected_branch_for_run, sha256_hex, sign_v2_event_with_secret, verify_v2_event,
    ExpectedWorkflowDraftV2, NostrWorkflowDraftEvent, ScopeIds, SignedWorkflowDraftPayloadV2,
    WorkflowProposalAssignment, WorkflowProposalFailureKind, WorkflowProposalState, MERGE_MODE,
    PURPOSE_V2, VERSION_V2,
};
use order_up_db::OrderUpWriteDb;
use order_up_policy::integrity::is_protected_path;
use order_up_policy::workflow_proposals::WorkflowPolicyViolation;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use order_up_controller::workflow_proposals::{
    HttpTrustedWorkflowPublisher, ObservedForgeDraftEvidence, PublishedWorkflowDraft,
    PublisherFailure, ReadOnlyForgeEvidence, RemoteBaseChecker, SignedDraftPublishPermit,
    SignedDraftPublisher, WorkerProposalSubmission, WorkflowProposalControllerConfig,
    WorkflowProposalCoordinator, WorkflowProposalCoordinatorError,
};

struct FixedBaseChecker(String);

#[async_trait]
impl RemoteBaseChecker for FixedBaseChecker {
    async fn current_remote_base(
        &self,
        _repository: &str,
        _base_ref: &str,
    ) -> Result<String, String> {
        Ok(self.0.clone())
    }
}

fn synthetic_run_row(run_id: &str, target_id: &str, base: &str) -> RunRow {
    RunRow {
        id: run_id.to_owned(),
        issue_id: 1,
        identifier: "OU-1".to_owned(),
        title: "Workflow proposal test".to_owned(),
        instructions: String::new(),
        fingerprint: "fp".to_owned(),
        stage: "coding".to_owned(),
        attempt: 1,
        created: "2027-01-01T00:00:00Z".to_owned(),
        updated: "2027-01-01T00:00:00Z".to_owned(),
        head: None,
        tree: None,
        agent_id: None,
        summary: String::new(),
        pr_url: None,
        cancel: 0,
        base: Some(base.to_owned()),
        target_id: target_id.to_owned(),
        profile_hash: "ph".to_owned(),
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: None,
        feedback_parent: None,
        published_head: None,
        published_branch: None,
        order_id: None,
    }
}

const OWNER_SECRET: [u8; 32] = [0x11; 32];
const AGENT_SECRET: [u8; 32] = [0x22; 32];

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
      - name: Test
        run: cargo test --locked --workspace
"#;

const UPDATED_SAFE_WORKFLOW_YAML: &str = r#"name: CI
on:
  pull_request:
    branches:
      - main
  workflow_dispatch:

permissions:
  contents: read

jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
      - name: Test
        run: cargo test --locked --workspace
"#;

struct MockPublisher {
    outcome: Mutex<Option<Result<PublishedWorkflowDraft, PublisherFailure>>>,
    seen_permits: Mutex<Vec<(String, String, bool, String)>>,
}

impl MockPublisher {
    fn succeeding(head: &str, pr_url: &str) -> Self {
        Self {
            outcome: Mutex::new(Some(Ok(PublishedWorkflowDraft {
                head_commit: head.to_owned(),
                pr_url: pr_url.to_owned(),
                draft_only: true,
                merge_mode: MERGE_MODE.to_owned(),
            }))),
            seen_permits: Mutex::new(Vec::new()),
        }
    }

    fn failing(failure: PublisherFailure) -> Self {
        Self {
            outcome: Mutex::new(Some(Err(failure))),
            seen_permits: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl SignedDraftPublisher for MockPublisher {
    async fn publish_signed_draft(
        &self,
        permit: SignedDraftPublishPermit,
    ) -> Result<PublishedWorkflowDraft, PublisherFailure> {
        self.seen_permits.lock().unwrap().push((
            permit.branch().to_owned(),
            permit.candidate_tree().to_owned(),
            permit.draft_only(),
            permit.merge_mode().to_owned(),
        ));
        self.outcome
            .lock()
            .unwrap()
            .take()
            .expect("mock publisher outcome configured")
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
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_test_repo(initial_files: &[(&str, &str)]) -> (TempDir, String) {
    let dir = TempDir::new().unwrap();
    let repo = dir.path();
    git(repo, &["init", "-b", "main"]);
    git(repo, &["config", "commit.gpgsign", "false"]);
    for (rel, content) in initial_files {
        let full = repo.join(rel);
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&full, content).unwrap();
    }
    git(repo, &["add", "."]);
    git(repo, &["commit", "-m", "initial"]);
    let base = git(repo, &["rev-parse", "HEAD"]);
    (dir, base)
}

fn stage_candidate(
    repo: &Path,
    changes: &[(&str, &str)],
    executable_paths: &[&str],
) -> (String, Vec<u8>) {
    for (rel, content) in changes {
        let full = repo.join(rel);
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&full, content).unwrap();
        #[cfg(unix)]
        if executable_paths.contains(rel) {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&full, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    git(repo, &["add", "-A"]);
    let tree = git(repo, &["write-tree"]);
    let patch_out = Command::new("git")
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
        .expect("git diff --cached");
    assert!(patch_out.status.success());
    // Reset worktree so verification proves the retained patch rebuilds the tree from base alone.
    git(repo, &["reset", "--hard", "HEAD"]);
    git(repo, &["clean", "-fd"]);
    (tree, patch_out.stdout)
}

async fn open_test_db() -> (
    TempDir,
    OrderUpWriteDb,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("runs.sqlite3");
    let shutdown = CancellationToken::new();
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None)
        .await
        .expect("open test db");
    let writer_shutdown = shutdown.clone();
    let handle = tokio::spawn(async move {
        let _ = writer.run(writer_shutdown).await;
    });
    (dir, db, shutdown, handle)
}

fn target_profile(enabled: bool, allowed_ci_test_paths: Vec<String>) -> TargetProfile {
    TargetProfile {
        name: "order-up".into(),
        project: "OU".into(),
        repository: "tee8z/order-up".into(),
        branch: "main".into(),
        status_context: None,
        deployment: "local".into(),
        manifest: None,
        signoff: false,
        merge_method: None,
        merge: MergePolicy::default(),
        allow_root_agents_md_edits: false,
        post_review_comment: false,
        auto_open_pr: false,
        policy_review: None,
        required_actions_checks: None,
        areas: Default::default(),
        dreams: Default::default(),
        nightly: Default::default(),
        pr_advance: Default::default(),
        scorers: Default::default(),
        workflow_proposals: TargetWorkflowProposalsConfig {
            enabled,
            max_approval_lifetime_secs: 3600,
            allowed_ci_test_paths,
        },
        post_staging_revert: Default::default(),
        data_tier: Default::default(),
    }
}

fn owner_pubkey_hex() -> String {
    hex::encode(bip340::xonly_pubkey_from_secret(&OWNER_SECRET).unwrap())
}

fn agent_pubkey_hex() -> String {
    hex::encode(bip340::xonly_pubkey_from_secret(&AGENT_SECRET).unwrap())
}

fn sample_scope() -> (String, ScopeIds) {
    let run = "6dc176ae-7aa3-43b0-bcbf-bcd382b55819".to_owned();
    let scope = ScopeIds {
        kitchen: "kitchen-1".into(),
        run: run.clone(),
        session: "session-1".into(),
        attempt: "1".into(),
        project: "order-up".into(),
    };
    (run, scope)
}

fn enabled_config() -> WorkflowProposalControllerConfig {
    WorkflowProposalControllerConfig {
        enabled: true,
        developer: Some("tee8z".into()),
        enrolled_owner_pubkey: Some(owner_pubkey_hex()),
        publisher_url: None,
        publisher_token_file: None,
        private_artifact_dir: None,
        private_review_dir: None,
    }
}

fn build_v2_event(
    signer_sk: &[u8; 32],
    proposal: &order_up_core::workflow_proposals::WorkflowProposalRecord,
    created_at: u64,
    expires: u64,
    aux: [u8; 32],
) -> NostrWorkflowDraftEvent {
    let payload = SignedWorkflowDraftPayloadV2 {
        version: VERSION_V2,
        purpose: PURPOSE_V2.into(),
        developer: proposal.developer.clone(),
        owner: proposal.owner_pubkey.clone(),
        agent: proposal.agent_pubkey.clone(),
        channel_id: proposal.channel_id,
        thread_root: proposal.thread_root.clone(),
        scope: proposal.scope.clone(),
        repository: proposal.repository.clone(),
        base_ref: proposal.base_ref.clone(),
        base: proposal.base.clone(),
        paths: proposal.paths.clone(),
        candidate_tree: proposal.candidate.candidate_tree.clone(),
        patch_sha256: proposal.candidate.patch_sha256.clone(),
        branch: proposal.branch.clone(),
        expires,
        draft_only: true,
        merge_mode: MERGE_MODE.into(),
    };
    sign_v2_event_with_secret(signer_sk, &payload, created_at, &aux).unwrap()
}

#[tokio::test]
async fn positive_mocked_end_to_end_flow_and_existing_workflow_edit() {
    let (_db_dir, db, shutdown, handle) = open_test_db().await;
    let (repo_dir, base) = init_test_repo(&[
        ("README.md", "hello\n"),
        (".github/workflows/existing.yml", SAFE_WORKFLOW_YAML),
    ]);
    let runner = TokioCommandRunner;
    let target = target_profile(true, vec!["tests/ci_smoke.rs".into()]);
    let coordinator = WorkflowProposalCoordinator::new(enabled_config(), db.clone());
    let (run, scope) = sample_scope();
    let now = 1_800_000_000;

    // 1. Add new workflow + allowed CI test path + edit existing workflow (`M` 100644 -> 100644).
    let (candidate_tree, retained_patch) = stage_candidate(
        repo_dir.path(),
        &[
            (".github/workflows/existing.yml", UPDATED_SAFE_WORKFLOW_YAML),
            (".github/workflows/new-ci.yml", SAFE_WORKFLOW_YAML),
            ("tests/ci_smoke.rs", "#[test]\nfn ok() {}\n"),
        ],
        &[],
    );
    let paths = vec![
        ".github/workflows/existing.yml".to_owned(),
        ".github/workflows/new-ci.yml".to_owned(),
        "tests/ci_smoke.rs".to_owned(),
    ];
    let submission = WorkerProposalSubmission {
        target_id: "order-up".into(),
        agent_pubkey: agent_pubkey_hex(),
        channel_id: Uuid::from_bytes([0x33; 16]),
        thread_root: "44".repeat(32),
        scope: scope.clone(),
        repository: "tee8z/order-up".into(),
        base_ref: "main".into(),
        base: base.clone(),
        branch: expected_branch_for_run(&run),
        paths: paths.clone(),
        candidate_tree: candidate_tree.clone(),
        retained_patch: retained_patch.clone(),
        expires_at: now + 1800,
    };

    let proposal = coordinator
        .propose_candidate(&target, submission, now)
        .await
        .expect("propose candidate");
    assert_eq!(proposal.state, WorkflowProposalState::Proposed);
    assert_eq!(proposal.candidate.candidate_tree, candidate_tree);
    assert_eq!(proposal.candidate.patch_sha256, sha256_hex(&retained_patch));

    let verified = coordinator
        .verify_proposal(
            &runner,
            repo_dir.path(),
            &target,
            &proposal.proposal_id,
            now + 5,
        )
        .await
        .expect("verify proposal");
    assert_eq!(verified.workflow_paths().len(), 2);

    let approval_event = build_v2_event(&OWNER_SECRET, &proposal, now + 10, now + 1800, [0x09; 32]);
    let consumed = coordinator
        .verify_and_consume_owner_approval(
            &target,
            &proposal.proposal_id,
            Some(&approval_event),
            now + 15,
        )
        .await
        .expect("consume owner approval");
    assert_eq!(consumed.event_id(), approval_event.id);

    let published_head = "f".repeat(40);
    let pr_url = "https://github.com/tee8z/order-up/pull/999";
    let publisher = MockPublisher::succeeding(&published_head, pr_url);
    let run_row = synthetic_run_row(&run, "order-up", &base);
    coordinator
        .register_assignment(WorkflowProposalAssignment {
            run_id: run.clone(),
            attempt: "1".into(),
            target_id: "order-up".into(),
            kitchen_id: "kitchen-1".into(),
            session_id: "session-1".into(),
            agent_pubkey: agent_pubkey_hex(),
            channel_id: Uuid::from_bytes([0x33; 16]),
            thread_root: "44".repeat(32),
            project: "order-up".into(),
            repository: "tee8z/order-up".into(),
            base_ref: "main".into(),
            base: base.clone(),
            branch: expected_branch_for_run(&run),
            allowed_paths: paths.clone(),
            expires_at: now + 1800,
            active: true,
        })
        .await
        .expect("register assignment");
    let base_checker = FixedBaseChecker(base.clone());
    let published = coordinator
        .handoff_approved_proposal(
            &runner,
            repo_dir.path(),
            &publisher,
            &base_checker,
            &run_row,
            &target,
            &proposal.proposal_id,
            "ci: update workflow".into(),
            "ci: update workflow".into(),
            "Draft only".into(),
            now + 20,
        )
        .await
        .expect("publish signed draft");
    assert_eq!(published.head_commit, published_head);
    assert!(published.draft_only);
    assert_eq!(published.merge_mode, MERGE_MODE);

    // Observer verifies final sanitized metadata (NO patch bytes) and audit trail.
    let observer = coordinator.observer();
    let stored = observer
        .get_proposal(&proposal.proposal_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, WorkflowProposalState::Published);
    assert_eq!(stored.published_pr_url.as_deref(), Some(pr_url));
    // Restricted bundle retains the private patch for verifier/publisher recovery.
    let restricted = coordinator
        .load_restricted_bundle_for_verifier_or_publisher(&proposal.proposal_id)
        .await
        .unwrap();
    assert_eq!(restricted.retained_patch, retained_patch);
    assert!(observer
        .is_workflow_proposal_pr_or_run(Some(&run), None)
        .await
        .unwrap());
    assert!(observer
        .is_workflow_proposal_pr_or_run(None, Some(pr_url))
        .await
        .unwrap());

    let audit = observer.list_audit(&proposal.proposal_id).await.unwrap();
    let kinds: Vec<&str> = audit.iter().map(|e| e.event_kind.as_str()).collect();
    assert_eq!(
        kinds,
        vec![
            "proposal_created",
            "candidate_verified",
            "approval_consumed",
            "publish_claimed",
            "draft_published"
        ]
    );

    shutdown.cancel();
    let _ = handle.await;
}

#[test]
fn golden_v2_json_fixture_verifies_cryptographically_and_rejects_mutations() {
    let raw = include_str!("../../../docs/fixtures/workflow-draft-v2.golden.json");
    let event = NostrWorkflowDraftEvent::from_json_strict(raw)
        .expect("golden v2 fixture must parse strictly");
    let scope = ScopeIds {
        kitchen: "kitchen-1".into(),
        run: "6dc176ae-7aa3-43b0-bcbf-bcd382b55819".into(),
        session: "session-1".into(),
        attempt: "1".into(),
        project: "order-up".into(),
    };
    let paths = vec![
        ".github/workflows/ci.yml".to_owned(),
        "tests/ci_smoke.rs".to_owned(),
    ];
    let expected = ExpectedWorkflowDraftV2 {
        developer: "tee8z",
        owner_pubkey: &owner_pubkey_hex(),
        agent_pubkey: &agent_pubkey_hex(),
        channel_id: Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap(),
        thread_root: &"44".repeat(32),
        scope: &scope,
        repository: "tee8z/order-up",
        base_ref: "main",
        base: &"a".repeat(40),
        branch: "order-up/pa-6dc176ae-6dc176ae",
        paths: &paths,
        candidate_tree: &"b".repeat(40),
        patch_sha256: &"c".repeat(64),
        proposal_created_at: 1_800_000_000,
        max_expires: Some(1_800_001_800),
        now: 1_800_000_020,
    };
    let verified = verify_v2_event(&event, &expected).expect("golden v2 fixture must verify");
    assert_eq!(verified.event_id(), event.id);

    // Duplicate key rejected by strict parser.
    let dup = raw.replacen("\"kind\": 24212,", "\"kind\": 24212, \"kind\": 24212,", 1);
    assert!(NostrWorkflowDraftEvent::from_json_strict(&dup).is_err());
}

#[tokio::test]
async fn rejects_stale_expired_pre_proposal_absent_worker_signed_and_replayed_approval() {
    let (_db_dir, db, shutdown, handle) = open_test_db().await;
    let (repo_dir, base) = init_test_repo(&[("README.md", "hi\n")]);
    let target = target_profile(true, vec![]);
    let coordinator = WorkflowProposalCoordinator::new(enabled_config(), db.clone());
    let (run, scope) = sample_scope();
    let now = 1_800_000_000;

    let (candidate_tree, retained_patch) = stage_candidate(
        repo_dir.path(),
        &[(".github/workflows/ci.yml", SAFE_WORKFLOW_YAML)],
        &[],
    );
    let proposal = coordinator
        .propose_candidate(
            &target,
            WorkerProposalSubmission {
                target_id: "order-up".into(),
                agent_pubkey: agent_pubkey_hex(),
                channel_id: Uuid::from_bytes([0x33; 16]),
                thread_root: "44".repeat(32),
                scope,
                repository: "tee8z/order-up".into(),
                base_ref: "main".into(),
                base,
                branch: expected_branch_for_run(&run),
                paths: vec![".github/workflows/ci.yml".into()],
                candidate_tree,
                retained_patch,
                expires_at: now + 1800,
            },
            now,
        )
        .await
        .unwrap();

    // Absent approval
    let err = coordinator
        .verify_and_consume_owner_approval(&target, &proposal.proposal_id, None, now + 10)
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    // Pre-proposal approval
    let early = build_v2_event(&OWNER_SECRET, &proposal, now - 1, now + 1800, [0x10; 32]);
    let err = coordinator
        .verify_and_consume_owner_approval(&target, &proposal.proposal_id, Some(&early), now + 10)
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    // Stale (future-skewed > 60s)
    let stale = build_v2_event(&OWNER_SECRET, &proposal, now + 100, now + 1800, [0x11; 32]);
    let err = coordinator
        .verify_and_consume_owner_approval(&target, &proposal.proposal_id, Some(&stale), now + 10)
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    // Expired
    let expired = build_v2_event(&OWNER_SECRET, &proposal, now + 5, now + 10, [0x12; 32]);
    let err = coordinator
        .verify_and_consume_owner_approval(&target, &proposal.proposal_id, Some(&expired), now + 10)
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    // Worker self-approval
    let worker_ev = build_v2_event(&AGENT_SECRET, &proposal, now + 5, now + 1800, [0x13; 32]);
    let err = coordinator
        .verify_and_consume_owner_approval(
            &target,
            &proposal.proposal_id,
            Some(&worker_ev),
            now + 10,
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    // First valid approval consumes durably; second attempt is rejected as replay.
    let valid = build_v2_event(&OWNER_SECRET, &proposal, now + 5, now + 1800, [0x14; 32]);
    let _consumed = coordinator
        .verify_and_consume_owner_approval(&target, &proposal.proposal_id, Some(&valid), now + 10)
        .await
        .expect("first consumption succeeds");
    let replay_err = coordinator
        .verify_and_consume_owner_approval(&target, &proposal.proposal_id, Some(&valid), now + 12)
        .await
        .unwrap_err();
    assert_eq!(
        replay_err.failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );
    assert!(replay_err.to_string().contains("already consumed"));

    shutdown.cancel();
    let _ = handle.await;
}

#[tokio::test]
async fn rejects_changed_content_base_destination_mixed_paths_and_privileged_workflows() {
    let (_db_dir, db, shutdown, handle) = open_test_db().await;
    let (repo_dir, base) = init_test_repo(&[("README.md", "hi\n")]);
    let runner = TokioCommandRunner;
    let target = target_profile(true, vec![]);
    let coordinator = WorkflowProposalCoordinator::new(enabled_config(), db.clone());
    let (run, scope) = sample_scope();
    let now = 1_800_000_000;

    // Mixed paths: workflow + unauthorized src/lib.rs
    let (mixed_tree, mixed_patch) = stage_candidate(
        repo_dir.path(),
        &[
            (".github/workflows/ci.yml", SAFE_WORKFLOW_YAML),
            ("src/lib.rs", "pub fn nope() {}\n"),
        ],
        &[],
    );
    let mixed_prop = coordinator
        .propose_candidate(
            &target,
            WorkerProposalSubmission {
                target_id: "order-up".into(),
                agent_pubkey: agent_pubkey_hex(),
                channel_id: Uuid::from_bytes([0x33; 16]),
                thread_root: "44".repeat(32),
                scope: scope.clone(),
                repository: "tee8z/order-up".into(),
                base_ref: "main".into(),
                base: base.clone(),
                branch: expected_branch_for_run(&run),
                paths: vec![".github/workflows/ci.yml".into()],
                candidate_tree: mixed_tree,
                retained_patch: mixed_patch,
                expires_at: now + 1800,
            },
            now,
        )
        .await
        .unwrap();
    let err = coordinator
        .verify_proposal(
            &runner,
            repo_dir.path(),
            &target,
            &mixed_prop.proposal_id,
            now + 5,
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Policy)
    );

    // Executable workflow (100755) rejected
    let (exec_tree, exec_patch) = stage_candidate(
        repo_dir.path(),
        &[(".github/workflows/exec.yml", SAFE_WORKFLOW_YAML)],
        &[".github/workflows/exec.yml"],
    );
    let exec_prop = coordinator
        .propose_candidate(
            &target,
            WorkerProposalSubmission {
                target_id: "order-up".into(),
                agent_pubkey: agent_pubkey_hex(),
                channel_id: Uuid::from_bytes([0x33; 16]),
                thread_root: "44".repeat(32),
                scope: scope.clone(),
                repository: "tee8z/order-up".into(),
                base_ref: "main".into(),
                base: base.clone(),
                branch: expected_branch_for_run(&run),
                paths: vec![".github/workflows/exec.yml".into()],
                candidate_tree: exec_tree,
                retained_patch: exec_patch,
                expires_at: now + 1800,
            },
            now,
        )
        .await
        .unwrap();
    let err = coordinator
        .verify_proposal(
            &runner,
            repo_dir.path(),
            &target,
            &exec_prop.proposal_id,
            now + 5,
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Policy)
    );

    // Privileged workflow (pull_request_target + id-token: write + self-hosted + unpinned)
    let bad_wf = r#"name: Bad
on:
  pull_request_target:
permissions:
  contents: write
  id-token: write
jobs:
  pwn:
    runs-on: self-hosted
    environment: prod
    steps:
      - uses: actions/checkout@v4
      - run: echo ${{ secrets.TOKEN }}
"#;
    let (bad_tree, bad_patch) = stage_candidate(
        repo_dir.path(),
        &[(".github/workflows/bad.yml", bad_wf)],
        &[],
    );
    let bad_prop = coordinator
        .propose_candidate(
            &target,
            WorkerProposalSubmission {
                target_id: "order-up".into(),
                agent_pubkey: agent_pubkey_hex(),
                channel_id: Uuid::from_bytes([0x33; 16]),
                thread_root: "44".repeat(32),
                scope: scope.clone(),
                repository: "tee8z/order-up".into(),
                base_ref: "main".into(),
                base: base.clone(),
                branch: expected_branch_for_run(&run),
                paths: vec![".github/workflows/bad.yml".into()],
                candidate_tree: bad_tree,
                retained_patch: bad_patch.clone(),
                expires_at: now + 1800,
            },
            now,
        )
        .await
        .unwrap();
    let err = coordinator
        .verify_proposal(
            &runner,
            repo_dir.path(),
            &target,
            &bad_prop.proposal_id,
            now + 5,
        )
        .await
        .unwrap_err();
    match err {
        WorkflowProposalCoordinatorError::Policy { violations, .. } => {
            assert!(violations
                .iter()
                .any(|v| matches!(v, WorkflowPolicyViolation::UnsafeTrigger { .. })));
            assert!(violations
                .iter()
                .any(|v| matches!(v, WorkflowPolicyViolation::CloudIdentity { .. })));
            assert!(violations
                .iter()
                .any(|v| matches!(v, WorkflowPolicyViolation::UnsafeRunner { .. })));
            assert!(violations
                .iter()
                .any(|v| matches!(v, WorkflowPolicyViolation::DeploymentEnvironment { .. })));
            assert!(violations.iter().any(|v| matches!(
                v,
                WorkflowPolicyViolation::UnpinnedOrPrivilegedAction { .. }
            )));
        }
        other => panic!("expected Policy error, got {other:?}"),
    }
    // Candidate remains recoverable via restricted bundle after policy failure, while observer sees metadata only.
    let stored = coordinator
        .observer()
        .get_proposal(&bad_prop.proposal_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.last_failure_kind,
        Some(WorkflowProposalFailureKind::Policy)
    );
    let restricted = coordinator
        .load_restricted_bundle_for_verifier_or_publisher(&bad_prop.proposal_id)
        .await
        .unwrap();
    assert_eq!(restricted.retained_patch, bad_patch);

    // Changed base / destination / content drift rejected at approval gate.
    let mut drifted = bad_prop.clone();
    drifted.base = "9".repeat(40);
    let base_drift_ev = build_v2_event(&OWNER_SECRET, &drifted, now + 10, now + 1800, [0x21; 32]);
    assert_eq!(
        coordinator
            .verify_and_consume_owner_approval(
                &target,
                &bad_prop.proposal_id,
                Some(&base_drift_ev),
                now + 12,
            )
            .await
            .unwrap_err()
            .failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    let mut repo_drift = bad_prop.clone();
    repo_drift.repository = "evil/other".into();
    let dest_drift_ev =
        build_v2_event(&OWNER_SECRET, &repo_drift, now + 10, now + 1800, [0x22; 32]);
    assert_eq!(
        coordinator
            .verify_and_consume_owner_approval(
                &target,
                &bad_prop.proposal_id,
                Some(&dest_drift_ev),
                now + 12,
            )
            .await
            .unwrap_err()
            .failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    let mut content_drift = bad_prop.clone();
    content_drift.candidate.patch_sha256 = "e".repeat(64);
    let content_drift_ev = build_v2_event(
        &OWNER_SECRET,
        &content_drift,
        now + 10,
        now + 1800,
        [0x23; 32],
    );
    assert_eq!(
        coordinator
            .verify_and_consume_owner_approval(
                &target,
                &bad_prop.proposal_id,
                Some(&content_drift_ev),
                now + 12,
            )
            .await
            .unwrap_err()
            .failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    shutdown.cancel();
    let _ = handle.await;
}

#[tokio::test]
async fn enforces_default_off_ordinary_restrictions_and_typed_publisher_failure_recoverability() {
    // Ordinary protected-path restriction remains intact.
    assert!(is_protected_path(".github/workflows/ci.yml"));
    assert!(is_protected_path(".github/CODEOWNERS"));

    let (_db_dir, db, shutdown, handle) = open_test_db().await;
    let (repo_dir, base) = init_test_repo(&[("README.md", "hi\n")]);
    let runner = TokioCommandRunner;
    let (run, scope) = sample_scope();
    let now = 1_800_000_000;
    let (tree, patch) = stage_candidate(
        repo_dir.path(),
        &[(".github/workflows/ci.yml", SAFE_WORKFLOW_YAML)],
        &[],
    );

    // Default-off controller refuses.
    let disabled_coord =
        WorkflowProposalCoordinator::new(WorkflowProposalControllerConfig::default(), db.clone());
    let enabled_target = target_profile(true, vec![]);
    let err = disabled_coord
        .propose_candidate(
            &enabled_target,
            WorkerProposalSubmission {
                target_id: "order-up".into(),
                agent_pubkey: agent_pubkey_hex(),
                channel_id: Uuid::from_bytes([0x33; 16]),
                thread_root: "44".repeat(32),
                scope: scope.clone(),
                repository: "tee8z/order-up".into(),
                base_ref: "main".into(),
                base: base.clone(),
                branch: expected_branch_for_run(&run),
                paths: vec![".github/workflows/ci.yml".into()],
                candidate_tree: tree.clone(),
                retained_patch: patch.clone(),
                expires_at: now + 1800,
            },
            now,
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    // Default-off target refuses even when controller is enabled.
    let coord = WorkflowProposalCoordinator::new(enabled_config(), db.clone());
    let disabled_target = target_profile(false, vec![]);
    let err = coord
        .propose_candidate(
            &disabled_target,
            WorkerProposalSubmission {
                target_id: "order-up".into(),
                agent_pubkey: agent_pubkey_hex(),
                channel_id: Uuid::from_bytes([0x33; 16]),
                thread_root: "44".repeat(32),
                scope: scope.clone(),
                repository: "tee8z/order-up".into(),
                base_ref: "main".into(),
                base: base.clone(),
                branch: expected_branch_for_run(&run),
                paths: vec![".github/workflows/ci.yml".into()],
                candidate_tree: tree.clone(),
                retained_patch: patch.clone(),
                expires_at: now + 1800,
            },
            now,
        )
        .await
        .unwrap_err();
    assert_eq!(
        err.failure_kind(),
        Some(WorkflowProposalFailureKind::Permission)
    );

    // Typed Sign, Push, and PullRequest (with pushed_head) failures retain candidate recoverability.
    let pushed_sha = "d".repeat(40);
    for (idx, failure, expected_kind, expected_head) in [
        (
            1u8,
            PublisherFailure::Sign {
                detail: "ssh signing key unavailable".into(),
            },
            WorkflowProposalFailureKind::Sign,
            None,
        ),
        (
            2u8,
            PublisherFailure::Push {
                detail: "remote branch already exists".into(),
            },
            WorkflowProposalFailureKind::Push,
            None,
        ),
        (
            3u8,
            PublisherFailure::PullRequest {
                detail: "GitHub draft PR API returned 502".into(),
                pushed_head: Some(pushed_sha.clone()),
            },
            WorkflowProposalFailureKind::PullRequest,
            Some(pushed_sha.as_str()),
        ),
    ] {
        let prop = coord
            .propose_candidate(
                &enabled_target,
                WorkerProposalSubmission {
                    target_id: "order-up".into(),
                    agent_pubkey: agent_pubkey_hex(),
                    channel_id: Uuid::from_bytes([0x33; 16]),
                    thread_root: "44".repeat(32),
                    scope: scope.clone(),
                    repository: "tee8z/order-up".into(),
                    base_ref: "main".into(),
                    base: base.clone(),
                    branch: expected_branch_for_run(&run),
                    paths: vec![".github/workflows/ci.yml".into()],
                    candidate_tree: tree.clone(),
                    retained_patch: patch.clone(),
                    expires_at: now + 1800,
                },
                now,
            )
            .await
            .unwrap();
        let _verified = coord
            .verify_proposal(
                &runner,
                repo_dir.path(),
                &enabled_target,
                &prop.proposal_id,
                now + 2,
            )
            .await
            .unwrap();
        let ev = build_v2_event(
            &OWNER_SECRET,
            &prop,
            now + 5 + u64::from(idx),
            now + 1800,
            [0x40 + idx; 32],
        );
        let _consumed = coord
            .verify_and_consume_owner_approval(
                &enabled_target,
                &prop.proposal_id,
                Some(&ev),
                now + 6 + u64::from(idx),
            )
            .await
            .unwrap();
        let run_row = synthetic_run_row(&run, "order-up", &base);
        coord
            .register_assignment(WorkflowProposalAssignment {
                run_id: run.clone(),
                attempt: "1".into(),
                target_id: "order-up".into(),
                kitchen_id: "kitchen-1".into(),
                session_id: "session-1".into(),
                agent_pubkey: agent_pubkey_hex(),
                channel_id: Uuid::from_bytes([0x33; 16]),
                thread_root: "44".repeat(32),
                project: "order-up".into(),
                repository: "tee8z/order-up".into(),
                base_ref: "main".into(),
                base: base.clone(),
                branch: expected_branch_for_run(&run),
                allowed_paths: vec![".github/workflows/ci.yml".into()],
                expires_at: now + 1800,
                active: true,
            })
            .await
            .unwrap();
        let base_checker = FixedBaseChecker(base.clone());
        let publisher = MockPublisher::failing(failure);
        let pub_err = coord
            .handoff_approved_proposal(
                &runner,
                repo_dir.path(),
                &publisher,
                &base_checker,
                &run_row,
                &enabled_target,
                &prop.proposal_id,
                "ci: test".into(),
                "ci: test".into(),
                "body".into(),
                now + 7 + u64::from(idx),
            )
            .await
            .unwrap_err();
        assert_eq!(pub_err.failure_kind(), Some(expected_kind));

        let stored = coord
            .observer()
            .get_proposal(&prop.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.state, WorkflowProposalState::Failed);
        assert_eq!(stored.last_failure_kind, Some(expected_kind));
        assert_eq!(stored.published_head.as_deref(), expected_head);
        assert_eq!(stored.candidate.candidate_tree, tree);
        let restricted = coord
            .load_restricted_bundle_for_verifier_or_publisher(&prop.proposal_id)
            .await
            .unwrap();
        assert_eq!(restricted.retained_patch, patch);
    }

    // Ambiguous publish outcome enters `PublishUncertain`, keeps approval durably consumed,
    // and recovers cleanly via `reconcile_ambiguous_publication` without replay or re-push.
    let amb_prop = coord
        .propose_candidate(
            &enabled_target,
            WorkerProposalSubmission {
                target_id: "order-up".into(),
                agent_pubkey: agent_pubkey_hex(),
                channel_id: Uuid::from_bytes([0x33; 16]),
                thread_root: "44".repeat(32),
                scope: scope.clone(),
                repository: "tee8z/order-up".into(),
                base_ref: "main".into(),
                base: base.clone(),
                branch: expected_branch_for_run(&run),
                paths: vec![".github/workflows/ci.yml".into()],
                candidate_tree: tree.clone(),
                retained_patch: patch.clone(),
                expires_at: now + 1800,
            },
            now,
        )
        .await
        .unwrap();
    let _verified = coord
        .verify_proposal(
            &runner,
            repo_dir.path(),
            &enabled_target,
            &amb_prop.proposal_id,
            now + 2,
        )
        .await
        .unwrap();
    let amb_ev = build_v2_event(&OWNER_SECRET, &amb_prop, now + 9, now + 1800, [0x55; 32]);
    let _consumed = coord
        .verify_and_consume_owner_approval(
            &enabled_target,
            &amb_prop.proposal_id,
            Some(&amb_ev),
            now + 10,
        )
        .await
        .unwrap();
    let amb_run_row = synthetic_run_row(&run, "order-up", &base);
    let amb_base_checker = FixedBaseChecker(base.clone());
    let amb_publisher = MockPublisher::failing(PublisherFailure::Ambiguous {
        detail: "peer timed out after push".into(),
        pushed_head: Some(pushed_sha.clone()),
    });
    let amb_err = coord
        .handoff_approved_proposal(
            &runner,
            repo_dir.path(),
            &amb_publisher,
            &amb_base_checker,
            &amb_run_row,
            &enabled_target,
            &amb_prop.proposal_id,
            "ci: ambiguous".into(),
            "ci: ambiguous".into(),
            "body".into(),
            now + 11,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        amb_err,
        WorkflowProposalCoordinatorError::Ambiguous { .. }
    ));
    let uncertain = coord
        .observer()
        .get_proposal(&amb_prop.proposal_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(uncertain.state, WorkflowProposalState::PublishUncertain);
    assert_eq!(
        uncertain.published_head.as_deref(),
        Some(pushed_sha.as_str())
    );

    // Replaying the same approval event remains durably blocked.
    assert!(coord
        .verify_and_consume_owner_approval(
            &enabled_target,
            &amb_prop.proposal_id,
            Some(&amb_ev),
            now + 12,
        )
        .await
        .is_err());

    // HTTPS-only enforced by production constructor (rejects both external and loopback http://).
    assert!(HttpTrustedWorkflowPublisher::new(
        "http://example.com".into(),
        std::path::PathBuf::from("/tmp/token")
    )
    .is_err());
    assert!(HttpTrustedWorkflowPublisher::new(
        "http://127.0.0.1:8080".into(),
        std::path::PathBuf::from("/tmp/token")
    )
    .is_err());

    // Independent read-only forge evidence rejects forged/unsigned/wrong-tree/non-draft evidence,
    // and reconciles cleanly when all invariants match.
    struct FakeForge(Option<ObservedForgeDraftEvidence>);
    #[async_trait]
    impl ReadOnlyForgeEvidence for FakeForge {
        async fn observe_draft_pr(
            &self,
            _repository: &str,
            _branch: &str,
            _expected_pr_url: Option<&str>,
        ) -> Result<Option<ObservedForgeDraftEvidence>, String> {
            Ok(self.0.clone())
        }
    }

    // Unsigned commit rejected.
    let bad_forge = FakeForge(Some(ObservedForgeDraftEvidence {
        repository: "tee8z/order-up".into(),
        branch: expected_branch_for_run(&run),
        base_ref: "main".into(),
        head_commit: pushed_sha.clone(),
        head_parents: vec![base.clone()],
        head_signed: false,
        head_tree: tree.clone(),
        is_draft: true,
        is_open: true,
        pr_url: "https://github.com/tee8z/order-up/pull/1001".into(),
    }));
    assert!(coord
        .reconcile_with_forge_evidence(&amb_prop.proposal_id, &bad_forge, None, now + 13)
        .await
        .is_err());

    // Wrong parent (head parent != pinned base) rejected.
    let wrong_parent_forge = FakeForge(Some(ObservedForgeDraftEvidence {
        repository: "tee8z/order-up".into(),
        branch: expected_branch_for_run(&run),
        base_ref: "main".into(),
        head_commit: pushed_sha.clone(),
        head_parents: vec!["9".repeat(40)],
        head_signed: true,
        head_tree: tree.clone(),
        is_draft: true,
        is_open: true,
        pr_url: "https://github.com/tee8z/order-up/pull/1001".into(),
    }));
    assert!(coord
        .reconcile_with_forge_evidence(&amb_prop.proposal_id, &wrong_parent_forge, None, now + 13)
        .await
        .is_err());

    // Wrong tree rejected.
    let wrong_tree_forge = FakeForge(Some(ObservedForgeDraftEvidence {
        repository: "tee8z/order-up".into(),
        branch: expected_branch_for_run(&run),
        base_ref: "main".into(),
        head_commit: pushed_sha.clone(),
        head_parents: vec![base.clone()],
        head_signed: true,
        head_tree: "0".repeat(40),
        is_draft: true,
        is_open: true,
        pr_url: "https://github.com/tee8z/order-up/pull/1001".into(),
    }));
    assert!(coord
        .reconcile_with_forge_evidence(&amb_prop.proposal_id, &wrong_tree_forge, None, now + 14)
        .await
        .is_err());

    // Valid independent forge evidence reconciles cleanly without re-pushing or replaying.
    let good_forge = FakeForge(Some(ObservedForgeDraftEvidence {
        repository: "tee8z/order-up".into(),
        branch: expected_branch_for_run(&run),
        base_ref: "main".into(),
        head_commit: pushed_sha.clone(),
        head_parents: vec![base.clone()],
        head_signed: true,
        head_tree: tree.clone(),
        is_draft: true,
        is_open: true,
        pr_url: "https://github.com/tee8z/order-up/pull/1001".into(),
    }));
    let reconciled = coord
        .reconcile_with_forge_evidence(&amb_prop.proposal_id, &good_forge, None, now + 15)
        .await
        .expect("reconcile ambiguous publish with independent forge evidence");
    assert_eq!(reconciled.state, WorkflowProposalState::Published);
    assert_eq!(
        reconciled.published_pr_url.as_deref(),
        Some("https://github.com/tee8z/order-up/pull/1001")
    );

    shutdown.cancel();
    let _ = handle.await;
}

const EXISTING_OIDC_DEPLOY_WORKFLOW_BASE: &str = r#"name: Deploy Staging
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

const EXISTING_OIDC_DEPLOY_WORKFLOW_EDITED: &str = r#"name: Deploy Staging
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

#[tokio::test]
async fn review_only_oidc_deployment_workflow_is_permanent_and_rejects_tampering_and_invalid_diffs()
{
    use order_up_controller::workflow_proposals::{
        parse_worker_propose_workflow_metadata, AuthoritativeProposalInput,
        ControllerPrivateProposalStoreSource, PrivateArtifactFetchError,
        PrivateCandidateArtifactSource,
    };
    use order_up_core::workflow_proposals::{
        WorkerProposalReviewEntry, WorkerProposalStatus, PUBLICATION_POLICY_DENIED_REASON,
    };

    let (repo_dir, base) = init_test_repo(&[(
        ".github/workflows/deploy.yml",
        EXISTING_OIDC_DEPLOY_WORKFLOW_BASE,
    )]);

    let (oidc_tree, oidc_patch) = stage_candidate(
        repo_dir.path(),
        &[(
            ".github/workflows/deploy.yml",
            EXISTING_OIDC_DEPLOY_WORKFLOW_EDITED,
        )],
        &[],
    );
    let (safe_tree, safe_patch) = stage_candidate(
        repo_dir.path(),
        &[(
            ".github/workflows/deploy.yml",
            "name: Safe\non:\n  workflow_dispatch:\npermissions:\n  contents: read\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683\n      - run: echo safe\n",
        )],
        &[],
    );
    let (malformed_tree, malformed_patch) = stage_candidate(
        repo_dir.path(),
        &[(
            ".github/workflows/deploy.yml",
            "name: Broken\non:\n  workflow_dispatch:\njobs:\n  a: &anc\n    runs-on: ubuntu-latest\n  b: *anc\n",
        )],
        &[],
    );
    let (unscoped_tree, unscoped_patch) = stage_candidate(
        repo_dir.path(),
        &[
            (
                ".github/workflows/deploy.yml",
                EXISTING_OIDC_DEPLOY_WORKFLOW_EDITED,
            ),
            ("README.md", "unscoped tamper\n"),
        ],
        &[],
    );

    let owner_pk = owner_pubkey_hex();
    let agent_pk = agent_pubkey_hex();
    let channel = Uuid::parse_str("77777777-7777-7777-7777-777777777777").unwrap();
    let thread_root = "c".repeat(64);
    let run = Uuid::parse_str("88888888-8888-8888-8888-888888888888")
        .unwrap()
        .to_string();
    let branch = expected_branch_for_run(&run);
    let now = 1_800_000_000u64;

    // 1. Completion JSON contract: accepts valid review_only (including mixed
    //    passing + denied reviews with #311 checked_dimensions), rejects attempt
    //    (private-only), rejects raw findings / unexpected dimensions, preserves legacy proposed.
    let oidc_sha = sha256_hex(&oidc_patch);
    let oidc_gk_id =
        sha256_hex(format!("tee8z/order-up\0{base}\0{oidc_tree}\0{oidc_sha}").as_bytes());
    let checked_dims = serde_json::json!([
        "permissions",
        "triggers",
        "runner",
        "external_actions",
        "reusable_workflows",
        "oidc",
        "environments",
        "pr_push_safety"
    ]);
    let good_proposed_with_dims_reply = format!(
        "```order-up-workflow-proposal\n{}\n```",
        serde_json::json!({
            "status": "proposed",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": true,
                "checked_dimensions": checked_dims,
            }]
        })
    );
    let parsed_proposed = parse_worker_propose_workflow_metadata(&good_proposed_with_dims_reply)
        .expect("proposed completion JSON with bounded checked_dimensions must parse");
    assert_eq!(parsed_proposed.status, WorkerProposalStatus::Proposed);

    // Unexpected checked_dimension must be rejected fail-closed.
    let bad_dim_reply = format!(
        "```order-up-workflow-proposal\n{}\n```",
        serde_json::json!({
            "status": "proposed",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": true,
                "checked_dimensions": ["permissions", "unknown_dimension"],
            }]
        })
    );
    assert!(parse_worker_propose_workflow_metadata(&bad_dim_reply).is_err());

    // Mixed review_only (passing ci.yml with checked_dimensions + denied deploy.yml) must parse.
    let mixed_reply = format!(
        "```order-up-workflow-proposal\n{}\n```",
        serde_json::json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "paths": [".github/workflows/ci.yml", ".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [
                {
                    "path": ".github/workflows/ci.yml",
                    "passed": true,
                    "checked_dimensions": checked_dims,
                },
                {
                    "path": ".github/workflows/deploy.yml",
                    "passed": false,
                    "reason": PUBLICATION_POLICY_DENIED_REASON,
                }
            ]
        })
    );
    let parsed_mixed = parse_worker_propose_workflow_metadata(&mixed_reply)
        .expect("mixed review_only completion JSON with bounded checked_dimensions must parse");
    assert_eq!(parsed_mixed.status, WorkerProposalStatus::ReviewOnly);

    // Denied entry must never carry checked_dimensions.
    let denied_with_dims_reply = format!(
        "```order-up-workflow-proposal\n{}\n```",
        serde_json::json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": false,
                "reason": PUBLICATION_POLICY_DENIED_REASON,
                "checked_dimensions": ["oidc"],
            }]
        })
    );
    assert!(parse_worker_propose_workflow_metadata(&denied_with_dims_reply).is_err());

    let good_review_only_reply = format!(
        "```order-up-workflow-proposal\n{}\n```",
        serde_json::json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": false,
                "reason": PUBLICATION_POLICY_DENIED_REASON,
            }]
        })
    );
    let parsed = parse_worker_propose_workflow_metadata(&good_review_only_reply)
        .expect("valid review_only completion JSON must parse");
    assert_eq!(parsed.status, WorkerProposalStatus::ReviewOnly);

    // Canonical attempt is private-only: must be rejected in worker completion JSON.
    let with_attempt_reply = format!(
        "```order-up-workflow-proposal\n{}\n```",
        serde_json::json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "attempt": "1",
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": false,
                "reason": PUBLICATION_POLICY_DENIED_REASON,
            }]
        })
    );
    assert!(parse_worker_propose_workflow_metadata(&with_attempt_reply).is_err());

    // Raw findings or non-canonical reason in reviews must be rejected.
    let raw_findings_reply = format!(
        "```order-up-workflow-proposal\n{}\n```",
        serde_json::json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": false,
                "reason": PUBLICATION_POLICY_DENIED_REASON,
                "findings": ["id-token: write"]
            }]
        })
    );
    assert!(parse_worker_propose_workflow_metadata(&raw_findings_reply).is_err());

    // 2. Private ProposalStore metadata validation: separate publishable vs review-only
    //    roots (`<private_review_dir>/review-only/<run>/<attempt>`), attempt required for
    //    review_only, optional for old-peer proposed, zero fallback between stores.
    let proposed_store_dir = TempDir::new().unwrap();
    let review_store_dir = TempDir::new().unwrap();
    let review_job_dir = review_store_dir
        .path()
        .join("review-only")
        .join(&run)
        .join("1");
    std::fs::create_dir_all(&review_job_dir).unwrap();
    std::fs::write(
        review_job_dir.join(format!("{oidc_gk_id}.patch")),
        &oidc_patch,
    )
    .unwrap();

    let assignment = WorkflowProposalAssignment {
        run_id: run.clone(),
        attempt: "1".into(),
        target_id: "order-up".into(),
        kitchen_id: "kitchen-1".into(),
        session_id: "sess-1".into(),
        agent_pubkey: agent_pk.clone(),
        channel_id: channel,
        thread_root: thread_root.clone(),
        project: "order-up".into(),
        repository: "tee8z/order-up".into(),
        base_ref: "main".into(),
        base: base.clone(),
        branch: branch.clone(),
        allowed_paths: vec![".github/workflows/deploy.yml".into()],
        expires_at: now + 1800,
        active: true,
    };
    let source = ControllerPrivateProposalStoreSource::from_roots(
        Some(proposed_store_dir.path().to_path_buf()),
        Some(review_store_dir.path().to_path_buf()),
    );

    // Distinct roots check: overlapping proposed and review_only roots fail closed.
    let overlapping_source = ControllerPrivateProposalStoreSource::from_roots(
        Some(proposed_store_dir.path().to_path_buf()),
        Some(proposed_store_dir.path().to_path_buf()),
    );
    assert!(matches!(
        overlapping_source
            .fetch_private_artifact(&assignment, WorkerProposalStatus::ReviewOnly, &oidc_gk_id)
            .await,
        Err(PrivateArtifactFetchError::Invalid(_))
    ));

    // Missing attempt on review_only must fail closed.
    std::fs::write(
        review_job_dir.join(format!("{oidc_gk_id}.json")),
        serde_json::to_vec(&serde_json::json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": false,
                "reason": PUBLICATION_POLICY_DENIED_REASON,
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        source
            .fetch_private_artifact(&assignment, WorkerProposalStatus::ReviewOnly, &oidc_gk_id)
            .await,
        Err(PrivateArtifactFetchError::Invalid(_))
    ));

    // Wrong attempt ("2" vs "1") on review_only must fail closed.
    std::fs::write(
        review_job_dir.join(format!("{oidc_gk_id}.json")),
        serde_json::to_vec(&serde_json::json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "attempt": "2",
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": false,
                "reason": PUBLICATION_POLICY_DENIED_REASON,
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        source
            .fetch_private_artifact(&assignment, WorkerProposalStatus::ReviewOnly, &oidc_gk_id)
            .await,
        Err(PrivateArtifactFetchError::Invalid(_))
    ));

    // Valid review_only with canonical attempt "1" loads cleanly from review-only store.
    std::fs::write(
        review_job_dir.join(format!("{oidc_gk_id}.json")),
        serde_json::to_vec(&serde_json::json!({
            "status": "review_only",
            "proposal_id": oidc_gk_id,
            "repository": "tee8z/order-up",
            "base_ref": "main",
            "base": base,
            "branch": branch,
            "run": run,
            "attempt": "1",
            "paths": [".github/workflows/deploy.yml"],
            "candidate_tree": oidc_tree,
            "patch_sha256": oidc_sha,
            "patch_bytes": oidc_patch.len(),
            "draft_only": true,
            "reviews": [{
                "path": ".github/workflows/deploy.yml",
                "passed": false,
                "reason": PUBLICATION_POLICY_DENIED_REASON,
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    let loaded = source
        .fetch_private_artifact(&assignment, WorkerProposalStatus::ReviewOnly, &oidc_gk_id)
        .await
        .expect("valid review_only ProposalStore artifact must load");
    assert_eq!(loaded.status, WorkerProposalStatus::ReviewOnly);
    assert_eq!(loaded.attempt.as_deref(), Some("1"));

    // No fallback: requesting Proposed must NEVER read from review-only store,
    // and requesting ReviewOnly when private_review_dir is None must NEVER read from publishable store.
    assert!(matches!(
        source
            .fetch_private_artifact(&assignment, WorkerProposalStatus::Proposed, &oidc_gk_id)
            .await,
        Err(PrivateArtifactFetchError::NotAvailable(_))
    ));
    let proposed_only_source =
        ControllerPrivateProposalStoreSource::new(proposed_store_dir.path().to_path_buf());
    assert!(matches!(
        proposed_only_source
            .fetch_private_artifact(&assignment, WorkerProposalStatus::ReviewOnly, &oidc_gk_id)
            .await,
        Err(PrivateArtifactFetchError::NotAvailable(_))
    ));

    // Wrong status placed inside the publishable store (review_only inside private_artifact_dir) fails closed!
    let wrong_store_job_dir = proposed_store_dir.path().join(&run).join("1");
    std::fs::create_dir_all(&wrong_store_job_dir).unwrap();
    std::fs::copy(
        review_job_dir.join(format!("{oidc_gk_id}.json")),
        wrong_store_job_dir.join(format!("{oidc_gk_id}.json")),
    )
    .unwrap();
    std::fs::copy(
        review_job_dir.join(format!("{oidc_gk_id}.patch")),
        wrong_store_job_dir.join(format!("{oidc_gk_id}.patch")),
    )
    .unwrap();
    assert!(matches!(
        source
            .fetch_private_artifact(&assignment, WorkerProposalStatus::Proposed, &oidc_gk_id)
            .await,
        Err(PrivateArtifactFetchError::Invalid(_))
    ));

    // 3. Coordinator validation: fails closed without persisting on malformed YAML,
    //    unscoped diffs, and safe workflows claiming review_only.
    let (_db_dir, db, shutdown, handle) = open_test_db().await;
    let target = target_profile(true, vec![]);
    let coord = WorkflowProposalCoordinator::new(
        WorkflowProposalControllerConfig {
            enabled: true,
            developer: Some("tee8z".into()),
            enrolled_owner_pubkey: Some(owner_pk.clone()),
            publisher_url: None,
            publisher_token_file: None,
            private_artifact_dir: None,
            private_review_dir: None,
        },
        db.clone(),
    );
    coord.register_assignment(assignment.clone()).await.unwrap();
    let runner = TokioCommandRunner::new();
    let run_row = synthetic_run_row(&run, "order-up", &base);
    let reviews = vec![WorkerProposalReviewEntry {
        path: ".github/workflows/deploy.yml".into(),
        passed: false,
        reason: Some(PUBLICATION_POLICY_DENIED_REASON.into()),
        checked_dimensions: None,
    }];

    // Malformed YAML claiming review_only -> rejected, NOT persisted.
    let err = coord
        .propose_review_only_for_authoritative_run(
            &runner,
            repo_dir.path(),
            &run_row,
            &target,
            &base,
            AuthoritativeProposalInput {
                kitchen_id: "kitchen-1".into(),
                session_id: "sess-1".into(),
                agent_pubkey: agent_pk.clone(),
                channel_id: channel,
                thread_root: thread_root.clone(),
                paths: vec![".github/workflows/deploy.yml".into()],
                candidate_tree: malformed_tree,
                retained_patch: malformed_patch,
                expires_at: now + 1800,
            },
            &reviews,
            now,
        )
        .await
        .expect_err("malformed YAML must fail closed in review_only path");
    assert!(matches!(
        err,
        WorkflowProposalCoordinatorError::Policy {
            proposal_id: None,
            ..
        }
    ));

    // Unscoped diff claiming review_only -> rejected, NOT persisted.
    let err = coord
        .propose_review_only_for_authoritative_run(
            &runner,
            repo_dir.path(),
            &run_row,
            &target,
            &base,
            AuthoritativeProposalInput {
                kitchen_id: "kitchen-1".into(),
                session_id: "sess-1".into(),
                agent_pubkey: agent_pk.clone(),
                channel_id: channel,
                thread_root: thread_root.clone(),
                paths: vec![".github/workflows/deploy.yml".into()],
                candidate_tree: unscoped_tree,
                retained_patch: unscoped_patch,
                expires_at: now + 1800,
            },
            &reviews,
            now,
        )
        .await
        .expect_err("unscoped diff must fail closed in review_only path");
    assert!(matches!(
        err,
        WorkflowProposalCoordinatorError::Policy {
            proposal_id: None,
            ..
        }
    ));

    // Safe workflow unexpectedly claiming review_only -> status mismatch, fail closed!
    let err = coord
        .propose_review_only_for_authoritative_run(
            &runner,
            repo_dir.path(),
            &run_row,
            &target,
            &base,
            AuthoritativeProposalInput {
                kitchen_id: "kitchen-1".into(),
                session_id: "sess-1".into(),
                agent_pubkey: agent_pk.clone(),
                channel_id: channel,
                thread_root: thread_root.clone(),
                paths: vec![".github/workflows/deploy.yml".into()],
                candidate_tree: safe_tree,
                retained_patch: safe_patch,
                expires_at: now + 1800,
            },
            &reviews,
            now,
        )
        .await
        .expect_err("safe workflow claiming review_only must fail closed on status mismatch");
    assert!(matches!(
        err,
        WorkflowProposalCoordinatorError::Policy {
            proposal_id: None,
            ..
        }
    ));

    // 4. Valid existing OIDC deployment workflow edit persists permanently as ReviewOnly.
    let record = coord
        .propose_review_only_for_authoritative_run(
            &runner,
            repo_dir.path(),
            &run_row,
            &target,
            &base,
            AuthoritativeProposalInput {
                kitchen_id: "kitchen-1".into(),
                session_id: "sess-1".into(),
                agent_pubkey: agent_pk.clone(),
                channel_id: channel,
                thread_root: thread_root.clone(),
                paths: vec![".github/workflows/deploy.yml".into()],
                candidate_tree: oidc_tree.clone(),
                retained_patch: oidc_patch.clone(),
                expires_at: now + 1800,
            },
            &reviews,
            now,
        )
        .await
        .expect("valid scoped OIDC workflow edit must persist in permanent review_only state");
    assert_eq!(record.state, WorkflowProposalState::ReviewOnly);
    assert_eq!(
        record.last_failure_kind,
        Some(WorkflowProposalFailureKind::Policy)
    );

    // Observer sees sanitized metadata only; run is blocked from ready/land-queue.
    assert!(coord
        .observer()
        .is_workflow_proposal_pr_or_run(Some(&run), None)
        .await
        .unwrap());

    // Permanent disposition: verify_proposal refused; approval refused EVEN WITH a valid signature;
    // DB failure recorder cannot downgrade review_only to failed!
    assert!(matches!(
        coord
            .verify_proposal(
                &runner,
                repo_dir.path(),
                &target,
                &record.proposal_id,
                now + 5
            )
            .await,
        Err(WorkflowProposalCoordinatorError::Permission { .. })
    ));

    let valid_sig_event = sign_v2_event_with_secret(
        &OWNER_SECRET,
        &SignedWorkflowDraftPayloadV2 {
            version: VERSION_V2,
            purpose: PURPOSE_V2.into(),
            developer: "tee8z".into(),
            owner: owner_pk.clone(),
            agent: agent_pk.clone(),
            channel_id: channel,
            thread_root: thread_root.clone(),
            scope: record.scope.clone(),
            repository: "tee8z/order-up".into(),
            base_ref: "main".into(),
            base: base.clone(),
            paths: vec![".github/workflows/deploy.yml".into()],
            candidate_tree: oidc_tree.clone(),
            patch_sha256: oidc_sha.clone(),
            branch: branch.clone(),
            expires: now + 1200,
            draft_only: true,
            merge_mode: MERGE_MODE.into(),
        },
        now + 10,
        &[0x55; 32],
    )
    .unwrap();
    assert!(matches!(
        coord
            .verify_and_consume_owner_approval(
                &target,
                &record.proposal_id,
                Some(&valid_sig_event),
                now + 11,
            )
            .await,
        Err(WorkflowProposalCoordinatorError::Permission { .. })
    ));

    // Direct DB-level approval consumption and failure recording cannot mutate review_only!
    let db_consume = db
        .consume_workflow_approval_event(
            record.proposal_id.clone(),
            valid_sig_event.id.clone(),
            serde_json::to_string(&valid_sig_event).unwrap(),
            owner_pk.clone(),
            now + 1200,
            now + 12,
        )
        .await
        .unwrap();
    assert_eq!(
        db_consume,
        order_up_db::ConsumeApprovalEventOutcome::Ineligible
    );
    db.record_workflow_proposal_failure(
        record.proposal_id.clone(),
        order_up_core::workflow_proposals::WorkflowProposalActorRole::Controller,
        WorkflowProposalFailureKind::Permission,
        "must not downgrade review_only".into(),
        None,
        now + 13,
    )
    .await
    .unwrap();

    let after = coord
        .observer()
        .get_proposal(&record.proposal_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.state, WorkflowProposalState::ReviewOnly);
    assert!(after.approved_event_id.is_none());

    // Replay under the same run/attempt is rejected because assignment was revoked.
    assert!(matches!(
        coord
            .propose_review_only_for_authoritative_run(
                &runner,
                repo_dir.path(),
                &run_row,
                &target,
                &base,
                AuthoritativeProposalInput {
                    kitchen_id: "kitchen-1".into(),
                    session_id: "sess-1".into(),
                    agent_pubkey: agent_pk,
                    channel_id: channel,
                    thread_root,
                    paths: vec![".github/workflows/deploy.yml".into()],
                    candidate_tree: oidc_tree,
                    retained_patch: oidc_patch,
                    expires_at: now + 1800,
                },
                &reviews,
                now + 15,
            )
            .await,
        Err(WorkflowProposalCoordinatorError::Permission { .. })
    ));

    shutdown.cancel();
    let _ = handle.await;
}
