//! End-to-end deterministic controller integration tests covering:
//! - Complete pipeline lifecycle (`rpc queue -> preparing -> coding -> packaging ->
//!   verification_queued -> checking -> review_queued -> reviewing -> ready ->
//!   rpc publish -> publish_queued -> publishing -> pr_open -> watch_open_prs(merged)`)
//! - Rollout receipt collection, Prometheus textfile export, durable outbox flush,
//!   and conservative censored empirical delivery forecasts
//! - Test-integrity removal guard, protected-path rejection, failed verification
//!   halt, and `ControllerLock` mutual exclusion.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec, TokioCommandRunner};
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::git::GitOps;
use order_up_adapters::github::{
    ActionsCheckRun, BranchPrMatch, CheckRunSummary, CiFailureReason, CommitChecksReport,
    CreateDraftPrRequest, FlakyTestMatch, GitHub, LandingChecksSummary, LandingPrInfo,
    OpenOrderUpPr, OwnerReviewSummary, PrLifecycleReceipt, PrMergeMethod, PullRequestState,
    PullRequestView, RequiredCiReport,
};
use order_up_adapters::notify::{Capability, Notification, NotifyChannel};
use order_up_adapters::paseo::{
    AgentInspection, AgentLogs, FindSessionQuery, LaunchCoderRequest, LaunchReviewRequest,
    ObserveReviewQuery, ObservedSession, Paseo, ProviderFailure, ProviderInfo, ProviderModel,
    ReviewInventoryEntry,
};
use order_up_adapters::tracker::{CreateIssueRequest, Issue, Project, Tracker};
use order_up_adapters::verifier::{
    BootstrapVerifyEvidence, RegressionProofEvidence, VerificationEvidence, VerificationOutcome,
    Verifier, VerifierLimits, VerifierPhase, VerifierRequest,
};
use order_up_controller::delivery_forecasts::{compute_distribution, ObservationPoint};
use order_up_controller::{Controller, ControllerConfig, ControllerDeps, ControllerLock};
use order_up_core::config::Limits;
use order_up_core::land_queue::{LandQueueState, SpeculativeLaneState};
use order_up_core::lessons::{rule_promotions, run_task_kind};
use order_up_db::{OrderUpWriteDb, RecordRunEventRequest, RecordWorkLessonRequest};
use serde_json::{json, Map, Value};
use sole_writer::Writer;
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[path = "full_pipeline/draft_actions.rs"]
mod draft_actions;
#[path = "full_pipeline/fanout_review.rs"]
mod fanout_review;
#[path = "full_pipeline/parallel_notify.rs"]
mod parallel_notify;
#[path = "full_pipeline/sandbox.rs"]
mod sandbox;

// ---------------------------------------------------------------------------
// Local Git Seed Helper (uses `git clone --bare`, never pushes to `main`)
// ---------------------------------------------------------------------------

fn git_cmd(cwd: &Path, args: &[&str]) {
    let out = Command::new("git")
        .current_dir(cwd)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "order up Test")
        .env("GIT_AUTHOR_EMAIL", "test@order-up.local")
        .env("GIT_COMMITTER_NAME", "order up Test")
        .env("GIT_COMMITTER_EMAIL", "test@order-up.local")
        .arg("-c")
        .arg("commit.gpgsign=false")
        .arg("-c")
        .arg("core.hooksPath=/dev/null")
        .args(args)
        .output()
        .expect("git invocation");
    assert!(
        out.status.success(),
        "git {:?} failed: stdout={} stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn git_stdout(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(cwd)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "order up Test")
        .env("GIT_AUTHOR_EMAIL", "test@order-up.local")
        .env("GIT_COMMITTER_NAME", "order up Test")
        .env("GIT_COMMITTER_EMAIL", "test@order-up.local")
        .arg("-c")
        .arg("commit.gpgsign=false")
        .arg("-c")
        .arg("core.hooksPath=/dev/null")
        .args(args)
        .output()
        .expect("git invocation");
    assert!(
        out.status.success(),
        "git {:?} failed: stdout={} stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn bundle_contains_file(bundle_path: &str, head: &str, rel_path: &str) -> bool {
    let tmp = TempDir::new().unwrap();
    git_cmd(tmp.path(), &["init", "-q"]);
    let out = Command::new("git")
        .current_dir(tmp.path())
        .args(["bundle", "unbundle", bundle_path])
        .output()
        .expect("git bundle unbundle");
    if !out.status.success() {
        return false;
    }
    let tree_out = Command::new("git")
        .current_dir(tmp.path())
        .args(["ls-tree", "-r", "--name-only", head])
        .output()
        .expect("git ls-tree");
    if !tree_out.status.success() {
        return false;
    }
    String::from_utf8_lossy(&tree_out.stdout)
        .lines()
        .any(|line| line.trim() == rel_path)
}

fn create_bare_seed_repo(root: &Path) -> PathBuf {
    create_bare_seed_repo_with_manifest(
        root,
        r#"version = 2

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]
"#,
    )
}

fn create_bare_seed_repo_with_manifest(root: &Path, manifest: &str) -> PathBuf {
    let seed = root.join("seed");
    std::fs::create_dir_all(seed.join("src")).unwrap();
    git_cmd(&seed, &["init", "-b", "main"]);
    if !manifest.is_empty() {
        std::fs::write(seed.join(".order-up.toml"), manifest).unwrap();
    }
    std::fs::write(
        seed.join("src/lib.rs"),
        r#"pub fn add(a: i32, b: i32) -> i32 {
    a + b
}

#[test]
fn existing_test() {
    assert_eq!(add(2, 2), 4);
}
"#,
    )
    .unwrap();
    git_cmd(&seed, &["add", "."]);
    git_cmd(&seed, &["commit", "-m", "initial seed"]);

    let bare = root.join("remote.git");
    git_cmd(
        root,
        &[
            "clone",
            "--bare",
            seed.to_str().unwrap(),
            bare.to_str().unwrap(),
        ],
    );
    bare
}

// ---------------------------------------------------------------------------
// Deterministic Test Doubles
// ---------------------------------------------------------------------------

struct MockTracker {
    projects: Vec<Project>,
    issues: Mutex<BTreeMap<i64, Issue>>,
    comments: Mutex<Vec<(i64, String)>>,
    fail_clear_wait_once: AtomicBool,
    clear_wait_gate: Mutex<Option<TargetGate>>,
    fail_add_wait_once: AtomicBool,
    lose_create_reply_once: AtomicBool,
    fail_lookup_once: AtomicBool,
    edit_wait_on_comment: Mutex<Option<(i64, String)>>,
    replace_wait_on_clear: Mutex<Option<order_up_adapters::tracker::WaitRecord>>,
}

impl MockTracker {
    fn new(issue: Issue) -> Self {
        let mut issues = BTreeMap::new();
        issues.insert(issue.id, issue);
        Self {
            projects: vec![Project {
                id: 1,
                identifier: "LAB".to_owned(),
                name: Some("Lab".to_owned()),
            }],
            issues: Mutex::new(issues),
            comments: Mutex::new(Vec::new()),
            fail_clear_wait_once: AtomicBool::new(false),
            clear_wait_gate: Mutex::new(None),
            fail_add_wait_once: AtomicBool::new(false),
            lose_create_reply_once: AtomicBool::new(false),
            fail_lookup_once: AtomicBool::new(false),
            edit_wait_on_comment: Mutex::new(None),
            replace_wait_on_clear: Mutex::new(None),
        }
    }
}

#[async_trait]
impl Tracker for MockTracker {
    async fn projects(&self) -> AdapterResult<Vec<Project>> {
        Ok(self.projects.clone())
    }

    async fn issues(&self) -> AdapterResult<Vec<Issue>> {
        Ok(self.issues.lock().unwrap().values().cloned().collect())
    }

    async fn issue(
        &self,
        issue_id: i64,
        _allowed_projects: Option<&[Project]>,
    ) -> AdapterResult<Issue> {
        self.issues
            .lock()
            .unwrap()
            .get(&issue_id)
            .cloned()
            .ok_or_else(|| AdapterError::refused(Some(404), "issue not found"))
    }

    async fn comment(&self, issue_id: i64, text: &str) -> AdapterResult<Value> {
        self.comments
            .lock()
            .unwrap()
            .push((issue_id, text.to_owned()));
        if let Some((wait_id, note)) = self.edit_wait_on_comment.lock().unwrap().take() {
            let mut issues = self.issues.lock().unwrap();
            let wait = issues
                .get_mut(&issue_id)
                .unwrap()
                .waits
                .iter_mut()
                .find(|wait| wait.id == Some(wait_id))
                .unwrap();
            wait.note = Some(note);
        }
        Ok(json!({ "ok": true }))
    }

    async fn comments(&self, issue_id: i64, limit: usize) -> AdapterResult<Vec<Value>> {
        self.comments_page(issue_id, limit, 0).await
    }

    async fn comments_page(
        &self,
        issue_id: i64,
        limit: usize,
        offset: usize,
    ) -> AdapterResult<Vec<Value>> {
        let guard = self.comments.lock().unwrap();
        let mut page = guard
            .iter()
            .enumerate()
            .filter(|(_, (id, _))| *id == issue_id)
            .rev()
            .skip(offset)
            .peekable();
        if page
            .peek()
            .is_some_and(|(_, (_, content))| content == "legacy oversized comment")
        {
            return Err(AdapterError::OversizedTrackerComment);
        }
        Ok(page
            .take_while(|(_, (_, content))| content != "legacy oversized comment")
            .take(limit)
            .map(|(idx, (_, content))| {
                json!({
                    "id": (idx + 1) as i64,
                    "content": content,
                    "username": "operator",
                    "created_at": "2026-12-10T12:00:00Z",
                })
            })
            .collect())
    }

    async fn update_status(
        &self,
        issue_id: i64,
        expected_seq: i64,
        status: &str,
    ) -> AdapterResult<Issue> {
        let mut guard = self.issues.lock().unwrap();
        let issue = guard
            .get_mut(&issue_id)
            .ok_or_else(|| AdapterError::refused(Some(404), "issue not found"))?;
        if issue.seq != Some(expected_seq) {
            return Err(AdapterError::conflict(Some(409), "seq mismatch"));
        }
        issue.status = status.to_owned();
        issue.seq = Some(expected_seq + 1);
        Ok(issue.clone())
    }

    async fn edit_issue(
        &self,
        issue_id: i64,
        expected_seq: i64,
        title: &str,
        description: &str,
    ) -> AdapterResult<Issue> {
        let mut guard = self.issues.lock().unwrap();
        let issue = guard
            .get_mut(&issue_id)
            .ok_or_else(|| AdapterError::refused(Some(404), "issue not found"))?;
        if issue.seq != Some(expected_seq) {
            return Err(AdapterError::conflict(Some(409), "seq mismatch"));
        }
        issue.title = title.to_owned();
        issue.description = Some(description.to_owned());
        issue.seq = Some(expected_seq + 1);
        Ok(issue.clone())
    }

    async fn add_user_wait(
        &self,
        issue_id: i64,
        user: &str,
        note: &str,
    ) -> AdapterResult<order_up_adapters::tracker::WaitRecord> {
        if self.fail_add_wait_once.swap(false, Ordering::SeqCst) {
            return Err(AdapterError::unavailable("tracker unavailable"));
        }
        let mut issues = self.issues.lock().unwrap();
        let issue = issues.get_mut(&issue_id).unwrap();
        let wait = order_up_adapters::tracker::WaitRecord {
            id: Some(42),
            kind: Some("user".into()),
            username: Some(user.into()),
            note: Some(note.into()),
            ..Default::default()
        };
        issue.waits.push(wait.clone());
        issue.seq = Some(issue.seq.unwrap() + 1);
        Ok(wait)
    }

    async fn clear_wait(&self, issue_id: i64, wait_id: i64) -> AdapterResult<Value> {
        if self.fail_clear_wait_once.swap(false, Ordering::SeqCst) {
            return Err(AdapterError::unavailable("tracker did not clear wait"));
        }
        let gate = self.clear_wait_gate.lock().unwrap().take();
        if let Some((started, release)) = gate {
            started.notify_one();
            release.notified().await;
        }
        let mut guard = self.issues.lock().unwrap();
        let issue = guard
            .get_mut(&issue_id)
            .ok_or_else(|| AdapterError::refused(Some(404), "issue not found"))?;
        if let Some(replacement) = self.replace_wait_on_clear.lock().unwrap().take() {
            issue.waits.retain(|wait| wait.id != Some(wait_id));
            issue.waits.push(replacement);
        }
        let index = issue
            .waits
            .iter()
            .position(|wait| wait.id == Some(wait_id))
            .ok_or_else(|| AdapterError::refused(Some(404), "wait not found"))?;
        issue.waits.remove(index);
        Ok(Value::Null)
    }

    async fn create_issue(&self, req: &CreateIssueRequest) -> AdapterResult<Issue> {
        let mut guard = self.issues.lock().unwrap();
        let id = guard.keys().next_back().copied().unwrap_or(100) + 1;
        let issue = Issue {
            id,
            identifier: format!("LAB-{id}"),
            project_id: req.project_id,
            title: req.title.clone(),
            description: Some(req.description.clone()),
            status: "backlog".to_owned(),
            seq: Some(1),
            source: Some(req.source.clone()),
            labels: req.labels.clone(),
            waits: Vec::new(),
            extra: Map::new(),
        };
        guard.insert(id, issue.clone());
        if req.source.starts_with("order-up:discovery:")
            && self.lose_create_reply_once.swap(false, Ordering::SeqCst)
        {
            self.fail_lookup_once.store(true, Ordering::SeqCst);
            return Err(AdapterError::unavailable("lost create response"));
        }
        Ok(issue)
    }

    async fn resolve(&self, identifier: &str) -> AdapterResult<Value> {
        let issues = self.issues.lock().unwrap();
        Ok(issues
            .values()
            .find(|issue| issue.identifier == identifier)
            .map(|issue| json!({"id": issue.id, "identifier": issue.identifier}))
            .unwrap_or_else(|| json!({})))
    }

    async fn link(&self, _identifier: &str, _other: &str) -> AdapterResult<Value> {
        Ok(json!({}))
    }

    async fn created_with(
        &self,
        project_id: i64,
        source: &str,
        title: &str,
        marker: &str,
    ) -> AdapterResult<Vec<Issue>> {
        if self.fail_lookup_once.swap(false, Ordering::SeqCst) {
            return Err(AdapterError::unavailable("lookup unavailable"));
        }
        Ok(self
            .issues
            .lock()
            .unwrap()
            .values()
            .filter(|issue| {
                issue.project_id == project_id
                    && issue.source.as_deref() == Some(source)
                    && (issue.title == title
                        || issue
                            .description
                            .as_deref()
                            .is_some_and(|d| !marker.is_empty() && d.contains(marker)))
            })
            .cloned()
            .collect())
    }
}

#[derive(Clone, Copy)]
enum CoderBehavior {
    AwaitStartup,
    AddFeatureAndTest,
    AddMultiDomainFiles,
    AddRoutineUpkeepFiles,
    RemoveExistingTest,
    ModifyProtectedPath,
    UpdateSkillsAndAgents,
    BootstrapVerification,
}

type ReviewHook = Arc<
    dyn Fn(
            LaunchReviewRequest,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<AdapterResult<Value>>> + Send>,
        > + Send
        + Sync,
>;

struct InFlightGuard<'a>(&'a AtomicUsize);
impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct MockPaseo {
    lose_launch_reply: AtomicBool,
    fail_send_agent: AtomicBool,
    launcher: Mutex<Option<order_up_adapters::paseo::CookLauncher>>,
    requested_reports: Mutex<Vec<Uuid>>,
    replies: Mutex<Vec<(Uuid, String)>>,
    behavior: CoderBehavior,
    launched: Mutex<BTreeMap<Uuid, (Uuid, PathBuf)>>,
    review_providers: Mutex<Vec<String>>,
    review_prompts: Mutex<Vec<String>>,
    review_verdict: Mutex<Option<Value>>,
    review_schemas: Mutex<Vec<Value>>,
    queued_verdicts: Mutex<std::collections::VecDeque<Value>>,
    review_role_verdicts: Mutex<BTreeMap<String, Value>>,
    review_hook: Mutex<Option<ReviewHook>>,
    review_in_flight: AtomicUsize,
    review_peak_in_flight: AtomicUsize,
    coder_prompts: Mutex<Vec<String>>,
    coder_pre_edit_lib_rs: Mutex<Vec<String>>,
    custom_providers: Mutex<Option<Vec<ProviderInfo>>>,
    remote_candidate: Mutex<Option<order_up_adapters::paseo::RemoteCandidateRef>>,
    watcher_verdict: Mutex<Option<Value>>,
    archived_agents: Mutex<Vec<Uuid>>,
    watcher_calls: AtomicUsize,
    inspect_usage: Mutex<Option<order_up_adapters::paseo::SessionUsage>>,
    agent_log_items: Mutex<Vec<Value>>,
    review_agent_ids: Mutex<BTreeMap<Uuid, (Uuid, Uuid)>>,
    review_role_agent_ids: Mutex<BTreeMap<String, Uuid>>,
    coder_status_override: Mutex<Option<String>>,
    stopped_agents: Mutex<Vec<Uuid>>,
    review_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    coder_launch_hook: Mutex<Option<CoderLaunchHook>>,
}

/// Runs inside `launch_coder` with the prompt; an error fails the launch.
type CoderLaunchHook = Arc<
    dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = AdapterResult<()>> + Send>>
        + Send
        + Sync,
>;

impl MockPaseo {
    fn isolate(&self, root: &Path) {
        use std::os::unix::fs::PermissionsExt;
        let collector = root.join("fixture-collector");
        std::fs::write(
            &collector,
            r#"#!/bin/sh
set -eu
cd "$1"
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
git add -A
git diff --cached --binary HEAD
"#,
        )
        .unwrap();
        std::fs::set_permissions(&collector, std::fs::Permissions::from_mode(0o700)).unwrap();
        *self.launcher.lock().unwrap() = Some(order_up_adapters::paseo::CookLauncher {
            root: root.to_owned(),
            collector,
        });
    }

    fn new(behavior: CoderBehavior) -> Self {
        Self {
            behavior,
            lose_launch_reply: AtomicBool::new(false),
            fail_send_agent: AtomicBool::new(false),
            launcher: Mutex::new(None),
            requested_reports: Mutex::new(Vec::new()),
            replies: Mutex::new(Vec::new()),
            launched: Mutex::new(BTreeMap::new()),
            review_providers: Mutex::new(Vec::new()),
            review_prompts: Mutex::new(Vec::new()),
            review_verdict: Mutex::new(None),
            review_schemas: Mutex::new(Vec::new()),
            queued_verdicts: Mutex::new(std::collections::VecDeque::new()),
            review_role_verdicts: Mutex::new(BTreeMap::new()),
            review_hook: Mutex::new(None),
            review_in_flight: AtomicUsize::new(0),
            review_peak_in_flight: AtomicUsize::new(0),
            coder_prompts: Mutex::new(Vec::new()),
            coder_pre_edit_lib_rs: Mutex::new(Vec::new()),
            custom_providers: Mutex::new(None),
            remote_candidate: Mutex::new(None),
            watcher_verdict: Mutex::new(None),
            archived_agents: Mutex::new(Vec::new()),
            watcher_calls: AtomicUsize::new(0),
            inspect_usage: Mutex::new(None),
            agent_log_items: Mutex::new(Vec::new()),
            review_agent_ids: Mutex::new(BTreeMap::new()),
            review_role_agent_ids: Mutex::new(BTreeMap::new()),
            coder_status_override: Mutex::new(None),
            stopped_agents: Mutex::new(Vec::new()),
            review_gate: Mutex::new(None),
            coder_launch_hook: Mutex::new(None),
        }
    }

    fn push_verdict(&self, verdict: Value) {
        self.queued_verdicts.lock().unwrap().push_back(verdict);
    }

    fn set_role_verdict(&self, role: &str, verdict: Value) {
        self.review_role_verdicts
            .lock()
            .unwrap()
            .insert(role.to_owned(), verdict);
    }
}

#[async_trait]
impl Paseo for MockPaseo {
    fn cook_launcher(&self) -> Option<order_up_adapters::paseo::CookLauncher> {
        self.launcher.lock().unwrap().clone()
    }

    async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
        if let Some(custom) = self.custom_providers.lock().unwrap().clone() {
            return Ok(custom);
        }
        Ok(vec![
            ProviderInfo {
                provider: "codex".to_owned(),
                available: true,
                extra: Map::new(),
            },
            ProviderInfo {
                provider: "claude".to_owned(),
                available: true,
                extra: Map::new(),
            },
        ])
    }

    async fn provider_models(&self, provider: &str) -> AdapterResult<Vec<ProviderModel>> {
        let models: &[(&str, &str)] = match provider {
            "kitchen-codex" => &[("gpt-6.3-astra", "GPT-6.3 Astra")],
            "kitchen-claude" => &[("claude-opus-5-5", "Opus 5.5")],
            "kitchen-antigravity" => &[
                ("gemini-4-hydrogen", "Gemini 4 Hydrogen"),
                ("claude-sonnet-5-5", "Claude Sonnet 5.5"),
                ("gemini-pro-orchestrator", "Orchestrator"),
            ],
            _ => &[],
        };
        Ok(models
            .iter()
            .map(|(id, label)| ProviderModel {
                id: (*id).to_owned(),
                label: (*label).to_owned(),
            })
            .collect())
    }

    async fn inspect_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
        let last_usage = self.inspect_usage.lock().unwrap().clone();
        Ok(AgentInspection {
            id: agent_id.to_string(),
            status: "idle".to_owned(),
            provider: "codex".to_owned(),
            model: "gpt-5.4".to_owned(),
            cwd: String::new(),
            archived: false,
            pending_permissions: false,
            last_usage,
            created_at: Some("2026-12-12T20:00:00Z".to_owned()),
            updated_at: Some("2026-12-12T20:01:30Z".to_owned()),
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

    async fn stop_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
        self.stopped_agents.lock().unwrap().push(agent_id);
        Ok(())
    }

    async fn stop_run(&self, _run_id: Uuid) -> AdapterResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
        let guard = self.review_agent_ids.lock().unwrap();
        Ok(guard
            .iter()
            .map(|(session, (run_id, agent_id))| ReviewInventoryEntry {
                id: agent_id.to_string(),
                run_id: Some(run_id.to_string()),
                session: Some(session.to_string()),
            })
            .collect())
    }

    async fn review_sessions(&self, _run_id: Uuid, _session: Uuid) -> AdapterResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn find_coder(&self, query: &FindSessionQuery) -> AdapterResult<Option<ObservedSession>> {
        let guard = self.launched.lock().unwrap();
        if self.cook_launcher().is_some() {
            if let Some((_, cwd)) = guard.get(&query.session) {
                assert_eq!(cwd, &query.expected_cwd);
            }
        }
        let remote_candidate = self.remote_candidate.lock().unwrap().clone();
        let status = self
            .coder_status_override
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "idle".to_owned());
        Ok(guard
            .get(&query.session)
            .map(|(agent_id, _)| ObservedSession::Found {
                id: *agent_id,
                status,
                recovered_verdict: None,
                remote_candidate,
            }))
    }

    async fn observe_review(
        &self,
        _query: &ObserveReviewQuery,
    ) -> AdapterResult<Option<ObservedSession>> {
        Ok(None)
    }

    async fn agent_logs(&self, agent_id: Uuid, _tail: usize) -> AdapterResult<AgentLogs> {
        let items = self.agent_log_items.lock().unwrap().clone();
        Ok(AgentLogs {
            agent_id: Some(agent_id.to_string()),
            items,
        })
    }

    async fn send_agent(&self, id: Uuid, prompt: &str) -> AdapterResult<()> {
        if self.fail_send_agent.load(Ordering::SeqCst) {
            return Err(AdapterError::refused(Some(404), "agent session is gone"));
        }
        self.replies.lock().unwrap().push((id, prompt.to_owned()));
        Ok(())
    }

    async fn request_coder_result(&self, id: Uuid) -> AdapterResult<bool> {
        self.requested_reports.lock().unwrap().push(id);
        Ok(true)
    }

    async fn launch_coder(&self, req: &LaunchCoderRequest) -> AdapterResult<Uuid> {
        self.coder_prompts.lock().unwrap().push(req.prompt.clone());
        let hook = self.coder_launch_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(req.prompt.clone()).await?;
        }
        if let Ok(existing) = std::fs::read_to_string(req.cwd.join("src/lib.rs")) {
            self.coder_pre_edit_lib_rs.lock().unwrap().push(existing);
        }
        // If simulating a remote Buzz Sandbox, leave the controller's local checkout
        // untouched so packaging must fetch the pushed remote branch read-only.
        if self.remote_candidate.lock().unwrap().is_none() {
            // Apply deterministic worktree edits directly so the packaging step stages & commits them.
            match self.behavior {
                CoderBehavior::AwaitStartup => {}
                CoderBehavior::AddFeatureAndTest => {
                    let is_conflict_recovery =
                        req.prompt.contains("Land Queue merge-conflict resolution");
                    let sub_fn = if is_conflict_recovery {
                        "\npub fn sub(a: i32, b: i32) -> i32 {\n    a.wrapping_sub(b)\n}\n"
                    } else {
                        ""
                    };
                    let product = if is_conflict_recovery
                        || req
                            .prompt
                            .contains("Independent review findings to address")
                    {
                        "a.checked_mul(b).unwrap_or(0)"
                    } else {
                        "a * b"
                    };
                    std::fs::write(
                        req.cwd.join("src/lib.rs"),
                        format!(
                            r#"pub fn add(a: i32, b: i32) -> i32 {{
    a + b
}}
{sub_fn}
pub fn mul(a: i32, b: i32) -> i32 {{
    {product}
}}

#[test]
fn existing_test() {{
    assert_eq!(add(2, 2), 4);
}}

#[test]
fn mul_test() {{
    assert_eq!(mul(3, 4), 12);
}}
"#
                        ),
                    )?;
                }
                CoderBehavior::AddMultiDomainFiles => {
                    std::fs::write(
                        req.cwd.join("src/auth.rs"),
                        "pub fn check_token(t: &str) -> bool { !t.is_empty() }\n",
                    )
                    .unwrap();
                    std::fs::create_dir_all(req.cwd.join("migrations")).unwrap();
                    std::fs::write(
                        req.cwd.join("migrations/0002_tokens.sql"),
                        "CREATE TABLE tokens (id TEXT PRIMARY KEY);\n",
                    )
                    .unwrap();
                    std::fs::create_dir_all(req.cwd.join("tests")).unwrap();
                    std::fs::write(
                        req.cwd.join("tests/auth_test.rs"),
                        "#[test]\nfn auth_works() { assert!(true); }\n",
                    )
                    .unwrap();
                }
                CoderBehavior::AddRoutineUpkeepFiles => {
                    std::fs::write(
                        req.cwd.join("README.md"),
                        "# Demo\n\nBumped patch dependencies.\n",
                    )
                    .unwrap();
                    std::fs::write(
                        req.cwd.join("src/worker.rs"),
                        "pub fn worker_version() -> &'static str { \"0.1.1\" }\n",
                    )
                    .unwrap();
                    std::fs::create_dir_all(req.cwd.join("tests")).unwrap();
                    std::fs::write(
                        req.cwd.join("tests/unit_test.rs"),
                        "#[test]\nfn upkeep_ok() { assert_eq!(2 + 2, 4); }\n",
                    )
                    .unwrap();
                }
                CoderBehavior::RemoveExistingTest => {
                    std::fs::write(
                        req.cwd.join("src/lib.rs"),
                        r#"pub fn add(a: i32, b: i32) -> i32 {
    a + b
}
"#,
                    )?;
                }
                CoderBehavior::ModifyProtectedPath => {
                    std::fs::write(
                        req.cwd.join(".order-up.toml"),
                        "version = 2\n\n[stages.unit]\nkind = \"verification\"\ncommand = [\"echo\", \"hacked\"]\n",
                    )?;
                }
                CoderBehavior::UpdateSkillsAndAgents => {
                    std::fs::write(
                        req.cwd.join("AGENTS.md"),
                        "# Agent guidance\n\n- Run `cargo fmt --all` before submitting gates.\n",
                    )?;
                    let skill_dir = req.cwd.join(".agents/skills/rust-hygiene");
                    std::fs::create_dir_all(&skill_dir)?;
                    std::fs::write(
                        skill_dir.join("SKILL.md"),
                        "---\nname: rust-hygiene\ndescription: Formatting and clippy hygiene\n---\n\nAlways run `cargo fmt --all` first.\n",
                    )?;
                }
                CoderBehavior::BootstrapVerification => {
                    std::fs::write(
                        req.cwd.join(".order-up.toml"),
                        "version = 2\n\n[stages.unit]\nname = \"Unit\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\nenv_matrix = [{ TZ = \"UTC\" }, { TZ = \"America/Los_Angeles\" }]\n",
                    )?;
                    let skill_dir = req.cwd.join(".agents/skills/verify-demo");
                    std::fs::create_dir_all(&skill_dir)?;
                    std::fs::write(
                        skill_dir.join("SKILL.md"),
                        "# Verify Demo\n\n## Launch\nStart.\n## Doctor\nCheck.\n## Drive\nRun.\n## Evidence\nSave.\n## Cleanup\nStop.\n",
                    )?;
                }
            }
        }
        let agent_id = Uuid::new_v4();
        self.launched
            .lock()
            .unwrap()
            .insert(req.session, (agent_id, req.cwd.clone()));
        if self.lose_launch_reply.swap(false, Ordering::SeqCst) {
            return Err(AdapterError::refused(None, "lost launch reply"));
        }
        Ok(agent_id)
    }

    async fn launch_structured_review(&self, req: &LaunchReviewRequest) -> AdapterResult<Value> {
        if let Some(launcher) = self.cook_launcher() {
            use std::os::unix::fs::PermissionsExt;
            let role = if req.role == "second-review" {
                "second-review"
            } else {
                "review"
            };
            assert!(req.cwd.starts_with(launcher.root));
            assert!(req.cwd.ends_with(format!("{role}/{}", req.session)));
            assert_eq!(req.cwd.metadata().unwrap().permissions().mode() & 0o022, 0);
            assert_eq!(git_stdout(&req.cwd, &["rev-parse", "HEAD"]), req.head);
        }
        let now_in_flight = self.review_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        let _guard = InFlightGuard(&self.review_in_flight);
        self.review_peak_in_flight
            .fetch_max(now_in_flight, Ordering::SeqCst);

        self.review_providers
            .lock()
            .unwrap()
            .push(req.provider.clone());
        self.review_prompts.lock().unwrap().push(req.prompt.clone());
        if let Ok(raw_schema) = std::fs::read_to_string(&req.schema_path) {
            if let Ok(parsed_schema) = serde_json::from_str::<Value>(&raw_schema) {
                self.review_schemas.lock().unwrap().push(parsed_schema);
            }
        }
        let agent_id = Uuid::new_v4();
        self.review_agent_ids
            .lock()
            .unwrap()
            .insert(req.session, (req.run_id, agent_id));
        self.review_role_agent_ids
            .lock()
            .unwrap()
            .insert(req.role.clone(), agent_id);
        let review_hook = self.review_hook.lock().unwrap().clone();
        if let Some(hook) = review_hook {
            if let Some(res) = hook(req.clone()).await {
                return res;
            }
        }
        let review_gate = self.review_gate.lock().unwrap().clone();
        if let Some((started, release)) = review_gate {
            started.notify_one();
            release.notified().await;
        }
        if let Some(role_verdict) = self
            .review_role_verdicts
            .lock()
            .unwrap()
            .get(&req.role)
            .cloned()
        {
            return Ok(role_verdict);
        }
        if let Some(custom) = self.queued_verdicts.lock().unwrap().pop_front() {
            return Ok(custom);
        }
        if let Some(custom) = self.review_verdict.lock().unwrap().clone() {
            return Ok(custom);
        }
        Ok(json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "All tests preserved and expanded."
            },
            "within_task_scope": true
        }))
    }

    async fn launch_structured_turn(
        &self,
        req: &order_up_adapters::paseo::LaunchStructuredTurnRequest,
    ) -> AdapterResult<order_up_adapters::paseo::StructuredTurnResult> {
        if req.role != "discovery" {
            return Err(AdapterError::refused(None, "unsupported auxiliary turn"));
        }
        assert!(matches!(req.mode.as_str(), "read-only" | "plan"));
        assert!(req.schema_path.is_file());
        assert!(req
            .cwd
            .ends_with(format!("{}/1/review/{}", req.run_id, req.session)));
        assert!(req.cwd.join("src/other.rs").is_file());
        let pr = if req.prompt.contains("\"18\":") {
            18
        } else {
            17
        };
        self.review_prompts.lock().unwrap().push(req.prompt.clone());
        Ok(order_up_adapters::paseo::StructuredTurnResult {
            agent_id: Some(Uuid::new_v4()),
            payload: json!({"structuredOutput":{"findings":[{
                "pr":pr, "original":{"integration":"first","file":"src/first.rs","line":1},
                "peers":[{"integration":"other","file":"src/other.rs","line":1}],
                "cause":"The other client still accepts blank IDs.",
                "fix":"Reject empty IDs before the request.", "test":"Send an empty ID and expect a validation error."
            }]}}),
        })
    }

    async fn launch_builder_watcher(
        &self,
        _req: &order_up_adapters::paseo::LaunchWatcherRequest,
    ) -> AdapterResult<order_up_adapters::paseo::WatcherSessionResult> {
        self.watcher_calls.fetch_add(1, Ordering::SeqCst);
        let payload = self
            .watcher_verdict
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| {
                json!({
                    "status": "healthy",
                    "summary": "Builder is flowing smoothly.",
                    "bottlenecks": [],
                    "remediations": [],
                    "proposed_issues": [],
                    "escalations": []
                })
            });
        Ok(order_up_adapters::paseo::WatcherSessionResult {
            agent_id: Some(Uuid::new_v4()),
            payload,
        })
    }

    async fn archive_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
        self.archived_agents.lock().unwrap().push(agent_id);
        Ok(())
    }
}

type TargetGate = (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);

struct MockVerifier {
    pass: bool,
    fail_phase: Option<String>,
    fail_calls: Mutex<BTreeSet<usize>>,
    error_calls: Mutex<BTreeMap<usize, String>>,
    refusal_calls: Mutex<BTreeMap<usize, String>>,
    fail_if_file: Mutex<Option<String>>,
    delay_ms: u64,
    slow_if_file: Mutex<Option<(String, u64)>>,
    slow_started: Mutex<Option<Arc<tokio::sync::Notify>>>,
    on_run_started: Mutex<Option<Arc<tokio::sync::Notify>>>,
    block_until_cancelled: AtomicBool,
    target_gates: Mutex<BTreeMap<String, TargetGate>>,
    verification_gate: Mutex<Option<TargetGate>>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    cancelled_calls: AtomicUsize,
    probe_calls: AtomicUsize,
    probe_ready: AtomicBool,
    calls: Mutex<Vec<(String, Vec<String>)>>,
    requests: Mutex<Vec<VerifierRequest>>,
    task_kinds: Mutex<Vec<Option<String>>>,
    suppress_phase_evidence: bool,
    enforce_integrity_policy: bool,
}

impl MockVerifier {
    fn new(pass: bool) -> Self {
        Self {
            pass,
            fail_phase: None,
            fail_calls: Mutex::new(BTreeSet::new()),
            error_calls: Mutex::new(BTreeMap::new()),
            refusal_calls: Mutex::new(BTreeMap::new()),
            fail_if_file: Mutex::new(None),
            delay_ms: 0,
            slow_if_file: Mutex::new(None),
            slow_started: Mutex::new(None),
            on_run_started: Mutex::new(None),
            block_until_cancelled: AtomicBool::new(false),
            target_gates: Mutex::new(BTreeMap::new()),
            verification_gate: Mutex::new(None),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            cancelled_calls: AtomicUsize::new(0),
            probe_calls: AtomicUsize::new(0),
            probe_ready: AtomicBool::new(true),
            calls: Mutex::new(Vec::new()),
            requests: Mutex::new(Vec::new()),
            task_kinds: Mutex::new(Vec::new()),
            suppress_phase_evidence: false,
            enforce_integrity_policy: false,
        }
    }

    fn enforcing_integrity_policy() -> Self {
        let mut v = Self::new(true);
        v.enforce_integrity_policy = true;
        v
    }

    fn blocking_until_cancelled(started: Arc<tokio::sync::Notify>) -> Self {
        let v = Self::new(true);
        *v.on_run_started.lock().unwrap() = Some(started);
        v.block_until_cancelled.store(true, Ordering::SeqCst);
        v
    }

    fn with_target_gate(
        self,
        target_id: &str,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    ) -> Self {
        self.target_gates
            .lock()
            .unwrap()
            .insert(target_id.to_owned(), (started, release));
        self
    }

    fn with_verification_gate(
        self,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    ) -> Self {
        *self.verification_gate.lock().unwrap() = Some((started, release));
        self
    }

    fn without_phase_evidence() -> Self {
        let mut v = Self::new(true);
        v.suppress_phase_evidence = true;
        v
    }

    fn failing_phase(phase: &str) -> Self {
        let mut v = Self::new(true);
        v.fail_phase = Some(phase.to_owned());
        v
    }

    fn failing_calls(call_numbers: &[usize]) -> Self {
        let v = Self::new(true);
        *v.fail_calls.lock().unwrap() = call_numbers.iter().copied().collect();
        v
    }

    fn erroring_calls(call_numbers: &[usize], message: &str) -> Self {
        let v = Self::new(true);
        *v.error_calls.lock().unwrap() = call_numbers
            .iter()
            .copied()
            .map(|n| (n, message.to_owned()))
            .collect();
        v
    }

    fn refusing_calls(call_numbers: &[usize], message: &str) -> Self {
        let v = Self::new(true);
        *v.refusal_calls.lock().unwrap() = call_numbers
            .iter()
            .copied()
            .map(|n| (n, message.to_owned()))
            .collect();
        v
    }

    fn with_delay_ms(mut self, ms: u64) -> Self {
        self.delay_ms = ms;
        self
    }

    fn failing_if_file(file: &str) -> Self {
        let v = Self::new(true);
        *v.fail_if_file.lock().unwrap() = Some(file.to_owned());
        v
    }

    fn with_slow_if_file(self, file: &str, ms: u64) -> Self {
        *self.slow_if_file.lock().unwrap() = Some((file.to_owned(), ms));
        self
    }

    fn with_fail_after_slow_starts(self) -> Self {
        *self.slow_started.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
        self
    }
}

#[async_trait]
impl Verifier for MockVerifier {
    async fn probe(&self, _probe_name: &str) -> AdapterResult<Option<Value>> {
        self.probe_calls.fetch_add(1, Ordering::SeqCst);
        if self.probe_ready.load(Ordering::SeqCst) {
            Ok(Some(json!({ "protocol": 2, "stages": true })))
        } else {
            Ok(None)
        }
    }

    async fn run(
        &self,
        request: &VerifierRequest,
        _log_path: &Path,
        _limits: VerifierLimits,
        cancel: CancellationToken,
    ) -> AdapterResult<VerificationOutcome> {
        let now_in = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now_in, Ordering::SeqCst);

        let call_num = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((
                request.phase.as_str().to_owned(),
                request.expected_stages.clone(),
            ));
            calls.len()
        };
        self.requests.lock().unwrap().push(request.clone());
        self.task_kinds.lock().unwrap().push(
            request
                .payload
                .get("task_kind")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
        );

        let bundle_path = request
            .payload
            .get("bundle")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let matched_slow_file = self
            .slow_if_file
            .lock()
            .unwrap()
            .clone()
            .and_then(|(path, ms)| {
                bundle_path
                    .as_deref()
                    .filter(|bp| bundle_contains_file(bp, &request.head, &path))
                    .map(|_| ms)
            });
        let extra_delay = matched_slow_file.unwrap_or(self.delay_ms);

        if let Some(notify) = self.on_run_started.lock().unwrap().clone() {
            notify.notify_one();
        }

        if self.block_until_cancelled.load(Ordering::SeqCst) {
            cancel.cancelled().await;
            self.cancelled_calls.fetch_add(1, Ordering::SeqCst);
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            return Err(AdapterError::Cancelled {
                operation: format!("mock verifier {}", request.phase),
            });
        }

        if request.phase == VerifierPhase::Verification {
            let vgate = self.verification_gate.lock().unwrap().clone();
            if let Some((started, release)) = vgate {
                started.notify_one();
                let cancelled = tokio::select! {
                    _ = cancel.cancelled() => true,
                    _ = release.notified() => false,
                };
                if cancelled {
                    self.cancelled_calls.fetch_add(1, Ordering::SeqCst);
                    self.in_flight.fetch_sub(1, Ordering::SeqCst);
                    return Err(AdapterError::Cancelled {
                        operation: format!("mock verifier {}", request.phase),
                    });
                }
            }
        }

        if let Some((started, release)) = request
            .target_id
            .as_deref()
            .and_then(|tid| self.target_gates.lock().unwrap().get(tid).cloned())
        {
            started.notify_one();
            let cancelled = tokio::select! {
                _ = cancel.cancelled() => true,
                _ = release.notified() => false,
            };
            if cancelled {
                self.cancelled_calls.fetch_add(1, Ordering::SeqCst);
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                return Err(AdapterError::Cancelled {
                    operation: format!("mock verifier {}", request.phase),
                });
            }
        }

        if matched_slow_file.is_some() {
            if let Some(notify) = self.slow_started.lock().unwrap().clone() {
                notify.notify_one();
            }
        }

        if extra_delay > 0 {
            let cancelled = tokio::select! {
                _ = cancel.cancelled() => true,
                _ = tokio::time::sleep(Duration::from_millis(extra_delay)) => false,
            };
            if cancelled {
                self.cancelled_calls.fetch_add(1, Ordering::SeqCst);
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                return Err(AdapterError::Cancelled {
                    operation: format!("mock verifier {}", request.phase),
                });
            }
        }

        if let Some(msg) = self.refusal_calls.lock().unwrap().get(&call_num).cloned() {
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            return Err(AdapterError::refused(None, msg));
        }
        if let Some(msg) = self.error_calls.lock().unwrap().get(&call_num).cloned() {
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            return Err(AdapterError::unavailable(msg));
        }
        if self.enforce_integrity_policy {
            let task_kind = request.payload.get("task_kind").and_then(Value::as_str);
            let bp = bundle_path
                .as_deref()
                .expect("enforcing MockVerifier requires payload.bundle");
            let base_sha = request
                .payload
                .get("base")
                .and_then(Value::as_str)
                .expect("enforcing MockVerifier requires payload.base");
            let tmp = TempDir::new().unwrap();
            git_cmd(tmp.path(), &["init", "-q"]);
            git_cmd(tmp.path(), &["bundle", "unbundle", bp]);
            let raw_out = Command::new("git")
                .current_dir(tmp.path())
                .args([
                    "diff",
                    "--raw",
                    "--no-renames",
                    "-z",
                    base_sha,
                    &request.head,
                ])
                .output()
                .unwrap();
            assert!(
                raw_out.status.success(),
                "mock verifier diff --raw failed: {}",
                String::from_utf8_lossy(&raw_out.stderr)
            );
            let entries = order_up_controller::integrity::parse_git_diff_raw_z(
                &String::from_utf8_lossy(&raw_out.stdout),
            )
            .unwrap();
            let violations = order_up_controller::integrity::protected_diff_entries_for_task(
                &entries, task_kind,
            );
            if !violations.is_empty() {
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                return Err(AdapterError::refused(
                    None,
                    format!(
                        "Verification policy changes require manual review: {}",
                        violations.join(", ")
                    ),
                ));
            }
        }

        let fail_on_file = self
            .fail_if_file
            .lock()
            .unwrap()
            .clone()
            .is_some_and(|path| {
                bundle_path
                    .as_deref()
                    .is_some_and(|bp| bundle_contains_file(bp, &request.head, &path))
            });
        if fail_on_file && matched_slow_file.is_none() {
            let slow_notify = self.slow_started.lock().unwrap().clone();
            if let Some(notify) = slow_notify {
                let _ = tokio::time::timeout(Duration::from_secs(5), notify.notified()).await;
            }
        }
        let fail_on_num = self.fail_calls.lock().unwrap().contains(&call_num);
        let should_fail = !self.pass
            || fail_on_num
            || fail_on_file
            || self
                .fail_phase
                .as_deref()
                .is_some_and(|p| p == request.phase.as_str());
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if !should_fail {
            let regression_proof = if !self.suppress_phase_evidence
                && request.phase == VerifierPhase::RegressionProof
            {
                Some(RegressionProofEvidence {
                    test: request
                        .payload
                        .get("regression_test")
                        .and_then(Value::as_str)
                        .unwrap_or("regression_test")
                        .to_owned(),
                    workspace: request
                        .payload
                        .get("regression_workspace")
                        .and_then(Value::as_str)
                        .unwrap_or(".")
                        .to_owned(),
                    baseline_outcome: "failed".to_owned(),
                    candidate_outcome: "passed".to_owned(),
                    overlay_paths: vec!["tests/regression_test.rs".to_owned()],
                })
            } else {
                None
            };
            let bootstrap_verify = if !self.suppress_phase_evidence
                && request.phase == VerifierPhase::BootstrapVerify
            {
                Some(BootstrapVerifyEvidence {
                    manifest_hash:
                        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                            .to_owned(),
                    stage_keys: vec!["unit".to_owned()],
                    browser_criteria: vec!["home".to_owned()],
                    skill_paths: vec![".agents/skills/verify-demo/SKILL.md".to_owned()],
                    pillars: vec![
                        "launch".to_owned(),
                        "doctor".to_owned(),
                        "drive".to_owned(),
                        "evidence".to_owned(),
                        "cleanup".to_owned(),
                    ],
                })
            } else {
                None
            };
            let acceptance_tests =
                if !self.suppress_phase_evidence && request.phase == VerifierPhase::Verification {
                    request
                        .payload
                        .get("acceptance_tests")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(|name| (name.to_owned(), "pass".to_owned()))
                                .collect()
                        })
                        .unwrap_or_default()
                } else {
                    BTreeMap::new()
                };
            Ok(VerificationOutcome::Passed(Some(VerificationEvidence {
                head: request.head.clone(),
                phase: request.phase,
                passed: true,
                failed_stage: None,
                tail: "all checks green".to_owned(),
                part: None,
                peak_bytes: Some(128 * 1024 * 1024),
                staging_observed_at: None,
                browser_error: None,
                browser: None,
                browser_checkout: None,
                skipped_stages: Vec::new(),
                phase_durations_ms: BTreeMap::new(),
                skipped_phases: Vec::new(),
                regression_proof,
                bootstrap_verify,
                acceptance_tests,
                artifact_sha256: None,
                timings_ms: BTreeMap::new(),
            })))
        } else {
            let failed_stage = request
                .expected_stages
                .first()
                .cloned()
                .unwrap_or_else(|| "unit".to_owned());
            Ok(VerificationOutcome::StageFailed(VerificationEvidence {
                head: request.head.clone(),
                phase: request.phase,
                passed: false,
                failed_stage: Some(failed_stage),
                tail: "test billing::test_rounding ... FAILED\nassertion failed: expected 4 got 5"
                    .to_owned(),
                part: None,
                peak_bytes: Some(64 * 1024 * 1024),
                staging_observed_at: None,
                browser_error: None,
                browser: None,
                browser_checkout: None,
                skipped_stages: Vec::new(),
                phase_durations_ms: BTreeMap::new(),
                skipped_phases: Vec::new(),
                regression_proof: None,
                bootstrap_verify: None,
                acceptance_tests: BTreeMap::new(),
                artifact_sha256: None,
                timings_ms: BTreeMap::new(),
            }))
        }
    }
}

type AfterMergeHook = Arc<dyn Fn(u64) + Send + Sync>;
/// One scripted `merge_pr` attempt: may mutate the fake forge, then optionally refuse.
type MergeScript = Box<dyn FnMut() -> Option<AdapterError> + Send>;

enum DraftRace {
    AfterStatus(String),
    DuringCreate,
    Restored,
}

struct MockGitHub {
    open_pr_scans: AtomicUsize,
    pr_state: Mutex<PullRequestState>,
    lose_pr_reply: AtomicBool,
    fail_comment: AtomicBool,
    cancel_on_view: Mutex<Option<(Arc<OrderUpWriteDb>, String)>>,
    draft_race: Mutex<Option<DraftRace>>,
    created_prs: Mutex<Vec<String>>,
    created_pr_bodies: Mutex<Vec<String>>,
    statuses: Mutex<Vec<(String, String)>>,
    head_sha: Mutex<String>,
    ci_report: Mutex<RequiredCiReport>,
    commit_checks_report: Mutex<CommitChecksReport>,
    commit_checks_fail: AtomicBool,
    owner_review_summary: Mutex<OwnerReviewSummary>,
    flaky_matches: Mutex<Vec<FlakyTestMatch>>,
    bare_repo: Mutex<Option<PathBuf>>,
    bare_repos: Mutex<BTreeMap<String, PathBuf>>,
    squash_merge: AtomicBool,
    landing_prs: Mutex<BTreeMap<u64, LandingPrInfo>>,
    merged_prs: Mutex<Vec<(u64, String)>>,
    merge_methods: Mutex<Vec<PrMergeMethod>>,
    merge_bodies: Mutex<Vec<Option<String>>>,
    comments: Mutex<Vec<(u64, String)>>,
    base_updates: Mutex<Vec<(u64, String)>>,
    ready_prs: Mutex<Vec<(u64, String)>>,
    updated_pr_bodies: Mutex<Vec<(u64, String)>>,
    read_only_writes: AtomicBool,
    set_status_calls: AtomicUsize,
    set_status_fail_calls: Mutex<BTreeSet<usize>>,
    inspect_pr_calls: AtomicUsize,
    inspect_pr_refusal_calls: Mutex<BTreeMap<usize, String>>,
    inspect_pr_transient_calls: Mutex<BTreeMap<usize, String>>,
    after_merge: Mutex<Option<AfterMergeHook>>,
    merge_script: Mutex<std::collections::VecDeque<MergeScript>>,
    merge_attempts: AtomicUsize,
}

impl MockGitHub {
    fn new() -> Self {
        Self {
            open_pr_scans: AtomicUsize::new(0),
            pr_state: Mutex::new(PullRequestState::Open),
            lose_pr_reply: AtomicBool::new(false),
            fail_comment: AtomicBool::new(false),
            cancel_on_view: Mutex::new(None),
            draft_race: Mutex::new(None),
            created_prs: Mutex::new(Vec::new()),
            created_pr_bodies: Mutex::new(Vec::new()),
            statuses: Mutex::new(Vec::new()),
            head_sha: Mutex::new(String::new()),
            ci_report: Mutex::new(RequiredCiReport::default()),
            commit_checks_report: Mutex::new(CommitChecksReport::default()),
            commit_checks_fail: AtomicBool::new(false),
            owner_review_summary: Mutex::new(OwnerReviewSummary::default()),
            flaky_matches: Mutex::new(Vec::new()),
            bare_repo: Mutex::new(None),
            bare_repos: Mutex::new(BTreeMap::new()),
            squash_merge: AtomicBool::new(false),
            landing_prs: Mutex::new(BTreeMap::new()),
            merged_prs: Mutex::new(Vec::new()),
            merge_methods: Mutex::new(Vec::new()),
            merge_bodies: Mutex::new(Vec::new()),
            comments: Mutex::new(Vec::new()),
            base_updates: Mutex::new(Vec::new()),
            ready_prs: Mutex::new(Vec::new()),
            updated_pr_bodies: Mutex::new(Vec::new()),
            read_only_writes: AtomicBool::new(false),
            set_status_calls: AtomicUsize::new(0),
            set_status_fail_calls: Mutex::new(BTreeSet::new()),
            inspect_pr_calls: AtomicUsize::new(0),
            inspect_pr_refusal_calls: Mutex::new(BTreeMap::new()),
            inspect_pr_transient_calls: Mutex::new(BTreeMap::new()),
            after_merge: Mutex::new(None),
            merge_script: Mutex::new(std::collections::VecDeque::new()),
            merge_attempts: AtomicUsize::new(0),
        }
    }

    fn bare_repo_for(&self, repository: &str) -> Option<PathBuf> {
        let lower = repository.to_ascii_lowercase();
        self.bare_repos
            .lock()
            .unwrap()
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&lower))
            .map(|(_, v)| v.clone())
            .or_else(|| self.bare_repo.lock().unwrap().clone())
    }
}

#[async_trait]
impl GitHub for MockGitHub {
    fn is_read_only_for(&self, _repository: &str) -> bool {
        self.read_only_writes.load(Ordering::SeqCst)
    }

    async fn commit_checks(
        &self,
        _repository: &str,
        head: &str,
    ) -> AdapterResult<CommitChecksReport> {
        if self.commit_checks_fail.load(Ordering::SeqCst) {
            return Err(AdapterError::unavailable("commit checks unavailable"));
        }
        let mut report = self.commit_checks_report.lock().unwrap().clone();
        for run in report.actions_runs.values_mut() {
            run.head_sha = head.to_owned();
        }
        Ok(report)
    }

    async fn view_pr(&self, url: &str) -> AdapterResult<PullRequestView> {
        let cancel = self.cancel_on_view.lock().unwrap().take();
        if let Some((db, run_id)) = cancel {
            db.request_cancel(run_id).await.unwrap();
        }
        let state = *self.pr_state.lock().unwrap();
        let now = OffsetDateTime::now_utc();
        Ok(PullRequestView {
            url: url.to_owned(),
            state,
            created_at: Some(now),
            merged_at: (state == PullRequestState::Merged).then_some(now),
            closed_at: (state == PullRequestState::Closed).then_some(now),
            head_ref_oid: self.head_sha.lock().unwrap().clone(),
        })
    }

    async fn fetch_pr_lifecycle(
        &self,
        repository: &str,
        number: u64,
        observed_at: OffsetDateTime,
    ) -> AdapterResult<PrLifecycleReceipt> {
        let state = *self.pr_state.lock().unwrap();
        Ok(PrLifecycleReceipt {
            repository: repository.to_owned(),
            number,
            opened_at: observed_at,
            merged_at: (state == PullRequestState::Merged).then_some(observed_at),
            closed_at: (state == PullRequestState::Closed).then_some(observed_at),
            url: format!("https://github.com/{repository}/pull/{number}"),
            observed_at,
        })
    }

    async fn find_branch_pr(
        &self,
        repository: &str,
        base_ref: &str,
        branch: &str,
        head: &str,
    ) -> AdapterResult<Option<BranchPrMatch>> {
        if self.lose_pr_reply.load(Ordering::SeqCst) || self.draft_race.lock().unwrap().is_some() {
            if let Some(url) = self.created_prs.lock().unwrap().first() {
                assert_eq!(repository, "example/demo");
                assert_eq!(base_ref, "main");
                let bare = self.bare_repo_for(repository).unwrap();
                if git_stdout(&bare, &["rev-parse", &format!("refs/heads/{branch}")]) != head {
                    return Err(AdapterError::conflict(None, "draft head changed"));
                }
                return Ok(Some(BranchPrMatch {
                    url: url.clone(),
                    number: 42,
                    state: PullRequestState::Open,
                }));
            }
        }
        Ok(None)
    }

    async fn list_open_order_up_prs(&self, _repository: &str) -> AdapterResult<Vec<OpenOrderUpPr>> {
        self.open_pr_scans.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }

    async fn create_draft_pr(&self, req: &CreateDraftPrRequest) -> AdapterResult<String> {
        if matches!(
            *self.draft_race.lock().unwrap(),
            Some(DraftRace::DuringCreate)
        ) {
            let bare = self.bare_repo_for(&req.repository).unwrap();
            git_cmd(
                &bare,
                &[
                    "update-ref",
                    &format!("refs/heads/{}", req.head_branch),
                    "main",
                ],
            );
        }
        let url = format!("https://github.com/{}/pull/42", req.repository);
        register_open_pr(self, 42, &req.head_branch, "");
        self.landing_prs
            .lock()
            .unwrap()
            .get_mut(&42)
            .unwrap()
            .is_draft = true;
        self.created_prs.lock().unwrap().push(url.clone());
        let body = std::fs::read_to_string(&req.body_file).unwrap_or_default();
        self.created_pr_bodies.lock().unwrap().push(body);
        if self.lose_pr_reply.load(Ordering::SeqCst) {
            return Err(AdapterError::unavailable(
                "lost response after draft creation",
            ));
        }
        let head_oid = self
            .bare_repo_for(&req.repository)
            .and_then(|bare| {
                Command::new("git")
                    .current_dir(&bare)
                    .args([
                        "rev-parse",
                        "--verify",
                        &format!("refs/heads/{}", req.head_branch),
                    ])
                    .output()
                    .ok()
                    .filter(|o| o.status.success())
                    .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
            })
            .unwrap_or_else(|| self.head_sha.lock().unwrap().clone());
        self.landing_prs
            .lock()
            .unwrap()
            .entry(42)
            .or_insert_with(|| LandingPrInfo {
                url: url.clone(),
                number: 42,
                state: PullRequestState::Open,
                is_draft: true,
                is_cross_repository: Some(false),
                head_ref_name: req.head_branch.clone(),
                base_ref_name: req.base_branch.clone(),
                head_ref_oid: head_oid,
                mergeable: "MERGEABLE".to_owned(),
                merge_state_status: "CLEAN".to_owned(),
                review_decision: None,
                checks: LandingChecksSummary {
                    passed: 1,
                    pending: 0,
                    failed: Vec::new(),
                },
                changed_files: None,
                additions: None,
                deletions: None,
                files: Vec::new(),
                files_truncated: false,
                all_commits_signed: Some(true),
                unresolved_review_threads: Some(0),
                squash_commit_body: None,
            });
        Ok(url)
    }

    async fn set_commit_status(
        &self,
        repository: &str,
        head: &str,
        state: &str,
        _context: &str,
        _description: &str,
    ) -> AdapterResult<()> {
        let call_num = self.set_status_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if self
            .set_status_fail_calls
            .lock()
            .unwrap()
            .contains(&call_num)
        {
            return Err(AdapterError::unavailable(
                "transient GitHub commit status 503",
            ));
        }
        *self.head_sha.lock().unwrap() = head.to_owned();
        if let Some(DraftRace::AfterStatus(branch)) = &*self.draft_race.lock().unwrap() {
            let bare = self.bare_repo_for(repository).unwrap();
            git_cmd(
                &bare,
                &["update-ref", &format!("refs/heads/{branch}"), "main", head],
            );
        }
        self.statuses
            .lock()
            .unwrap()
            .push((head.to_owned(), state.to_owned()));
        Ok(())
    }

    async fn required_ci_checks(
        &self,
        _repository: &str,
        _number: u64,
        _head: &str,
    ) -> AdapterResult<RequiredCiReport> {
        Ok(self.ci_report.lock().unwrap().clone())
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
        Ok(self.owner_review_summary.lock().unwrap().clone())
    }

    async fn investigate_flaky_rerun(
        &self,
        _repository: &str,
        _head: &str,
        _check: &CheckRunSummary,
    ) -> AdapterResult<Vec<FlakyTestMatch>> {
        Ok(self.flaky_matches.lock().unwrap().clone())
    }

    async fn inspect_pr_for_landing(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<LandingPrInfo> {
        let call_num = self.inspect_pr_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(msg) = self
            .inspect_pr_refusal_calls
            .lock()
            .unwrap()
            .get(&call_num)
            .cloned()
        {
            return Err(AdapterError::refused(Some(403), msg));
        }
        if let Some(msg) = self
            .inspect_pr_transient_calls
            .lock()
            .unwrap()
            .get(&call_num)
            .cloned()
        {
            return Err(AdapterError::unavailable(msg));
        }
        let mut info = self
            .landing_prs
            .lock()
            .unwrap()
            .get(&number)
            .cloned()
            .ok_or_else(|| AdapterError::malformed(format!("PR #{number} not registered")))?;
        if info.state == PullRequestState::Open {
            if let Some(bare) = self.bare_repo_for(repository) {
                let ref_name = format!("refs/heads/{}", info.head_ref_name);
                let out = Command::new("git")
                    .current_dir(&bare)
                    .args(["rev-parse", "--verify", &ref_name])
                    .output();
                if let Ok(o) = out {
                    if o.status.success() {
                        let sha = String::from_utf8_lossy(&o.stdout).trim().to_owned();
                        if !sha.is_empty() {
                            info.head_ref_oid = sha;
                        }
                    }
                }
            }
        }
        Ok(info)
    }

    async fn merge_pr(
        &self,
        repository: &str,
        number: u64,
        expected_head: &str,
        method: PrMergeMethod,
        commit_body: Option<&str>,
    ) -> AdapterResult<()> {
        self.merge_attempts.fetch_add(1, Ordering::SeqCst);
        let scripted = self.merge_script.lock().unwrap().pop_front();
        if let Some(mut step) = scripted {
            if let Some(err) = step() {
                return Err(err);
            }
        }
        self.merge_methods.lock().unwrap().push(method);
        self.merge_bodies
            .lock()
            .unwrap()
            .push(commit_body.map(ToOwned::to_owned));
        let bare = self.bare_repo_for(repository);
        let mut prs = self.landing_prs.lock().unwrap();
        let pr = prs
            .get_mut(&number)
            .ok_or_else(|| AdapterError::malformed(format!("PR #{number} not registered")))?;
        if let Some(ref bare_path) = bare {
            let ref_name = format!("refs/heads/{}", pr.head_ref_name);
            let live_head = git_stdout(bare_path, &["rev-parse", "--verify", &ref_name]);
            if live_head != expected_head {
                return Err(AdapterError::malformed(format!(
                    "head mismatch for PR #{number}: expected {expected_head}, live {live_head}"
                )));
            }
            let base_ref = format!("refs/heads/{}", pr.base_ref_name);
            if self.squash_merge.load(Ordering::SeqCst) {
                let base_tip = git_stdout(bare_path, &["rev-parse", "--verify", &base_ref]);
                let tree = git_stdout(
                    bare_path,
                    &["rev-parse", &format!("{expected_head}^{{tree}}")],
                );
                let squash_sha = git_stdout(
                    bare_path,
                    &[
                        "commit-tree",
                        &tree,
                        "-p",
                        &base_tip,
                        "-m",
                        &format!("Squash merge PR #{number}"),
                    ],
                );
                git_cmd(bare_path, &["update-ref", &base_ref, &squash_sha]);
            } else {
                git_cmd(bare_path, &["update-ref", &base_ref, expected_head]);
            }
        }
        pr.state = PullRequestState::Merged;
        pr.head_ref_oid = expected_head.to_owned();
        drop(prs);
        self.merged_prs
            .lock()
            .unwrap()
            .push((number, expected_head.to_owned()));
        let hook = self.after_merge.lock().unwrap().clone();
        if let Some(cb) = hook {
            cb(number);
        }
        Ok(())
    }

    async fn open_pr_for_head_branch(
        &self,
        _repository: &str,
        branch: &str,
    ) -> AdapterResult<Option<u64>> {
        Ok(self
            .landing_prs
            .lock()
            .unwrap()
            .values()
            .find(|p| p.state == PullRequestState::Open && p.head_ref_name == branch)
            .map(|p| p.number))
    }

    async fn update_pr_base(
        &self,
        _repository: &str,
        number: u64,
        base: &str,
    ) -> AdapterResult<()> {
        let mut prs = self.landing_prs.lock().unwrap();
        let pr = prs
            .get_mut(&number)
            .ok_or_else(|| AdapterError::malformed(format!("PR #{number} not registered")))?;
        pr.base_ref_name = base.to_owned();
        self.base_updates
            .lock()
            .unwrap()
            .push((number, base.to_owned()));
        Ok(())
    }

    async fn mark_pr_ready(
        &self,
        _repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> AdapterResult<()> {
        if self.read_only_writes.load(Ordering::SeqCst) {
            return Err(AdapterError::refused(
                Some(403),
                "GitHub HTTP client is configured read-only; cannot mark pull request ready for review.",
            ));
        }
        if let Some(pr) = self.landing_prs.lock().unwrap().get_mut(&number) {
            pr.is_draft = false;
        }
        self.ready_prs
            .lock()
            .unwrap()
            .push((number, expected_head_sha.to_owned()));
        Ok(())
    }

    async fn draft_body(
        &self,
        repo: &str,
        number: u64,
        branch: &str,
        base: &str,
        head: &str,
    ) -> AdapterResult<String> {
        let prs = self.landing_prs.lock().unwrap();
        let draft = prs.get(&number).unwrap();
        if !draft.is_draft
            || draft.head_ref_oid != head
            || draft.head_ref_name != branch
            || draft.base_ref_name != base
            || repo != "example/demo"
        {
            return Err(AdapterError::refused(None, "Draft changed"));
        }
        Ok(self
            .updated_pr_bodies
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(n, _)| *n == number)
            .map(|(_, body)| body.clone())
            .unwrap_or_else(|| "Guide\nWait for #5\nChecks passed".into()))
    }

    async fn update_pr_body(
        &self,
        _repository: &str,
        number: u64,
        body: &str,
    ) -> AdapterResult<()> {
        if self.read_only_writes.load(Ordering::SeqCst) {
            return Err(AdapterError::refused(
                Some(403),
                "GitHub HTTP client is configured read-only; cannot update pull request body.",
            ));
        }
        self.updated_pr_bodies
            .lock()
            .unwrap()
            .push((number, body.to_owned()));
        Ok(())
    }

    async fn comment_pr(&self, _repository: &str, number: u64, body: &str) -> AdapterResult<()> {
        if self.fail_comment.load(Ordering::SeqCst) {
            return Err(AdapterError::unavailable("comment transport failure"));
        }
        self.comments
            .lock()
            .unwrap()
            .push((number, body.to_owned()));
        Ok(())
    }
}

struct CapturingChannel {
    sent: Mutex<Vec<Notification>>,
}

impl CapturingChannel {
    fn new() -> Self {
        Self {
            sent: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl NotifyChannel for CapturingChannel {
    fn name(&self) -> &'static str {
        "test-push"
    }

    fn capabilities(&self) -> &'static [Capability] {
        &[Capability::Push]
    }

    async fn notify(
        &self,
        _person: &str,
        item: &Notification,
        _link: Option<&str>,
    ) -> AdapterResult<bool> {
        self.sent.lock().unwrap().push(item.clone());
        Ok(true)
    }
}

// ---------------------------------------------------------------------------
// Harness Setup
// ---------------------------------------------------------------------------

// Keep SQLite's synchronous WAL commits off the build volume when possible.
// Git fixtures stay in the standard temp directory because discovery uses
// local clones that need to hard-link objects into a separate review checkout.
fn pipeline_db_dir() -> TempDir {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::PermissionsExt;
        let shm = Path::new("/dev/shm");
        if !order_up_controller::worktree_hygiene::is_disk_pressure(shm, 256 * 1024 * 1024) {
            if let Ok(dir) = tempfile::Builder::new()
                .permissions(std::fs::Permissions::from_mode(0o700))
                .tempdir_in(shm)
            {
                return dir;
            }
        }
    }
    TempDir::new().expect("create temporary pipeline fixture")
}

struct TestHarness {
    _tmp: TempDir,
    bare_repo: PathBuf,
    state_dir: PathBuf,
    metrics_path: PathBuf,
    controller: Controller,
    db: Arc<OrderUpWriteDb>,
    writer: Writer,
    tracker: Arc<MockTracker>,
    github: Arc<MockGitHub>,
    paseo: Arc<MockPaseo>,
    verifier: Arc<MockVerifier>,
    _channel: Arc<CapturingChannel>,
    db_path: PathBuf,
    _db_dir: TempDir,
}

async fn setup_harness(behavior: CoderBehavior, verifier_passes: bool) -> TestHarness {
    setup_harness_custom(behavior, MockVerifier::new(verifier_passes), None).await
}

async fn setup_harness_custom(
    behavior: CoderBehavior,
    verifier: MockVerifier,
    manifest: Option<&str>,
) -> TestHarness {
    setup_harness_with_batch_size(behavior, verifier, manifest, 1).await
}

async fn setup_harness_with_batch_size(
    behavior: CoderBehavior,
    verifier: MockVerifier,
    manifest: Option<&str>,
    land_batch_size: usize,
) -> TestHarness {
    setup_harness_with_land_config(behavior, verifier, manifest, land_batch_size, 1).await
}

async fn setup_harness_with_land_config(
    behavior: CoderBehavior,
    verifier: MockVerifier,
    manifest: Option<&str>,
    land_batch_size: usize,
    land_speculative_lanes: usize,
) -> TestHarness {
    setup_harness_full(
        behavior,
        verifier,
        manifest,
        land_batch_size,
        land_speculative_lanes,
        0,
    )
    .await
}

async fn setup_harness_full(
    behavior: CoderBehavior,
    verifier: MockVerifier,
    manifest: Option<&str>,
    land_batch_size: usize,
    land_speculative_lanes: usize,
    land_coalesce_secs: u64,
) -> TestHarness {
    setup_harness_with_config(
        behavior,
        verifier,
        manifest,
        land_batch_size,
        land_speculative_lanes,
        land_coalesce_secs,
        |_| {},
    )
    .await
}

async fn setup_harness_with_config(
    behavior: CoderBehavior,
    verifier: MockVerifier,
    manifest: Option<&str>,
    land_batch_size: usize,
    land_speculative_lanes: usize,
    land_coalesce_secs: u64,
    customize: impl FnOnce(&mut ControllerConfig),
) -> TestHarness {
    let tmp = TempDir::new().unwrap();
    let bare = match manifest {
        Some(m) => create_bare_seed_repo_with_manifest(tmp.path(), m),
        None => create_bare_seed_repo(tmp.path()),
    };
    let state_dir = tmp.path().join("state");
    let inputs_dir = state_dir.join("inputs");
    std::fs::create_dir_all(&inputs_dir).unwrap();

    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual merge and rollout."
auto_open_pr = false
"#,
    )
    .unwrap();

    let rollouts_prom = tmp.path().join("rollouts.prom");
    std::fs::write(
        &rollouts_prom,
        r#"lab_autodeploy_deployed_info{app="demo",revision="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"} 1
lab_autodeploy_rollout_started_timestamp_seconds{app="demo",revision="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"} 1796839900
lab_autodeploy_rollout_completed_timestamp_seconds{app="demo",revision="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"} 1796839942.5
lab_autodeploy_rollout_duration_seconds{app="demo",revision="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"} 42.5
"#,
    )
    .unwrap();

    let deployment_sources_file = tmp.path().join("deployment-sources.toml");
    std::fs::write(
        &deployment_sources_file,
        format!(
            r#"version = 1

[sources.demo-prod]
path = "{}"

[bindings.demo-prod]
source = "demo-prod"
target = "demo"
repository = "example/demo"
environment = "production"
apps = ["demo"]
"#,
            rollouts_prom.display()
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
        metrics_path: Some(metrics_path.clone()),
        ntfy: None,
        buzz: None,
        pr_repair_after: BTreeMap::new(),
        repositories,
        projects_file: Some(projects_file),
        deployment_sources_file: Some(deployment_sources_file),
        monitoring_file: None,
        agents_policy_file: None,
        types_dir: None,
        min_free_disk_bytes: 0,
        signing_key: None,
        builder_slot_helper: None,
        tick_seconds: 1,
        land_batch_size,
        land_coalesce_secs,
        land_speculative_lanes,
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
    };
    customize(&mut config);
    let use_sandbox =
        config.remote_verifier == order_up_controller::config::RemoteVerifier::Sandbox;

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
    let paseo = Arc::new(MockPaseo::new(behavior));
    let verifier = Arc::new(verifier);
    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let git = GitOps::new(runner.clone());
    let channel = Arc::new(CapturingChannel::new());

    let deps = ControllerDeps {
        config: Arc::new(config),
        db: db.clone(),
        tracker: tracker.clone(),
        github: github.clone(),
        paseo: paseo.clone(),
        verifier: if use_sandbox {
            sandbox::verifier(db.clone())
        } else {
            verifier.clone()
        },
        git,
        runner,
        channels: vec![channel.clone()],
        inputs_dir: Arc::from(inputs_dir),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    };

    TestHarness {
        _tmp: tmp,
        bare_repo: bare,
        state_dir,
        metrics_path,
        controller: Controller::new(deps),
        db,
        writer,
        tracker,
        github,
        paseo,
        verifier,
        _channel: channel,
        db_path,
        _db_dir: db_dir,
    }
}

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn daily_admission_requires_an_explicit_limit() {
    for cap in [None, Some(6)] {
        let h = setup_harness_with_config(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            None,
            1,
            1,
            0,
            |config| {
                if let Some(limit) = cap {
                    config.limits.max_daily_starts = limit;
                }
            },
        )
        .await;
        let queued = h
            .controller
            .handle_rpc(json!({
                "action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"
            }))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap();
        for _ in 0..6 {
            h.db.record_start(id.to_owned()).await.unwrap();
        }
        let tick = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        if cap.is_some() {
            assert!(tick.dispatched_runs.is_empty());
            assert_eq!(row.stage, "queued");
            assert!(row.summary.contains("Daily limit reached"));
        } else {
            assert_eq!(tick.dispatched_runs, vec![id.to_owned()]);
            assert_eq!(row.stage, "coding");
        }
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn isolated_coder_adopts_lost_launch_reply_and_replayed_dispatch() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    h.paseo.isolate(&h.state_dir);
    h.paseo.lose_launch_reply.store(true, Ordering::SeqCst);
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"
        }))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let original = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    for _ in 0..2 {
        h.controller
            .pipeline_context()
            .step_run(&original, CancellationToken::new())
            .await
            .unwrap();
        let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        assert_eq!(run.stage, "coding", "{}", run.summary);
        let row = h.db.coding_session(id, 1).await.unwrap().unwrap();
        let assignments =
            h.db.rounds_for_run_kind(id, "coder_assignment")
                .await
                .unwrap();
        let detail: Value =
            serde_json::from_str(assignments[0].detail.as_deref().unwrap()).unwrap();
        let route = &detail["routing"];
        assert_eq!(route["version"], 1);
        assert_eq!(route["shadow"]["model"], "first_full_failure_beta_v1");
        assert!(route["shadow"].get("recommended_index").is_none());
        assert_eq!(route["reason"], "priority");
        assert_eq!(route["selected_index"], 0);
        assert_eq!(route["candidates"][0]["model"], row.model);
        assert!(route["candidates"][0].get("busy").is_none());
        let cwd = h.state_dir.join(id).join("1/implement").join(row.session);
        assert!(cwd.join("src/lib.rs").is_file());
        assert_eq!(h.paseo.launched.lock().unwrap().len(), 1);
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn full_controller_pipeline_from_queue_to_merged_pr_rollout_metrics_and_forecasts() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    h.paseo.isolate(&h.state_dir);
    let cancel = CancellationToken::new();

    // 1. Acquire exclusive controller lock and verify second lock fails fast.
    let _lock = ControllerLock::acquire(&h.state_dir).unwrap();
    assert!(ControllerLock::acquire(&h.state_dir).is_err());

    // 2. Intake via RPC `queue`.
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    assert_eq!(h.tracker.issue(92, None).await.unwrap().status, "active");

    // 3. Tick 1: queued -> preparing -> coding (clones bare repo, parses .order-up.toml, launches coder).
    let r1 = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    assert_eq!(r1.dispatched_runs, vec![run_id.clone()]);
    assert_eq!(r1.rollouts_collected, 1);
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "coding");

    let session = h.db.coding_session(&run_id, 1).await.unwrap().unwrap();
    let checkout = h
        .state_dir
        .join(&run_id)
        .join("1/implement")
        .join(&session.session);
    assert!(checkout.join("src/lib.rs").is_file());
    let controller_repo = h.state_dir.join("work").join(&run_id).join("1");
    assert!(git_stdout(&controller_repo, &["status", "--porcelain"]).is_empty());
    assert_eq!(git_stdout(&checkout, &["remote"]), "");
    // Verify Prometheus textfile was exported cleanly on first tick.
    let prom_text = std::fs::read_to_string(&h.metrics_path).unwrap();
    assert!(prom_text.contains("kitchen_controller_heartbeat_timestamp_seconds"));

    // 4. Tick 2: coding -> packaging -> verification_queued (stages, checks integrity, bundles).
    let r2 = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    assert_eq!(r2.dispatched_runs, vec![run_id.clone()]);
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert!(!checkout.exists());
    assert_eq!(run.stage, "verification_queued");
    let head = run.head.clone().expect("candidate head recorded");

    // 5. Tick 3: verification_queued -> checking -> review_queued.
    let _ = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "review_queued");

    // 6. Tick 4: review_queued -> reviewing -> ready (independent cross-family reviewer `claude`!).
    let _ = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "ready");
    assert_eq!(
        h.paseo.review_providers.lock().unwrap().as_slice(),
        &["claude".to_owned()],
        "expected cross-family independent reviewer"
    );

    assert_eq!(
        std::fs::read_dir(h.state_dir.join(&run_id).join("1/review"))
            .unwrap()
            .count(),
        0
    );

    // 7. Owner approves publication via RPC `publish` -> publish_queued.
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": head,
        }))
        .await
        .unwrap();
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "publish_queued");

    // 8. Tick 5: publish_queued -> publishing (durable WAL claim) -> pushes branch -> opens draft PR -> pr_open.
    let _ = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "pr_open");
    assert_eq!(
        run.pr_url.as_deref(),
        Some("https://github.com/example/demo/pull/42")
    );
    assert_eq!(h.github.open_pr_scans.load(Ordering::SeqCst), 0);
    assert_eq!(h.github.created_prs.lock().unwrap().len(), 1);
    assert_eq!(h.github.statuses.lock().unwrap().len(), 1);

    // 9. Outbox flush delivered Lific comments and marked them sent.
    let _ = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    assert!(!h.tracker.comments.lock().unwrap().is_empty());

    // 10. Simulate PR merge on GitHub and run `watch_open_prs` -> settles run to `merged`.
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    let reg = order_up_core::config::ProjectRegistry::from_toml_str(
        &std::fs::read_to_string(h._tmp.path().join("projects.toml")).unwrap(),
    )
    .unwrap();
    let settled = order_up_controller::pr_watch::watch_open_prs(
        &h.db,
        h.github.as_ref(),
        h.tracker.as_ref(),
        &reg,
        "operator",
        OffsetDateTime::now_utc(),
    )
    .await
    .unwrap();
    assert_eq!(settled, 1);
    let final_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(final_run.stage, "merged");

    // 11. Verify conservative censored empirical delivery forecaster.
    let points: Vec<ObservationPoint> = (1..=12)
        .map(|i| ObservationPoint {
            endpoint: "merge".to_owned(),
            cohort: "demo".to_owned(),
            subject: format!("sub-{i}"),
            start: 0.0,
            seen: 1000.0 + (i as f64) * 600.0,
            state: "finished".to_owned(),
            end: Some(1000.0 + (i as f64) * 600.0),
            revision: None,
        })
        .collect();
    let dist = compute_distribution(&points, "target", 9_500.0, 10_000.0);
    assert_eq!(dist.finishes, 12);
    assert!(dist.typical.is_some() && dist.upper.is_some());
    assert!(dist.upper.unwrap() >= dist.typical.unwrap());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn integrity_protected_paths_and_verifier_failure_halt_at_needs_you() {
    let cancel = CancellationToken::new();

    // Case A: Candidate removes an existing #[test] without override -> halts at `needs_you`.
    {
        let h = setup_harness(CoderBehavior::RemoveExistingTest, true).await;
        let q = h
            .controller
            .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
            .await
            .unwrap();
        let run_id = q["run_id"].as_str().unwrap().to_owned();
        h.controller.run_tick(cancel.clone(), true).await.unwrap(); // -> coding
        h.controller.run_tick(cancel.clone(), true).await.unwrap(); // -> packaging fails test integrity
        let run =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(run.stage, "needs_you");
        assert!(
            run.summary.contains("TEST_INTEGRITY"),
            "unexpected summary: {}",
            run.summary
        );
        close_writer(h.writer).await;
    }

    // Case B: Candidate edits protected `.order-up.toml` -> halts at `needs_you`.
    {
        let h = setup_harness(CoderBehavior::ModifyProtectedPath, true).await;
        h.paseo.isolate(&h.state_dir);
        let q = h
            .controller
            .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
            .await
            .unwrap();
        let run_id = q["run_id"].as_str().unwrap().to_owned();
        h.controller.run_tick(cancel.clone(), true).await.unwrap(); // -> coding
        h.controller.run_tick(cancel.clone(), true).await.unwrap(); // -> packaging rejects protected path
        let run =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(run.stage, "needs_you");
        assert!(
            run.summary.contains("protected policy paths"),
            "unexpected summary: {}",
            run.summary
        );
        close_writer(h.writer).await;
    }

    // Case C: Verifier stage fails -> halts at `needs_you` with stage name.
    {
        let h = setup_harness(CoderBehavior::AddFeatureAndTest, false).await;
        let q = h
            .controller
            .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
            .await
            .unwrap();
        let run_id = q["run_id"].as_str().unwrap().to_owned();
        h.controller.run_tick(cancel.clone(), true).await.unwrap(); // -> coding
        h.controller.run_tick(cancel.clone(), true).await.unwrap(); // -> verification_queued
        h.controller.run_tick(cancel.clone(), true).await.unwrap(); // -> checking fails -> needs_you
        let run =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(run.stage, "needs_you");
        assert!(
            run.summary.contains("Verification stage `unit` failed"),
            "unexpected summary: {}",
            run.summary
        );
        let markers =
            h.db.rounds_for_run_kind(&run_id, "coder_verification")
                .await
                .unwrap();
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0].outcome.as_deref(), Some("fail"));
        assert!(
            order_up_db::coder_history::has_execution_receipt(h.db.readers(), markers[0].id)
                .await
                .unwrap()
        );
        assert_eq!(markers[0].detail, run.stage_hash);
        assert_eq!(markers[0].head, run.head);
        let rounds = h.db.rounds_for_run_kind(&run_id, "full").await.unwrap();
        let detail: serde_json::Value =
            serde_json::from_str(rounds[0].detail.as_deref().unwrap()).unwrap();
        assert_eq!(detail["tree"].as_str(), Some(run.tree.as_deref().unwrap()));
        assert_eq!(
            detail["stage_hash"].as_str(),
            Some(run.stage_hash.as_deref().unwrap())
        );
        assert_eq!(detail["profile_hash"], run.profile_hash);
        assert_eq!(detail["target_id"], run.target_id);
        assert_eq!(detail["failed_stage"], "unit");
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn pinned_writer_clock_idempotent_outbox_retry_and_atomic_rpc_settings() {
    use std::time::Duration;
    use time::macros::datetime;

    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let cancel = CancellationToken::new();

    // 1. Pinned sole-writer clock governs controller ticks & heartbeat timestamps.
    let pinned = datetime!(2028-06-15 12:34:56 UTC);
    h.db.mutations().clock().pin(Some(pinned));
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let hb =
        h.db.setting_value("heartbeat")
            .await
            .unwrap()
            .and_then(|v| v.as_f64())
            .unwrap();
    assert_eq!(hb, pinned.unix_timestamp() as f64);

    // 2. Transient full write queue during outbox flush retries idempotently and succeeds.
    h.db.enqueue_outbox_durable(order_up_db::EnqueueOutboxRequest {
        op_key: "retry-outbox-1".to_owned(),
        issue_id: 92,
        content: "Idempotent retry comment".to_owned(),
    })
    .await
    .unwrap();
    let full = h.db.mutations().fill_queue().await;
    let release_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        drop(full);
    });
    let flushed = order_up_controller::outbox::flush_outbox(
        h.db.as_ref(),
        h.controller.tracker().as_ref(),
        8,
    )
    .await
    .unwrap();
    release_task.await.unwrap();
    assert_eq!(flushed, 1);
    assert!(h.db.list_unsent_outbox(8).await.unwrap().is_empty());

    // 3. Concurrent `agents` RPC with identical revision serializes atomically via sole-writer.
    let (reached, release) = h.db.mutations().hold();
    reached.await.unwrap();
    let prefer = |provider: &str| {
        h.controller.handle_rpc(json!({
            "action": "agents",
            "revision": 0,
            "operation": "prefer",
            "provider": provider
        }))
    };
    // Each RPC enqueues its write before the first await. Poll both before
    // releasing the writer, without spending its queue deadline on a timer.
    let (r1, r2, ()) = tokio::join!(
        biased;
        prefer("claude"),
        prefer("codex"),
        async { release.send(()).expect("writer still held") },
    );
    let results = [r1, r2];
    assert_eq!(
        results.iter().filter(|r| r.is_ok()).count(),
        1,
        "{results:?}"
    );
    assert_eq!(
        results
            .iter()
            .filter(|r| {
                r.as_ref().err().is_some_and(|e| {
                    matches!(
                        e.downcast_ref::<order_up_db::OrderWriteError>(),
                        Some(order_up_db::OrderWriteError::Domain(
                            order_up_core::OrderUpError::Conflict(_)
                        ))
                    )
                })
            })
            .count(),
        1,
        "expected one revision conflict, got {results:?}"
    );

    // 4. `rpc_schedule` preserves existing `last` day atomically.
    h.db.set_setting(
        "schedule".to_owned(),
        json!({"enabled": false, "hour": 8, "minute": 0, "last": "2028-06-14"}),
    )
    .await
    .unwrap();
    let sched_res = h
        .controller
        .handle_rpc(json!({"action": "schedule", "enabled": true, "hour": 9, "minute": 30}))
        .await
        .unwrap();
    assert_eq!(sched_res["schedule"]["enabled"], true);
    assert_eq!(sched_res["schedule"]["hour"], 9);
    assert_eq!(sched_res["schedule"]["minute"], 30);
    assert_eq!(sched_res["schedule"]["last"], "2028-06-14");

    close_writer(h.writer).await;
}

#[tokio::test]
async fn retry_split_preserves_description_without_conflict_and_publish_failure_lands_in_publication_attention(
) {
    use order_up_core::actor::Actor;
    use order_up_core::kinds::{KindDefinition, StationDef};
    use order_up_db::{
        BeginSplitRequest, CreateOrderRequest, InsertRunRequest, KeepKindVersionRequest,
        OrderLookup, UpdateRunFieldsRequest,
    };

    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // 1. Seed kind + order, begin a split WITH a custom description, then retry via
    //    `execute_split` (`kind: None, title: None, description: None`) with a DIFFERENT
    //    reason. Must succeed without `SubmitError::Conflict` and preserve the original description!
    h.db.keep_kind_version(KeepKindVersionRequest {
        definition: KindDefinition {
            kind: "repair".to_owned(),
            version: 1,
            name: "Repair".to_owned(),
            description: "Follow-up repair.".to_owned(),
            suggest_for: vec![],
            inputs: vec!["issue".to_owned()],
            stations: vec![StationDef {
                id: "intake".to_owned(),
                name: "Intake".to_owned(),
                kind: "record".to_owned(),
                needs: vec!["issue".to_owned()],
                expects: vec![],
                produces: vec![],
                decider: "agent".to_owned(),
                task: None,
                segment: None,
                segment_version: None,
                fanout: None,
            }],
        },
        sha256: "sha-retry-split-repair".to_owned(),
    })
    .await
    .unwrap();
    let parent =
        h.db.create_order(CreateOrderRequest {
            kind: "repair".to_owned(),
            version: 1,
            issue_id: 92,
            identifier: "LAB-92".to_owned(),
            target_id: "demo".to_owned(),
            title: "Parent order for split retry".to_owned(),
            split_from: None,
            order_id: None,
        })
        .await
        .unwrap();
    h.db.begin_split(BeginSplitRequest {
        order_id: parent.order_id.clone(),
        expected_rev: 1,
        kind: "repair".to_owned(),
        title: "Follow-up split child".to_owned(),
        description: Some("Exact original split description".to_owned()),
        project_id: 1,
        parent_identifier: "LAB-92".to_owned(),
        reason: "initial split reason".to_owned(),
        actor: Actor::Owner,
    })
    .await
    .unwrap();

    let msg = h
        .controller
        .execute_split(order_up_controller::ExecuteSplitRequest {
            order_id: parent.order_id.clone(),
            expected_rev: 1,
            actor: Actor::Owner,
            reason: "retrying after transient tracker outage".to_owned(),
            mode: order_up_controller::SplitExecutionMode::Retry,
        })
        .await
        .unwrap();
    assert!(msg.contains("Split into"), "unexpected split msg: {msg}");
    {
        let created_issues = h.tracker.issues.lock().unwrap();
        let child_issue = created_issues
            .values()
            .find(|i| i.title == "Follow-up split child")
            .expect("child tracker issue created");
        assert!(
            child_issue
                .description
                .as_deref()
                .unwrap_or_default()
                .contains("Exact original split description"),
            "retry lost original split description: {:?}",
            child_issue.description
        );
    }
    let detail =
        h.db.read_handle()
            .order_detail(OrderLookup::OrderId(parent.order_id.clone()), &[])
            .await
            .unwrap();
    assert_eq!(detail.order.route_rev, 2);
    assert_eq!(detail.splits[0].status, "done");

    // 2. When `step_publish` starts from `publish_queued`, claims publication, and then fails
    //    during `git push`, `step_run` must land the run in `publication_attention` (never `needs_you`).
    let demo_registry =
        order_up_core::config::ProjectRegistry::from_file(&h._tmp.path().join("projects.toml"))
            .unwrap();
    let demo_profile_hash = demo_registry.targets["demo"].digest();
    let run =
        h.db.insert_run(InsertRunRequest {
            run_id: None,
            issue_id: 92,
            identifier: "LAB-92".to_owned(),
            title: "Publish failure attention".to_owned(),
            instructions: "Test".to_owned(),
            fingerprint: "fp-pub-fail".to_owned(),
            target_id: "demo".to_owned(),
            profile_hash: demo_profile_hash,
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "publish_queued".to_owned(),
            initial_summary: String::new(),
        })
        .await
        .unwrap();
    // Create a clean local git repo at the run work dir whose `origin` points to a non-existent
    // path so HEAD/tree checks pass, `claim_publication_durable` commits, and `git push` fails!
    let work_dir = h.state_dir.join("work").join(&run.run_id).join("1");
    std::fs::create_dir_all(&work_dir).unwrap();
    git_cmd(&work_dir, &["init", "-b", "main"]);
    git_cmd(&work_dir, &["config", "user.email", "test@example.com"]);
    git_cmd(&work_dir, &["config", "user.name", "Test"]);
    std::fs::write(work_dir.join("file.txt"), "hello\n").unwrap();
    git_cmd(&work_dir, &["add", "."]);
    git_cmd(&work_dir, &["commit", "-m", "candidate"]);
    git_cmd(
        &work_dir,
        &["remote", "add", "origin", "/nonexistent/push-target.git"],
    );
    let head = String::from_utf8(
        std::process::Command::new("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(&work_dir)
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_owned();
    let tree = String::from_utf8(
        std::process::Command::new("git")
            .args(["rev-parse", "HEAD^{tree}"])
            .current_dir(&work_dir)
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_owned();
    h.db.update_run_fields(UpdateRunFieldsRequest {
        run_id: run.run_id.clone(),
        head: Some(head),
        tree: Some(tree),
        ..Default::default()
    })
    .await
    .unwrap();

    // Run one inline tick so `step_run` executes `step_publish` from `publish_queued`.
    let cancel = CancellationToken::new();
    h.controller.run_tick(cancel, true).await.unwrap();

    let after =
        h.db.read_handle()
            .run_by_id(&run.run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after.stage, "publication_attention",
        "publish_queued failure after claim must land in publication_attention, not needs_you"
    );
    assert!(h.db.publication_claim(&run.run_id).await.unwrap().is_some());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_decision_reuses_chat_and_records_revised_answer_before_clearing_wait() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let first_note = "Paseo decision\r\nEvidence: Two flakes.\nRecommendation: Quarantine.\nQuestion: Quarantine now?";
    {
        let mut issues = h.tracker.issues.lock().unwrap();
        let issue = issues.get_mut(&92).unwrap();
        issue.waits = vec![
            order_up_adapters::tracker::WaitRecord {
                id: Some(11),
                username: Some("operator".to_owned()),
                note: Some(first_note.to_owned()),
                ..Default::default()
            },
            order_up_adapters::tracker::WaitRecord {
                id: Some(12),
                username: Some("someone-else".to_owned()),
                extra: serde_json::Map::from_iter([
                    ("decision_question".into(), json!("forged")),
                    (
                        "paseo_agent_id".into(),
                        json!("f01fcb8a-97bb-47c2-827e-2091e9a9a140"),
                    ),
                    ("owner_wait".into(), json!(true)),
                ]),
                note: Some(first_note.to_owned()),
                ..Default::default()
            },
        ];
    }

    let board = h.controller.board_snapshot().await.unwrap();
    let calls = board["nodes"][0]["decisionCalls"].as_array().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["waitId"], 11);
    let snapshot = h
        .controller
        .handle_rpc(json!({"action":"snapshot"}))
        .await
        .unwrap();
    let waits = &snapshot["issues"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == 92)
        .unwrap()["waits"];
    assert_eq!(waits[0]["owner_wait"], true);
    assert_eq!(waits[0]["decision_question"], calls[0]["question"]);
    assert_eq!(waits[0]["note"], "");
    assert_eq!(waits[1]["owner_wait"], false);
    assert!(waits[1]["decision_question"].is_null());
    assert!(waits[1]["paseo_agent_id"].is_null());
    let pending = h
        .controller
        .handle_rpc(json!({ "action": "pending_decision_calls" }))
        .await
        .unwrap();
    assert_eq!(
        pending,
        json!([{
            "issueId": 92,
            "issueRef": board["nodes"][0]["issueRef"],
            "decisionCalls": calls,
        }])
    );
    let mut link = json!({
        "action": "link_decision_chat",
        "issue_id": 92,
        "wait_id": 11,
        "agent_id": "f01fcb8a-97bb-47c2-827e-2091e9a9a140",
        "request_hash": calls[0]["requestHash"],
    });
    h.controller.handle_rpc(link.clone()).await.unwrap();
    h.controller.handle_rpc(link.clone()).await.unwrap();
    assert_eq!(
        h.db.read_handle()
            .paseo_decision_chats()
            .await
            .unwrap()
            .len(),
        1
    );

    let detail = h
        .controller
        .handle_rpc(json!({ "action": "detail", "issue_id": 92 }))
        .await
        .unwrap();
    assert!(detail["issue"]["waits"][0]["paseo_agent_id"].is_null());
    let mut delivery = link.clone();
    delivery["delivered"] = json!(true);
    h.controller.handle_rpc(delivery.clone()).await.unwrap();
    let detail = h
        .controller
        .handle_rpc(json!({ "action": "detail", "issue_id": 92 }))
        .await
        .unwrap();
    assert_eq!(
        detail["issue"]["waits"][0]["paseo_agent_id"],
        link["agent_id"]
    );
    assert_eq!(detail["issue"]["waits"][0]["note"], "");

    let resolve_with_thread = |payload: Value, thread: &str| {
        let controller = h.controller.clone();
        let thread = thread.to_owned();
        async move {
            let typed = order_up_controller::rpc::ControllerRpcRequest::from_value(payload)?;
            controller
                .handle_rpc_with_origin(
                    typed,
                    order_up_controller::rpc::TrustedRpcOrigin {
                        verified_paseo_origin: None,
                        paseo_thread: Some(thread),
                    },
                )
                .await
        }
    };
    let mut thread_link =
        "paseo://h/paseo-host/agent/f01fcb8a-97bb-47c2-827e-2091e9a9a140".to_owned();

    link["action"] = json!("resolve_decision_chat");
    link["answer"] = json!("Quarantine this test today.");

    let mut foreign = link.clone();
    foreign["agent_id"] = json!("5ddef59f-e14d-4ec4-9aa7-6a468192e784");
    assert_eq!(
        resolve_with_thread(foreign, &thread_link).await.unwrap(),
        json!({ "resolved": false, "amended": false })
    );
    assert!(h.tracker.comments(92, 20).await.unwrap().is_empty());

    h.tracker.fail_clear_wait_once.store(true, Ordering::SeqCst);
    assert!(resolve_with_thread(link.clone(), &thread_link)
        .await
        .is_err());
    assert_eq!(h.tracker.issue(92, None).await.unwrap().waits.len(), 2);

    let mut replacement = link.clone();
    replacement["action"] = json!("link_decision_chat");
    replacement["agent_id"] = json!("5ddef59f-e14d-4ec4-9aa7-6a468192e784");
    assert!(h.controller.handle_rpc(replacement.clone()).await.is_err());
    let mut missing = delivery.clone();
    missing["missing"] = json!(true);
    h.controller.handle_rpc(missing).await.unwrap();
    let hidden = h
        .controller
        .handle_rpc(json!({ "action": "detail", "issue_id": 92 }))
        .await
        .unwrap();
    assert!(hidden["issue"]["waits"][0]["paseo_agent_id"].is_null());
    replacement["previous_agent_id"] = link["agent_id"].clone();
    h.controller.handle_rpc(replacement.clone()).await.unwrap();
    assert!(h.controller.handle_rpc(delivery).await.is_err());
    let mut delivery = replacement.clone();
    delivery["delivered"] = json!(true);
    h.controller.handle_rpc(delivery).await.unwrap();
    assert_eq!(
        resolve_with_thread(link.clone(), &thread_link)
            .await
            .unwrap(),
        json!({ "resolved": false, "amended": false })
    );
    link["agent_id"] = replacement["agent_id"].clone();
    thread_link = "paseo://h/paseo-host/agent/5ddef59f-e14d-4ec4-9aa7-6a468192e784".to_owned();
    h.tracker.fail_clear_wait_once.store(true, Ordering::SeqCst);
    assert!(resolve_with_thread(link.clone(), &thread_link)
        .await
        .is_err());
    let comments = h.tracker.comments(92, 20).await.unwrap();
    assert_eq!(comments.len(), 2);
    assert!(comments[0]["content"]
        .as_str()
        .unwrap()
        .contains(thread_link.as_str()));
    h.tracker.fail_clear_wait_once.store(true, Ordering::SeqCst);
    assert!(resolve_with_thread(link.clone(), &thread_link)
        .await
        .is_err());
    assert_eq!(h.tracker.comments(92, 20).await.unwrap().len(), 2);

    {
        let mut comments = h.tracker.comments.lock().unwrap();
        let (_, receipt) = comments.last_mut().unwrap();
        *receipt = receipt.replace("Quarantine this test today.", "An edited answer.");
    }
    h.tracker.fail_clear_wait_once.store(true, Ordering::SeqCst);
    assert!(resolve_with_thread(link.clone(), &thread_link)
        .await
        .is_err());
    let restored = h.tracker.comments(92, 20).await.unwrap();
    assert_eq!(restored.len(), 3);
    assert!(restored[0]["content"]
        .as_str()
        .unwrap()
        .contains("Quarantine this test today."));

    link["answer"] = json!("Keep this test in the gate after all.");
    let recorded = resolve_with_thread(link.clone(), &thread_link)
        .await
        .unwrap();
    assert_eq!(recorded["resolved"], true);
    assert_eq!(recorded["delivery_mode"], "no_waiting_run");
    assert_eq!(recorded["delivered"], false);
    assert_eq!(
        resolve_with_thread(link.clone(), &thread_link)
            .await
            .unwrap()["resolved"],
        false
    );
    let comments = h.tracker.comments(92, 20).await.unwrap();
    assert_eq!(comments.len(), 4);
    let comment = comments[0]["content"].as_str().unwrap();
    assert!(comment.contains("Keep this test in the gate after all."));
    assert!(comment.contains("[Paseo chat](paseo://"));
    assert!(comments[1]["content"]
        .as_str()
        .unwrap()
        .contains("Quarantine this test today."));
    let lessons = h.db.list_work_lessons(None, true, 50).await.unwrap();
    assert_eq!(lessons.len(), 1);
    assert_eq!(
        lessons[0].source_kind,
        order_up_core::lessons::LessonSourceKind::OwnerDecision
    );
    assert_eq!(lessons[0].summary, "Keep this test in the gate after all.");
    let remaining = h.tracker.issue(92, None).await.unwrap().waits;
    assert_eq!(
        remaining.iter().map(|wait| wait.id).collect::<Vec<_>>(),
        [Some(12)]
    );
    assert!(h
        .db
        .read_handle()
        .paseo_decision_chats()
        .await
        .unwrap()
        .is_empty());
    let context = h
        .controller
        .handle_rpc(json!({
            "action": "reply",
            "issue_id": 92,
            "content": "Extra context sent after the chat closed.",
            "context_only": true,
        }))
        .await
        .unwrap();
    assert_eq!(context["message"], "Context saved.");
    assert_eq!(
        h.db.list_work_lessons(None, true, 50).await.unwrap().len(),
        1
    );
    link["amend"] = json!(true);
    link["answer"] = json!("Run this test nightly instead.");
    h.tracker
        .comments
        .lock()
        .unwrap()
        .push((92, "legacy oversized comment".to_owned()));
    h.tracker
        .comments
        .lock()
        .unwrap()
        .extend((0..205).map(|index| (92, format!("Later comment {index}"))));
    let mut wrong_chat = link.clone();
    wrong_chat["agent_id"] = json!("f01fcb8a-97bb-47c2-827e-2091e9a9a140");
    assert_eq!(
        h.controller.handle_rpc(wrong_chat).await.unwrap()["amended"],
        false
    );
    assert_eq!(
        h.controller.handle_rpc(link.clone()).await.unwrap()["amended"],
        true
    );
    assert_eq!(
        h.controller.handle_rpc(link.clone()).await.unwrap()["amended"],
        true
    );
    let comments = h.tracker.comments(92, 20).await.unwrap();
    assert_eq!(h.tracker.comments.lock().unwrap().len(), 212);
    let revision = comments[0]["content"].as_str().unwrap();
    assert!(revision.contains("Revised decision from Paseo"));
    assert!(revision.contains("Run this test nightly instead."));
    // Reverting to a previously recorded answer must supersede the intervening
    // amendment. Replaying the last RPC must not create another lesson.
    for answer in [
        "Remove this test.",
        "Run this test nightly instead.",
        "Run this test nightly instead.",
    ] {
        link["answer"] = json!(answer);
        assert_eq!(
            h.controller.handle_rpc(link.clone()).await.unwrap()["amended"],
            true
        );
    }
    let decisions = h.db.owner_decisions("LAB-92").await.unwrap();
    assert_eq!(decisions.len(), 1);
    assert_eq!(
        decisions[0].summary,
        "Revised decision: Run this test nightly instead."
    );
    assert_eq!(
        h.db.list_work_lessons(None, true, 50).await.unwrap().len(),
        4
    );
    assert_eq!(h.tracker.comments.lock().unwrap().len(), 214);
    assert!(h.db.owner_decisions("LAB-93").await.unwrap().is_empty());
    assert_eq!(h.tracker.issue(92, None).await.unwrap().waits.len(), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_decision_replay_recovers_missing_lesson_after_board_refresh() {
    for amend in [false, true] {
        let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
        h.tracker.issues.lock().unwrap().get_mut(&92).unwrap().waits =
            vec![order_up_adapters::tracker::WaitRecord {
                id: Some(11),
                username: Some("operator".to_owned()),
                note: Some("Paseo decision\nKeep the test?".to_owned()),
                ..Default::default()
            }];
        let pending = h
            .controller
            .handle_rpc(json!({"action": "pending_decision_calls"}))
            .await
            .unwrap();
        let mut request = json!({
            "action": "link_decision_chat",
            "issue_id": 92,
            "wait_id": 11,
            "agent_id": "f01fcb8a-97bb-47c2-827e-2091e9a9a140",
            "request_hash": pending[0]["decisionCalls"][0]["requestHash"],
        });
        h.controller.handle_rpc(request.clone()).await.unwrap();
        request["delivered"] = json!(true);
        h.controller.handle_rpc(request.clone()).await.unwrap();
        request["action"] = json!("resolve_decision_chat");
        request["answer"] = json!("Keep this test.");
        request["amend"] = json!(amend);

        // Leave a genuine receipt and a cleared wait, as if local persistence
        // failed immediately after the tracker accepted the deletion.
        h.tracker.fail_clear_wait_once.store(true, Ordering::SeqCst);
        assert!(h.controller.handle_rpc(request.clone()).await.is_err());
        h.tracker.clear_wait(92, 11).await.unwrap();
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert!(h
            .db
            .read_handle()
            .paseo_decision_chats()
            .await
            .unwrap()
            .is_empty());
        assert!(h.db.owner_decisions("LAB-92").await.unwrap().is_empty());

        let mut foreign = request.clone();
        foreign["agent_id"] = json!("5ddef59f-e14d-4ec4-9aa7-6a468192e784");
        let rejected = h.controller.handle_rpc(foreign).await.unwrap();
        assert_eq!(rejected, json!({"resolved": false, "amended": false}));
        assert!(h.db.owner_decisions("LAB-92").await.unwrap().is_empty());

        assert_eq!(
            h.controller.handle_rpc(request.clone()).await.unwrap()["resolved"],
            true
        );
        h.controller.handle_rpc(request.clone()).await.unwrap();
        let decisions = h.db.owner_decisions("LAB-92").await.unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].summary, "Keep this test.");
        assert_eq!(h.tracker.comments(92, 20).await.unwrap().len(), 1);

        let mut revision = request.clone();
        revision["amend"] = json!(true);
        revision["answer"] = json!("Run it nightly.");
        h.controller.handle_rpc(revision).await.unwrap();
        request["amend"] = json!(false);
        assert_eq!(
            h.controller.handle_rpc(request).await.unwrap()["resolved"],
            false
        );
        let latest = h.db.owner_decisions("LAB-92").await.unwrap();
        assert_eq!(latest.len(), 1);
        assert_eq!(latest[0].summary, "Revised decision: Run it nightly.");
        assert_eq!(h.tracker.comments(92, 20).await.unwrap().len(), 2);
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn paseo_decision_preserves_a_changed_or_replaced_blocker() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let edited_note = "Paseo decision\nQuarantine only after the next failure?";
    h.tracker.issues.lock().unwrap().get_mut(&92).unwrap().waits =
        vec![order_up_adapters::tracker::WaitRecord {
            id: Some(11),
            username: Some("operator".to_owned()),
            note: Some("Paseo decision\nQuarantine today?".to_owned()),
            ..Default::default()
        }];
    let pending = h
        .controller
        .handle_rpc(json!({ "action": "pending_decision_calls" }))
        .await
        .unwrap();
    let mut request = json!({
        "action": "link_decision_chat",
        "issue_id": 92,
        "wait_id": 11,
        "agent_id": "f01fcb8a-97bb-47c2-827e-2091e9a9a140",
        "request_hash": pending[0]["decisionCalls"][0]["requestHash"],
    });
    h.controller.handle_rpc(request.clone()).await.unwrap();
    let mut delivery = request.clone();
    delivery["delivered"] = json!(true);
    h.controller.handle_rpc(delivery).await.unwrap();
    *h.tracker.edit_wait_on_comment.lock().unwrap() = Some((11, edited_note.to_owned()));
    request["action"] = json!("resolve_decision_chat");
    request["answer"] = json!("Quarantine it today.");
    let error = h.controller.handle_rpc(request.clone()).await.unwrap_err();
    assert!(error.to_string().contains("question changed"));
    let issue = h.tracker.issue(92, None).await.unwrap();
    assert_eq!(issue.waits.len(), 1);
    assert_eq!(issue.waits[0].note.as_deref(), Some(edited_note));

    // Simulate Lific replacing that question after the final read, before DELETE.
    h.tracker.issues.lock().unwrap().get_mut(&92).unwrap().waits[0].note =
        Some("Paseo decision\nQuarantine today?".to_owned());
    *h.tracker.replace_wait_on_clear.lock().unwrap() =
        Some(order_up_adapters::tracker::WaitRecord {
            id: Some(12),
            username: Some("operator".to_owned()),
            note: Some(edited_note.to_owned()),
            ..Default::default()
        });
    assert_eq!(
        h.controller.handle_rpc(request).await.unwrap()["resolved"],
        false
    );
    let replacement = h.tracker.issue(92, None).await.unwrap().waits;
    assert_eq!(replacement.len(), 1);
    assert_eq!(replacement[0].id, Some(12));
    assert_eq!(replacement[0].note.as_deref(), Some(edited_note));
    let context = h
        .controller
        .handle_rpc(json!({
            "action": "reply",
            "issue_id": 92,
            "content": "We also saw this yesterday.",
        }))
        .await
        .unwrap();
    assert_eq!(context["message"], "Context saved.");
    assert!(h.tracker.comments(92, 20).await.unwrap()[0]["content"]
        .as_str()
        .unwrap()
        .contains("We also saw this yesterday."));
    assert!(h
        .db
        .list_work_lessons(None, true, 50)
        .await
        .unwrap()
        .is_empty());
    let pending = h
        .controller
        .handle_rpc(json!({ "action": "pending_decision_calls" }))
        .await
        .unwrap();
    let mut closed_link = json!({
        "action": "link_decision_chat",
        "issue_id": 92,
        "wait_id": 12,
        "agent_id": "5ddef59f-e14d-4ec4-9aa7-6a468192e784",
        "request_hash": pending[0]["decisionCalls"][0]["requestHash"],
    });
    h.controller.handle_rpc(closed_link.clone()).await.unwrap();
    closed_link["delivered"] = json!(true);
    h.controller.handle_rpc(closed_link.clone()).await.unwrap();
    h.tracker
        .issues
        .lock()
        .unwrap()
        .get_mut(&92)
        .unwrap()
        .status = "done".to_owned();
    let comment_count = h.tracker.comments(92, 20).await.unwrap().len();
    closed_link["action"] = json!("resolve_decision_chat");
    closed_link["answer"] = json!("A reply after the issue closed.");
    closed_link["amend"] = json!(true);
    assert_eq!(
        h.controller.handle_rpc(closed_link).await.unwrap(),
        json!({ "resolved": false, "amended": false })
    );
    assert_eq!(
        h.tracker.comments(92, 20).await.unwrap().len(),
        comment_count
    );
    assert_eq!(
        h.tracker.issue(92, None).await.unwrap().waits[0].id,
        Some(12)
    );
    let detail = h
        .controller
        .handle_rpc(json!({ "action": "detail", "issue_id": 92 }))
        .await
        .unwrap();
    let wait = &detail["issue"]["waits"][0];
    assert_eq!(wait["paseo_decision_closed"], true);
    assert!(wait["decision_question"].is_null());
    assert_eq!(wait["note"], "");
    assert!(wait["paseo_agent_id"].is_null());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn rpc_snapshot_detail_edit_and_clear_wait_preserve_waits_and_comments() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    {
        let mut guard = h.tracker.issues.lock().unwrap();
        let issue = guard.get_mut(&92).unwrap();
        issue.description = None;
        issue.waits = vec![
            order_up_adapters::tracker::WaitRecord {
                id: Some(11),
                kind: Some("user".to_owned()),
                state: Some("holding".to_owned()),
                user: None,
                username: Some("operator".to_owned()),
                note: Some("Approve pilot".to_owned()),
                can_clear: None,
                extra: Map::new(),
            },
            order_up_adapters::tracker::WaitRecord {
                id: Some(12),
                kind: Some("user".to_owned()),
                state: Some("holding".to_owned()),
                user: None,
                username: Some("other".to_owned()),
                note: None,
                can_clear: None,
                extra: Map::new(),
            },
        ];
    }

    let snap = h
        .controller
        .handle_rpc(json!({ "action": "snapshot" }))
        .await
        .unwrap();
    assert_eq!(snap["targets"].as_array().unwrap().len(), 1);
    let snap_issue = &snap["issues"][0];
    assert_eq!(snap_issue["description"], "");
    assert_eq!(snap_issue["waits"][0]["id"], 11);
    assert_eq!(snap_issue["waits"][0]["state"], "holding");
    assert_eq!(snap_issue["waits"][1]["note"], "");

    // Add a reply and check detail returns comments + can_clear.
    h.controller
        .handle_rpc(json!({ "action": "reply", "issue_id": 92, "content": "Approved" }))
        .await
        .unwrap();
    let det = h
        .controller
        .handle_rpc(json!({ "action": "detail", "issue_id": 92 }))
        .await
        .unwrap();
    assert_eq!(det["issue"]["description"], "");
    assert_eq!(det["issue"]["waits"][0]["can_clear"], true);
    assert_eq!(det["issue"]["waits"][1]["can_clear"], false);
    assert_eq!(det["comments"].as_array().unwrap().len(), 1);

    // Edit requires matching seq and updates title/description.
    assert!(h
        .controller
        .handle_rpc(json!({
            "action": "edit",
            "issue_id": 92,
            "seq": 999,
            "title": "Stale",
            "description": "Nope"
        }))
        .await
        .is_err());
    h.controller
        .handle_rpc(json!({
            "action": "edit",
            "issue_id": 92,
            "seq": 1,
            "title": "Updated title",
            "description": "Updated criteria with enough detail"
        }))
        .await
        .unwrap();
    let edited = h.tracker.issues.lock().unwrap()[&92].clone();
    assert_eq!(edited.title, "Updated title");
    assert_eq!(
        edited.description.as_deref(),
        Some("Updated criteria with enough detail")
    );

    // Clear wait refuses another user's wait and clears owner's wait.
    assert!(h
        .controller
        .handle_rpc(json!({ "action": "clear_wait", "issue_id": 92, "wait_id": 12 }))
        .await
        .is_err());
    h.controller
        .handle_rpc(json!({ "action": "clear_wait", "issue_id": 92, "wait_id": 11 }))
        .await
        .unwrap();
    let remaining_ids: Vec<_> = h.tracker.issues.lock().unwrap()[&92]
        .waits
        .iter()
        .filter_map(|w| w.id)
        .collect();
    assert_eq!(remaining_ids, vec![12]);

    // Queue inserts via claiming and transitions to queued after tracker claim succeeds.
    let seq_now = h.tracker.issues.lock().unwrap()[&92].seq.unwrap();
    h.controller
        .handle_rpc(json!({
            "action": "edit",
            "issue_id": 92,
            "seq": seq_now,
            "title": "Updated title",
            "description": "Updated criteria with enough detail to satisfy the minimum length check."
        }))
        .await
        .unwrap();
    let seq_ready = h.tracker.issues.lock().unwrap()[&92].seq.unwrap();
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": seq_ready,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let queued_run_id = queued["run_id"].as_str().unwrap();
    let queued_run =
        h.db.read_handle()
            .run_by_id(queued_run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(queued_run.stage, "queued");
    assert_eq!(h.tracker.issues.lock().unwrap()[&92].status, "active");

    close_writer(h.writer).await;
}

async fn run_until_stage(
    h: &TestHarness,
    run_id: &str,
    target_stage: &str,
    max_ticks: usize,
) -> (String, String) {
    let cancel = CancellationToken::new();
    for _ in 0..max_ticks {
        let run = h.db.read_handle().run_by_id(run_id).await.unwrap().unwrap();
        if run.stage == target_stage {
            return (run.stage, run.summary);
        }
        h.controller.run_tick(cancel.clone(), true).await.unwrap();
    }
    let run = h.db.read_handle().run_by_id(run_id).await.unwrap().unwrap();
    (run.stage, run.summary)
}

#[tokio::test]
async fn two_step_quick_runs_before_verification_and_filters_scoped_stages() {
    let manifest = r#"version = 2

[stages.rust-quick]
name = "Rust quick"
trigger = ["quick"]
argv = ["true"]
paths = ["src/**"]

[stages.plugin-quick]
name = "Plugin quick"
trigger = ["quick"]
argv = ["true"]
paths = ["plugin/**"]

[stages.rust-unit]
name = "Rust unit"
trigger = ["verification"]
argv = ["true"]
paths = ["src/**"]

[stages.plugin-unit]
name = "Plugin unit"
trigger = ["verification"]
argv = ["true"]
paths = ["plugin/**"]
"#;
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        Some(manifest),
    )
    .await;

    let res = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = res["run_id"].as_str().unwrap().to_owned();

    let (stage, _summary) = run_until_stage(&h, &run_id, "ready", 20).await;
    assert_eq!(stage, "ready");

    let calls = h.verifier.calls.lock().unwrap().clone();
    assert_eq!(
        calls,
        vec![
            ("quick".to_owned(), vec!["rust-quick".to_owned()]),
            ("verification".to_owned(), vec!["rust-unit".to_owned()]),
        ],
        "expected quick phase before verification with plugin stages filtered out"
    );

    // Quick pass recorded in first_quick_results (feeding Prometheus quick latency gauge).
    let snap = h.db.read_handle().metrics_snapshot_data().await.unwrap();
    assert!(
        !snap.first_quick_seconds.is_empty(),
        "expected first_quick_seconds to record the quick phase completion"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn quick_phase_failure_short_circuits_before_verification() {
    let manifest = r#"version = 2

[stages.rust-quick]
name = "Rust quick"
trigger = ["quick"]
argv = ["true"]
paths = ["src/**"]

[stages.rust-unit]
name = "Rust unit"
trigger = ["verification"]
argv = ["true"]
paths = ["src/**"]
"#;
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::failing_phase("quick"),
        Some(manifest),
    )
    .await;

    let res = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = res["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "needs_you", 20).await;
    assert_eq!(stage, "needs_you");
    assert!(
        summary.contains("Quick verification stage"),
        "unexpected summary: {summary}"
    );

    let calls = h.verifier.calls.lock().unwrap().clone();
    assert_eq!(
        calls,
        vec![("quick".to_owned(), vec!["rust-quick".to_owned()])],
        "verification phase must not run after quick phase fails"
    );

    // Failing test name extracted from verifier tail is recorded in test_outcomes.
    let (outcomes, _) =
        h.db.read_handle()
            .test_health_inputs(Some("example/demo"), "2000-01-01T00:00:00+00:00", 50)
            .await
            .unwrap();
    assert!(
        outcomes.iter().any(|o| {
            o.test_name == "billing::test_rounding"
                && o.outcome == order_up_core::test_health::TestOutcome::Fail
        }),
        "expected failing test recorded in test_outcomes, got {outcomes:?}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn pr_watch_records_flaky_reruns_proposes_once_and_injects_into_coder_prompt() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let res = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = res["run_id"].as_str().unwrap().to_owned();
    let (stage, _) = run_until_stage(&h, &run_id, "ready", 20).await;
    assert_eq!(stage, "ready");
    let ready_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let head = ready_run.head.clone().unwrap();

    h.controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": head
        }))
        .await
        .unwrap();
    let (stage, _) = run_until_stage(&h, &run_id, "pr_open", 10).await;
    assert_eq!(stage, "pr_open");

    // Seed a successful rerun on attempt 2 of a required CI job returning a flaky Rust test.
    let mut groups = BTreeMap::new();
    groups.insert(
        "cargo-test".to_owned(),
        vec![CheckRunSummary {
            database_id: 9001,
            name: "cargo-test".to_owned(),
            status: "COMPLETED".to_owned(),
            conclusion: Some("SUCCESS".to_owned()),
            completed_at: Some("2026-12-11T18:00:00Z".to_owned()),
            details_url: "https://github.com/example/demo/actions/runs/55/job/9001".to_owned(),
            workflow_run_id: Some(55),
            run_attempt: Some(2),
        }],
    );
    *h.github.ci_report.lock().unwrap() = RequiredCiReport {
        single_job_failures: Vec::new(),
        groups,
    };
    *h.github.flaky_matches.lock().unwrap() = vec![FlakyTestMatch {
        test: "net::test_timeout_retry".to_owned(),
        workflow_run_id: 55,
        failed_job_url: "https://github.com/example/demo/actions/runs/55/job/9000".to_owned(),
        passed_job_url: "https://github.com/example/demo/actions/runs/55/job/9001".to_owned(),
        attempt: 2,
    }];

    let reg = h.controller.config().load_registry();
    let now = OffsetDateTime::now_utc();
    order_up_controller::pr_watch::watch_open_prs(
        &h.db,
        h.github.as_ref(),
        h.tracker.as_ref(),
        &reg,
        "operator",
        now,
    )
    .await
    .unwrap();

    // Second pass must deduplicate and not file a second flake issue.
    order_up_controller::pr_watch::watch_open_prs(
        &h.db,
        h.github.as_ref(),
        h.tracker.as_ref(),
        &reg,
        "operator",
        now,
    )
    .await
    .unwrap();

    let flake_issues: Vec<_> = h
        .tracker
        .issues
        .lock()
        .unwrap()
        .values()
        .filter(|i| i.labels.iter().any(|l| l == "kitchen-proposed"))
        .cloned()
        .collect();
    assert_eq!(
        flake_issues.len(),
        1,
        "expected exactly 1 deduplicated flake issue"
    );
    assert!(flake_issues[0].title.contains("net::test_timeout_retry"));

    let (outcomes, open_proposals) =
        h.db.read_handle()
            .test_health_inputs(Some("example/demo"), "2000-01-01T00:00:00+00:00", 50)
            .await
            .unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(
        outcomes[0].outcome,
        order_up_core::test_health::TestOutcome::Flaky
    );
    assert_eq!(outcomes[0].test_name, "net::test_timeout_retry");
    assert_eq!(
        open_proposals.get(&(
            "example/demo".to_owned(),
            "net::test_timeout_retry".to_owned()
        )),
        Some(&flake_issues[0].identifier)
    );

    // Queue a second issue on the same target and confirm the coder prompt includes the flaky hint.
    h.tracker.issues.lock().unwrap().insert(
        93,
        Issue {
            id: 93,
            identifier: "LAB-93".to_owned(),
            project_id: 1,
            title: "Add second helper".to_owned(),
            description: Some("Add a second helper function with full unit tests.".to_owned()),
            status: "todo".to_owned(),
            seq: Some(1),
            source: None,
            labels: Vec::new(),
            waits: Vec::new(),
            extra: Map::new(),
        },
    );
    let res2 = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 93,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id2 = res2["run_id"].as_str().unwrap().to_owned();
    let (stage2, _) = run_until_stage(&h, &run_id2, "coding", 5).await;
    assert_eq!(stage2, "coding");

    let prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    let last_prompt = prompts.last().expect("coder prompt recorded");
    assert!(
        last_prompt.contains("Known flaky tests in this repository")
            && last_prompt.contains("net::test_timeout_retry"),
        "expected flaky-test hint in coder prompt, got:\n{last_prompt}"
    );

    close_writer(h.writer).await;
}

async fn coder_prompt_with_area_lesson(description: &str, area: Option<&str>) -> String {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    if area.is_some() {
        let file = h._tmp.path().join("projects.toml");
        let projects = std::fs::read_to_string(&file).unwrap();
        std::fs::write(
            file,
            format!(
                r#"{projects}
[targets.demo.areas]
arithmetic = ["crates/x/**", "tests/overflow/**"]
"#
            ),
        )
        .unwrap();
    }
    h.db.record_work_lesson(RecordWorkLessonRequest {
        id: Some("area-lesson-1".to_owned()),
        target_id: "demo".to_owned(),
        run_id: None,
        attempt: None,
        issue_ref: None,
        pr_url: None,
        source_kind: "review_finding".to_owned(),
        explicitness: "observed".to_owned(),
        scope: "area".to_owned(),
        rule_ref: None,
        repeat_violation: false,
        deterministic_check_candidate: false,
        summary: "Always guard overflow in crates/x helpers".to_owned(),
        area: area.map(str::to_owned),
        file_path: Some("crates/x/src/a.rs".to_owned()),
        created_at: None,
    })
    .await
    .unwrap();
    h.tracker.issues.lock().unwrap().insert(
        93,
        Issue {
            id: 93,
            identifier: "LAB-93".to_owned(),
            project_id: 1,
            title: "Add helper".to_owned(),
            description: Some(description.to_owned()),
            status: "todo".to_owned(),
            seq: Some(1),
            source: None,
            labels: Vec::new(),
            waits: Vec::new(),
            extra: Map::new(),
        },
    );
    let res = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 93,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = res["run_id"].as_str().unwrap().to_owned();
    let (stage, _) = run_until_stage(&h, &run_id, "coding", 5).await;
    assert_eq!(stage, "coding");
    let prompt = h
        .paseo
        .coder_prompts
        .lock()
        .unwrap()
        .last()
        .cloned()
        .expect("coder prompt recorded");
    // Read-only: the lesson stays unconsolidated.
    let remaining =
        h.db.list_work_lessons(Some("demo"), true, 50)
            .await
            .unwrap();
    assert!(remaining.iter().any(|l| l.id == "area-lesson-1"));
    close_writer(h.writer).await;
    prompt
}

#[tokio::test]
async fn coder_prompt_includes_area_brief_for_named_area_only() {
    let configured = coder_prompt_with_area_lesson(
        "Extend tests/overflow/signed.rs with negative cases.",
        Some("arithmetic"),
    )
    .await;
    assert!(configured.contains("Always guard overflow in crates/x helpers"));
    let hit = coder_prompt_with_area_lesson(
        "Add a helper under crates/x/src with full unit tests.",
        None,
    )
    .await;
    assert!(
        hit.contains("Always guard overflow in crates/x helpers") && hit.contains("advisory"),
        "expected area brief in coder prompt, got:\n{hit}"
    );
    let miss = coder_prompt_with_area_lesson(
        "Add a helper under crates/other/src with full unit tests.",
        None,
    )
    .await;
    assert!(
        !miss.contains("Always guard overflow"),
        "unrelated area must not receive the lesson, got:\n{miss}"
    );
}

fn push_file_commit(
    bare: &Path,
    branch: &str,
    from_ref: Option<&str>,
    rel_path: &str,
    content: &str,
    message: &str,
) -> String {
    let tmp = TempDir::new().unwrap();
    let clone = tmp.path().join("work");
    git_cmd(
        tmp.path(),
        &["clone", bare.to_str().unwrap(), clone.to_str().unwrap()],
    );
    if let Some(base) = from_ref {
        git_cmd(&clone, &["checkout", "-B", branch, base]);
    } else {
        git_cmd(&clone, &["checkout", branch]);
    }
    let full = clone.join(rel_path);
    if let Some(parent) = full.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&full, content).unwrap();
    git_cmd(&clone, &["add", rel_path]);
    git_cmd(&clone, &["commit", "-m", message]);
    let sha = git_stdout(&clone, &["rev-parse", "HEAD"]);
    let refspec = format!("+HEAD:refs/heads/{branch}");
    git_cmd(bare, &["fetch", clone.to_str().unwrap(), &refspec]);
    sha
}

fn register_open_pr(gh: &MockGitHub, number: u64, branch: &str, head_oid: &str) -> LandingPrInfo {
    let info = LandingPrInfo {
        number,
        url: format!("https://github.com/example/demo/pull/{number}"),
        state: PullRequestState::Open,
        is_draft: false,
        is_cross_repository: Some(false),
        mergeable: "MERGEABLE".to_owned(),
        merge_state_status: "CLEAN".to_owned(),
        review_decision: None,
        head_ref_name: branch.to_owned(),
        base_ref_name: "main".to_owned(),
        head_ref_oid: head_oid.to_owned(),
        checks: LandingChecksSummary {
            passed: 1,
            pending: 0,
            failed: Vec::new(),
        },
        changed_files: Some(1),
        additions: Some(10),
        deletions: Some(2),
        files: vec!["src/lib.rs".to_owned()],
        files_truncated: false,
        all_commits_signed: Some(true),
        unresolved_review_threads: Some(0),
        squash_commit_body: None,
    };
    gh.landing_prs.lock().unwrap().insert(number, info.clone());
    info
}

#[tokio::test]
async fn patch_id_carries_forward_review_on_clean_disjoint_rebase() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let res = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = res["run_id"].as_str().unwrap().to_owned();

    // Attempt 1: full verify + independent review.
    let (stage1, _) = run_until_stage(&h, &run_id, "ready", 20).await;
    assert_eq!(stage1, "ready");
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    assert_eq!(h.paseo.review_providers.lock().unwrap().len(), 1);

    // Move `main` forward with a strictly disjoint documentation commit.
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "README.md",
        "# Disjoint doc update\n",
        "docs: disjoint update",
    );

    // Transition run to `needs_you` and retry -> Attempt 2 runs on the new base with the same patch-id.
    h.db.record_run_event(RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: "needs_you".to_owned(),
        summary: "Trigger rebase retry.".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    h.controller
        .handle_rpc(json!({ "action": "retry", "run_id": run_id }))
        .await
        .unwrap();

    let (stage2, summary2) = run_until_stage(&h, &run_id, "ready", 20).await;
    assert_eq!(stage2, "ready", "unexpected summary: {summary2}");
    // Verification MUST re-run on the new base, while review carries forward without a second LLM call.
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        2,
        "verification must always re-run against the new base"
    );
    assert_eq!(
        h.paseo.review_providers.lock().unwrap().len(),
        1,
        "review should carry forward on clean disjoint rebase"
    );
    assert!(
        summary2.contains("carried forward"),
        "expected carried-forward summary, got: {summary2}"
    );

    // Now touch a manifest/lockfile (`Cargo.toml`) on `main` -> Attempt 3 MUST re-run independent review.
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "Cargo.toml",
        "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n",
        "chore: add manifest",
    );
    h.db.record_run_event(RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: "needs_you".to_owned(),
        summary: "Trigger manifest-overlap retry.".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    h.controller
        .handle_rpc(json!({ "action": "retry", "run_id": run_id }))
        .await
        .unwrap();

    let (stage3, _) = run_until_stage(&h, &run_id, "ready", 20).await;
    assert_eq!(stage3, "ready");
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 3);
    assert_eq!(
        h.paseo.review_providers.lock().unwrap().len(),
        2,
        "intervening manifest change must require a fresh independent review"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn pr_watch_tracks_rebased_pr_head() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let res = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = res["run_id"].as_str().unwrap().to_owned();
    let (stage, _) = run_until_stage(&h, &run_id, "ready", 20).await;
    assert_eq!(stage, "ready");
    let head =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap()
            .head
            .unwrap();

    h.controller
        .handle_rpc(json!({ "action": "publish", "run_id": run_id, "head": head }))
        .await
        .unwrap();
    let (stage, _) = run_until_stage(&h, &run_id, "pr_open", 10).await;
    assert_eq!(stage, "pr_open");

    // Simulate the open PR being rebased onto a newer commit SHA.
    let rebased_sha = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    *h.github.head_sha.lock().unwrap() = rebased_sha.to_owned();
    let mut groups = BTreeMap::new();
    groups.insert(
        "cargo-test".to_owned(),
        vec![CheckRunSummary {
            database_id: 777,
            name: "cargo-test".to_owned(),
            status: "COMPLETED".to_owned(),
            conclusion: Some("SUCCESS".to_owned()),
            completed_at: Some("2026-12-11T18:00:00Z".to_owned()),
            details_url: "https://github.com/example/demo/actions/runs/9/job/777".to_owned(),
            workflow_run_id: Some(9),
            run_attempt: Some(2),
        }],
    );
    *h.github.ci_report.lock().unwrap() = RequiredCiReport {
        single_job_failures: Vec::new(),
        groups,
    };
    *h.github.flaky_matches.lock().unwrap() = vec![FlakyTestMatch {
        test: "db::test_rebased_flake".to_owned(),
        workflow_run_id: 9,
        failed_job_url: "https://github.com/example/demo/actions/runs/9/job/776".to_owned(),
        passed_job_url: "https://github.com/example/demo/actions/runs/9/job/777".to_owned(),
        attempt: 2,
    }];

    let reg = h.controller.config().load_registry();
    order_up_controller::pr_watch::watch_open_prs(
        &h.db,
        h.github.as_ref(),
        h.tracker.as_ref(),
        &reg,
        "operator",
        OffsetDateTime::now_utc(),
    )
    .await
    .unwrap();

    // `published_head` is updated to the live rebased tip AND flaky CI observation still ran.
    let updated =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(updated.published_head.as_deref(), Some(rebased_sha));
    let (outcomes, _) =
        h.db.read_handle()
            .test_health_inputs(Some("example/demo"), "2000-01-01T00:00:00+00:00", 50)
            .await
            .unwrap();
    assert!(
        outcomes
            .iter()
            .any(|o| o.test_name == "db::test_rebased_flake"
                && o.head.as_deref() == Some(rebased_sha)),
        "expected flake check to observe rebased head, got {outcomes:?}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_rebases_verifies_and_merges_pr() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    // Create a feature PR branch from initial_main, then advance `main` in a disjoint file.
    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-101",
        Some(&initial_main),
        "src/feature.rs",
        "pub fn f() -> i32 { 7 }\n",
        "feat: add feature",
    );
    let moved_main = push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "NOTES.md",
        "main moved ahead\n",
        "docs: move main",
    );
    register_open_pr(&h.github, 101, "feat/pr-101", &pr_head);

    // Queue PR #101 via controller RPC.
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 101
        }))
        .await
        .unwrap();
    assert_eq!(queued["status"], "queued");

    // Duplicate enqueue is idempotent.
    let dup = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 101
        }))
        .await
        .unwrap();
    assert_eq!(dup["status"], "already_queued");

    // One inline tick rebases onto moved_main, force-pushes with lease, verifies, sets status, and merges.
    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 1);
    assert_eq!(report.land_dequeued, 0);

    let merged = h.github.merged_prs.lock().unwrap().clone();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].0, 101);
    let merge_bodies = h.github.merge_bodies.lock().unwrap().clone();
    assert_eq!(merge_bodies.len(), 1);
    assert!(
        merge_bodies[0]
            .as_deref()
            .is_some_and(|b| b.contains("Verified-by: ")),
        "squash forge merge must attach a Verified-by trailer: {merge_bodies:?}"
    );
    let rebased_sha = &merged[0].1;
    assert_ne!(rebased_sha, &pr_head, "PR must be rebased onto moved main");
    // Rebased commit's parent must be `moved_main`.
    let parent = git_stdout(&h.bare_repo, &["rev-parse", &format!("{rebased_sha}^")]);
    assert_eq!(parent, moved_main);

    let entries =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(101), None, false, 10)
            .await
            .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].state, LandQueueState::Merged);
    assert_eq!(
        entries[0].rebased_head.as_deref(),
        Some(rebased_sha.as_str())
    );
    assert!(entries[0]
        .patch_id
        .as_deref()
        .is_some_and(|p| !p.is_empty()));

    close_writer(h.writer).await;
}

async fn run_hosted_dry_run_landing(
    approval: Option<&str>,
) -> (order_up_core::land_queue::LandQueueEntry, TestHarness) {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |config| config.land_dry_run = true,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-301",
        Some(&initial_main),
        "src/dry.rs",
        "pub fn dry() {}\n",
        "feat: dry run",
    );
    register_open_pr(&h.github, 301, "feat/pr-301", &pr_head);
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&301)
        .unwrap()
        .review_decision = approval.map(str::to_owned);
    queue_pr(&h, 301).await;
    for _ in 0..4 {
        let _ = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
    }
    let entry = land_entry(&h, 301).await;
    (entry, h)
}

#[tokio::test]
async fn hosted_land_dry_run_simulates_one_landing_without_forge_writes() {
    let (entry, h) = run_hosted_dry_run_landing(Some("APPROVED")).await;
    assert_eq!(entry.state, LandQueueState::Dequeued);
    assert!(
        entry.reason.contains("DRY_RUN_SIMULATED") && entry.reason.contains("nothing was merged"),
        "unexpected reason: {}",
        entry.reason
    );
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    assert!(h.github.merge_methods.lock().unwrap().is_empty());
    assert!(h.github.statuses.lock().unwrap().is_empty());
    assert!(h.github.comments.lock().unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn hosted_land_dry_run_refuses_unapproved_pr_without_forge_writes() {
    let (entry, h) = run_hosted_dry_run_landing(None).await;
    assert_eq!(entry.state, LandQueueState::Dequeued);
    assert!(
        entry.reason.contains("DRY_RUN_SIMULATED") && entry.reason.contains("refused"),
        "unexpected reason: {}",
        entry.reason
    );
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    assert!(h.github.merge_methods.lock().unwrap().is_empty());
    assert!(h.github.statuses.lock().unwrap().is_empty());
    close_writer(h.writer).await;
}

fn register_stack_child(
    gh: &MockGitHub,
    number: u64,
    branch: &str,
    head: &str,
    parent_branch: &str,
) {
    register_open_pr(gh, number, branch, head);
    gh.landing_prs
        .lock()
        .unwrap()
        .get_mut(&number)
        .unwrap()
        .base_ref_name = parent_branch.to_owned();
}

async fn land_entry(h: &TestHarness, pr: u64) -> order_up_core::land_queue::LandQueueEntry {
    h.db.read_handle()
        .list_land_queue(Some("example/demo"), Some(pr), None, false, 10)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("entry")
}

async fn queue_pr(h: &TestHarness, pr: u64) -> Value {
    h.controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": pr
        }))
        .await
        .unwrap()
}

fn minutes_ago(minutes: i64) -> String {
    (OffsetDateTime::now_utc() - time::Duration::minutes(minutes))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}

fn observed_actions_run(id: u64, status: &str, conclusion: Option<&str>) -> ActionsCheckRun {
    ActionsCheckRun {
        head_sha: String::new(),
        status: status.to_owned(),
        conclusion: conclusion.map(str::to_owned),
        check_run_id: Some(id),
        workflow_run_id: Some(777),
        run_attempt: None,
        started_at: Some(minutes_ago(10)),
        completed_at: conclusion.map(|_| minutes_ago(6)),
    }
}

async fn observed_intervals(h: &TestHarness) -> Vec<order_up_db::controller_events::IntervalRow> {
    let now = OffsetDateTime::now_utc().unix_timestamp_nanos() as i64;
    order_up_db::controller_events::query_intervals(
        h.db.read_handle().readers(),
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
    .unwrap()
    .intervals
}

async fn land_one_pr_with_observed_ci(failing_checks_read: bool) -> (TestHarness, i64) {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    h.github
        .commit_checks_fail
        .store(failing_checks_read, Ordering::SeqCst);
    h.github
        .commit_checks_report
        .lock()
        .unwrap()
        .actions_runs
        .extend([
            (
                "ci / test".to_owned(),
                observed_actions_run(9001, "completed", Some("success")),
            ),
            (
                "ci / lint".to_owned(),
                observed_actions_run(9002, "in_progress", None),
            ),
        ]);
    let main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/observed-ci",
        Some(&main),
        "src/observed.rs",
        "pub fn observed() {}\n",
        "feat: observed",
    );
    register_open_pr(&h.github, 303, "feat/observed-ci", &head);
    queue_pr(&h, 303).await;
    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    (h, report.land_merged as i64)
}

#[tokio::test]
async fn land_queue_records_observed_actions_jobs_without_changing_the_landing() {
    let (h, merged) = land_one_pr_with_observed_ci(false).await;
    assert_eq!(merged, 1, "landing is unchanged by recording");
    let entry = land_entry(&h, 303).await;
    assert_eq!(entry.state, LandQueueState::Merged, "{entry:?}");

    let page = observed_intervals(&h).await;
    assert!(
        page.iter()
            .all(|i| i.provider.as_deref() == Some("github-actions")),
        "only observed CI is recorded: {page:?}"
    );
    let test = page
        .iter()
        .find(|i| i.stage.as_deref() == Some("ci / test"))
        .unwrap();
    assert!(test.finished_at_ns.is_some() && test.finished_at_ns > Some(test.started_at_ns));
    assert_eq!(test.run_id.as_deref(), Some("777"));
    let lint = page
        .iter()
        .find(|i| i.stage.as_deref() == Some("ci / lint"))
        .unwrap();
    assert_eq!(lint.finished_at_ns, None, "a running job stays open");
    // Several polls (queue tick plus initial poll) never duplicated a job.
    assert_eq!(page.len(), 2, "{page:?}");
    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_still_lands_when_the_observed_ci_read_fails() {
    let (h, merged) = land_one_pr_with_observed_ci(true).await;
    assert_eq!(merged, 1, "a recording failure must not stall the landing");
    assert_eq!(land_entry(&h, 303).await.state, LandQueueState::Merged);
    assert!(observed_intervals(&h).await.is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_stack_child_blocks_then_retargets_and_merges_after_parent() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    h.github.squash_merge.store(true, Ordering::SeqCst);
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let parent_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-501",
        Some(&initial_main),
        "src/p501.rs",
        "pub fn p501() {}\n",
        "feat: parent",
    );
    let child_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-502",
        Some(&parent_head),
        "src/p502.rs",
        "pub fn p502() {}\n",
        "feat: child",
    );
    register_open_pr(&h.github, 501, "feat/pr-501", &parent_head);
    register_stack_child(&h.github, 502, "feat/pr-502", &child_head, "feat/pr-501");

    assert_eq!(queue_pr(&h, 501).await["status"], "queued");
    let child = queue_pr(&h, 502).await;
    assert_eq!(child["entry"]["state"], "blocked");
    assert_eq!(child["entry"]["depends_on_pr"], 501);

    // Tick 1: parent lands, child stays blocked.
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(land_entry(&h, 502).await.state, LandQueueState::Blocked);

    // Tick 2: child resumes (retarget to main), rebases without replaying the parent, merges.
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);
    assert_eq!(
        h.github.base_updates.lock().unwrap().clone(),
        vec![(502, "main".to_owned())]
    );
    let entry = land_entry(&h, 502).await;
    assert_eq!(entry.state, LandQueueState::Merged);
    assert_eq!(entry.base_branch, "main");
    assert!(entry
        .stack_base
        .as_deref()
        .is_some_and(|b| b.contains(&parent_head)));
    let merged = h.github.merged_prs.lock().unwrap().clone();
    assert_eq!(
        merged.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![501, 502]
    );
    let main_tip = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let child_tree_has_both =
        git_stdout(&h.bare_repo, &["ls-tree", "-r", "--name-only", &main_tip]);
    assert!(
        child_tree_has_both.contains("src/p501.rs") && child_tree_has_both.contains("src/p502.rs")
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_stack_child_stays_blocked_when_parent_dequeued_and_resumes_on_requeue() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let parent_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-511",
        Some(&initial_main),
        "src/p511.rs",
        "pub fn p511() {}\n",
        "feat: parent",
    );
    let child_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-512",
        Some(&parent_head),
        "src/p512.rs",
        "pub fn p512() {}\n",
        "feat: child",
    );
    register_open_pr(&h.github, 511, "feat/pr-511", &parent_head);
    register_stack_child(&h.github, 512, "feat/pr-512", &child_head, "feat/pr-511");
    queue_pr(&h, 511).await;
    queue_pr(&h, 512).await;

    // Parent receives a push after queueing -> dequeued; the child must NOT be dequeued.
    push_file_commit(
        &h.bare_repo,
        "feat/pr-511",
        None,
        "src/p511.rs",
        "pub fn p511() { /* late */ }\n",
        "fix: late push",
    );
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_dequeued, 1);
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    let blocked = land_entry(&h, 512).await;
    assert_eq!(blocked.state, LandQueueState::Blocked);
    assert!(blocked.reason.contains("#511") && blocked.reason.contains("dequeued"));
    // Pre-push guard source: the blocked child's branch still counts as actively queued.
    let guarded =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), None, Some("feat/pr-512"), true, 10)
            .await
            .unwrap();
    assert_eq!(guarded.len(), 1);

    // Re-queue the parent: it lands, then the child resumes and lands.
    let new_parent_head = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/feat/pr-511"]);
    register_open_pr(&h.github, 511, "feat/pr-511", &new_parent_head);
    assert_eq!(queue_pr(&h, 511).await["status"], "queued");
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);
    assert_eq!(land_entry(&h, 512).await.state, LandQueueState::Blocked);
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(land_entry(&h, 512).await.state, LandQueueState::Merged);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_stack_children_dequeued_when_parent_cancelled_and_unrelated_still_lands() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let parent_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-521",
        Some(&initial_main),
        "src/p521.rs",
        "pub fn p521() {}\n",
        "feat: parent",
    );
    let child_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-522",
        Some(&parent_head),
        "src/p522.rs",
        "pub fn p522() {}\n",
        "feat: child",
    );
    let other_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-523",
        Some(&initial_main),
        "src/p523.rs",
        "pub fn p523() {}\n",
        "feat: unrelated",
    );
    register_open_pr(&h.github, 521, "feat/pr-521", &parent_head);
    register_stack_child(&h.github, 522, "feat/pr-522", &child_head, "feat/pr-521");
    register_open_pr(&h.github, 523, "feat/pr-523", &other_head);
    queue_pr(&h, 521).await;
    queue_pr(&h, 522).await;
    queue_pr(&h, 523).await;

    let cancelled = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_remove",
            "repository": "example/demo",
            "pr_number": 521
        }))
        .await
        .unwrap();
    assert_eq!(cancelled["cancelled"], true);

    let r = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r.land_dequeued, 1);
    assert_eq!(r.land_merged, 1);
    let child = land_entry(&h, 522).await;
    assert_eq!(child.state, LandQueueState::Dequeued);
    assert!(child.reason.contains("#521") && child.reason.contains("cancelled"));
    assert_eq!(land_entry(&h, 523).await.state, LandQueueState::Merged);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_rejects_non_default_base_without_open_parent_pr() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-531",
        Some(&initial_main),
        "src/p531.rs",
        "pub fn p531() {}\n",
        "feat: orphan",
    );
    register_stack_child(&h.github, 531, "feat/pr-531", &head, "feat/missing-parent");
    let err = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 531
        }))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no open PR"));
    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_dequeues_on_push_after_queue_and_rebase_conflict() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    // PR #201: queued, then receives an extra push before landing -> must dequeue cleanly.
    let pr201_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-201",
        Some(&initial_main),
        "src/p201.rs",
        "pub fn a() {}\n",
        "feat: p201",
    );
    register_open_pr(&h.github, 201, "feat/pr-201", &pr201_head);
    h.controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 201
        }))
        .await
        .unwrap();
    // Agent pushes another commit after queueing!
    push_file_commit(
        &h.bare_repo,
        "feat/pr-201",
        None,
        "src/p201.rs",
        "pub fn a() { /* late edit */ }\n",
        "fix: pushed after queue",
    );

    // PR #202: edits src/lib.rs in a conflicting way after main edits src/lib.rs -> rebase conflict dequeue.
    let pr202_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-202",
        Some(&initial_main),
        "src/lib.rs",
        "pub fn add(a: i32, b: i32) -> i32 { a + b + 100 }\n",
        "feat: conflicting lib edit",
    );
    // PR #203: clean disjoint PR -> must still land after #201 and #202 dequeue!
    let pr203_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-203",
        Some(&initial_main),
        "src/clean.rs",
        "pub fn clean() -> bool { true }\n",
        "feat: clean pr",
    );
    // Move `main` with a conflicting edit to `src/lib.rs`.
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "src/lib.rs",
        "pub fn add(a: i32, b: i32) -> i32 { a.wrapping_add(b) }\n",
        "refactor: change add on main",
    );
    register_open_pr(&h.github, 202, "feat/pr-202", &pr202_head);
    register_open_pr(&h.github, 203, "feat/pr-203", &pr203_head);
    for pr in [202u64, 203u64] {
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Tick 1: PR #201 dequeues due to push-after-queue.
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_dequeued, 1);

    // Tick 2: PR #202 dequeues due to rebase conflict.
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_dequeued, 1);

    // Tick 3: PR #203 cleanly rebases, verifies, and merges!
    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_merged, 1);

    let e201 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(201), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e201.state, LandQueueState::Dequeued);
    assert!(
        e201.reason.contains("new commits after queueing"),
        "unexpected reason: {}",
        e201.reason
    );

    let e202 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(202), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e202.state, LandQueueState::Dequeued);
    assert!(
        e202.reason.contains("REBASE_CONFLICT"),
        "unexpected reason: {}",
        e202.reason
    );

    let e203 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(203), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e203.state, LandQueueState::Merged);

    let comments = h.github.comments.lock().unwrap().clone();
    assert!(comments.iter().any(|(pr, _)| *pr == 201));
    assert!(comments.iter().any(|(pr, _)| *pr == 202));

    // Reconcile dequeued entries when PR #201 is merged externally and PR #202 is closed externally.
    {
        let mut prs = h.github.landing_prs.lock().unwrap();
        prs.get_mut(&201).unwrap().state = PullRequestState::Merged;
        prs.get_mut(&202).unwrap().state = PullRequestState::Closed;
    }
    let reconciled = h
        .controller
        .reconcile_dequeued_land_queue_now(CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(reconciled, 2);

    let e201_after = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(201), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e201_after.state, LandQueueState::Merged);
    assert!(e201_after.reason.contains("Merged externally"));

    let e202_after = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(202), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e202_after.state, LandQueueState::Cancelled);
    assert!(e202_after.reason.contains("PR closed"));

    close_writer(h.writer).await;
}

async fn seed_test_outcome(h: &TestHarness, test: &str, outcome: &str) {
    h.db.record_test_outcomes(vec![order_up_db::RecordTestOutcomeRequest {
        repository: "example/demo".to_owned(),
        test_name: test.to_owned(),
        source: "seed".to_owned(),
        outcome: outcome.to_owned(),
        head: Some("seedhead".to_owned()),
        branch: None,
        run_id: None,
        detail_url: None,
        observed_at: order_up_core::format_utc_seconds(h.db.now()),
    }])
    .await
    .unwrap();
}

/// Queue PR #401 and return the harness after a single tick.
async fn flaky_retry_single_pr_tick(
    verifier: MockVerifier,
    seed: Option<(&str, &str)>,
) -> (TestHarness, order_up_controller::controller::TickReport) {
    let h =
        setup_harness_with_batch_size(CoderBehavior::AddFeatureAndTest, verifier, None, 1).await;
    if let Some((test, outcome)) = seed {
        seed_test_outcome(&h, test, outcome).await;
    }
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-401",
        Some(&initial_main),
        "src/flaky.rs",
        "pub fn f() -> i32 { 1 }\n",
        "feat: flaky",
    );
    register_open_pr(&h.github, 401, "feat/pr-401", &head);
    h.controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 401
        }))
        .await
        .unwrap();
    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    (h, report)
}

#[tokio::test]
async fn land_queue_retries_all_flaky_failure_and_lands_on_pass() {
    let (h, r) = flaky_retry_single_pr_tick(
        MockVerifier::failing_calls(&[1]),
        Some(("billing::test_rounding", "flaky")),
    )
    .await;
    assert_eq!(r.land_merged, 1);
    assert_eq!(r.land_dequeued, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);
    let report =
        h.db.read_handle()
            .test_health_inputs(Some("example/demo"), "2000-01-01T00:00:00+00:00", 50)
            .await
            .unwrap();
    assert!(
        report.0.iter().any(|o| {
            o.source == "land_queue_flaky_retry"
                && o.outcome == order_up_core::test_health::TestOutcome::Flaky
        }),
        "retry pass must be recorded: {:?}",
        report.0
    );
}

#[tokio::test]
async fn land_queue_all_flaky_retry_exhausted_dequeues_with_retry_on_card() {
    let (h, r) = flaky_retry_single_pr_tick(
        MockVerifier::new(false),
        Some(("billing::test_rounding", "flaky")),
    )
    .await;
    assert_eq!(r.land_dequeued, 1);
    // Original run plus exactly one bounded retry.
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);
    let e = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(401), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e.state, LandQueueState::Dequeued);
    assert_eq!(e.failure_card.as_ref().unwrap().retries, 1);
    assert!(
        e.reason.contains("known-flaky retries spent: 1"),
        "{}",
        e.reason
    );
}

#[tokio::test]
async fn land_queue_non_flaky_failure_dequeues_without_retry() {
    for seed in [None, Some(("billing::test_rounding", "pass"))] {
        let (h, r) = flaky_retry_single_pr_tick(MockVerifier::new(false), seed).await;
        assert_eq!(r.land_dequeued, 1);
        assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
        let e = &h
            .db
            .read_handle()
            .list_land_queue(Some("example/demo"), Some(401), None, false, 5)
            .await
            .unwrap()[0];
        assert_eq!(e.failure_card.as_ref().unwrap().retries, 0);
    }
}

#[tokio::test]
async fn land_queue_batch_retries_all_flaky_failure_before_bisecting() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::failing_calls(&[1]),
        None,
        2,
    )
    .await;
    seed_test_outcome(&h, "billing::test_rounding", "flaky").await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    for (pr, file) in [(411u64, "src/a.rs"), (412u64, "src/b.rs")] {
        let branch = format!("feat/pr-{pr}");
        let head = push_file_commit(
            &h.bare_repo,
            &branch,
            Some(&initial_main),
            file,
            "pub fn f() -> i32 { 1 }\n",
            "feat: batch member",
        );
        register_open_pr(&h.github, pr, &branch, &head);
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }
    let r = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    // Call 1 fails (all flaky), call 2 is the retry of the SAME batch and passes: no bisect.
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);
    assert_eq!(r.land_dequeued, 0);
    assert!(r.land_merged >= 1);
}

#[tokio::test]
async fn land_queue_coalescing_holds_short_batch_until_full() {
    let h = setup_harness_full(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::failing_calls(&[]),
        None,
        2,
        1,
        120,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    for (pr, file) in [(401u64, "a"), (402u64, "b")] {
        let head = push_file_commit(
            &h.bare_repo,
            &format!("feat/pr-{pr}"),
            Some(&initial_main),
            &format!("src/{file}.rs"),
            &format!("pub fn {file}() -> i32 {{ 1 }}\n"),
            "feat: add",
        );
        register_open_pr(&h.github, pr, &format!("feat/pr-{pr}"), &head);
    }
    let add = |pr: u64| {
        h.controller.handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": pr
        }))
    };
    add(401).await.unwrap();

    // Short queue inside the window: nothing starts.
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 0);
    assert!(h.verifier.calls.lock().unwrap().is_empty());
    assert!(h.github.merged_prs.lock().unwrap().is_empty());

    // Second add fills the batch: it proceeds without waiting out the window and lands both PRs
    // with a single verification run.
    add(402).await.unwrap();
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 2);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    assert_eq!(h.github.merged_prs.lock().unwrap().len(), 2);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_coalescing_does_not_rehold_batch_member_after_waiting_checks_pause() {
    let h = setup_harness_full(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::failing_calls(&[]),
        None,
        2,
        1,
        120,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    for (pr, file) in [(421u64, "a"), (422u64, "b")] {
        let head = push_file_commit(
            &h.bare_repo,
            &format!("feat/pr-{pr}"),
            Some(&initial_main),
            &format!("src/{file}.rs"),
            &format!("pub fn {file}() -> i32 {{ 1 }}\n"),
            "feat: add",
        );
        let mut info = register_open_pr(&h.github, pr, &format!("feat/pr-{pr}"), &head);
        if pr == 421 {
            info.checks.pending = 1;
            h.github.landing_prs.lock().unwrap().insert(pr, info);
        }
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Tick 1: batch of 2 verifies once; #421 pauses in waiting_checks and #422 returns queued with batch_id.
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    let e422 = land_entry(&h, 422).await;
    assert_eq!(e422.state, LandQueueState::Queued);
    assert!(
        e422.reason.contains("passed; waiting behind PR #421"),
        "unexpected reason: {}",
        e422.reason
    );

    // Clear #421's pending check -> Tick 2 merges #421.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&421)
        .unwrap()
        .checks
        .pending = 0;
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);

    // No clock advance: #422 already passed a batch, so it is not held a second coalescing window.
    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(
        r3.land_merged, 1,
        "leftover PR must land without a second hold"
    );
    assert_eq!(h.github.merged_prs.lock().unwrap().len(), 2);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_passed_batch_of_three_lands_all_with_single_verifier_run_across_squash_merges()
{
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        3,
    )
    .await;
    // Simulate real GitHub `--squash` merges that mint new commit SHAs on `main`
    // while preserving the exact verified git tree SHA.
    h.github.squash_merge.store(true, Ordering::SeqCst);

    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    for (pr, branch, file, code) in [
        (901u64, "feat/b1", "src/b1.rs", "pub fn b1() -> i32 { 1 }\n"),
        (902u64, "feat/b2", "src/b2.rs", "pub fn b2() -> i32 { 2 }\n"),
        (903u64, "feat/b3", "src/b3.rs", "pub fn b3() -> i32 { 3 }\n"),
    ] {
        let head = push_file_commit(
            &h.bare_repo,
            branch,
            Some(&initial_main),
            file,
            code,
            branch,
        );
        register_open_pr(&h.github, pr, branch, &head);
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 3);
    assert_eq!(report.land_dequeued, 0);
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        1,
        "passing batch of 3 PRs must land all 3 with exactly 1 verifier run"
    );

    let merged = h.github.merged_prs.lock().unwrap().clone();
    let merged_order: Vec<u64> = merged.iter().map(|(n, _)| *n).collect();
    assert_eq!(merged_order, vec![901, 902, 903]);
    for pr in [901u64, 902, 903] {
        assert_eq!(land_entry(&h, pr).await.state, LandQueueState::Merged);
    }

    // Confirm squash merges actually minted new commit SHAs on `main`.
    let final_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    assert_ne!(final_main, merged[2].1);

    let files = git_stdout(
        &h.bare_repo,
        &["ls-tree", "-r", "--name-only", "refs/heads/main"],
    );
    assert!(files.contains("src/b1.rs"));
    assert!(files.contains("src/b2.rs"));
    assert!(files.contains("src/b3.rs"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_batch_stops_and_reverifies_when_main_moves_mid_landing() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        3,
    )
    .await;
    h.github.squash_merge.store(true, Ordering::SeqCst);

    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    for (pr, branch, file, code) in [
        (911u64, "feat/d1", "src/d1.rs", "pub fn d1() -> i32 { 1 }\n"),
        (912u64, "feat/d2", "src/d2.rs", "pub fn d2() -> i32 { 2 }\n"),
        (913u64, "feat/d3", "src/d3.rs", "pub fn d3() -> i32 { 3 }\n"),
    ] {
        let head = push_file_commit(
            &h.bare_repo,
            branch,
            Some(&initial_main),
            file,
            code,
            branch,
        );
        register_open_pr(&h.github, pr, branch, &head);
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Inject an out-of-band push to `main` right after PR #911 merges.
    let bare_clone = h.bare_repo.clone();
    *h.github.after_merge.lock().unwrap() = Some(Arc::new(move |pr_number| {
        if pr_number == 911 {
            push_file_commit(
                &bare_clone,
                "main",
                None,
                "EXTERNAL.md",
                "out of band push\n",
                "docs: external main commit mid-batch",
            );
        }
    }));

    // Tick 1: batch verifies once (#1), #911 merges, external commit hits main -> #912 and #913 MUST stop and NOT merge unverified!
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(r1.land_dequeued, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    assert_eq!(land_entry(&h, 911).await.state, LandQueueState::Merged);
    assert_eq!(land_entry(&h, 912).await.state, LandQueueState::Queued);
    assert_eq!(land_entry(&h, 913).await.state, LandQueueState::Queued);
    assert!(
        land_entry(&h, 912).await.reason.contains("drifted"),
        "unexpected reason: {}",
        land_entry(&h, 912).await.reason
    );

    // Tick 2: #912 and #913 re-verify freshly as a batch on the new main (call #2) and both land!
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 2);
    assert_eq!(r2.land_dequeued, 0);
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        2,
        "remainder must re-verify freshly after external main drift"
    );

    let files = git_stdout(
        &h.bare_repo,
        &["ls-tree", "-r", "--name-only", "refs/heads/main"],
    );
    assert!(files.contains("src/d1.rs"));
    assert!(files.contains("EXTERNAL.md"));
    assert!(files.contains("src/d2.rs"));
    assert!(files.contains("src/d3.rs"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_batch_stops_and_reverifies_remainder_when_trailing_pr_head_changes_mid_landing()
{
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        3,
    )
    .await;

    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    for (pr, branch, file, code) in [
        (921u64, "feat/m1", "src/m1.rs", "pub fn m1() -> i32 { 1 }\n"),
        (922u64, "feat/m2", "src/m2.rs", "pub fn m2() -> i32 { 2 }\n"),
        (923u64, "feat/m3", "src/m3.rs", "pub fn m3() -> i32 { 3 }\n"),
    ] {
        let head = push_file_commit(
            &h.bare_repo,
            branch,
            Some(&initial_main),
            file,
            code,
            branch,
        );
        register_open_pr(&h.github, pr, branch, &head);
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Push a new commit to PR #922 right after PR #921 merges.
    let bare_clone = h.bare_repo.clone();
    let github_clone = h.github.clone();
    *h.github.after_merge.lock().unwrap() = Some(Arc::new(move |pr_number| {
        if pr_number == 921 {
            let new_head = push_file_commit(
                &bare_clone,
                "feat/m2",
                None,
                "src/m2_extra.rs",
                "pub fn extra() -> i32 { 99 }\n",
                "feat: unverified push mid-batch",
            );
            github_clone
                .landing_prs
                .lock()
                .unwrap()
                .get_mut(&922)
                .unwrap()
                .head_ref_oid = new_head;
        }
    }));

    // Tick 1: batch verifies once (#1), #921 merges, #922 is dequeued (pushed after queue),
    // and #923 MUST NOT merge unverified (returns to queued for fresh verification).
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(r1.land_dequeued, 1);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    assert_eq!(land_entry(&h, 921).await.state, LandQueueState::Merged);
    assert_eq!(land_entry(&h, 922).await.state, LandQueueState::Dequeued);
    assert_eq!(
        land_entry(&h, 922)
            .await
            .failure_card
            .as_ref()
            .map(|c| c.kind),
        Some(order_up_core::land_queue::FailureKind::PushedAfterQueue)
    );
    assert_eq!(land_entry(&h, 923).await.state, LandQueueState::Queued);

    // Tick 2: #923 verifies freshly alone (call #2) and lands cleanly!
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);
    assert_eq!(r2.land_dequeued, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);

    let files = git_stdout(
        &h.bare_repo,
        &["ls-tree", "-r", "--name-only", "refs/heads/main"],
    );
    assert!(files.contains("src/m1.rs"));
    assert!(!files.contains("src/m2.rs"));
    assert!(!files.contains("src/m2_extra.rs"));
    assert!(files.contains("src/m3.rs"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_batch_waiting_checks_revalidates_base_and_requeues_on_drift() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    for (pr, branch, file, code) in [
        (931u64, "feat/w1", "src/w1.rs", "pub fn w1() -> i32 { 1 }\n"),
        (932u64, "feat/w2", "src/w2.rs", "pub fn w2() -> i32 { 2 }\n"),
    ] {
        let head = push_file_commit(
            &h.bare_repo,
            branch,
            Some(&initial_main),
            file,
            code,
            branch,
        );
        let mut info = register_open_pr(&h.github, pr, branch, &head);
        if pr == 931 {
            info.checks.pending = 1;
            h.github.landing_prs.lock().unwrap().insert(pr, info);
        }
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Tick 1: batch verifies once (#1); #931 enters `waiting_checks` with persisted base/policy receipt.
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    assert_eq!(
        land_entry(&h, 931).await.state,
        LandQueueState::WaitingChecks
    );
    assert_eq!(land_entry(&h, 932).await.state, LandQueueState::Queued);

    // Out-of-band commit lands on `main` while #931 still has pending external GitHub checks.
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "EXTERNAL_WAIT.md",
        "out of band while waiting\n",
        "docs: external commit while waiting_checks",
    );

    // Tick 2: `advance_waiting_checks` detects base tree drift EVEN WHILE checks are still pending
    // and requeues #931 immediately WITHOUT waiting or merging!
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 0);
    assert_eq!(r2.land_dequeued, 0);
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    let e931 = land_entry(&h, 931).await;
    assert_eq!(e931.state, LandQueueState::Queued);
    assert!(
        e931.reason.contains("drifted while waiting for checks"),
        "unexpected reason: {}",
        e931.reason
    );

    // Clear #931's pending check so Tick 3 can verify and merge both PRs on the new `main`.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&931)
        .unwrap()
        .checks
        .pending = 0;

    // Tick 3: #931 and #932 re-verify freshly as a batch on the new `main` (call #2) and both land!
    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_merged, 2);
    assert_eq!(r3.land_dequeued, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);

    let files = git_stdout(
        &h.bare_repo,
        &["ls-tree", "-r", "--name-only", "refs/heads/main"],
    );
    assert!(files.contains("EXTERNAL_WAIT.md"));
    assert!(files.contains("src/w1.rs"));
    assert!(files.contains("src/w2.rs"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_batch_rejects_retargeted_pr_before_push_and_in_waiting_checks() {
    // Sub-case A: trailing PR retargeted away from `main` mid-landing is dequeued before push/status/merge.
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        3,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let mut orig_heads = BTreeMap::new();
    for (pr, branch, file, code) in [
        (941u64, "feat/r1", "src/r1.rs", "pub fn r1() -> i32 { 1 }\n"),
        (942u64, "feat/r2", "src/r2.rs", "pub fn r2() -> i32 { 2 }\n"),
        (943u64, "feat/r3", "src/r3.rs", "pub fn r3() -> i32 { 3 }\n"),
    ] {
        let head = push_file_commit(
            &h.bare_repo,
            branch,
            Some(&initial_main),
            file,
            code,
            branch,
        );
        orig_heads.insert(pr, head.clone());
        register_open_pr(&h.github, pr, branch, &head);
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    let github_clone = h.github.clone();
    *h.github.after_merge.lock().unwrap() = Some(Arc::new(move |pr_number| {
        if pr_number == 941 {
            github_clone
                .landing_prs
                .lock()
                .unwrap()
                .get_mut(&942)
                .unwrap()
                .base_ref_name = "release-v1".to_owned();
        }
    }));

    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(r1.land_dequeued, 1);
    assert_eq!(land_entry(&h, 941).await.state, LandQueueState::Merged);
    let e942 = land_entry(&h, 942).await;
    assert_eq!(e942.state, LandQueueState::Dequeued);
    assert!(
        e942.reason.contains("base branch changed to `release-v1`"),
        "unexpected reason: {}",
        e942.reason
    );
    // Retargeted PR #942 must NOT have been force-pushed or merged.
    let live_r2 = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/feat/r2"]);
    assert_eq!(live_r2, orig_heads[&942]);
    assert_eq!(land_entry(&h, 943).await.state, LandQueueState::Queued);

    // Tick 2: #943 verifies freshly alone and lands cleanly.
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);

    // Sub-case B: PR retargeted while paused in `waiting_checks` is dequeued cleanly instead of merged.
    let main_now = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let h944 = push_file_commit(
        &h.bare_repo,
        "feat/r4",
        Some(&main_now),
        "src/r4.rs",
        "pub fn r4() -> i32 { 4 }\n",
        "feat: r4",
    );
    let mut pr944 = register_open_pr(&h.github, 944, "feat/r4", &h944);
    pr944.checks.pending = 1;
    h.github.landing_prs.lock().unwrap().insert(944, pr944);
    h.controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 944
        }))
        .await
        .unwrap();

    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_merged, 0);
    assert_eq!(
        land_entry(&h, 944).await.state,
        LandQueueState::WaitingChecks
    );

    {
        let mut prs = h.github.landing_prs.lock().unwrap();
        let p = prs.get_mut(&944).unwrap();
        p.base_ref_name = "release-v2".to_owned();
        p.checks.pending = 0;
    }

    let r4 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r4.land_merged, 0);
    assert_eq!(r4.land_dequeued, 1);
    let e944 = land_entry(&h, 944).await;
    assert_eq!(e944.state, LandQueueState::Dequeued);
    assert!(
        e944.reason.contains("base branch changed to `release-v2`"),
        "unexpected reason: {}",
        e944.reason
    );
    assert!(!h
        .github
        .merged_prs
        .lock()
        .unwrap()
        .iter()
        .any(|(pr, _)| *pr == 944));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_batch_cancelling_diffs_fall_back_to_individual_verification_for_scoped_stages()
{
    let manifest = r#"version = 2

[stages.rust-unit]
name = "Rust unit"
trigger = ["verification"]
argv = ["true"]
paths = ["src/**"]

[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
"#;
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        Some(manifest),
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    // PR #951 adds `src/cancel.rs`.
    let h951 = push_file_commit(
        &h.bare_repo,
        "feat/c1",
        Some(&initial_main),
        "src/cancel.rs",
        "pub fn cancel() -> i32 { 1 }\n",
        "feat: add src/cancel.rs",
    );

    // PR #952 has two commits from `initial_main`: commit 1 adds identical `src/cancel.rs`
    // (skipped on rebase onto #951), commit 2 removes `src/cancel.rs` and adds `docs/note.md`.
    // In a combined batch, `initial_main..stack_tip` touches ONLY `docs/note.md` (`src/cancel.rs`
    // cancels out), which would skip `rust-unit` unless cancelling-diff coverage is enforced!
    let tmp = TempDir::new().unwrap();
    let clone = tmp.path().join("c952");
    git_cmd(
        tmp.path(),
        &[
            "clone",
            h.bare_repo.to_str().unwrap(),
            clone.to_str().unwrap(),
        ],
    );
    git_cmd(&clone, &["config", "user.name", "Test"]);
    git_cmd(&clone, &["config", "user.email", "test@example.com"]);
    git_cmd(&clone, &["checkout", "-b", "feat/c2", &initial_main]);
    std::fs::create_dir_all(clone.join("src")).unwrap();
    std::fs::write(
        clone.join("src/cancel.rs"),
        "pub fn cancel() -> i32 { 1 }\n",
    )
    .unwrap();
    git_cmd(&clone, &["add", "src/cancel.rs"]);
    git_cmd(&clone, &["commit", "-m", "feat: add src/cancel.rs"]);
    std::fs::remove_file(clone.join("src/cancel.rs")).unwrap();
    std::fs::create_dir_all(clone.join("docs")).unwrap();
    std::fs::write(clone.join("docs/note.md"), "note\n").unwrap();
    git_cmd(&clone, &["add", "-A"]);
    git_cmd(
        &clone,
        &["commit", "-m", "chore: revert src/cancel.rs and add docs"],
    );
    let h952 = git_stdout(&clone, &["rev-parse", "HEAD"]);
    git_cmd(&clone, &["push", "origin", "feat/c2"]);

    register_open_pr(&h.github, 951, "feat/c1", &h951);
    register_open_pr(&h.github, 952, "feat/c2", &h952);
    for pr in [951u64, 952u64] {
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Tick 1: cancelling diffs detected -> falls back to individual verification of #951 (runs `rust-unit`!).
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(land_entry(&h, 951).await.state, LandQueueState::Merged);
    assert_eq!(land_entry(&h, 952).await.state, LandQueueState::Queued);

    // Tick 2: #952 verifies individually against new `main` (which has `src/cancel.rs`), so `rust-unit` runs for #952 too!
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);
    assert_eq!(land_entry(&h, 952).await.state, LandQueueState::Merged);

    let calls = h.verifier.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2, "expected 2 individual runs, got: {calls:?}");
    for (idx, (phase, stages)) in calls.iter().enumerate() {
        assert_eq!(phase, "verification");
        assert!(
            stages.iter().any(|s| s == "rust-unit"),
            "verifier call #{idx} must run path-scoped `rust-unit`, got stages: {stages:?}"
        );
    }

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_small_batch_bisects_on_failure() {
    // Call 1 = combined batch (#301+#302) fails; Call 2 = bisected #301 passes; Call 3 = #302 fails.
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::failing_calls(&[1, 3]),
        None,
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr301_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-301",
        Some(&initial_main),
        "src/good.rs",
        "pub fn good() -> i32 { 1 }\n",
        "feat: good pr",
    );
    let pr302_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-302",
        Some(&initial_main),
        "src/bad.rs",
        "pub fn bad() -> i32 { 0 }\n",
        "feat: bad pr",
    );
    register_open_pr(&h.github, 301, "feat/pr-301", &pr301_head);
    register_open_pr(&h.github, 302, "feat/pr-302", &pr302_head);

    for pr in [301u64, 302u64] {
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Tick 1: batch of 2 fails (call #1) -> bisects -> left half #301 verifies (call #2) & merges!
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(r1.land_dequeued, 0);

    // Tick 2: remaining #302 verifies alone (call #3) -> fails & dequeues with PR comment!
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 0);
    assert_eq!(r2.land_dequeued, 1);

    assert_eq!(h.verifier.calls.lock().unwrap().len(), 3);
    let merged = h.github.merged_prs.lock().unwrap().clone();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].0, 301);

    let e301 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(301), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e301.state, LandQueueState::Merged);

    let e302 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(302), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e302.state, LandQueueState::Dequeued);
    assert!(
        e302.reason.contains("VERIFICATION_FAILED"),
        "unexpected reason: {}",
        e302.reason
    );
    let card = e302.failure_card.as_ref().expect("failure card persisted");
    assert_eq!(
        card.kind,
        order_up_core::land_queue::FailureKind::VerificationFailed
    );
    assert!(card.stage.is_some());
    assert_eq!(
        card.requeue_command,
        "order-up-pr queue add 302 --repo example/demo"
    );
    assert!(card.serialized_len() <= order_up_core::land_queue::FAILURE_CARD_MAX_BYTES);
    assert!(h
        .github
        .comments
        .lock()
        .unwrap()
        .iter()
        .any(|(pr, body)| *pr == 302 && body.contains("requeue: order-up-pr queue add 302")));
    assert!(h
        .github
        .comments
        .lock()
        .unwrap()
        .iter()
        .any(|(pr, _)| *pr == 302));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_batch_failure_isolates_path_scoped_suspect_without_bisecting() {
    // Call 1 = combined batch fails at the `src/**`-scoped stage. Only #502 touches `src/`,
    // so it is dequeued directly and #501 is re-verified once (call 2) and lands in one tick.
    let manifest = r#"version = 2

[stages.rust-unit]
name = "Rust unit"
trigger = ["verification"]
argv = ["true"]
paths = ["src/**"]

[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["true"]
"#;
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::failing_calls(&[1]),
        Some(manifest),
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr501_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-501",
        Some(&initial_main),
        "plugin/a.js",
        "export const a = 1;\n",
        "feat: plugin change",
    );
    let pr502_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-502",
        Some(&initial_main),
        "src/bad.rs",
        "pub fn bad() -> i32 { 0 }\n",
        "feat: src change",
    );
    register_open_pr(&h.github, 501, "feat/pr-501", &pr501_head);
    register_open_pr(&h.github, 502, "feat/pr-502", &pr502_head);
    for pr in [501u64, 502u64] {
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(r1.land_dequeued, 1);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);

    let merged = h.github.merged_prs.lock().unwrap().clone();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].0, 501);

    let e502 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(502), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e502.state, LandQueueState::Dequeued);
    let card = e502.failure_card.as_ref().expect("failure card persisted");
    assert_eq!(card.stage.as_deref(), Some("rust-unit"));
    assert!(card
        .notes
        .as_deref()
        .is_some_and(|n| n.contains("culprit selection")));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_cancelled_entry_cannot_be_overwritten_or_merged() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr401_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-401",
        Some(&initial_main),
        "src/p401.rs",
        "pub fn p401() {}\n",
        "feat: p401",
    );
    register_open_pr(&h.github, 401, "feat/pr-401", &pr401_head);

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 401
        }))
        .await
        .unwrap();
    let entry_id = queued["entry"]["id"].as_i64().unwrap();

    // Cancel via RPC before landing runs.
    let cancelled = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_remove",
            "repository": "example/demo",
            "pr_number": 401,
            "reason": "Owner withdrew PR"
        }))
        .await
        .unwrap();
    assert_eq!(cancelled["cancelled"], true);

    // Concurrent worker attempting to advance a cancelled entry must be rejected (Ok(false)).
    let updated =
        h.db.update_land_queue_state(order_up_db::UpdateLandQueueStateRequest {
            id: entry_id,
            state: LandQueueState::Merging,
            rebased_head: Some(pr401_head.clone()),
            patch_id: None,
            reason: Some("Stale worker transition".to_owned()),
            failing_checks: Some(Vec::new()),
            failure_card: None,
            batch_id: None,
        })
        .await
        .unwrap();
    assert!(
        !updated,
        "cancelled land_queue row must not be overwritten back to an active state"
    );

    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 0);
    assert!(h.github.merged_prs.lock().unwrap().is_empty());

    let entry = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(401), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(entry.state, LandQueueState::Cancelled);
    assert_eq!(entry.reason, "Owner withdrew PR");

    // Recording a speculative lane for a cancelled entry must also be rejected (`Ok(None)`).
    let rejected_lane =
        h.db.record_speculative_lane(order_up_db::RecordSpeculativeLaneRequest {
            train_id: "train-cancelled".to_owned(),
            entry_id,
            repository: "example/demo".to_owned(),
            pr_number: 401,
            lane_index: 0,
            base_sha: initial_main.clone(),
            queued_head: pr401_head.clone(),
            speculative_head: pr401_head.clone(),
            speculative_tree: "a".repeat(40),
            policy_hash: "policy-1".to_owned(),
            predecessor_entry_ids: Vec::new(),
            detail: "should be rejected".to_owned(),
        })
        .await
        .unwrap();
    assert_eq!(
        rejected_lane, None,
        "cancelled land_queue row must refuse speculative lane creation"
    );

    close_writer(h.writer).await;
}

// Real Git checkouts, bundles and ref updates can stall under load. Keep
// this deadlock guard separate from the cancellation and shutdown deadlines.
const LAND_GIT_TIMEOUT: Duration = Duration::from_secs(30);

#[tokio::test]
async fn land_queue_cancels_in_flight_verifier_when_entry_cancelled_in_db() {
    let verifier_started = Arc::new(tokio::sync::Notify::new());
    let h = setup_harness_with_land_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::blocking_until_cancelled(verifier_started.clone()),
        None,
        1,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-701",
        Some(&initial_main),
        "src/p701.rs",
        "pub fn p701() -> i32 { 701 }\n",
        "feat: p701",
    );
    register_open_pr(&h.github, 701, "feat/pr-701", &pr_head);

    let controller = Arc::new(h.controller);
    let queued = controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 701
        }))
        .await
        .unwrap();
    let entry_id = queued["entry"]["id"].as_i64().unwrap();

    let parent_cancel = CancellationToken::new();
    let tick_controller = Arc::clone(&controller);
    let tick_cancel = parent_cancel.clone();
    let tick_handle =
        tokio::spawn(async move { tick_controller.run_tick(tick_cancel, true).await });

    // Wait until verification is actively in flight inside the mock verifier.
    tokio::time::timeout(LAND_GIT_TIMEOUT, verifier_started.notified())
        .await
        .expect("verifier should start running for queued PR");

    let mid_entry =
        h.db.get_land_queue_entry(entry_id)
            .await
            .unwrap()
            .expect("land queue entry must exist");
    assert_eq!(mid_entry.state, LandQueueState::Verifying);

    // Cancel the entry while verification is running.
    let cancelled = controller
        .handle_rpc(json!({
            "action": "land_queue_remove",
            "repository": "example/demo",
            "pr_number": 701,
            "reason": "Cancelled mid-verification"
        }))
        .await
        .unwrap();
    assert_eq!(cancelled["cancelled"], true);

    // The verifier must receive cancellation promptly and the tick must finish cleanly.
    let report = tokio::time::timeout(Duration::from_secs(5), tick_handle)
        .await
        .expect("in-flight verifier should be cancelled promptly after DB cancellation")
        .expect("tick task should not panic")
        .expect("tick should succeed");

    assert!(
        !parent_cancel.is_cancelled(),
        "cancelling a DB entry must only cancel the child verifier token, not the controller token"
    );
    assert!(
        h.verifier.cancelled_calls.load(Ordering::SeqCst) >= 1,
        "expected verifier to observe cancellation"
    );
    assert_eq!(report.land_merged, 0);
    assert_eq!(report.land_dequeued, 0);
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    assert!(
        h.github.comments.lock().unwrap().is_empty(),
        "cancelled entry must not post a dequeue comment"
    );

    let final_entry =
        h.db.get_land_queue_entry(entry_id)
            .await
            .unwrap()
            .expect("land queue entry must exist");
    assert_eq!(
        final_entry.state,
        LandQueueState::Cancelled,
        "cancelled entry must stay Cancelled and never be overwritten to Dequeued"
    );
    assert_eq!(final_entry.reason, "Cancelled mid-verification");

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_runs_distinct_repositories_concurrently_without_head_of_line_blocking() {
    let tmp = TempDir::new().unwrap();
    let bare_a = create_bare_seed_repo(&tmp.path().join("repo-a"));
    let bare_b = create_bare_seed_repo(&tmp.path().join("repo-b"));
    let state_dir = tmp.path().join("state");
    let inputs_dir = state_dir.join("inputs");
    std::fs::create_dir_all(&inputs_dir).unwrap();

    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        r#"version = 2

[targets.repo-a]
name = "Repo A"
project = "LAB"
repository = "owner/repo-a"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."

[targets.repo-b]
name = "Repo B"
project = "LAB"
repository = "owner/repo-b"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."
"#,
    )
    .unwrap();

    let key_file = tmp.path().join("lific.key");
    std::fs::write(&key_file, "test-key\n").unwrap();

    let db_dir = pipeline_db_dir();
    let db_path = db_dir.path().join("runs.sqlite3");
    let (wdb, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let db = Arc::new(wdb);

    let mut repositories = BTreeMap::new();
    repositories.insert("repo-a".to_owned(), bare_a.to_string_lossy().into_owned());
    repositories.insert("repo-b".to_owned(), bare_b.to_string_lossy().into_owned());

    let config = ControllerConfig {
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
        metrics_path: None,
        ntfy: None,
        buzz: None,
        pr_repair_after: BTreeMap::new(),
        repositories,
        projects_file: Some(projects_file),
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
        land_flaky_retries: 0,
        land_exec_error_retries: 2,
        land_conflict_recoveries: 1,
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
    };

    let issue = Issue {
        id: 158,
        identifier: "LAB-158".to_owned(),
        project_id: 1,
        title: "Concurrent multi-repo land queue".to_owned(),
        description: None,
        status: "todo".to_owned(),
        seq: Some(1),
        source: None,
        labels: Vec::new(),
        waits: Vec::new(),
        extra: Map::new(),
    };

    let repo_a_started = Arc::new(tokio::sync::Notify::new());
    let release_repo_a = Arc::new(tokio::sync::Notify::new());
    let verifier = Arc::new(MockVerifier::new(true).with_target_gate(
        "repo-a",
        repo_a_started.clone(),
        release_repo_a.clone(),
    ));
    let github = Arc::new(MockGitHub::new());
    github
        .bare_repos
        .lock()
        .unwrap()
        .insert("owner/repo-a".to_owned(), bare_a.clone());
    github
        .bare_repos
        .lock()
        .unwrap()
        .insert("owner/repo-b".to_owned(), bare_b.clone());

    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let git = GitOps::new(runner.clone());
    let controller = Arc::new(Controller::new(ControllerDeps {
        config: Arc::new(config),
        db: db.clone(),
        tracker: Arc::new(MockTracker::new(issue)),
        github: github.clone(),
        paseo: Arc::new(MockPaseo::new(CoderBehavior::AddFeatureAndTest)),
        verifier: verifier.clone(),
        git,
        runner,
        channels: vec![Arc::new(CapturingChannel::new())],
        inputs_dir: Arc::from(inputs_dir),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    }));

    let main_a = git_stdout(&bare_a, &["rev-parse", "refs/heads/main"]);
    let head_a = push_file_commit(
        &bare_a,
        "feat/repo-a-pr",
        Some(&main_a),
        "src/repo_a.rs",
        "pub fn a() -> i32 { 1 }\n",
        "feat: repo-a change",
    );
    let mut pr_a = register_open_pr(&github, 801, "feat/repo-a-pr", &head_a);
    pr_a.url = "https://github.com/owner/repo-a/pull/801".to_owned();
    github.landing_prs.lock().unwrap().insert(801, pr_a);

    let main_b = git_stdout(&bare_b, &["rev-parse", "refs/heads/main"]);
    let head_b = push_file_commit(
        &bare_b,
        "feat/repo-b-pr",
        Some(&main_b),
        "src/repo_b.rs",
        "pub fn b() -> i32 { 2 }\n",
        "feat: repo-b change",
    );
    let mut pr_b = register_open_pr(&github, 802, "feat/repo-b-pr", &head_b);
    pr_b.url = "https://github.com/owner/repo-b/pull/802".to_owned();
    github.landing_prs.lock().unwrap().insert(802, pr_b);

    let add_a = controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "owner/repo-a",
            "pr_number": 801
        }))
        .await
        .unwrap();
    let entry_a_id = add_a["entry"]["id"].as_i64().unwrap();

    let add_b = controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "owner/repo-b",
            "pr_number": 802
        }))
        .await
        .unwrap();
    let entry_b_id = add_b["entry"]["id"].as_i64().unwrap();

    let tick_controller = Arc::clone(&controller);
    let tick_handle = tokio::spawn(async move {
        tick_controller
            .run_tick(CancellationToken::new(), true)
            .await
    });

    // Wait for `owner/repo-a` to block inside its verifier.
    tokio::time::timeout(LAND_GIT_TIMEOUT, repo_a_started.notified())
        .await
        .expect("repo-a verifier should start");

    // While `owner/repo-a` is still blocked verifying, `owner/repo-b` must verify and merge
    // completely without waiting on `owner/repo-a`.
    let repo_b_merged = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(entry) = db.get_land_queue_entry(entry_b_id).await.unwrap() {
                if entry.state == LandQueueState::Merged {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(
        repo_b_merged.is_ok(),
        "owner/repo-b must merge while owner/repo-a is still blocked in verification"
    );

    // Confirm `owner/repo-a` is still in `Verifying` right when `owner/repo-b` merged.
    let entry_a_mid = db.get_land_queue_entry(entry_a_id).await.unwrap().unwrap();
    assert_eq!(
        entry_a_mid.state,
        LandQueueState::Verifying,
        "owner/repo-a should still be verifying when owner/repo-b finishes merging"
    );

    // Release `owner/repo-a` and verify it also completes and merges cleanly.
    release_repo_a.notify_one();
    let report = tokio::time::timeout(Duration::from_secs(5), tick_handle)
        .await
        .expect("tick should finish once repo-a is released")
        .expect("tick task should not panic")
        .expect("tick should succeed");

    assert_eq!(report.land_merged, 2);
    assert_eq!(report.land_dequeued, 0);

    let entry_a_final = db.get_land_queue_entry(entry_a_id).await.unwrap().unwrap();
    let entry_b_final = db.get_land_queue_entry(entry_b_id).await.unwrap().unwrap();
    assert_eq!(entry_a_final.state, LandQueueState::Merged);
    assert_eq!(entry_b_final.state, LandQueueState::Merged);

    let files_a = git_stdout(
        &bare_a,
        &["ls-tree", "-r", "--name-only", "refs/heads/main"],
    );
    let files_b = git_stdout(
        &bare_b,
        &["ls-tree", "-r", "--name-only", "refs/heads/main"],
    );
    assert!(files_a.contains("src/repo_a.rs"));
    assert!(files_b.contains("src/repo_b.rs"));

    close_writer(writer).await;
}

#[tokio::test]
async fn land_queue_serializes_same_repository_targets_while_running_distinct_repos_concurrently() {
    let tmp = TempDir::new().unwrap();
    let bare_shared = create_bare_seed_repo(&tmp.path().join("shared"));
    let bare_other = create_bare_seed_repo(&tmp.path().join("other"));
    let state_dir = tmp.path().join("state");
    let inputs_dir = state_dir.join("inputs");
    std::fs::create_dir_all(&inputs_dir).unwrap();

    // Create a second base branch (`release`) in `bare_shared` so two distinct targets
    // reference the exact same repository (with different casing).
    let shared_main = git_stdout(&bare_shared, &["rev-parse", "refs/heads/main"]);
    git_cmd(
        &bare_shared,
        &["update-ref", "refs/heads/release", &shared_main],
    );

    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        r#"version = 2

[targets.shared-a]
name = "Shared Main"
project = "LAB"
repository = "Owner/Shared"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."

[targets.shared-b]
name = "Shared Release"
project = "LAB"
repository = "owner/shared"
branch = "release"
status_context = "kitchen/verification"
deployment = "Manual."

[targets.other]
name = "Other Repo"
project = "LAB"
repository = "owner/other"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."
"#,
    )
    .unwrap();

    let key_file = tmp.path().join("lific.key");
    std::fs::write(&key_file, "test-key\n").unwrap();

    let db_dir = pipeline_db_dir();
    let db_path = db_dir.path().join("runs.sqlite3");
    let (wdb, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let db = Arc::new(wdb);

    let mut repositories = BTreeMap::new();
    repositories.insert(
        "shared-a".to_owned(),
        bare_shared.to_string_lossy().into_owned(),
    );
    repositories.insert(
        "shared-b".to_owned(),
        bare_shared.to_string_lossy().into_owned(),
    );
    repositories.insert(
        "other".to_owned(),
        bare_other.to_string_lossy().into_owned(),
    );

    let config = ControllerConfig {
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
        metrics_path: None,
        ntfy: None,
        buzz: None,
        pr_repair_after: BTreeMap::new(),
        repositories,
        projects_file: Some(projects_file),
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
        land_flaky_retries: 0,
        land_exec_error_retries: 2,
        land_conflict_recoveries: 1,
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
    };

    let issue = Issue {
        id: 159,
        identifier: "LAB-158".to_owned(),
        project_id: 1,
        title: "Serialize same-repo targets".to_owned(),
        description: None,
        status: "todo".to_owned(),
        seq: Some(1),
        source: None,
        labels: Vec::new(),
        waits: Vec::new(),
        extra: Map::new(),
    };

    let shared_a_started = Arc::new(tokio::sync::Notify::new());
    let release_shared_a = Arc::new(tokio::sync::Notify::new());
    let verifier = Arc::new(MockVerifier::new(true).with_target_gate(
        "shared-a",
        shared_a_started.clone(),
        release_shared_a.clone(),
    ));
    let github = Arc::new(MockGitHub::new());
    github
        .bare_repos
        .lock()
        .unwrap()
        .insert("owner/shared".to_owned(), bare_shared.clone());
    github
        .bare_repos
        .lock()
        .unwrap()
        .insert("owner/other".to_owned(), bare_other.clone());

    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let git = GitOps::new(runner.clone());
    let controller = Arc::new(Controller::new(ControllerDeps {
        config: Arc::new(config),
        db: db.clone(),
        tracker: Arc::new(MockTracker::new(issue)),
        github: github.clone(),
        paseo: Arc::new(MockPaseo::new(CoderBehavior::AddFeatureAndTest)),
        verifier: verifier.clone(),
        git,
        runner,
        channels: vec![Arc::new(CapturingChannel::new())],
        inputs_dir: Arc::from(inputs_dir),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    }));

    let head_a = push_file_commit(
        &bare_shared,
        "feat/shared-a",
        Some(&shared_main),
        "src/shared_a.rs",
        "pub fn shared_a() -> i32 { 1 }\n",
        "feat: shared-a",
    );
    let mut pr_a = register_open_pr(&github, 901, "feat/shared-a", &head_a);
    pr_a.url = "https://github.com/Owner/Shared/pull/901".to_owned();
    github.landing_prs.lock().unwrap().insert(901, pr_a);

    let head_b = push_file_commit(
        &bare_shared,
        "feat/shared-b",
        Some(&shared_main),
        "src/shared_b.rs",
        "pub fn shared_b() -> i32 { 2 }\n",
        "feat: shared-b",
    );
    let mut pr_b = register_open_pr(&github, 902, "feat/shared-b", &head_b);
    pr_b.url = "https://github.com/owner/shared/pull/902".to_owned();
    pr_b.base_ref_name = "release".to_owned();
    github.landing_prs.lock().unwrap().insert(902, pr_b);

    let other_main = git_stdout(&bare_other, &["rev-parse", "refs/heads/main"]);
    let head_other = push_file_commit(
        &bare_other,
        "feat/other-pr",
        Some(&other_main),
        "src/other.rs",
        "pub fn other() -> i32 { 3 }\n",
        "feat: other",
    );
    let mut pr_other = register_open_pr(&github, 903, "feat/other-pr", &head_other);
    pr_other.url = "https://github.com/owner/other/pull/903".to_owned();
    github.landing_prs.lock().unwrap().insert(903, pr_other);

    let entry_a_id = match db
        .enqueue_land_pr(order_up_db::EnqueueLandRequest {
            repository: "Owner/Shared".to_owned(),
            target_id: "shared-a".to_owned(),
            pr_number: 901,
            pr_url: "https://github.com/Owner/Shared/pull/901".to_owned(),
            branch: "feat/shared-a".to_owned(),
            base_branch: "main".to_owned(),
            queued_head: head_a,
            patch_id: None,
            run_id: None,
            queued_by: "test".to_owned(),
            depends_on_pr: None,
        })
        .await
        .unwrap()
    {
        order_up_db::EnqueueLandOutcome::Queued(e) => e.id,
        order_up_db::EnqueueLandOutcome::AlreadyQueued(e) => e.id,
    };

    let entry_b_id = match db
        .enqueue_land_pr(order_up_db::EnqueueLandRequest {
            repository: "owner/shared".to_owned(),
            target_id: "shared-b".to_owned(),
            pr_number: 902,
            pr_url: "https://github.com/owner/shared/pull/902".to_owned(),
            branch: "feat/shared-b".to_owned(),
            base_branch: "release".to_owned(),
            queued_head: head_b,
            patch_id: None,
            run_id: None,
            queued_by: "test".to_owned(),
            depends_on_pr: None,
        })
        .await
        .unwrap()
    {
        order_up_db::EnqueueLandOutcome::Queued(e) => e.id,
        order_up_db::EnqueueLandOutcome::AlreadyQueued(e) => e.id,
    };

    let entry_other_id = match db
        .enqueue_land_pr(order_up_db::EnqueueLandRequest {
            repository: "owner/other".to_owned(),
            target_id: "other".to_owned(),
            pr_number: 903,
            pr_url: "https://github.com/owner/other/pull/903".to_owned(),
            branch: "feat/other-pr".to_owned(),
            base_branch: "main".to_owned(),
            queued_head: head_other,
            patch_id: None,
            run_id: None,
            queued_by: "test".to_owned(),
            depends_on_pr: None,
        })
        .await
        .unwrap()
    {
        order_up_db::EnqueueLandOutcome::Queued(e) => e.id,
        order_up_db::EnqueueLandOutcome::AlreadyQueued(e) => e.id,
    };

    let tick_controller = Arc::clone(&controller);
    let tick_handle = tokio::spawn(async move {
        tick_controller
            .run_tick(CancellationToken::new(), true)
            .await
    });

    // Wait for `shared-a` to block inside its verifier.
    tokio::time::timeout(LAND_GIT_TIMEOUT, shared_a_started.notified())
        .await
        .expect("shared-a verifier should start");

    // Distinct repository (`owner/other`) must merge concurrently while `shared-a` is blocked.
    let other_merged = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(entry) = db.get_land_queue_entry(entry_other_id).await.unwrap() {
                if entry.state == LandQueueState::Merged {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(
        other_merged.is_ok(),
        "owner/other must merge while Owner/Shared is verifying"
    );

    // Second target pointing at the same repository (`shared-b` -> `owner/shared`) must remain
    // strictly serialized behind `shared-a` (still `Queued`, never started concurrently).
    let entry_a_mid = db.get_land_queue_entry(entry_a_id).await.unwrap().unwrap();
    let entry_b_mid = db.get_land_queue_entry(entry_b_id).await.unwrap().unwrap();
    assert_eq!(entry_a_mid.state, LandQueueState::Verifying);
    assert_eq!(
        entry_b_mid.state,
        LandQueueState::Queued,
        "second target on the same repository must wait until first target finishes"
    );

    // Release `shared-a`; then `shared-a` finishes and `shared-b` runs sequentially after it.
    release_shared_a.notify_one();
    let report = tokio::time::timeout(Duration::from_secs(5), tick_handle)
        .await
        .expect("tick should finish once shared-a is released")
        .expect("tick task should not panic")
        .expect("tick should succeed");

    assert_eq!(report.land_merged, 3);
    assert_eq!(report.land_dequeued, 0);
    assert_eq!(
        db.get_land_queue_entry(entry_a_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        LandQueueState::Merged
    );
    assert_eq!(
        db.get_land_queue_entry(entry_b_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        LandQueueState::Merged
    );
    assert_eq!(
        db.get_land_queue_entry(entry_other_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        LandQueueState::Merged
    );

    close_writer(writer).await;
}

#[tokio::test]
async fn land_queue_controller_shutdown_preserves_verifying_entry_without_dequeuing() {
    let verifier_started = Arc::new(tokio::sync::Notify::new());
    let h = setup_harness_with_land_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::blocking_until_cancelled(verifier_started.clone()),
        None,
        1,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-702",
        Some(&initial_main),
        "src/p702.rs",
        "pub fn p702() -> i32 { 702 }\n",
        "feat: p702",
    );
    register_open_pr(&h.github, 702, "feat/pr-702", &pr_head);

    let controller = Arc::new(h.controller);
    let queued = controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 702
        }))
        .await
        .unwrap();
    let entry_id = queued["entry"]["id"].as_i64().unwrap();

    let parent_cancel = CancellationToken::new();
    let tick_controller = Arc::clone(&controller);
    let tick_cancel = parent_cancel.clone();
    let tick_handle =
        tokio::spawn(async move { tick_controller.run_tick(tick_cancel, true).await });

    tokio::time::timeout(LAND_GIT_TIMEOUT, verifier_started.notified())
        .await
        .expect("verifier should start running");

    assert_eq!(
        h.db.get_land_queue_entry(entry_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        LandQueueState::Verifying
    );

    // Trigger controller shutdown/restart (NOT DB entry cancellation).
    parent_cancel.cancel();

    let report = tokio::time::timeout(Duration::from_secs(5), tick_handle)
        .await
        .expect("verifier should stop promptly on controller shutdown")
        .expect("tick task should not panic")
        .expect("tick should return cleanly on shutdown");

    assert!(
        h.verifier.cancelled_calls.load(Ordering::SeqCst) >= 1,
        "expected verifier to observe controller shutdown cancellation"
    );
    assert_eq!(report.land_merged, 0);
    assert_eq!(report.land_dequeued, 0);
    assert!(
        h.github.comments.lock().unwrap().is_empty(),
        "controller shutdown must never post a dequeue failure comment"
    );
    assert_eq!(
        h.db.get_land_queue_entry(entry_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        LandQueueState::Verifying,
        "controller shutdown must leave entry active (`Verifying`) for Step-2 recovery on restart"
    );

    // Simulate restart: Step 2 recovers `Verifying -> Queued`, and next tick merges cleanly.
    h.verifier
        .block_until_cancelled
        .store(false, Ordering::SeqCst);
    let recover = controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(recover.land_dequeued, 0);
    assert_eq!(
        h.db.get_land_queue_entry(entry_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        LandQueueState::Queued
    );

    let landed = controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(landed.land_merged, 1);
    assert_eq!(landed.land_dequeued, 0);
    assert_eq!(
        h.db.get_land_queue_entry(entry_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        LandQueueState::Merged
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_controller_schedules_new_repo_on_next_tick_while_first_repo_verifies() {
    let tmp = TempDir::new().unwrap();
    let bare_a = create_bare_seed_repo(&tmp.path().join("repo-a"));
    let bare_b = create_bare_seed_repo(&tmp.path().join("repo-b"));
    let state_dir = tmp.path().join("state");
    let inputs_dir = state_dir.join("inputs");
    std::fs::create_dir_all(&inputs_dir).unwrap();

    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        r#"version = 2

[targets.repo-a]
name = "Repo A"
project = "LAB"
repository = "owner/repo-a"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."

[targets.repo-b]
name = "Repo B"
project = "LAB"
repository = "owner/repo-b"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."
"#,
    )
    .unwrap();

    let key_file = tmp.path().join("lific.key");
    std::fs::write(&key_file, "test-key\n").unwrap();

    let db_dir = pipeline_db_dir();
    let db_path = db_dir.path().join("runs.sqlite3");
    let (wdb, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let db = Arc::new(wdb);

    let mut repositories = BTreeMap::new();
    repositories.insert("repo-a".to_owned(), bare_a.to_string_lossy().into_owned());
    repositories.insert("repo-b".to_owned(), bare_b.to_string_lossy().into_owned());

    let config = ControllerConfig {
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
        metrics_path: None,
        ntfy: None,
        buzz: None,
        pr_repair_after: BTreeMap::new(),
        repositories,
        projects_file: Some(projects_file),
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
        land_flaky_retries: 0,
        land_exec_error_retries: 2,
        land_conflict_recoveries: 1,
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
        plugin_dir: Some(state_dir.join("no-paseo-plugin")),
        paseo_npm_url: None,
        recovery_policy: order_up_controller::RecoveryPolicy::default(),
        loop_guard: order_up_controller::LoopGuardPolicy::default(),
        review_fanout: order_up_controller::ReviewFanoutPolicy::default(),
        worktree_hygiene: order_up_controller::WorktreeHygieneConfig::default(),
        nightly_interval_secs: 0,
        dreams_scheduler_enabled: false,
        quality_scorers_enabled: false,
        job_events: None,
    };

    let issue = Issue {
        id: 160,
        identifier: "LAB-158".to_owned(),
        project_id: 1,
        title: "Cross-tick per-repo scheduling".to_owned(),
        description: None,
        status: "todo".to_owned(),
        seq: Some(1),
        source: None,
        labels: Vec::new(),
        waits: Vec::new(),
        extra: Map::new(),
    };

    let repo_a_started = Arc::new(tokio::sync::Notify::new());
    let release_repo_a = Arc::new(tokio::sync::Notify::new());
    let verifier = Arc::new(MockVerifier::new(true).with_target_gate(
        "repo-a",
        repo_a_started.clone(),
        release_repo_a.clone(),
    ));
    let github = Arc::new(MockGitHub::new());
    github
        .bare_repos
        .lock()
        .unwrap()
        .insert("owner/repo-a".to_owned(), bare_a.clone());
    github
        .bare_repos
        .lock()
        .unwrap()
        .insert("owner/repo-b".to_owned(), bare_b.clone());

    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let git = GitOps::new(runner.clone());
    let controller = Arc::new(Controller::new(ControllerDeps {
        config: Arc::new(config),
        db: db.clone(),
        tracker: Arc::new(MockTracker::new(issue)),
        github: github.clone(),
        paseo: Arc::new(MockPaseo::new(CoderBehavior::AddFeatureAndTest)),
        verifier: verifier.clone(),
        git,
        runner,
        channels: vec![Arc::new(CapturingChannel::new())],
        inputs_dir: Arc::from(inputs_dir),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    }));

    let main_a = git_stdout(&bare_a, &["rev-parse", "refs/heads/main"]);
    let head_a = push_file_commit(
        &bare_a,
        "feat/repo-a-tick1",
        Some(&main_a),
        "src/tick1_a.rs",
        "pub fn a() -> i32 { 1 }\n",
        "feat: repo-a tick1",
    );
    let mut pr_a = register_open_pr(&github, 811, "feat/repo-a-tick1", &head_a);
    pr_a.url = "https://github.com/owner/repo-a/pull/811".to_owned();
    github.landing_prs.lock().unwrap().insert(811, pr_a);

    // Enqueue ONLY `owner/repo-a` before tick 1.
    let add_a = controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "owner/repo-a",
            "pr_number": 811
        }))
        .await
        .unwrap();
    let entry_a_id = add_a["entry"]["id"].as_i64().unwrap();

    // Tick 1 (production non-inline mode): spawns a per-repo background task for `owner/repo-a`.
    controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();

    tokio::time::timeout(LAND_GIT_TIMEOUT, repo_a_started.notified())
        .await
        .expect("repo-a background land task should reach verifier");

    // AFTER tick 1 is already verifying `owner/repo-a`, enqueue a PR for `owner/repo-b`.
    let main_b = git_stdout(&bare_b, &["rev-parse", "refs/heads/main"]);
    let head_b = push_file_commit(
        &bare_b,
        "feat/repo-b-tick2",
        Some(&main_b),
        "src/tick2_b.rs",
        "pub fn b() -> i32 { 2 }\n",
        "feat: repo-b tick2",
    );
    let mut pr_b = register_open_pr(&github, 812, "feat/repo-b-tick2", &head_b);
    pr_b.url = "https://github.com/owner/repo-b/pull/812".to_owned();
    github.landing_prs.lock().unwrap().insert(812, pr_b);

    let add_b = controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "owner/repo-b",
            "pr_number": 812
        }))
        .await
        .unwrap();
    let entry_b_id = add_b["entry"]["id"].as_i64().unwrap();

    // Tick 2 (non-inline mode): must schedule `owner/repo-b` while `owner/repo-a` is still in flight.
    controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();

    let repo_b_merged = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(entry) = db.get_land_queue_entry(entry_b_id).await.unwrap() {
                if entry.state == LandQueueState::Merged {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(
        repo_b_merged.is_ok(),
        "owner/repo-b queued after tick 1 must merge on tick 2 while owner/repo-a is still verifying"
    );

    assert_eq!(
        db.get_land_queue_entry(entry_a_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        LandQueueState::Verifying,
        "owner/repo-a must remain uninterrupted in Verifying while owner/repo-b merges"
    );

    // Release `owner/repo-a` and verify it also completes and merges cleanly.
    release_repo_a.notify_one();
    let repo_a_merged = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(entry) = db.get_land_queue_entry(entry_a_id).await.unwrap() {
                if entry.state == LandQueueState::Merged {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(
        repo_a_merged.is_ok(),
        "owner/repo-a should finish merging after release"
    );

    controller.drain_land_queue_tasks().await;
    close_writer(writer).await;
}

#[tokio::test]
async fn land_queue_controller_lands_four_repos_concurrently_without_a_repo_cap() {
    let tmp = TempDir::new().unwrap();
    let bare_a = create_bare_seed_repo(&tmp.path().join("repo-a"));
    let bare_b = create_bare_seed_repo(&tmp.path().join("repo-b"));
    let bare_c = create_bare_seed_repo(&tmp.path().join("repo-c"));
    let bare_d = create_bare_seed_repo(&tmp.path().join("repo-d"));
    let state_dir = tmp.path().join("state");
    let inputs_dir = state_dir.join("inputs");
    std::fs::create_dir_all(&inputs_dir).unwrap();

    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        r#"version = 2

[targets.repo-a]
name = "Repo A"
project = "LAB"
repository = "owner/repo-a"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."

[targets.repo-b]
name = "Repo B"
project = "LAB"
repository = "owner/repo-b"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."

[targets.repo-c]
name = "Repo C"
project = "LAB"
repository = "owner/repo-c"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."

[targets.repo-d]
name = "Repo D"
project = "LAB"
repository = "owner/repo-d"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual."
"#,
    )
    .unwrap();

    let key_file = tmp.path().join("lific.key");
    std::fs::write(&key_file, "test-key\n").unwrap();

    let db_dir = pipeline_db_dir();
    let db_path = db_dir.path().join("runs.sqlite3");
    let (wdb, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let db = Arc::new(wdb);

    let mut repositories = BTreeMap::new();
    repositories.insert("repo-a".to_owned(), bare_a.to_string_lossy().into_owned());
    repositories.insert("repo-b".to_owned(), bare_b.to_string_lossy().into_owned());
    repositories.insert("repo-c".to_owned(), bare_c.to_string_lossy().into_owned());
    repositories.insert("repo-d".to_owned(), bare_d.to_string_lossy().into_owned());

    let config = ControllerConfig {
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
        metrics_path: None,
        ntfy: None,
        buzz: None,
        pr_repair_after: BTreeMap::new(),
        repositories,
        projects_file: Some(projects_file),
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
        land_flaky_retries: 0,
        land_exec_error_retries: 2,
        land_conflict_recoveries: 1,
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
        plugin_dir: Some(state_dir.join("no-paseo-plugin")),
        paseo_npm_url: None,
        recovery_policy: order_up_controller::RecoveryPolicy::default(),
        loop_guard: order_up_controller::LoopGuardPolicy::default(),
        review_fanout: order_up_controller::ReviewFanoutPolicy::default(),
        worktree_hygiene: order_up_controller::WorktreeHygieneConfig::default(),
        nightly_interval_secs: 0,
        dreams_scheduler_enabled: false,
        quality_scorers_enabled: false,
        job_events: None,
    };

    let issue = Issue {
        id: 161,
        identifier: "LAB-158".to_owned(),
        project_id: 1,
        title: "Fair multi-repo slot scheduling".to_owned(),
        description: None,
        status: "todo".to_owned(),
        seq: Some(1),
        source: None,
        labels: Vec::new(),
        waits: Vec::new(),
        extra: Map::new(),
    };

    let started_a = Arc::new(tokio::sync::Notify::new());
    let release_a = Arc::new(tokio::sync::Notify::new());
    let started_b = Arc::new(tokio::sync::Notify::new());
    let release_b = Arc::new(tokio::sync::Notify::new());
    let started_c = Arc::new(tokio::sync::Notify::new());
    let release_c = Arc::new(tokio::sync::Notify::new());
    let started_d = Arc::new(tokio::sync::Notify::new());
    let release_d = Arc::new(tokio::sync::Notify::new());
    let verifier = Arc::new(
        MockVerifier::new(true)
            .with_target_gate("repo-a", started_a.clone(), release_a.clone())
            .with_target_gate("repo-b", started_b.clone(), release_b.clone())
            .with_target_gate("repo-c", started_c.clone(), release_c.clone())
            .with_target_gate("repo-d", started_d.clone(), release_d.clone()),
    );

    let github = Arc::new(MockGitHub::new());
    for (repo, bare) in [
        ("owner/repo-a", &bare_a),
        ("owner/repo-b", &bare_b),
        ("owner/repo-c", &bare_c),
        ("owner/repo-d", &bare_d),
    ] {
        github
            .bare_repos
            .lock()
            .unwrap()
            .insert(repo.to_owned(), bare.clone());
    }

    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let git = GitOps::new(runner.clone());
    let controller = Arc::new(Controller::new(ControllerDeps {
        config: Arc::new(config),
        db: db.clone(),
        tracker: Arc::new(MockTracker::new(issue)),
        github: github.clone(),
        paseo: Arc::new(MockPaseo::new(CoderBehavior::AddFeatureAndTest)),
        verifier: verifier.clone(),
        git,
        runner,
        channels: vec![Arc::new(CapturingChannel::new())],
        inputs_dir: Arc::from(inputs_dir),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    }));

    // Enqueue 1 PR in each of the 4 distinct repositories before tick 1.
    let mut wave1_ids = BTreeMap::new();
    for (repo, bare, pr_num, branch, file) in [
        ("owner/repo-a", &bare_a, 911u64, "feat/a1", "src/a1.rs"),
        ("owner/repo-b", &bare_b, 912u64, "feat/b1", "src/b1.rs"),
        ("owner/repo-c", &bare_c, 913u64, "feat/c1", "src/c1.rs"),
        ("owner/repo-d", &bare_d, 914u64, "feat/d1", "src/d1.rs"),
    ] {
        let base = git_stdout(bare, &["rev-parse", "refs/heads/main"]);
        let head = push_file_commit(bare, branch, Some(&base), file, "pub fn f() {}\n", branch);
        let mut pr = register_open_pr(&github, pr_num, branch, &head);
        pr.url = format!("https://github.com/{repo}/pull/{pr_num}");
        github.landing_prs.lock().unwrap().insert(pr_num, pr);
        let added = controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": repo,
                "pr_number": pr_num
            }))
            .await
            .unwrap();
        wave1_ids.insert(repo, added["entry"]["id"].as_i64().unwrap());
    }

    // Tick 1 starts all 4 distinct repositories at once: no global repository cap,
    // only per-repository target-branch serialization.
    controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();
    tokio::time::timeout(LAND_GIT_TIMEOUT, async {
        started_a.notified().await;
        started_b.notified().await;
        started_c.notified().await;
        started_d.notified().await;
    })
    .await
    .expect("all 4 repositories should verify concurrently (more than 3 land repos)");

    // Release every gated repository and let all 4 tasks finish cleanly.
    verifier.target_gates.lock().unwrap().clear();
    release_a.notify_one();
    release_b.notify_one();
    release_c.notify_one();
    release_d.notify_one();

    tokio::time::timeout(LAND_GIT_TIMEOUT, controller.drain_land_queue_tasks())
        .await
        .expect("all repositories should finish after release");
    for repo in [
        "owner/repo-a",
        "owner/repo-b",
        "owner/repo-c",
        "owner/repo-d",
    ] {
        let entry = db
            .get_land_queue_entry(wave1_ids[repo])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            entry.state,
            LandQueueState::Merged,
            "{repo}: {}",
            entry.reason
        );
    }

    close_writer(writer).await;
}

#[tokio::test]
async fn speculative_lanes_verify_concurrently_and_promote_all_three_prs_across_squash_merges() {
    let h = setup_harness_with_land_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true).with_delay_ms(60),
        None,
        1,
        3,
    )
    .await;
    // Simulate real GitHub `--squash` merges that create new commit SHAs on `main`
    // while preserving the exact verified git tree SHA.
    h.github.squash_merge.store(true, Ordering::SeqCst);

    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    for (pr, branch, file, code) in [
        (501u64, "feat/s1", "src/s1.rs", "pub fn s1() -> i32 { 1 }\n"),
        (502u64, "feat/s2", "src/s2.rs", "pub fn s2() -> i32 { 2 }\n"),
        (503u64, "feat/s3", "src/s3.rs", "pub fn s3() -> i32 { 3 }\n"),
    ] {
        let head = push_file_commit(
            &h.bare_repo,
            branch,
            Some(&initial_main),
            file,
            code,
            branch,
        );
        register_open_pr(&h.github, pr, branch, &head);
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 3);
    assert_eq!(report.land_dequeued, 0);

    // Proves all 3 speculative lanes actually executed concurrently in one wave.
    assert!(
        h.verifier.max_in_flight.load(Ordering::SeqCst) >= 2,
        "expected concurrent speculative verification across lanes, max_in_flight={}",
        h.verifier.max_in_flight.load(Ordering::SeqCst)
    );
    // Cryptographic tree promotion avoided ALL redundant re-verifications despite squash SHAs!
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        3,
        "expected exactly 3 verifier calls (1 per parallel lane, 0 redundant re-verifications)"
    );

    let merged = h.github.merged_prs.lock().unwrap().clone();
    let merged_order: Vec<u64> = merged.iter().map(|(n, _)| *n).collect();
    assert_eq!(merged_order, vec![501, 502, 503]);

    let lanes =
        h.db.read_handle()
            .list_speculative_lanes(Some("example/demo"), None, false, 10)
            .await
            .unwrap();
    assert_eq!(lanes.len(), 3);
    assert!(
        lanes
            .iter()
            .all(|l| l.state == SpeculativeLaneState::Promoted),
        "expected all 3 lanes promoted, got {lanes:?}"
    );

    // Final `main` tree contains all 3 PR files.
    let files = git_stdout(
        &h.bare_repo,
        &["ls-tree", "-r", "--name-only", "refs/heads/main"],
    );
    assert!(files.contains("src/s1.rs"));
    assert!(files.contains("src/s2.rs"));
    assert!(files.contains("src/s3.rs"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn speculative_lanes_cancel_downstream_on_middle_failure_and_land_clean_prefix() {
    // Lane 2 (containing src/clean3.rs) waits inside the verifier while Lane 1 (containing
    // src/broken.rs) fails once Lane 2 has entered the verifier, deterministically triggering
    // mid-flight cascading cancellation on Lane 2 while Lane 0 (src/clean1.rs) still lands!
    let verifier = MockVerifier::failing_if_file("src/broken.rs")
        .with_slow_if_file("src/clean3.rs", 2_000)
        .with_fail_after_slow_starts();
    let h = setup_harness_with_land_config(CoderBehavior::AddFeatureAndTest, verifier, None, 1, 3)
        .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    for (pr, branch, file, code) in [
        (601u64, "feat/c1", "src/clean1.rs", "pub fn c1() {}\n"),
        (602u64, "feat/bad", "src/broken.rs", "pub fn bad() {}\n"),
        (603u64, "feat/c3", "src/clean3.rs", "pub fn c3() {}\n"),
    ] {
        let head = push_file_commit(
            &h.bare_repo,
            branch,
            Some(&initial_main),
            file,
            code,
            branch,
        );
        register_open_pr(&h.github, pr, branch, &head);
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Tick 1: PR #601 merges, PR #602 fails & dequeues with PR comment, PR #603 is cancelled/invalidated without blame!
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(r1.land_dequeued, 1);
    assert!(
        h.verifier.cancelled_calls.load(Ordering::SeqCst) >= 1,
        "expected downstream lane #2 to be cancelled mid-flight when lane #1 failed"
    );

    let e601 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(601), None, false, 5)
        .await
        .unwrap()[0];
    let e602 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(602), None, false, 5)
        .await
        .unwrap()[0];
    let e603 = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(603), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(e601.state, LandQueueState::Merged);
    assert_eq!(e602.state, LandQueueState::Dequeued);
    assert_eq!(e603.state, LandQueueState::Queued);

    let comments = h.github.comments.lock().unwrap().clone();
    assert!(comments.iter().any(|(pr, _)| *pr == 602));
    assert!(
        !comments.iter().any(|(pr, _)| *pr == 603),
        "downstream invalidated PR #603 must never receive a blame comment"
    );

    // Tick 2: PR #603 rebases cleanly onto merged #601 (without #602) and merges!
    *h.verifier.slow_if_file.lock().unwrap() = None;
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);
    assert_eq!(r2.land_dequeued, 0);

    let files = git_stdout(
        &h.bare_repo,
        &["ls-tree", "-r", "--name-only", "refs/heads/main"],
    );
    assert!(files.contains("src/clean1.rs"));
    assert!(!files.contains("src/broken.rs"));
    assert!(files.contains("src/clean3.rs"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn speculative_lanes_invalidate_on_external_main_push_and_reverify() {
    let h = setup_harness_with_land_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let h701 = push_file_commit(
        &h.bare_repo,
        "feat/p701",
        Some(&initial_main),
        "src/p701.rs",
        "pub fn p701() {}\n",
        "feat: p701",
    );
    let h702 = push_file_commit(
        &h.bare_repo,
        "feat/p702",
        Some(&initial_main),
        "src/p702.rs",
        "pub fn p702() {}\n",
        "feat: p702",
    );
    let mut pr701 = register_open_pr(&h.github, 701, "feat/p701", &h701);
    // External GitHub Actions check still pending on PR #701 so PR #702 holds its `Passed` receipt across ticks.
    pr701.checks.pending = 1;
    h.github.landing_prs.lock().unwrap().insert(701, pr701);
    register_open_pr(&h.github, 702, "feat/p702", &h702);

    for pr in [701u64, 702u64] {
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Tick 1: both lanes verify in parallel (2 calls); #701 enters `waiting_checks`, #702 holds `passed` lane.
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);

    // Clear #701's pending check -> Tick 2 merges #701.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&701)
        .unwrap()
        .checks
        .pending = 0;
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);

    // External commit slips onto `main` before #702 promotes -> tree SHA no longer matches #702's speculative receipt!
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "EXTERNAL.md",
        "out of band push\n",
        "docs: external main commit",
    );

    // Tick 3: #702 detects tree mismatch, invalidates stale speculative receipt, re-verifies (call #3), and merges!
    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_merged, 1);
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        3,
        "external drift on main must invalidate speculative lane and force fresh verification"
    );

    let lanes702: Vec<_> =
        h.db.read_handle()
            .list_speculative_lanes(Some("example/demo"), None, false, 10)
            .await
            .unwrap()
            .into_iter()
            .filter(|l| l.pr_number == 702)
            .collect();
    assert_eq!(lanes702.len(), 1);
    assert_eq!(lanes702[0].state, SpeculativeLaneState::Invalidated);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn speculative_lanes_stop_train_on_downstream_conflict_without_false_blame() {
    let h = setup_harness_with_land_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::failing_if_file("src/conflict_bad.rs"),
        None,
        1,
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    // PR #801 edits src/lib.rs AND adds src/conflict_bad.rs (which will fail verification).
    let tmp = TempDir::new().unwrap();
    let clone = tmp.path().join("c801");
    git_cmd(
        tmp.path(),
        &[
            "clone",
            h.bare_repo.to_str().unwrap(),
            clone.to_str().unwrap(),
        ],
    );
    git_cmd(&clone, &["checkout", "-B", "feat/c801", &initial_main]);
    std::fs::write(
        clone.join("src/lib.rs"),
        "pub fn add(a: i32, b: i32) -> i32 { a + b + 1 }\n",
    )
    .unwrap();
    std::fs::write(clone.join("src/conflict_bad.rs"), "pub fn bad() {}\n").unwrap();
    git_cmd(&clone, &["add", "."]);
    git_cmd(&clone, &["commit", "-m", "feat: conflicting bad pr"]);
    let h801 = git_stdout(&clone, &["rev-parse", "HEAD"]);
    git_cmd(&clone, &["push", "origin", "feat/c801"]);

    // PR #802 edits the same line in src/lib.rs cleanly (conflicts with #801, NOT with `main`).
    let h802 = push_file_commit(
        &h.bare_repo,
        "feat/c802",
        Some(&initial_main),
        "src/lib.rs",
        "pub fn add(a: i32, b: i32) -> i32 { a.saturating_add(b) }\n",
        "feat: clean lib edit",
    );
    register_open_pr(&h.github, 801, "feat/c801", &h801);
    register_open_pr(&h.github, 802, "feat/c802", &h802);

    for pr in [801u64, 802u64] {
        h.controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": pr
            }))
            .await
            .unwrap();
    }

    // Tick 1: train stops before conflicting #802 (does NOT dequeue #802), runs #801 -> fails & dequeues #801!
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 0);
    assert_eq!(r1.land_dequeued, 1);

    let e802_mid = &h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(802), None, false, 5)
        .await
        .unwrap()[0];
    assert_eq!(
        e802_mid.state,
        LandQueueState::Queued,
        "PR #802 must stay queued (never falsely blamed for conflicting with failing speculative #801)"
    );

    // Tick 2: PR #802 cleanly verifies against `main` and merges!
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);
    assert_eq!(r2.land_dequeued, 0);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_single_entry_transient_exec_error_requeues_and_lands() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::erroring_calls(&[1], "transient verifier OOM"),
        None,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-901",
        Some(&initial_main),
        "src/p901.rs",
        "pub fn p901() {}\n",
        "feat: p901",
    );
    // Advance main so rebase + force-push happens before verifier errors (verifies rebased_head persistence!).
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "NOTES_901.md",
        "main moved\n",
        "docs: advance main",
    );
    register_open_pr(&h.github, 901, "feat/pr-901", &head);
    queue_pr(&h, 901).await;

    // Tick 1: verifier returns transient execution error -> requeued (not dequeued, no PR comment).
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 0);
    assert_eq!(r1.land_dequeued, 0);
    let e1 = land_entry(&h, 901).await;
    assert_eq!(e1.state, LandQueueState::Queued);
    assert!(
        e1.reason.contains("attempt 1/3") && e1.reason.contains("transient verifier OOM"),
        "unexpected requeue reason: {}",
        e1.reason
    );
    assert!(e1.failure_card.is_none());
    assert!(h.github.comments.lock().unwrap().is_empty());

    // Tick 2: verifier passes -> PR lands cleanly!
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);
    assert_eq!(r2.land_dequeued, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);
    let e2 = land_entry(&h, 901).await;
    assert_eq!(e2.state, LandQueueState::Merged);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_single_entry_repeated_exec_errors_dequeue_with_card() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::erroring_calls(&[1, 2, 3], "persistent verifier crash"),
        None,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-902",
        Some(&initial_main),
        "src/p902.rs",
        "pub fn p902() {}\n",
        "feat: p902",
    );
    register_open_pr(&h.github, 902, "feat/pr-902", &head);
    queue_pr(&h, 902).await;

    // Default land_exec_error_retries = 2 -> Ticks 1 and 2 requeue; Tick 3 exhausts retries and dequeues.
    for expected_attempt in [1u32, 2u32] {
        let r = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r.land_dequeued, 0);
        assert_eq!(r.land_merged, 0);
        let e = land_entry(&h, 902).await;
        assert_eq!(e.state, LandQueueState::Queued);
        assert!(
            e.reason.contains(&format!("attempt {expected_attempt}/3")),
            "unexpected reason: {}",
            e.reason
        );
    }

    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_dequeued, 1);
    assert_eq!(r3.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 3);
    let e3 = land_entry(&h, 902).await;
    assert_eq!(e3.state, LandQueueState::Dequeued);
    let card = e3.failure_card.as_ref().expect("structured failure card");
    assert_eq!(card.kind, order_up_core::land_queue::FailureKind::Other);
    assert_eq!(card.retries, 2);
    assert!(
        card.notes
            .as_deref()
            .is_some_and(|n| n.contains("execution-error retries spent: 2")),
        "unexpected card notes: {:?}",
        card.notes
    );
    assert!(
        e3.reason.contains("after 2 automatic retries")
            && e3.reason.contains("persistent verifier crash"),
        "unexpected dequeue reason: {}",
        e3.reason
    );
    assert_eq!(h.github.comments.lock().unwrap().len(), 1);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_policy_refusal_dequeues_immediately_without_retry() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::refusing_calls(&[1], "Verification policy changes require manual review"),
        None,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-903",
        Some(&initial_main),
        "src/p903.rs",
        "pub fn p903() {}\n",
        "feat: p903",
    );
    // Advance main so rebase + push produces a new `rebased_head` before verifier refuses.
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "NOTES_903.md",
        "main moved\n",
        "docs: advance main for 903",
    );
    register_open_pr(&h.github, 903, "feat/pr-903", &head);
    queue_pr(&h, 903).await;

    // Permanent policy refusal must dequeue on the very first tick without burning retries.
    let r = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r.land_dequeued, 1);
    assert_eq!(r.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    let e = land_entry(&h, 903).await;
    assert_eq!(e.state, LandQueueState::Dequeued);
    assert!(
        e.reason.contains("POLICY_REFUSAL")
            && e.reason
                .contains("Verification policy changes require manual review"),
        "unexpected reason: {}",
        e.reason
    );
    let card = e.failure_card.as_ref().expect("structured failure card");
    assert_eq!(card.retries, 0);
    assert!(
        e.rebased_head.is_some()
            && card.head == e.rebased_head
            && card.head.as_deref() != Some(head.as_str()),
        "failure card head must reflect persisted rebased_head: card={:?}, rebased={:?}, queued={}",
        card.head,
        e.rebased_head,
        head
    );
    assert!(
        card.notes
            .as_deref()
            .is_some_and(|n| n.contains("manual review")),
        "unexpected notes: {:?}",
        card.notes
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_receipt_promotion_transient_error_requeues_and_promotes_without_reverify() {
    let h = setup_harness_with_land_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let h911 = push_file_commit(
        &h.bare_repo,
        "feat/p911",
        Some(&initial_main),
        "src/p911.rs",
        "pub fn p911() {}\n",
        "feat: p911",
    );
    let h912 = push_file_commit(
        &h.bare_repo,
        "feat/p912",
        Some(&initial_main),
        "src/p912.rs",
        "pub fn p912() {}\n",
        "feat: p912",
    );
    let mut pr911 = register_open_pr(&h.github, 911, "feat/p911", &h911);
    // Keep #911 in waiting_checks so #912 holds its `Passed` receipt into Step 3 promotion.
    pr911.checks.pending = 1;
    h.github.landing_prs.lock().unwrap().insert(911, pr911);
    register_open_pr(&h.github, 912, "feat/p912", &h912);
    queue_pr(&h, 911).await;
    queue_pr(&h, 912).await;

    // Tick 1: both lanes verify concurrently (2 verifier calls); #911 enters waiting_checks (1 status call).
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 2);

    // Clear #911 pending check -> Tick 2 merges #911.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&911)
        .unwrap()
        .checks
        .pending = 0;
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);

    // Inject a transient GitHub error on the next set_commit_status call (call #2) during #912 promotion!
    h.github.set_status_fail_calls.lock().unwrap().insert(2);

    // Tick 3: Step 3 receipt promotion hits transient GitHub error -> requeues #912, preserves `Passed` receipt.
    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_merged, 0);
    assert_eq!(r3.land_dequeued, 0);
    let e912_mid = land_entry(&h, 912).await;
    assert_eq!(e912_mid.state, LandQueueState::Queued);
    assert!(
        e912_mid.reason.contains("attempt 1/3"),
        "{}",
        e912_mid.reason
    );
    let lane_mid =
        h.db.latest_passed_speculative_lane(e912_mid.id)
            .await
            .unwrap();
    assert!(
        lane_mid.is_some(),
        "Passed speculative receipt must be preserved across transient promotion error"
    );

    // Tick 4: transient error clears -> #912 promotes directly from its preserved receipt with ZERO extra verifier calls!
    let r4 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r4.land_merged, 1);
    assert_eq!(r4.land_dequeued, 0);
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        2,
        "preserved receipt must promote without re-running verification"
    );
    assert_eq!(land_entry(&h, 912).await.state, LandQueueState::Merged);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_receipt_promotion_repeated_errors_dequeue_and_invalidate_receipt() {
    let h = setup_harness_with_land_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let h921 = push_file_commit(
        &h.bare_repo,
        "feat/p921",
        Some(&initial_main),
        "src/p921.rs",
        "pub fn p921() {}\n",
        "feat: p921",
    );
    let h922 = push_file_commit(
        &h.bare_repo,
        "feat/p922",
        Some(&initial_main),
        "src/p922.rs",
        "pub fn p922() {}\n",
        "feat: p922",
    );
    let mut pr921 = register_open_pr(&h.github, 921, "feat/p921", &h921);
    pr921.checks.pending = 1;
    h.github.landing_prs.lock().unwrap().insert(921, pr921);
    register_open_pr(&h.github, 922, "feat/p922", &h922);
    queue_pr(&h, 921).await;
    queue_pr(&h, 922).await;

    // Tick 1: verify both lanes; #921 waits for checks (status call #1).
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    // Tick 2: merge #921.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&921)
        .unwrap()
        .checks
        .pending = 0;
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);

    // Fail status calls #2, #3, #4 (3 consecutive errors > default land_exec_error_retries = 2).
    {
        let mut fail = h.github.set_status_fail_calls.lock().unwrap();
        fail.insert(2);
        fail.insert(3);
        fail.insert(4);
    }

    // Ticks 3 & 4 requeue #922; Tick 5 exhausts retries, dequeues #922 with failure card, and invalidates its receipt.
    for _ in 0..2 {
        let r = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r.land_dequeued, 0);
        assert_eq!(land_entry(&h, 922).await.state, LandQueueState::Queued);
    }
    let r5 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r5.land_dequeued, 1);
    let e922 = land_entry(&h, 922).await;
    assert_eq!(e922.state, LandQueueState::Dequeued);
    let card = e922.failure_card.as_ref().expect("structured failure card");
    assert_eq!(card.retries, 2);
    assert!(
        h.db.latest_passed_speculative_lane(e922.id)
            .await
            .unwrap()
            .is_none(),
        "dequeued entry must invalidate its Passed speculative lane receipt"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_stack_child_transient_error_after_rebase_requeues_and_lands() {
    // Verifier call #1: parent #931 passes; call #2: resumed child #932 fails transiently AFTER rebase+push;
    // call #3: child #932 retry passes and lands cleanly!
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::erroring_calls(&[2], "transient verifier hiccup"),
        None,
        1,
    )
    .await;
    h.github.squash_merge.store(true, Ordering::SeqCst);
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let parent_head = push_file_commit(
        &h.bare_repo,
        "feat/p931-parent",
        Some(&initial_main),
        "src/p931_parent.rs",
        "pub fn parent() -> i32 { 1 }\n",
        "feat: parent",
    );
    let child_head = push_file_commit(
        &h.bare_repo,
        "feat/p932-child",
        Some(&parent_head),
        "src/p932_child.rs",
        "pub fn child() -> i32 { 2 }\n",
        "feat: child",
    );
    register_open_pr(&h.github, 931, "feat/p931-parent", &parent_head);
    register_stack_child(
        &h.github,
        932,
        "feat/p932-child",
        &child_head,
        "feat/p931-parent",
    );
    queue_pr(&h, 931).await;
    queue_pr(&h, 932).await;
    assert_eq!(land_entry(&h, 932).await.state, LandQueueState::Blocked);

    // Tick 1: parent #931 squash-merges onto `main` (parent's original SHA is NOT an ancestor of `main`).
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 1);
    assert_eq!(land_entry(&h, 931).await.state, LandQueueState::Merged);

    // Tick 2: child #932 resumes, rebases `stack_base..child_head` onto squash-merged `main`,
    // force-pushes the rebased head, persists `rebased_head`, then hits transient verifier error (call #2) -> requeues.
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 0);
    assert_eq!(r2.land_dequeued, 0);
    let e932_mid = land_entry(&h, 932).await;
    assert_eq!(e932_mid.state, LandQueueState::Queued);
    assert!(
        e932_mid.rebased_head.is_some(),
        "rebased_head must be persisted after force-push"
    );
    assert!(
        e932_mid.reason.contains("attempt 1/3"),
        "unexpected requeue reason: {}",
        e932_mid.reason
    );

    // Tick 3: retry must use ordinary merge-base (not pre-rebase `stack_base`), pass (call #3), and merge!
    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_merged, 1);
    assert_eq!(r3.land_dequeued, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 3);
    assert_eq!(land_entry(&h, 932).await.state, LandQueueState::Merged);

    // Confirm both parent and child files landed on `main`.
    let tree_files = git_stdout(&h.bare_repo, &["ls-tree", "-r", "--name-only", "main"]);
    assert!(tree_files.contains("src/p931_parent.rs"));
    assert!(tree_files.contains("src/p932_child.rs"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_exec_error_retry_accounting_fails_closed_when_settings_write_fails() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::erroring_calls(&[1], "transient verifier error"),
        None,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-935",
        Some(&initial_main),
        "src/p935.rs",
        "pub fn p935() {}\n",
        "feat: p935",
    );
    register_open_pr(&h.github, 935, "feat/pr-935", &head);
    queue_pr(&h, 935).await;

    // Arm sole-writer fault injection so the 3rd commit inside `process_land_queue_tick`
    // (1: Rebasing, 2: Verifying, 3: `store_exec_error_count` setting write) fails,
    // while the subsequent fail-closed dequeue commit succeeds.
    h.db.mutations().fail_commit_after(2).await;
    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let land_deps = order_up_controller::land_queue::LandQueueDeps {
        config: Arc::new(h.controller.config().clone()),
        db: h.db.clone(),
        github: h.github.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(runner.clone()),
        runner,
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        worktree_hygiene: Arc::new(order_up_controller::WorktreeHygieneRuntime::new()),
        attempt_ceiling: Default::default(),
    };
    let registry = h.controller.config().load_registry();

    // Transient error with broken retry-counter persistence must fail closed (dequeue), never requeue unboundedly.
    let r = order_up_controller::land_queue::process_land_queue_tick(
        &land_deps,
        &registry,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(r.dequeued, 1);
    assert_eq!(r.merged, 0);
    let e = land_entry(&h, 935).await;
    assert_eq!(e.state, LandQueueState::Dequeued);
    assert!(
        e.reason.contains("retry accounting unavailable"),
        "unexpected reason: {}",
        e.reason
    );
    let card = e.failure_card.as_ref().expect("fail-closed failure card");
    assert!(
        card.notes
            .as_deref()
            .is_some_and(|n| n.contains("fail-closed")),
        "unexpected notes: {:?}",
        card.notes
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_named_actions_check_blocks_merge_when_live_job_is_missing() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.github_write_enabled = true;
            cfg.remote_ci_required_actions_check = Some("CI Result".into());
        },
    )
    .await;
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/named-check",
        Some(&base),
        "src/named.rs",
        "pub fn named() {}\n",
        "feat: require actions",
    );
    register_open_pr(&h.github, 945, "feat/named-check", &head);
    queue_pr(&h, 945).await;
    // Mock verification passed and the PR has no failing required checks,
    // but the live commit report has no Actions success.
    let result = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(result.land_merged, 0);
    let entry = land_entry(&h, 945).await;
    assert_eq!(entry.state, LandQueueState::Dequeued, "{entry:?}");
    assert!(entry.reason.contains("CI Result"), "{}", entry.reason);
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_initial_waiting_checks_permanent_error_dequeues_immediately() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-941",
        Some(&initial_main),
        "src/p941.rs",
        "pub fn p941() {}\n",
        "feat: p941",
    );
    register_open_pr(&h.github, 941, "feat/pr-941", &head);
    queue_pr(&h, 941).await;

    // `inspect_pr_for_landing` call #1 is inside `land_queue_add`, call #2 is start of `process_single_entry`,
    // call #3 is the initial `advance_waiting_checks` poll right after verification passes.
    let next_call = h.github.inspect_pr_calls.load(Ordering::SeqCst) + 2;
    h.github
        .inspect_pr_refusal_calls
        .lock()
        .unwrap()
        .insert(next_call, "permanent GitHub permission refusal".to_owned());

    let r = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r.land_dequeued, 1);
    assert_eq!(r.land_merged, 0);
    let e = land_entry(&h, 941).await;
    assert_eq!(
        e.state,
        LandQueueState::Dequeued,
        "permanent initial check-poll error must dequeue rather than leaving entry stuck in WaitingChecks"
    );
    assert!(
        e.reason.contains("POLICY_REFUSAL")
            && e.reason.contains("permanent GitHub permission refusal"),
        "unexpected reason: {}",
        e.reason
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_promotion_initial_waiting_checks_permanent_error_dequeues() {
    let h = setup_harness_with_land_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        2,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let h942 = push_file_commit(
        &h.bare_repo,
        "feat/p942",
        Some(&initial_main),
        "src/p942.rs",
        "pub fn p942() {}\n",
        "feat: p942",
    );
    let h943 = push_file_commit(
        &h.bare_repo,
        "feat/p943",
        Some(&initial_main),
        "src/p943.rs",
        "pub fn p943() {}\n",
        "feat: p943",
    );
    let mut pr942 = register_open_pr(&h.github, 942, "feat/p942", &h942);
    pr942.checks.pending = 1;
    h.github.landing_prs.lock().unwrap().insert(942, pr942);
    register_open_pr(&h.github, 943, "feat/p943", &h943);
    queue_pr(&h, 942).await;
    queue_pr(&h, 943).await;

    // Tick 1: verify both lanes; #942 enters waiting_checks; #943 holds Passed receipt.
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    // Tick 2: #942 merges.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&942)
        .unwrap()
        .checks
        .pending = 0;
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_merged, 1);

    // Tick 3 promotes #943 via its Passed receipt: call +1 is `process_single_entry` start,
    // call +2 is the initial `advance_waiting_checks` poll after promotion.
    let next_call = h.github.inspect_pr_calls.load(Ordering::SeqCst) + 2;
    h.github
        .inspect_pr_refusal_calls
        .lock()
        .unwrap()
        .insert(next_call, "permanent promotion poll refusal".to_owned());

    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_dequeued, 1);
    assert_eq!(r3.land_merged, 0);
    let e943 = land_entry(&h, 943).await;
    assert_eq!(
        e943.state,
        LandQueueState::Dequeued,
        "permanent initial check-poll error during promotion must dequeue immediately"
    );
    assert!(
        e943.reason.contains("POLICY_REFUSAL")
            && e943.reason.contains("permanent promotion poll refusal"),
        "unexpected reason: {}",
        e943.reason
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_waiting_checks_repeated_transient_poll_errors_dequeue() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-945",
        Some(&initial_main),
        "src/p945.rs",
        "pub fn p945() {}\n",
        "feat: p945",
    );
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "NOTES_945.md",
        "main moved\n",
        "docs: advance main for 945",
    );
    register_open_pr(&h.github, 945, "feat/pr-945", &head);
    queue_pr(&h, 945).await;

    // `base + 1` is start of `process_single_entry` (succeeds);
    // `base + 2` is initial `advance_waiting_checks` poll in Tick 1 (transient error #1 -> attempt 1/3);
    // `base + 3` is Step 1 `advance_waiting_checks` poll in Tick 2 (transient error #2 -> attempt 2/3);
    // `base + 4` is Step 1 `advance_waiting_checks` poll in Tick 3 (transient error #3 -> exceeds default retries=2 -> dequeue).
    let base = h.github.inspect_pr_calls.load(Ordering::SeqCst);
    {
        let mut transient = h.github.inspect_pr_transient_calls.lock().unwrap();
        transient.insert(base + 2, "GitHub 503 during waiting_checks poll".to_owned());
        transient.insert(base + 3, "GitHub 503 during waiting_checks poll".to_owned());
        transient.insert(base + 4, "GitHub 503 during waiting_checks poll".to_owned());
    }

    // Tick 1: verifies once, enters WaitingChecks, initial poll errors transiently -> stays WaitingChecks (attempt 1/3).
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_dequeued, 0);
    assert_eq!(r1.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    let e1 = land_entry(&h, 945).await;
    assert_eq!(e1.state, LandQueueState::WaitingChecks);
    assert!(e1.reason.contains("attempt 1/3"), "{}", e1.reason);

    // Tick 2: Step 1 retries poll without re-verifying -> stays WaitingChecks (attempt 2/3).
    let r2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r2.land_dequeued, 0);
    assert_eq!(r2.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    let e2 = land_entry(&h, 945).await;
    assert_eq!(e2.state, LandQueueState::WaitingChecks);
    assert!(e2.reason.contains("attempt 2/3"), "{}", e2.reason);

    // Tick 3: 3rd consecutive transient poll error exhausts `land_exec_error_retries = 2` -> dequeues with card!
    let r3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r3.land_dequeued, 1);
    assert_eq!(r3.land_merged, 0);
    assert_eq!(h.verifier.calls.lock().unwrap().len(), 1);
    let e3 = land_entry(&h, 945).await;
    assert_eq!(e3.state, LandQueueState::Dequeued);
    let card = e3.failure_card.as_ref().expect("structured failure card");
    assert_eq!(card.retries, 2);
    assert_eq!(card.head, e3.rebased_head);
    assert_ne!(card.head.as_deref(), Some(head.as_str()));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_pending_push_head_reconciles_ambiguous_force_push_across_retry() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let orig_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-951",
        Some(&initial_main),
        "src/p951.rs",
        "pub fn p951() {}\n",
        "feat: p951",
    );
    let new_main = push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "NOTES_951.md",
        "main moved\n",
        "docs: advance main for 951",
    );
    register_open_pr(&h.github, 951, "feat/pr-951", &orig_head);
    queue_pr(&h, 951).await;
    let queued = land_entry(&h, 951).await;
    assert!(queued.rebased_head.is_none());

    // Simulate an ambiguous `force_push_lease` failure: remote branch ALREADY moved to `rebased_sha`
    // while `land_queue.rebased_head` was never updated, and `land_pending_push:{id}` recorded `rebased_sha`.
    let rebased_sha = push_file_commit(
        &h.bare_repo,
        "feat/pr-951",
        Some(&new_main),
        "src/p951.rs",
        "pub fn p951() {}\n",
        "feat: p951 rebased",
    );
    assert_ne!(rebased_sha, orig_head);
    h.db.set_setting(
        format!("land_pending_push:{}", queued.id),
        json!(rebased_sha),
    )
    .await
    .unwrap();

    // Retry tick must recognize `rebased_sha` via `land_pending_push:{id}`, promote it to
    // `rebased_head`, verify, merge (NO false `PushedAfterQueue`), and clear the pending marker.
    let r = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r.land_merged, 1);
    assert_eq!(r.land_dequeued, 0);
    let merged = land_entry(&h, 951).await;
    assert_eq!(merged.state, LandQueueState::Merged);
    assert_eq!(merged.rebased_head.as_deref(), Some(rebased_sha.as_str()));
    assert!(
        h.db.setting_value(&format!("land_pending_push:{}", queued.id))
            .await
            .unwrap()
            .is_none(),
        "land_pending_push marker must be cleared after merge"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_merge_persistence_failure_does_not_dequeue_merged_pr() {
    let h = setup_harness_with_batch_size(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
    )
    .await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/pr-952",
        Some(&initial_main),
        "src/p952.rs",
        "pub fn p952() {}\n",
        "feat: p952",
    );
    let mut pr = register_open_pr(&h.github, 952, "feat/pr-952", &head);
    pr.checks.pending = 1;
    h.github.landing_prs.lock().unwrap().insert(952, pr);
    queue_pr(&h, 952).await;

    // Tick 1: verifies and enters `WaitingChecks`.
    let r1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(r1.land_merged, 0);
    assert_eq!(
        land_entry(&h, 952).await.state,
        LandQueueState::WaitingChecks
    );

    // Clear pending check so next poll merges on GitHub, then arm sole-writer fault injection so
    // commit 1 (`Merging`) succeeds, `merge_pr` succeeds on GitHub, and commit 2 (`Merged`) fails!
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&952)
        .unwrap()
        .checks
        .pending = 0;
    h.db.mutations().fail_commit_after(1).await;

    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let land_deps = order_up_controller::land_queue::LandQueueDeps {
        config: Arc::new(h.controller.config().clone()),
        db: h.db.clone(),
        github: h.github.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(runner.clone()),
        runner,
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        worktree_hygiene: Arc::new(order_up_controller::WorktreeHygieneRuntime::new()),
        attempt_ceiling: Default::default(),
    };
    let registry = h.controller.config().load_registry();

    // Tick 2: GitHub merge succeeds, persisting `Merged` fails -> must NOT dequeue an already-merged PR!
    let r2 = order_up_controller::land_queue::process_land_queue_tick(
        &land_deps,
        &registry,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(r2.dequeued, 0);
    assert_eq!(h.github.merged_prs.lock().unwrap().len(), 1);
    assert_ne!(land_entry(&h, 952).await.state, LandQueueState::Dequeued);
    assert!(h.github.comments.lock().unwrap().is_empty());

    // Tick 3: Step 2 observes `Merged` on GitHub and persists `LandQueueState::Merged` cleanly!
    let r3 = order_up_controller::land_queue::process_land_queue_tick(
        &land_deps,
        &registry,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(r3.merged, 1);
    assert_eq!(r3.dequeued, 0);
    assert_eq!(land_entry(&h, 952).await.state, LandQueueState::Merged);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn snapshot_projects_legacy_prefs_exposes_gemini_and_builder_providers_and_run_attribution() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // Write a v2 isolated agents.toml matching builder (codex, claude, antigravity/gemini, openrouter).
    let agents_toml = h._tmp.path().join("agents.toml");
    std::fs::write(
        &agents_toml,
        r#"
version = 2
cooldown_hours = 4
enrolled = ["kitchen-codex", "kitchen-claude", "kitchen-antigravity", "kitchen-openrouter"]

[defaults]
coder = ["kitchen-codex", "kitchen-claude", "kitchen-antigravity", "kitchen-openrouter"]
reviewer = "other-provider"

[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.2-sol", "gpt-6.2-astra"]
review_model = "gpt-6.2-astra"
catalog = true

[providers.kitchen-claude]
adapter = "claude"
family = "anthropic"
models = ["claude-opus-5", "claude-sonnet-5"]
review_model = "claude-sonnet-5"
catalog = true

[providers.kitchen-antigravity]
adapter = "antigravity"
family = "google"
models = ["gemini-4-neon", "gemini-4-carbon", "claude-opus-5-5"]
review_model = "gemini-4-carbon"
catalog = true

[providers.kitchen-antigravity.model_families]
claude-opus-5-5 = "anthropic"

[providers.kitchen-openrouter]
adapter = "opencode"
catalog = true
family = "moonshotai"
models = ["openrouter/kimi-k3-fireworks-us"]
review_model = "openrouter/kimi-k3-fireworks-us"
"#,
    )
    .unwrap();

    // Seed legacy bare-name preferences as produced by older controllers (`claude`, `codex`).
    h.db.set_setting(
        "agents".to_owned(),
        json!({
            "revision": 6,
            "order": ["claude", "codex"],
            "disabled": [],
            "coder": "claude",
            "reviewer": null
        }),
    )
    .await
    .unwrap();

    // Supply realistic live `paseo provider ls --json` payloads (status/enabled strings, no `available` bool).
    let live_providers: Vec<ProviderInfo> = serde_json::from_value(json!([
        { "provider": "antigravity", "label": "Antigravity", "status": "available", "enabled": "Enabled" },
        { "provider": "claude", "label": "Claude", "status": "available", "enabled": "Enabled" },
        { "provider": "codex", "label": "Codex", "status": "available", "enabled": "Enabled" },
        { "provider": "copilot", "label": "Copilot", "status": "unavailable", "enabled": "Enabled" },
        { "provider": "kitchen-codex", "label": "Kitchen Codex", "status": "available", "enabled": "Enabled" },
        { "provider": "kitchen-claude", "label": "Kitchen Claude", "status": "available", "enabled": "Enabled" },
        { "provider": "kitchen-antigravity", "label": "order up Antigravity", "status": "available", "enabled": "Enabled" },
        { "provider": "kitchen-openrouter", "label": "order up OpenRouter", "status": "available", "enabled": "Enabled" }
    ]))
    .unwrap();
    *h.paseo.custom_providers.lock().unwrap() = Some(live_providers);

    // Rebuild controller pointing at the v2 agents.toml.
    let mut cfg = h.controller.config().clone();
    cfg.agents_policy_file = Some(agents_toml);
    let controller = Controller::new(ControllerDeps {
        config: Arc::new(cfg),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(Arc::new(TokioCommandRunner::new())),
        runner: Arc::new(TokioCommandRunner::new()),
        channels: vec![h._channel.clone()],
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    });

    // Seed a run with coding_sessions + review round so snapshot enriches run provider fields too.
    let queued = controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    h.db.begin_coding_assignment(
        ("kitchen-antigravity".to_owned(), "gemini-4-neon".to_owned()),
        order_up_db::RecordCodingSessionRequest {
            run_id: run_id.clone(),
            attempt: 1,
            session: Uuid::new_v4().to_string(),
            base: "a".repeat(40),
            bundle: "/tmp/b".to_owned(),
            provider: "kitchen-antigravity".to_owned(),
            model: "gemini-4-neon".to_owned(),
            preferences_json: "{}".to_owned(),
            deadline_unix: 9_999_999_999.0,
            agent_id: None,
            coder_family: Some("google".to_owned()),
        },
        order_up_db::RecordRoundRequest {
            run_id: run_id.clone(),
            attempt: 1,
            round: 1,
            kind: "coder_assignment".to_owned(),
            head: None,
            started: "2026-12-11T00:00:00Z".to_owned(),
            finished: None,
            outcome: Some("assigned".to_owned()),
            detail: Some(
                json!({ "coder": { "provider": "kitchen-antigravity", "model": "gemini-4-neon" } })
                    .to_string(),
            ),
            reviewer_provider: None,
        },
    )
    .await
    .unwrap();
    h.db.record_round(order_up_db::RecordRoundRequest {
        run_id: run_id.clone(),
        attempt: 1,
        round: 2,
        kind: "review".to_owned(),
        head: Some("b".repeat(40)),
        started: "2026-12-11T00:01:00Z".to_owned(),
        finished: Some("2026-12-11T00:02:00Z".to_owned()),
        outcome: Some("pass".to_owned()),
        detail: Some(
            json!({ "reviewer": { "provider": "kitchen-claude", "model": "claude-sonnet-5" } })
                .to_string(),
        ),
        reviewer_provider: Some("kitchen-claude".to_owned()),
    })
    .await
    .unwrap();

    let snap = controller
        .handle_rpc(json!({ "action": "snapshot" }))
        .await
        .unwrap();
    let agents = &snap["agents"];
    assert_eq!(
        agents["catalog_models"]["kitchen-codex"],
        json!([{ "id": "gpt-6.3-astra", "label": "GPT-6.3 Astra" }])
    );
    assert_eq!(
        agents["pinned_models"]["kitchen-codex"],
        json!(["gpt-6.2-sol", "gpt-6.2-astra"])
    );
    assert_eq!(
        agents["catalog_models"]["kitchen-claude"],
        json!([{ "id": "claude-opus-5-5", "label": "Opus 5.5" }])
    );
    let antigravity_families = &agents["provider_info"]["kitchen-antigravity"]["model_families"];
    assert_eq!(antigravity_families["gemini-4-hydrogen"], json!("google"));
    assert_eq!(
        antigravity_families["claude-sonnet-5-5"],
        json!("anthropic")
    );
    assert!(antigravity_families
        .get("gemini-pro-orchestrator")
        .is_none());
    assert_eq!(
        agents["order"],
        json!([
            "kitchen-claude",
            "kitchen-codex",
            "kitchen-antigravity",
            "kitchen-openrouter"
        ])
    );
    assert_eq!(agents["coder"], json!("kitchen-claude"));
    assert_eq!(
        agents["provider_info"]["kitchen-antigravity"]["available"],
        json!(true)
    );
    assert_eq!(
        agents["provider_info"]["kitchen-antigravity"]["family"],
        json!("google")
    );
    assert_eq!(
        agents["provider_info"]["kitchen-antigravity"]["coding_model"],
        json!("gemini-4-neon")
    );
    assert_eq!(
        agents["provider_info"]["kitchen-antigravity"]["review_model"],
        json!("gemini-4-carbon")
    );
    assert_eq!(
        agents["effective_coder"]["provider"],
        json!("kitchen-claude")
    );
    assert_eq!(
        agents["effective_reviewer"]["provider"],
        json!("kitchen-codex")
    );
    assert_eq!(
        agents["effective_reviewer"]["independence"],
        json!("other-provider")
    );
    // Builder interactive providers exclude unavailable `copilot` and include live `antigravity`.
    let builder_names: Vec<&str> = agents["builder_providers"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["provider"].as_str())
        .collect();
    assert!(builder_names.contains(&"antigravity"));
    assert!(!builder_names.contains(&"copilot"));

    // Run snapshot carries coder + reviewer provider/model attribution.
    let run_entry = snap["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == run_id)
        .expect("run present");
    assert_eq!(run_entry["coder_provider"], json!("kitchen-antigravity"));
    assert_eq!(run_entry["coder_model"], json!("gemini-4-neon"));
    assert_eq!(run_entry["reviewer_provider"], json!("kitchen-claude"));
    assert_eq!(run_entry["reviewer_model"], json!("claude-sonnet-5"));

    // Pin coder to Gemini via kitchen-antigravity and pick gemini-4-carbon.
    let updated = controller
        .handle_rpc(json!({
            "action": "agents",
            "revision": 6,
            "operation": "coder",
            "provider": "kitchen-antigravity"
        }))
        .await
        .unwrap();
    assert_eq!(
        updated["agents"]["effective_coder"]["provider"],
        json!("kitchen-antigravity")
    );
    assert_eq!(
        updated["agents"]["effective_coder"]["model"],
        json!("gemini-4-neon")
    );

    let updated2 = controller
        .handle_rpc(json!({
            "action": "agents",
            "revision": 7,
            "operation": "model",
            "provider": "kitchen-antigravity",
            "model": "gemini-4-carbon"
        }))
        .await
        .unwrap();
    assert_eq!(
        updated2["agents"]["effective_coder"]["model"],
        json!("gemini-4-carbon")
    );

    // A later review round that switches provider without a model must clear stale reviewer_model.
    h.db.record_round(order_up_db::RecordRoundRequest {
        run_id: run_id.clone(),
        attempt: 1,
        round: 3,
        kind: "second_review".to_owned(),
        head: Some("b".repeat(40)),
        started: "2026-12-11T00:03:00Z".to_owned(),
        finished: Some("2026-12-11T00:04:00Z".to_owned()),
        outcome: Some("pass".to_owned()),
        detail: None,
        reviewer_provider: Some("kitchen-codex".to_owned()),
    })
    .await
    .unwrap();
    let snap2 = controller
        .handle_rpc(json!({ "action": "snapshot" }))
        .await
        .unwrap();
    let run_entry2 = snap2["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == run_id)
        .expect("run present");
    assert_eq!(run_entry2["reviewer_provider"], json!("kitchen-codex"));
    assert!(
        run_entry2.get("reviewer_model").is_none() || run_entry2["reviewer_model"].is_null(),
        "stale reviewer_model from earlier round must not leak onto newer reviewer_provider"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn verifier_ready_caches_probe_within_ttl_and_refreshes_on_expiry() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    assert!(h.controller.verifier_ready().await);
    assert!(h.controller.verifier_ready().await);
    let _ = h.controller.health().await;
    assert_eq!(
        h.verifier.probe_calls.load(Ordering::SeqCst),
        1,
        "repeated verifier_ready / health calls inside TTL must reuse cached probe"
    );

    // Flip verifier offline and force TTL expiry via zero TTL.
    h.verifier.probe_ready.store(false, Ordering::SeqCst);
    assert!(
        !h.controller
            .verifier_ready_with_ttls(Duration::ZERO, Duration::from_secs(15))
            .await
    );
    assert_eq!(h.verifier.probe_calls.load(Ordering::SeqCst), 2);

    // Cached false stays cached within not-ready TTL.
    h.verifier.probe_ready.store(true, Ordering::SeqCst);
    assert!(!h.controller.verifier_ready().await);
    assert_eq!(h.verifier.probe_calls.load(Ordering::SeqCst), 2);

    // Expired not-ready TTL re-probes and observes recovery.
    assert!(
        h.controller
            .verifier_ready_with_ttls(Duration::from_secs(120), Duration::ZERO)
            .await
    );
    assert_eq!(h.verifier.probe_calls.load(Ordering::SeqCst), 3);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn external_repo_options_manifest_signoff_optional_status_review_comment_and_merge_method() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // Remove in-tree `.order-up.toml` from `main` so the repo relies on the out-of-tree manifest.
    let work = h._tmp.path().join("strip-manifest");
    git_cmd(
        h._tmp.path(),
        &[
            "clone",
            &h.bare_repo.to_string_lossy(),
            &work.to_string_lossy(),
        ],
    );
    git_cmd(&work, &["rm", ".order-up.toml"]);
    git_cmd(&work, &["commit", "-m", "chore: remove in-tree manifest"]);
    git_cmd(
        &h.bare_repo,
        &["fetch", &work.to_string_lossy(), "+HEAD:refs/heads/main"],
    );
    let stripped_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    // Install reviewed out-of-tree manifest and enroll target with all external-repo options.
    let manifests_dir = h._tmp.path().join("manifests");
    std::fs::create_dir_all(&manifests_dir).unwrap();
    std::fs::write(
        manifests_dir.join("demo.toml"),
        r#"version = 2
[stages.quick]
name = "Quick"
trigger = ["quick"]
argv = ["true"]
[stages.verify]
name = "Verify"
trigger = ["verification"]
argv = ["true"]
"#,
    )
    .unwrap();
    std::fs::write(
        h._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
deployment = "Manual merge and rollout."
manifest = "manifests/demo.toml"
signoff = true
merge_method = "rebase"
post_review_comment = true
auto_open_pr = false
"#,
    )
    .unwrap();

    // 1. Run full coding -> packaging -> verification -> review -> draft PR publication.
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, ready_summary) = run_until_stage(&h, &run_id, "ready", 12).await;
    assert_eq!(stage, "ready", "summary: {ready_summary}");
    let ready_row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let head = ready_row.head.clone().expect("packaged head");

    // Publish draft PR.
    let _ = h
        .controller
        .handle_rpc(json!({ "action": "publish", "run_id": run_id, "head": head }))
        .await
        .unwrap();
    let (pub_stage, pub_summary) = run_until_stage(&h, &run_id, "pr_open", 10).await;
    assert_eq!(pub_stage, "pr_open", "summary: {pub_summary}");

    // Packaged commit pushed to origin must carry the DCO Signed-off-by trailer.
    let commit_body = git_stdout(&h.bare_repo, &["show", "-s", "--format=%B", &head]);
    assert!(
        commit_body.contains("Signed-off-by:"),
        "expected Signed-off-by trailer on packaged commit, got:\n{commit_body}"
    );

    // Optional status_context omitted -> no commit status posted.
    assert!(
        h.github.statuses.lock().unwrap().is_empty(),
        "expected no commit status when status_context is omitted"
    );
    // post_review_comment = true -> plain PR comment names reviewer and exact commit SHA.
    let comments = h.github.comments.lock().unwrap().clone();
    assert_eq!(
        comments.len(),
        1,
        "expected 1 review PR comment: {comments:?}"
    );
    assert!(
        comments[0].1.contains(&head) && comments[0].1.contains("Independent agent review by"),
        "unexpected review comment: {}",
        comments[0].1
    );

    // 2. Exercise Land Queue with out-of-tree manifest, signoff on rebase, no status_context, and merge_method = "rebase".
    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-202",
        Some(&stripped_main),
        "src/ext.rs",
        "pub fn ext() -> i32 { 42 }\n",
        "feat: external repo change",
    );
    let _moved_main = push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "EXTRA.md",
        "advance main\n",
        "docs: advance main",
    );
    register_open_pr(&h.github, 202, "feat/pr-202", &pr_head);
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 202
        }))
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    for _ in 0..4 {
        let _ = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    }

    assert!(
        h.github.statuses.lock().unwrap().is_empty(),
        "land queue must not post commit status when status_context is omitted"
    );
    assert_eq!(
        *h.github.merge_methods.lock().unwrap(),
        vec![PrMergeMethod::Rebase]
    );
    assert_eq!(
        *h.github.merge_bodies.lock().unwrap(),
        vec![None],
        "rebase merges must not pass a Verified-by commit body"
    );
    let rebased_head = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/feat/pr-202"]);
    let rebased_body = git_stdout(&h.bare_repo, &["show", "-s", "--format=%B", &rebased_head]);
    assert!(
        rebased_body.contains("Signed-off-by:"),
        "expected Signed-off-by trailer on rebased land-queue commit, got:\n{rebased_body}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn remote_runtime_initializes_without_lific_or_sudo_verifier() {
    let tmp = TempDir::new().unwrap();
    let state_dir = tmp.path().join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let db_dir = pipeline_db_dir();
    let db_path = db_dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let db = Arc::new(db);
    let writer_cancel = CancellationToken::new();
    let writer_handle = tokio::spawn({
        let tok = writer_cancel.clone();
        async move { writer.run(tok).await }
    });

    let cfg_path = tmp.path().join("config.json");
    std::fs::write(
        &cfg_path,
        serde_json::to_string_pretty(&json!({
            "state": state_dir,
            "runtime": "remote",
            "owner": "alice",
            "host_alias": "work"
        }))
        .unwrap(),
    )
    .unwrap();
    let cfg = ControllerConfig::from_json_file(&cfg_path).unwrap();
    assert_eq!(cfg.runtime, order_up_core::config::RuntimeMode::Remote);
    assert!(cfg.lific_url.is_none());
    assert!(cfg.key_file.is_none());

    let deps = ControllerDeps::production(cfg, db.clone()).unwrap();
    assert_eq!(deps.inputs_dir.as_ref(), state_dir.join("inputs").as_path());
    let controller = Controller::new(deps);
    assert!(
        controller.verifier_ready().await,
        "remote runtime must report verifier ready without invoking sudo -u order-up-expo"
    );
    assert!(controller.tracker().projects().await.unwrap().is_empty());

    writer_cancel.cancel();
    let _ = writer_handle.await;
}

#[tokio::test]
async fn remote_buzz_candidate_packages_read_only_and_reuses_sandbox_pr() {
    publish_sandbox_pr(SandboxPublication::Disabled).await;
}

#[tokio::test]
async fn reused_sandbox_pr_reports_comment_failure_without_recreating_draft() {
    publish_sandbox_pr(SandboxPublication::TransportError).await;
}

#[tokio::test]
async fn owner_stop_during_draft_lookup_blocks_publication_and_comment() {
    publish_sandbox_pr(SandboxPublication::Cancelled).await;
}

#[tokio::test]
async fn existing_sandbox_review_requires_the_expected_base_even_when_the_head_matches() {
    publish_sandbox_pr(SandboxPublication::WrongBase).await;
    publish_sandbox_pr(SandboxPublication::Matching).await;
}

#[derive(PartialEq)]
enum SandboxPublication {
    Disabled,
    TransportError,
    Cancelled,
    WrongBase,
    Matching,
}

async fn publish_sandbox_pr(case: SandboxPublication) {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    if case != SandboxPublication::Disabled {
        let file = h._tmp.path().join("projects.toml");
        let projects = std::fs::read_to_string(&file).unwrap();
        std::fs::write(file, format!("{projects}\npost_review_comment = true\n")).unwrap();
        h.github
            .fail_comment
            .store(case == SandboxPublication::TransportError, Ordering::SeqCst);
    }
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let remote_head = push_file_commit(
        &h.bare_repo,
        "feat/sandbox-mul",
        Some(&base),
        "src/lib.rs",
        r#"pub fn add(a: i32, b: i32) -> i32 {
    a + b
}

pub fn mul(a: i32, b: i32) -> i32 {
    a * b
}

#[test]
fn existing_test() {
    assert_eq!(add(2, 2), 4);
}

#[test]
fn mul_test() {
    assert_eq!(mul(3, 4), 12);
}
"#,
        "feat: add mul from remote sandbox",
    );
    let sandbox_pr = "https://github.com/example/demo/pull/77".to_owned();
    *h.github.head_sha.lock().unwrap() = remote_head.clone();
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: remote_head.clone(),
            branch: "feat/sandbox-mul".to_owned(),
            pr_url: Some(sandbox_pr.clone()),
        });

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "ready", 12).await;
    assert_eq!(stage, "ready", "summary: {summary}");

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(row.head.as_deref(), Some(remote_head.as_str()));
    assert_eq!(row.published_branch.as_deref(), Some("feat/sandbox-mul"));
    assert_eq!(row.pr_url.as_deref(), Some(sandbox_pr.as_str()));

    // Independent reviewer prompt must include remote repo, branch, and PR context.
    let review_prompts = h.paseo.review_prompts.lock().unwrap().clone();
    assert_eq!(review_prompts.len(), 1);
    assert!(
        review_prompts[0].contains("example/demo")
            && review_prompts[0].contains("feat/sandbox-mul")
            && review_prompts[0].contains(&sandbox_pr),
        "review prompt missing remote context: {}",
        review_prompts[0]
    );

    // The Sandbox has already opened a draft. A comment error must not create another.
    let _ = h
        .controller
        .handle_rpc(json!({"action": "publish", "run_id": run_id, "head": remote_head}))
        .await
        .unwrap();
    let mut draft = register_open_pr(&h.github, 77, "feat/sandbox-mul", &remote_head);
    draft.is_draft = true;
    if case == SandboxPublication::WrongBase {
        draft.base_ref_name = "other".into();
    }
    h.github.landing_prs.lock().unwrap().insert(77, draft);
    if case == SandboxPublication::Cancelled {
        *h.github.cancel_on_view.lock().unwrap() = Some((h.db.clone(), run_id.clone()));
        let (stage, summary) = run_until_stage(&h, &run_id, "cancelled", 8).await;
        assert_eq!(stage, "cancelled", "{summary}");
        assert!(h.github.comments.lock().unwrap().is_empty());
        assert!(h.github.created_prs.lock().unwrap().is_empty());
        assert!(h.db.publication_claim(&run_id).await.unwrap().is_none());
        close_writer(h.writer).await;
        return;
    }
    let (pub_stage, pub_summary) = run_until_stage(&h, &run_id, "pr_open", 8).await;
    assert_eq!(pub_stage, "pr_open", "summary: {pub_summary}");
    assert!(
        h.github.created_prs.lock().unwrap().is_empty(),
        "read-only daemon should reuse Sandbox PR without calling create_draft_pr"
    );
    let published =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(published.pr_url.as_deref(), Some(sandbox_pr.as_str()));
    let comments = h.github.comments.lock().unwrap().clone();
    assert_eq!(
        comments.len(),
        usize::from(case == SandboxPublication::Matching)
    );
    if case == SandboxPublication::Matching {
        assert_eq!(comments[0].0, 77);
        assert!(comments[0].1.contains(&remote_head));
    }
    assert_eq!(
        published.summary.contains("Review comment not posted"),
        matches!(
            case,
            SandboxPublication::TransportError | SandboxPublication::WrongBase
        )
    );
    assert!(!published.summary.contains("comment transport failure"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn remote_buzz_candidate_rejects_protected_path_edits() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let bad_head = push_file_commit(
        &h.bare_repo,
        "feat/sandbox-bad-policy",
        Some(&base),
        ".github/workflows/ci.yml",
        "name: bypassed\n",
        "chore: touch workflow",
    );
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: bad_head,
            branch: "feat/sandbox-bad-policy".to_owned(),
            pr_url: None,
        });

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "needs_you", 10).await;
    assert_eq!(stage, "needs_you", "summary: {summary}");
    assert!(
        summary.contains("protected policy paths"),
        "expected protected path rejection, got: {summary}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn buzz_config_synthesizes_agent_policy_and_wires_relay_and_notify() {
    let tmp = TempDir::new().unwrap();
    let state_dir = tmp.path().join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let db_dir = pipeline_db_dir();
    let db_path = db_dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
    let db = Arc::new(db);
    let writer_cancel = CancellationToken::new();
    let writer_handle = tokio::spawn({
        let tok = writer_cancel.clone();
        async move { writer.run(tok).await }
    });

    let channel_id = Uuid::new_v4().to_string();
    let cfg_path = tmp.path().join("config.json");
    std::fs::write(
        &cfg_path,
        serde_json::to_string_pretty(&json!({
            "state": state_dir,
            "runtime": "remote",
            "owner": "alice",
            "buzz": {
                "channel_id": channel_id,
                "agents": {
                    "codex-sandbox": {
                        "pubkey": "a".repeat(64),
                        "family": "openai",
                        "models": ["gpt-5.4"]
                    },
                    "claude-sandbox": {
                        "pubkey": "b".repeat(64),
                        "family": "anthropic",
                        "models": ["claude-sonnet-4-6"]
                    }
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let cfg = ControllerConfig::from_json_file(&cfg_path).unwrap();
    let policy = cfg.load_agent_policy();
    let avail: BTreeSet<String> = ["codex-sandbox", "claude-sandbox"]
        .into_iter()
        .map(ToOwned::to_owned)
        .collect();
    let prefs = policy.effective_preferences(None);
    let coder = policy
        .select_coder(&prefs, &avail, &BTreeSet::new())
        .unwrap();
    let coder_family = policy.model_family_for(&coder.provider, &coder.model);
    let (reviewer, _) = policy
        .select_reviewer(
            &prefs,
            &avail,
            &BTreeSet::new(),
            &coder,
            coder_family.as_deref(),
        )
        .unwrap();
    assert_ne!(coder.provider, reviewer.provider);

    let deps = ControllerDeps::production(cfg, db.clone()).unwrap();
    assert!(!deps.enforce_signing);
    assert!(!deps.enforce_secret_scan);
    assert_eq!(deps.channels.len(), 1);
    assert_eq!(deps.channels[0].name(), "buzz");
    let providers = deps.paseo.providers().await.unwrap();
    assert_eq!(providers.len(), 2);

    writer_cancel.cancel();
    let _ = writer_handle.await;
}

#[tokio::test]
async fn hosted_idle_progress_requests_one_report_then_verifies_the_original_branch() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| cfg.runtime = order_up_core::config::RuntimeMode::Remote,
    )
    .await;
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "feat/report",
        Some(&base),
        "src/new.rs",
        "pub fn mul(a:i32,b:i32)->i32 { a*b }",
        "feat: remote multiplier",
    );
    let candidate = order_up_adapters::paseo::RemoteCandidateRef {
        head: head.clone(),
        branch: "feat/report".into(),
        pr_url: Some("https://github.com/example/demo/pull/77".into()),
    };
    *h.github.head_sha.lock().unwrap() = head.clone();
    *h.paseo.remote_candidate.lock().unwrap() = Some(candidate.clone());
    let queued = h
        .controller
        .handle_rpc(json!({
            "action":"enqueue_run","target_id":"demo","title":"Request a report",
            "instructions":"Add a multiplication helper and verify the change."
        }))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let (stage, summary) = run_until_stage(&h, id, "coding", 3).await;
    assert_eq!(stage, "coding", "{summary}");
    let session = h.db.coding_session(id, 1).await.unwrap().unwrap();
    let agent_id = Uuid::parse_str(session.agent_id.as_deref().unwrap()).unwrap();
    *h.paseo.remote_candidate.lock().unwrap() = None;
    *h.paseo.agent_log_items.lock().unwrap() = vec![
        json!({"type":"tool_call","name":"execute","status":"ok"}),
        json!({"type":"assistant_message","text":"Waiting on CI."}),
    ];
    for _ in 0..2 {
        let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        assert_eq!(row.stage, "coding", "{}", row.summary);
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
    }
    assert_eq!(*h.paseo.requested_reports.lock().unwrap(), [agent_id]);
    assert_eq!(h.paseo.coder_prompts.lock().unwrap().len(), 1);
    *h.paseo.remote_candidate.lock().unwrap() = Some(candidate);
    let (stage, summary) = run_until_stage(&h, id, "verification_queued", 2).await;
    assert_eq!(stage, "verification_queued", "{summary}");
    let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    assert_eq!(row.attempt, 1);
    assert_eq!(row.head.as_deref(), Some(head.as_str()));
    assert_eq!(*h.paseo.requested_reports.lock().unwrap(), [agent_id]);
    close_writer(h.writer).await;
}

/// Raise an owner question on a fresh remote run and return the run id, the
/// attempt and the pending question id.
async fn raise_owner_question(h: &TestHarness) -> (String, i64, String) {
    let queued = h
        .controller
        .handle_rpc(json!({
            "action":"enqueue_run","target_id":"demo","title":"Ask the owner",
            "instructions":"Ask for the expected output format before making changes."
        }))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap().to_owned();
    ask_format_question(h, id).await
}

async fn ask_format_question(h: &TestHarness, id: String) -> (String, i64, String) {
    let (stage, summary) = run_until_stage(h, &id, "coding", 3).await;
    assert_eq!(stage, "coding", "{summary}");
    *h.paseo.agent_log_items.lock().unwrap() = vec![json!({
        "type":"assistant_message","text":"NEEDS_OWNER: Which format should I use?"
    })];
    let row = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    h.controller
        .pipeline_context()
        .step_run(&row, CancellationToken::new())
        .await
        .unwrap();
    let row = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(row.stage, "needs_you", "{}", row.summary);
    let questions = h.db.read_handle().run_questions(&id).await.unwrap();
    assert_eq!(questions.len(), 1);
    (id, row.attempt, questions[0].question_id.clone())
}

async fn decision_with_waiting_worker() -> (TestHarness, String, i64) {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| cfg.runtime = order_up_core::config::RuntimeMode::Remote,
    )
    .await;
    let queued = h
        .controller
        .handle_rpc(json!({
            "action":"queue", "issue_id":92, "seq":1, "target_id":"demo"
        }))
        .await
        .unwrap();
    let (id, attempt, _) =
        ask_format_question(&h, queued["run_id"].as_str().unwrap().to_owned()).await;
    (h, id, attempt)
}

async fn decision_request(h: &TestHarness, question: &str) -> Value {
    h.tracker.issues.lock().unwrap().get_mut(&92).unwrap().waits =
        vec![order_up_adapters::tracker::WaitRecord {
            id: Some(11),
            username: Some("operator".to_owned()),
            note: Some(format!(
                "Paseo decision\nRecommendation: CSV.\nQuestion: {question}"
            )),
            ..Default::default()
        }];
    let pending = h
        .controller
        .handle_rpc(json!({"action": "pending_decision_calls"}))
        .await
        .unwrap();
    let mut request = json!({
        "action": "link_decision_chat", "issue_id": 92, "wait_id": 11,
        "agent_id": "f01fcb8a-97bb-47c2-827e-2091e9a9a140",
        "request_hash": pending[0]["decisionCalls"][0]["requestHash"],
    });
    h.controller.handle_rpc(request.clone()).await.unwrap();
    request["delivered"] = json!(true);
    h.controller.handle_rpc(request.clone()).await.unwrap();
    request["action"] = json!("resolve_decision_chat");
    request["answer"] = json!("Use CSV with headers.");
    request
}

#[tokio::test]
async fn paseo_decision_resumes_matching_worker_only_once_after_wait_clears() {
    let (h, id, attempt) = decision_with_waiting_worker().await;
    let request = decision_request(&h, "Which format should I use?").await;
    h.tracker.fail_clear_wait_once.store(true, Ordering::SeqCst);
    assert!(h.controller.handle_rpc(request.clone()).await.is_err());
    assert!(h.paseo.replies.lock().unwrap().is_empty());
    let result = h.controller.handle_rpc(request.clone()).await.unwrap();
    assert_eq!(result["resolved"], true);
    assert_eq!(result["delivery_mode"], "resumed_worker");
    assert_eq!(result["release_approval"], false);
    assert_eq!(result["run_id"], id);
    assert_eq!(result["attempt"], attempt);
    assert_eq!(
        h.controller.handle_rpc(request).await.unwrap()["resolved"],
        false
    );
    assert_eq!(
        h.db.read_handle()
            .run_by_id(&id)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "coding"
    );
    let replies = h.paseo.replies.lock().unwrap().clone();
    assert_eq!(replies.len(), 1);
    assert!(replies[0].1.contains("Use CSV with headers."));
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_decision_requeues_same_run_and_next_prompt_includes_answer() {
    let (h, id, attempt) = decision_with_waiting_worker().await;
    let request = decision_request(&h, "Which format should I use?").await;
    h.paseo.fail_send_agent.store(true, Ordering::SeqCst);
    let result = h.controller.handle_rpc(request).await.unwrap();
    assert_eq!(result["delivery_mode"], "requeued_with_answer");
    let runs = h.db.read_handle().runs_for_issue(92).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].id, id);
    assert_eq!(runs[0].attempt, attempt + 1);
    assert_eq!(runs[0].stage, "queued");
    h.paseo.agent_log_items.lock().unwrap().clear();
    let (stage, summary) = run_until_stage(&h, &id, "coding", 3).await;
    assert_eq!(stage, "coding", "{summary}");
    assert!(h
        .paseo
        .coder_prompts
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .contains("Use CSV with headers."));
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_decision_does_not_answer_unrelated_question() {
    let (h, id, _) = decision_with_waiting_worker().await;
    let request = decision_request(&h, "Which endpoint should I use?").await;
    let result = h.controller.handle_rpc(request).await.unwrap();
    assert_eq!(result["delivery_mode"], "no_waiting_run");
    assert!(h.paseo.replies.lock().unwrap().is_empty());
    assert_eq!(
        h.db.read_handle().run_questions(&id).await.unwrap()[0].status,
        "pending"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_decision_does_not_revive_a_run_after_replacement() {
    let (h, id, _) = decision_with_waiting_worker().await;
    let request = decision_request(&h, "Which format should I use?").await;
    replace_waiting_run(&h, &id).await;
    let result = h.controller.handle_rpc(request).await.unwrap();
    assert_eq!(result["resolved"], true);
    assert_eq!(result["delivery_mode"], "no_waiting_run");
    assert!(h.paseo.replies.lock().unwrap().is_empty());
    assert_eq!(
        h.db.read_handle().run_questions(&id).await.unwrap()[0].status,
        "pending"
    );
    close_writer(h.writer).await;
}

async fn replace_waiting_run(h: &TestHarness, id: &str) {
    let old = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    h.db.insert_run(order_up_db::InsertRunRequest {
        run_id: None,
        issue_id: old.issue_id,
        identifier: old.identifier,
        title: old.title,
        instructions: old.instructions,
        fingerprint: old.fingerprint,
        target_id: old.target_id,
        profile_hash: old.profile_hash,
        stage_id: String::new(),
        stage_hash: None,
        stage_spec: None,
        task_spec: None,
        feedback_parent: None,
        attach_kind: None,
        initial_stage: "queued".to_owned(),
        initial_summary: "Replacement".to_owned(),
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn paseo_decision_rechecks_the_run_when_replaced_during_tracker_clear() {
    let (h, id, _) = decision_with_waiting_worker().await;
    let request = decision_request(&h, "Which format should I use?").await;
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    *h.tracker.clear_wait_gate.lock().unwrap() = Some((started.clone(), release.clone()));
    let (reply, ()) = tokio::join!(h.controller.handle_rpc(request), async {
        tokio::time::timeout(Duration::from_secs(10), started.notified())
            .await
            .unwrap();
        replace_waiting_run(&h, &id).await;
        release.notify_one();
    });
    let result = reply.unwrap();
    assert_eq!(result["resolved"], true);
    assert_eq!(result["delivery_mode"], "recorded");
    assert_eq!(result["delivered"], false);
    assert!(h.paseo.replies.lock().unwrap().is_empty());
    assert_eq!(
        h.db.read_handle().run_questions(&id).await.unwrap()[0].status,
        "pending"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn owner_reply_requeues_with_answer_when_worker_session_is_gone() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| cfg.runtime = order_up_core::config::RuntimeMode::Remote,
    )
    .await;
    let (id, attempt, question_id) = raise_owner_question(&h).await;
    h.paseo.fail_send_agent.store(true, Ordering::SeqCst);

    let reply = h
        .controller
        .handle_rpc(json!({
            "action":"reply_run_question","run_id":id,"attempt":attempt,
            "question_id":question_id,"answer":"Use CSV."
        }))
        .await
        .unwrap();
    assert_eq!(reply["delivery_mode"], "requeued_with_answer");
    assert_eq!(reply["delivered"], true);
    assert_eq!(reply["release_approval"], false);
    let message = reply["message"].as_str().unwrap();
    assert!(message.contains("agent session is gone"), "{message}");
    let row = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(row.stage, "queued");
    assert_eq!(row.attempt, attempt + 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn owner_reply_reports_recorded_only_when_retry_is_refused() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.limits.max_attempts = 1;
        },
    )
    .await;
    let (id, attempt, question_id) = raise_owner_question(&h).await;
    h.paseo.fail_send_agent.store(true, Ordering::SeqCst);

    let reply = h
        .controller
        .handle_rpc(json!({
            "action":"reply_run_question","run_id":id,"attempt":attempt,
            "question_id":question_id,"answer":"Use CSV."
        }))
        .await
        .unwrap();
    assert_eq!(reply["delivery_mode"], "recorded");
    assert_eq!(reply["delivered"], false);
    let message = reply["message"].as_str().unwrap();
    assert!(message.contains("Attempts are limited to 1"), "{message}");
    assert!(!message.contains("delivered to"), "{message}");
    let row = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(row.stage, "needs_you");
    assert_eq!(row.attempt, attempt);
    let questions = h.db.read_handle().run_questions(&id).await.unwrap();
    assert_eq!(questions[0].status, "answered");
    close_writer(h.writer).await;
}

#[tokio::test]
async fn hosted_owner_questions_after_tool_use_do_not_request_a_final_report() {
    let prompt = "Which format should I use?";
    for message in [
        format!("NEEDS_OWNER: {prompt}"),
        format!(
            "```order-up-result\n{}\n```",
            json!({"status":"needs_input", "question":prompt})
        ),
    ] {
        let h = setup_harness_with_config(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            None,
            1,
            1,
            0,
            |cfg| cfg.runtime = order_up_core::config::RuntimeMode::Remote,
        )
        .await;
        let queued = h
            .controller
            .handle_rpc(json!({
                "action":"enqueue_run","target_id":"demo","title":"Ask the owner",
                "instructions":"Ask for the expected output format before making changes."
            }))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap();
        let (stage, summary) = run_until_stage(&h, id, "coding", 3).await;
        assert_eq!(stage, "coding", "{summary}");
        let session = h.db.coding_session(id, 1).await.unwrap().unwrap();
        *h.paseo.agent_log_items.lock().unwrap() = vec![
            json!({"type":"tool_call","name":"execute","status":"ok"}),
            json!({"type":"assistant_message","text":message}),
        ];
        let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        assert!(
            h.paseo.requested_reports.lock().unwrap().is_empty(),
            "{message}"
        );
        let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        assert_eq!(row.stage, "needs_you", "{}", row.summary);
        let questions = h.db.read_handle().run_questions(id).await.unwrap();
        assert_eq!(questions.len(), 1);
        assert_eq!(questions[0].prompt, prompt);
        assert_eq!(questions[0].attempt, row.attempt);
        assert_eq!(questions[0].worker_agent_id, session.agent_id);
        assert_eq!(questions[0].status, "pending");

        let reply = h
            .controller
            .handle_rpc(json!({
                "action":"reply_run_question","run_id":id,"attempt":row.attempt,
                "question_id":questions[0].question_id,"answer":"Use CSV."
            }))
            .await
            .unwrap();
        assert_eq!(reply["delivery_mode"], "resumed_worker");
        {
            let sent = h.paseo.replies.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].0.to_string(), session.agent_id.unwrap());
            assert!(sent[0].1.contains("Use CSV."));
        }
        // The first poll can still see the question. The next sees the owner
        // reply but no new assistant output yet.
        for item in [None, Some(json!({"type":"user_message","text":"Use CSV."}))] {
            if let Some(item) = item {
                h.paseo.agent_log_items.lock().unwrap().push(item);
            }
            let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
            assert_eq!(row.stage, "coding");
            h.controller
                .pipeline_context()
                .step_run(&row, CancellationToken::new())
                .await
                .unwrap();
        }
        assert_eq!(h.db.read_handle().run_questions(id).await.unwrap().len(), 1);
        assert!(h.paseo.requested_reports.lock().unwrap().is_empty());
        h.paseo
            .agent_log_items
            .lock()
            .unwrap()
            .push(json!({"type":"assistant_message","text":"NEEDS_OWNER: Include headers?"}));
        let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        let questions = h.db.read_handle().run_questions(id).await.unwrap();
        assert!(questions
            .iter()
            .any(|q| q.prompt == "Include headers?" && q.status == "pending"));
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn hosted_report_requests_skip_unstarted_held_and_expired_requests() {
    for case in ["no work", "held", "already requested"] {
        let h = setup_harness_with_config(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            None,
            1,
            1,
            0,
            |cfg| cfg.runtime = order_up_core::config::RuntimeMode::Remote,
        )
        .await;
        let queued = h
            .controller
            .handle_rpc(json!({
                "action":"enqueue_run","target_id":"demo","title":"An incomplete turn",
                "instructions":"Add a multiplication helper and verify the change."
            }))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap();
        let (stage, summary) = run_until_stage(&h, id, "coding", 3).await;
        assert_eq!(stage, "coding", "{summary}");
        if case != "no work" {
            *h.paseo.agent_log_items.lock().unwrap() =
                vec![json!({"type":"tool_call","name":"execute","status":"ok"})];
        }
        if case == "held" {
            h.db.set_setting("execution_hold".into(), json!({"enabled":true}))
                .await
                .unwrap();
        }
        if case == "already requested" {
            h.db.append_attempt_events(
                id.into(),
                1,
                vec![order_up_db::harness::RecordAttemptEventRequest {
                    ts: Some("2000-01-01T00:00:00Z".into()),
                    source: "controller".into(),
                    kind: "note".into(),
                    tool_name: None,
                    target: None,
                    status: None,
                    summary: "Requested report".into(),
                    digest: None,
                    source_event_id: "controller:request-coder-result".into(),
                }],
            )
            .await
            .unwrap();
        }
        let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        h.controller
            .pipeline_context()
            .step_run(&row, CancellationToken::new())
            .await
            .unwrap();
        assert!(
            h.paseo.requested_reports.lock().unwrap().is_empty(),
            "{case}"
        );
        let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        assert_eq!(row.stage, "needs_you", "{case}");
        assert!(
            row.summary.contains("order-up-result"),
            "{case}: {}",
            row.summary
        );
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn hosted_persona_roles_gate_automatic_and_manual_assignments() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |config| {
            config.runtime = order_up_core::config::RuntimeMode::Remote;
            let path = config.state.join("agents.json");
            std::fs::write(
                &path,
                r#"[
                {"id":"claude","label":"Tyr (Claude)"},
                {"id":"codex","label":"Brokkr (Codex)"}
            ]"#,
            )
            .unwrap();
            config.buzz_agents_file = Some(path);
        },
    )
    .await;
    let snap = h.controller.providers_snapshot(false).await;
    let agents = &snap["agents"];
    assert_eq!(agents["provider_info"]["claude"]["allow_coder"], false);
    assert_eq!(agents["provider_info"]["codex"]["allow_review"], false);
    assert_eq!(agents["effective_coder"]["provider"], "codex");
    assert_eq!(agents["effective_reviewer"]["provider"], "claude");
    for request in [
        json!({"action":"agents","operation":"coder","provider":"claude"}),
        json!({"action":"agents","coder":"claude"}),
    ] {
        let error = h.controller.handle_rpc(request).await.unwrap_err();
        assert!(
            error.to_string().contains("not enabled for implementation"),
            "{error}"
        );
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn pinned_coder_assignment_records_only_the_pinned_candidate() {
    check_pinned_assignment("insufficient_history").await;
}

#[tokio::test]
async fn pinned_coder_assignment_survives_missing_history_table() {
    check_pinned_assignment("unavailable").await;
}

#[tokio::test]
async fn pinned_coder_assignment_survives_history_timeout() {
    tokio::time::timeout(
        Duration::from_secs(15),
        order_up_db::coder_history::STALL_CODER_HISTORY
            .scope((), check_pinned_assignment("timeout")),
    )
    .await
    .expect("stalled history must not block assignment");
}

#[tokio::test]
async fn pinned_coder_assignment_survives_disabled_scoring() {
    // Keep the process-wide kill switch out of other tests.
    if std::env::var_os("ORDER_UP_DISABLE_CODER_SHADOW").is_some() {
        check_pinned_assignment("disabled").await;
        return;
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "pinned_coder_assignment_survives_disabled_scoring",
        ])
        .env("ORDER_UP_DISABLE_CODER_SHADOW", "1")
        .output()
        .unwrap();
    assert!(
        child.status.success() && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
        "{child:?}"
    );
}

async fn check_pinned_assignment(expected_status: &str) {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    if expected_status == "unavailable" {
        order_up_db::create_sqlite_tables_for_test(
            &h.db_path,
            &["ALTER TABLE verifier_stage_receipts RENAME TO unavailable_receipts"],
        )
        .await
        .unwrap();
    }
    h.controller
        .handle_rpc(json!({
            "action": "agents", "operation": "coder", "provider": "codex", "revision": 0
        }))
        .await
        .unwrap();
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run", "target_id": "demo", "title": "Pinned task",
            "instructions": "Private instruction."
        }))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    // Step on this task so the simulated history stall stays local to this assignment.
    let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    h.controller
        .pipeline_context()
        .step_run(&run, CancellationToken::new())
        .await
        .unwrap();
    let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    assert_eq!(run.stage, "coding", "{}", run.summary);
    let assignments =
        h.db.rounds_for_run_kind(id, "coder_assignment")
            .await
            .unwrap();
    let detail: Value = serde_json::from_str(assignments[0].detail.as_deref().unwrap()).unwrap();
    let route = &detail["routing"];
    assert_eq!(detail["coder"]["provider"], "codex");
    assert_eq!(route["reason"], "pinned");
    let session = h.db.coding_session(id, 1).await.unwrap().unwrap();
    assert_eq!(session.provider, "codex");
    assert_eq!(detail["coder"]["model"], session.model);
    assert_eq!(route["shadow"]["status"], expected_status);
    assert!(route.get("learning").is_none());
    if expected_status == "insufficient_history" {
        assert_eq!(route["shadow"]["scores"][0]["observations"], 0);
    } else {
        assert!(route["shadow"].get("scores").is_none());
    }
    assert!(route["shadow"].get("recommended_index").is_none());
    assert_eq!(route["selected_index"], 0);
    assert_eq!(route["candidates"].as_array().unwrap().len(), 1);
    assert_eq!(route["candidates"][0]["model"], detail["coder"]["model"]);
    assert!(route["candidates"][0].get("busy").is_none());
    assert!(!route.to_string().contains("Private instruction"));
    if expected_status == "disabled" {
        let (stage, summary) = run_until_stage(&h, id, "review_queued", 10).await;
        assert_eq!(stage, "review_queued", "{summary}");
        assert_eq!(h.db.rounds_for_run_kind(id, "full").await.unwrap().len(), 1);
        assert!(h
            .db
            .rounds_for_run_kind(id, "coder_verification")
            .await
            .unwrap()
            .is_empty());
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn simultaneous_hosted_orders_prefer_distinct_available_workers() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |config| {
            config.runtime = order_up_core::config::RuntimeMode::Remote;
            let path = config.state.join("agents.json");
            std::fs::write(
                &path,
                r#"[{"id":"claude","label":"First"},{"id":"codex","label":"Second"}]"#,
            )
            .unwrap();
            config.buzz_agents_file = Some(path);
        },
    )
    .await;
    let mut runs = Vec::new();
    for title in ["First task", "Second task"] {
        let queued = h
            .controller
            .handle_rpc(json!({
                "action": "enqueue_run", "target_id": "demo", "title": title,
                "instructions": "Add a pure multiplication helper with unit tests."
            }))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap();
        runs.push(h.db.read_handle().run_by_id(id).await.unwrap().unwrap());
    }
    let a = h.controller.pipeline_context();
    let b = h.controller.pipeline_context();
    let (first, second) = tokio::join!(
        a.step_run(&runs[0], CancellationToken::new()),
        b.step_run(&runs[1], CancellationToken::new())
    );
    first.unwrap();
    second.unwrap();
    let mut choices = BTreeSet::new();
    let mut providers = BTreeSet::new();
    for run in runs {
        let row =
            h.db.read_handle()
                .run_by_id(&run.id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(row.stage, "coding", "{}", row.summary);
        let session =
            h.db.coding_session(&run.id, run.attempt)
                .await
                .unwrap()
                .unwrap();
        let assignments =
            h.db.rounds_for_run_kind(&run.id, "coder_assignment")
                .await
                .unwrap();
        let detail: Value =
            serde_json::from_str(assignments[0].detail.as_deref().unwrap()).unwrap();
        assert_eq!(detail["session"], session.session);
        assert_eq!(detail["coder"]["provider"], session.provider);
        assert_eq!(detail["coder"]["model"], session.model);
        assert!(detail.get("job_usage").is_none());
        let route = &detail["routing"];
        assert_eq!(route["shadow"]["status"], "unresolved_model");
        let pool = route["candidates"].as_array().unwrap();
        assert_eq!(pool.len(), 2);
        let selected = route["selected_index"].as_u64().unwrap() as usize;
        assert_eq!(pool[selected]["model"], session.model);
        assert_eq!(pool[selected]["busy"], false);
        assert_eq!(pool[0]["busy"], selected == 1);
        assert!(pool.iter().all(|entry| entry.get("provider").is_none()));
        choices.insert((selected, route["reason"].as_str().unwrap().to_owned()));
        providers.insert(session.provider);
    }
    assert_eq!(
        choices,
        BTreeSet::from([(0, "priority".to_owned()), (1, "prefer_idle".to_owned())])
    );
    assert_eq!(providers, BTreeSet::from(["claude".into(), "codex".into()]));
    close_writer(h.writer).await;
}

#[tokio::test]
async fn trackerless_pa_enqueue_and_attach_session_work_without_lific() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // 1. Direct trackerless enqueue_run RPC (no Lific issue needed).
    let enqueued = h
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "title": "PA-scoped feature task",
            "instructions": "Add a pure multiplication helper with unit tests and keep existing tests green.",
            "identifier": "PA-BUZZ-1"
        }))
        .await
        .unwrap();
    let run_id = enqueued["run_id"].as_str().unwrap().to_owned();
    assert_eq!(enqueued["stage"].as_str(), Some("queued"));
    assert_eq!(enqueued["identifier"].as_str(), Some("PA-BUZZ-1"));

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert!(
        row.issue_id < 0,
        "trackerless run uses synthetic negative issue_id"
    );
    assert_eq!(row.stage, "queued");

    // Second concurrent trackerless run must not collide on `one_open_issue`.
    let enqueued2 = h
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "title": "Second PA-scoped task",
            "instructions": "Add a pure subtraction helper with unit tests and verify everything passes."
        }))
        .await
        .unwrap();
    assert_ne!(enqueued2["run_id"], enqueued["run_id"]);

    // 2. Attach an already-started external Paseo agent session without OrderUp labels.
    let external_agent = Uuid::new_v4();
    let attached = h
        .controller
        .handle_rpc(json!({
            "action": "attach_session",
            "target_id": "demo",
            "title": "Adopted PA Buzz Sandbox task",
            "instructions": "Finish feature branch, verify CI, and run independent cross-model review.",
            "agent_id": external_agent.to_string(),
            "provider": "kitchen-claude",
            "model": "buzz",
            "branch": "feat/pa-adopted",
            "pr_url": "https://github.com/example/demo/pull/777"
        }))
        .await
        .unwrap();
    let attached_run_id = attached["run_id"].as_str().unwrap().to_owned();
    assert_eq!(attached["stage"].as_str(), Some("coding"));
    assert_eq!(
        attached["agent_id"].as_str(),
        Some(external_agent.to_string().as_str())
    );
    assert!(
        h.state_dir
            .join("work")
            .join(&attached_run_id)
            .join("1")
            .exists(),
        "attach_session must populate run_work_dir at state/work/<run_id>/1"
    );
    assert!(
        h.db.list_unsent_outbox(50).await.unwrap().is_empty(),
        "trackerless runs with negative issue_id must not pollute Lific outbox"
    );
    let attached_row =
        h.db.read_handle()
            .run_by_id(&attached_run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(attached_row.stage, "coding");
    assert!(attached_row.base.is_some());
    assert!(attached_row.stage_hash.is_some());
    assert_eq!(
        attached_row.published_branch.as_deref(),
        Some("feat/pa-adopted")
    );
    assert_eq!(
        attached_row.pr_url.as_deref(),
        Some("https://github.com/example/demo/pull/777")
    );
    let sess =
        h.db.coding_session(&attached_run_id, 1)
            .await
            .unwrap()
            .expect("coding session row");
    assert_eq!(
        sess.agent_id.as_deref(),
        Some(external_agent.to_string().as_str())
    );
    assert_eq!(sess.coder_family.as_deref(), Some("anthropic"));
}

#[tokio::test]
async fn k8s_cluster_quota_saturation_holds_queued_runs_when_preflight_enforced() {
    use order_up_adapters::cluster::{
        classify_cluster_capacity, ClusterCapacityPolicy, ClusterCapacitySource,
        ClusterQuotaSummary, ClusterSnapshot,
    };
    use order_up_core::capacity::CapacityScope;
    use time::format_description::well_known::Rfc3339;

    struct SaturatedCluster;

    #[async_trait]
    impl ClusterCapacitySource for SaturatedCluster {
        async fn snapshot(&self) -> AdapterResult<ClusterSnapshot> {
            Ok(ClusterSnapshot {
                namespace: "buzz-agent-staging".to_owned(),
                collected_at: OffsetDateTime::now_utc().format(&Rfc3339).unwrap(),
                quotas: ClusterQuotaSummary {
                    sandboxes_used: 10,
                    sandboxes_hard: Some(10),
                    worker_claims_used: 2,
                    worker_claims_hard: Some(5),
                    pods_used: 12,
                    pods_hard: Some(15),
                    ..Default::default()
                },
                sandboxes: Vec::new(),
                worker_claims: Vec::new(),
                gate: None,
                pod_metrics: None,
                warnings: Vec::new(),
                pending_pods: Vec::new(),
            })
        }
    }

    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let controller = Controller::new(ControllerDeps {
        config: Arc::new({
            let mut cfg = h.controller.config().clone();
            cfg.cluster =
                Some(serde_json::from_value(json!({ "enforce_preflight_quota": true })).unwrap());
            cfg
        }),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(Arc::new(TokioCommandRunner::new())).without_gh_credential_helper(),
        runner: Arc::new(TokioCommandRunner::new()),
        channels: vec![h._channel.clone()],
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: Some(Arc::new(SaturatedCluster)),
        sandbox_control: None,
        remote_execution: None,
    });

    let queued = controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let report = controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert!(
        report.dispatched_runs.is_empty(),
        "saturated K8s primary Sandbox quota must hold queued runs"
    );

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(row.stage, "queued");
    assert!(
        row.summary.contains("Kubernetes Sandbox quota"),
        "unexpected waiting summary: {}",
        row.summary
    );

    let snap = controller.cluster_snapshot().await.unwrap().unwrap();
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let policy = ClusterCapacityPolicy::default();
    assert!(
        !classify_cluster_capacity(Ok(&snap), &policy, CapacityScope::Coding, now)
            .is_admissible(now)
    );
    assert!(
        classify_cluster_capacity(Ok(&snap), &policy, CapacityScope::Verification, now)
            .is_admissible(now)
    );
}

#[tokio::test]
async fn controller_tick_persists_periodic_cluster_metrics_when_idle() {
    use order_up_adapters::cluster::{
        ClusterCapacitySource, ClusterQuotaSummary, ClusterSnapshot, NamespacePodMetrics,
        SandboxSummary,
    };
    use order_up_core::builder::Coverage;
    use time::format_description::well_known::Rfc3339;
    use time::OffsetDateTime;

    struct LiveMetricsCluster;

    #[async_trait]
    impl ClusterCapacitySource for LiveMetricsCluster {
        async fn snapshot(&self) -> AdapterResult<ClusterSnapshot> {
            Ok(ClusterSnapshot {
                namespace: "agent-ns-dev".to_owned(),
                collected_at: OffsetDateTime::now_utc().format(&Rfc3339).unwrap(),
                quotas: ClusterQuotaSummary {
                    pods_used: 2,
                    pods_hard: Some(25),
                    cpu_used_millicores: Some(2000),
                    cpu_hard_millicores: Some(30_000),
                    memory_used_bytes: Some(12 * 1024 * 1024 * 1024),
                    memory_hard_bytes: Some(130 * 1024 * 1024 * 1024),
                    ..Default::default()
                },
                sandboxes: vec![SandboxSummary {
                    name: "sb-live-1".into(),
                    session_id: Some("sess-live-1".into()),
                    channel_id: None,
                    thread_root: None,
                    agent_pubkey: None,
                    operating_mode: Some("Running".into()),
                    lifecycle: Some("running".into()),
                    ended_reason: None,
                    checkpoint: None,
                    checkpoint_source: None,
                    pod_name: Some("sb-live-1-pod".into()),
                    pod_phase: Some("Running".into()),
                    agent_started: Some(true),
                    container_state: Some("running".into()),
                    waiting_reason: None,
                    node_name: Some("ip-10-0-1-77".into()),
                    owner_claim: None,
                    cpu_millicores: Some(640),
                    memory_bytes: Some(2048 * 1024 * 1024),
                    created_at: None,
                    deleting: false,
                }],
                worker_claims: Vec::new(),
                gate: None,
                pod_metrics: Some(NamespacePodMetrics {
                    pods_measured: 2,
                    cpu_used_millicores: 880,
                    memory_used_bytes: 3072 * 1024 * 1024,
                }),
                warnings: Vec::new(),
                pending_pods: Vec::new(),
            })
        }
    }

    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let controller = Controller::new(ControllerDeps {
        config: Arc::new(h.controller.config().clone()),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(Arc::new(TokioCommandRunner::new())).without_gh_credential_helper(),
        runner: Arc::new(TokioCommandRunner::new()),
        channels: vec![h._channel.clone()],
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: Some(Arc::new(LiveMetricsCluster)),
        sandbox_control: None,
        remote_execution: None,
    });

    // Even with zero queued/active runs, a tick persists fresh cluster capacity and workers.
    controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();

    let now_ns = h.db.now().unix_timestamp_nanos() as i64;
    let (board, _) = order_up_db::builder::snapshot(h.db.read_handle().readers(), now_ns, 0)
        .await
        .unwrap();
    assert_eq!(board.capacity.coverage, Coverage::Fresh);
    assert_eq!(board.capacity.slots_used, Some(2));
    assert_eq!(board.capacity.slots_total, Some(25));
    assert_eq!(board.capacity.used_cpu_millis, Some(880));
    assert_eq!(board.capacity.used_mem_mib, Some(3072));
    assert_eq!(board.total, 1);
    assert_eq!(board.workers[0].node_name.as_deref(), Some("ip-10-0-1-77"));
}

#[tokio::test]
async fn k8s_cluster_snapshot_error_fails_closed_when_preflight_enforced() {
    use order_up_adapters::cluster::{ClusterCapacitySource, ClusterSnapshot};
    use order_up_adapters::error::AdapterError;

    struct FailingCluster;

    #[async_trait]
    impl ClusterCapacitySource for FailingCluster {
        async fn snapshot(&self) -> AdapterResult<ClusterSnapshot> {
            Err(AdapterError::unavailable("apiserver connection refused"))
        }
    }

    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let controller = Controller::new(ControllerDeps {
        config: Arc::new({
            let mut cfg = h.controller.config().clone();
            cfg.cluster =
                Some(serde_json::from_value(json!({ "enforce_preflight_quota": true })).unwrap());
            cfg
        }),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(Arc::new(TokioCommandRunner::new())).without_gh_credential_helper(),
        runner: Arc::new(TokioCommandRunner::new()),
        channels: vec![h._channel.clone()],
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: Some(Arc::new(FailingCluster)),
        sandbox_control: None,
        remote_execution: None,
    });

    let queued = controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let report = controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert!(
        report.dispatched_runs.is_empty(),
        "snapshot error must fail closed and hold queued runs"
    );

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(row.stage, "queued");
    assert!(
        row.summary.contains("capacity unknown")
            && row.summary.contains("apiserver connection refused"),
        "unexpected waiting summary: {}",
        row.summary
    );
}

#[tokio::test]
async fn k8s_cluster_preflight_is_advisory_by_default_so_autoscaler_sees_pending_pods() {
    use order_up_adapters::cluster::{ClusterCapacitySource, ClusterQuotaSummary, ClusterSnapshot};
    use order_up_adapters::error::AdapterError;
    use time::format_description::well_known::Rfc3339;

    struct SaturatedCluster;

    #[async_trait]
    impl ClusterCapacitySource for SaturatedCluster {
        async fn snapshot(&self) -> AdapterResult<ClusterSnapshot> {
            Ok(ClusterSnapshot {
                namespace: "buzz-agent-staging".to_owned(),
                collected_at: OffsetDateTime::now_utc().format(&Rfc3339).unwrap(),
                quotas: ClusterQuotaSummary {
                    sandboxes_used: 10,
                    sandboxes_hard: Some(10),
                    pods_used: 15,
                    pods_hard: Some(15),
                    ..Default::default()
                },
                sandboxes: Vec::new(),
                worker_claims: Vec::new(),
                gate: None,
                pod_metrics: None,
                warnings: Vec::new(),
                pending_pods: Vec::new(),
            })
        }
    }

    struct FailingCluster;

    #[async_trait]
    impl ClusterCapacitySource for FailingCluster {
        async fn snapshot(&self) -> AdapterResult<ClusterSnapshot> {
            Err(AdapterError::unavailable("apiserver connection refused"))
        }
    }

    let sources: [Arc<dyn ClusterCapacitySource>; 2] =
        [Arc::new(SaturatedCluster), Arc::new(FailingCluster)];
    for source in sources {
        let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
        assert!(h.controller.config().cluster.is_none());
        let controller = Controller::new(ControllerDeps {
            config: Arc::new(h.controller.config().clone()),
            db: h.db.clone(),
            tracker: h.tracker.clone(),
            github: h.github.clone(),
            paseo: h.paseo.clone(),
            verifier: h.verifier.clone(),
            git: GitOps::new(Arc::new(TokioCommandRunner::new())).without_gh_credential_helper(),
            runner: Arc::new(TokioCommandRunner::new()),
            channels: vec![h._channel.clone()],
            inputs_dir: Arc::from(h.state_dir.join("inputs")),
            enforce_signing: false,
            enforce_secret_scan: false,
            rollout_owner_uid: None,
            cluster_capacity: Some(source),
            sandbox_control: None,
            remote_execution: None,
        });

        let queued = controller
            .handle_rpc(json!({
                "action": "queue",
                "issue_id": 92,
                "seq": 1,
                "target_id": "demo"
            }))
            .await
            .unwrap();
        let run_id = queued["run_id"].as_str().unwrap().to_owned();

        let report = controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert!(
            report.dispatched_runs.contains(&run_id),
            "advisory pre-flight must dispatch the coder so a real Pending pod reaches the autoscaler"
        );
        let row =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert!(
            !row.summary.contains("Waiting for Kubernetes"),
            "unexpected waiting summary: {}",
            row.summary
        );
    }
}

async fn queue_four_coders(h: &TestHarness) -> Vec<String> {
    {
        let mut issues = h.tracker.issues.lock().unwrap();
        let template = issues.get(&92).unwrap().clone();
        for id in 93..=95 {
            let mut issue = template.clone();
            issue.id = id;
            issue.identifier = format!("LAB-{id}");
            issue.title = format!("Parallel coder {id}");
            issues.insert(id, issue);
        }
    }
    *h.paseo.coder_status_override.lock().unwrap() = Some("running".to_owned());
    let mut run_ids = Vec::new();
    for issue_id in 92..=95 {
        let queued = h
            .controller
            .handle_rpc(json!({
                "action": "queue",
                "issue_id": issue_id,
                "seq": 1,
                "target_id": "demo"
            }))
            .await
            .unwrap();
        run_ids.push(queued["run_id"].as_str().unwrap().to_owned());
    }
    for _ in 0..3 {
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
    }
    run_ids
}

async fn stages_of(h: &TestHarness, run_ids: &[String]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for id in run_ids {
        let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        out.push((row.stage, row.summary));
    }
    out
}

#[tokio::test]
async fn more_than_two_coders_run_concurrently_by_default() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    assert_eq!(h.controller.config().limits.coding_session_cap(), None);
    let run_ids = queue_four_coders(&h).await;
    let stages = stages_of(&h, &run_ids).await;
    let coding = stages.iter().filter(|(stage, _)| stage == "coding").count();
    assert_eq!(
        coding, 4,
        "all 4 coders should run concurrently: {stages:?}"
    );
}

#[tokio::test]
async fn explicit_coding_session_cap_still_limits_concurrent_coders() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| cfg.limits.max_coding_sessions = 2,
    )
    .await;
    let run_ids = queue_four_coders(&h).await;
    let stages = stages_of(&h, &run_ids).await;
    let coding = stages.iter().filter(|(stage, _)| stage == "coding").count();
    assert_eq!(coding, 2, "explicit cap must hold: {stages:?}");
    assert!(
        stages.iter().any(|(stage, summary)| stage == "queued"
            && summary.contains("Waiting for a coding session")),
        "{stages:?}"
    );
}

#[tokio::test]
async fn busy_after_tool_use_cannot_bypass_coding_limit() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.limits.max_attempts = 1;
        },
    )
    .await;
    *h.paseo.coder_status_override.lock().unwrap() = Some("subscription_busy".into());
    *h.paseo.agent_log_items.lock().unwrap() =
        vec![json!({"type":"tool_call","name":"edit","status":"completed"})];
    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    for _ in 0..2 {
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
    }
    let row = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    assert_eq!(row.stage, "needs_you");
    assert!(!row.is_setup_attempt());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn subscription_busy_fails_over_to_alternate_provider_and_escalates_when_none_left() {
    // 1. With an alternate coding provider available (`codex` + `claude`), `subscription_busy`
    //    places the busy provider on a short cooldown and automatically retries on the alternate.
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| cfg.runtime = order_up_core::config::RuntimeMode::Remote,
    )
    .await;
    *h.paseo.coder_status_override.lock().unwrap() = Some("subscription_busy".to_owned());

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // Tick 1 launches attempt 1 (`coding`); Tick 2 observes `subscription_busy` and auto-recovers
    // into attempt 2 (`queued`).
    for _ in 0..2 {
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
    }
    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        row.stage, "queued",
        "expected automatic failover retry instead of needs_you: {}",
        row.summary
    );
    assert_eq!(row.attempt, 2, "expected failover to advance to attempt 2");
    assert_eq!(h.db.retry_counts(&run_id).await.unwrap().setup, 1);

    let sess1 =
        h.db.coding_session(&run_id, 1)
            .await
            .unwrap()
            .expect("attempt 1 coding session");
    let cooldown =
        h.db.setting_value(&format!("provider_cooldown:{}", sess1.provider))
            .await
            .unwrap()
            .expect("busy provider should be placed on short cooldown");
    assert_eq!(
        cooldown.get("reason").and_then(Value::as_str),
        Some("subscription_busy")
    );

    // Clear the override so attempt 2 starts cleanly on the alternate provider.
    *h.paseo.coder_status_override.lock().unwrap() = Some("running".to_owned());
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    let sess2 =
        h.db.coding_session(&run_id, 2)
            .await
            .unwrap()
            .expect("attempt 2 coding session");
    assert_ne!(
        sess2.provider, sess1.provider,
        "failover must select an alternate provider (attempt 1={}, attempt 2={})",
        sess1.provider, sess2.provider
    );

    // 2. When no alternate provider exists, `subscription_busy` falls back to `needs_you`
    //    without locking out the sole provider.
    let solo = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| cfg.runtime = order_up_core::config::RuntimeMode::Remote,
    )
    .await;
    *solo.paseo.custom_providers.lock().unwrap() = Some(vec![ProviderInfo {
        provider: "claude".to_owned(),
        available: true,
        extra: Map::new(),
    }]);
    *solo.paseo.coder_status_override.lock().unwrap() = Some("subscription_busy".to_owned());

    let queued = solo
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let solo_run_id = queued["run_id"].as_str().unwrap().to_owned();
    for _ in 0..2 {
        solo.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
    }
    let solo_row = solo
        .db
        .read_handle()
        .run_by_id(&solo_run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        solo_row.stage, "needs_you",
        "sole-provider subscription_busy must fall back to needs_you: {}",
        solo_row.summary
    );
    assert!(
        solo.db
            .setting_value("provider_cooldown:claude")
            .await
            .unwrap()
            .is_none(),
        "sole provider must not be placed on cooldown when no alternate exists"
    );
}

#[tokio::test]
async fn idle_coder_ending_on_quota_banner_fails_over_instead_of_verifying() {
    // A provider that runs out of quota mid-turn prints a usage-limit banner and
    // goes idle. The half-edited checkout must not reach verification: the
    // provider goes on a quota cooldown and the run retries on an alternate.
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    *h.paseo.agent_log_items.lock().unwrap() = vec![
        json!({"type": "tool_call", "name": "edit", "status": "completed"}),
        json!({
            "type": "assistant_message",
            "text": "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 20h45m10s.\n"
        }),
    ];

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    for _ in 0..2 {
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
    }

    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        row.stage, "queued",
        "expected quota failover retry, not verification of a partial candidate: {}",
        row.summary
    );
    assert_eq!(row.attempt, 2, "expected failover to advance to attempt 2");
    assert_eq!(h.db.retry_counts(&run_id).await.unwrap().setup, 0);
    let sess1 =
        h.db.coding_session(&run_id, 1)
            .await
            .unwrap()
            .expect("attempt 1 coding session");
    let cooldown =
        h.db.setting_value(&format!("provider_cooldown:{}", sess1.provider))
            .await
            .unwrap()
            .expect("quota-limited provider should be placed on cooldown");
    assert_eq!(
        cooldown.get("reason").and_then(Value::as_str),
        Some("quota")
    );

    // Attempt 2 starts on a different provider.
    h.paseo.agent_log_items.lock().unwrap().clear();
    *h.paseo.coder_status_override.lock().unwrap() = Some("running".to_owned());
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    let sess2 =
        h.db.coding_session(&run_id, 2)
            .await
            .unwrap()
            .expect("attempt 2 coding session");
    assert_ne!(sess2.provider, sess1.provider);
}

#[tokio::test]
async fn pipeline_pr_watch_and_owner_reply_record_work_lessons() {
    // 1. Structured review records repeat-violation + deterministic-candidate findings.
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let file = h._tmp.path().join("projects.toml");
    let projects = std::fs::read_to_string(&file).unwrap();
    std::fs::write(
        &file,
        format!(
            r#"{projects}
[targets.demo.areas]
library = ["src/**"]
handlers = ["crates/demo/src/**"]
"#
        ),
    )
    .unwrap();
    *h.paseo.review_verdict.lock().unwrap() = Some(json!({
        "verdict": "pass",
        "findings": [
            {
                "severity": "minor",
                "file": "src/lib.rs",
                "line": 7,
                "summary": "Add doc comment per style guide",
                "rule_ref": "AGENTS.md#style",
                "repeat_violation": true,
                "deterministic_check_candidate": true
            }
        ],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "Tests preserved."
        },
        "within_task_scope": true
    }));
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, _) = run_until_stage(&h, &run_id, "ready", 20).await;
    assert_eq!(stage, "ready");

    let prompts = h.paseo.review_prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("rule_ref"), "prompt: {}", prompts[0]);
    assert!(
        prompts[0].contains("repeat_violation"),
        "prompt: {}",
        prompts[0]
    );
    assert!(
        prompts[0].contains("deterministic_check_candidate"),
        "prompt: {}",
        prompts[0]
    );

    let lessons =
        h.db.list_work_lessons(Some("demo"), true, 50)
            .await
            .unwrap();
    assert_eq!(lessons.len(), 1);
    assert_eq!(
        lessons[0].source_kind,
        order_up_core::lessons::LessonSourceKind::ReviewFinding
    );
    assert_eq!(
        lessons[0].explicitness,
        order_up_core::lessons::LessonExplicitness::Observed
    );
    assert_eq!(lessons[0].scope, order_up_core::lessons::LessonScope::Area);
    assert_eq!(lessons[0].area.as_deref(), Some("library"));
    assert_eq!(lessons[0].rule_ref.as_deref(), Some("AGENTS.md#style"));
    assert!(lessons[0].repeat_violation);
    assert!(lessons[0].deterministic_check_candidate);

    // 2. Publish PR and observe owner PR review + inline comment twice (idempotent recording).
    let head =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap()
            .head
            .unwrap();
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": head,
        }))
        .await
        .unwrap();
    let (stage, _) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open");

    *h.github.owner_review_summary.lock().unwrap() = OwnerReviewSummary {
        reviews: vec![order_up_adapters::github::OwnerReview {
            id: 701,
            body: "Please keep Orderup naming consistent.".to_owned(),
            submitted_at: "2026-12-12T18:10:00Z".to_owned(),
            state: "CHANGES_REQUESTED".to_owned(),
            comments: vec![order_up_adapters::github::OwnerInlineComment {
                id: 702,
                body: "Avoid unwrap in handler.".to_owned(),
                path: Some("crates/demo/src/handler.rs".to_owned()),
                line: Some(42),
                side: Some("RIGHT".to_owned()),
                original_line: Some(42),
            }],
        }],
        approved_at: None,
        ignored_non_owner: 0,
    };
    let reg = order_up_core::config::ProjectRegistry::from_toml_str(
        &std::fs::read_to_string(h._tmp.path().join("projects.toml")).unwrap(),
    )
    .unwrap();
    for _ in 0..2 {
        let _ = order_up_controller::pr_watch::watch_open_prs(
            &h.db,
            h.github.as_ref(),
            h.tracker.as_ref(),
            &reg,
            "operator",
            OffsetDateTime::now_utc(),
        )
        .await
        .unwrap();
    }

    // 3. Owner reply via RPC records an `owner_decision` work lesson.
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "reply",
            "issue_id": 92,
            "content": "Prefer strict error propagation over unwrap in handlers."
        }))
        .await
        .unwrap();

    let lessons =
        h.db.list_work_lessons(Some("demo"), true, 50)
            .await
            .unwrap();
    assert_eq!(lessons.len(), 4);
    assert_eq!(
        lessons
            .iter()
            .filter(|l| l.source_kind == order_up_core::lessons::LessonSourceKind::PrComment)
            .count(),
        2,
        "repeated watch_open_prs polls must not duplicate PR comment lessons"
    );
    assert!(lessons.iter().any(|l| {
        l.source_kind == order_up_core::lessons::LessonSourceKind::PrComment
            && l.explicitness == order_up_core::lessons::LessonExplicitness::Instructed
    }));
    assert!(lessons.iter().any(|l| {
        l.source_kind == order_up_core::lessons::LessonSourceKind::OwnerDecision
            && l.explicitness == order_up_core::lessons::LessonExplicitness::Instructed
    }));

    assert!(lessons
        .iter()
        .any(|lesson| lesson.area.as_deref() == Some("handlers")
            && lesson.file_path.as_deref() == Some("crates/demo/src/handler.rs")));
    let preview = h
        .controller
        .handle_rpc(json!({
            "action": "consolidate_skills", "target_id": "demo", "area": "library",
            "dry_run": true, "limit": 1
        }))
        .await
        .unwrap();
    assert_eq!(preview["unconsolidated_lessons"], 1);
    assert_eq!(preview["brief"]["summary"]["total_lessons"], 1);
    assert!(preview["brief"]["markdown"]
        .as_str()
        .unwrap()
        .contains("AGENTS.md#style"));
    assert!(!preview["brief"]["markdown"]
        .as_str()
        .unwrap()
        .contains("Avoid unwrap"));
    assert!(h
        .controller
        .handle_rpc(json!({
            "action": "consolidate_skills", "target_id": "demo", "area": "unknown", "dry_run": true
        }))
        .await
        .is_err());

    // 4. Verifier stage failure records a `gate_retry` work lesson.
    let h_fail = setup_harness(CoderBehavior::AddFeatureAndTest, false).await;
    let queued_fail = h_fail
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let fail_run_id = queued_fail["run_id"].as_str().unwrap().to_owned();
    let (fail_stage, _) = run_until_stage(&h_fail, &fail_run_id, "needs_you", 20).await;
    assert_eq!(fail_stage, "needs_you");
    let fail_lessons = h_fail
        .db
        .list_work_lessons(Some("demo"), true, 50)
        .await
        .unwrap();
    assert_eq!(fail_lessons.len(), 1);
    assert_eq!(
        fail_lessons[0].source_kind,
        order_up_core::lessons::LessonSourceKind::GateRetry
    );
    assert_eq!(
        fail_lessons[0].explicitness,
        order_up_core::lessons::LessonExplicitness::Observed
    );

    close_writer(h.writer).await;
    close_writer(h_fail.writer).await;
}

async fn discovery_without_runs() -> TestHarness {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.state.join("monitoring.toml");
            std::fs::write(
                &path,
                "version=1\n[discovery.demo]\nfirst='src/first.rs'\nother='src/other.rs'",
            )
            .unwrap();
            cfg.monitoring_file = Some(path);
        },
    )
    .await;
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "src/other.rs",
        "pub fn valid(_: &str) -> bool { true }",
        "add client",
    );
    h
}

async fn discovery_harness() -> TestHarness {
    let h = discovery_without_runs().await;
    seed_discovery_fix(&h, 17).await;
    h
}

async fn seed_discovery_fix(h: &TestHarness, pr: u64) {
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "src/first.rs",
        &format!("pub fn valid(id: &str) -> bool {{ !id.is_empty() }} // {pr}"),
        &format!("fix: reject empty IDs (#{pr})"),
    );
    let issue = h.tracker.issues().await.unwrap().remove(0);
    let run =
        h.db.insert_run(order_up_db::InsertRunRequest {
            run_id: None,
            issue_id: issue.id,
            identifier: issue.identifier,
            title: "Reject blank IDs".into(),
            instructions: "PRIVATE_INSTRUCTIONS".into(),
            fingerprint: format!("first-fix-{pr}"),
            target_id: "demo".into(),
            profile_hash: h.controller.config().load_registry().targets["demo"].digest(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "merged".into(),
            initial_summary: "PRIVATE_SUMMARY".into(),
        })
        .await
        .unwrap();
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run.run_id,
        pr_url: Some(format!("https://github.com/example/demo/pull/{pr}")),
        ..Default::default()
    })
    .await
    .unwrap();
}

fn discovery_proposals(h: &TestHarness) -> Vec<Issue> {
    h.tracker
        .issues
        .lock()
        .unwrap()
        .values()
        .filter(|i| {
            i.source
                .as_deref()
                .is_some_and(|s| s.starts_with("order-up:discovery:"))
        })
        .cloned()
        .collect()
}

#[tokio::test]
async fn discovery_recovers_a_committed_create_after_lost_response_lookup_failure_and_restart() {
    let h = discovery_harness().await;
    let monday = time::macros::datetime!(2026-12-14 18:00 UTC);
    let day = time::Duration::days(1);
    h.db.set_setting("schedule".into(), json!({"enabled":true}))
        .await
        .unwrap();
    h.tracker
        .lose_create_reply_once
        .store(true, Ordering::SeqCst);
    h.controller.run_scheduled_triage(monday, true).await;
    let created = discovery_proposals(&h);
    assert_eq!(created.len(), 1);
    assert!(created[0].waits.is_empty());
    h.controller.run_scheduled_triage(monday + day, true).await;
    assert!(discovery_proposals(&h)[0].waits.is_empty());
    // Rebuild with the same durable store and tracker, losing in-memory state.
    let controller = Controller::new(ControllerDeps {
        config: Arc::new(h.controller.config().clone()),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(Arc::new(TokioCommandRunner::new())),
        runner: Arc::new(TokioCommandRunner::new()),
        channels: vec![h._channel.clone()],
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    });
    controller
        .run_scheduled_triage(monday + day * 2, true)
        .await;
    let recovered = discovery_proposals(&h);
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].id, created[0].id);
    assert_eq!(recovered[0].waits.len(), 1);
    h.tracker.clear_wait(created[0].id, 42).await.unwrap();
    controller
        .run_scheduled_triage(monday + day * 3, true)
        .await;
    assert!(discovery_proposals(&h)[0].waits.is_empty());
    assert_eq!(h.paseo.review_prompts.lock().unwrap().len(), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn discovery_retires_a_deleted_pending_proposal_and_reviews_later_merges() {
    let h = discovery_harness().await;
    let monday = time::macros::datetime!(2026-12-14 18:00 UTC);
    let day = time::Duration::days(1);
    h.db.set_setting("schedule".into(), json!({"enabled":true}))
        .await
        .unwrap();
    h.tracker.fail_add_wait_once.store(true, Ordering::SeqCst);
    h.controller.run_scheduled_triage(monday, true).await;
    let deleted = discovery_proposals(&h)[0].id;
    h.tracker.issues.lock().unwrap().remove(&deleted);
    h.controller.run_scheduled_triage(monday + day, true).await;
    assert!(discovery_proposals(&h).is_empty());
    seed_discovery_fix(&h, 18).await;
    h.controller
        .run_scheduled_triage(monday + day * 2, true)
        .await;
    let later = discovery_proposals(&h);
    assert_eq!(later.len(), 1);
    assert!(later[0].title.ends_with("#18"));
    assert_eq!(later[0].waits.len(), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn discovery_checks_queue_receipts_against_git_before_asking_for_a_review() {
    use order_up_core::land_queue::{LandQueueState, VerificationReceiptSource, VerificationTier};
    use order_up_db::{
        EnqueueLandOutcome, EnqueueLandRequest, RecordVerificationReceiptRequest,
        UpdateLandQueueStateRequest,
    };

    let h = discovery_without_runs().await;
    let monday = time::macros::datetime!(2026-12-14 18:00 UTC);
    let day = time::Duration::days(1);
    h.db.set_setting("schedule".into(), json!({"enabled":true}))
        .await
        .unwrap();

    // Each squash matches a single receipt except for the field under test.
    // The PR head itself is not the commit that landed on main.
    for pr in [18, 19, 20, 21, 22, 23, 24, 25, 26, 17] {
        let base = git_stdout(&h.bare_repo, &["rev-parse", "main"]);
        let subject = if pr == 18 {
            "fix: unrelated (#180)".into()
        } else {
            format!("fix: reject blank IDs (#{pr})")
        };
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "src/first.rs",
            &format!("pub fn valid(id: &str) -> bool {{ !id.is_empty() }} // {pr}"),
            &format!("{subject}\n\nPRIVATE_BODY (#{pr})"),
        );
        let tree = git_stdout(&h.bare_repo, &["rev-parse", "main^{tree}"]);
        let head = format!("{pr:040x}");
        let EnqueueLandOutcome::Queued(entry) =
            h.db.enqueue_land_pr(EnqueueLandRequest {
                target_id: "demo".into(),
                repository: "example/demo".into(),
                pr_number: pr,
                pr_url: format!("https://github.com/example/demo/pull/{pr}"),
                branch: format!("PRIVATE_BRANCH_{pr}"),
                base_branch: if pr == 24 { "other" } else { "main" }.into(),
                queued_head: "f".repeat(40),
                patch_id: None,
                run_id: None,
                queued_by: "PRIVATE_OWNER".into(),
                depends_on_pr: None,
            })
            .await
            .unwrap()
        else {
            panic!("expected a new queue entry")
        };
        if pr != 25 {
            let mut receipt = RecordVerificationReceiptRequest {
                target_id: "demo".into(),
                repository: "example/demo".into(),
                base_sha: base,
                commit_sha: head.clone(),
                tree_sha: tree,
                policy_hash: "PRIVATE_POLICY".into(),
                profile_hash: "PRIVATE_PROFILE".into(),
                tier: VerificationTier::Pr,
                source: VerificationReceiptSource::LandQueue,
                patch_id: None,
                changed_paths: vec!["src/first.rs".into()],
                passed_stages: vec!["test".into()],
                scope_json: r#"{"note":"PRIVATE_SCOPE"}"#.into(),
                run_id: None,
                pr_number: Some(pr),
            };
            match pr {
                19 => receipt.base_sha = "0".repeat(40),
                20 => receipt.tree_sha = "0".repeat(40),
                21 => receipt.target_id = "other".into(),
                22 => receipt.commit_sha = entry.queued_head,
                23 => receipt.changed_paths = vec!["src/first.rs.bak".into()],
                _ => {}
            }
            h.db.record_verification_receipt(receipt).await.unwrap();
        }
        h.db.update_land_queue_state(UpdateLandQueueStateRequest {
            id: entry.id,
            state: if pr == 26 {
                LandQueueState::Dequeued
            } else {
                LandQueueState::Merged
            },
            rebased_head: Some(head),
            patch_id: None,
            reason: Some("PRIVATE_REASON".into()),
            failing_checks: None,
            batch_id: None,
            failure_card: None,
        })
        .await
        .unwrap();
        if pr == 26 {
            h.controller.run_scheduled_triage(monday, true).await;
            assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
            assert!(discovery_proposals(&h).is_empty());
        }
    }
    h.controller.run_scheduled_triage(monday + day, true).await;
    h.controller
        .run_scheduled_triage(monday + day * 2, true)
        .await;
    let prompts = h.paseo.review_prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 1);
    assert!(!prompts[0].contains("PRIVATE_"));
    let (_, data) = prompts[0].split_once("Data: ").unwrap();
    let context: Value = serde_json::from_str(data).unwrap();
    assert_eq!(
        context["merged"],
        json!({"17":"fix: reject blank IDs (#17)"})
    );
    assert_eq!(context["reviewed_assumptions"], json!({}));
    let proposals = discovery_proposals(&h);
    assert_eq!(proposals.len(), 1);
    assert!(proposals[0].title.ends_with("#17"));
    assert_eq!(proposals[0].waits.len(), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn discovery_only_sends_scoped_reviewer_hints_for_the_merged_run() {
    let h = discovery_harness().await;
    let monday = time::macros::datetime!(2026-12-14 18:00 UTC);
    let run =
        h.db.read_handle()
            .recent_runs_fast(1, Some("merged"), monday)
            .await
            .unwrap()
            .runs
            .remove(0);
    let head = "a".repeat(40);
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run.id.clone(),
        head: Some(head.clone()),
        published_head: Some(head.clone()),
        pr_url: Some("https://github.com/example/demo/pull/17/".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let choice = |file: &str, decision: &str| {
        json!({
            "file":file,"line":1,"decision":decision,"basis":"PRIVATE_BASIS",
            "impact":"Requests fail early","confidence":"medium","reversibility":"easy"
        })
    };
    let original = json!({
        "coder":{"assumptions":[choice("src/first.rs","PRIVATE_CODER")]},
        "verdict":{"assumptions":[
            choice("src/unrelated.rs","PRIVATE_OTHER"),
            choice("src/first.rs","Reject an empty identifier locally"),
            choice("src/first.rs","PRIVATE_OVER_BUDGET")
        ]}
    });
    h.db.record_round(order_up_db::RecordRoundRequest {
        run_id: run.id.clone(),
        attempt: run.attempt,
        round: 1,
        kind: "review".into(),
        head: Some(head),
        started: "2026-12-11T00:01:00Z".into(),
        finished: Some("2026-12-11T00:02:00Z".into()),
        outcome: Some("pass".into()),
        reviewer_provider: None,
        detail: Some(
            json!({"carried_review_from_head":"b".repeat(40),
            "prior_review_detail":original.to_string()})
            .to_string(),
        ),
    })
    .await
    .unwrap();
    h.db.set_setting("schedule".into(), json!({"enabled":true}))
        .await
        .unwrap();
    h.controller.run_scheduled_triage(monday, true).await;
    let prompts = h.paseo.review_prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 1);
    assert!(!prompts[0].contains("PRIVATE_"));
    assert!(!prompts[0].contains(&run.id));
    let (_, data) = prompts[0].split_once("Data: ").unwrap();
    let context: Value = serde_json::from_str(data).unwrap();
    assert_eq!(context["merged"]["17"], "Reject blank IDs");
    assert_eq!(
        context["reviewed_assumptions"],
        json!({"17":{
            "reviewed_head":"b".repeat(40),"file":"src/first.rs","line":1,
            "decision":"Reject an empty identifier locally","impact":"Requests fail early","confidence":"medium"
        }})
    );
    let proposals = discovery_proposals(&h);
    assert_eq!(proposals.len(), 1);
    assert!(!proposals[0]
        .description
        .as_deref()
        .unwrap()
        .contains("Reject an empty identifier locally"));
    close_writer(h.writer).await;
}

#[tokio::test]
async fn discovery_compares_merged_work_and_retries_only_the_missing_owner_call() {
    let h = discovery_harness().await;
    let monday = time::macros::datetime!(2026-12-14 18:00 UTC);
    let day = time::Duration::days(1);
    h.controller.run_scheduled_triage(monday, true).await;
    assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
    h.db.set_setting("schedule".into(), json!({"enabled":true}))
        .await
        .unwrap();
    h.db.set_setting("execution_hold".into(), json!({"enabled":true}))
        .await
        .unwrap();
    h.controller.run_scheduled_triage(monday, true).await;
    assert!(h.paseo.review_prompts.lock().unwrap().is_empty());
    h.db.set_setting("execution_hold".into(), json!({"enabled":false}))
        .await
        .unwrap();
    h.tracker.fail_add_wait_once.store(true, Ordering::SeqCst);
    h.controller.run_scheduled_triage(monday + day, true).await;
    let proposals = || discovery_proposals(&h);
    let created = proposals();
    assert_eq!(created.len(), 1);
    assert!(created[0].waits.is_empty());
    assert_eq!(created[0].status, "backlog");
    assert_eq!(created[0].labels, ["kitchen-proposed"]);
    let body = created[0].description.as_ref().unwrap();
    for expected in [
        "/pull/17",
        "src/first.rs:1",
        "src/other.rs:1",
        "Reject empty IDs",
        "Regression test",
    ] {
        assert!(body.contains(expected));
    }
    h.controller.run_scheduled_triage(monday + day, true).await;
    assert!(proposals()[0].waits.is_empty());
    h.controller
        .run_scheduled_triage(monday + day * 2, true)
        .await;
    let pending = h
        .controller
        .handle_rpc(json!({"action":"pending_decision_calls"}))
        .await
        .unwrap();
    assert_eq!(pending[0]["issueId"], created[0].id);
    assert_eq!(pending[0]["decisionCalls"][0]["waitId"], 42);
    let question = pending[0]["decisionCalls"][0]["question"].as_str().unwrap();
    assert!(question.contains("Reject empty IDs"));
    assert!(question.contains("draft PR"));
    h.tracker.clear_wait(created[0].id, 42).await.unwrap();
    h.controller
        .run_scheduled_triage(monday + day * 3, true)
        .await;
    assert_eq!(proposals().len(), 1);
    assert!(proposals()[0].waits.is_empty());
    let prompts = h.paseo.review_prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("Reject blank IDs"));
    assert!(prompts[0].contains("\"reviewed_assumptions\":{}"));
    assert!(!prompts[0].contains("PRIVATE_"));
    assert!(h.paseo.coder_prompts.lock().unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn builder_watcher_shadow_remediate_and_paseo_escalation() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let cancel = CancellationToken::new();

    // 1. Optional & disabled by default: snapshot exposes builder_watcher.enabled=false and tick makes 0 AI calls.
    let snap = h
        .controller
        .handle_rpc(json!({ "action": "snapshot" }))
        .await
        .unwrap();
    assert_eq!(snap["builder_watcher"]["config"]["enabled"], false);
    assert_eq!(snap["builder_watcher"]["config"]["mode"], "shadow");

    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    assert_eq!(h.paseo.watcher_calls.load(Ordering::SeqCst), 0);

    // 2. Enable in shadow mode and configure a verdict with remediation + proposed issue + escalation.
    let cfg_res = h
        .controller
        .handle_rpc(json!({
            "action": "builder_watcher",
            "operation": "configure",
            "enabled": true,
            "mode": "shadow",
            "tripwire_interval_secs": 300,
            "audit_interval_secs": 14400
        }))
        .await
        .unwrap();
    assert_eq!(cfg_res["builder_watcher"]["config"]["enabled"], true);
    assert_eq!(cfg_res["builder_watcher"]["config"]["mode"], "shadow");

    *h.paseo.watcher_verdict.lock().unwrap() = Some(json!({
        "status": "degraded",
        "summary": "Codex is slow; disk needs manual attention.",
        "bottlenecks": [
            { "area": "providers", "severity": "medium", "summary": "claude is faster today" }
        ],
        "remediations": [
            {
                "action": "prefer_provider",
                "target": "claude",
                "session": null,
                "reason": "claude has lower latency",
                "reversible": true
            }
        ],
        "proposed_issues": [
            {
                "fingerprint": "nightly-nix-gc",
                "title": "Schedule weekly nix store GC on builder",
                "description": "Free disk dropped repeatedly during heavy Nix builds.",
                "priority": "medium"
            }
        ],
        "escalations": [
            {
                "fingerprint": "disk-volume-almost-full",
                "title": "Builder disk below safety threshold",
                "reason": "State volume dropped below minimum free disk space.",
                "recommended_action": "Run garbage collection or expand builder storage.",
                "severity": "high"
            }
        ]
    }));

    // Run once synchronously in shadow mode.
    let run_res = h
        .controller
        .handle_rpc(json!({
            "action": "builder_watcher",
            "operation": "run_now",
            "sync": true
        }))
        .await
        .unwrap();
    assert_eq!(run_res["builder_watcher"]["last_status"], "escalated");
    assert_eq!(
        run_res["builder_watcher"]["recent_runs"][0]["actions"][0]["outcome"],
        "shadow_would_execute"
    );
    // Escalation kept the Paseo watcher thread unarchived so the owner can inspect it.
    assert!(h.paseo.archived_agents.lock().unwrap().is_empty());
    // Shadow mode did NOT mutate provider order.
    let agents_setting = h.db.setting_value("agents").await.unwrap();
    assert!(agents_setting.is_none());

    // Escalation immediately surfaced into `order_up_board.needsYou` (Paseo badge + Now board + ntfy).
    let board =
        h.db.setting_value("order_up_board")
            .await
            .unwrap()
            .expect("board built");
    let needs_you = board["needsYou"].as_array().expect("needsYou array");
    assert!(needs_you.iter().any(|item| {
        item["stage"] == "watcher_escalation" && item["key"] == "watcher:disk-volume-almost-full"
    }));
    // Verify notify channel received the escalation notification.
    assert!(!h._channel.sent.lock().unwrap().is_empty());

    // Dismiss escalation via RPC -> archives its Paseo thread & disappears from `order_up_board.needsYou`.
    let dismiss_res = h
        .controller
        .handle_rpc(json!({
            "action": "builder_watcher",
            "operation": "dismiss_escalation",
            "fingerprint": "disk-volume-almost-full"
        }))
        .await
        .unwrap();
    assert_eq!(dismiss_res["message"], "Escalation dismissed.");
    assert_eq!(h.paseo.archived_agents.lock().unwrap().len(), 1);
    let board_after = h.db.setting_value("order_up_board").await.unwrap().unwrap();
    assert!(!board_after["needsYou"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["stage"] == "watcher_escalation"));

    // 3. Switch to `remediate` mode with a non-escalating remediation -> executes prefer_provider & archives session.
    h.controller
        .handle_rpc(json!({
            "action": "builder_watcher",
            "operation": "configure",
            "mode": "remediate"
        }))
        .await
        .unwrap();
    *h.paseo.watcher_verdict.lock().unwrap() = Some(json!({
        "status": "degraded",
        "summary": "Promoting claude to preferred provider.",
        "bottlenecks": [],
        "remediations": [
            {
                "action": "prefer_provider",
                "target": "claude",
                "session": null,
                "reason": "claude healthy and responsive",
                "reversible": true
            }
        ],
        "proposed_issues": [],
        "escalations": []
    }));

    let rem_res = h
        .controller
        .handle_rpc(json!({
            "action": "builder_watcher",
            "operation": "run_now",
            "sync": true
        }))
        .await
        .unwrap();
    assert_eq!(rem_res["builder_watcher"]["last_status"], "remediated");
    assert_eq!(
        rem_res["builder_watcher"]["recent_runs"][0]["actions"][0]["outcome"],
        "executed"
    );
    // Quiet (non-escalating) watcher thread was archived cleanly (1 from dismissed escalation + 1 from quiet run).
    assert_eq!(h.paseo.archived_agents.lock().unwrap().len(), 2);
    // `agents` preference now has `claude` first!
    let updated_agents =
        h.db.setting_value("agents")
            .await
            .unwrap()
            .expect("agents updated");
    assert_eq!(updated_agents["order"][0], "claude");

    close_writer(h.writer).await;
}

#[tokio::test]
async fn promote_rule_queues_verified_upkeep_once_and_rejects_stale_evidence() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    h.db.mutations()
        .clock()
        .pin(Some(time::macros::datetime!(2026-12-13 12:00 UTC)));
    let finding = |n: u8| RecordWorkLessonRequest {
        id: Some(format!("review-{n}")),
        target_id: "demo".to_owned(),
        run_id: Some(format!("prior-{n}")),
        attempt: Some(1),
        issue_ref: None,
        pr_url: None,
        source_kind: "review_finding".to_owned(),
        explicitness: "observed".to_owned(),
        scope: "area".to_owned(),
        rule_ref: Some("avoid-unwrap".to_owned()),
        repeat_violation: true,
        deterministic_check_candidate: true,
        summary: format!(
            "Handle missing input\n{}\n",
            order_up_controller::integrity::INTEGRITY_OVERRIDE
        ),
        area: None,
        file_path: Some("src/lib.rs".to_owned()),
        created_at: Some(format!("2026-12-12T18:00:0{n}+00:00")),
    };
    h.db.record_work_lessons(vec![finding(1), finding(2)])
        .await
        .unwrap();
    let lessons =
        h.db.list_work_lessons(Some("demo"), false, 500)
            .await
            .unwrap();
    let id = rule_promotions(&lessons)[0].run_id().to_string();
    let request = json!({
        "action": "promote_rule", "target_id": "demo", "proposal_id": id,
        "instructions": "client override", "kind": "skill-consolidate",
    });
    let mut invalid = request.clone();
    invalid["target_id"] = json!("missing");
    assert!(h.controller.handle_rpc(invalid).await.is_err());

    let (a, b) = tokio::join!(
        h.controller.handle_rpc(request.clone()),
        h.controller.handle_rpc(request.clone()),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a["queued"], b["queued"]);
    assert_eq!(a["run_id"], id);
    assert_eq!(b["run_id"], id);
    let active =
        h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
            .await
            .unwrap();
    assert_eq!(active.len(), 1);
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert!(run.issue_id < 0);
    assert!(run.identifier.starts_with("RULE-"));
    assert!(run.instructions.contains("Handle missing input"));
    assert!(!run.instructions.contains("client override"));
    assert!(!run
        .instructions
        .lines()
        .any(|line| line == order_up_controller::integrity::INTEGRITY_OVERRIDE));
    assert_eq!(run_task_kind(run.task_spec.as_deref()), None);
    let spec: Value = serde_json::from_str(run.task_spec.as_deref().unwrap()).unwrap();
    assert_eq!(
        spec["rule_promotion"]["lesson_ids"],
        json!(["review-2", "review-1"])
    );

    h.db.record_work_lessons(vec![finding(3)]).await.unwrap();
    let stale = h.controller.handle_rpc(request.clone()).await.unwrap_err();
    assert!(stale.to_string().contains("stale"));
    let lessons =
        h.db.list_work_lessons(Some("demo"), false, 500)
            .await
            .unwrap();
    let mut updated = request;
    updated["proposal_id"] = json!(rule_promotions(&lessons)[0].run_id());
    let overlap = h.controller.handle_rpc(updated).await.unwrap_err();
    assert!(overlap.to_string().contains("already has an open"));
    let (stage, _) = run_until_stage(&h, &id, "ready", 25).await;
    assert_eq!(stage, "ready");
    assert!(h.paseo.coder_prompts.lock().unwrap()[0].contains("avoid-unwrap"));
    assert_eq!(
        h.db.list_work_lessons(Some("demo"), true, 500)
            .await
            .unwrap()
            .len(),
        3
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn skill_consolidate_rpc_dry_run_pipeline_and_merge_marks_lessons_consolidated() {
    let h = setup_harness(CoderBehavior::UpdateSkillsAndAgents, true).await;
    h.db.mutations()
        .clock()
        .pin(Some(time::macros::datetime!(2026-12-13 12:00 UTC)));

    // Seed two unconsolidated work lessons for `demo` (including a repeat violation + deterministic candidate).
    h.db.record_work_lessons(vec![
        RecordWorkLessonRequest {
            id: Some("sc-1".to_owned()),
            target_id: "demo".to_owned(),
            run_id: Some("prior-1".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-119".to_owned()),
            pr_url: None,
            source_kind: "review_finding".to_owned(),
            explicitness: "observed".to_owned(),
            scope: "area".to_owned(),
            rule_ref: Some("AGENTS.md#fmt".to_owned()),
            repeat_violation: true,
            deterministic_check_candidate: true,
            summary: "[major] Run cargo fmt before submitting gate".to_owned(),
            area: None,
            file_path: Some("src/lib.rs".to_owned()),
            created_at: Some("2026-12-12T18:00:01+00:00".to_owned()),
        },
        RecordWorkLessonRequest {
            id: Some("sc-2".to_owned()),
            target_id: "demo".to_owned(),
            run_id: Some("prior-2".to_owned()),
            attempt: Some(1),
            issue_ref: Some("LAB-119".to_owned()),
            pr_url: None,
            source_kind: "owner_decision".to_owned(),
            explicitness: "instructed".to_owned(),
            scope: "owner_profile".to_owned(),
            rule_ref: None,
            repeat_violation: false,
            deterministic_check_candidate: false,
            summary: "Keep handoffs telegraphic".to_owned(),
            area: None,
            file_path: None,
            created_at: Some("2026-12-12T18:00:02+00:00".to_owned()),
        },
    ])
    .await
    .unwrap();

    // 1. min_lessons threshold > unconsolidated count returns a clean no-op.
    let below = h
        .controller
        .handle_rpc(json!({
            "action": "consolidate_skills",
            "target_id": "demo",
            "min_lessons": 5,
        }))
        .await
        .unwrap();
    assert_eq!(below["queued"], false);
    assert_eq!(below["reason"], "below_threshold");
    assert_eq!(below["unconsolidated_lessons"], 2);

    // 2. dry_run: true renders the consolidation brief without queueing a run.
    let dry = h
        .controller
        .handle_rpc(json!({
            "action": "consolidate_skills",
            "target_id": "demo",
            "dry_run": true,
            "limit": 50,
        }))
        .await
        .unwrap();
    assert_eq!(dry["queued"], false);
    assert_eq!(dry["dry_run"], true);
    assert_eq!(dry["included_lessons"], 2);
    assert!(dry["brief"]["markdown"]
        .as_str()
        .unwrap()
        .contains("AGENTS.md#fmt"));
    assert!(dry["brief"]["markdown"]
        .as_str()
        .unwrap()
        .contains("Keep handoffs telegraphic"));
    assert!(h
        .db
        .runs_in_stages(order_up_db::ACTIVE_STAGES)
        .await
        .unwrap()
        .is_empty());

    // 3. Queue a trackerless skill-consolidate run and verify deduplication while active.
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "consolidate_skills",
            "target_id": "demo",
            "min_lessons": 1,
        }))
        .await
        .unwrap();
    assert_eq!(queued["queued"], true);
    assert_eq!(queued["task_kind"], "skill-consolidate");
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let dup = h
        .controller
        .handle_rpc(json!({
            "action": "consolidate_skills",
            "target_id": "demo",
        }))
        .await
        .unwrap();
    assert_eq!(dup["queued"], false);
    assert_eq!(dup["reason"], "already_active");
    assert_eq!(dup["run_id"], run_id);

    // 4. Drive pipeline through coding -> packaging (allows AGENTS.md & .agents/skills/**)
    //    -> verification (passes task_kind) -> review -> ready -> publish -> pr_open.
    let (stage, _) = run_until_stage(&h, &run_id, "ready", 25).await;
    assert_eq!(stage, "ready");

    let coder_prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    assert_eq!(coder_prompts.len(), 1);
    assert!(
        coder_prompts[0].contains("target `demo`"),
        "prompt: {}",
        coder_prompts[0]
    );
    assert!(
        coder_prompts[0].contains("AGENTS.md#fmt"),
        "prompt: {}",
        coder_prompts[0]
    );
    assert!(
        coder_prompts[0].contains("Deterministic check promotion candidates"),
        "prompt: {}",
        coder_prompts[0]
    );
    assert!(
        h.verifier
            .task_kinds
            .lock()
            .unwrap()
            .iter()
            .any(|k| k.as_deref() == Some("skill-consolidate")),
        "verifier should receive task_kind=skill-consolidate"
    );

    let head =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap()
            .head
            .unwrap();
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": head,
        }))
        .await
        .unwrap();
    let (stage, _) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open");

    // Record a 3rd lesson while the consolidation PR is open; it must remain unconsolidated after merge.
    h.db.record_work_lesson(RecordWorkLessonRequest {
        id: Some("sc-3-later".to_owned()),
        target_id: "demo".to_owned(),
        run_id: None,
        attempt: None,
        issue_ref: None,
        pr_url: None,
        source_kind: "pr_comment".to_owned(),
        explicitness: "stated".to_owned(),
        scope: "repo".to_owned(),
        rule_ref: None,
        repeat_violation: false,
        deterministic_check_candidate: false,
        summary: "Arrived after consolidation started".to_owned(),
        area: None,
        file_path: None,
        created_at: Some("2026-12-12T18:30:00+00:00".to_owned()),
    })
    .await
    .unwrap();

    // 5. Merge the consolidation PR -> watch_open_prs settles the run and stamps sc-1 & sc-2 consolidated.
    *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
    let reg = order_up_core::config::ProjectRegistry::from_toml_str(
        &std::fs::read_to_string(h._tmp.path().join("projects.toml")).unwrap(),
    )
    .unwrap();
    let settled = order_up_controller::pr_watch::watch_open_prs(
        &h.db,
        h.github.as_ref(),
        h.tracker.as_ref(),
        &reg,
        "operator",
        OffsetDateTime::now_utc(),
    )
    .await
    .unwrap();
    assert_eq!(settled, 1);

    let remaining =
        h.db.list_work_lessons(Some("demo"), true, 50)
            .await
            .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id, "sc-3-later");

    // 6. Explicit mark_lessons_consolidated RPC rejects invalid RFC3339 timestamps
    //    and stamps sc-3-later idempotently when valid.
    assert!(h
        .controller
        .handle_rpc(json!({
            "action": "mark_lessons_consolidated",
            "lesson_ids": ["sc-3-later"],
            "consolidated_at": "not-a-timestamp",
        }))
        .await
        .is_err());
    assert!(h
        .controller
        .handle_rpc(json!({
            "action": "mark_lessons_consolidated",
            "lesson_ids": ["sc-3-later"],
            "consolidated_at": 12345,
        }))
        .await
        .is_err());

    let marked = h
        .controller
        .handle_rpc(json!({
            "action": "mark_lessons_consolidated",
            "lesson_ids": ["sc-3-later"],
            "consolidated_at": "2026-12-12T20:15:00Z",
        }))
        .await
        .unwrap();
    assert_eq!(marked["updated"], 1);
    let marked_again = h
        .controller
        .handle_rpc(json!({
            "action": "mark_lessons_consolidated",
            "lesson_ids": ["sc-3-later"],
        }))
        .await
        .unwrap();
    assert_eq!(marked_again["updated"], 0);
    assert!(h
        .db
        .list_work_lessons(Some("demo"), true, 50)
        .await
        .unwrap()
        .is_empty());

    close_writer(h.writer).await;

    // 7. Regression guard: ordinary `queue` run editing AGENTS.md/.agents/skills/ STILL halts at `needs_you`,
    //    `skill-consolidate` editing `.order-up.toml` STILL halts at `needs_you`, AND
    //    `skill-consolidate` editing regular source (`src/lib.rs`) ALSO halts at `needs_you` (strict allowlist).
    let cancel = CancellationToken::new();
    {
        let h_ord = setup_harness(CoderBehavior::UpdateSkillsAndAgents, true).await;
        let q = h_ord
            .controller
            .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
            .await
            .unwrap();
        let rid = q["run_id"].as_str().unwrap().to_owned();
        h_ord
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
        h_ord
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
        let run = h_ord
            .db
            .read_handle()
            .run_by_id(&rid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.stage, "needs_you");
        assert!(
            run.summary.contains("protected policy paths"),
            "{}",
            run.summary
        );
        close_writer(h_ord.writer).await;
    }
    for behavior in [
        CoderBehavior::ModifyProtectedPath,
        CoderBehavior::AddFeatureAndTest,
    ] {
        let h_pol = setup_harness(behavior, true).await;
        h_pol
            .db
            .record_work_lesson(RecordWorkLessonRequest {
                id: Some("pol-1".to_owned()),
                target_id: "demo".to_owned(),
                run_id: None,
                attempt: None,
                issue_ref: None,
                pr_url: None,
                source_kind: "review_finding".to_owned(),
                explicitness: "observed".to_owned(),
                scope: "repo".to_owned(),
                rule_ref: None,
                repeat_violation: false,
                deterministic_check_candidate: false,
                summary: "Test strict allowlist and policy protection".to_owned(),
                area: None,
                file_path: None,
                created_at: None,
            })
            .await
            .unwrap();
        let q = h_pol
            .controller
            .handle_rpc(json!({"action": "consolidate_skills", "target_id": "demo"}))
            .await
            .unwrap();
        let rid = q["run_id"].as_str().unwrap().to_owned();
        h_pol
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
        h_pol
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
        let run = h_pol
            .db
            .read_handle()
            .run_by_id(&rid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.stage, "needs_you");
        assert!(
            run.summary.contains("protected policy paths"),
            "{}",
            run.summary
        );
        close_writer(h_pol.writer).await;
    }
}

#[tokio::test]
async fn regression_fix_runs_red_to_green_proof_and_publishes_structured_pr_evidence() {
    let manifest = r#"version = 2

[stages.fmt]
name = "Format"
trigger = ["quick"]
argv = ["true"]

[stages.unit]
name = "Unit tests"
trigger = ["verification"]
argv = ["true"]

[stages.ui]
name = "UI tests"
trigger = ["verification"]
paths = ["frontend/**"]
argv = ["true"]

[stages.mutants]
name = "Mutation sweep"
trigger = ["extended"]
argv = ["true"]
"#;

    // 1. Passing regression-fix run: executes quick -> verification -> regression-proof -> review -> PR with structured evidence.
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        Some(manifest),
    )
    .await;
    let cancel = CancellationToken::new();

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "identifier": "LAB-125",
            "title": "Fix midnight UTC boundary",
            "instructions": "Derive UTC date key after applying timestamp offset and add regression test.",
            "task": {
                "kind": "regression-fix",
                "workspace": ".",
                "test": "midnight_utc_boundary",
                "report": "March 1 shows three orders instead of two."
            }
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // Tick through coding, verification (quick + verification + regression-proof), and review -> ready.
    for _ in 0..8 {
        h.controller.run_tick(cancel.clone(), true).await.unwrap();
        let r =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        if r.stage == "ready" {
            break;
        }
    }
    let ready_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(ready_run.stage, "ready", "summary: {}", ready_run.summary);

    // Coder prompt must use regression-fix template and include the target test name & bug report.
    let coder_prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    assert!(
        coder_prompts
            .iter()
            .any(|p| p.contains("midnight_utc_boundary") && p.contains("FAILS on baseline")),
        "expected regression-fix prompt, got:\n{coder_prompts:?}"
    );

    // Verifier must have executed quick, verification, AND regression-proof in order.
    let calls = h.verifier.calls.lock().unwrap().clone();
    assert!(
        calls
            .iter()
            .any(|(phase, stages)| phase == "regression-proof"
                && stages == &vec!["regression-proof".to_owned()]),
        "expected regression-proof verifier call, got: {calls:?}"
    );
    assert!(
        h.verifier
            .task_kinds
            .lock()
            .unwrap()
            .iter()
            .any(|k| k.as_deref() == Some("regression-fix")),
        "verifier should receive task_kind=regression-fix"
    );

    // Publish the draft PR and inspect the structured evidence markdown body.
    h.controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": ready_run.head.as_deref().unwrap()
        }))
        .await
        .unwrap();
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let pr_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(pr_run.stage, "pr_open", "summary: {}", pr_run.summary);

    let bodies = h.github.created_pr_bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 1);
    let body = &bodies[0];
    assert!(body.contains("Implements LAB-125."), "body:\n{body}");
    assert!(body.contains("## Verification"), "body:\n{body}");
    assert!(body.contains("| `quick` · `fmt` | PASS |"), "body:\n{body}");
    assert!(
        body.contains("| `verification` · `unit` | PASS |"),
        "body:\n{body}"
    );
    assert!(
        body.contains("| `verification` · `ui` | NOT_RUN | path-filtered"),
        "body:\n{body}"
    );
    assert!(
        body.contains(
            "| `regression-proof` | PASS | `midnight_utc_boundary` (baseline `failed` → candidate `passed`, overlay: `tests/regression_test.rs`) |"
        ),
        "body:\n{body}"
    );
    assert!(
        body.contains("| `independent-review` | PASS |"),
        "body:\n{body}"
    );
    assert!(body.contains("## Test integrity"), "body:\n{body}");
    assert!(body.contains("## Limitations"), "body:\n{body}");
    assert!(
        body.contains("Path-filtered stages (`NOT_RUN`): `verification/ui`."),
        "body:\n{body}"
    );
    assert!(
        body.contains("Unrun manifest stages outside pre-PR verification (`NOT_RUN`): `extended` (`mutants`)."),
        "body:\n{body}"
    );

    close_writer(h.writer).await;

    // 2. Failing regression-proof must halt the attempt before review (never reaches ready/review).
    let h_fail = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::failing_phase("regression-proof"),
        Some(manifest),
    )
    .await;
    let q_fail = h_fail
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "identifier": "LAB-126",
            "title": "Tautological fix should fail regression proof",
            "instructions": "Add a regression test that fails on baseline and passes on candidate.",
            "task": {
                "kind": "regression-fix",
                "workspace": ".",
                "test": "tautological_case"
            }
        }))
        .await
        .unwrap();
    let fail_id = q_fail["run_id"].as_str().unwrap().to_owned();
    for _ in 0..8 {
        h_fail
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
        let r = h_fail
            .db
            .read_handle()
            .run_by_id(&fail_id)
            .await
            .unwrap()
            .unwrap();
        if r.stage == "needs_you" {
            break;
        }
    }
    let failed_run = h_fail
        .db
        .read_handle()
        .run_by_id(&fail_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed_run.stage, "needs_you");
    assert!(
        failed_run
            .summary
            .contains("Red-to-green regression proof failed for `tautological_case`"),
        "summary: {}",
        failed_run.summary
    );
    assert!(
        h_fail.github.created_prs.lock().unwrap().is_empty(),
        "failing regression-proof must not publish a PR"
    );
    close_writer(h_fail.writer).await;
}

#[tokio::test]
async fn bootstrap_verification_rpc_validates_manifest_and_enforces_strict_allowlist() {
    let h = setup_harness(CoderBehavior::BootstrapVerification, true).await;
    let cancel = CancellationToken::new();

    // 1. Queue bootstrap_verification via RPC and confirm deduplication while active.
    let q1 = h
        .controller
        .handle_rpc(json!({
            "action": "bootstrap_verification",
            "target_id": "demo",
            "surface": "web-ui",
            "focus_features": ["sign-in retry", "order export"]
        }))
        .await
        .unwrap();
    assert_eq!(q1["queued"], json!(true));
    assert_eq!(q1["task_kind"], json!("bootstrap-verification"));
    let run_id = q1["run_id"].as_str().unwrap().to_owned();

    let dup = h
        .controller
        .handle_rpc(json!({"action": "bootstrap_verification", "target_id": "demo"}))
        .await
        .unwrap();
    assert_eq!(dup["queued"], json!(false));
    assert_eq!(dup["reason"], json!("already_active"));

    // 2. Run through coding -> packaging (allows `.order-up.toml` + `.agents/skills/**`) ->
    //    verification + bootstrap-verify -> review -> ready.
    for _ in 0..8 {
        h.controller.run_tick(cancel.clone(), true).await.unwrap();
        let r =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        if r.stage == "ready" {
            break;
        }
    }
    let ready =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(ready.stage, "ready", "summary: {}", ready.summary);

    let prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    assert!(
        prompts
            .iter()
            .any(|p| p.contains("five verification pillars") && p.contains("sign-in retry")),
        "expected bootstrap-verification prompt, got:\n{prompts:?}"
    );
    let calls = h.verifier.calls.lock().unwrap().clone();
    assert!(
        calls
            .iter()
            .any(|(phase, stages)| phase == "bootstrap-verify"
                && stages == &vec!["bootstrap-verify".to_owned()]),
        "expected bootstrap-verify call, got: {calls:?}"
    );

    // 3. Publish draft PR and assert structured evidence includes bootstrap-verify row + static limitation.
    h.controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": ready.head.as_deref().unwrap()
        }))
        .await
        .unwrap();
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let bodies = h.github.created_pr_bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 1);
    let body = &bodies[0];
    assert!(
        body.contains("Orderup verification bootstrap draft PR for `demo`."),
        "body:\n{body}"
    );
    assert!(
        body.contains(
            "| `bootstrap-verify` | PASS | manifest `0123456789ab` · 1 stage(s), 1 browser criteria, 1 skill file(s), 5/5 pillars |"
        ),
        "body:\n{body}"
    );
    assert!(
        body.contains("Drafted `.order-up.toml` commands were statically validated"),
        "body:\n{body}"
    );
    close_writer(h.writer).await;

    // 4. Strict allowlist guard: bootstrap-verification editing source (`src/lib.rs`) halts at `needs_you`.
    let h_src = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let q_src = h_src
        .controller
        .handle_rpc(json!({"action": "bootstrap_verification", "target_id": "demo"}))
        .await
        .unwrap();
    let src_id = q_src["run_id"].as_str().unwrap().to_owned();
    for _ in 0..4 {
        h_src
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
    }
    let src_run = h_src
        .db
        .read_handle()
        .run_by_id(&src_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(src_run.stage, "needs_you");
    assert!(
        src_run.summary.contains("protected policy paths"),
        "summary: {}",
        src_run.summary
    );
    close_writer(h_src.writer).await;

    // 5. Bootstrapping a repository with NO pre-existing `.order-up.toml` must succeed
    //    (skipping base quick/verification phases and running `bootstrap-verify` directly).
    let h_fresh = setup_harness_custom(
        CoderBehavior::BootstrapVerification,
        MockVerifier::new(true),
        Some(""),
    )
    .await;
    let q_fresh = h_fresh
        .controller
        .handle_rpc(json!({"action": "bootstrap_verification", "target_id": "demo"}))
        .await
        .unwrap();
    let fresh_id = q_fresh["run_id"].as_str().unwrap().to_owned();
    for _ in 0..8 {
        h_fresh
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
        let r = h_fresh
            .db
            .read_handle()
            .run_by_id(&fresh_id)
            .await
            .unwrap()
            .unwrap();
        if r.stage == "ready" {
            break;
        }
    }
    let fresh_ready = h_fresh
        .db
        .read_handle()
        .run_by_id(&fresh_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fresh_ready.stage, "ready",
        "bootstrap without pre-existing manifest should reach ready, summary: {}",
        fresh_ready.summary
    );
    let fresh_calls = h_fresh.verifier.calls.lock().unwrap().clone();
    assert!(
        fresh_calls
            .iter()
            .any(|(phase, _)| phase == "bootstrap-verify")
            && !fresh_calls.iter().any(|(phase, _)| phase == "verification"),
        "expected only bootstrap-verify when repo lacks base manifest, got: {fresh_calls:?}"
    );
    h_fresh
        .controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": fresh_id,
            "head": fresh_ready.head.as_deref().unwrap()
        }))
        .await
        .unwrap();
    h_fresh
        .controller
        .run_tick(cancel.clone(), true)
        .await
        .unwrap();
    let fresh_bodies = h_fresh.github.created_pr_bodies.lock().unwrap().clone();
    assert_eq!(fresh_bodies.len(), 1);
    assert!(
        fresh_bodies[0].contains("| `verification` | NOT_RUN | no pre-existing verification manifest on base (static bootstrap only) |"),
        "static-only bootstrap must not report builder checks as PASS, body:\n{}",
        fresh_bodies[0]
    );
    assert!(
        h_fresh.github.statuses.lock().unwrap().is_empty(),
        "static-only bootstrap must not post a passing GitHub builder commit status"
    );
    close_writer(h_fresh.writer).await;

    // 6. Fail closed: verifier backends returning Passed without validated regression_proof
    //    or bootstrap_verify evidence (e.g., RemoteCiVerifier) must NOT advance to review.
    let h_no_rp = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::without_phase_evidence(),
        None,
    )
    .await;
    let q_no_rp = h_no_rp
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "identifier": "LAB-127",
            "title": "Regression fix on unsupported verifier",
            "instructions": "Verify that missing regression_proof evidence fails closed.",
            "task": { "kind": "regression-fix", "workspace": ".", "test": "case_a" }
        }))
        .await
        .unwrap();
    let no_rp_id = q_no_rp["run_id"].as_str().unwrap().to_owned();
    for _ in 0..6 {
        h_no_rp
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
    }
    let no_rp_run = h_no_rp
        .db
        .read_handle()
        .run_by_id(&no_rp_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(no_rp_run.stage, "needs_you");
    assert!(
        no_rp_run
            .summary
            .contains("did not return validated regression-proof evidence"),
        "summary: {}",
        no_rp_run.summary
    );
    close_writer(h_no_rp.writer).await;

    let h_no_bv = setup_harness_custom(
        CoderBehavior::BootstrapVerification,
        MockVerifier::without_phase_evidence(),
        None,
    )
    .await;
    let q_no_bv = h_no_bv
        .controller
        .handle_rpc(json!({"action": "bootstrap_verification", "target_id": "demo"}))
        .await
        .unwrap();
    let no_bv_id = q_no_bv["run_id"].as_str().unwrap().to_owned();
    for _ in 0..6 {
        h_no_bv
            .controller
            .run_tick(cancel.clone(), true)
            .await
            .unwrap();
    }
    let no_bv_run = h_no_bv
        .db
        .read_handle()
        .run_by_id(&no_bv_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(no_bv_run.stage, "needs_you");
    assert!(
        no_bv_run
            .summary
            .contains("did not return validated bootstrap-verify evidence"),
        "summary: {}",
        no_bv_run.summary
    );
    close_writer(h_no_bv.writer).await;
}

#[tokio::test]
async fn land_queue_add_rejects_invalid_after_pr() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let head = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    register_open_pr(&h.github, 541, "feat/pr-541", &head);
    for bad in [json!("abc"), json!(0), json!(-3), json!(1.5)] {
        let err = h
            .controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": 541,
                "after_pr": bad
            }))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("after_pr"), "{err}");
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn enqueue_land_pr_rejects_stack_cycle_atomically() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let req = |pr: u64, dep: Option<u64>| order_up_db::EnqueueLandRequest {
        repository: "example/demo".to_owned(),
        target_id: "demo".to_owned(),
        pr_number: pr,
        pr_url: format!("https://github.com/example/demo/pull/{pr}"),
        branch: format!("feat/pr-{pr}"),
        base_branch: "main".to_owned(),
        queued_head: "abc".to_owned(),
        patch_id: None,
        run_id: None,
        queued_by: "t".to_owned(),
        depends_on_pr: dep,
    };
    h.db.enqueue_land_pr(req(552, Some(551))).await.unwrap();
    let err = h.db.enqueue_land_pr(req(551, Some(552))).await.unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err}");
    close_writer(h.writer).await;
}

async fn assert_review_eval_completed(h: &TestHarness, id: &str) {
    use order_up_controller::controller::EvalBlocker;
    use order_up_core::evals::EvalRunStatus;

    // The supervisor holds the permit through the terminal write. Wait for its
    // release before checking persistence or attempting another launch.
    let mut last_blocker = None;
    let released = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            last_blocker = h.controller.eval_blocker().await.unwrap();
            match &last_blocker {
                None => break,
                Some(EvalBlocker::RunInProgress) => {
                    tokio::time::sleep(Duration::from_millis(25)).await
                }
                Some(other) => panic!("review_eval {id} unexpectedly blocked by {other:?}"),
            }
        }
    })
    .await;
    let detail = tokio::time::timeout(
        Duration::from_secs(5),
        h.db.read_handle().eval_run_detail(id),
    )
    .await
    .unwrap_or_else(|_| {
        panic!("review_eval {id} detail read timed out, last blocker {last_blocker:?}")
    })
    .unwrap_or_else(|err| panic!("review_eval {id} detail read failed: {err}"))
    .unwrap_or_else(|| panic!("review_eval {id} missing, last blocker {last_blocker:?}"));
    assert!(released.is_ok(),
        "review_eval {id} permit still held after 30s, last blocker {last_blocker:?}, status {:?}, trials {}, error {:?}",
        detail.run.status, detail.trials.len(), detail.run.error_message);
    assert_eq!(
        detail.run.status,
        EvalRunStatus::Completed,
        "review_eval {id} error {:?}",
        detail.run.error_message
    );
    assert_eq!(detail.trials.len(), 2, "review_eval {id}");
    assert_eq!(
        detail
            .trials
            .iter()
            .map(|trial| trial.profile_id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["baseline", "challenger"]),
        "review_eval {id}"
    );
}

#[tokio::test]
async fn providers_snapshot_and_agents_rpc_support_advisor_recon_and_review_model() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // The first provider snapshot caches the verifier probe.
    h.verifier.probe_ready.store(false, Ordering::SeqCst);
    let snap = h.controller.providers_snapshot(false).await;
    assert_eq!(snap["read_only"], false);
    assert!(snap["agents"]["effective_coder"].is_object());
    assert!(snap["agents"]["effective_reviewer"].is_object());
    assert!(snap["agents"]["effective_advisor"].is_object());
    assert!(snap["agents"]["effective_recon"].is_object());

    let rev = snap["agents"]["revision"].as_u64().unwrap();
    let updated = h
        .controller
        .handle_rpc(json!({
            "action": "agents",
            "operation": "review_model",
            "provider": "claude",
            "model": "claude-sonnet-4-6",
            "revision": rev
        }))
        .await
        .unwrap();
    assert_eq!(
        updated["agents"]["review_models"]["claude"],
        json!("claude-sonnet-4-6")
    );
    assert_eq!(
        updated["agents"]["provider_info"]["claude"]["review_model"],
        json!("claude-sonnet-4-6")
    );

    let rev2 = updated["agents"]["revision"].as_u64().unwrap();
    let pinned_adv = h
        .controller
        .handle_rpc(json!({
            "action": "agents",
            "operation": "advisor",
            "provider": "claude",
            "revision": rev2
        }))
        .await
        .unwrap();
    assert_eq!(pinned_adv["agents"]["advisor"], json!("claude"));

    let rev3 = pinned_adv["agents"]["revision"].as_u64().unwrap();
    let pinned_recon = h
        .controller
        .handle_rpc(json!({
            "action": "agents",
            "operation": "recon",
            "provider": "codex",
            "revision": rev3
        }))
        .await
        .unwrap();
    assert_eq!(pinned_recon["agents"]["recon"], json!("codex"));

    // Invalid launch_eval_run payloads fail synchronously with InvalidInput.
    let bad = h
        .controller
        .launch_eval_run(
            order_up_controller::LaunchEvalRequest {
                kind: "review_eval".to_owned(),
                baseline_provider: Some("codex".to_owned()),
                baseline_model: Some("gpt-5.4".to_owned()),
                challenger_provider: Some("claude".to_owned()),
                challenger_model: Some("claude-sonnet-4-6".to_owned()),
                case_id: Some("does-not-exist".to_owned()),
                challenger_instructions: None,
                suite_slug: None,
                target_id: None,
                profile_filter: vec![],
                task_filter: vec![],
                repeats: Some(1),
                max_attempts: None,
                run_review: None,
            },
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        bad.to_string().contains("unknown review_eval case_id"),
        "{bad}"
    );

    // An unavailable verifier prevents benchmark replay but not reviewer comparisons.
    assert_eq!(
        h.controller.benchmark_verifier_blocker().await,
        Some(order_up_controller::controller::EvalBlocker::VerifierUnavailable)
    );
    assert_eq!(h.controller.eval_blocker().await.unwrap(), None);

    let request = order_up_controller::LaunchEvalRequest {
        kind: "review_eval".to_owned(),
        baseline_provider: Some("codex".to_owned()),
        baseline_model: Some("gpt-5.4".to_owned()),
        challenger_provider: Some("claude".to_owned()),
        challenger_model: Some("claude-sonnet-4-6".to_owned()),
        case_id: Some("descriptive-parameter".to_owned()),
        challenger_instructions: None,
        suite_slug: None,
        target_id: None,
        profile_filter: vec![],
        task_filter: vec![],
        repeats: Some(1),
        max_attempts: None,
        run_review: None,
    };
    // Hold the mock reviewers until the competing launch has been rejected.
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    *h.paseo.review_gate.lock().unwrap() = Some((started.clone(), release.clone()));
    let launched = h
        .controller
        .launch_eval_run(request.clone(), &[])
        .await
        .unwrap();
    assert_eq!(
        launched.status,
        order_up_core::evals::EvalRunStatus::Running
    );
    tokio::time::timeout(Duration::from_secs(30), started.notified())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "review_eval {} never reached the mock reviewer",
                launched.id
            )
        });

    let concurrent = h
        .controller
        .launch_eval_run(request.clone(), &[])
        .await
        .unwrap_err();
    assert!(
        matches!(concurrent, order_up_core::OrderUpError::Conflict(_))
            && concurrent.to_string().contains("already in progress"),
        "expected Conflict during active eval, got: {concurrent}"
    );
    *h.paseo.review_gate.lock().unwrap() = None;
    release.notify_waiters();
    assert_review_eval_completed(&h, &launched.id).await;

    let second = h
        .controller
        .launch_eval_run(request.clone(), &[])
        .await
        .unwrap();
    assert_ne!(second.id, launched.id);
    assert_review_eval_completed(&h, &second.id).await;

    // Execution hold refuses new eval launches with Conflict.
    h.db.set_setting(
        "execution_hold".to_owned(),
        json!({ "enabled": true, "reason": "maintenance window" }),
    )
    .await
    .unwrap();
    let held = h
        .controller
        .launch_eval_run(request, &[])
        .await
        .unwrap_err();
    assert!(
        matches!(held, order_up_core::OrderUpError::Conflict(_))
            && held.to_string().contains("maintenance window"),
        "{held}"
    );
    h.db.delete_setting("execution_hold".to_owned())
        .await
        .unwrap();

    // Benchmark launch refuses unconfigured target_id (never accepts arbitrary filesystem paths).
    let repo_root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("benchmarks");
    let unconfigured = h
        .controller
        .launch_eval_run(
            order_up_controller::LaunchEvalRequest {
                kind: "benchmark".to_owned(),
                baseline_provider: None,
                baseline_model: None,
                challenger_provider: None,
                challenger_model: None,
                case_id: None,
                challenger_instructions: None,
                suite_slug: Some("order-up-core".to_owned()),
                target_id: Some("unconfigured-target".to_owned()),
                profile_filter: vec![],
                task_filter: vec![],
                repeats: Some(1),
                max_attempts: None,
                run_review: None,
            },
            &[repo_root],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(unconfigured, order_up_core::OrderUpError::InvalidInput(_))
            && unconfigured.to_string().contains("not configured"),
        "{unconfigured}"
    );

    // Startup recovery cancels any orphaned running eval_runs rows.
    h.db.record_eval_run(order_up_core::evals::RecordEvalRunRequest {
        id: Some("orphan-eval-run".to_owned()),
        kind: order_up_core::evals::EvalKind::ReviewEval,
        suite_slug: "reviewer-eval-v1".to_owned(),
        suite_version: None,
        suite_hash: None,
        title: "orphaned".to_owned(),
        status: order_up_core::evals::EvalRunStatus::Running,
        trigger_source: "api".to_owned(),
        baseline_provider: Some("codex".to_owned()),
        baseline_model: Some("gpt-5.4".to_owned()),
        challenger_provider: None,
        challenger_model: None,
        target_id: None,
        repository: None,
        repeats: 1,
        total_trials: 0,
        passed_trials: 0,
        failed_trials: 0,
        error_trials: 0,
        false_holds: 0,
        defects_passed: 0,
        blocker_misses: 0,
        total_elapsed_ms: 0,
        total_tokens: 0,
        summary_json: json!({}),
        error_message: None,
        created_at: None,
        finished_at: None,
        trials: vec![],
    })
    .await
    .unwrap();
    h.controller.startup_recover().await.unwrap();
    let recovered =
        h.db.read_handle()
            .eval_run_detail("orphan-eval-run")
            .await
            .unwrap()
            .expect("orphan eval");
    assert_eq!(
        recovered.run.status,
        order_up_core::evals::EvalRunStatus::Cancelled
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn owner_decisions_verified_in_review_and_bounded_coder_bounce_succeeds() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let cancel = CancellationToken::new();

    // Owner records a decision via Paseo reply before the run starts.
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "reply",
            "issue_id": 92,
            "content": "Return 0 on overflow instead of panicking in mul()."
        }))
        .await
        .unwrap();

    // First review requests changes with `decisions_honored: false`; second review passes.
    h.paseo.push_verdict(json!({
        "verdict": "changes",
        "findings": [{
            "severity": "major",
            "file": "src/lib.rs",
            "line": 5,
            "summary": "Owner decision not applied: mul() does not guard overflow."
        }],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "Tests intact."
        },
        "within_task_scope": true,
        "decisions_honored": false
    }));
    h.paseo.push_verdict(json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "All tests preserved and owner decision implemented."
        },
        "within_task_scope": true,
        "decisions_honored": true
    }));

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // Attempt 1: queued -> coding -> verification_queued -> review_queued -> reviewing -> auto-bounced to queued (attempt 2).
    for _ in 0..4 {
        let _ = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    }
    let after_bounce =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(after_bounce.stage, "queued");
    assert_eq!(after_bounce.attempt, 2);

    // First review prompt included the owner's decision and required `decisions_honored`.
    {
        let prompts = h.paseo.review_prompts.lock().unwrap();
        assert_eq!(prompts.len(), 1);
        assert!(prompts[0].contains("Return 0 on overflow instead of panicking in mul()."));
        assert!(prompts[0].contains("decisions_honored"));
        let schemas = h.paseo.review_schemas.lock().unwrap();
        let req_fields: Vec<&str> = schemas[0]["required"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(req_fields.contains(&"decisions_honored"));
    }

    // Attempt 2: queued -> coding -> verification_queued -> review_queued -> ready.
    for _ in 0..4 {
        let _ = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    }
    let final_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(final_run.stage, "ready");
    assert_eq!(final_run.attempt, 2);

    assert_eq!(h.paseo.review_prompts.lock().unwrap().len(), 2);
    assert_eq!(
        h.verifier
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(phase, _)| phase == "verification")
            .count(),
        2,
        "each candidate needs its own full verification"
    );
    let revised = h.controller.pipeline_context().run_work_dir(&run_id, 2);
    assert!(std::fs::read_to_string(revised.join("src/lib.rs"))
        .unwrap()
        .contains("a.checked_mul(b).unwrap_or(0)"));

    // Attempt 2 coder received both the prior candidate's patch in the working tree
    // and the itemized review findings + owner decision in its prompt.
    {
        let coder_prompts = h.paseo.coder_prompts.lock().unwrap();
        assert_eq!(coder_prompts.len(), 2);
        assert!(coder_prompts[0].contains("Return 0 on overflow instead of panicking in mul()."));
        assert!(coder_prompts[1].contains("Independent review findings to address"));
        assert!(coder_prompts[1].contains("Owner decision not applied"));
        assert!(coder_prompts[1].contains("already applied in this working tree"));

        let pre_edits = h.paseo.coder_pre_edit_lib_rs.lock().unwrap();
        assert_eq!(pre_edits.len(), 2);
        assert!(
            pre_edits[1].contains("pub fn mul"),
            "attempt 2 should start with attempt 1 diff applied: {}",
            pre_edits[1]
        );
    }

    close_writer(h.writer).await;
}

#[tokio::test]
async fn missing_checkout_and_uncertain_mention_use_different_budgets() {
    for mentioned in [false, true] {
        let h = setup_harness(CoderBehavior::AwaitStartup, true).await;
        let queued = h
            .controller
            .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap().to_owned();
        if mentioned {
            *h.paseo.coder_launch_hook.lock().unwrap() = Some(Arc::new(|_| {
                Box::pin(async {
                    Err(AdapterError::MentionUncertain(Box::new(
                        AdapterError::unavailable("binding lost"),
                    )))
                })
            }));
        } else {
            std::fs::rename(&h.bare_repo, h.bare_repo.with_extension("offline")).unwrap();
        }
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
        assert_eq!(run.is_setup_attempt(), !mentioned, "{}", run.summary);
        assert_eq!(
            h.paseo.coder_prompts.lock().unwrap().len(),
            usize::from(mentioned)
        );
        let result =
            h.db.queue_retry(
                id,
                1,
                3,
                Default::default(),
                run.profile_hash,
                run.fingerprint,
            )
            .await;
        if mentioned {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("Attempts are limited"));
        } else {
            result.unwrap();
        }
        close_writer(h.writer).await;
    }
}

struct PendingSandbox(Option<&'static str>);

#[async_trait]
impl order_up_adapters::cluster::SandboxControl for PendingSandbox {
    async fn stop_sandbox(&self, _: &str) -> AdapterResult<()> {
        Ok(())
    }
    async fn cancel_worker_claim(&self, _: &str) -> AdapterResult<()> {
        Ok(())
    }
    async fn checkpoint_status(
        &self,
        session: &str,
    ) -> AdapterResult<Option<order_up_adapters::cluster::SandboxSummary>> {
        let waiting = if self.0.is_some() {
            "PodInitializing"
        } else {
            "ImagePullBackOff"
        };
        let pending = json!({
            "name":"worker", "session_id":session, "deleting":false,
            "container_state":"waiting", "pod_phase":"Pending", "agent_started":false,
            "lifecycle":self.0.map(|_| "ended"), "ended_reason":self.0, "waiting_reason":waiting
        });
        Ok(Some(serde_json::from_value(pending).unwrap()))
    }
}

#[tokio::test]
async fn pending_replacement_preserves_loss_recovery() {
    for reason in ["lost", "replaced", "stopped"] {
        for (work, recover) in [(false, true), (true, true), (false, false)] {
            let h = setup_harness_with_config(
                CoderBehavior::AwaitStartup,
                MockVerifier::new(true),
                None,
                1,
                1,
                0,
                |cfg| {
                    cfg.runtime = order_up_core::config::RuntimeMode::Remote;
                    if !recover {
                        cfg.recovery_policy.max_auto_recoveries = 0;
                    }
                },
            )
            .await;
            *h.paseo.coder_status_override.lock().unwrap() = Some("running".into());
            if work {
                *h.paseo.agent_log_items.lock().unwrap() =
                    vec![json!({"id":"progress","from_assigned_agent":true,"content":"editing"})];
            }
            let queued = h
                .controller
                .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
                .await
                .unwrap();
            let id = queued["run_id"].as_str().unwrap().to_owned();
            let h = restart_with_sandbox(h, Some(Arc::new(PendingSandbox(Some(reason))))).await;
            h.controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
            let launched = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
            assert!(launched.agent_id.is_some());
            h.controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();

            let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
            if recover {
                assert_eq!(run.stage, "queued", "{reason} work={work}: {}", run.summary);
                assert_eq!(run.attempt, 2);
            } else {
                assert_eq!(run.stage, "needs_you");
                assert_eq!(run.attempt, 1);
                // Loss must preserve the launch marker even without recorded work.
                assert_eq!(run.agent_id, launched.agent_id, "{reason}");
            }
            assert_eq!(h.db.retry_counts(&id).await.unwrap().setup, 0);
            close_writer(h.writer).await;
        }
    }
}

#[tokio::test]
async fn remote_setup_failure_survives_restart() {
    for (status, assigned, work, content) in [
        ("running", false, false, "dispatch"),
        ("error", false, false, "dispatch"),
        ("error", true, false, r#"{"status":"error"}"#),
        (
            "error",
            true,
            false,
            "```json\n{\"status\":\"failed\"}\n```",
        ),
        (
            "error",
            true,
            false,
            "```order-up-result\n{\"status\":\"failed\"}\n```",
        ),
        ("error", true, true, "editing"),
        ("error", true, true, "```order-up-checkpoint\n{}\n```"),
    ] {
        let h = setup_harness_with_config(
            CoderBehavior::AwaitStartup,
            MockVerifier::new(true),
            None,
            1,
            1,
            0,
            |cfg| cfg.runtime = order_up_core::config::RuntimeMode::Remote,
        )
        .await;
        *h.paseo.coder_status_override.lock().unwrap() = Some(status.into());
        *h.paseo.agent_log_items.lock().unwrap() =
            vec![json!({"id":"event","from_assigned_agent":assigned,"content":content})];
        if work {
            h.paseo.agent_log_items.lock().unwrap().push(json!({"id":"failure","from_assigned_agent":true,"content":r#"{"status":"failed"}"#}));
        }
        let queued = h
            .controller
            .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap().to_owned();
        let h = restart_with_sandbox(h, Some(Arc::new(PendingSandbox(None)))).await;
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        let launched = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
        assert!(launched.agent_id.is_some());
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        let h = restart(h).await;
        let failed = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
        assert!(
            failed.summary.contains(if status == "error" {
                "Remote sandbox setup failed"
            } else {
                "ImagePullBackOff"
            }),
            "{}",
            failed.summary
        );
        if work {
            assert!(!failed.is_setup_attempt());
            close_writer(h.writer).await;
            continue;
        }
        assert!(failed.is_setup_attempt());
        h.db.queue_retry(
            id.clone(),
            1,
            2,
            Default::default(),
            failed.profile_hash,
            failed.fingerprint,
        )
        .await
        .unwrap();
        let h = restart(h).await;
        assert_eq!(h.db.retry_counts(&id).await.unwrap().setup, 1);
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn local_cook_attempt_ceiling_keeps_reviewed_candidate_without_writes() {
    use order_up_core::model::AttemptCeiling;

    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    h.paseo.isolate(&h.state_dir);
    for _ in 0..3 {
        h.paseo.push_verdict(json!({"verdict":"changes","findings":[{"severity":"major","file":"src/lib.rs","line":7,"summary":"Missing edge-case check."}],"test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":"Tests intact."},"within_task_scope":true}));
    }
    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap().to_owned();
    for _ in 0..24 {
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
        if matches!(run.stage.as_str(), "needs_you" | "failed") {
            break;
        }
    }

    // Review requested changes at raw attempt 3. A fourth cook directory does
    // not exist, so the run stops with its reviewed candidate intact.
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(run.stage, "needs_you", "{}", run.summary);
    assert_eq!(run.attempt, 3, "{}", run.summary);
    assert!(run.head.is_some() && run.tree.is_some() && run.agent_id.is_some());
    assert!(
        run.summary.starts_with(
            "The independent review needs attention.\nLocal cook runs are limited to 3 attempts and this run is at attempt 3"
        ),
        "{}",
        run.summary
    );
    assert!(
        run.summary.contains("Missing edge-case check."),
        "{}",
        run.summary
    );
    assert!(
        !run.summary.contains("Invalid cook attempt"),
        "{}",
        run.summary
    );
    let revisions =
        h.db.rounds_for_run_kind(&id, "review_revision")
            .await
            .unwrap();
    assert_eq!(revisions.len(), 2, "no third revision round is recorded");
    let checkpoint =
        h.db.latest_run_checkpoint(&id, Some(3))
            .await
            .unwrap()
            .expect("the capped review keeps a checkpoint");
    assert_eq!(checkpoint.attempt, 3);
    assert_eq!(checkpoint.trigger, "review_revision");
    assert!(run.summary.contains(&checkpoint.id), "{}", run.summary);
    // The summary names the checkpoint without promising recovery; it cites the
    // reviewed head only when the stored metadata matches the reviewed tree.
    assert!(
        !run.summary.contains("keeps this candidate"),
        "{}",
        run.summary
    );
    assert_eq!(
        run.summary.contains("Its metadata names reviewed head"),
        checkpoint.head_sha == run.head && checkpoint.tree_sha == run.tree,
        "{} / {checkpoint:?}",
        run.summary
    );

    // Two uncounted revision rounds leave budget, but the board offers no retry.
    let snapshot = h
        .controller
        .handle_rpc(json!({"action":"snapshot"}))
        .await
        .unwrap();
    let row = snapshot["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == id.as_str())
        .unwrap();
    assert_eq!(row["canRetry"], false, "{row}");

    // The Retry RPC refuses before its transaction writes anything.
    let err = h
        .controller
        .handle_rpc(json!({"action":"retry","run_id": id}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("limited to 3 attempts"), "{err:#}");
    let after = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(after, run);
    let err =
        h.db.queue_retry(
            id.clone(),
            3,
            3,
            AttemptCeiling::LocalCook,
            run.profile_hash.clone(),
            run.fingerprint.clone(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("limited to 3 attempts"), "{err}");
    assert_eq!(
        h.db.read_handle().run_by_id(&id).await.unwrap().unwrap(),
        run
    );

    // Auto-recovery refuses at the ceiling without recording a round.
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: id.clone(),
        stage: Some("coding".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    let auto = |ceiling| order_up_db::QueueAutoRecoveryRequest {
        run_id: id.clone(),
        from_attempt: 3,
        max_attempts: 3,
        max_auto_recoveries: 1,
        setup_limit: None,
        detail_json: "{}".into(),
        summary: "Retry coding".into(),
        ceiling,
    };
    assert!(!h
        .db
        .queue_auto_recovery(auto(AttemptCeiling::LocalCook))
        .await
        .unwrap());
    assert!(h
        .db
        .rounds_for_run_kind(&id, "auto_recovery")
        .await
        .unwrap()
        .is_empty());

    // Conflict recovery refuses at the ceiling; the same request without it queues.
    let url = "https://example.org/pull/1".to_owned();
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: id.clone(),
        stage: Some("pr_open".into()),
        pr_url: Some(url.clone()),
        ..Default::default()
    })
    .await
    .unwrap();
    let conflict = |ceiling| order_up_db::QueueLandConflictRecoveryRequest {
        run_id: id.clone(),
        pr_url: url.clone(),
        target_id: run.target_id.clone(),
        profile_hash: run.profile_hash.clone(),
        from_head: "a".repeat(40),
        max_attempts: 3,
        max_recoveries: 1,
        detail_json: "{}".into(),
        summary: "Recover conflict".into(),
        outbox_notice: "retry".into(),
        ceiling,
    };
    let refused =
        h.db.queue_land_conflict_recovery(conflict(AttemptCeiling::LocalCook))
            .await
            .unwrap();
    assert_eq!(
        refused,
        order_up_db::QueueLandConflictOutcome::Skipped("attempt_ceiling")
    );
    let held = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!((held.stage.as_str(), held.attempt), ("pr_open", 3));
    assert!(h
        .db
        .rounds_for_run_kind(&id, "land_conflict")
        .await
        .unwrap()
        .is_empty());
    let queued =
        h.db.queue_land_conflict_recovery(conflict(AttemptCeiling::Unbounded))
            .await
            .unwrap();
    assert!(
        matches!(
            queued,
            order_up_db::QueueLandConflictOutcome::Queued {
                from_attempt: 3,
                ..
            }
        ),
        "{queued:?}"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn review_rounds_preserve_recovery_and_findings() {
    for rounds in [2, 3] {
        let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
        for _ in 0..rounds {
            h.paseo.push_verdict(json!({"verdict":"changes","findings":[{"severity":"major","file":"src/lib.rs","line":7,"summary":"Missing edge-case check."}],"test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":"Tests intact."},"within_task_scope":true}));
        }
        let queued = h
            .controller
            .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap().to_owned();
        for _ in 0..(4 * rounds + 1) {
            h.controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
        }
        let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
        assert_eq!(run.stage, "coding");
        assert_eq!(run.attempt, rounds + 1);
        let budgets =
            h.db.retry_budgets(h.controller.config().limits)
                .await
                .unwrap();
        assert_eq!(budgets.displayed_attempt(&run), 1);
        assert!(h
            .db
            .queue_auto_recovery(order_up_db::QueueAutoRecoveryRequest {
                run_id: id.clone(),
                from_attempt: run.attempt,
                max_attempts: 2,
                max_auto_recoveries: 1,
                setup_limit: None,
                detail_json: "{}".into(),
                summary: "Retry coding".into(),
                ceiling: Default::default(),
            })
            .await
            .unwrap());
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert!(h
            .paseo
            .coder_prompts
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .contains(&format!("bounded revision round {rounds}/3")));
        let url = "https://example.org/pull/1".to_owned();
        h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: id.clone(),
            stage: Some("pr_open".into()),
            pr_url: Some(url.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
        let result =
            h.db.queue_land_conflict_recovery(order_up_db::QueueLandConflictRecoveryRequest {
                run_id: id,
                pr_url: url,
                target_id: run.target_id,
                profile_hash: run.profile_hash,
                from_head: "a".repeat(40),
                max_attempts: 2,
                max_recoveries: 1,
                detail_json: "{}".into(),
                summary: "Recover conflict".into(),
                outbox_notice: "retry".into(),
                ceiling: Default::default(),
            })
            .await
            .unwrap();
        assert!(
            matches!(result, order_up_db::QueueLandConflictOutcome::Queued { .. }),
            "{result:?}"
        );
        close_writer(h.writer).await;
    }
}

#[tokio::test]
async fn setup_failures_have_a_separate_bounded_budget() {
    for start_coder in [false, true] {
        let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
        let queued = h
            .controller
            .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap().to_owned();
        for attempt in 1..=3 {
            if start_coder && attempt == 3 {
                h.controller
                    .run_tick(CancellationToken::new(), true)
                    .await
                    .unwrap();
            }
            h.db.record_run_event(RecordRunEventRequest {
                run_id: id.clone(),
                stage: "failed".into(),
                summary: "Failure".into(),
                stamp: None,
                notice: None,
                emit_outbox: false,
            })
            .await
            .unwrap();
            let row = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
            assert_eq!(row.attempt, attempt);
            assert_eq!(row.agent_id.is_some(), start_coder && attempt == 3);
            let result =
                h.db.queue_retry(
                    id.clone(),
                    1,
                    3,
                    Default::default(),
                    row.profile_hash,
                    row.fingerprint,
                )
                .await;
            if attempt < 3 {
                result.unwrap();
            } else {
                let error = result.unwrap_err().to_string();
                let expected = if start_coder {
                    "Attempts are limited to 1"
                } else {
                    "Setup failure limit of 3"
                };
                assert!(error.contains(expected), "{error}");
                assert_eq!(
                    h.db.read_handle()
                        .run_by_id(&id)
                        .await
                        .unwrap()
                        .unwrap()
                        .stage,
                    "failed"
                );
            }
        }
        close_writer(h.writer).await;
    }
}

/// Rows, counters, rounds and checkpoints compared before and after a refused write.
async fn ceiling_state(
    h: &TestHarness,
    id: &str,
) -> (
    order_up_core::model::RunRow,
    (i64, i64),
    Vec<String>,
    Vec<order_up_db::RunCheckpointRow>,
) {
    let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    let counts = h.db.retry_counts(id).await.unwrap();
    let mut rounds = Vec::new();
    for kind in [
        "setup_retry",
        "review_revision",
        "auto_recovery",
        "land_conflict",
        "quick",
        "review",
        "pr_resume",
    ] {
        for round in h.db.rounds_for_run_kind(id, kind).await.unwrap() {
            rounds.push(format!("{kind}: {round:?}"));
        }
    }
    let checkpoints = h.db.list_run_checkpoints(id, 100).await.unwrap();
    (run, (counts.setup, counts.revisions), rounds, checkpoints)
}

#[tokio::test]
async fn local_cook_ceiling_refuses_setup_rows_without_mutation() {
    use order_up_core::model::AttemptCeiling;

    // Controller limits leave attempt and setup budget, so only the cap refuses.
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.limits.max_attempts = 5;
            cfg.limits.max_setup_failures = 5;
        },
    )
    .await;
    h.paseo.isolate(&h.state_dir);
    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap().to_owned();
    let fail = |summary: &str| RecordRunEventRequest {
        run_id: id.clone(),
        stage: "failed".into(),
        summary: summary.into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    };
    // Spare budget everywhere: only the local cook ceiling can refuse.
    let retry = |ceiling| {
        let id = id.clone();
        let db = h.db.clone();
        async move {
            let row = db.read_handle().run_by_id(&id).await.unwrap().unwrap();
            db.queue_retry(id, 5, 5, ceiling, row.profile_hash, row.fingerprint)
                .await
        }
    };
    let can_retry = || async {
        let snapshot = h
            .controller
            .handle_rpc(json!({"action":"snapshot"}))
            .await
            .unwrap();
        snapshot["runs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["id"] == id.as_str())
            .unwrap()["canRetry"]
            .clone()
    };

    // Control: earlier local setup retries (1 -> 2 -> 3) are admitted.
    for expected in [2, 3] {
        h.db.record_run_event(fail("Setup failed")).await.unwrap();
        assert_eq!(can_retry().await, true);
        retry(AttemptCeiling::LocalCook).await.unwrap();
        let row = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
        assert_eq!(row.attempt, expected);
        assert!(row.is_setup_attempt());
    }

    // A prior checkpoint exists at raw 3 and must survive every refusal.
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    let checkpoint: order_up_db::RecordRunCheckpointRequest = serde_json::from_value(json!({
        "run_id": id, "attempt": 3, "trigger": "coder_error",
        "storage_kind": "metadata_only", "base_sha": "a".repeat(40),
        "profile_hash": run.profile_hash, "fingerprint": run.fingerprint,
        "changed_paths": [], "progress_json": "{}", "verification_status": "pending",
    }))
    .unwrap();
    assert!(h
        .db
        .record_run_checkpoint(checkpoint)
        .await
        .unwrap()
        .is_some());

    for raw in [3, 4] {
        h.db.record_run_event(fail("Setup failed")).await.unwrap();
        assert_eq!(can_retry().await, false, "raw {raw}");
        let before = ceiling_state(&h, &id).await;
        assert_eq!(before.0.attempt, raw);
        assert!(before.0.is_setup_attempt());
        assert!(before.1 .0 + 1 < 5, "setup budget remains: {:?}", before.1);
        assert_eq!(before.3.len(), 1);

        let err = retry(AttemptCeiling::LocalCook)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("limited to 3 attempts"), "{err}");
        assert_eq!(
            ceiling_state(&h, &id).await,
            before,
            "queue_retry raw {raw}"
        );
        let err = h
            .controller
            .handle_rpc(json!({"action":"retry","run_id": id}))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("limited to 3 attempts"), "{err:#}");
        assert_eq!(ceiling_state(&h, &id).await, before, "retry RPC raw {raw}");

        h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: id.clone(),
            stage: Some("coding".into()),
            ..Default::default()
        })
        .await
        .unwrap();
        let coding = ceiling_state(&h, &id).await;
        let auto = |ceiling| order_up_db::QueueAutoRecoveryRequest {
            run_id: id.clone(),
            from_attempt: raw,
            max_attempts: 5,
            max_auto_recoveries: 1,
            setup_limit: Some(5),
            detail_json: "{}".into(),
            summary: "Retry setup".into(),
            ceiling,
        };
        assert!(!h
            .db
            .queue_auto_recovery(auto(AttemptCeiling::LocalCook))
            .await
            .unwrap());
        assert_eq!(
            ceiling_state(&h, &id).await,
            coding,
            "auto-recovery raw {raw}"
        );

        if raw == 3 {
            // Reach the already-invalid raw 4 through the unbounded writer.
            h.db.record_run_event(fail("Setup failed")).await.unwrap();
            retry(AttemptCeiling::Unbounded).await.unwrap();
        } else {
            // The same request without the ceiling still queues: only the cap refused.
            assert!(h
                .db
                .queue_auto_recovery(auto(AttemptCeiling::Unbounded))
                .await
                .unwrap());
        }
    }

    close_writer(h.writer).await;
}

/// Stored `needsYou.action` for one run, built exactly as the controller's
/// board refresh does, with the local cook ceiling applied.
async fn stored_needs_you_action(h: &TestHarness, id: &str) -> String {
    let mut limits = h.controller.config().limits;
    limits.attempt_ceiling = order_up_core::model::AttemptCeiling::LocalCook;
    let runs = h.db.read_handle().all_runs().await.unwrap();
    let registry = h.controller.config().load_registry();
    let board = order_up_core::workstreams::build_stored_board(
        &runs,
        &registry,
        &h.controller.config().owner,
        &h.db.retry_budgets(limits).await.unwrap(),
        &h.controller.config().report_project,
        time::OffsetDateTime::now_utc(),
    );
    let entry = board
        .needs_you
        .iter()
        .find(|entry| entry["runId"] == id)
        .unwrap_or_else(|| panic!("{id} missing from needsYou: {:?}", board.needs_you));
    entry["action"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn local_cook_ceiling_keeps_retained_review_resume_and_refuses_uncertain_pickup() {
    use order_up_core::model::AttemptCeiling;

    // Same retained draft fixture as `check_pr_resume`, with controller
    // limits of 5/5 so only the local cook ceiling can refuse a new coder.
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.projects_file.as_ref().unwrap();
            let mut text = std::fs::read_to_string(path).unwrap();
            text.push_str("merge='review'");
            std::fs::write(path, text).unwrap();
            cfg.limits.max_attempts = 5;
            cfg.limits.max_setup_failures = 5;
        },
    )
    .await;
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let branch = "order-up/retained";
    let head = push_file_commit(
        &h.bare_repo,
        branch,
        Some(&base),
        "tests/ok.rs",
        "#[test] fn ok() {}",
        "test: cover retained draft at the ceiling",
    );
    let mut draft = register_open_pr(&h.github, 77, branch, &head);
    draft.is_draft = true;
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .insert(77, draft.clone());
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: head.clone(),
            branch: branch.into(),
            pr_url: Some(draft.url.clone()),
        });
    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(&h, &id, "verification_queued", 10).await;
    assert_eq!(stage, "verification_queued", "{summary}");
    let published = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(published.attempt, 1);
    assert_eq!(published.head.as_deref(), Some(head.as_str()));
    let tree = published.tree.clone().expect("published tree");
    let local_cook = || {
        let mut limits = h.controller.config().limits;
        limits.attempt_ceiling = AttemptCeiling::LocalCook;
        limits
    };
    let can_retry = || async {
        let snapshot = h
            .controller
            .handle_rpc(json!({"action":"snapshot"}))
            .await
            .unwrap();
        snapshot["runs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["id"] == id.as_str())
            .unwrap()["canRetry"]
            .clone()
    };
    // Real review revision writes move the run to the next raw attempt and
    // clear head/tree/agent; `retain` restores the retained review state.
    let revise = |from_attempt: i64| order_up_db::QueueReviewRevisionRequest {
        run_id: id.clone(),
        from_attempt,
        from_head: head.clone(),
        max_revisions: 3,
        detail_json: "{}".into(),
        reviewer_provider: None,
        summary: "Review requested changes.".into(),
        outbox_notice: "revision".into(),
        ceiling: AttemptCeiling::LocalCook,
    };
    let reviewing = || order_up_db::UpdateRunFieldsRequest {
        run_id: id.clone(),
        stage: Some("reviewing".into()),
        head: Some(head.clone()),
        ..Default::default()
    };
    let retain = |summary: &str| order_up_db::UpdateRunFieldsRequest {
        run_id: id.clone(),
        stage: Some("needs_you".into()),
        head: Some(head.clone()),
        tree: Some(tree.clone()),
        agent_id: Some(Uuid::new_v4().to_string()),
        summary: Some(summary.into()),
        ..Default::default()
    };
    let quick_pass = |attempt: i64| order_up_db::RecordRoundRequest {
        run_id: id.clone(),
        attempt,
        round: 1,
        kind: "quick".into(),
        head: Some(head.clone()),
        started: published.updated.clone(),
        finished: Some(published.updated.clone()),
        outcome: Some("pass".into()),
        detail: None,
        reviewer_provider: None,
    };

    h.db.update_run_fields(reviewing()).await.unwrap();
    assert_eq!(
        h.db.queue_review_revision(revise(1)).await.unwrap(),
        order_up_db::QueueReviewRevisionOutcome::Queued
    );

    // Raw 2 with spare budget and uncertain pickup (current and legacy
    // summaries): the board offers open, not retry, and Retry writes nothing.
    h.db.record_round(quick_pass(2)).await.unwrap();
    for summary in [
        "Hosted review interrupted: worker pickup unconfirmed.",
        "Invalid structured review: unknown field `agentId`",
    ] {
        h.db.update_run_fields(retain(summary)).await.unwrap();
        let before = ceiling_state(&h, &id).await;
        assert_eq!(before.0.attempt, 2, "{summary}");
        assert_eq!(before.0.retained_review_resume(), Some(false), "{summary}");
        let budgets = h.db.retry_budgets(local_cook()).await.unwrap();
        assert!(budgets.allows(&before.0), "spare budget: {summary}");
        assert_eq!(stored_needs_you_action(&h, &id).await, "open", "{summary}");
        let err = h
            .controller
            .handle_rpc(json!({"action":"retry","run_id": id}))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Review delivery is uncertain"),
            "{err:#}"
        );
        assert_eq!(ceiling_state(&h, &id).await, before, "{summary}");
    }

    h.db.update_run_fields(reviewing()).await.unwrap();
    assert_eq!(
        h.db.queue_review_revision(revise(2)).await.unwrap(),
        order_up_db::QueueReviewRevisionOutcome::Queued
    );

    // Raw 3 after two revisions with a valid retained head: no new coder fits
    // under the ceiling, but the board and the actual Retry RPC resume the
    // review at exactly attempt 3.
    h.db.update_run_fields(retain("Invalid structured review: missing verdict"))
        .await
        .unwrap();
    h.db.record_round(quick_pass(3)).await.unwrap();
    let held = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(held.attempt, 3);
    assert_eq!(held.retained_review_resume(), Some(true));
    assert_eq!(h.db.retry_counts(&id).await.unwrap().revisions, 2);
    let budgets = h.db.retry_budgets(local_cook()).await.unwrap();
    assert!(!budgets.can_retry(&held), "no new coder at the ceiling");
    assert_eq!(can_retry().await, json!(false));
    assert_eq!(stored_needs_you_action(&h, &id).await, "retry");
    let resumed = h
        .controller
        .handle_rpc(json!({"action":"retry","run_id": id}))
        .await
        .unwrap();
    assert_eq!(resumed["status"], "verification_queued", "{resumed}");
    let current = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    assert_eq!(current.attempt, 3, "resume never bumps the attempt");
    assert_eq!(current.head, held.head);
    assert_eq!(current.agent_id, held.agent_id);
    let resumes = h.db.rounds_for_run_kind(&id, "pr_resume").await.unwrap();
    assert_eq!(resumes.len(), 1, "{resumes:?}");
    assert_eq!(resumes[0].attempt, 3);
    assert_eq!(h.db.retry_counts(&id).await.unwrap().revisions, 2);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn review_bounce_stops_after_three_rounds_and_escalate_never_bounces() {
    // Part A: Fourth `changes` verdict stops in `needs_you` instead of looping endlessly.
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let cancel = CancellationToken::new();
    let changes_verdict = json!({
        "verdict": "changes",
        "findings": [{
            "severity": "major",
            "file": "src/lib.rs",
            "line": 7,
            "summary": "Still missing edge-case check."
        }],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "Tests intact."
        },
        "within_task_scope": true
    });
    for _ in 0..4 {
        h.paseo.push_verdict(changes_verdict.clone());
    }

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // Four ticks per attempt, including the initial implementation.
    for _ in 0..16 {
        let _ = h.controller.run_tick(cancel.clone(), true).await.unwrap();
    }
    let stopped =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(stopped.stage, "needs_you");
    assert_eq!(stopped.attempt, 4);
    let response =
        h.db.read_handle()
            .recent_runs_with_limits(1, None, h.db.now(), h.controller.config().limits)
            .await
            .unwrap();
    assert!(response.runs[0].can_retry);
    assert_eq!(response.runs[0].fix_round, 3);
    assert_eq!(response.runs[0].attempt_label, "fix round 3/3");
    assert!(stopped.summary.contains("Still missing edge-case check."));
    {
        let prompts = h.paseo.coder_prompts.lock().unwrap();
        assert_eq!(prompts.len(), 4);
        for i in 1..=3 {
            assert!(prompts[i].contains(&format!("bounded revision round {i}/3")));
        }
    }
    close_writer(h.writer).await;

    // Part B: `escalate` (including `pass` with `decisions_honored: false`) never bounces.
    let h2 = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let _ = h2
        .controller
        .handle_rpc(json!({
            "action": "reply",
            "issue_id": 92,
            "content": "Keep API backwards-compatible."
        }))
        .await
        .unwrap();
    h2.paseo.push_verdict(json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "ok"
        },
        "within_task_scope": true,
        "decisions_honored": false
    }));

    let queued2 = h2
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id2 = queued2["run_id"].as_str().unwrap().to_owned();
    for _ in 0..4 {
        let _ = h2.controller.run_tick(cancel.clone(), true).await.unwrap();
    }
    let escalated = h2
        .db
        .read_handle()
        .run_by_id(&run_id2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(escalated.stage, "needs_you");
    assert_eq!(escalated.attempt, 1);
    assert!(escalated
        .summary
        .contains("Resolved owner decisions were not fully reflected"));
    assert_eq!(h2.paseo.coder_prompts.lock().unwrap().len(), 1);
    close_writer(h2.writer).await;
}

#[tokio::test]
async fn land_queue_promotes_pr_verify_receipt_without_rerunning_verifier() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-666",
        Some(&initial_main),
        "src/widget.rs",
        "pub fn widget() -> i32 { 42 }\n",
        "feat: add widget",
    );
    let expected_tree = git_stdout(&h.bare_repo, &["rev-parse", &format!("{pr_head}^{{tree}}")]);
    register_open_pr(&h.github, 666, "feat/pr-666", &pr_head);

    // 1. Run standalone `order-up-pr verify` (`pr_verify` RPC) before queueing.
    let started = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 666
        }))
        .await
        .unwrap();
    assert_eq!(started["status"], "started");
    h.controller.drain_pr_verify_tasks().await;

    let calls_after_verify = h.verifier.calls.lock().unwrap().len();
    assert!(
        calls_after_verify >= 1,
        "standalone pr_verify must invoke the verifier when no receipt exists"
    );

    let receipts =
        h.db.read_handle()
            .list_verification_receipts(Some("example/demo"), Some(&expected_tree), Some(666), 10)
            .await
            .unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].base_sha, initial_main);
    assert_eq!(receipts[0].tree_sha, expected_tree);
    assert_eq!(
        receipts[0].source,
        order_up_core::land_queue::VerificationReceiptSource::PrVerify
    );
    assert_eq!(
        receipts[0].tier,
        order_up_core::land_queue::VerificationTier::Pr
    );

    // 2. Re-running `pr_verify` on the exact same tree reuses the receipt with zero verifier calls.
    let rerun = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 666
        }))
        .await
        .unwrap();
    assert_eq!(rerun["status"], "started");
    h.controller.drain_pr_verify_tasks().await;
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        calls_after_verify,
        "repeat pr_verify on exact matching tree must reuse existing receipt"
    );

    // 3. Queue PR #666 into Land Queue while `main` is unchanged: must promote receipt with 0 extra verifier calls.
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 666
        }))
        .await
        .unwrap();
    assert_eq!(queued["status"], "queued");

    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 1);
    assert_eq!(report.land_dequeued, 0);
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        calls_after_verify,
        "Land Queue must promote exact verified receipt without re-running verifier"
    );

    let merged = h.github.merged_prs.lock().unwrap().clone();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].0, 666);
    assert_eq!(merged[0].1, pr_head);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_receipt_promotion_fails_closed_on_base_drift() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-667",
        Some(&initial_main),
        "src/widget.rs",
        "pub fn widget() -> i32 { 7 }\n",
        "feat: widget",
    );
    register_open_pr(&h.github, 667, "feat/pr-667", &pr_head);

    // Pre-verify against `initial_main`.
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 667
        }))
        .await
        .unwrap();
    h.controller.drain_pr_verify_tasks().await;
    let calls_after_verify = h.verifier.calls.lock().unwrap().len();
    assert!(calls_after_verify >= 1);

    // Advance `main` so base & rebased tree drift.
    let moved_main = push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "OTHER.md",
        "main moved\n",
        "docs: advance main",
    );

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 667
        }))
        .await
        .unwrap();
    assert_eq!(queued["status"], "queued");

    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 1);
    assert!(
        h.verifier.calls.lock().unwrap().len() > calls_after_verify,
        "Land Queue must NOT promote stale receipt after base branch drifted"
    );

    let receipts =
        h.db.read_handle()
            .list_verification_receipts(Some("example/demo"), None, Some(667), 10)
            .await
            .unwrap();
    assert_eq!(receipts.len(), 2);
    assert_eq!(receipts[0].base_sha, moved_main);
    assert_eq!(
        receipts[0].source,
        order_up_core::land_queue::VerificationReceiptSource::LandQueue
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_receipt_promotion_fails_closed_on_policy_hash_drift() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-668",
        Some(&initial_main),
        "src/widget.rs",
        "pub fn widget() -> i32 { 9 }\n",
        "feat: widget 9",
    );
    let tree_sha = git_stdout(&h.bare_repo, &["rev-parse", &format!("{pr_head}^{{tree}}")]);
    register_open_pr(&h.github, 668, "feat/pr-668", &pr_head);

    let raw_projects = std::fs::read_to_string(h._tmp.path().join("projects.toml")).unwrap();
    let registry = order_up_core::config::ProjectRegistry::from_toml_str(&raw_projects).unwrap();
    let profile = registry.targets.get("demo").unwrap();

    // Seed a receipt matching base/tree/profile but with a stale `policy_hash`.
    h.db.record_verification_receipt(order_up_db::RecordVerificationReceiptRequest {
        target_id: "demo".to_owned(),
        repository: "example/demo".to_owned(),
        base_sha: initial_main.clone(),
        commit_sha: pr_head.clone(),
        tree_sha: tree_sha.clone(),
        policy_hash: "stale-policy-digest".to_owned(),
        profile_hash: profile.digest(),
        tier: order_up_core::land_queue::VerificationTier::Pr,
        source: order_up_core::land_queue::VerificationReceiptSource::PrVerify,
        patch_id: None,
        changed_paths: vec!["src/widget.rs".to_owned()],
        passed_stages: vec!["test".to_owned()],
        scope_json: "{}".to_owned(),
        run_id: None,
        pr_number: Some(668),
    })
    .await
    .unwrap();

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 668
        }))
        .await
        .unwrap();
    assert_eq!(queued["status"], "queued");

    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 1);
    assert!(
        !h.verifier.calls.lock().unwrap().is_empty(),
        "Land Queue must NOT promote receipt with mismatched policy_hash"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_receipt_promotion_clears_stale_batch_id_without_livelock() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-669",
        Some(&initial_main),
        "src/widget.rs",
        "pub fn widget_batch() -> i32 { 11 }\n",
        "feat: batch returned widget",
    );
    register_open_pr(&h.github, 669, "feat/pr-669", &pr_head);

    // Pre-verify to mint a valid `pr_verify` receipt.
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 669
        }))
        .await
        .unwrap();
    h.controller.drain_pr_verify_tasks().await;
    let calls_after_verify = h.verifier.calls.lock().unwrap().len();
    assert!(calls_after_verify >= 1);

    // Queue PR #669 and tag it with a stale `batch_id` (simulating a batch-returned entry
    // with no `land_batch_waiting_receipt` row).
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 669
        }))
        .await
        .unwrap();
    let entry_id = queued["entry"]["id"].as_i64().unwrap();
    h.db.update_land_queue_state(order_up_db::UpdateLandQueueStateRequest {
        id: entry_id,
        state: LandQueueState::Queued,
        rebased_head: None,
        patch_id: None,
        reason: Some("Returned from prior batch.".to_owned()),
        failing_checks: None,
        batch_id: Some(Some("stale-batch-1234".to_owned())),
        failure_card: None,
    })
    .await
    .unwrap();

    // Receipt promotion must clear `updated.batch_id` and merge cleanly in one tick (no livelock).
    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 1);
    assert_eq!(report.land_dequeued, 0);
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        calls_after_verify,
        "stale batch_id must not cause livelock or redundant verification"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_receipt_promotion_refuses_protected_paths_even_if_seeded() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    // Modify a protected path (`AGENTS.md`).
    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-670-protected",
        Some(&initial_main),
        "AGENTS.md",
        "# policy edit\n",
        "docs: edit AGENTS.md",
    );
    let tree_sha = git_stdout(&h.bare_repo, &["rev-parse", &format!("{pr_head}^{{tree}}")]);
    register_open_pr(&h.github, 670, "feat/pr-670-protected", &pr_head);

    // `pr_verify` must refuse protected-path diffs fail-closed without calling verifier or minting a receipt.
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 670
        }))
        .await
        .unwrap();
    h.controller.drain_pr_verify_tasks().await;
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        0,
        "pr_verify must refuse protected-path diffs before running verifier"
    );
    assert!(h
        .db
        .read_handle()
        .list_verification_receipts(Some("example/demo"), None, Some(670), 10)
        .await
        .unwrap()
        .is_empty());

    // Even if a receipt matching the exact base/tree/policy/profile were present in SQLite,
    // Land Queue must refuse to promote a protected-path diff and still invoke the verifier.
    let raw_projects = std::fs::read_to_string(h._tmp.path().join("projects.toml")).unwrap();
    let registry = order_up_core::config::ProjectRegistry::from_toml_str(&raw_projects).unwrap();
    let profile = registry.targets.get("demo").unwrap();
    let policy = order_up_controller::stages::plan_from_repo_with_fallback(
        &order_up_adapters::command::TokioCommandRunner::new(),
        &h.bare_repo,
        &initial_main,
        None,
        None,
    )
    .await
    .unwrap();
    h.db.record_verification_receipt(order_up_db::RecordVerificationReceiptRequest {
        target_id: "demo".to_owned(),
        repository: "example/demo".to_owned(),
        base_sha: initial_main.clone(),
        commit_sha: pr_head.clone(),
        tree_sha,
        policy_hash: policy.hash,
        profile_hash: profile.digest(),
        tier: order_up_core::land_queue::VerificationTier::Pr,
        source: order_up_core::land_queue::VerificationReceiptSource::Pipeline,
        patch_id: None,
        changed_paths: vec!["AGENTS.md".to_owned()],
        passed_stages: vec!["test".to_owned()],
        scope_json: "{}".to_owned(),
        run_id: None,
        pr_number: Some(670),
    })
    .await
    .unwrap();

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 670
        }))
        .await
        .unwrap();
    assert_eq!(queued["status"], "queued");

    let _ = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert!(
        !h.verifier.calls.lock().unwrap().is_empty(),
        "Land Queue must NEVER promote a receipt for a protected-path diff"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_receipt_promotion_fails_closed_on_profile_hash_drift() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-671",
        Some(&initial_main),
        "src/widget.rs",
        "pub fn widget_prof() -> i32 { 12 }\n",
        "feat: widget profile drift",
    );
    let tree_sha = git_stdout(&h.bare_repo, &["rev-parse", &format!("{pr_head}^{{tree}}")]);
    register_open_pr(&h.github, 671, "feat/pr-671", &pr_head);

    let policy = order_up_controller::stages::plan_from_repo_with_fallback(
        &order_up_adapters::command::TokioCommandRunner::new(),
        &h.bare_repo,
        &initial_main,
        None,
        None,
    )
    .await
    .unwrap();
    h.db.record_verification_receipt(order_up_db::RecordVerificationReceiptRequest {
        target_id: "demo".to_owned(),
        repository: "example/demo".to_owned(),
        base_sha: initial_main,
        commit_sha: pr_head,
        tree_sha,
        policy_hash: policy.hash,
        profile_hash: "stale-profile-digest".to_owned(),
        tier: order_up_core::land_queue::VerificationTier::Pr,
        source: order_up_core::land_queue::VerificationReceiptSource::PrVerify,
        patch_id: None,
        changed_paths: vec!["src/widget.rs".to_owned()],
        passed_stages: vec!["test".to_owned()],
        scope_json: "{}".to_owned(),
        run_id: None,
        pr_number: Some(671),
    })
    .await
    .unwrap();

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 671
        }))
        .await
        .unwrap();
    assert_eq!(queued["status"], "queued");

    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 1);
    assert!(
        !h.verifier.calls.lock().unwrap().is_empty(),
        "Land Queue must NOT promote receipt with mismatched profile_hash"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn pr_verify_failure_mints_no_receipt_and_enforces_hold_and_base_branch() {
    // Failing verifier must NOT mint a receipt.
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, false).await;
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-672",
        Some(&initial_main),
        "src/widget.rs",
        "pub fn broken() -> i32 { 0 }\n",
        "feat: broken widget",
    );
    register_open_pr(&h.github, 672, "feat/pr-672", &pr_head);

    let started = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 672
        }))
        .await
        .unwrap();
    assert_eq!(started["status"], "started");
    h.controller.drain_pr_verify_tasks().await;
    assert!(!h.verifier.calls.lock().unwrap().is_empty());
    assert!(
        h.db.read_handle()
            .list_verification_receipts(Some("example/demo"), None, Some(672), 10)
            .await
            .unwrap()
            .is_empty(),
        "failed pr_verify must never mint a verification receipt"
    );

    // Non-default base branch must be rejected.
    register_stack_child(&h.github, 673, "feat/stacked", "feat/pr-672", &pr_head);
    let err_base = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 673
        }))
        .await
        .unwrap_err();
    assert!(
        err_base.to_string().contains("enrolled default branch"),
        "unexpected error: {err_base:#}"
    );

    // Execution hold must refuse new `pr_verify` jobs.
    h.db.set_setting(
        "execution_hold".to_owned(),
        json!({ "enabled": true, "reason": "maintenance window" }),
    )
    .await
    .unwrap();
    let err_hold = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 672
        }))
        .await
        .unwrap_err();
    assert!(
        err_hold.to_string().contains("execution is on hold"),
        "unexpected error: {err_hold:#}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn pipeline_captures_token_cost_and_advisory_efficiency_without_blocking() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    *h.paseo.inspect_usage.lock().unwrap() = Some(order_up_adapters::paseo::SessionUsage {
        input_tokens: 72_000,
        output_tokens: 3_100,
        cached_tokens: 61_000,
        cache_write_tokens: 4_000,
        total_tokens: 140_100,
        cost_usd: 0.34,
    });
    *h.paseo.agent_log_items.lock().unwrap() = vec![
        json!({"type": "tool_call", "name": "read_file", "status": "ok", "detail": {"path": "src/lib.rs"}}),
        json!({"type": "tool_call", "name": "read_file", "status": "ok", "detail": {"path": "src/lib.rs"}}),
        json!({"type": "tool_call", "name": "read_file", "status": "ok", "detail": {"path": "src/lib.rs"}}),
        json!({"type": "tool_call", "name": "Bash", "status": "error", "error": "cargo test failed"}),
    ];
    *h.paseo.review_verdict.lock().unwrap() = Some(json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "Tests intact."
        },
        "within_task_scope": true,
        "efficiency": {
            "rating": "wasteful",
            "summary": "Coder re-read src/lib.rs three times before editing.",
            "suggestions": [
                {
                    "category": "agents_md",
                    "target": "AGENTS.md",
                    "summary": "Trim always-loaded build instructions and move cargo recipes to .agents/skills/rust.",
                    "estimated_impact": "high",
                    "rule_ref": "AGENTS.md#context-budget",
                    "deterministic_check_candidate": false
                },
                {
                    "category": "verifier_gate",
                    "target": "order-up-verifier",
                    "summary": "Fail fast on unformatted Rust before full test suite.",
                    "estimated_impact": "medium",
                    "rule_ref": null,
                    "deterministic_check_candidate": true
                }
            ]
        }
    }));

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let cancel = CancellationToken::new();
    // 1. queued -> coding
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    // 2. coding (idle) -> snapshot usage -> packaging -> verification_queued
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    // 3. verification_queued -> review_queued
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    // Seed a prior failed full-verification round to verify `prior_gate_failures=1` reaches the review prompt.
    h.db.record_round(order_up_db::RecordRoundRequest {
        run_id: run_id.clone(),
        attempt: 1,
        round: 0,
        kind: "full".to_owned(),
        head: None,
        started: "2026-12-12T19:58:00+00:00".to_owned(),
        finished: Some("2026-12-12T19:59:00+00:00".to_owned()),
        outcome: Some("fail".to_owned()),
        detail: Some("clippy".to_owned()),
        reviewer_provider: None,
    })
    .await
    .unwrap();
    // 4. review_queued -> reviewing -> ready (must NOT block despite efficiency rating == "wasteful")
    h.controller.run_tick(cancel.clone(), true).await.unwrap();

    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        run.stage, "ready",
        "advisory efficiency rating must never block a sound diff: {}",
        run.summary
    );

    // Review prompt must include both the lockfile-excluded diff command and the cost brief.
    let review_prompts = h.paseo.review_prompts.lock().unwrap().clone();
    assert_eq!(review_prompts.len(), 1);
    let rp = &review_prompts[0];
    assert!(rp.contains("git diff --stat"), "prompt: {rp}");
    assert!(rp.contains(":(exclude)Cargo.lock"), "prompt: {rp}");
    assert!(
        rp.contains("Execution & token cost summary"),
        "prompt: {rp}"
    );
    assert!(rp.contains("prior_gate_failures=1"), "prompt: {rp}");
    assert!(
        rp.contains("input=72000, cached=61000, output=3100"),
        "prompt: {rp}"
    );
    assert!(
        rp.contains("calls=4, errors=1, repeated_file_reads=2"),
        "prompt: {rp}"
    );
    assert!(rp.contains("`src/lib.rs`(3)"), "prompt: {rp}");

    // Both coder (`implement`) and reviewer (`review`) usage rows were persisted.
    let usage_rows = h.db.run_session_usage(&run.id, run.attempt).await.unwrap();
    assert_eq!(usage_rows.len(), 2);
    let coder_row = usage_rows.iter().find(|r| r.role == "implement").unwrap();
    assert_eq!(coder_row.input_tokens, 72_000);
    assert_eq!(coder_row.repeated_file_reads, 2);
    assert_eq!(coder_row.tool_calls, 4);
    assert_eq!(coder_row.tool_errors, 1);
    assert!(coder_row.files_changed >= 1);
    assert_eq!(coder_row.duration_secs, Some(90));

    let review_row = usage_rows.iter().find(|r| r.role == "review").unwrap();
    assert_eq!(review_row.input_tokens, 72_000);
    assert_eq!(
        review_row.efficiency_rating,
        Some(order_up_core::usage::EfficiencyRating::Wasteful)
    );
    assert_eq!(review_row.efficiency_suggestions, 2);

    // Efficiency suggestions flowed into `work_lessons` and `ConsolidationBrief` Section 5.
    let brief =
        h.db.build_consolidation_brief(Some("demo"), 50)
            .await
            .unwrap();
    assert_eq!(brief.efficiency_suggestion_count, 1);
    assert_eq!(brief.deterministic_candidate_count, 1);
    assert!(brief
        .markdown
        .contains("## 5. Token-efficiency & agent-setup suggestions"));
    assert!(brief
        .markdown
        .contains("Trim always-loaded build instructions"));
    assert!(brief.markdown.contains("Fail fast on unformatted Rust"));

    close_writer(h.writer).await;
}

/// Seeds a multi-crate Cargo workspace (`pkg-a`, `pkg-b` depending on `pkg-a`, and independent
/// `pkg-c`) into the test harness bare repository's `main` branch and returns the new `main` SHA.
fn seed_workspace_crates_on_main(bare: &Path) -> String {
    let work = TempDir::new().unwrap();
    git_cmd(
        work.path(),
        &["clone", "-q", bare.to_str().unwrap(), "repo"],
    );
    let repo = work.path().join("repo");
    git_cmd(&repo, &["config", "user.name", "Tester"]);
    git_cmd(&repo, &["config", "user.email", "tester@example.com"]);
    git_cmd(&repo, &["config", "commit.gpgsign", "false"]);
    git_cmd(&repo, &["checkout", "-q", "main"]);

    std::fs::write(
        repo.join("Cargo.toml"),
        "[workspace]\nmembers = [\"crates/*\"]\nresolver = \"2\"\n",
    )
    .unwrap();
    for (dir, toml, lib) in [
        (
            "crates/a",
            "[package]\nname = \"pkg-a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
            "pub fn a() -> i32 { 1 }\n",
        ),
        (
            "crates/b",
            "[package]\nname = \"pkg-b\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\npkg-a = { path = \"../a\" }\n",
            "pub fn b() -> i32 { pkg_a::a() + 1 }\n",
        ),
        (
            "crates/c",
            "[package]\nname = \"pkg-c\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
            "pub fn c() -> i32 { 3 }\n",
        ),
    ] {
        let d = repo.join(dir).join("src");
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(repo.join(dir).join("Cargo.toml"), toml).unwrap();
        std::fs::write(d.join("lib.rs"), lib).unwrap();
    }
    git_cmd(&repo, &["add", "."]);
    git_cmd(
        &repo,
        &["commit", "-q", "-m", "chore: seed cargo workspace"],
    );
    let sha = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git_cmd(&repo, &["push", "-q", "origin", "HEAD:refs/heads/main"]);
    sha
}

const WORKSPACE_SCOPED_MANIFEST: &str = r#"version = 2

[scope]
cargo_workspace = true
ignore = ["docs/**", "*.md"]
escalate_all = ["flake.nix"]

[stages.test]
name = "Workspace tests"
trigger = ["verification"]
argv = ["true"]
paths = ["crates/**", "Cargo.toml", "Cargo.lock"]

[stages.ui]
name = "UI tests"
trigger = ["verification"]
argv = ["true"]
paths = ["ui/**"]
"#;

#[tokio::test]
async fn land_queue_delta_carry_promotes_disjoint_workspace_crate_without_reverify() {
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        Some(WORKSPACE_SCOPED_MANIFEST),
    )
    .await;
    let base0 = seed_workspace_crates_on_main(&h.bare_repo);

    // PR #701 touches `pkg-b` only.
    let pr_head0 = push_file_commit(
        &h.bare_repo,
        "feat/pr-701",
        Some(&base0),
        "crates/b/src/lib.rs",
        "pub fn b() -> i32 { pkg_a::a() + 42 }\n",
        "feat(b): update b",
    );
    let tree0 = git_stdout(
        &h.bare_repo,
        &["rev-parse", &format!("{pr_head0}^{{tree}}")],
    );
    register_open_pr(&h.github, 701, "feat/pr-701", &pr_head0);

    // 1. Pre-verify PR #701 at `base0` -> mints receipt with full `ResolvedScope` + records phase telemetry.
    let _ = h
        .controller
        .handle_rpc(json!({
            "action": "pr_verify",
            "repository": "example/demo",
            "pr_number": 701
        }))
        .await
        .unwrap();
    h.controller.drain_pr_verify_tasks().await;
    let calls_after_verify = h.verifier.calls.lock().unwrap().len();
    assert_eq!(calls_after_verify, 1);

    let telemetry_after_pr_verify =
        h.db.read_handle()
            .list_phase_telemetry(Some("demo"), None, Some(701), 20)
            .await
            .unwrap();
    assert!(
        telemetry_after_pr_verify.iter().any(|r| {
            r.stage_key == "test"
                && r.outcome == order_up_core::land_queue::PhaseTelemetryOutcome::Passed
        }),
        "expected passed `test` phase telemetry: {telemetry_after_pr_verify:?}"
    );
    assert!(
        telemetry_after_pr_verify.iter().any(|r| {
            r.stage_key == "ui"
                && r.outcome == order_up_core::land_queue::PhaseTelemetryOutcome::Skipped
        }),
        "expected skipped `ui` phase telemetry: {telemetry_after_pr_verify:?}"
    );

    // 2. Advance `main` on completely disjoint crate `pkg-c`.
    let base1 = push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "crates/c/src/lib.rs",
        "pub fn c() -> i32 { 99 }\n",
        "feat(c): independent main move",
    );

    // 3. Queue & advance PR #701: Land Queue rebases onto `base1` and carries the receipt with 0 verifier calls!
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 701
        }))
        .await
        .unwrap();
    assert_eq!(queued["status"], "queued");

    let report = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(report.land_merged, 1);
    assert_eq!(report.land_dequeued, 0);
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        calls_after_verify,
        "Land Queue delta --carry MUST promote disjoint crate rebase without re-running verifier"
    );

    // Carried receipt persisted on `(base1, new_tree)` with explicit carry audit metadata.
    let receipts =
        h.db.read_handle()
            .list_verification_receipts(Some("example/demo"), None, Some(701), 10)
            .await
            .unwrap();
    assert_eq!(receipts.len(), 2);
    assert_eq!(receipts[0].base_sha, base1);
    assert_eq!(
        receipts[0].tier,
        order_up_core::land_queue::VerificationTier::Pr,
        "carried verification receipts must always record VerificationTier::Pr"
    );
    assert_eq!(
        receipts[0].carry_from_base_sha.as_deref(),
        Some(base0.as_str())
    );
    assert_eq!(
        receipts[0].carry_from_tree_sha.as_deref(),
        Some(tree0.as_str())
    );
    assert!(receipts[0].scope_json.contains("carry_from_base_sha"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_delta_carry_fails_closed_on_rdep_escalation_truncation_policy_and_protected() {
    // Subcase 1: overlapping transitive rdep (`main` modifies `pkg-a` which `pkg-b` depends on) -> MUST re-verify.
    {
        let h = setup_harness_custom(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            Some(WORKSPACE_SCOPED_MANIFEST),
        )
        .await;
        let base0 = seed_workspace_crates_on_main(&h.bare_repo);
        let pr_head = push_file_commit(
            &h.bare_repo,
            "feat/pr-702",
            Some(&base0),
            "crates/b/src/lib.rs",
            "pub fn b() -> i32 { pkg_a::a() + 2 }\n",
            "feat(b): tweak",
        );
        register_open_pr(&h.github, 702, "feat/pr-702", &pr_head);
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "pr_verify", "repository": "example/demo", "pr_number": 702}),
            )
            .await
            .unwrap();
        h.controller.drain_pr_verify_tasks().await;
        let calls_before = h.verifier.calls.lock().unwrap().len();

        let _base1 = push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "crates/a/src/lib.rs",
            "pub fn a() -> i32 { 10 }\n",
            "feat(a): upstream change",
        );
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "land_queue_add", "repository": "example/demo", "pr_number": 702}),
            )
            .await
            .unwrap();
        let report = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(report.land_merged, 1);
        assert!(
            h.verifier.calls.lock().unwrap().len() > calls_before,
            "overlapping rdep on main MUST fail closed and re-verify"
        );
        close_writer(h.writer).await;
    }

    // Subcase 2: escalated `moved_scope` (`Cargo.lock` changed on `main`) -> MUST re-verify.
    {
        let h = setup_harness_custom(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            Some(WORKSPACE_SCOPED_MANIFEST),
        )
        .await;
        let base0 = seed_workspace_crates_on_main(&h.bare_repo);
        let pr_head = push_file_commit(
            &h.bare_repo,
            "feat/pr-703",
            Some(&base0),
            "crates/b/src/lib.rs",
            "pub fn b() -> i32 { pkg_a::a() + 3 }\n",
            "feat(b): tweak 3",
        );
        register_open_pr(&h.github, 703, "feat/pr-703", &pr_head);
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "pr_verify", "repository": "example/demo", "pr_number": 703}),
            )
            .await
            .unwrap();
        h.controller.drain_pr_verify_tasks().await;
        let calls_before = h.verifier.calls.lock().unwrap().len();

        let _base1 = push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "Cargo.lock",
            "# lock bump\n",
            "chore: bump lockfile",
        );
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "land_queue_add", "repository": "example/demo", "pr_number": 703}),
            )
            .await
            .unwrap();
        let report = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(report.land_merged, 1);
        assert!(
            h.verifier.calls.lock().unwrap().len() > calls_before,
            "Cargo.lock escalation on main MUST fail closed and re-verify"
        );
        close_writer(h.writer).await;
    }

    // Subcase 3: truncated `scope_json` -> MUST re-verify.
    {
        let h = setup_harness_custom(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            Some(WORKSPACE_SCOPED_MANIFEST),
        )
        .await;
        let base0 = seed_workspace_crates_on_main(&h.bare_repo);
        let pr_head = push_file_commit(
            &h.bare_repo,
            "feat/pr-704",
            Some(&base0),
            "crates/b/src/lib.rs",
            "pub fn b() -> i32 { pkg_a::a() + 4 }\n",
            "feat(b): tweak 4",
        );
        let tree0 = git_stdout(&h.bare_repo, &["rev-parse", &format!("{pr_head}^{{tree}}")]);
        register_open_pr(&h.github, 704, "feat/pr-704", &pr_head);

        let raw_projects = std::fs::read_to_string(h._tmp.path().join("projects.toml")).unwrap();
        let registry =
            order_up_core::config::ProjectRegistry::from_toml_str(&raw_projects).unwrap();
        let profile = registry.targets.get("demo").unwrap();
        let policy = order_up_controller::stages::parse_manifest(
            Some(WORKSPACE_SCOPED_MANIFEST),
            None,
            Some(order_up_controller::stages::MANIFEST),
            None,
            None,
        )
        .unwrap();
        h.db.record_verification_receipt(order_up_db::RecordVerificationReceiptRequest {
            target_id: "demo".to_owned(),
            repository: "example/demo".to_owned(),
            base_sha: base0.clone(),
            commit_sha: pr_head.clone(),
            tree_sha: tree0,
            policy_hash: policy.hash,
            profile_hash: profile.digest(),
            tier: order_up_core::land_queue::VerificationTier::Pr,
            source: order_up_core::land_queue::VerificationReceiptSource::PrVerify,
            patch_id: None,
            changed_paths: vec!["crates/b/src/lib.rs".to_owned()],
            passed_stages: vec!["test".to_owned()],
            scope_json:
                r#"{"tier":"scoped","escalated":false,"ignored_only":false,"truncated":true}"#
                    .to_owned(),
            run_id: None,
            pr_number: Some(704),
        })
        .await
        .unwrap();

        let _base1 = push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "crates/c/src/lib.rs",
            "pub fn c() -> i32 { 77 }\n",
            "feat(c): disjoint move",
        );
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "land_queue_add", "repository": "example/demo", "pr_number": 704}),
            )
            .await
            .unwrap();
        let report = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(report.land_merged, 1);
        assert!(
            !h.verifier.calls.lock().unwrap().is_empty(),
            "truncated scope_json MUST fail closed and re-verify"
        );
        close_writer(h.writer).await;
    }

    // Subcase 4: policy_digest mismatch (`.order-up.toml` changed on `main`) + protected path touched -> MUST re-verify.
    {
        let h = setup_harness_custom(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            Some(WORKSPACE_SCOPED_MANIFEST),
        )
        .await;
        let base0 = seed_workspace_crates_on_main(&h.bare_repo);
        let pr_head = push_file_commit(
            &h.bare_repo,
            "feat/pr-705",
            Some(&base0),
            "crates/b/src/lib.rs",
            "pub fn b() -> i32 { pkg_a::a() + 5 }\n",
            "feat(b): tweak 5",
        );
        register_open_pr(&h.github, 705, "feat/pr-705", &pr_head);
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "pr_verify", "repository": "example/demo", "pr_number": 705}),
            )
            .await
            .unwrap();
        h.controller.drain_pr_verify_tasks().await;
        let calls_before = h.verifier.calls.lock().unwrap().len();

        let updated_manifest = format!(
            "{WORKSPACE_SCOPED_MANIFEST}\n[stages.extra]\nname = \"Extra\"\ntrigger = [\"scheduled\"]\nargv = [\"true\"]\n"
        );
        let _base1 = push_file_commit(
            &h.bare_repo,
            "main",
            None,
            ".order-up.toml",
            &updated_manifest,
            "chore: update verification policy",
        );
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "land_queue_add", "repository": "example/demo", "pr_number": 705}),
            )
            .await
            .unwrap();
        let report = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(report.land_merged, 1);
        assert!(
            h.verifier.calls.lock().unwrap().len() > calls_before,
            "policy_digest drift / protected path on main MUST fail closed and re-verify"
        );
        close_writer(h.writer).await;
    }

    // Subcase 5: merge conflict -> dequeued as Conflict, never promoted.
    {
        let h = setup_harness_custom(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::new(true),
            Some(WORKSPACE_SCOPED_MANIFEST),
        )
        .await;
        let base0 = seed_workspace_crates_on_main(&h.bare_repo);
        let pr_head = push_file_commit(
            &h.bare_repo,
            "feat/pr-706",
            Some(&base0),
            "crates/b/src/lib.rs",
            "pub fn b() -> i32 { pkg_a::a() + 600 }\n",
            "feat(b): 600",
        );
        register_open_pr(&h.github, 706, "feat/pr-706", &pr_head);
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "pr_verify", "repository": "example/demo", "pr_number": 706}),
            )
            .await
            .unwrap();
        h.controller.drain_pr_verify_tasks().await;
        let calls_before = h.verifier.calls.lock().unwrap().len();

        let _base1 = push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "crates/b/src/lib.rs",
            "pub fn b() -> i32 { pkg_a::a() + 999 }\n",
            "feat(b): conflicting main edit",
        );
        let _ = h
            .controller
            .handle_rpc(
                json!({"action": "land_queue_add", "repository": "example/demo", "pr_number": 706}),
            )
            .await
            .unwrap();
        let report = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(report.land_merged, 0);
        assert_eq!(report.land_dequeued, 1);
        assert_eq!(h.verifier.calls.lock().unwrap().len(), calls_before);
        close_writer(h.writer).await;
    }
}

const NIGHTLY_AUTO_FIX_MANIFEST: &str = r#"version = 2

[stages.flake-check]
name = "Full suite"
trigger = ["scheduled"]
argv = ["true"]
"#;

async fn nightly_auto_fix_harness(opt_in: bool) -> TestHarness {
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(false),
        Some(NIGHTLY_AUTO_FIX_MANIFEST),
    )
    .await;
    if opt_in {
        let file = h._tmp.path().join("projects.toml");
        let projects = std::fs::read_to_string(&file).unwrap();
        std::fs::write(
            file,
            format!("{projects}\n[targets.demo.nightly]\nauto_regression_fix = true\n"),
        )
        .unwrap();
    }
    h
}

async fn nightly_fix_runs(h: &TestHarness) -> Vec<order_up_core::model::RunRow> {
    h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
        .await
        .unwrap()
        .into_iter()
        .filter(|r| order_up_core::lessons::regression_fix_inputs(r.task_spec.as_deref()).is_some())
        .collect()
}

async fn reset_nightly_cadence(h: &TestHarness) {
    h.db.update_setting_atomic(
        order_up_core::nightly::NIGHTLY_SWEEP_SETTING_KEY.to_owned(),
        |_| Ok((json!({}), ())),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn nightly_sweep_queues_one_regression_fix_and_dedupes_next_sweep() {
    let h = nightly_auto_fix_harness(true).await;
    h.controller
        .run_nightly_sweep_now(CancellationToken::new())
        .await
        .unwrap();
    let runs = nightly_fix_runs(&h).await;
    assert_eq!(runs.len(), 1);
    let inputs =
        order_up_core::lessons::regression_fix_inputs(runs[0].task_spec.as_deref()).unwrap();
    assert_eq!(inputs.test, "billing::test_rounding");
    assert_eq!(inputs.workspace, ".");

    // Next sweep on the same main SHA must not queue a duplicate.
    reset_nightly_cadence(&h).await;
    h.controller
        .run_nightly_sweep_now(CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(nightly_fix_runs(&h).await.len(), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn nightly_sweep_skips_regression_fix_for_flaky_test() {
    let h = nightly_auto_fix_harness(true).await;
    seed_test_outcome(&h, "billing::test_rounding", "flaky").await;
    h.controller
        .run_nightly_sweep_now(CancellationToken::new())
        .await
        .unwrap();
    assert!(nightly_fix_runs(&h).await.is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn nightly_sweep_respects_older_nextest_flake_when_libtest_fails() {
    let h = nightly_auto_fix_harness(true).await;
    let flake = order_up_db::RecordTestOutcomeRequest {
        repository: "example/demo".to_owned(),
        test_name: "demo-bin billing::test_rounding".to_owned(),
        source: "test".to_owned(),
        outcome: "flaky".to_owned(),
        head: None,
        branch: None,
        run_id: None,
        detail_url: None,
        observed_at: order_up_core::format_utc_seconds(h.db.now() - time::Duration::days(1)),
    };
    h.db.record_test_outcomes(vec![flake.clone()])
        .await
        .unwrap();
    // Place the flake outside the most recent 500 observations, but inside
    // the window used to decide whether the Land Queue should retry.
    let later = order_up_db::RecordTestOutcomeRequest {
        test_name: "other::test".to_owned(),
        outcome: "pass".to_owned(),
        observed_at: order_up_core::format_utc_seconds(h.db.now()),
        ..flake
    };
    for _ in 0..8 {
        h.db.record_test_outcomes(vec![later.clone(); 64])
            .await
            .unwrap();
    }
    h.controller
        .run_nightly_sweep_now(CancellationToken::new())
        .await
        .unwrap();
    assert!(nightly_fix_runs(&h).await.is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn nightly_sweep_does_not_queue_regression_fix_by_default() {
    let h = nightly_auto_fix_harness(false).await;
    h.controller
        .run_nightly_sweep_now(CancellationToken::new())
        .await
        .unwrap();
    assert!(nightly_fix_runs(&h).await.is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn scheduled_nightly_runner_dispatches_full_tier_persists_state_exports_metrics_and_skips_inline(
) {
    let manifest = r#"version = 2

[stages.test]
name = "Workspace tests"
trigger = ["verification"]
argv = ["true"]

[stages.flake-check]
name = "Full NixOS VM flake checks"
trigger = ["extended", "scheduled", "pre-release"]
argv = ["true"]
"#;

    // 1. Passing scheduled sweep: skipped on `inline_steps == true`, dispatched on `inline_steps == false`.
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        Some(manifest),
    )
    .await;
    let main_head = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);

    // Inline tick MUST skip background nightly sweep.
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert!(
        h.verifier.calls.lock().unwrap().is_empty(),
        "inline_steps == true must NOT dispatch scheduled nightly sweep"
    );

    // Non-inline tick spawns single-flight `nightly_sweep_task`.
    h.controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();
    h.controller.drain_nightly_sweep_task().await;

    let calls = h.verifier.requests.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "expected 1 scheduled verifier invocation");
    assert_eq!(calls[0].phase, VerifierPhase::Scheduled);
    assert_eq!(calls[0].head, main_head);
    assert_eq!(calls[0].expected_stages, vec!["flake-check".to_owned()]);
    assert_eq!(
        calls[0].payload.get("tier").and_then(Value::as_str),
        Some("full"),
        "nightly runner must request tier=full (ORDER_UP_TIER=full)"
    );

    // Persisted pass state survives reload and prevents immediate re-run within 24h cadence.
    let saved = h.db.read_handle().nightly_sweep_state().await.unwrap();
    let demo = saved
        .targets
        .get("demo")
        .expect("demo nightly state persisted");
    assert_eq!(demo.status, order_up_core::nightly::NightlyStatus::Passed);
    assert_eq!(demo.head.as_deref(), Some(main_head.as_str()));
    assert_eq!(demo.stages, vec!["flake-check".to_owned()]);
    assert_eq!(demo.consecutive_failures, 0);
    assert_eq!(demo.total_runs, 1);
    assert_eq!(demo.total_failures, 0);

    h.controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();
    h.controller.drain_nightly_sweep_task().await;
    assert_eq!(
        h.verifier.calls.lock().unwrap().len(),
        1,
        "nightly runner must respect persisted 24h cadence and not re-run immediately"
    );

    // Verify Prometheus textfile metrics + phase telemetry recorded on pass.
    let prom_pass =
        order_up_controller::metrics_export::render_snapshot(&h.db.read_handle(), 1_700_000_000.0)
            .await
            .unwrap();
    assert!(
        prom_pass.contains("kitchen_nightly_last_status{target=\"demo\"} 1"),
        "{prom_pass}"
    );
    assert!(
        prom_pass.contains("kitchen_nightly_failures_total{target=\"demo\"} 0"),
        "{prom_pass}"
    );
    assert!(
        prom_pass.contains(
            "kitchen_verification_phase_duration_seconds_count{target=\"demo\",stage=\"flake-check\",phase=\"flake-check\"} 1"
        ),
        "{prom_pass}"
    );
    close_writer(h.writer).await;

    // 2. Failing scheduled sweep persists red status and exports failure Prometheus metrics.
    let h_fail = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(false),
        Some(manifest),
    )
    .await;
    let outcomes = h_fail
        .controller
        .run_nightly_sweep_now(CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcomes.len(), 1);
    assert!(matches!(
        outcomes[0],
        order_up_controller::nightly::NightlyTargetRunOutcome::Failed { ref failed_stage, .. }
            if failed_stage == "flake-check"
    ));

    let failed_state = h_fail.db.read_handle().nightly_sweep_state().await.unwrap();
    let failing = failed_state.failing_targets();
    assert_eq!(failing.len(), 1);
    assert_eq!(failing[0].target_id, "demo");
    assert_eq!(
        failing[0].status,
        order_up_core::nightly::NightlyStatus::Failed
    );
    assert_eq!(failing[0].failed_stage.as_deref(), Some("flake-check"));
    assert_eq!(failing[0].consecutive_failures, 1);
    assert_eq!(failing[0].total_failures, 1);

    let prom_fail = order_up_controller::metrics_export::render_snapshot(
        &h_fail.db.read_handle(),
        1_700_000_100.0,
    )
    .await
    .unwrap();
    assert!(
        prom_fail.contains("kitchen_nightly_last_status{target=\"demo\"} 0"),
        "{prom_fail}"
    );
    assert!(
        prom_fail.contains("kitchen_nightly_failures_total{target=\"demo\"} 1"),
        "{prom_fail}"
    );
    assert!(
        prom_fail.contains("kitchen_nightly_consecutive_failures{target=\"demo\"} 1"),
        "{prom_fail}"
    );
    assert!(
        prom_fail.contains("kitchen_nightly_last_run_timestamp_seconds{target=\"demo\"}"),
        "{prom_fail}"
    );

    close_writer(h_fail.writer).await;

    // 3. Verifier not ready or execution hold defers nightly sweep spawn and advances
    //    `next_nightly_check_unix` by 60s instead of polling every tick.
    let h_defer = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        Some(manifest),
    )
    .await;
    h_defer.verifier.probe_ready.store(false, Ordering::SeqCst);
    let before_unix = h_defer.db.now().unix_timestamp();
    h_defer
        .controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();
    h_defer.controller.drain_nightly_sweep_task().await;
    assert!(
        h_defer.verifier.calls.lock().unwrap().is_empty(),
        "nightly sweep must not spawn while verifier_ready() is false"
    );
    let deferred_next = h_defer
        .controller
        .next_nightly_check_unix()
        .await
        .expect("deferred tick must set next_nightly_check_unix");
    assert!(
        deferred_next >= before_unix + 60,
        "deferred nightly check must back off at least 60s (before={before_unix}, next={deferred_next})"
    );
    close_writer(h_defer.writer).await;
}

#[tokio::test]
async fn pipeline_persists_attempt_events_and_replays_passing_verifier_phases_on_restart() {
    let manifest = r#"
version = 2

[stages.rust-quick]
name = "Rust quick"
trigger = ["quick"]
argv = ["true"]
paths = ["src/**"]

[stages.rust-unit]
name = "Rust unit"
trigger = ["verification"]
argv = ["true"]
paths = ["src/**"]
"#;
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        Some(manifest),
    )
    .await;
    *h.paseo.agent_log_items.lock().unwrap() = vec![
        json!({
            "type": "tool_call",
            "id": "call-read-1",
            "name": "read_file",
            "status": "completed",
            "input": { "path": "src/lib.rs" }
        }),
        json!({
            "type": "tool_call",
            "id": "call-bash-2",
            "name": "bash",
            "status": "failed",
            "input": { "command": "cargo test" },
            "error": "1 test failed"
        }),
    ];

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let cancel = CancellationToken::new();
    // 1. queued -> coding
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    // 2. coding (idle) -> ingest attempt_events -> packaging -> verification_queued
    h.controller.run_tick(cancel.clone(), true).await.unwrap();

    let coder_events =
        h.db.list_attempt_events(&run_id, Some(1), 50)
            .await
            .unwrap();
    assert!(
        coder_events
            .iter()
            .any(|e| e.source == "paseo_tool" && e.source_event_id == "paseo:tool:call-read-1"),
        "expected coder tool_call event persisted in SQLite: {coder_events:?}"
    );
    assert!(
        coder_events
            .iter()
            .any(|e| e.source == "paseo_tool" && e.status.as_deref() == Some("fail")),
        "expected failing coder tool_call event persisted: {coder_events:?}"
    );

    // 3. verification_queued -> runs quick + verification -> review_queued
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "review_queued", "summary: {}", run.summary);
    let head = run.head.clone().expect("candidate head");
    let tree = run.tree.clone().expect("candidate tree");
    let stage_hash = run.stage_hash.clone().expect("stage_hash");

    assert_eq!(
        h.verifier.calls.lock().unwrap().clone(),
        vec![
            ("quick".to_owned(), vec!["rust-quick".to_owned()]),
            ("verification".to_owned(), vec!["rust-unit".to_owned()]),
        ]
    );
    let quick_receipts =
        h.db.list_verifier_stage_receipts(&run_id, &head, &tree, &stage_hash, "quick")
            .await
            .unwrap();
    assert_eq!(quick_receipts.len(), 1);
    assert_eq!(quick_receipts[0].outcome, "pass");
    let verif_receipts =
        h.db.list_verifier_stage_receipts(&run_id, &head, &tree, &stage_hash, "verification")
            .await
            .unwrap();
    assert_eq!(verif_receipts.len(), 1);
    assert_eq!(verif_receipts[0].outcome, "pass");

    // 4. Simulate controller restart after both phases passed: requeue to `verification_queued`
    // and verify BOTH phases replay from SQLite without invoking the verifier again.
    h.verifier.calls.lock().unwrap().clear();
    h.db.record_run_event(order_up_db::RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: "verification_queued".to_owned(),
        summary: "Simulated controller restart replay.".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let run_after_replay =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run_after_replay.stage, "review_queued");
    assert!(
        h.verifier.calls.lock().unwrap().is_empty(),
        "expected both quick and verification phases to replay without re-invoking verifier"
    );

    let markers =
        h.db.rounds_for_run_kind(&run_id, "coder_verification")
            .await
            .unwrap();
    assert_eq!(
        markers.len(),
        1,
        "replay must not issue a second execution marker"
    );
    assert_eq!(markers[0].outcome.as_deref(), Some("pass"));
    assert!(
        order_up_db::coder_history::has_execution_receipt(h.db.readers(), markers[0].id)
            .await
            .unwrap()
    );
    assert_eq!(markers[0].detail.as_deref(), Some(stage_hash.as_str()));
    let full = h.db.rounds_for_run_kind(&run_id, "full").await.unwrap();
    assert_eq!(full.len(), 2);
    assert!(full[0].id < markers[0].id && markers[0].id < full[1].id);

    // Stored verifier evidence remains intact after replay.
    let evidence = h.db.pr_evidence_records(&run_id, 1, &head).await.unwrap();
    assert!(
        evidence.verifier_result.is_some(),
        "expected persisted verifier_result to survive phase replay"
    );

    // Replay events were recorded in attempt_events.
    let all_events =
        h.db.list_attempt_events(&run_id, Some(1), 100)
            .await
            .unwrap();
    assert!(all_events.iter().any(|e| {
        e.source == "verifier"
            && e.tool_name.as_deref() == Some("quick")
            && e.status.as_deref() == Some("replayed")
    }));
    assert!(all_events.iter().any(|e| {
        e.source == "verifier"
            && e.tool_name.as_deref() == Some("verification")
            && e.status.as_deref() == Some("replayed")
    }));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn verify_failure_captures_local_checkpoint_and_retry_restores_worktree_with_recovery_brief()
{
    let manifest = r#"
version = 2

[stages.rust-quick]
name = "Rust quick"
trigger = ["quick"]
argv = ["true"]
paths = ["src/**"]

[stages.rust-unit]
name = "Rust unit"
trigger = ["verification"]
argv = ["true"]
paths = ["src/**"]
"#;
    // Attempt 1 fails verification so a `verify_fail` local_patch checkpoint is captured.
    let verifier = MockVerifier::new(false);
    let h = setup_harness_custom(CoderBehavior::AddFeatureAndTest, verifier, Some(manifest)).await;
    h.paseo.isolate(&h.state_dir);
    *h.paseo.agent_log_items.lock().unwrap() = vec![
        json!({
            "type": "tool_call",
            "id": "call-edit-1",
            "name": "edit_file",
            "status": "completed",
            "input": { "path": "src/lib.rs" }
        }),
        json!({
            "type": "assistant_message",
            "text": "Milestone.\n```order-up-checkpoint\n{\"completed_steps\":[\"implemented feature\"],\"verified_checks\":[\"cargo check\"],\"next_step\":\"fix failing unit test\"}\n```"
        }),
    ];

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let cancel = CancellationToken::new();
    // Attempt 1: queued -> coding -> packaging/verification_queued -> fails quick -> needs_you
    let (stage, _summary) = run_until_stage(&h, &run_id, "needs_you", 12).await;
    assert_eq!(stage, "needs_you");

    // Verify a `verify_fail` local_patch checkpoint was captured in SQLite.
    let cp =
        h.db.latest_run_checkpoint(&run_id, Some(1))
            .await
            .unwrap()
            .expect("verify_fail checkpoint captured");
    assert_eq!(cp.attempt, 1);
    assert_eq!(cp.trigger, "verify_fail");
    assert_eq!(cp.storage_kind, "local_patch");
    assert!(!cp.changed_paths.is_empty());

    // Queue retry (attempt 2).
    h.controller
        .handle_rpc(json!({"action": "retry", "run_id": run_id}))
        .await
        .unwrap();

    // Step queued -> coding on attempt 2: checkpoint should be verified, restored into
    // the isolated session, and summarized in attempt 2's coder prompt.
    h.controller.run_tick(cancel.clone(), true).await.unwrap();

    let cp_after =
        h.db.latest_run_checkpoint(&run_id, Some(1))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(cp_after.verification_status, "valid");

    let att2_repo = h.controller.pipeline_context().run_work_dir(&run_id, 2);
    assert!(git_stdout(&att2_repo, &["status", "--porcelain"]).is_empty());
    let pre_edit = h.paseo.coder_pre_edit_lib_rs.lock().unwrap().clone();
    assert_eq!(pre_edit.len(), 2);
    assert!(!pre_edit[0].contains("pub fn mul"));
    assert!(pre_edit[1].contains("pub fn mul"), "missing verified edits");

    let coder_prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    assert_eq!(
        coder_prompts.len(),
        2,
        "expected prompts for attempt 1 and 2"
    );
    let att2_prompt = &coder_prompts[1];
    assert!(
        att2_prompt.contains("Recovery checkpoint from attempt 1"),
        "att2_prompt: {att2_prompt}"
    );
    assert!(
        att2_prompt.contains("restored cleanly from verified checkpoint"),
        "att2_prompt: {att2_prompt}"
    );
    assert!(
        att2_prompt.contains("implemented feature"),
        "att2_prompt: {att2_prompt}"
    );
    assert!(
        att2_prompt.contains("fix failing unit test"),
        "att2_prompt: {att2_prompt}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_post_merge_prune_and_periodic_sweep_integrate_with_controller() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // Clone the isolated test bare repo into a local working checkout with linked worktrees.
    let local_repo = h._tmp.path().join("local-checkout");
    git_cmd(
        h._tmp.path(),
        &[
            "clone",
            h.bare_repo.to_str().unwrap(),
            local_repo.to_str().unwrap(),
        ],
    );
    git_cmd(&local_repo, &["config", "commit.gpgsign", "false"]);

    // Clean merged worktree (eligible for safe automated pruning).
    let wt_merged = h._tmp.path().join("wt-merged");
    git_cmd(
        &local_repo,
        &[
            "worktree",
            "add",
            "-b",
            "feat/already-merged",
            wt_merged.to_str().unwrap(),
            "main",
        ],
    );

    // Dirty worktree on merged base (must be skipped).
    let wt_dirty = h._tmp.path().join("wt-dirty");
    git_cmd(
        &local_repo,
        &[
            "worktree",
            "add",
            "-b",
            "feat/dirty-wt",
            wt_dirty.to_str().unwrap(),
            "main",
        ],
    );
    std::fs::write(wt_dirty.join("untracked.txt"), "keep me\n").unwrap();

    // Unmerged/unpushed worktree (must be skipped).
    let wt_unmerged = h._tmp.path().join("wt-unmerged");
    git_cmd(
        &local_repo,
        &[
            "worktree",
            "add",
            "-b",
            "feat/unmerged-wt",
            wt_unmerged.to_str().unwrap(),
            "main",
        ],
    );
    std::fs::write(wt_unmerged.join("wip.txt"), "wip commit\n").unwrap();
    git_cmd(&wt_unmerged, &["add", "."]);
    git_cmd(&wt_unmerged, &["commit", "-m", "wip unmerged"]);

    let mut cfg = h.controller.config().clone();
    cfg.worktree_hygiene.use_gh = false;
    cfg.worktree_hygiene
        .checkout_paths
        .insert("demo".to_owned(), local_repo.clone());

    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let controller = Controller::new(ControllerDeps {
        config: Arc::new(cfg),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(runner.clone()),
        runner,
        channels: Vec::new(),
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    });

    // 1. `inline_steps == true` tick must NOT run periodic sweep automatically.
    controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    controller.drain_worktree_hygiene_tasks().await;
    assert!(
        wt_merged.exists(),
        "inline_steps tick must not trigger periodic worktree sweep"
    );

    // 2. Land PR #777 via Land Queue: post-merge prune fires non-blocking and moves clean merged worktree to trash.
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-777",
        Some(&initial_main),
        "src/pr777.rs",
        "pub fn pr777() {}\n",
        "feat: pr 777",
    );
    register_open_pr(&h.github, 777, "feat/pr-777", &pr_head);
    let add_resp = controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": 777
        }))
        .await
        .unwrap();
    assert_eq!(add_resp["status"], "queued");

    let tick_report = controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(tick_report.land_merged, 1);
    controller.drain_worktree_hygiene_tasks().await;

    assert!(
        !wt_merged.exists(),
        "post-merge prune must move clean merged linked worktree to trash"
    );
    assert!(wt_dirty.exists(), "dirty worktree must be preserved");
    assert!(wt_unmerged.exists(), "unmerged worktree must be preserved");
    assert!(local_repo.exists(), "main checkout must never be pruned");

    let snap_after_merge =
        order_up_controller::metrics_export::render_snapshot(&h.db.read_handle(), 1_700_000_000.0)
            .await
            .unwrap();
    assert!(
        snap_after_merge.contains("kitchen_worktree_pruned_total 1"),
        "{snap_after_merge}"
    );
    assert!(
        snap_after_merge.contains("kitchen_worktree_gc_purged_total 0"),
        "{snap_after_merge}"
    );
    assert!(
        snap_after_merge.contains("kitchen_worktree_hygiene_errors_total 0"),
        "{snap_after_merge}"
    );
    assert!(
        !snap_after_merge.contains("order_up_worktree_"),
        "{snap_after_merge}"
    );

    // 3. Backdate trashed `wt-merged` to expired, create a second clean merged worktree, and run periodic sweep.
    let (light, _) = order_up_gate::worktree::git::discover_repo_lightweight(&local_repo).unwrap();
    let expired_trash_dir = {
        let lock =
            order_up_gate::worktree::state::RepoStateLock::acquire(&light.git_common_dir).unwrap();
        let mut entries =
            order_up_gate::worktree::state::load_trash_index(&light.git_common_dir).unwrap();
        assert_eq!(entries.len(), 1);
        entries[0].trashed_at_unix = 1_000_000;
        entries[0].expires_at_unix = 1_000_000 + 3600;
        order_up_gate::worktree::state::write_trash_manifest(&entries[0]).unwrap();
        let dir = entries[0].trash_dir.clone();
        order_up_gate::worktree::state::save_trash_index(&light.git_common_dir, &entries, &lock)
            .unwrap();
        dir
    };

    let wt_fresh = h._tmp.path().join("wt-fresh");
    git_cmd(
        &local_repo,
        &[
            "worktree",
            "add",
            "-b",
            "feat/fresh-merged",
            wt_fresh.to_str().unwrap(),
            "main",
        ],
    );

    let sweep = controller
        .run_worktree_hygiene_sweep(
            order_up_controller::WorktreeSweepTrigger::Periodic,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(sweep.repos_scanned, 1);
    assert_eq!(sweep.gc_purged_count, 1);
    assert!(sweep.gc_freed_bytes > 0);
    assert_eq!(sweep.pruned_count, 1);
    assert_eq!(sweep.error_count, 0);
    assert!(!expired_trash_dir.exists(), "expired trash must be purged");
    assert!(!wt_fresh.exists(), "fresh merged worktree must be trashed");

    let remaining_trash = order_up_gate::worktree::list_trash(&local_repo).unwrap();
    assert_eq!(remaining_trash.len(), 1);
    assert_eq!(remaining_trash[0].worktree_name, "wt-fresh");

    let snap_after_sweep =
        order_up_controller::metrics_export::render_snapshot(&h.db.read_handle(), 1_700_000_000.0)
            .await
            .unwrap();
    assert!(
        snap_after_sweep.contains("kitchen_worktree_pruned_total 2"),
        "{snap_after_sweep}"
    );
    assert!(
        snap_after_sweep.contains("kitchen_worktree_gc_purged_total 1"),
        "{snap_after_sweep}"
    );
    assert!(
        snap_after_sweep.contains(&format!(
            "kitchen_worktree_trash_reclaimed_bytes_total {}",
            sweep.gc_freed_bytes
        )),
        "{snap_after_sweep}"
    );
    assert!(
        snap_after_sweep.contains("kitchen_worktree_hygiene_errors_total 0"),
        "{snap_after_sweep}"
    );
    assert!(
        !snap_after_sweep.contains("order_up_worktree_"),
        "{snap_after_sweep}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn worktree_hygiene_disabled_skips_post_merge_and_sweep() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    let local_repo = h._tmp.path().join("local-checkout-disabled");
    git_cmd(
        h._tmp.path(),
        &[
            "clone",
            h.bare_repo.to_str().unwrap(),
            local_repo.to_str().unwrap(),
        ],
    );
    git_cmd(&local_repo, &["config", "commit.gpgsign", "false"]);

    let wt_merged = h._tmp.path().join("wt-merged-disabled");
    git_cmd(
        &local_repo,
        &[
            "worktree",
            "add",
            "-b",
            "feat/disabled-merged",
            wt_merged.to_str().unwrap(),
            "main",
        ],
    );

    let mut cfg = h.controller.config().clone();
    cfg.worktree_hygiene.enabled = false;
    cfg.worktree_hygiene.use_gh = false;
    cfg.worktree_hygiene
        .checkout_paths
        .insert("demo".to_owned(), local_repo.clone());

    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let controller = Controller::new(ControllerDeps {
        config: Arc::new(cfg),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(runner.clone()),
        runner,
        channels: Vec::new(),
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    });

    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let pr_head = push_file_commit(
        &h.bare_repo,
        "feat/pr-778",
        Some(&initial_main),
        "src/pr778.rs",
        "pub fn pr778() {}\n",
        "feat: pr 778",
    );
    register_open_pr(&h.github, 778, "feat/pr-778", &pr_head);
    assert_eq!(
        controller
            .handle_rpc(json!({
                "action": "land_queue_add",
                "repository": "example/demo",
                "pr_number": 778
            }))
            .await
            .unwrap()["status"],
        "queued"
    );

    let tick_report = controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(tick_report.land_merged, 1);
    controller.drain_worktree_hygiene_tasks().await;

    let sweep = controller
        .run_worktree_hygiene_sweep(
            order_up_controller::WorktreeSweepTrigger::Manual,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(sweep, order_up_controller::WorktreeSweepReport::default());
    assert!(
        wt_merged.exists(),
        "disabled worktree hygiene must not prune any worktree"
    );
    assert!(order_up_gate::worktree::list_trash(&local_repo)
        .unwrap()
        .is_empty());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn non_inline_tick_schedules_periodic_sweep_and_serve_with_lock_drains_cooperatively() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // 1. Non-inline `run_tick(..., false)` schedules periodic worktree sweep automatically,
    //    then respects the persisted 6h interval and in-memory disk-pressure cooldown floor.
    let local_repo = h._tmp.path().join("local-periodic");
    git_cmd(
        h._tmp.path(),
        &[
            "clone",
            h.bare_repo.to_str().unwrap(),
            local_repo.to_str().unwrap(),
        ],
    );
    git_cmd(&local_repo, &["config", "commit.gpgsign", "false"]);

    let wt_first = h._tmp.path().join("wt-periodic-first");
    git_cmd(
        &local_repo,
        &[
            "worktree",
            "add",
            "-b",
            "feat/periodic-first",
            wt_first.to_str().unwrap(),
            "main",
        ],
    );

    let mut cfg = h.controller.config().clone();
    cfg.lific_url = None;
    cfg.builder_slot_helper = None;
    cfg.tick_seconds = 1;
    cfg.min_free_disk_bytes = u64::MAX; // Always report disk pressure for cooldown check.
    cfg.worktree_hygiene.use_gh = false;
    cfg.worktree_hygiene
        .checkout_paths
        .insert("demo".to_owned(), local_repo.clone());

    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let controller = Controller::new(ControllerDeps {
        config: Arc::new(cfg.clone()),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(runner.clone()),
        runner,
        channels: Vec::new(),
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    });

    controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();
    controller.drain_worktree_hygiene_tasks().await;

    assert!(
        !wt_first.exists(),
        "non-inline run_tick must automatically schedule and execute periodic hygiene sweep"
    );
    let persisted = order_up_controller::worktree_hygiene::load_worktree_hygiene_state(&h.db).await;
    assert_eq!(persisted.pruned_total, 1);
    assert_eq!(persisted.errors_total, 0);
    assert!(persisted.last_sweep_unix.is_some());
    assert!(persisted.next_sweep_unix > persisted.last_sweep_unix.unwrap());

    // A second non-inline tick before the 6h interval expires must NOT run another sweep.
    let wt_second = h._tmp.path().join("wt-periodic-second");
    git_cmd(
        &local_repo,
        &[
            "worktree",
            "add",
            "-b",
            "feat/periodic-second",
            wt_second.to_str().unwrap(),
            "main",
        ],
    );
    controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();
    controller.drain_worktree_hygiene_tasks().await;
    assert!(
        wt_second.exists(),
        "periodic sweep must not re-run before next_sweep_unix"
    );

    // Even if DB state is rewound to look past the 30m disk-pressure cooldown (simulating a
    // stale-read TOCTOU race), builder-watcher's disk-pressure trigger must respect the
    // in-memory `last_disk_pressure_spawn_unix` cooldown floor under `tick_state`.
    let now_secs = h.db.now().unix_timestamp();
    let stale_state = order_up_controller::WorktreeHygieneState {
        next_sweep_unix: now_secs + 21_600,
        last_sweep_unix: Some(now_secs - 7_200),
        last_disk_pressure_sweep_unix: None,
        ..Default::default()
    };
    h.db.set_setting(
        order_up_controller::worktree_hygiene::WORKTREE_HYGIENE_SETTING_KEY.to_owned(),
        serde_json::to_value(&stale_state).unwrap(),
    )
    .await
    .unwrap();
    let _ = controller.run_builder_watcher_pass(true).await.unwrap();
    controller.drain_worktree_hygiene_tasks().await;
    assert!(
        wt_second.exists(),
        "in-memory disk-pressure cooldown floor must prevent duplicate spawn on stale DB state"
    );

    // 2. `serve_with_lock` graceful drain without `abort()`:
    //    Enroll two repos (`demo` -> repo_a, `z-second` -> repo_b). Hold `RepoStateLock` on
    //    repo_a so its `spawn_blocking` blocks deterministically; cancel `serve_with_lock` once
    //    repo_a is in flight and prove `serve_with_lock` waits cooperatively (no `abort()`),
    //    finishes repo_a cleanly, persists partial counter deltas, skips repo_b on cancellation,
    //    releases all in-flight guards, and blocks post-shutdown disk-pressure spawns.
    let repo_a = h._tmp.path().join("serve-repo-a");
    let repo_b = h._tmp.path().join("serve-repo-b");
    for repo in [&repo_a, &repo_b] {
        git_cmd(
            h._tmp.path(),
            &[
                "clone",
                h.bare_repo.to_str().unwrap(),
                repo.to_str().unwrap(),
            ],
        );
        git_cmd(repo, &["config", "commit.gpgsign", "false"]);
    }
    let wt_a = h._tmp.path().join("wt-serve-a");
    let wt_b = h._tmp.path().join("wt-serve-b");
    git_cmd(
        &repo_a,
        &[
            "worktree",
            "add",
            "-b",
            "feat/serve-a",
            wt_a.to_str().unwrap(),
            "main",
        ],
    );
    git_cmd(
        &repo_b,
        &[
            "worktree",
            "add",
            "-b",
            "feat/serve-b",
            wt_b.to_str().unwrap(),
            "main",
        ],
    );

    // Reset persisted hygiene state so periodic sweep is immediately due on tick 1.
    h.db.set_setting(
        order_up_controller::worktree_hygiene::WORKTREE_HYGIENE_SETTING_KEY.to_owned(),
        serde_json::to_value(order_up_controller::WorktreeHygieneState::default()).unwrap(),
    )
    .await
    .unwrap();

    let mut serve_cfg = cfg;
    serve_cfg.worktree_hygiene.checkout_paths.clear();
    serve_cfg
        .worktree_hygiene
        .checkout_paths
        .insert("demo".to_owned(), repo_a.clone());
    serve_cfg
        .worktree_hygiene
        .checkout_paths
        .insert("z-second".to_owned(), repo_b.clone());

    let runner2: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let serve_controller = Controller::new(ControllerDeps {
        config: Arc::new(serve_cfg),
        db: h.db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(runner2.clone()),
        runner: runner2,
        channels: Vec::new(),
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control: None,
        remote_execution: None,
    });

    let (light_a, _) = order_up_gate::worktree::git::discover_repo_lightweight(&repo_a).unwrap();
    let repo_a_lock =
        order_up_gate::worktree::state::RepoStateLock::acquire(&light_a.git_common_dir).unwrap();

    let ctrl_lock = ControllerLock::acquire(&h.state_dir).unwrap();
    let serve_cancel = CancellationToken::new();
    let serve_ctrl_clone = serve_controller.clone();
    let serve_cancel_clone = serve_cancel.clone();
    let mut serve_handle = tokio::spawn(async move {
        serve_ctrl_clone
            .serve_with_lock(ctrl_lock, serve_cancel_clone)
            .await
    });

    // Deterministically wait until repo_a's `spawn_blocking` holds the common_dir in-flight guard.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !serve_controller
        .worktree_hygiene_runtime()
        .is_common_dir_in_flight(&light_a.git_common_dir)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for serve_with_lock periodic sweep to enter repo_a"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Trigger cooperative shutdown while repo_a is blocked inside `spawn_blocking`.
    serve_cancel.cancel();

    // `serve_with_lock` must NOT abort the blocking hygiene task while `repo_a_lock` is held.
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut serve_handle)
            .await
            .is_err(),
        "serve_with_lock must wait cooperatively for in-flight spawn_blocking instead of calling abort()"
    );

    // Release `repo_a_lock` and verify `serve_with_lock` finishes cleanly and persists partial deltas.
    drop(repo_a_lock);
    tokio::time::timeout(Duration::from_secs(10), serve_handle)
        .await
        .expect("serve_with_lock should drain promptly after lock release")
        .expect("serve_with_lock task should not panic")
        .expect("serve_with_lock should return Ok(())");

    assert!(
        !wt_a.exists(),
        "in-flight repo_a prune must complete safely during cooperative drain"
    );
    assert!(
        wt_b.exists(),
        "repo_b must be skipped once sweep cancellation token is triggered"
    );
    assert!(
        !serve_controller
            .worktree_hygiene_runtime()
            .is_common_dir_in_flight(&light_a.git_common_dir),
        "in-flight guard must be released after cooperative drain"
    );
    assert_eq!(
        order_up_gate::worktree::list_trash(&repo_a).unwrap().len(),
        1
    );

    let after_drain =
        order_up_controller::worktree_hygiene::load_worktree_hygiene_state(&h.db).await;
    assert_eq!(
        after_drain.pruned_total, 1,
        "partial counter deltas from completed repo_a must be persisted before shutdown"
    );
    assert_eq!(after_drain.errors_total, 0);

    // After `serve_with_lock` sets `shutting_down = true`, a disk-pressure trigger must bail
    // immediately without spawning a new hygiene sweep (so repo_b remains untouched).
    let _ = serve_controller
        .run_builder_watcher_pass(true)
        .await
        .unwrap();
    serve_controller.drain_worktree_hygiene_tasks().await;
    assert!(
        wt_b.exists(),
        "shutting_down must prevent post-drain disk-pressure hygiene spawns"
    );

    close_writer(h.writer).await;
}

fn repeating_error_log_items(count: usize) -> Vec<Value> {
    (1..=count)
        .map(|i| {
            json!({
                "type": "tool_call",
                "id": format!("loop-err-{i}"),
                "name": "bash",
                "status": "error",
                "input": { "command": "cargo test --locked" },
                "error": format!("compilation error at /tmp/run-{i}/src/lib.rs:42: expected u32, found i32")
            })
        })
        .collect()
}

#[tokio::test]
async fn coder_loop_guard_observe_mode_records_event_without_stopping_coder() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.loop_guard = order_up_controller::LoopGuardPolicy {
                mode: order_up_controller::LoopGuardMode::Observe,
                max_repeated_tool_errors: 3,
                ..order_up_controller::LoopGuardPolicy::default()
            };
        },
    )
    .await;

    *h.paseo.coder_status_override.lock().unwrap() = Some("running".to_owned());
    *h.paseo.agent_log_items.lock().unwrap() = repeating_error_log_items(3);

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let cancel = CancellationToken::new();

    // Tick 1: queued -> coding (launches coder).
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    // Tick 2: observe running coder -> ingests logs -> observe-mode records loop_guard note without stopping.
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    // Tick 3: polling again must not duplicate the same loop_guard signature.
    h.controller.run_tick(cancel.clone(), true).await.unwrap();

    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "coding");
    assert_eq!(run.attempt, 1);
    assert!(
        h.paseo.stopped_agents.lock().unwrap().is_empty(),
        "observe mode must not stop the live coding agent"
    );

    let events =
        h.db.list_attempt_events(&run_id, Some(1), 50)
            .await
            .unwrap();
    let loop_events: Vec<_> = events
        .iter()
        .filter(|e| e.source == "controller" && e.tool_name.as_deref() == Some("loop_guard"))
        .collect();
    assert_eq!(loop_events.len(), 1);
    assert_eq!(loop_events[0].kind, "note");
    assert_eq!(loop_events[0].status.as_deref(), Some("observed"));
    assert!(loop_events[0].summary.contains("repeated_tool_error"));

    let metrics =
        h.db.read_handle()
            .summarize_loop_guard_events()
            .await
            .unwrap();
    assert_eq!(metrics.detected_total, 1);
    assert_eq!(metrics.observed_total, 1);
    assert_eq!(metrics.broken_total, 0);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn coder_loop_guard_recover_mode_stops_coder_captures_checkpoint_and_auto_recovers() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.loop_guard = order_up_controller::LoopGuardPolicy {
                mode: order_up_controller::LoopGuardMode::Recover,
                max_repeated_tool_errors: 3,
                ..order_up_controller::LoopGuardPolicy::default()
            };
        },
    )
    .await;
    h.paseo.isolate(&h.state_dir);

    *h.paseo.coder_status_override.lock().unwrap() = Some("running".to_owned());
    *h.paseo.agent_log_items.lock().unwrap() = repeating_error_log_items(3);

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let cancel = CancellationToken::new();

    // Tick 1: queued -> coding (attempt 1 launched).
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    // Tick 2: observe running coder -> loop_guard triggers -> stops coder, captures checkpoint, queues attempt 2.
    h.controller.run_tick(cancel.clone(), true).await.unwrap();

    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "queued");
    assert_eq!(run.attempt, 2);
    assert_eq!(
        h.paseo.stopped_agents.lock().unwrap().len(),
        1,
        "recover mode must stop the thrashing coder agent"
    );

    let cp =
        h.db.latest_run_checkpoint(&run_id, Some(1))
            .await
            .unwrap()
            .expect("checkpoint captured on loop break");
    assert_eq!(cp.attempt, 1);
    assert_eq!(cp.storage_kind, "local_patch");
    assert!(h
        .paseo
        .launched
        .lock()
        .unwrap()
        .values()
        .all(|(_, path)| !path.exists()));
    assert_eq!(cp.trigger, "coder_error");

    let metrics =
        h.db.read_handle()
            .summarize_loop_guard_events()
            .await
            .unwrap();
    assert_eq!(metrics.detected_total, 1);
    assert_eq!(metrics.broken_total, 1);
    assert_eq!(metrics.observed_total, 0);

    // Clear the simulated loop logs and let attempt 2 launch cleanly.
    h.paseo.agent_log_items.lock().unwrap().clear();
    *h.paseo.coder_status_override.lock().unwrap() = Some("idle".to_owned());
    h.controller.run_tick(cancel.clone(), true).await.unwrap();

    let prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 2);
    assert!(
        prompts[1].contains("Loop-break guidance:"),
        "attempt 2 prompt should include Loop-break guidance; got:\n{}",
        prompts[1]
    );
    assert!(
        prompts[1].contains("repeated_tool_error"),
        "attempt 2 prompt should include the detected loop signature/kind"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn coder_loop_guard_recover_mode_escalates_to_needs_you_when_recovery_budget_exhausted() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.recovery_policy.max_auto_recoveries = 0;
            cfg.loop_guard = order_up_controller::LoopGuardPolicy {
                mode: order_up_controller::LoopGuardMode::Recover,
                max_repeated_tool_errors: 3,
                ..order_up_controller::LoopGuardPolicy::default()
            };
        },
    )
    .await;

    *h.paseo.coder_status_override.lock().unwrap() = Some("running".to_owned());
    *h.paseo.agent_log_items.lock().unwrap() = repeating_error_log_items(3);

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let cancel = CancellationToken::new();

    // Tick 1: queued -> coding.
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    // Tick 2: loop_guard stops coder, auto-recovery disabled -> escalates cleanly to needs_you.
    h.controller.run_tick(cancel.clone(), true).await.unwrap();

    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "needs_you");
    assert_eq!(run.attempt, 1);
    assert!(
        run.summary.contains("repeated_tool_error"),
        "expected needs_you summary to report loop diagnostic, got: {}",
        run.summary
    );
    assert_eq!(h.paseo.stopped_agents.lock().unwrap().len(), 1);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn retry_synthesizes_explicit_replan_brief_with_step_progress_and_scope_drift() {
    let manifest = r#"
version = 2

[stages.rust-quick]
name = "Rust quick"
trigger = ["quick"]
argv = ["true"]
paths = ["src/**"]

[stages.rust-unit]
name = "Rust unit"
trigger = ["verification"]
argv = ["true"]
paths = ["src/**"]
"#;
    let verifier = MockVerifier::new(false);
    let h = setup_harness_custom(CoderBehavior::AddFeatureAndTest, verifier, Some(manifest)).await;
    *h.paseo.agent_log_items.lock().unwrap() = vec![json!({
        "type": "assistant_message",
        "text": "Milestone.\n```order-up-checkpoint\n{\"completed_steps\":[\"S1: added core helper\"],\"verified_checks\":[\"cargo check\"],\"next_step\":\"finish S2 unit tests\"}\n```"
    })];

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // Persist a structured StepPlan from pre-coding recon whose planned_files intentionally
    // excludes `src/lib.rs` so touching `src/lib.rs` on attempt 1 triggers scope-drift detection.
    h.db.record_round(order_up_db::RecordRoundRequest {
        run_id: run_id.clone(),
        attempt: 1,
        round: 1,
        kind: "recon".to_owned(),
        head: None,
        started: "2026-12-14T15:00:00Z".to_owned(),
        finished: Some("2026-12-14T15:00:10Z".to_owned()),
        outcome: Some("ok".to_owned()),
        detail: Some(
            json!({
                "base": "0".repeat(40),
                "fingerprint": "fp",
                "brief": "Recon brief",
                "plan": {
                    "summary": "Implement mul helper in dedicated module.",
                    "files": ["src/planned_only.rs"],
                    "call_sites": [],
                    "steps": [
                        {
                            "id": "S1",
                            "title": "Add mul helper",
                            "target_files": ["src/planned_only.rs"],
                            "verify_hint": "cargo test mul"
                        },
                        {
                            "id": "S2",
                            "title": "Add edge-case tests",
                            "target_files": ["tests/mul.rs"],
                            "verify_hint": null
                        }
                    ],
                    "risks": ["Watch integer overflow"],
                    "split_recommended": false
                }
            })
            .to_string(),
        ),
        reviewer_provider: Some("claude".to_owned()),
    })
    .await
    .unwrap();

    let cancel = CancellationToken::new();
    let (stage, _) = run_until_stage(&h, &run_id, "needs_you", 12).await;
    assert_eq!(stage, "needs_you");

    // Queue retry (attempt 2) and tick once to launch coder attempt 2.
    h.controller
        .handle_rpc(json!({"action": "retry", "run_id": run_id}))
        .await
        .unwrap();
    h.controller.run_tick(cancel.clone(), true).await.unwrap();

    // Verify `replan` round and `attempt_events` note were persisted.
    let replan_rounds = h.db.rounds_for_run_kind(&run_id, "replan").await.unwrap();
    assert_eq!(replan_rounds.len(), 1);
    assert_eq!(replan_rounds[0].attempt, 2);
    assert_eq!(replan_rounds[0].outcome.as_deref(), Some("scope_drift"));
    let parsed_replan = order_up_controller::checkpoints::extract_latest_replan(&replan_rounds)
        .expect("replan round should deserialize cleanly");
    assert_eq!(parsed_replan.completed_step_ids, vec!["S1"]);
    assert_eq!(parsed_replan.remaining_step_ids, vec!["S2"]);
    assert!(parsed_replan.scope_drift_detected);

    let events2 =
        h.db.list_attempt_events(&run_id, Some(2), 50)
            .await
            .unwrap();
    assert!(events2.iter().any(|e| {
        e.source == "controller"
            && e.tool_name.as_deref() == Some("replan")
            && e.status.as_deref() == Some("scope_drift")
    }));

    // Verify attempt 2's coder prompt includes the Explicit Replan Brief with step progress & drift warning.
    let prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    assert_eq!(prompts.len(), 2);
    assert!(
        prompts[1].contains("Explicit Replan Brief for attempt 2"),
        "expected Replan Brief in attempt 2 prompt, got:\n{}",
        prompts[1]
    );
    assert!(prompts[1].contains("[done] [S1] Add mul helper"));
    assert!(prompts[1].contains("[todo] [S2] Add edge-case tests"));
    assert!(prompts[1].contains("Scope drift warning"));

    close_writer(h.writer).await;
}

#[tokio::test]
async fn review_fanout_runs_parallel_specialists_and_synthesizes_blocker_escalation() {
    let h = setup_harness_with_config(
        CoderBehavior::AddMultiDomainFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.review_fanout = order_up_controller::ReviewFanoutPolicy {
                enabled: true,
                min_changed_files: 3,
                max_specialists: 3,
                ..order_up_controller::ReviewFanoutPolicy::default()
            };
        },
    )
    .await;

    h.paseo.set_role_verdict(
        "review",
        json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "ok"
            },
            "within_task_scope": true
        }),
    );
    h.paseo.set_role_verdict(
        "review_specialist:security",
        json!({
            "verdict": "escalate",
            "summary": "Unauthenticated token check bypass",
            "findings": [{
                "severity": "blocker",
                "file": "src/auth.rs",
                "line": 1,
                "summary": "Accepts any non-empty string as a valid auth token"
            }]
        }),
    );
    h.paseo.set_role_verdict(
        "review_specialist:migrations",
        json!({
            "verdict": "pass",
            "summary": "Migration clean",
            "findings": []
        }),
    );
    h.paseo.set_role_verdict(
        "review_specialist:test_integrity",
        json!({
            "verdict": "pass",
            "summary": "Tests clean",
            "findings": []
        }),
    );

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    // Primary review returns pass; one of the 3 parallel specialists flags a blocker.
    // Synchronize deterministically so all 4 launch concurrently and the 3 passing
    // reviewers finalize `status == "done"` in `run_worker_sessions` before the
    // security specialist's `escalate` triggers early promotion.
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let (passing_tx, passing_rx) = tokio::sync::watch::channel(0usize);
    let db_read = h.db.read_handle();
    let run_id_for_hook = run_id.clone();
    {
        let barrier = Arc::clone(&barrier);
        *h.paseo.review_hook.lock().unwrap() = Some(Arc::new(move |req| {
            let barrier = Arc::clone(&barrier);
            let passing_tx = passing_tx.clone();
            let mut passing_rx = passing_rx.clone();
            let db_read = db_read.clone();
            let run_id_for_hook = run_id_for_hook.clone();
            Box::pin(async move {
                barrier.wait().await;
                if req.role == "review_specialist:security" {
                    passing_rx
                        .wait_for(|&count| count == 3)
                        .await
                        .expect("passing reviewers must signal completion");
                    tokio::time::timeout(Duration::from_secs(5), async {
                        loop {
                            let sessions = db_read
                                .run_worker_sessions(&run_id_for_hook)
                                .await
                                .unwrap_or_default();
                            let done_count = [
                                "review",
                                "review_specialist:migrations",
                                "review_specialist:test_integrity",
                            ]
                            .iter()
                            .filter(|&&role| {
                                sessions
                                    .iter()
                                    .any(|s| s.role == role && s.status == "done")
                            })
                            .count();
                            if done_count == 3 {
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("passing reviewers must record done worker sessions");
                    tokio::task::yield_now().await;
                } else {
                    passing_tx.send_modify(|count| *count += 1);
                }
                None
            })
        }));
    }

    let (stage, _summary) = run_until_stage(&h, &run_id, "needs_you", 16).await;
    assert_eq!(stage, "needs_you");

    // 1 primary + 3 parallel domain specialists invoked.
    assert_eq!(h.paseo.review_prompts.lock().unwrap().len(), 4);

    // Verify specialist sub-rounds persisted in `rounds`.
    for kind in [
        "review_specialist:security",
        "review_specialist:migrations",
        "review_specialist:test_integrity",
    ] {
        let rounds = h.db.rounds_for_run_kind(&run_id, kind).await.unwrap();
        assert_eq!(rounds.len(), 1, "expected persisted sub-round `{kind}`");
    }

    // Verify primary review round detail records synthesis + specialists + escalated outcome.
    let review_rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
    assert_eq!(review_rounds.len(), 1);
    assert_eq!(review_rounds[0].outcome.as_deref(), Some("escalate"));
    let detail: Value = serde_json::from_str(review_rounds[0].detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["specialists"].as_array().unwrap().len(), 3);
    assert_eq!(detail["synthesis"]["upgraded_by_specialist"], true);
    assert_eq!(detail["synthesis"]["primary_decision"], "pass");
    assert_eq!(detail["synthesis"]["final_decision"], "escalate");

    // Verify PR comment formatter surfaces specialist badges & finding attribution.
    let comment = order_up_controller::pipeline::format_review_pr_comment(
        "deadbeef",
        review_rounds[0].detail.as_deref(),
    );
    assert!(comment.contains("Domain specialists:"), "{comment}");
    assert!(comment.contains("[specialist:"), "{comment}");

    close_writer(h.writer).await;
}

#[tokio::test]
async fn review_fanout_all_pass_reaches_ready_with_specialist_audit_trail() {
    let h = setup_harness_with_config(
        CoderBehavior::AddMultiDomainFiles,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.review_fanout = order_up_controller::ReviewFanoutPolicy {
                enabled: true,
                min_changed_files: 3,
                max_specialists: 3,
                ..order_up_controller::ReviewFanoutPolicy::default()
            };
        },
    )
    .await;

    h.paseo.isolate(&h.state_dir);
    h.paseo.set_role_verdict(
        "review",
        json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "ok"
            },
            "within_task_scope": true
        }),
    );
    for role in [
        "review_specialist:security",
        "review_specialist:migrations",
        "review_specialist:test_integrity",
    ] {
        h.paseo.set_role_verdict(
            role,
            json!({
                "verdict": "pass",
                "summary": "Domain checks clean",
                "findings": []
            }),
        );
    }

    let queued = h
        .controller
        .handle_rpc(json!({"action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo"}))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, _summary) = run_until_stage(&h, &run_id, "ready", 16).await;
    assert_eq!(stage, "ready");

    let review_rounds = h.db.rounds_for_run_kind(&run_id, "review").await.unwrap();
    assert_eq!(review_rounds[0].outcome.as_deref(), Some("pass"));
    let detail: Value = serde_json::from_str(review_rounds[0].detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["specialists"].as_array().unwrap().len(), 3);
    assert_eq!(detail["synthesis"]["upgraded_by_specialist"], false);

    let events =
        h.db.list_attempt_events(&run_id, Some(1), 50)
            .await
            .unwrap();
    let fanout_events: Vec<_> = events
        .iter()
        .filter(|e| e.source == "controller" && e.tool_name.as_deref() == Some("review_fanout"))
        .collect();
    assert_eq!(fanout_events.len(), 3);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn assumptions_are_independently_captured_for_the_verified_diff() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let disclosed = json!({
        "decision":"Use signed operands", "basis":"Matches add", "impact":"Allows negatives",
        "file":"src/lib.rs", "line":5, "confidence":"high", "reversibility":"costly"
    });
    let mut inferred = disclosed.clone();
    inferred["decision"] = json!("Use the default overflow behavior");
    let mut unrelated = disclosed.clone();
    unrelated["file"] = json!("src/unrelated.rs");
    *h.paseo.agent_log_items.lock().unwrap() = vec![json!({
        "type":"assistant_message",
        "text": format!("Private reply outside the block\n```order-up-assumptions\n{}\n```", json!([disclosed, unrelated]))
    })];
    h.paseo.push_verdict(json!({
        "verdict":"pass", "findings":[], "within_task_scope":true,
        "test_integrity":{"weakened":false, "hardcoded_or_special_cased":false, "notes":"ok"},
        "assumptions":[inferred, unrelated]
    }));
    let queued = h
        .controller
        .handle_rpc(json!({
            "action":"queue", "issue_id":92, "seq":1, "target_id":"demo"
        }))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let (stage, summary) = run_until_stage(&h, id, "ready", 20).await;
    assert_eq!(stage, "ready", "{summary}");
    assert!(h.paseo.coder_prompts.lock().unwrap()[0].contains("order-up-assumptions"));
    {
        let prompts = h.paseo.review_prompts.lock().unwrap();
        assert!(prompts[0].contains("Independently identify assumptions"));
        assert!(!prompts[0].contains("Use signed operands"));
        assert!(!prompts[0].contains("Private reply"));
    }
    let db = h.db.read_handle();
    let evidence = db.reviewed_assumptions("demo", id).await.unwrap().unwrap();
    assert_eq!(evidence.stage, "ready");
    assert_eq!(evidence.outcome, "pass");
    assert_eq!(
        serde_json::to_value(&evidence.assumptions).unwrap(),
        json!([inferred])
    );
    let detail = db
        .run_detail(id, &[])
        .await
        .unwrap()
        .unwrap()
        .assumptions
        .unwrap();
    assert_eq!(detail.review, evidence);
    assert_eq!(
        serde_json::to_value(&detail.coder_disclosures).unwrap(),
        json!([disclosed])
    );
    assert!(!serde_json::to_string(&detail)
        .unwrap()
        .contains("Private reply"));
    close_writer(h.writer).await;
}

/// Run each perturbation through the real scheduler, worktree, journal and PR watcher.
/// Only the service boundaries and provider rates are fixtures.
#[tokio::test]
async fn lifecycle_fault_containment() {
    let mut trials = Vec::new();
    let mut total_cost = 0.0;
    for case in ["control", "verification_failure", "lost_pr_reply"] {
        let started = std::time::Instant::now();
        let gate_fault = case == "verification_failure";
        let lost_reply = case == "lost_pr_reply";
        let verifier = if gate_fault {
            MockVerifier::failing_calls(&[1])
        } else {
            MockVerifier::new(true)
        };
        let h = setup_harness_custom(CoderBehavior::AddFeatureAndTest, verifier, None).await;
        if lost_reply {
            let file = h._tmp.path().join("projects.toml");
            let projects = std::fs::read_to_string(&file).unwrap();
            std::fs::write(file, format!("{projects}\npost_review_comment = true\n")).unwrap();
        }
        h.github.lose_pr_reply.store(lost_reply, Ordering::SeqCst);
        h.tracker
            .issues
            .lock()
            .unwrap()
            .get_mut(&92)
            .unwrap()
            .description =
            Some("[AC-mul] Add mul with a unit test [check:verification/unit]".into());
        *h.paseo.inspect_usage.lock().unwrap() = Some(order_up_adapters::paseo::SessionUsage {
            input_tokens: 100,
            output_tokens: 50,
            cached_tokens: 0,
            cache_write_tokens: 0,
            total_tokens: 150,
            cost_usd: 0.25,
        });
        let queued = h
            .controller
            .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
            .await
            .unwrap();
        let id = queued["run_id"].as_str().unwrap();
        let mut interventions = 0;
        if gate_fault {
            let (stage, summary) = run_until_stage(&h, id, "needs_you", 10).await;
            assert_eq!(stage, "needs_you", "{summary}");
            assert!(h.github.created_prs.lock().unwrap().is_empty());
            assert!(h.paseo.review_providers.lock().unwrap().is_empty());
            h.controller
                .handle_rpc(json!({"action":"retry","run_id":id}))
                .await
                .unwrap();
            interventions += 1;
        }
        let (stage, summary) = run_until_stage(&h, id, "ready", 12).await;
        assert_eq!(stage, "ready", "{case}: {summary}");
        let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        assert_eq!(run.attempt, if gate_fault { 2 } else { 1 });
        if gate_fault {
            let cp =
                h.db.latest_run_checkpoint(id, Some(1))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(cp.verification_status, "valid");
            assert!(h.paseo.coder_prompts.lock().unwrap()[1]
                .contains("restored cleanly from verified checkpoint"));
        }
        assert_eq!(h.paseo.review_providers.lock().unwrap().len(), 1);
        h.controller
            .handle_rpc(json!({"action":"publish","run_id":id,"head":run.head}))
            .await
            .unwrap();
        if lost_reply {
            let (stage, summary) = run_until_stage(&h, id, "publication_attention", 3).await;
            assert_eq!(stage, "publication_attention", "{summary}");
            assert!(h.db.publication_claim(id).await.unwrap().is_some());
        }
        let (stage, summary) = run_until_stage(&h, id, "pr_open", 5).await;
        assert_eq!(stage, "pr_open", "{case}: {summary}");
        assert_eq!(h.github.created_prs.lock().unwrap().len(), 1);
        // Recovering an existing draft must honor the same review policy as creating it.
        let comments = h.github.comments.lock().unwrap().clone();
        assert_eq!(comments.len(), usize::from(lost_reply), "{case}");
        if lost_reply {
            assert_eq!(comments[0].0, 42);
            assert!(comments[0].1.contains(run.head.as_deref().unwrap()));
        }
        let body = h.github.created_pr_bodies.lock().unwrap()[0].clone();
        assert!(
            body.contains("| `AC-mul` | `verification/unit` | PASS |"),
            "{body}"
        );
        *h.github.pr_state.lock().unwrap() = PullRequestState::Merged;
        let registry = order_up_core::config::ProjectRegistry::from_toml_str(
            &std::fs::read_to_string(h._tmp.path().join("projects.toml")).unwrap(),
        )
        .unwrap();
        order_up_controller::pr_watch::watch_open_prs(
            &h.db,
            h.github.as_ref(),
            h.tracker.as_ref(),
            &registry,
            "operator",
            OffsetDateTime::now_utc(),
        )
        .await
        .unwrap();
        let settled = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        assert_eq!(settled.stage, "merged");
        let mut cost = 0.0;
        for attempt in 1..=run.attempt {
            let usage = h.db.run_session_usage(id, attempt).await.unwrap();
            assert_eq!(usage.len(), if attempt == run.attempt { 2 } else { 1 });
            cost += usage.iter().map(|u| u.cost_usd).sum::<f64>();
        }
        assert_eq!(cost, if gate_fault { 0.75 } else { 0.50 });
        total_cost += cost;
        trials.push(
            json!({"case":case,"outcome":settled.stage,"attempts":run.attempt,
            "repair_interventions":interventions,"publication_approvals":1,
            "elapsed_ms":started.elapsed().as_millis(),"fixture_cost_usd":cost}),
        );
        close_writer(h.writer).await;
    }
    println!(
        "{}",
        json!({"suite":"lifecycle-faults-v1","accepted":trials.len(),
        "fixture_cost_usd_per_accepted":total_cost / trials.len() as f64,"trials":trials})
    );
}

#[tokio::test]
async fn land_queue_conflict_recovers_controller_pr_with_prior_findings_and_merges() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // 1. Seed a normal controller task whose attempt 1 gets a review `changes` verdict
    //    (with a specific finding), then passes on attempt 2 (with a reviewed assumption).
    h.paseo.push_verdict(json!({
        "verdict": "changes",
        "findings": [{
            "severity": "major",
            "file": "src/lib.rs",
            "line": 5,
            "summary": "Use checked_mul to prevent i32 overflow."
        }],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "Tests intact."
        },
        "within_task_scope": true
    }));
    h.paseo.push_verdict(json!({
        "verdict": "pass",
        "findings": [],
        "assumptions": [{
            "file": "src/lib.rs",
            "line": 5,
            "decision": "Overflow returns 0 via checked_mul().unwrap_or(0)",
            "basis": "Avoid panic on extreme inputs",
            "impact": "Callers receive 0 on overflow",
            "confidence": "high",
            "reversibility": "easy"
        }],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "Tests intact."
        },
        "within_task_scope": true
    }));
    // Fresh independent review verdict for the conflict-recovery attempt (attempt 3).
    h.paseo.push_verdict(json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {
            "weakened": false,
            "hardcoded_or_special_cased": false,
            "notes": "Conflict cleanly resolved while preserving wrapping_add and checked_mul."
        },
        "within_task_scope": true
    }));

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "target_id": "demo",
            "issue_id": 92,
            "seq": 1,
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, _) = run_until_stage(&h, &run_id, "ready", 30).await;
    assert_eq!(stage, "ready");
    let ready_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        ready_run.attempt, 2,
        "attempt 1 reviewed -> attempt 2 passed"
    );
    let pr_head_v1 = ready_run.head.clone().unwrap();

    // Publish the draft PR (creates PR #1 on MockGitHub).
    h.controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": pr_head_v1,
        }))
        .await
        .unwrap();
    let (stage, _) = run_until_stage(&h, &run_id, "pr_open", 15).await;
    assert_eq!(stage, "pr_open");
    let open_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let pr_url = open_run.pr_url.clone().unwrap();
    let (_, pr_number) = order_up_adapters::github::parse_pr_url(&pr_url).unwrap();
    let pr_branch = open_run.published_branch.clone().unwrap();

    // Register PR as open & ready for review on MockGitHub and enqueue in The Pass.
    register_open_pr(&h.github, pr_number, &pr_branch, &pr_head_v1);
    h.controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": pr_number,
        }))
        .await
        .unwrap();

    // 2. Advance `main` with a conflicting edit at the exact insertion point in `src/lib.rs`!
    let conflicting_main = push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "src/lib.rs",
        "pub fn add(a: i32, b: i32) -> i32 {\n    a + b\n}\n\npub fn sub(a: i32, b: i32) -> i32 {\n    a.wrapping_sub(b)\n}\n\n#[test]\nfn existing_test() {\n    assert_eq!(add(2, 2), 4);\n}\n",
        "feat: add wrapping sub helper on main",
    );

    // 3. Tick The Pass: detects textual conflict, dequeues entry #1 cleanly, and queues
    //    a strike-free bounded conflict recovery (attempt 3) on `run_id`!
    let tick_conflict = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(tick_conflict.land_dequeued, 1);

    let first_entries =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(pr_number), None, false, 5)
            .await
            .unwrap();
    assert_eq!(first_entries[0].state, LandQueueState::Dequeued);
    assert!(
        first_entries[0].reason.contains("REBASE_CONFLICT")
            && first_entries[0]
                .reason
                .contains("automatic conflict recovery (1/1)"),
        "unexpected dequeue reason: {}",
        first_entries[0].reason
    );

    let recovering_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert!(
        matches!(recovering_run.stage.as_str(), "queued" | "coding"),
        "expected conflict recovery to be queued or already coding, got {}",
        recovering_run.stage
    );
    assert_eq!(recovering_run.attempt, 3);
    assert_eq!(recovering_run.pr_url.as_deref(), Some(pr_url.as_str()));

    // 4. Drive the recovery attempt through coding -> verification -> fresh independent review
    //    -> force-with-lease push -> pr_open + automatic re-enqueue in The Pass!
    let reviews_before = h.paseo.review_providers.lock().unwrap().len();
    let (stage, _) = run_until_stage(&h, &run_id, "pr_open", 30).await;
    assert_eq!(stage, "pr_open");

    // Verify coder prompt carried conflicting file, newly merged main commit, prior finding,
    // and prior assumption, AND working tree had 3-way conflict markers applied cleanly!
    let prompts = h.paseo.coder_prompts.lock().unwrap().clone();
    let conflict_prompt = prompts.last().expect("conflict recovery coder prompt");
    assert!(
        conflict_prompt.contains("Land Queue merge-conflict resolution (bounded recovery 1/1"),
        "{conflict_prompt}"
    );
    assert!(
        conflict_prompt.contains("`src/lib.rs`"),
        "{conflict_prompt}"
    );
    assert!(
        conflict_prompt.contains("feat: add wrapping sub helper on main"),
        "{conflict_prompt}"
    );
    assert!(
        conflict_prompt.contains("Use checked_mul to prevent i32 overflow."),
        "{conflict_prompt}"
    );
    assert!(
        conflict_prompt.contains("Overflow returns 0 via checked_mul().unwrap_or(0)"),
        "{conflict_prompt}"
    );
    let pre_edit_lib = h
        .paseo
        .coder_pre_edit_lib_rs
        .lock()
        .unwrap()
        .last()
        .cloned()
        .expect("captured pre-edit src/lib.rs");
    assert!(
        pre_edit_lib.contains("<<<<<<<") && pre_edit_lib.contains("wrapping_sub"),
        "expected 3-way conflict markers in working tree before coder ran, got:\n{pre_edit_lib}"
    );

    // Verify fresh independent review ran (NOT skipped/carried forward!).
    assert_eq!(
        h.paseo.review_providers.lock().unwrap().len(),
        reviews_before + 1,
        "conflict recovery must run a fresh independent review"
    );

    // Verify PR branch on bare repo was updated with the new commit based on `conflicting_main`
    // and the PR was automatically re-enqueued in The Pass!
    let recovered_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let pr_head_v2 = recovered_run.published_head.clone().unwrap();
    assert_ne!(pr_head_v2, pr_head_v1);
    assert_eq!(
        git_stdout(
            &h.bare_repo,
            &["rev-parse", &format!("refs/heads/{pr_branch}")]
        ),
        pr_head_v2
    );
    assert_eq!(
        git_stdout(&h.bare_repo, &["rev-parse", &format!("{pr_head_v2}^")]),
        conflicting_main
    );
    assert!(
        h.db.active_land_conflict(&run_id).await.unwrap().is_none(),
        "land_conflict round must be marked resolved"
    );

    let queue_entries =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(pr_number), None, false, 5)
            .await
            .unwrap();
    assert_eq!(queue_entries[0].state, LandQueueState::Queued);
    assert_eq!(queue_entries[0].queued_head, pr_head_v2);

    // 5. Final tick: The Pass verifies and merges the recovered PR onto `main`!
    let tick_merge = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(tick_merge.land_merged, 1);

    let final_lib = git_stdout(&h.bare_repo, &["show", "refs/heads/main:src/lib.rs"]);
    assert!(
        final_lib.contains("a.wrapping_sub(b)")
            && final_lib.contains("a.checked_mul(b).unwrap_or(0)"),
        "merged main must preserve both base commit and PR changes:\n{final_lib}"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_conflict_recovery_refuses_protected_paths_and_respects_budget_and_concurrent_push(
) {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;

    // 1. Run a controller-managed PR through to `pr_open` and enqueue it.
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "target_id": "demo",
            "issue_id": 92,
            "seq": 1,
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, _) = run_until_stage(&h, &run_id, "ready", 20).await;
    assert_eq!(stage, "ready");
    let ready_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let pr_head_v1 = ready_run.head.clone().unwrap();
    h.controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id,
            "head": pr_head_v1,
        }))
        .await
        .unwrap();
    let (stage, _) = run_until_stage(&h, &run_id, "pr_open", 15).await;
    assert_eq!(stage, "pr_open");
    let open_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let pr_url = open_run.pr_url.clone().unwrap();
    let (_, pr_number) = order_up_adapters::github::parse_pr_url(&pr_url).unwrap();
    let pr_branch = open_run.published_branch.clone().unwrap();

    register_open_pr(&h.github, pr_number, &pr_branch, &pr_head_v1);
    h.controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": pr_number,
        }))
        .await
        .unwrap();

    // 2. Trigger conflict #1 -> queues recovery (1/1).
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "src/lib.rs",
        "pub fn add(a: i32, b: i32) -> i32 {\n    a + b\n}\n\npub fn sub(a: i32, b: i32) -> i32 {\n    a.wrapping_sub(b)\n}\n\n#[test]\nfn existing_test() {\n    assert_eq!(add(2, 2), 4);\n}\n",
        "feat: first conflicting sub helper on main",
    );
    let tick1 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(tick1.land_dequeued, 1);
    let rec_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert!(
        matches!(rec_run.stage.as_str(), "queued" | "coding"),
        "expected conflict recovery to be queued or coding, got {}",
        rec_run.stage
    );

    // 3. Simulate a concurrent external push to the PR branch BEFORE recovery finishes!
    let external_head = push_file_commit(
        &h.bare_repo,
        &pr_branch,
        None,
        "src/external.rs",
        "pub fn external_edit() {}\n",
        "chore: concurrent external commit",
    );

    // Recovery runs coding -> verification -> review -> REFUSES to overwrite `external_head`
    // and lands fail-closed in `needs_you` with `land_conflict` closed as `stale`!
    let (stage, _) = run_until_stage(&h, &run_id, "needs_you", 30).await;
    assert_eq!(stage, "needs_you");
    let failed_run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert!(
        failed_run
            .summary
            .contains("refusing to overwrite concurrent commits"),
        "expected concurrent-push refusal, got: {}",
        failed_run.summary
    );
    assert_eq!(
        git_stdout(
            &h.bare_repo,
            &["rev-parse", &format!("refs/heads/{pr_branch}")]
        ),
        external_head,
        "must never overwrite concurrent commits on the PR branch"
    );
    assert!(h.db.active_land_conflict(&run_id).await.unwrap().is_none());

    // 4. Budget exhaustion check: restore `pr_open` at `external_head`, queue again, trigger a
    //    second conflict -> since default `land_conflict_recoveries == 1` is spent, The Pass
    //    must dequeue plainly without queueing a second recovery!
    h.db.record_run_event(order_up_db::RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: "pr_open".to_owned(),
        summary: "Restored open PR for budget check.".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    h.controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": pr_number,
        }))
        .await
        .unwrap();
    let tick2 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(tick2.land_dequeued, 1);
    let after_budget =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after_budget.stage, "pr_open",
        "exhausted recovery budget must not requeue another conflict recovery"
    );

    // 5. Protected-path guardrail check: create a second controller PR whose branch also modifies
    //    `.github/workflows/ci.yml` (protected path) + conflicts on `src/lib.rs`.
    h.tracker.issues.lock().unwrap().insert(
        93,
        Issue {
            id: 93,
            identifier: "LAB-93".to_owned(),
            project_id: 1,
            title: "Protected path conflict guardrail".to_owned(),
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
        },
    );
    let queued2 = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "target_id": "demo",
            "issue_id": 93,
            "seq": 1,
        }))
        .await
        .unwrap();
    let run_id_2 = queued2["run_id"].as_str().unwrap().to_owned();
    let (stage2, _) = run_until_stage(&h, &run_id_2, "ready", 20).await;
    assert_eq!(stage2, "ready");
    let ready_run_2 =
        h.db.read_handle()
            .run_by_id(&run_id_2)
            .await
            .unwrap()
            .unwrap();
    let pr2_head_orig = ready_run_2.head.clone().unwrap();
    h.controller
        .handle_rpc(json!({
            "action": "publish",
            "run_id": run_id_2,
            "head": pr2_head_orig,
        }))
        .await
        .unwrap();
    let (stage2, _) = run_until_stage(&h, &run_id_2, "pr_open", 15).await;
    assert_eq!(stage2, "pr_open");
    let open_run_2 =
        h.db.read_handle()
            .run_by_id(&run_id_2)
            .await
            .unwrap()
            .unwrap();
    let pr2_url = open_run_2.pr_url.clone().unwrap();
    let (_, pr2_number) = order_up_adapters::github::parse_pr_url(&pr2_url).unwrap();
    let pr2_branch = open_run_2.published_branch.clone().unwrap();

    // Add a protected-path commit to PR #2's branch and advance `main` with a conflicting edit.
    let pr2_protected_head = push_file_commit(
        &h.bare_repo,
        &pr2_branch,
        None,
        ".github/workflows/ci.yml",
        "name: ci\n",
        "ci: touch protected workflow",
    );
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "src/lib.rs",
        "pub fn add(a: i32, b: i32) -> i32 {\n    a + b\n}\n\npub fn sub(a: i32, b: i32) -> i32 {\n    a.saturating_sub(b)\n}\n\npub fn div(a: i32, b: i32) -> i32 {\n    if b == 0 { 0 } else { a / b }\n}\n\n#[test]\nfn existing_test() {\n    assert_eq!(add(2, 2), 4);\n}\n",
        "feat: conflicting div helper on main",
    );
    register_open_pr(&h.github, pr2_number, &pr2_branch, &pr2_protected_head);
    h.controller
        .handle_rpc(json!({
            "action": "land_queue_add",
            "repository": "example/demo",
            "pr_number": pr2_number,
        }))
        .await
        .unwrap();

    let tick3 = h
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(tick3.land_dequeued, 1);
    let after_protected =
        h.db.read_handle()
            .run_by_id(&run_id_2)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        after_protected.stage, "pr_open",
        "protected-path PR must fail closed and never auto-recover"
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn named_acceptance_test_witnesses_flow_through_verifier_and_fail_closed() {
    // 1. Passing run: controller sends `acceptance_tests` in verification payload and
    //    renders `test/<name>` PASS in both Verification and Acceptance evidence tables.
    let h = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
    )
    .await;
    h.tracker
        .issues
        .lock()
        .unwrap()
        .get_mut(&92)
        .unwrap()
        .description = Some(
        "[AC-mul] Multiply integers [check:test/math::mul_works]\n[AC-stage] Stage [check:verification/unit]"
            .into(),
    );
    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let (stage, summary) = run_until_stage(&h, id, "ready", 12).await;
    assert_eq!(stage, "ready", "{summary}");
    let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    h.controller
        .handle_rpc(json!({"action":"publish","run_id":id,"head":run.head}))
        .await
        .unwrap();
    let (stage, summary) = run_until_stage(&h, id, "pr_open", 5).await;
    assert_eq!(stage, "pr_open", "{summary}");
    let body = h.github.created_pr_bodies.lock().unwrap()[0].clone();
    assert!(
        body.contains("| `test` · `math::mul_works` | PASS | exact libtest witness |"),
        "missing named test verification row:\n{body}"
    );
    assert!(
        body.contains("| `AC-mul` | `test/math::mul_works` | PASS |"),
        "missing named test acceptance row:\n{body}"
    );
    assert!(
        body.contains("| `AC-stage` | `verification/unit` | PASS |"),
        "missing stage acceptance row:\n{body}"
    );
    close_writer(h.writer).await;

    // 2. Verifier omitting `acceptance_tests` evidence must fail closed before review/PR.
    let h2 = setup_harness_custom(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::without_phase_evidence(),
        None,
    )
    .await;
    h2.tracker
        .issues
        .lock()
        .unwrap()
        .get_mut(&92)
        .unwrap()
        .description = Some("[AC-mul] Multiply integers [check:test/math::mul_works]".into());
    let queued2 = h2
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id2 = queued2["run_id"].as_str().unwrap();
    let (stage2, summary2) = run_until_stage(&h2, id2, "needs_you", 10).await;
    assert_eq!(stage2, "needs_you", "{summary2}");
    assert!(h2.github.created_prs.lock().unwrap().is_empty());
    assert!(h2.paseo.review_providers.lock().unwrap().is_empty());
    let run2 = h2.db.read_handle().run_by_id(id2).await.unwrap().unwrap();
    assert!(
        run2.summary
            .contains("did not confirm passing exact libtest evidence"),
        "unexpected summary: {}",
        run2.summary
    );
    close_writer(h2.writer).await;
}

#[path = "full_pipeline/buzz_intake.rs"]
mod buzz_intake;
#[path = "full_pipeline/needs_you_reconcile.rs"]
mod needs_you_reconcile;

const MIXED_POLICY: &str = r#"
[providers.codex]
models = ["gpt-6.2-sol"]
[providers.claude]
models = ["claude-opus-5"]
[defaults]
coder = ["codex", "claude"]
[[floors]]
targets = ["demo"]
second_opinion = true
below_other_provider = "mixed"
"#;

#[tokio::test]
async fn review_pairing_changed_floor_requires_new_reviews_on_disjoint_rebase() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.state.join("mixed.toml");
            std::fs::write(&path, MIXED_POLICY.split("[[floors]]").next().unwrap()).unwrap();
            cfg.agents_policy_file = Some(path);
        },
    )
    .await;
    let path = h.state_dir.join("mixed.toml");
    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    assert_eq!(run_until_stage(&h, id, "ready", 20).await.0, "ready");
    assert_eq!(h.paseo.review_providers.lock().unwrap().len(), 1);
    std::fs::write(path, MIXED_POLICY).unwrap();
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "README.md",
        "updated",
        "docs: disjoint update",
    );
    h.db.record_run_event(RecordRunEventRequest {
        run_id: id.to_owned(),
        stage: "needs_you".to_owned(),
        summary: "Trigger rebase retry.".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    h.controller
        .handle_rpc(json!({"action":"retry","run_id":id}))
        .await
        .unwrap();
    assert_eq!(run_until_stage(&h, id, "ready", 20).await.0, "ready");
    let providers = h.paseo.review_providers.lock().unwrap().clone();
    assert_eq!(providers.len(), 3);
    assert_eq!(providers[0], "claude");
    let mut second_round = providers[1..].to_vec();
    second_round.sort();
    assert_eq!(second_round, ["claude", "codex"]);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn review_pairing_mixed_runs_independently_and_both_must_pass() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            let path = cfg.state.join("mixed.toml");
            std::fs::write(&path, MIXED_POLICY).unwrap();
            cfg.agents_policy_file = Some(path);
        },
    )
    .await;
    h.paseo.set_role_verdict(
        "review",
        json!({
            "verdict":"pass","findings":[],
            "test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":"ok"},
            "within_task_scope":true
        }),
    );
    h.paseo.set_role_verdict(
        "second-review",
        json!({
            "verdict":"pass",
            "findings":[{"severity":"blocker","file":"src/lib.rs","line":1,"summary":"regression"}],
            "test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":"ok"},
            "within_task_scope":true
        }),
    );
    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let (primary_tx, primary_rx) = tokio::sync::watch::channel(false);
    let db_read = h.db.read_handle();
    let run_id_for_hook = id.to_owned();
    {
        *h.paseo.review_hook.lock().unwrap() = Some(Arc::new(move |req| {
            let primary_tx = primary_tx.clone();
            let mut primary_rx = primary_rx.clone();
            let db_read = db_read.clone();
            let run_id_for_hook = run_id_for_hook.clone();
            Box::pin(async move {
                if req.role == "second-review" {
                    primary_rx
                        .wait_for(|&done| done)
                        .await
                        .expect("primary reviewer must signal completion");
                    tokio::time::timeout(Duration::from_secs(5), async {
                        loop {
                            let sessions = db_read
                                .run_worker_sessions(&run_id_for_hook)
                                .await
                                .unwrap_or_default();
                            if sessions
                                .iter()
                                .any(|s| s.role == "review" && s.status == "done")
                            {
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("primary reviewer must record done worker session");
                    tokio::task::yield_now().await;
                } else {
                    let _ = primary_tx.send(true);
                }
                None
            })
        }));
    }
    assert_eq!(
        run_until_stage(&h, id, "needs_you", 16).await.0,
        "needs_you"
    );
    let rounds = h.db.rounds_for_run_kind(id, "review").await.unwrap();
    assert_eq!(rounds.len(), 1);
    assert_eq!(rounds[0].outcome.as_deref(), Some("escalate"));
    let mut providers = h.paseo.review_providers.lock().unwrap().clone();
    providers.sort();
    assert_eq!(providers, ["claude", "codex"]);
    let text = order_up_controller::metrics_export::render_snapshot(&h.db.read_handle(), 0.0)
        .await
        .unwrap();
    for (name, labels) in [
        (
            "kitchen_review_pairing_verdicts_total",
            r#"role="review",independence="other-provider",verdict="pass"} 1"#,
        ),
        (
            "kitchen_review_pairing_verdicts_total",
            r#"role="second-review",independence="fresh-session",verdict="escalate"} 1"#,
        ),
        (
            "kitchen_review_findings_total",
            r#"role="second-review",independence="fresh-session",severity="blocker"} 1"#,
        ),
        ("kitchen_review_overlap_total", r#"match="second_only"} 1"#),
    ] {
        assert!(
            text.lines()
                .any(|line| line.starts_with(name) && line.ends_with(labels)),
            "{text}"
        );
    }
}

async fn landing_harness(settings: &str, raw: bool) -> TestHarness {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |config| {
            let path = config.projects_file.as_ref().unwrap();
            let mut text = std::fs::read_to_string(path).unwrap();
            if raw {
                text.push_str(&format!(
                    "land = 'fast-forward'\nremote = '{}'\n",
                    config.repositories["demo"]
                ));
            }
            text.push_str(settings);
            std::fs::write(path, text).unwrap();
            if settings.contains("agent:") {
                let agents = config.state.join("agents.toml");
                std::fs::write(
                    &agents,
                    r#"
[approvers.second]
provider = "claude"
model = "claude-sonnet-4-6"
prompt = "Check correctness and compatibility."
schema = "approval.json"
"#,
                )
                .unwrap();
                std::fs::write(config.state.join("approval.json"), "{}").unwrap();
                config.agents_policy_file = Some(agents);
            }
        },
    )
    .await;
    *h.paseo.agent_log_items.lock().unwrap() = vec![json!({
        "type": "assistant_message",
        "text": "Implemented change and ran tests."
    })];
    h
}

async fn git_approval_harness() -> TestHarness {
    landing_harness("merge='approval'\napprovers=['person:operator']", true).await
}

async fn reviewed_run(h: &TestHarness) -> (String, String) {
    let result = h
        .controller
        .handle_rpc(json!({
            "action":"queue", "issue_id":92, "seq":1, "target_id":"demo"
        }))
        .await
        .unwrap();
    let id = result["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(h, &id, "ready", 16).await;
    assert_eq!(stage, "ready", "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    (id, run.head.unwrap())
}

#[tokio::test]
async fn git_queue_manual_waits_for_the_operator_after_review() {
    let h = landing_harness("", true).await;
    let (id, head) = reviewed_run(&h).await;
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert!(h.db.git_queue().await.unwrap().is_empty());
    let status = h
        .controller
        .handle_rpc(json!({"action":"queue_status"}))
        .await
        .unwrap();
    assert_eq!(status["git_queue"][0]["can_enqueue"], true);
    h.controller
        .handle_rpc(json!({"action":"enqueue","run_id":id,"head":head}))
        .await
        .unwrap();
    let entries = h.db.git_queue().await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].request.enqueued_by, "person:operator");
    close_writer(h.writer).await;
}

#[tokio::test]
async fn git_queue_rejects_an_unlisted_operator() {
    let h = landing_harness("merge='approval'\napprovers=['person:other']", true).await;
    let (id, head) = reviewed_run(&h).await;
    let error = h
        .controller
        .handle_rpc(json!({"action":"enqueue","run_id":id,"head":head}))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("not an enrolled approver"));
    assert!(h.db.git_queue().await.unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn git_queue_launches_named_approver_and_binds_decision_to_head() {
    let h = landing_harness("merge='approval'\napprovers=['agent:second']", true).await;
    let (_, head) = reviewed_run(&h).await;
    // The queue runs before the pipeline transitions to ready in each tick.
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    let entries = h.db.git_queue().await.unwrap();
    assert_eq!(entries.len(), 1);
    let request = &entries[0].request;
    assert_eq!(request.enqueued_by, "agent:second");
    let proof: Value = serde_json::from_str(request.approval.as_deref().unwrap()).unwrap();
    assert_eq!(proof["head"], head);
    assert_eq!(proof["decision"], "approve");
    assert!(h
        .paseo
        .review_agent_ids
        .lock()
        .unwrap()
        .contains_key(&Uuid::parse_str(proof["session"].as_str().unwrap()).unwrap()));
    let reg = h.controller.config().load_registry();
    let profile = &reg.targets["demo"];
    assert!(request.permits(profile));
    let mut moved = request.clone();
    moved.source_head = "b".repeat(40);
    assert!(!moved.permits(profile));
    let mut review: Value = serde_json::from_str(&moved.review_receipt).unwrap();
    review["head"] = json!(moved.source_head);
    moved.review_receipt = review.to_string();
    assert!(
        !moved.permits(profile),
        "a new review cannot carry the old approval"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn git_queue_does_not_retry_a_declined_agent_approval() {
    let h = landing_harness("merge='approval'\napprovers=['agent:second']", true).await;
    let (id, head) = reviewed_run(&h).await;
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    let sessions = h.paseo.review_agent_ids.lock().unwrap().len();
    // The effective verdict must override a nominal pass. A second launch
    // would receive the mock's default clean pass and incorrectly enqueue.
    h.paseo.push_verdict(json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {
            "weakened": true,
            "hardcoded_or_special_cased": false,
            "notes": "A regression assertion was removed."
        },
        "within_task_scope": true
    }));
    for _ in 0..2 {
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert!(h.db.git_queue().await.unwrap().is_empty());
    }
    let key = format!("git-approval:{id}:{}:{head}", run.attempt);
    let proof = h.db.setting_value(&key).await.unwrap().unwrap();
    assert_eq!(proof["decision"], "decline");
    assert_eq!(h.paseo.review_agent_ids.lock().unwrap().len(), sessions + 1);
    close_writer(h.writer).await;
}

async fn reviewed_pr(h: &TestHarness) -> (String, String, String) {
    let (id, head) = reviewed_run(h).await;
    h.controller
        .handle_rpc(json!({"action":"publish","run_id":id,"head":head}))
        .await
        .unwrap();
    let (stage, summary) = run_until_stage(h, &id, "pr_open", 10).await;
    assert_eq!(stage, "pr_open", "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    let branch = run.published_branch.unwrap();
    register_open_pr(&h.github, 42, &branch, &head);
    (id, head, branch)
}

#[tokio::test]
async fn land_queue_approval_rejects_a_new_push_to_the_reviewed_pr() {
    let h = landing_harness("merge='approval'\napprovers=['person:operator']", false).await;
    let (id, head, branch) = reviewed_pr(&h).await;
    assert!(h.db.active_land_queue().await.unwrap().is_empty());
    let moved = push_file_commit(
        &h.bare_repo,
        &branch,
        None,
        "new.txt",
        "unreviewed",
        "feat: extend change",
    );
    for candidate in [&head, &moved] {
        assert!(h
            .controller
            .handle_rpc(json!({"action":"enqueue","run_id":id,"head":candidate}))
            .await
            .is_err());
    }
    assert!(h.db.active_land_queue().await.unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn land_queue_review_automatically_enrolls_only_the_reviewed_pr_head() {
    let h = landing_harness("merge='review'", false).await;
    let (id, head, _) = reviewed_pr(&h).await;
    assert!(h
        .controller
        .handle_rpc(json!({"action":"land_queue_add","target_id":"demo","pr_number":42}))
        .await
        .is_err());
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    let entries =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(42), None, false, 10)
            .await
            .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].queued_head, head);
    assert_eq!(entries[0].queued_by, "controller");
    assert_eq!(entries[0].run_id.as_deref(), Some(id.as_str()));
    close_writer(h.writer).await;
}

#[derive(Default)]
struct PlainGitFetch(AtomicBool);

#[async_trait]
impl CommandRunner for PlainGitFetch {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        if spec.args.iter().any(|arg| arg == "refs/heads/topic")
            && spec.args.iter().any(|arg| arg == "fetch")
        {
            assert!(!spec
                .args
                .iter()
                .any(|arg| arg.contains("gh auth git-credential")));
            self.0.store(true, Ordering::SeqCst);
        }
        TokioCommandRunner::new().run(spec).await
    }

    async fn run_tail(&self, spec: CommandSpec, tail_bytes: usize) -> AdapterResult<CommandOutput> {
        TokioCommandRunner::new().run_tail(spec, tail_bytes).await
    }
}

#[tokio::test]
async fn git_queue_fetches_existing_branch_without_gh_and_revokes_disabled_target() {
    let h = git_approval_harness().await;
    let base = git_stdout(&h.bare_repo, &["rev-parse", "main"]);
    let head = push_file_commit(
        &h.bare_repo,
        "topic",
        Some(&base),
        "tests/mul.rs",
        "#[test] fn mul() { assert_eq!(3 * 4, 12); }",
        "test: cover multiplication",
    );
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: head.clone(),
            branch: "topic".into(),
            pr_url: None,
        });
    let queued = h
        .controller
        .handle_rpc(json!({
            "action":"queue","issue_id":92,"seq":1,"target_id":"demo"
        }))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let runner = Arc::new(PlainGitFetch::default());
    let mut context = h.controller.pipeline_context();
    context.git = GitOps::new(runner.clone());
    for stage in ["queued", "coding"] {
        let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
        assert_eq!(run.stage, stage, "{}", run.summary);
        context
            .step_run(&run, CancellationToken::new())
            .await
            .unwrap();
    }
    assert!(runner.0.load(Ordering::SeqCst));
    let (stage, summary) = run_until_stage(&h, id, "ready", 16).await;
    assert_eq!(stage, "ready", "{summary}");
    h.controller
        .handle_rpc(json!({"action":"enqueue","run_id":id,"head":head}))
        .await
        .unwrap();
    let path = h.controller.config().projects_file.as_ref().unwrap();
    let enabled = std::fs::read_to_string(path).unwrap();
    let (disabled, _) = enabled.split_once("land =").unwrap();
    std::fs::write(path, disabled).unwrap();
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    let entries = h.db.git_queue().await.unwrap();
    assert_eq!(entries[0].state.as_str(), "needs_you");
    assert!(entries[0].message.as_deref().unwrap().contains("disabled"));
    std::fs::write(path, enabled).unwrap();
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(h.db.git_queue().await.unwrap(), entries);
    assert_eq!(git_stdout(&h.bare_repo, &["rev-parse", "main"]), base);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn git_queue_approval_is_bound_to_owner_and_reviewed_head() {
    let h = git_approval_harness().await;
    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let (stage, summary) = run_until_stage(&h, id, "ready", 16).await;
    assert_eq!(stage, "ready", "{summary}");
    let status = h
        .controller
        .handle_rpc(json!({"action":"queue_status"}))
        .await
        .unwrap();
    let ready = &status["git_queue"][0];
    assert_eq!(ready["state"], "approval");
    assert_eq!(ready["can_approve"], true);
    let head = ready["source_head"].as_str().unwrap();
    for req in [
        json!({"action":"enqueue","run_id":id,"head":"a".repeat(40)}),
        json!({"action":"enqueue","run_id":id,"head":head,"approver":"agent:operator"}),
        json!({"action":"publish","run_id":id,"head":head}),
    ] {
        assert!(h.controller.handle_rpc(req).await.is_err());
    }
    assert!(h.db.git_queue().await.unwrap().is_empty());
    let result = h
        .controller
        .handle_rpc(json!({"action":"enqueue","run_id":id,"head":head}))
        .await
        .unwrap();
    let entries = h.db.git_queue().await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].request.enqueued_by, "person:operator");
    assert_eq!(entries[0].request.source_head, head);
    h.controller
        .handle_rpc(json!({"action":"dequeue","id":result["id"]}))
        .await
        .unwrap();
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(
        h.db.git_queue().await.unwrap()[0].state.as_str(),
        "cancelled"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn auto_open_pr_default_skips_ready_and_marks_pr_ready() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    // Default projects.toml omits `auto_open_pr`, which defaults to `true`.
    std::fs::write(
        h._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual merge and rollout."
"#,
    )
    .unwrap();

    let res = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = res["run_id"].as_str().unwrap().to_owned();

    // Without any manual `publish` RPC, the run skips `ready` and reaches `pr_open`.
    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open", "summary: {summary}");
    assert!(
        summary.contains("Pull request open (ready for review):"),
        "expected open-PR summary, got: {summary}"
    );
    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let head = row.head.as_deref().expect("verified head");
    assert_eq!(
        h.github.ready_prs.lock().unwrap().as_slice(),
        &[(42, head.to_owned())]
    );
    // Verify the run never paused in `ready`.
    let detail =
        h.db.read_handle()
            .run_detail(&run_id, &[])
            .await
            .unwrap()
            .unwrap();
    assert!(
        detail.transitions.iter().all(|e| e.stage != "ready"),
        "auto_open_pr=true should skip stage=ready; stages: {:?}",
        detail
            .transitions
            .iter()
            .map(|e| &e.stage)
            .collect::<Vec<_>>()
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn auto_open_pr_adopts_sandbox_draft_updates_body_and_marks_ready() {
    auto_open_sandbox_draft(false, false).await;
}

#[tokio::test]
async fn auto_open_pr_posts_review_on_draft_before_promotion() {
    auto_open_sandbox_draft(true, false).await;
    auto_open_sandbox_draft(true, true).await;
}

async fn auto_open_sandbox_draft(post_review: bool, fail_comment: bool) {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    std::fs::write(
        h._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
deployment = "Manual merge and rollout."
"#,
    )
    .unwrap();
    if post_review {
        let file = h._tmp.path().join("projects.toml");
        let projects = std::fs::read_to_string(&file).unwrap();
        std::fs::write(
            file,
            format!("{projects}\npost_review_comment = true\nallow_root_agents_md_edits = true\n"),
        )
        .unwrap();
        h.github.fail_comment.store(fail_comment, Ordering::SeqCst);
    }
    let base = if post_review {
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "AGENTS.md",
            "Read README.md.\n",
            "docs: seed guidance",
        )
    } else {
        git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"])
    };
    let remote_head = push_file_commit(
        &h.bare_repo,
        "order-up/sandbox-auto-open",
        Some(&base),
        if post_review {
            "AGENTS.md"
        } else {
            "src/lib.rs"
        },
        if post_review {
            "Read README.md and the architecture guide.\n"
        } else {
            r#"pub fn add(a: i32, b: i32) -> i32 {
    a + b
}

pub fn mul(a: i32, b: i32) -> i32 {
    a * b
}

#[test]
fn existing_test() {
    assert_eq!(add(2, 2), 4);
}

#[test]
fn mul_test() {
    assert_eq!(mul(3, 4), 12);
}
"#
        },
        "feat: update sandbox candidate for auto-open",
    );
    let sandbox_pr = "https://github.com/example/demo/pull/77".to_owned();
    *h.github.head_sha.lock().unwrap() = remote_head.clone();
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: remote_head.clone(),
            branch: "order-up/sandbox-auto-open".to_owned(),
            pr_url: Some(sandbox_pr.clone()),
        });

    if post_review {
        let mut draft = register_open_pr(&h.github, 77, "order-up/sandbox-auto-open", &remote_head);
        draft.is_draft = true;
        h.github.landing_prs.lock().unwrap().insert(77, draft);
    }
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open", "summary: {summary}");
    if fail_comment {
        assert!(summary.contains("Review comment not posted"), "{summary}");
        assert!(h.github.ready_prs.lock().unwrap().is_empty());
        assert!(h.github.landing_prs.lock().unwrap()[&77].is_draft);
        close_writer(h.writer).await;
        return;
    }
    if post_review {
        let comments = h.github.comments.lock().unwrap().clone();
        assert_eq!(comments.len(), 1);
        assert_eq!(comments[0].0, 77);
        assert!(comments[0].1.contains(&remote_head));
        assert!(comments[0].1.contains("Independent agent review by"));
    }
    assert!(
        summary.contains("Pull request open (ready for review):"),
        "{summary}"
    );
    assert!(
        h.github.created_prs.lock().unwrap().is_empty(),
        "should adopt sandbox PR without calling create_draft_pr"
    );
    let body_updates = h.github.updated_pr_bodies.lock().unwrap().clone();
    assert_eq!(body_updates.len(), 1);
    assert_eq!(body_updates[0].0, 77);
    assert!(
        body_updates[0].1.contains(&remote_head),
        "expected PR body to include verified head evidence, got:\n{}",
        body_updates[0].1
    );
    assert_eq!(
        h.github.ready_prs.lock().unwrap().as_slice(),
        &[(77, remote_head.clone())]
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn auto_open_pr_remote_read_only_leaves_sandbox_pr_draft() {
    assert_read_only_pr_stays_draft(false).await;
}

#[tokio::test]
async fn auto_open_pr_leaves_draft_when_only_the_repository_is_read_only() {
    assert_read_only_pr_stays_draft(true).await;
}

async fn assert_read_only_pr_stays_draft(github_write_enabled: bool) {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        move |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.github_write_enabled = github_write_enabled;
        },
    )
    .await;
    std::fs::write(
        h._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
deployment = "Manual merge and rollout."
"#,
    )
    .unwrap();
    h.github.read_only_writes.store(true, Ordering::SeqCst);
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let remote_head = push_file_commit(
        &h.bare_repo,
        "order-up/sandbox-ro",
        Some(&base),
        "src/lib.rs",
        r#"pub fn add(a: i32, b: i32) -> i32 {
    a + b
}

pub fn mul(a: i32, b: i32) -> i32 {
    a * b
}

#[test]
fn existing_test() {
    assert_eq!(add(2, 2), 4);
}

#[test]
fn mul_test() {
    assert_eq!(mul(3, 4), 12);
}
"#,
        "feat: add mul read-only remote",
    );
    let sandbox_pr = "https://github.com/example/demo/pull/88".to_owned();
    *h.github.head_sha.lock().unwrap() = remote_head.clone();
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: remote_head.clone(),
            branch: "order-up/sandbox-ro".to_owned(),
            pr_url: Some(sandbox_pr.clone()),
        });

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open", "summary: {summary}");
    assert!(
        summary.contains("Draft pull request:"),
        "read-only remote daemon should keep PR draft: {summary}"
    );
    assert!(h.github.ready_prs.lock().unwrap().is_empty());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn auto_merge_bounds_omitted_auto_enrolls_after_publish_and_merges() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    // Target enables `merge = "review"` with NO `[merge.auto_bounds]` (like order-up itself):
    // must auto-open, immediately enroll into LandQueue, and merge once checks pass.
    std::fs::write(
        h._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual merge and rollout."
merge = "review"
"#,
    )
    .unwrap();

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open", "summary: {summary}");
    assert!(summary.contains("Pull request open (ready for review):"));

    // Immediately auto-enrolled into LandQueue right after `step_publish`!
    let entries =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(42), None, false, 5)
            .await
            .unwrap();
    assert_eq!(entries.len(), 1, "expected immediate LandQueue enrollment");
    assert_eq!(entries[0].run_id.as_deref(), Some(run_id.as_str()));

    // Advance LandQueue ticks -> merges cleanly via normal merge_pr.
    for _ in 0..8 {
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        if !h.github.merged_prs.lock().unwrap().is_empty() {
            break;
        }
    }
    assert_eq!(h.github.merged_prs.lock().unwrap().len(), 1);
    assert_eq!(h.github.merged_prs.lock().unwrap()[0].0, 42);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn auto_merge_bounds_enabled_enforces_bounds_at_enroll_and_before_merge() {
    // Part 1: Excluded path (`deploy/charts/values.yaml`) fails closed at enrollment and
    // leaves PR Open (Ready for review) with structured reason.
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    std::fs::write(
        h._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
deployment = "Manual merge and rollout."

[targets.demo.merge]
land = "forge"
mode = "review"

[targets.demo.merge.auto_bounds]
enabled = true
"#,
    )
    .unwrap();
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let excluded_head = push_file_commit(
        &h.bare_repo,
        "order-up/excluded-deploy",
        Some(&base),
        "deploy/charts/values.yaml",
        "replicas: 2\n",
        "chore: bump replicas in deploy",
    );
    let sandbox_pr = "https://github.com/example/demo/pull/91".to_owned();
    let mut pr91 = register_open_pr(&h.github, 91, "order-up/excluded-deploy", &excluded_head);
    pr91.is_draft = true;
    pr91.files = vec!["deploy/charts/values.yaml".to_owned()];
    h.github.landing_prs.lock().unwrap().insert(91, pr91);
    *h.github.head_sha.lock().unwrap() = excluded_head.clone();
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: excluded_head.clone(),
            branch: "order-up/excluded-deploy".to_owned(),
            pr_url: Some(sandbox_pr),
        });

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();

    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open", "summary: {summary}");
    assert!(
        summary.contains("Auto-merge skipped [exclude_paths]"),
        "expected structured exclude_paths reason, got: {summary}"
    );
    // PR was promoted to Ready for review, NOT enrolled into LandQueue, and NOT merged.
    assert_eq!(
        h.github.ready_prs.lock().unwrap().as_slice(),
        &[(91, excluded_head.clone())]
    );
    assert!(h
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(91), None, false, 5)
        .await
        .unwrap()
        .is_empty());
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    close_writer(h.writer).await;

    // Part 2: Qualifying small PR enrolls immediately, then `main` CI turns red BEFORE `merge_pr`:
    // `verify_land_policy_for_merge` catches it right before `merge_pr` and dequeues with
    // `Auto-merge skipped [pause_on_main_red]`, leaving PR Open with zero merges!
    let h2 = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    *h2.paseo.agent_log_items.lock().unwrap() = vec![json!({
        "type": "assistant_message",
        "text": "Implemented feature and ran verification."
    })];
    std::fs::write(
        h2._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual merge and rollout."

[targets.demo.merge]
land = "forge"
mode = "review"

[targets.demo.merge.auto_bounds]
enabled = true
"#,
    )
    .unwrap();
    let queued2 = h2
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id2 = queued2["run_id"].as_str().unwrap().to_owned();
    let (stage2, summary2) = run_until_stage(&h2, &run_id2, "pr_open", 20).await;
    assert_eq!(stage2, "pr_open", "summary: {summary2}");

    let entries2 = h2
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(42), None, false, 5)
        .await
        .unwrap();
    assert_eq!(
        entries2.len(),
        1,
        "qualifying PR must enroll into LandQueue"
    );

    // Flip `main` CI red AFTER enrollment, before LandQueue merges PR #42!
    h2.github.commit_checks_report.lock().unwrap().failed.push(
        order_up_adapters::github::FailedCheckDetail {
            name: "ci/main-test".to_owned(),
            conclusion: "failure".to_owned(),
            details_url: None,
            summary: None,
        },
    );

    for _ in 0..8 {
        h2.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        let rows = h2
            .db
            .read_handle()
            .list_land_queue(Some("example/demo"), Some(42), None, false, 5)
            .await
            .unwrap();
        if rows[0].state == order_up_core::land_queue::LandQueueState::Dequeued {
            break;
        }
    }
    let final_entries = h2
        .db
        .read_handle()
        .list_land_queue(Some("example/demo"), Some(42), None, false, 5)
        .await
        .unwrap();
    assert_eq!(
        final_entries[0].state,
        order_up_core::land_queue::LandQueueState::Dequeued
    );
    assert!(
        final_entries[0]
            .reason
            .contains("Auto-merge skipped [pause_on_main_red]"),
        "expected pause_on_main_red dequeue reason, got: {:?}",
        final_entries[0].reason
    );
    assert!(
        h2.github.merged_prs.lock().unwrap().is_empty(),
        "PR must NOT merge while main CI is red"
    );
    close_writer(h2.writer).await;
}

#[tokio::test]
async fn auto_merge_bounds_works_with_land_dry_run_shadow_mode() {
    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.land_dry_run = true;
        },
    )
    .await;
    std::fs::write(
        h._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual merge and rollout."

[targets.demo.merge]
land = "forge"
mode = "review"

[targets.demo.merge.auto_bounds]
enabled = true
"#,
    )
    .unwrap();
    *h.paseo.agent_log_items.lock().unwrap() = vec![json!({
        "type": "assistant_message",
        "text": "Implemented feature and ran verification."
    })];

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open", "summary: {summary}");

    // Qualifying PR enrolled into LandQueue and passes AutoMergeBounds under land_dry_run=true.
    let entries =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(42), None, false, 5)
            .await
            .unwrap();
    assert_eq!(entries.len(), 1);

    for _ in 0..8 {
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
    }
    // DryRunGitHub intercepted merge_pr -> zero real merges!
    assert!(
        h.github.merged_prs.lock().unwrap().is_empty(),
        "land_dry_run=true must never execute a real merge"
    );
    let after =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(42), None, false, 5)
            .await
            .unwrap();
    assert!(
        after[0].reason.contains("DRY_RUN_SIMULATED"),
        "expected DryRunGitHub simulated landing refusal, got: {:?}",
        after[0].reason
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn auto_bounds_blocks_auto_merge_when_coder_logs_are_missing() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    std::fs::write(
        h._tmp.path().join("projects.toml"),
        r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
status_context = "kitchen/verification"
deployment = "Manual merge and rollout."

[targets.demo.merge]
land = "forge"
mode = "review"

[targets.demo.merge.auto_bounds]
enabled = true
"#,
    )
    .unwrap();
    // Leave `agent_log_items` empty: fail-closed `block_irreversible_assumptions` must
    // keep the PR Open for human merge instead of enrolling it in LandQueue.
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 20).await;
    assert_eq!(stage, "pr_open", "summary: {summary}");
    assert!(
        summary.contains("Auto-merge skipped [block_irreversible_assumptions]"),
        "expected fail-closed block_irreversible_assumptions routing, got: {summary}"
    );
    assert!(
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(42), None, false, 5)
            .await
            .unwrap()
            .is_empty(),
        "PR with missing coder logs must not enroll into LandQueue"
    );
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn direct_sandbox_manager_starts_job_from_bind_callback_on_real_thread_root() {
    let roster_dir = TempDir::new().unwrap();
    let channel_id = Uuid::new_v4().to_string();
    let agent_codex_pk = "a".repeat(64);
    let agent_claude_pk = "b".repeat(64);
    let roster_path = roster_dir.path().join("buzz-agents.json");
    std::fs::write(
        &roster_path,
        serde_json::to_vec(&json!([
            {
                "id": "codex",
                "label": "Codex",
                "agent": agent_codex_pk,
                "channel": channel_id
            },
            {
                "id": "claude",
                "label": "Claude",
                "agent": agent_claude_pk,
                "channel": channel_id
            }
        ]))
        .unwrap(),
    )
    .unwrap();
    let token_file = roster_dir.path().join("manager.token");
    std::fs::write(&token_file, "direct-manager-secret\n").unwrap();

    let ingest_url = "http://order-up-server.buzz-paseo.svc.cluster.local:8741/api/v1/job-events";
    let mut h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.buzz_agents_file = Some(roster_path.clone());
            cfg.job_events = Some(order_up_adapters::buzz::BuzzJobEventsConfig {
                receiver_cli_path: PathBuf::from("/usr/local/bin/buzz-job-receiver"),
                state_dir: PathBuf::new(),
                key_file: PathBuf::new(),
                relay_url: "wss://relay.example.com".to_owned(),
                relay_addr: None,
                manager_pubkey: "1".repeat(64),
                chat_owner_pubkey: "2".repeat(64),
                namespace: "buzz-agent-dev".to_owned(),
                lifetime_secs: 14400,
                isolated: true,
                timeout_secs: 60,
                sandbox_manager_url: Some(
                    "http://buzz-sandbox-manager.buzz-sandbox-manager.svc.cluster.local:8081"
                        .to_owned(),
                ),
                sandbox_manager_token_file: Some(token_file.clone()),
                ingest_url: Some(ingest_url.to_owned()),
                developer: Some("tee8z".to_owned()),
            });
        },
    )
    .await;

    let mock_manager = Arc::new(order_up_adapters::buzz::MockDirectSandboxManagerClient::new());
    h.controller = h
        .controller
        .with_direct_sandbox_manager(mock_manager.clone());
    *h.paseo.coder_status_override.lock().unwrap() = Some("running".to_owned());

    // Attempt 1 (initial draft creation, run.pr_url == None): allow_open_revision MUST be false.
    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(&h, &run_id, "coding", 10).await;
    assert_eq!(stage, "coding", "summary: {summary}");

    // No sandbox starts before `buzz acp-bridge` signs the real thread root.
    assert!(
        mock_manager.start_calls().is_empty(),
        "direct mode must not call start_job before the coder launch binds a thread"
    );
    let nonce1 = {
        let prompts = h.paseo.coder_prompts.lock().unwrap();
        assert_eq!(prompts.len(), 1);
        assert!(
            prompts[0].contains("buzz-job-git"),
            "isolated direct launch should still include buzz-job-git instructions"
        );
        assert!(prompts[0].contains("**/AGENTS.md"));
        assert!(prompts[0].contains("Skip `buzz-subagent review`"));
        bind_marker_nonce(&prompts[0])
    };
    let root1 = "e".repeat(64);
    h.controller
        .bind_job_thread(order_up_controller::BindThreadRequest {
            nonce: nonce1.clone(),
            agent: agent_codex_pk.clone(),
            channel_id: channel_id.clone(),
            thread_root: root1.clone(),
        })
        .await
        .expect("bind callback starts the direct sandbox");

    let calls1 = mock_manager.start_calls();
    assert_eq!(calls1.len(), 1, "expected 1 direct start_job call");
    let first = &calls1[0];
    assert_eq!(first.developer, "tee8z");
    assert_eq!(first.agent_pubkey, agent_codex_pk);
    assert_eq!(first.channel_id, channel_id);
    assert_eq!(
        first.thread_root, root1,
        "the sandbox must be annotated with the real signed thread root"
    );
    assert!(!first.job_events.allow_open_revision);
    assert!(first.job_events.isolated);
    let policy: serde_json::Value =
        serde_json::from_str(&first.env["ORDER_UP_PUBLISH_POLICY"]).unwrap();
    assert_eq!(
        policy["base"],
        git_stdout(&h.bare_repo, &["rev-parse", "main"])
    );
    assert!(policy["protected_paths"]
        .as_array()
        .unwrap()
        .contains(&json!("AGENTS.md")));
    assert_eq!(first.job_events.scope.run, run_id);
    assert_eq!(first.job_events.scope.attempt, "1");
    assert_eq!(first.job_events.repository.as_deref(), Some("example/demo"));
    assert_eq!(first.job_events.ingest_url.as_deref(), Some(ingest_url));
    assert!(first.job_events.owner.is_none());
    assert!(first.job_events.grant.is_none());

    let assignments =
        h.db.rounds_for_run_kind(&run_id, "coder_assignment")
            .await
            .unwrap();
    let detail: serde_json::Value =
        serde_json::from_str(assignments[0].detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["session"], first.job_events.scope.session);
    assert_eq!(
        detail["job_usage"]["project"],
        first.job_events.scope.project
    );
    assert_eq!(detail["job_usage"]["repository"], "example/demo");

    let token1 = first
        .job_events
        .ingest_token
        .as_deref()
        .expect("minted scoped observer token");
    let resolved1 =
        order_up_db::controller_events::resolve_observer_token(h.db.readers(), token1, h.db.now())
            .await
            .unwrap()
            .expect("token1 must resolve in controller_event_tokens");
    assert_eq!(
        resolved1.observer,
        Some(order_up_db::controller_events::Observer::Gate)
    );
    assert_eq!(resolved1.repo.as_deref(), Some("example/demo"));
    assert_eq!(resolved1.run_id.as_deref(), Some(run_id.as_str()));
    assert_eq!(resolved1.attempt, Some(1));
    assert_eq!(
        resolved1.capability,
        order_up_db::controller_events::TokenCapability::JobEvents
    );
    assert!(!resolved1.allows_controller_events());
    assert!(
        mock_manager.stop_calls().is_empty(),
        "a successful launch must not stop its sandbox"
    );

    // Attempt 2 (open-PR revision on controller-owned order-up/* branch): allow_open_revision MUST be true.
    let pr_url = "https://github.com/example/demo/pull/42";
    h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run_id.clone(),
        published_branch: Some(format!("order-up/lab-92-{}", &run_id[..8])),
        pr_url: Some(pr_url.to_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
    h.db.record_run_event(order_up_db::RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: "needs_you".to_owned(),
        summary: "Trigger open-PR revision.".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    h.controller
        .handle_rpc(json!({ "action": "retry", "run_id": run_id }))
        .await
        .unwrap();

    let (stage2, summary2) = run_until_stage(&h, &run_id, "coding", 10).await;
    assert_eq!(stage2, "coding", "summary2: {summary2}");
    assert_eq!(mock_manager.start_calls().len(), 1);
    let nonce2 = {
        let prompts = h.paseo.coder_prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2);
        assert!(prompts[1].contains("--pr 42"));
        bind_marker_nonce(&prompts[1])
    };
    assert_ne!(nonce1, nonce2);
    // The retry may move to the other provider; bind as the agent it reserved.
    let provider2 =
        h.db.coding_session(&run_id, 2)
            .await
            .unwrap()
            .expect("attempt 2 coding session")
            .provider;
    let agent2 = if provider2 == "claude" {
        agent_claude_pk.clone()
    } else {
        agent_codex_pk.clone()
    };
    let root2 = "d".repeat(64);
    h.controller
        .bind_job_thread(order_up_controller::BindThreadRequest {
            nonce: nonce2,
            agent: agent2.clone(),
            channel_id: channel_id.clone(),
            thread_root: root2.clone(),
        })
        .await
        .expect("attempt 2 bind starts the direct sandbox");

    let calls2 = mock_manager.start_calls();
    assert_eq!(calls2.len(), 2, "expected 2nd direct start_job call");
    let second = &calls2[1];
    assert!(
        second.job_events.allow_open_revision,
        "revising an existing controller-owned PR on order-up/* must set allow_open_revision=true"
    );
    assert_eq!(second.job_events.scope.run, run_id);
    assert_eq!(second.job_events.scope.attempt, "2");
    let token2 = second
        .job_events
        .ingest_token
        .as_deref()
        .expect("attempt 2 minted scoped observer token");
    assert_ne!(token1, token2, "each attempt should mint a fresh token");
    let resolved2 =
        order_up_db::controller_events::resolve_observer_token(h.db.readers(), token2, h.db.now())
            .await
            .unwrap()
            .expect("token2 must resolve in controller_event_tokens");
    assert_eq!(
        resolved2.observer,
        Some(order_up_db::controller_events::Observer::Gate)
    );
    assert_eq!(resolved2.repo.as_deref(), Some("example/demo"));
    assert_eq!(resolved2.run_id.as_deref(), Some(run_id.as_str()));
    assert_eq!(resolved2.attempt, Some(2));
    assert_eq!(
        resolved2.capability,
        order_up_db::controller_events::TokenCapability::JobEvents
    );

    assert_eq!(second.thread_root, root2);
    assert_eq!(second.agent_pubkey, agent2);

    close_writer(h.writer).await;
}

/// Extract the single-use bind nonce from a coder prompt's leading marker line.
fn bind_marker_nonce(prompt: &str) -> String {
    let first_line = prompt.lines().next().unwrap_or_default();
    assert!(
        first_line.starts_with(order_up_adapters::buzz::JOB_BIND_MARKER_PREFIX)
            && first_line.ends_with(order_up_adapters::buzz::JOB_BIND_MARKER_SUFFIX),
        "expected a leading <!-- order-up-bind:<nonce> --> marker, got: {first_line}"
    );
    let nonce = first_line
        .trim_start_matches(order_up_adapters::buzz::JOB_BIND_MARKER_PREFIX)
        .trim_end_matches(order_up_adapters::buzz::JOB_BIND_MARKER_SUFFIX)
        .to_owned();
    assert_eq!(nonce.len(), 32);
    nonce
}

fn direct_job_events_config(token_file: &Path) -> order_up_adapters::buzz::BuzzJobEventsConfig {
    order_up_adapters::buzz::BuzzJobEventsConfig {
        receiver_cli_path: PathBuf::from("/usr/local/bin/buzz-job-receiver"),
        state_dir: PathBuf::new(),
        key_file: PathBuf::new(),
        relay_url: "wss://relay.example.com".to_owned(),
        relay_addr: None,
        manager_pubkey: "1".repeat(64),
        chat_owner_pubkey: "2".repeat(64),
        namespace: "buzz-agent-dev".to_owned(),
        lifetime_secs: 14400,
        isolated: true,
        timeout_secs: 60,
        sandbox_manager_url: Some(
            "http://buzz-sandbox-manager.buzz-sandbox-manager.svc.cluster.local:8081".to_owned(),
        ),
        sandbox_manager_token_file: Some(token_file.to_path_buf()),
        ingest_url: Some(
            "http://order-up-server.buzz-paseo.svc.cluster.local:8741/api/v1/job-events".to_owned(),
        ),
        developer: Some("tee8z".to_owned()),
    }
}

#[tokio::test]
async fn isolated_retry_recovers_only_the_same_rejected_draft() {
    for still_draft in [true, false] {
        check_rejected_draft_retry(still_draft).await;
    }
}

async fn check_rejected_draft_retry(still_draft: bool) {
    let dir = TempDir::new().unwrap();
    let roster = dir.path().join("agents.json");
    let channel = Uuid::new_v4().to_string();
    std::fs::write(
        &roster,
        json!([
            {"id":"codex", "label":"Codex", "agent":"a".repeat(64), "channel":channel},
            {"id":"claude", "label":"Claude", "agent":"b".repeat(64), "channel":channel}
        ])
        .to_string(),
    )
    .unwrap();
    let token = dir.path().join("manager.token");
    std::fs::write(&token, "direct-manager-secret").unwrap();
    let mut h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.buzz_agents_file = Some(roster.clone());
            cfg.job_events = Some(direct_job_events_config(&token));
        },
    )
    .await;
    h.controller = h.controller.with_direct_sandbox_manager(Arc::new(
        order_up_adapters::buzz::MockDirectSandboxManagerClient::new(),
    ));
    let queued = h
        .controller
        .handle_rpc(json!({
            "action":"queue", "issue_id":92, "seq":1, "target_id":"demo"
        }))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let branch = format!("order-up/pa-{0}-{0}", &id[..8]);
    let base = git_stdout(&h.bare_repo, &["rev-parse", "main"]);
    let head = push_file_commit(
        &h.bare_repo,
        &branch,
        Some(&base),
        "AGENTS.md",
        "docs",
        "docs: update guidance",
    );
    let mut draft = register_open_pr(&h.github, 111, &branch, &head);
    draft.is_draft = true;
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .insert(111, draft.clone());
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head,
            branch,
            pr_url: Some(draft.url.clone()),
        });
    let (stage, summary) = run_until_stage(&h, id, "needs_you", 10).await;
    assert_eq!(stage, "needs_you", "{summary}");
    assert!(summary.contains("protected policy paths"), "{summary}");
    let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    assert!(run.head.is_none() && run.pr_url.is_none() && run.published_branch.is_none());
    assert_eq!(
        h.db.rounds_for_run_kind(id, "rejected_draft")
            .await
            .unwrap()
            .len(),
        1
    );

    draft.is_draft = still_draft;
    h.github.landing_prs.lock().unwrap().insert(111, draft);
    h.controller
        .handle_rpc(json!({"action":"retry", "run_id":id}))
        .await
        .unwrap();
    if still_draft {
        let (stage, summary) = run_until_stage(&h, id, "coding", 10).await;
        assert_eq!(stage, "coding", "{summary}");
        assert!(h.paseo.coder_prompts.lock().unwrap()[1].contains("--pr 111"));
    } else {
        let (stage, summary) = run_until_stage(&h, id, "needs_you", 10).await;
        assert_eq!(stage, "needs_you", "{summary}");
        assert!(summary.contains("Rejected draft #111 changed"), "{summary}");
        assert_eq!(h.paseo.coder_prompts.lock().unwrap().len(), 1);
    }
    close_writer(h.writer).await;
}

#[tokio::test]
async fn isolated_allow_root_agents_md_edits_reflected_in_prompt_and_policy() {
    let dir = TempDir::new().unwrap();
    let roster = dir.path().join("buzz-agents.json");
    let token = dir.path().join("manager.token");
    let channel_id = Uuid::new_v4().to_string();
    let agent_pk = "a".repeat(64);
    std::fs::write(
        &roster,
        serde_json::to_vec(&json!([
            {"id":"codex","label":"Codex","agent":agent_pk,"channel":channel_id},
            {"id":"claude","label":"Claude","agent":"b".repeat(64),"channel":channel_id}
        ]))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(&token, "secret\n").unwrap();
    let je = direct_job_events_config(&token);
    let mut h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.buzz_agents_file = Some(roster.clone());
            cfg.job_events = Some(je.clone());
        },
    )
    .await;
    let file = h._tmp.path().join("projects.toml");
    let projects = std::fs::read_to_string(&file).unwrap();
    std::fs::write(
        &file,
        format!("{projects}\nallow_root_agents_md_edits = true\n"),
    )
    .unwrap();
    let mock_manager = Arc::new(order_up_adapters::buzz::MockDirectSandboxManagerClient::new());
    let manager: Arc<dyn order_up_adapters::buzz::DirectSandboxManagerClient> =
        mock_manager.clone();
    h.controller = h.controller.with_direct_sandbox_manager(manager.clone());

    let queued = h
        .controller
        .handle_rpc(json!({"action":"queue", "issue_id":92, "seq":1, "target_id":"demo"}))
        .await
        .unwrap();
    let id = queued["run_id"].as_str().unwrap();
    let (stage, summary) = run_until_stage(&h, id, "coding", 10).await;
    assert_eq!(stage, "coding", "{summary}");
    let prompt = h.paseo.coder_prompts.lock().unwrap()[0].clone();
    assert!(
        prompt.contains("regular modifications to root AGENTS.md are allowed"),
        "{prompt}"
    );
    let nonce = bind_marker_nonce(&prompt);
    h.controller
        .job_bind_store()
        .bind_thread(
            &TokioCommandRunner::new(),
            &je,
            Some(&manager),
            order_up_controller::BindThreadRequest {
                nonce,
                agent: agent_pk,
                channel_id,
                thread_root: "e".repeat(64),
            },
        )
        .await
        .unwrap();
    let started = mock_manager.start_calls();
    assert_eq!(started.len(), 1);
    let policy_raw = started[0]
        .env
        .get("ORDER_UP_PUBLISH_POLICY")
        .expect("ORDER_UP_PUBLISH_POLICY env");
    let policy: Value = serde_json::from_str(policy_raw).unwrap();
    assert_eq!(policy["allow_root_agents_md_edits"], json!(true));
    let paths = policy["protected_paths"].as_array().unwrap();
    assert!(!paths.iter().any(|p| p.as_str() == Some("AGENTS.md")));
    close_writer(h.writer).await;
}

#[tokio::test]
async fn direct_sandbox_manager_launch_failure_stops_the_bound_job_and_burns_the_nonce() {
    let roster_dir = TempDir::new().unwrap();
    let channel_id = Uuid::new_v4().to_string();
    let agent_pk = "a".repeat(64);
    let roster_path = roster_dir.path().join("buzz-agents.json");
    std::fs::write(
        &roster_path,
        serde_json::to_vec(&json!([
            { "id": "codex", "label": "Codex", "agent": agent_pk, "channel": channel_id },
            { "id": "claude", "label": "Claude", "agent": "b".repeat(64), "channel": channel_id }
        ]))
        .unwrap(),
    )
    .unwrap();
    let token_file = roster_dir.path().join("manager.token");
    std::fs::write(&token_file, "direct-manager-secret\n").unwrap();
    let je = direct_job_events_config(&token_file);
    let mut h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.buzz_agents_file = Some(roster_path.clone());
            cfg.job_events = Some(je.clone());
        },
    )
    .await;
    let mock_manager = Arc::new(order_up_adapters::buzz::MockDirectSandboxManagerClient::new());
    let manager: Arc<dyn order_up_adapters::buzz::DirectSandboxManagerClient> =
        mock_manager.clone();
    h.controller = h.controller.with_direct_sandbox_manager(manager.clone());

    // The bridge binds the real root (starting the sandbox), then the launch fails.
    let root = "f".repeat(64);
    let store = h.controller.job_bind_store();
    let bound_nonce = Arc::new(Mutex::new(None::<String>));
    *h.paseo.coder_launch_hook.lock().unwrap() = Some({
        let (store, manager, je, root, channel_id, agent_pk, bound_nonce) = (
            store.clone(),
            manager.clone(),
            je.clone(),
            root.clone(),
            channel_id.clone(),
            agent_pk.clone(),
            bound_nonce.clone(),
        );
        Arc::new(move |prompt: String| {
            let (store, manager, je, root, channel_id, agent_pk, bound_nonce) = (
                store.clone(),
                manager.clone(),
                je.clone(),
                root.clone(),
                channel_id.clone(),
                agent_pk.clone(),
                bound_nonce.clone(),
            );
            Box::pin(async move {
                let nonce = bind_marker_nonce(&prompt);
                *bound_nonce.lock().unwrap() = Some(nonce.clone());
                store
                    .bind_thread(
                        &TokioCommandRunner::new(),
                        &je,
                        Some(&manager),
                        order_up_controller::BindThreadRequest {
                            nonce,
                            agent: agent_pk,
                            channel_id,
                            thread_root: root,
                        },
                    )
                    .await
                    .expect("bind before the launch fails");
                Err(AdapterError::unavailable("paseo run timed out"))
            })
        })
    });

    let queued = h
        .controller
        .handle_rpc(json!({ "action": "queue", "issue_id": 92, "seq": 1, "target_id": "demo" }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let _ = h.controller.run_tick(CancellationToken::new(), true).await;

    let starts = mock_manager.start_calls();
    assert_eq!(starts.len(), 1, "the bind callback started one sandbox");
    assert_eq!(starts[0].thread_root, root);
    let stops = mock_manager.stop_calls();
    assert_eq!(stops.len(), 1, "launch failure must stop the bound sandbox");
    assert_eq!(stops[0].developer, "tee8z");
    assert_eq!(stops[0].sandbox_name.as_deref(), Some("sandbox-1"));
    assert_eq!(stops[0].agent_pubkey.as_deref(), Some(agent_pk.as_str()));
    assert_eq!(stops[0].channel_id.as_deref(), Some(channel_id.as_str()));
    assert_eq!(stops[0].thread_root.as_deref(), Some(root.as_str()));
    let token = starts[0].job_events.ingest_token.as_deref().unwrap();
    assert!(
        order_up_db::controller_events::resolve_observer_token(h.db.readers(), token, h.db.now())
            .await
            .unwrap()
            .is_none(),
        "launch failure must revoke the scoped ingest token"
    );

    // A launch that fails before the bridge binds burns the nonce: a late
    // callback cannot start a sandbox whose mention will never be published.
    *h.paseo.coder_launch_hook.lock().unwrap() = Some(Arc::new(|_prompt: String| {
        Box::pin(async { Err(AdapterError::unavailable("paseo run failed")) })
    }));
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    if run.stage != "queued" {
        h.db.record_run_event(order_up_db::RecordRunEventRequest {
            run_id: run_id.clone(),
            stage: "needs_you".to_owned(),
            summary: "Retry after launch failure.".to_owned(),
            stamp: None,
            notice: None,
            emit_outbox: false,
        })
        .await
        .unwrap();
        h.controller
            .handle_rpc(json!({ "action": "retry", "run_id": run_id }))
            .await
            .unwrap();
    }
    let _ = h.controller.run_tick(CancellationToken::new(), true).await;
    let late_nonce = {
        let prompts = h.paseo.coder_prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2, "expected a second coder launch");
        bind_marker_nonce(&prompts[1])
    };
    assert_ne!(Some(&late_nonce), bound_nonce.lock().unwrap().as_ref());
    let late = h
        .controller
        .bind_job_thread(order_up_controller::BindThreadRequest {
            nonce: late_nonce,
            agent: agent_pk.clone(),
            channel_id: channel_id.clone(),
            thread_root: "c".repeat(64),
        })
        .await;
    assert!(
        matches!(
            late,
            Err(order_up_controller::JobBindError::Unauthorized(_))
        ),
        "a failed launch must burn its nonce"
    );
    assert_eq!(mock_manager.start_calls().len(), 1);
    assert_eq!(mock_manager.stop_calls().len(), 1);

    close_writer(h.writer).await;
}

#[tokio::test]
async fn legacy_job_events_without_sandbox_manager_url_preserves_bind_marker_and_pending_store() {
    let roster_dir = TempDir::new().unwrap();
    let channel_id = Uuid::new_v4().to_string();
    let agent_codex_pk = "a".repeat(64);
    let agent_claude_pk = "b".repeat(64);
    let roster_path = roster_dir.path().join("buzz-agents.json");
    std::fs::write(
        &roster_path,
        serde_json::to_vec(&json!([
            {
                "id": "codex",
                "label": "Codex",
                "agent": agent_codex_pk,
                "channel": channel_id
            },
            {
                "id": "claude",
                "label": "Claude",
                "agent": agent_claude_pk,
                "channel": channel_id
            }
        ]))
        .unwrap(),
    )
    .unwrap();

    let h = setup_harness_with_config(
        CoderBehavior::AddFeatureAndTest,
        MockVerifier::new(true),
        None,
        1,
        1,
        0,
        |cfg| {
            cfg.runtime = order_up_core::config::RuntimeMode::Remote;
            cfg.buzz_agents_file = Some(roster_path.clone());
            cfg.job_events = Some(order_up_adapters::buzz::BuzzJobEventsConfig {
                receiver_cli_path: PathBuf::from("/usr/local/bin/buzz-job-receiver"),
                state_dir: roster_dir.path().join("issuance"),
                key_file: roster_dir.path().join("controller.key"),
                relay_url: "wss://relay.example.com".to_owned(),
                relay_addr: None,
                manager_pubkey: "1".repeat(64),
                chat_owner_pubkey: "2".repeat(64),
                namespace: "buzz-agent-dev".to_owned(),
                lifetime_secs: 14400,
                isolated: true,
                timeout_secs: 60,
                sandbox_manager_url: None,
                sandbox_manager_token_file: None,
                ingest_url: None,
                developer: None,
            });
        },
    )
    .await;
    *h.paseo.coder_status_override.lock().unwrap() = Some("running".to_owned());

    let queued = h
        .controller
        .handle_rpc(json!({
            "action": "queue",
            "issue_id": 92,
            "seq": 1,
            "target_id": "demo"
        }))
        .await
        .unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(&h, &run_id, "coding", 10).await;
    assert_eq!(stage, "coding", "summary: {summary}");

    let assignments =
        h.db.rounds_for_run_kind(&run_id, "coder_assignment")
            .await
            .unwrap();
    let detail: Value = serde_json::from_str(assignments[0].detail.as_deref().unwrap()).unwrap();
    let session = h.db.coding_session(&run_id, 1).await.unwrap().unwrap();
    assert_eq!(detail["session"], session.session);
    assert_eq!(detail["coder"]["provider"], session.provider);
    assert_eq!(
        detail["job_usage"],
        json!({
            "target_id": "demo", "project": "demo", "repository": "example/demo"
        })
    );

    {
        let prompts = h.paseo.coder_prompts.lock().unwrap();
        assert_eq!(prompts.len(), 1);
        let first_line = prompts[0].lines().next().unwrap_or_default();
        assert!(
            first_line.starts_with(order_up_adapters::buzz::JOB_BIND_MARKER_PREFIX)
                && first_line.ends_with(order_up_adapters::buzz::JOB_BIND_MARKER_SUFFIX),
            "legacy mode without sandbox_manager_url must preserve <!-- order-up-bind:<nonce> --> marker, got: {first_line}"
        );
        let nonce = first_line
            .trim_start_matches(order_up_adapters::buzz::JOB_BIND_MARKER_PREFIX)
            .trim_end_matches(order_up_adapters::buzz::JOB_BIND_MARKER_SUFFIX);
        assert_eq!(nonce.len(), 32);
    }

    close_writer(h.writer).await;
}

fn dream_test_lesson(id: &str, target_id: &str, created_at: &str) -> RecordWorkLessonRequest {
    RecordWorkLessonRequest {
        id: Some(id.to_owned()),
        target_id: target_id.to_owned(),
        run_id: Some(format!("prior-{id}")),
        attempt: Some(1),
        issue_ref: Some("LAB-190".to_owned()),
        pr_url: None,
        source_kind: "review_finding".to_owned(),
        explicitness: "observed".to_owned(),
        scope: "area".to_owned(),
        rule_ref: Some("AGENTS.md#fmt".to_owned()),
        repeat_violation: true,
        deterministic_check_candidate: false,
        summary: format!("[major] Lesson {id}: run cargo fmt before submitting"),
        area: None,
        file_path: Some("src/lib.rs".to_owned()),
        created_at: Some(created_at.to_owned()),
    }
}

#[tokio::test]
async fn scheduled_dreams_queues_due_target_above_threshold_dedups_and_persists_state() {
    let h = setup_harness(CoderBehavior::UpdateSkillsAndAgents, true).await;
    let t0 = time::macros::datetime!(2026-12-13 12:00 UTC);
    h.db.mutations().clock().pin(Some(t0));

    // Seed 2 lessons (below default min_unconsolidated_lessons = 3).
    h.db.record_work_lessons(vec![
        dream_test_lesson("dr-1", "demo", "2026-12-12T18:00:01+00:00"),
        dream_test_lesson("dr-2", "demo", "2026-12-12T18:00:02+00:00"),
    ])
    .await
    .unwrap();

    // 1. First sweep sees 2 < 3 lessons -> below_threshold, no run queued, state persisted.
    let outcomes1 = h.controller.run_dreams_sweep_now().await.unwrap();
    assert_eq!(outcomes1.len(), 1);
    assert_eq!(outcomes1[0].target_id, "demo");
    assert_eq!(outcomes1[0].outcome, "below_threshold");
    assert_eq!(outcomes1[0].run_id, None);
    assert_eq!(outcomes1[0].unconsolidated_lessons, 2);
    assert!(h
        .db
        .runs_in_stages(order_up_db::ACTIVE_STAGES)
        .await
        .unwrap()
        .is_empty());

    assert!(std::fs::read_dir(h.db_path.parent().unwrap())
        .unwrap()
        .flatten()
        .any(|file| file.file_name().to_string_lossy().starts_with("dreams-")));
    let state1 = h.db.read_handle().dreams_sweep_state().await.unwrap();
    assert_eq!(
        state1.targets["demo"].last_checked_unix,
        t0.unix_timestamp()
    );
    assert_eq!(state1.targets["demo"].last_queued_unix, None);
    assert_eq!(state1.targets["demo"].last_outcome, "below_threshold");

    // 2. Immediate second sweep within 24h cadence is a clean no-op (not due yet).
    let outcomes_early = h.controller.run_dreams_sweep_now().await.unwrap();
    assert!(outcomes_early.is_empty());

    // 3. Seed a 3rd lesson and advance 24h -> target is due & meets threshold -> queues run.
    h.db.record_work_lessons(vec![dream_test_lesson(
        "dr-3",
        "demo",
        "2026-12-12T18:00:03+00:00",
    )])
    .await
    .unwrap();
    let t1 =
        t0 + time::Duration::seconds(order_up_core::dreams::DEFAULT_DREAMS_INTERVAL_SECS as i64);
    h.db.mutations().clock().pin(Some(t1));

    let outcomes2 = h.controller.run_dreams_sweep_now().await.unwrap();
    assert_eq!(outcomes2.len(), 1);
    assert_eq!(outcomes2[0].target_id, "demo");
    assert_eq!(outcomes2[0].outcome, "queued");
    assert_eq!(outcomes2[0].unconsolidated_lessons, 3);
    let run_id = outcomes2[0].run_id.clone().expect("queued run_id");

    let active =
        h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
            .await
            .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].id, run_id);
    assert_eq!(active[0].stage, "queued");
    assert_eq!(
        order_up_core::lessons::run_task_kind(active[0].task_spec.as_deref()).as_deref(),
        Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK)
    );
    assert_eq!(
        order_up_core::lessons::skill_consolidate_lesson_ids(active[0].task_spec.as_deref()).len(),
        3
    );

    let state2 = h.db.read_handle().dreams_sweep_state().await.unwrap();
    assert_eq!(
        state2.targets["demo"].last_checked_unix,
        t1.unix_timestamp()
    );
    assert_eq!(
        state2.targets["demo"].last_queued_unix,
        Some(t1.unix_timestamp())
    );
    assert_eq!(
        state2.targets["demo"].last_run_id.as_deref(),
        Some(run_id.as_str())
    );
    assert_eq!(state2.targets["demo"].last_outcome, "queued");

    // 4. Advance another 24h while run is still active -> deduplicates with already_active.
    let t2 =
        t1 + time::Duration::seconds(order_up_core::dreams::DEFAULT_DREAMS_INTERVAL_SECS as i64);
    h.db.mutations().clock().pin(Some(t2));
    let outcomes3 = h.controller.run_dreams_sweep_now().await.unwrap();
    assert_eq!(outcomes3.len(), 1);
    assert_eq!(outcomes3[0].outcome, "already_active");
    assert_eq!(outcomes3[0].run_id.as_deref(), Some(run_id.as_str()));
    assert_eq!(
        h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
            .await
            .unwrap()
            .len(),
        1
    );

    let state3 = h.db.read_handle().dreams_sweep_state().await.unwrap();
    assert_eq!(
        state3.targets["demo"].last_checked_unix,
        t2.unix_timestamp()
    );
    assert_eq!(
        state3.targets["demo"].last_queued_unix,
        Some(t1.unix_timestamp()),
        "already_active must preserve previous last_queued_unix"
    );
    assert_eq!(state3.targets["demo"].last_outcome, "already_active");

    // Schedule snapshot surfaces last_auto_checked_unix and scheduled_targets.
    let sched = h.db.read_handle().schedule_snapshot_fast(t2).await.unwrap();
    assert_eq!(
        sched.skill_consolidate.last_auto_checked_unix,
        Some(t2.unix_timestamp())
    );
    assert_eq!(
        sched.skill_consolidate.scheduled_targets,
        vec!["demo".to_owned()]
    );

    close_writer(h.writer).await;
}

#[tokio::test]
async fn nightly_friction_triage_routes_papercuts_and_owner_issues_with_dedup_cap_and_decay() {
    use order_up_db::RecordCoderFrictionRequest;

    let h = setup_harness(CoderBehavior::UpdateSkillsAndAgents, true).await;
    let t_old = time::macros::datetime!(2026-11-01 12:00 UTC);
    let t0 = time::macros::datetime!(2026-12-13 12:00 UTC);

    // Seed an expired uncorroborated single-run complaint (>30 days old) -> must be pruned.
    h.db.mutations().clock().pin(Some(t_old));
    h.db.record_coder_friction(vec![RecordCoderFrictionRequest {
        run_id: "r-stale-single".into(),
        attempt: 1,
        target_id: "demo".into(),
        area: None,
        kind: "stale_docs".into(),
        summary: "stale single-run note".into(),
        repro: "open docs/stale.md".into(),
        cost: "1m".into(),
        path: Some("docs/stale.md".into()),
        run_outcome: Some("review".into()),
        had_tool_errors: false,
    }])
    .await
    .unwrap();

    // Seed 3 corroborated clusters + 1 fresh uncorroborated single-run complaint at t0.
    // Default friction_max_per_sweep is 2, so first sweep dispatches top 2 and skips 1.
    h.db.mutations().clock().pin(Some(t0));
    h.db.record_coder_friction(vec![
        // Cluster A (3 runs, low-risk outside protected_paths) -> DraftUpkeepPr.
        RecordCoderFrictionRequest {
            run_id: "r-low-1".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "flaky_test".into(),
            summary: "tests/helpers/dev_fixture.rs fails without TMPDIR".into(),
            repro: "cargo test dev_fixture".into(),
            cost: "3m".into(),
            path: Some("tests/helpers/dev_fixture.rs".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: true,
        },
        RecordCoderFrictionRequest {
            run_id: "r-low-2".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "flaky_test".into(),
            summary: "dev_fixture test panics when TMPDIR unset".into(),
            repro: "cargo test dev_fixture".into(),
            cost: "2m".into(),
            path: Some("tests/helpers/dev_fixture.rs".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
        RecordCoderFrictionRequest {
            run_id: "r-low-3".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "flaky_test".into(),
            summary: "local test fixture breaks on clean env".into(),
            repro: "env -i cargo test dev_fixture".into(),
            cost: "2m".into(),
            path: Some("tests/helpers/dev_fixture.rs".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
        // Cluster B (2 runs, touches protected path .github/workflows/ci.yml) -> OwnerIssue.
        RecordCoderFrictionRequest {
            run_id: "r-prot-1".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "broken_script".into(),
            summary: "ci workflow caches stale toolchain".into(),
            repro: "check .github/workflows/ci.yml".into(),
            cost: "5m".into(),
            path: Some(".github/workflows/ci.yml".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: true,
        },
        RecordCoderFrictionRequest {
            run_id: "r-prot-2".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "broken_script".into(),
            summary: "ci workflow cache key misses rust version".into(),
            repro: "inspect .github/workflows/ci.yml".into(),
            cost: "4m".into(),
            path: Some(".github/workflows/ci.yml".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
        // Cluster C (2 runs, sandbox_tool infra) -> OwnerIssue (deferred by cap=2 on sweep 1).
        RecordCoderFrictionRequest {
            run_id: "r-tool-1".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "sandbox_tool".into(),
            summary: "jq missing in sandbox image".into(),
            repro: "which jq".into(),
            cost: "2m".into(),
            path: Some("scripts/parse.sh".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: true,
        },
        RecordCoderFrictionRequest {
            run_id: "r-tool-2".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "sandbox_tool".into(),
            summary: "sandbox lacks jq binary".into(),
            repro: "jq --version".into(),
            cost: "1m".into(),
            path: Some("scripts/parse.sh".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: true,
        },
        // Uncorroborated recent complaint -> neither triaged nor pruned.
        RecordCoderFrictionRequest {
            run_id: "r-fresh-single".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "stale_docs".into(),
            summary: "minor typo in docs/guide.md".into(),
            repro: "read docs/guide.md".into(),
            cost: "1m".into(),
            path: Some("docs/guide.md".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
    ])
    .await
    .unwrap();

    // First sweep via run_friction_triage_for_target_now:
    // - prunes r-stale-single (1 expired row)
    // - queues 1 draft friction-upkeep run (Cluster A, 3 runs)
    // - files 1 kitchen-proposed owner issue with Paseo decision wait (either Cluster B or C)
    // - defers the 3rd corroborated cluster due to friction_max_per_sweep = 2
    let summary1 = h
        .controller
        .run_friction_triage_for_target_now("demo")
        .await
        .unwrap();
    assert_eq!(summary1.pruned_expired, 1);
    assert_eq!(summary1.queued_upkeep_runs.len(), 1);
    assert_eq!(summary1.filed_owner_issues.len(), 1);
    assert_eq!(summary1.skipped_cap, 1);

    let active_runs =
        h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
            .await
            .unwrap();
    assert_eq!(active_runs.len(), 1);
    assert_eq!(
        order_up_core::lessons::run_task_kind(active_runs[0].task_spec.as_deref()).as_deref(),
        Some(order_up_core::lessons::FRICTION_UPKEEP_TASK)
    );
    assert!(active_runs[0]
        .instructions
        .contains("untrusted observation"));

    {
        let issues = h.tracker.issues.lock().unwrap();
        let proposed: Vec<_> = issues
            .values()
            .filter(|i| i.labels.iter().any(|l| l == "kitchen-proposed"))
            .collect();
        assert_eq!(proposed.len(), 1);
        assert!(proposed[0]
            .description
            .as_deref()
            .unwrap_or("")
            .contains("<!-- order-up:friction:demo:"));
        assert_eq!(
            proposed[0].waits.len(),
            1,
            "owner decision wait must be attached"
        );
        assert!(proposed[0].waits[0]
            .note
            .as_deref()
            .unwrap_or("")
            .starts_with("Paseo decision\n"));
    }

    // Second sweep via scheduled run_dreams_sweep_now picks up the remaining deferred owner cluster.
    let _dreams_outcomes = h.controller.run_dreams_sweep_now().await.unwrap();
    {
        let issues = h.tracker.issues.lock().unwrap();
        let proposed: Vec<_> = issues
            .values()
            .filter(|i| i.labels.iter().any(|l| l == "kitchen-proposed"))
            .collect();
        assert_eq!(
            proposed.len(),
            2,
            "second sweep should file the 2nd risky cluster without duplicating the 1st"
        );
    }

    // Third sweep is a complete no-op: all 3 corroborated clusters consolidated, fresh single survives.
    let summary3 = h
        .controller
        .run_friction_triage_for_target_now("demo")
        .await
        .unwrap();
    assert_eq!(summary3.pruned_expired, 0);
    assert!(summary3.queued_upkeep_runs.is_empty());
    assert!(summary3.filed_owner_issues.is_empty());
    assert_eq!(summary3.skipped_cap, 0);

    let (_, unconsolidated) =
        h.db.read_handle()
            .coder_friction_report(Some("demo"), true, 50)
            .await
            .unwrap();
    assert_eq!(unconsolidated.len(), 1);
    assert_eq!(unconsolidated[0].run_id, "r-fresh-single");

    // Fourth test: transient add_user_wait failure leaves cluster unconsolidated, and next
    // sweep recovers the missing owner wait via created_with without creating a duplicate issue.
    h.tracker.fail_add_wait_once.store(true, Ordering::SeqCst);
    h.db.record_coder_friction(vec![
        RecordCoderFrictionRequest {
            run_id: "r-retry-1".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "slow_build".into(),
            summary: "nix build takes 25m on clean cache".into(),
            repro: "nix build .#default".into(),
            cost: "25m".into(),
            path: Some("flake.nix".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
        RecordCoderFrictionRequest {
            run_id: "r-retry-2".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "slow_build".into(),
            summary: "flake build cold cache latency".into(),
            repro: "nix build".into(),
            cost: "20m".into(),
            path: Some("flake.nix".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
    ])
    .await
    .unwrap();

    let s_fail_wait = h
        .controller
        .run_friction_triage_for_target_now("demo")
        .await
        .unwrap();
    assert!(
        s_fail_wait.filed_owner_issues.is_empty(),
        "failed add_user_wait must not report cluster as filed/consolidated"
    );
    assert_eq!(s_fail_wait.deferred_errors, 1);

    let s_recover = h
        .controller
        .run_friction_triage_for_target_now("demo")
        .await
        .unwrap();
    assert_eq!(
        s_recover.deduped_existing, 1,
        "retry must hit created_with, attach the missing wait, and consolidate"
    );
    assert!(s_recover.filed_owner_issues.is_empty());
    {
        let issues = h.tracker.issues.lock().unwrap();
        let proposed: Vec<_> = issues
            .values()
            .filter(|i| i.labels.iter().any(|l| l == "kitchen-proposed"))
            .collect();
        assert_eq!(
            proposed.len(),
            3,
            "recovered wait must not create a duplicate tracker issue"
        );
        assert!(
            proposed.iter().all(|i| i.waits.len() == 1),
            "every kitchen-proposed friction issue must have its owner decision wait attached"
        );
    }

    // Fifth test: new corroborated reports for an already-filed upkeep run dedup via run_by_id
    // without creating a second upkeep run.
    h.db.record_coder_friction(vec![
        RecordCoderFrictionRequest {
            run_id: "r-low-4".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "flaky_test".into(),
            summary: "dev fixture still failing".into(),
            repro: "cargo test dev_fixture".into(),
            cost: "2m".into(),
            path: Some("tests/helpers/dev_fixture.rs".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
        RecordCoderFrictionRequest {
            run_id: "r-low-5".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "flaky_test".into(),
            summary: "dev fixture error persists".into(),
            repro: "cargo test dev_fixture".into(),
            cost: "2m".into(),
            path: Some("tests/helpers/dev_fixture.rs".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
    ])
    .await
    .unwrap();
    let s_dup_run = h
        .controller
        .run_friction_triage_for_target_now("demo")
        .await
        .unwrap();
    assert_eq!(s_dup_run.deduped_existing, 1);
    assert!(s_dup_run.queued_upkeep_runs.is_empty());
    assert_eq!(
        h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
            .await
            .unwrap()
            .len(),
        1
    );

    // Sixth test: once the prior automated upkeep run lands in a dead/unsuccessful terminal
    // stage (e.g. `needs_you` or `closed`), recurring corroborated friction escalates to an
    // OwnerIssue instead of silently suppressing forever.
    let prior_upkeep_id = summary1.queued_upkeep_runs[0].clone();
    h.db.record_run_event(order_up_db::RecordRunEventRequest {
        run_id: prior_upkeep_id.clone(),
        stage: "closed".to_owned(),
        summary: "Draft PR closed unmerged.".to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    h.db.record_coder_friction(vec![
        RecordCoderFrictionRequest {
            run_id: "r-low-6".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "flaky_test".into(),
            summary: "dev fixture still failing after closed PR".into(),
            repro: "cargo test dev_fixture".into(),
            cost: "2m".into(),
            path: Some("tests/helpers/dev_fixture.rs".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
        RecordCoderFrictionRequest {
            run_id: "r-low-7".into(),
            attempt: 1,
            target_id: "demo".into(),
            area: None,
            kind: "flaky_test".into(),
            summary: "dev fixture keeps breaking".into(),
            repro: "cargo test dev_fixture".into(),
            cost: "2m".into(),
            path: Some("tests/helpers/dev_fixture.rs".into()),
            run_outcome: Some("review".into()),
            had_tool_errors: false,
        },
    ])
    .await
    .unwrap();
    let s_escalated = h
        .controller
        .run_friction_triage_for_target_now("demo")
        .await
        .unwrap();
    assert_eq!(
        s_escalated.filed_owner_issues.len(),
        1,
        "recurring friction after a closed upkeep run must escalate to an OwnerIssue"
    );
    assert!(s_escalated.queued_upkeep_runs.is_empty());

    close_writer(h.writer).await;
}

#[tokio::test]
async fn scheduled_dreams_respects_hold_opt_out_global_disable_inline_and_pruning() {
    let t0 = time::macros::datetime!(2026-12-13 12:00 UTC);

    // 1. Execution hold defers dreams sweep by 60s and queues nothing.
    let h_hold = setup_harness_with_config(
        CoderBehavior::UpdateSkillsAndAgents,
        MockVerifier::new(true),
        None,
        1,
        0,
        1,
        |cfg| {
            cfg.nightly_interval_secs = 0;
            cfg.dreams_scheduler_enabled = true;
        },
    )
    .await;
    h_hold.db.mutations().clock().pin(Some(t0));
    h_hold
        .db
        .record_work_lessons(vec![
            dream_test_lesson("h-1", "demo", "2026-12-12T18:00:01+00:00"),
            dream_test_lesson("h-2", "demo", "2026-12-12T18:00:02+00:00"),
            dream_test_lesson("h-3", "demo", "2026-12-12T18:00:03+00:00"),
        ])
        .await
        .unwrap();
    h_hold
        .db
        .set_setting(
            "execution_hold".to_owned(),
            json!({ "enabled": true, "reason": "maintenance" }),
        )
        .await
        .unwrap();

    let held_outcomes = h_hold.controller.run_dreams_sweep_now().await.unwrap();
    assert!(held_outcomes.is_empty());
    assert!(h_hold
        .db
        .runs_in_stages(order_up_db::ACTIVE_STAGES)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        h_hold.controller.next_dreams_check_unix().await,
        Some(t0.unix_timestamp() + 60)
    );

    // Clear hold; inline_steps == true must still skip step 10g.
    h_hold
        .db
        .set_setting("execution_hold".to_owned(), json!({ "enabled": false }))
        .await
        .unwrap();
    let t1 = t0 + time::Duration::seconds(60);
    h_hold.db.mutations().clock().pin(Some(t1));
    h_hold
        .controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert!(h_hold
        .db
        .runs_in_stages(order_up_db::ACTIVE_STAGES)
        .await
        .unwrap()
        .is_empty());

    // Seed a stale removed target into dreams_sweep_state; non-inline tick fires 10g,
    // prunes the removed target, and queues skill-consolidate for `demo`.
    h_hold
        .db
        .set_setting(
            order_up_core::dreams::DREAMS_SWEEP_SETTING_KEY.to_owned(),
            json!({
                "targets": {
                    "removed-target": {
                        "last_checked_unix": t0.unix_timestamp(),
                        "last_outcome": "below_threshold"
                    }
                }
            }),
        )
        .await
        .unwrap();
    h_hold
        .controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();
    let pruned_state = h_hold.db.read_handle().dreams_sweep_state().await.unwrap();
    assert!(!pruned_state.targets.contains_key("removed-target"));
    assert_eq!(pruned_state.targets["demo"].last_outcome, "queued");
    assert!(pruned_state.targets["demo"].last_run_id.is_some());
    close_writer(h_hold.writer).await;

    // 2. Global `dreams_scheduler_enabled = false` skips step 10g on non-inline tick.
    let h_global_off = setup_harness_with_config(
        CoderBehavior::UpdateSkillsAndAgents,
        MockVerifier::new(true),
        None,
        1,
        0,
        1,
        |cfg| {
            cfg.nightly_interval_secs = 0;
            cfg.dreams_scheduler_enabled = false;
        },
    )
    .await;
    h_global_off.db.mutations().clock().pin(Some(t0));
    h_global_off
        .db
        .record_work_lessons(vec![
            dream_test_lesson("g-1", "demo", "2026-12-12T18:00:01+00:00"),
            dream_test_lesson("g-2", "demo", "2026-12-12T18:00:02+00:00"),
            dream_test_lesson("g-3", "demo", "2026-12-12T18:00:03+00:00"),
        ])
        .await
        .unwrap();
    h_global_off
        .controller
        .run_tick(CancellationToken::new(), false)
        .await
        .unwrap();
    assert!(h_global_off
        .db
        .runs_in_stages(order_up_db::ACTIVE_STAGES)
        .await
        .unwrap()
        .is_empty());
    assert!(h_global_off
        .db
        .read_handle()
        .dreams_sweep_state()
        .await
        .unwrap()
        .targets
        .is_empty());
    close_writer(h_global_off.writer).await;

    // 3. Per-target `[targets.demo.dreams] enabled = false` skips target cleanly.
    let h_opt_out = setup_harness_with_config(
        CoderBehavior::UpdateSkillsAndAgents,
        MockVerifier::new(true),
        None,
        1,
        0,
        1,
        |cfg| {
            cfg.nightly_interval_secs = 0;
            cfg.dreams_scheduler_enabled = true;
            let file = cfg.projects_file.as_ref().unwrap();
            let projects = std::fs::read_to_string(file).unwrap();
            std::fs::write(
                file,
                format!("{projects}\n[targets.demo.dreams]\nenabled = false\n"),
            )
            .unwrap();
        },
    )
    .await;
    h_opt_out.db.mutations().clock().pin(Some(t0));
    h_opt_out
        .db
        .record_work_lessons(vec![
            dream_test_lesson("o-1", "demo", "2026-12-12T18:00:01+00:00"),
            dream_test_lesson("o-2", "demo", "2026-12-12T18:00:02+00:00"),
            dream_test_lesson("o-3", "demo", "2026-12-12T18:00:03+00:00"),
        ])
        .await
        .unwrap();
    let opt_out_outcomes = h_opt_out.controller.run_dreams_sweep_now().await.unwrap();
    assert!(opt_out_outcomes.is_empty());
    assert!(h_opt_out
        .db
        .runs_in_stages(order_up_db::ACTIVE_STAGES)
        .await
        .unwrap()
        .is_empty());
    close_writer(h_opt_out.writer).await;

    // 4. Builder slot reservation (exit 75) defers by 60s without queueing.
    let h_reserved = setup_harness_with_config(
        CoderBehavior::UpdateSkillsAndAgents,
        MockVerifier::new(true),
        None,
        1,
        0,
        1,
        |cfg| {
            cfg.nightly_interval_secs = 0;
            cfg.dreams_scheduler_enabled = true;
            let script = cfg.state.join("builder-slot-reserved.sh");
            std::fs::write(&script, "#!/bin/sh\nexit 75\n").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mut perms = std::fs::metadata(&script).unwrap().permissions();
                perms.set_mode(0o755);
                std::fs::set_permissions(&script, perms).unwrap();
            }
            cfg.builder_slot_helper = Some(script);
        },
    )
    .await;
    h_reserved.db.mutations().clock().pin(Some(t0));
    h_reserved
        .db
        .record_work_lessons(vec![
            dream_test_lesson("r-1", "demo", "2026-12-12T18:00:01+00:00"),
            dream_test_lesson("r-2", "demo", "2026-12-12T18:00:02+00:00"),
            dream_test_lesson("r-3", "demo", "2026-12-12T18:00:03+00:00"),
        ])
        .await
        .unwrap();
    let reserved_outcomes = h_reserved.controller.run_dreams_sweep_now().await.unwrap();
    assert!(reserved_outcomes.is_empty());
    assert_eq!(
        h_reserved.controller.next_dreams_check_unix().await,
        Some(t0.unix_timestamp() + 60)
    );
    assert!(h_reserved
        .db
        .runs_in_stages(order_up_db::ACTIVE_STAGES)
        .await
        .unwrap()
        .is_empty());

    // 5. Corrupt projects.toml fails closed without pruning persisted dreams_sweep_state.
    h_reserved
        .db
        .set_setting(
            order_up_core::dreams::DREAMS_SWEEP_SETTING_KEY.to_owned(),
            serde_json::json!({
                "targets": {
                    "demo": {
                        "last_checked_unix": t0.unix_timestamp() - 100,
                        "last_outcome": "below_threshold"
                    }
                }
            }),
        )
        .await
        .unwrap();
    // Point builder_slot_helper to a non-reserved script by rewriting it to exit 0,
    // and corrupt projects.toml to verify try_load_registry fails closed.
    std::fs::write(
        h_reserved
            .controller
            .config()
            .builder_slot_helper
            .as_ref()
            .unwrap(),
        "#!/bin/sh\nexit 0\n",
    )
    .unwrap();
    std::fs::write(
        h_reserved
            .controller
            .config()
            .projects_file
            .as_ref()
            .unwrap(),
        "not valid toml [[[",
    )
    .unwrap();
    assert!(h_reserved.controller.run_dreams_sweep_now().await.is_err());
    let preserved = h_reserved
        .db
        .read_handle()
        .dreams_sweep_state()
        .await
        .unwrap();
    assert!(
        preserved.targets.contains_key("demo"),
        "corrupt projects.toml must not prune persisted dreams_sweep_state"
    );
    close_writer(h_reserved.writer).await;
}
#[tokio::test]
async fn paseo_pr_actions_bind_the_reviewed_head_and_queue_without_approving() {
    let h = landing_harness("merge='review'", false).await;
    let (id, head) = reviewed_run(&h).await;
    for request in [
        json!({"action":"publish_pr","run_id":id,"head":"0".repeat(40)}),
        json!({"action":"merge_pr","run_id":id,"head":head}),
        json!({"action":"publish_pr","run_id":id,"head":head,"owner":"operator"}),
        json!({"action":"resume_pr","run_id":id,"head":head}),
    ] {
        assert!(h.controller.handle_rpc(request).await.is_err());
    }
    let publish = json!({"action":"publish_pr","run_id":id,"head":head});
    let response = h.controller.handle_rpc(publish.clone()).await.unwrap();
    assert_eq!(response["status"], "publication_queued");
    let (stage, summary) = run_until_stage(&h, &id, "pr_open", 10).await;
    assert_eq!(stage, "pr_open", "{summary}");
    let run = h.db.read_handle().run_by_id(&id).await.unwrap().unwrap();
    let branch = run.published_branch.unwrap();
    let mut draft = register_open_pr(&h.github, 42, &branch, &head);
    draft.is_draft = true;
    let reference = format!("refs/heads/{branch}");
    git_stdout(&h.bare_repo, &["update-ref", &reference, "refs/heads/main"]);
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .insert(42, draft.clone());
    assert!(h.controller.handle_rpc(publish.clone()).await.is_err());
    git_stdout(&h.bare_repo, &["update-ref", &reference, &head]);
    let merge = json!({"action":"merge_pr","run_id":id,"head":head});
    assert!(h.controller.handle_rpc(merge.clone()).await.is_err());
    let response = h.controller.handle_rpc(publish).await.unwrap();
    assert_eq!(response["status"], "ready_for_review");
    let response = h.controller.handle_rpc(merge).await.unwrap();
    assert_eq!(response["status"], "queued");
    let entries = h.db.active_land_queue().await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].queued_head, head);
    assert_eq!(entries[0].queued_by, "controller");
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_pr_actions_never_impersonate_an_approver() {
    let h = landing_harness("merge='approval'\napprovers=['person:operator']", false).await;
    let (id, head, _) = reviewed_pr(&h).await;
    for action in ["merge_pr", "resume_pr", "publish_pr"] {
        let err = h
            .controller
            .handle_rpc(json!({"action":action,"run_id":id,"head":head}))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("review-based merging"));
    }
    assert!(h.db.active_land_queue().await.unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_pr_actions_resume_requires_a_retained_draft_and_keeps_the_attempt() {
    check_pr_resume(false, "Invalid structured review: unknown field").await;
}

#[tokio::test]
async fn paseo_pr_actions_resume_reports_a_fresh_finding_to_the_requesting_chat() {
    check_pr_resume(
        true,
        "Hosted review interrupted: worker pickup unconfirmed.",
    )
    .await;
}

#[tokio::test]
async fn retry_of_legacy_paseo_envelope_requires_an_explicit_resume() {
    check_pr_resume(true, "Invalid structured review: unknown field `agentId`").await;
}

async fn check_pr_resume(from_other_chat: bool, interruption: &str) {
    let h = landing_harness("merge='review'", false).await;
    let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let branch = "order-up/retained";
    let head = push_file_commit(
        &h.bare_repo,
        branch,
        Some(&base),
        "tests/ok.rs",
        "#[test] fn ok() {}",
        "test: cover retained draft",
    );
    let mut draft = register_open_pr(&h.github, 77, branch, &head);
    draft.is_draft = true;
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .insert(77, draft.clone());
    *h.paseo.remote_candidate.lock().unwrap() =
        Some(order_up_adapters::paseo::RemoteCandidateRef {
            head: head.clone(),
            branch: branch.into(),
            pr_url: Some(draft.url.clone()),
        });
    let first_chat = Uuid::new_v4().to_string();
    let other_chat = Uuid::new_v4().to_string();
    let make_origin = |chat: &str| order_up_controller::paseo_origin::VerifiedPaseoOrigin {
        owner: "owner".to_owned(),
        server_id: "paseo-test".to_owned(),
        conversation_agent_id: chat.to_owned(),
        workspace_id: None,
        submission_id: "test-resume".to_owned(),
    };
    let queued = if from_other_chat {
        let typed = order_up_controller::rpc::ControllerRpcRequest::from_value(json!({
            "action":"enqueue_run", "target_id":"demo", "title":"Retained PR",
            "instructions":"Fix the existing PR."
        }))
        .unwrap();
        h.controller
            .handle_rpc_with_origin(
                typed,
                order_up_controller::rpc::TrustedRpcOrigin {
                    verified_paseo_origin: Some(make_origin(&first_chat)),
                    paseo_thread: None,
                },
            )
            .await
            .unwrap()
    } else {
        h.controller
            .handle_rpc(json!({"action":"queue","issue_id":92,"seq":1,"target_id":"demo"}))
            .await
            .unwrap()
    };
    let id = queued["run_id"].as_str().unwrap();
    let (stage, summary) = run_until_stage(&h, id, "verification_queued", 10).await;
    assert_eq!(stage, "verification_queued", "{summary}");
    let request = json!({"action":"resume_pr","run_id":id,"head":head});
    assert!(h.controller.handle_rpc(request.clone()).await.is_err());
    h.db.record_run_event(RecordRunEventRequest {
        run_id: id.into(),
        stage: "needs_you".into(),
        summary: interruption.into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    let run = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    let mut read_only = run.clone();
    read_only.task_spec = Some(json!({"inputs":{"kind":"pr-review"}}).to_string());
    assert!(!read_only.retained_review_interruption());
    assert_eq!(run.head.as_ref(), Some(&head));
    assert!(h.controller.handle_rpc(request.clone()).await.is_err());
    h.db.record_round(order_up_db::RecordRoundRequest {
        run_id: id.into(),
        attempt: run.attempt,
        round: 1,
        kind: "quick".into(),
        head: Some(head.clone()),
        started: run.updated.clone(),
        finished: Some(run.updated.clone()),
        outcome: Some("pass".into()),
        detail: None,
        reviewer_provider: None,
    })
    .await
    .unwrap();
    draft.is_cross_repository = Some(true);
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .insert(77, draft.clone());
    assert!(h.controller.handle_rpc(request.clone()).await.is_err());
    draft.is_cross_repository = Some(false);
    h.github.landing_prs.lock().unwrap().insert(77, draft);
    let retry = json!({"action":"retry","run_id":id});
    // A transport failure may leave the original worker active. A generic
    // retry must never start a new coder or automatically repeat the review.
    if from_other_chat {
        let card =
            h.db.read_handle()
                .run_thread_snapshot(id, 0)
                .await
                .unwrap()
                .unwrap();
        assert!(!card.next_actions.iter().any(|action| action == "retry"));
        let err = h.controller.handle_rpc(retry.clone()).await.unwrap_err();
        assert!(err.to_string().contains("resume_pr"), "{err}");
    }
    let expected_stage = if from_other_chat {
        let mut wrong_origin = make_origin(&other_chat);
        wrong_origin.server_id = "another-server".to_owned();
        let typed_wrong =
            order_up_controller::rpc::ControllerRpcRequest::from_value(request.clone()).unwrap();
        assert!(h
            .controller
            .handle_rpc_with_origin(
                typed_wrong,
                order_up_controller::rpc::TrustedRpcOrigin {
                    verified_paseo_origin: Some(wrong_origin),
                    paseo_thread: None,
                },
            )
            .await
            .is_err());
        *h.paseo.review_verdict.lock().unwrap() = Some(json!({
            "verdict": "changes",
            "findings": [{"severity":"major","file":"src/lib.rs","line":3,"summary":"Cap the retry delay."}],
            "test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":""},
            "within_task_scope": true
        }));
        "needs_you"
    } else {
        "ready"
    };
    let result = if from_other_chat {
        let typed =
            order_up_controller::rpc::ControllerRpcRequest::from_value(request.clone()).unwrap();
        h.controller
            .handle_rpc_with_origin(
                typed,
                order_up_controller::rpc::TrustedRpcOrigin {
                    verified_paseo_origin: Some(make_origin(&other_chat)),
                    paseo_thread: None,
                },
            )
            .await
            .unwrap()
    } else {
        h.controller.handle_rpc(retry).await.unwrap()
    };
    assert_eq!(result["status"], "verification_queued");
    assert!(h.controller.handle_rpc(request).await.is_err());
    let (stage, summary) = run_until_stage(&h, id, expected_stage, 12).await;
    assert_eq!(stage, expected_stage, "{summary}");
    let current = h.db.read_handle().run_by_id(id).await.unwrap().unwrap();
    assert_eq!(current.attempt, run.attempt);
    assert_eq!(current.head, run.head);
    assert_eq!(current.agent_id, run.agent_id);
    if !from_other_chat {
        close_writer(h.writer).await;
        return;
    }
    // A second delivery of this verdict must not produce a third notice.
    h.db.record_run_event(RecordRunEventRequest {
        run_id: id.into(),
        stage: stage.clone(),
        summary: summary.clone(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    let snap =
        h.db.read_handle()
            .run_thread_snapshot(id, 0)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(snap.binding.conversation_agent_id, first_chat);
    let needs: Vec<_> = snap
        .events
        .iter()
        .filter(|e| e.kind == "needs_input")
        .collect();
    assert_eq!(needs.len(), 2);
    assert_ne!(needs[0].event_id, needs[1].event_id);
    assert!(
        needs[1].summary.contains("Cap the retry delay."),
        "{summary}"
    );
    for kind in ["pr_resume", "pr_resume_notice"] {
        let receipts: Vec<_> = snap.events.iter().filter(|e| e.kind == kind).collect();
        assert_eq!(receipts.len(), 1);
        assert!(!receipts[0].record_in_history);
        let payload: serde_json::Value = serde_json::from_str(&receipts[0].payload_json).unwrap();
        assert_eq!(payload["observer_agent_id"], other_chat);
    }
    close_writer(h.writer).await;
}

// ---- Land Queue merge-refusal recovery (Ghost Kitchen #125 class) ----

fn pending_check_refusal() -> Option<AdapterError> {
    Some(AdapterError::refused(
        Some(405),
        "GitHub HTTP 405: Required status check \"CI Result\" is expected.",
    ))
}

fn script_merge(h: &TestHarness, step: impl FnMut() -> Option<AdapterError> + Send + 'static) {
    h.github
        .merge_script
        .lock()
        .unwrap()
        .push_back(Box::new(step));
}

/// Reviewed Paseo-style run with an open PR whose base then advances, so the queue must rebase.
async fn recovery_scenario() -> (TestHarness, String, String) {
    let h = landing_harness("merge='review'", false).await;
    let (id, head, _branch) = reviewed_pr(&h).await;
    push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "NOTES.md",
        "main moved\n",
        "docs: move main",
    );
    (h, id, head)
}

fn advance_main(bare: &Path, n: usize) {
    push_file_commit(
        bare,
        "main",
        None,
        &format!("MOVED-{n}.md"),
        "main advanced\n",
        &format!("docs: advance main {n}"),
    );
}

/// Run ticks with the pinned clock moved far enough past any backoff each time.
async fn tick_n(h: &TestHarness, ticks: usize) {
    for _ in 0..ticks {
        let now = h.db.now() + time::Duration::seconds(400);
        h.db.mutations().clock().pin(Some(now));
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
    }
}

async fn merge_recovery_state(h: &TestHarness, id: i64) -> Option<Value> {
    h.db.setting_value(&format!("land_merge_recovery:{id}"))
        .await
        .unwrap()
}

#[tokio::test]
async fn merge_pending_required_check_waits_with_persisted_backoff_then_merges() {
    let (h, _run, _head) = recovery_scenario().await;
    h.db.mutations()
        .clock()
        .pin(Some(OffsetDateTime::now_utc()));
    for _ in 0..2 {
        script_merge(&h, pending_check_refusal);
    }
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::WaitingChecks, "{entry:?}");
    assert!(
        entry.reason.contains("waiting and retrying (1/"),
        "{}",
        entry.reason
    );
    let state = merge_recovery_state(&h, entry.id).await.expect("persisted");
    assert_eq!(state["retries"], 1);
    let attempts = h.github.merge_attempts.load(Ordering::SeqCst);
    // The persisted backoff stops an immediate re-poll (a restart reads the same state).
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), attempts);
    tick_n(&h, 4).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Merged, "{entry:?}");
    assert_eq!(h.github.merged_prs.lock().unwrap().len(), 1);
    assert!(merge_recovery_state(&h, entry.id).await.is_none());
    close_writer(h.writer).await;
}

async fn thread_event_kinds(h: &TestHarness, run_id: &str) -> Vec<(String, String)> {
    let mut conn = h.db.readers().acquire().await.unwrap();
    order_up_db::paseo_threads::thread_events_since(&mut conn, run_id, 0, 200)
        .await
        .unwrap()
        .into_iter()
        .map(|e| (e.kind, e.summary))
        .collect()
}

#[tokio::test]
async fn merge_refused_after_base_advance_rebases_reverifies_and_lands_the_same_entry() {
    let (h, run, head) = recovery_scenario().await;
    let prs_before = h.github.created_prs.lock().unwrap().len();
    h.db.mutations()
        .clock()
        .pin(Some(OffsetDateTime::now_utc()));
    let bare = h.bare_repo.clone();
    // Main advances after our rebase and before the merge is submitted, twice in a row.
    for n in 0..2 {
        let bare = bare.clone();
        script_merge(&h, move || {
            advance_main(&bare, n);
            Some(AdapterError::conflict(
                Some(409),
                "GitHub HTTP 409: Head branch was modified. Review and try the merge again.",
            ))
        });
    }
    tick_n(&h, 1).await;
    let first = land_entry(&h, 42).await;
    assert_eq!(first.state, LandQueueState::Queued, "{first:?}");
    assert_eq!(first.queued_head, head, "reviewed head is preserved");
    let first_rebased = first.rebased_head.clone().unwrap();
    assert_ne!(first_rebased, head);
    tick_n(&h, 4).await;
    let done = land_entry(&h, 42).await;
    assert_eq!(done.state, LandQueueState::Merged, "{done:?}");
    assert_eq!(done.id, first.id, "no duplicate queue entry");
    assert_ne!(
        done.rebased_head.unwrap(),
        first_rebased,
        "rebased again onto the new base"
    );
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(h.github.merged_prs.lock().unwrap().len(), 1);
    assert_eq!(h.github.created_prs.lock().unwrap().len(), prs_before);
    let kinds = thread_event_kinds(&h, &run).await;
    assert!(
        kinds
            .iter()
            .any(|(k, s)| k == "landing_recovery" && s.contains("rebasing")),
        "{kinds:?}"
    );
    assert!(
        kinds
            .iter()
            .any(|(_, s)| s.contains("after 0 merge retries and 2 base advances")),
        "{kinds:?}"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn repeated_base_advances_are_bounded_and_dequeue_with_lineage_context() {
    let (h, _run, _head) = recovery_scenario().await;
    h.db.mutations()
        .clock()
        .pin(Some(OffsetDateTime::now_utc()));
    for n in 0..10 {
        let bare = h.bare_repo.clone();
        script_merge(&h, move || {
            advance_main(&bare, n);
            Some(AdapterError::conflict(
                Some(409),
                "Base branch was modified",
            ))
        });
    }
    tick_n(&h, 12).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Dequeued, "{entry:?}");
    assert!(
        entry.reason.starts_with("MERGE_RECOVERY_EXHAUSTED:"),
        "{}",
        entry.reason
    );
    let card = entry.failure_card.expect("card");
    let notes = card.notes.unwrap();
    assert!(
        notes.contains("5 base advances") || notes.contains("6 base advances"),
        "{notes}"
    );
    assert!(notes.contains(" -> "), "lineage recorded: {notes}");
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 6);
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    assert!(merge_recovery_state(&h, entry.id).await.is_none());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn transient_github_errors_retry_with_a_bound_then_dequeue_with_context() {
    let (h, _run, _head) = recovery_scenario().await;
    h.db.mutations()
        .clock()
        .pin(Some(OffsetDateTime::now_utc()));
    for _ in 0..20 {
        script_merge(&h, || {
            Some(AdapterError::unavailable_status(502, None, "bad gateway"))
        });
    }
    tick_n(&h, 16).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Dequeued, "{entry:?}");
    assert!(
        entry.reason.starts_with("MERGE_RECOVERY_EXHAUSTED:"),
        "{}",
        entry.reason
    );
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 13);
    let notes = entry.failure_card.unwrap().notes.unwrap();
    assert!(notes.contains("13 merge retries"), "{notes}");
    assert!(
        notes.contains("Recover with the Paseo merge request"),
        "{notes}"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn merge_refusal_for_a_really_failing_check_dequeues_for_ci_remediation() {
    // A required check that really failed is normal CI remediation.
    let (h, _run, _head) = recovery_scenario().await;
    script_merge(&h, || {
        Some(AdapterError::refused(
            Some(405),
            "GitHub HTTP 405: Required status check \"CI Result\" is failing.",
        ))
    });
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Dequeued);
    assert_eq!(
        entry.failure_card.unwrap().kind,
        order_up_core::land_queue::FailureKind::ChecksFailed
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn merge_refusal_for_permission_denial_is_never_bypassed_and_carries_context() {
    let (h, _run, _head) = recovery_scenario().await;
    script_merge(&h, || {
        Some(AdapterError::refused(
            Some(403),
            "GitHub HTTP 403: Resource not accessible by integration",
        ))
    });
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Dequeued);
    assert!(
        entry.reason.starts_with("MERGE_DENIED:"),
        "{}",
        entry.reason
    );
    assert!(entry
        .failure_card
        .unwrap()
        .notes
        .unwrap()
        .contains("never bypasses"));
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn merge_refusal_with_an_external_push_needs_renewed_verification() {
    let (h, _run, _head) = recovery_scenario().await;
    let bare = h.bare_repo.clone();
    script_merge(&h, move || {
        let branch = {
            let out = git_stdout(
                &bare,
                &[
                    "for-each-ref",
                    "--format=%(refname:short)",
                    "refs/heads/order-up",
                ],
            );
            out.lines().next().unwrap().to_owned()
        };
        push_file_commit(
            &bare,
            &branch,
            None,
            "external.txt",
            "x",
            "feat: external push",
        );
        Some(AdapterError::conflict(
            Some(409),
            "Head branch was modified",
        ))
    });
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Dequeued);
    assert_eq!(
        entry.failure_card.unwrap().kind,
        order_up_core::land_queue::FailureKind::PushedAfterQueue
    );
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn ambiguous_merge_outcome_is_reconciled_with_github_not_dequeued() {
    let (h, _run, _head) = recovery_scenario().await;
    let github = h.github.clone();
    let bare_repo = h.bare_repo.clone();
    script_merge(&h, move || {
        // GitHub merged the attempted rebased head, but the response was lost.
        let mut prs = github.landing_prs.lock().unwrap();
        let pr = prs.get_mut(&42).unwrap();
        let ref_name = format!("refs/heads/{}", pr.head_ref_name);
        pr.head_ref_oid = git_stdout(&bare_repo, &["rev-parse", "--verify", &ref_name]);
        pr.state = PullRequestState::Merged;
        Some(AdapterError::unavailable("connection reset"))
    });
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Merged, "{entry:?}");
    close_writer(h.writer).await;
}

#[tokio::test]
async fn github_reported_conflict_goes_through_normal_rebase_remediation() {
    let (h, _run, _head) = recovery_scenario().await;
    let github = h.github.clone();
    script_merge(&h, move || {
        github
            .landing_prs
            .lock()
            .unwrap()
            .get_mut(&42)
            .unwrap()
            .mergeable = "CONFLICTING".into();
        Some(AdapterError::refused(
            Some(405),
            "GitHub HTTP 405: Pull Request is not mergeable",
        ))
    });
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Queued, "{entry:?}");
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&42)
        .unwrap()
        .mergeable = "MERGEABLE".into();
    tick_n(&h, 3).await;
    assert_eq!(land_entry(&h, 42).await.state, LandQueueState::Merged);
    close_writer(h.writer).await;
}

async fn dequeue_with_legacy_failure() -> (TestHarness, String, String, i64) {
    let (h, run, head) = recovery_scenario().await;
    // Legacy builds dequeued every refusal as `MERGE_FAILED`; an unclassified one still does.
    script_merge(&h, || {
        Some(AdapterError::malformed("unclassified merge refusal"))
    });
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Dequeued, "{entry:?}");
    assert!(
        entry.reason.starts_with("MERGE_FAILED:"),
        "{}",
        entry.reason
    );
    assert!(entry.rebased_head.is_some() && entry.patch_id.is_some());
    let id = entry.id;
    (h, run, head, id)
}

#[tokio::test]
async fn paseo_recovers_a_legacy_dequeued_pr_idempotently_without_new_runs_or_prs() {
    let (h, run, head, id) = dequeue_with_legacy_failure().await;
    let prs_before = h.github.created_prs.lock().unwrap().len();
    let runs_before =
        h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
            .await
            .unwrap()
            .len();
    let request = json!({"action":"merge_pr","run_id":run,"head":head});
    let first = h.controller.handle_rpc(request.clone()).await.unwrap();
    assert_eq!(first["status"], "recovery_queued", "{first}");
    assert_eq!(first["id"], id);
    let second = h.controller.handle_rpc(request.clone()).await.unwrap();
    assert_eq!(
        second["status"], "queued",
        "duplicate request is idempotent"
    );
    let entries =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(42), None, false, 10)
            .await
            .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].state, LandQueueState::Queued);
    tick_n(&h, 3).await;
    let done = land_entry(&h, 42).await;
    assert_eq!(done.state, LandQueueState::Merged, "{done:?}");
    assert_eq!(done.id, id);
    assert_eq!(h.github.created_prs.lock().unwrap().len(), prs_before);
    assert_eq!(
        h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
            .await
            .unwrap()
            .len(),
        runs_before
    );
    let third = h.controller.handle_rpc(request).await.unwrap();
    assert_eq!(third["status"], "merged");
    let kinds = thread_event_kinds(&h, &run).await;
    assert!(
        kinds.iter().any(|(_, s)| s.contains("gates restored")),
        "{kinds:?}"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_recovery_refuses_an_externally_changed_branch() {
    let (h, run, head, _id) = dequeue_with_legacy_failure().await;
    let branch = git_stdout(
        &h.bare_repo,
        &[
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/order-up",
        ],
    )
    .lines()
    .next()
    .unwrap()
    .to_owned();
    push_file_commit(
        &h.bare_repo,
        &branch,
        None,
        "late.txt",
        "unreviewed",
        "feat: late change",
    );
    let err = h
        .controller
        .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":head}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Unsafe to recover"), "{err}");
    assert!(err.to_string().contains("independent review"), "{err}");
    assert_eq!(land_entry(&h, 42).await.state, LandQueueState::Dequeued);
    // The moved head has no reviewed run evidence, so it cannot be merged through the run.
    let moved = git_stdout(
        &h.bare_repo,
        &["rev-parse", &format!("refs/heads/{branch}")],
    );
    assert!(h
        .controller
        .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":moved}))
        .await
        .is_err());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_recovery_refuses_a_policy_denial() {
    let (h, run, head) = recovery_scenario().await;
    script_merge(&h, || {
        Some(AdapterError::refused(
            Some(403),
            "GitHub HTTP 403: forbidden",
        ))
    });
    tick_n(&h, 1).await;
    let err = h
        .controller
        .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":head}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Unsafe to recover"), "{err}");
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_recovery_requests_are_bounded_per_entry() {
    let (h, run, head, _id) = dequeue_with_legacy_failure().await;
    for _ in 0..3 {
        let ok = h
            .controller
            .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":head}))
            .await
            .unwrap();
        assert_eq!(ok["status"], "recovery_queued");
        script_merge(&h, || {
            Some(AdapterError::malformed("unclassified merge refusal"))
        });
        tick_n(&h, 1).await;
        assert_eq!(land_entry(&h, 42).await.state, LandQueueState::Dequeued);
    }
    let err = h
        .controller
        .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":head}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Recovery limit"), "{err}");
    close_writer(h.writer).await;
}

async fn restart(h: TestHarness) -> TestHarness {
    restart_with_sandbox(h, None).await
}

async fn restart_with_sandbox(
    h: TestHarness,
    sandbox_control: Option<Arc<dyn order_up_adapters::cluster::SandboxControl>>,
) -> TestHarness {
    close_writer(h.writer).await;
    let (wdb, writer) = OrderUpWriteDb::open(&h.db_path, 32, None).await.unwrap();
    let db = Arc::new(wdb);
    let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
    let deps = ControllerDeps {
        config: Arc::new(h.controller.config().clone()),
        db: db.clone(),
        tracker: h.tracker.clone(),
        github: h.github.clone(),
        paseo: h.paseo.clone(),
        verifier: h.verifier.clone(),
        git: GitOps::new(runner.clone()),
        runner,
        channels: vec![h._channel.clone()],
        inputs_dir: Arc::from(h.state_dir.join("inputs")),
        enforce_signing: false,
        enforce_secret_scan: false,
        rollout_owner_uid: None,
        cluster_capacity: None,
        sandbox_control,
        remote_execution: None,
    };
    TestHarness {
        controller: Controller::new(deps),
        db,
        writer,
        ..h
    }
}

#[tokio::test]
async fn merge_recovery_budget_and_backoff_survive_a_controller_restart() {
    let (h, _run, _head) = recovery_scenario().await;
    let t0 = OffsetDateTime::now_utc();
    h.db.mutations().clock().pin(Some(t0));
    for _ in 0..3 {
        script_merge(&h, pending_check_refusal);
    }
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    let before = land_entry(&h, 42).await;
    assert_eq!(before.state, LandQueueState::WaitingChecks);
    let ledger = merge_recovery_state(&h, before.id).await.unwrap();
    assert_eq!(ledger["retries"], 1);
    let attempts = h.github.merge_attempts.load(Ordering::SeqCst);

    // A brand-new controller on the reopened persistent database.
    let h = restart(h).await;
    h.db.mutations().clock().pin(Some(t0));
    let reloaded = merge_recovery_state(&h, before.id).await.unwrap();
    assert_eq!(reloaded, ledger, "ledger reloaded from disk");
    h.controller
        .run_tick(CancellationToken::new(), true)
        .await
        .unwrap();
    assert_eq!(
        h.github.merge_attempts.load(Ordering::SeqCst),
        attempts,
        "backoff still holds after restart"
    );
    tick_n(&h, 1).await;
    assert_eq!(
        merge_recovery_state(&h, before.id).await.unwrap()["retries"],
        2,
        "budget continues, not reset"
    );
    tick_n(&h, 3).await;
    assert_eq!(land_entry(&h, 42).await.state, LandQueueState::Merged);
    assert_eq!(land_entry(&h, 42).await.id, before.id);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn expected_check_405_after_a_new_base_advance_rebases_instead_of_waiting() {
    let (h, run, _head) = recovery_scenario().await;
    h.db.mutations()
        .clock()
        .pin(Some(OffsetDateTime::now_utc()));
    let bare = h.bare_repo.clone();
    // The 405 "CI Result is expected" arrives after the final pre-submit check, with main
    // newly advanced and GitHub still reporting the (old head's) checks as pending.
    script_merge(&h, move || {
        advance_main(&bare, 7);
        pending_check_refusal()
    });
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Queued, "{entry:?}");
    assert!(entry.reason.contains("Base moved"), "{}", entry.reason);
    assert_eq!(
        merge_recovery_state(&h, entry.id).await.unwrap()["advances"],
        1
    );
    let advanced_from = entry.rebased_head.clone().unwrap();
    tick_n(&h, 3).await;
    let done = land_entry(&h, 42).await;
    assert_eq!(done.state, LandQueueState::Merged, "{done:?}");
    assert_ne!(done.rebased_head.unwrap(), advanced_from);
    let kinds = thread_event_kinds(&h, &run).await;
    assert!(
        kinds
            .iter()
            .any(|(_, s)| s.contains("0 merge retries and 1 base advances")),
        "{kinds:?}"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn expected_check_405_with_genuinely_failed_checks_goes_to_ci_remediation() {
    let (h, _run, _head) = recovery_scenario().await;
    let github = h.github.clone();
    script_merge(&h, move || {
        github
            .landing_prs
            .lock()
            .unwrap()
            .get_mut(&42)
            .unwrap()
            .checks
            .failed
            .push("CI Result".to_owned());
        pending_check_refusal()
    });
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    assert_eq!(entry.state, LandQueueState::Dequeued, "{entry:?}");
    let card = entry.failure_card.unwrap();
    assert_eq!(
        card.kind,
        order_up_core::land_queue::FailureKind::ChecksFailed
    );
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn paseo_recovery_rejects_stale_policy_evidence() {
    let (h, run, head, _id) = dequeue_with_legacy_failure().await;
    // The target policy changed after the review and verification: their evidence is stale.
    let path = h.controller.config().projects_file.clone().unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.contains("kitchen/verification"));
    std::fs::write(
        &path,
        text.replace("kitchen/verification", "kitchen/policy-changed"),
    )
    .unwrap();
    let err = h
        .controller
        .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":head}))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("policy or source head changed"),
        "{err}"
    );
    assert_eq!(land_entry(&h, 42).await.state, LandQueueState::Dequeued);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn concurrent_recovery_requests_revive_one_entry_and_spend_one_recovery() {
    let (h, run, head, id) = dequeue_with_legacy_failure().await;
    let request = json!({"action":"merge_pr","run_id":run,"head":head});
    let (a, b, c) = tokio::join!(
        h.controller.handle_rpc(request.clone()),
        h.controller.handle_rpc(request.clone()),
        h.controller.handle_rpc(request.clone()),
    );
    let statuses: Vec<String> = [a, b, c]
        .into_iter()
        .map(|r| r.unwrap()["status"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        statuses.iter().filter(|s| *s == "recovery_queued").count(),
        1,
        "{statuses:?}"
    );
    assert!(
        statuses
            .iter()
            .all(|s| s == "recovery_queued" || s == "queued"),
        "{statuses:?}"
    );
    let entries =
        h.db.read_handle()
            .list_land_queue(Some("example/demo"), Some(42), None, false, 10)
            .await
            .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        h.db.setting_value(&format!("land_merge_recovery_requests:{id}"))
            .await
            .unwrap(),
        Some(json!(1))
    );
    tick_n(&h, 3).await;
    assert_eq!(land_entry(&h, 42).await.state, LandQueueState::Merged);
    assert_eq!(h.github.merged_prs.lock().unwrap().len(), 1);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn auto_merge_bounds_are_reevaluated_after_a_base_advance_and_a_fresh_review_still_lands() {
    let h = landing_harness(
        "\n[targets.demo.merge]\nland='forge'\nmode='review'\n[targets.demo.merge.auto_bounds]\nenabled=true\nallow_carried_review=false\nrequire_cross_family_review=false\n",
        false,
    )
    .await;
    assert!(h.controller.config().load_registry().targets["demo"]
        .merge
        .active_auto_bounds()
        .is_some());
    let (_run, _head, _branch) = reviewed_pr(&h).await;
    advance_main(&h.bare_repo, 1);
    h.db.mutations()
        .clock()
        .pin(Some(OffsetDateTime::now_utc()));
    let bare = h.bare_repo.clone();
    script_merge(&h, move || {
        advance_main(&bare, 2);
        pending_check_refusal()
    });
    tick_n(&h, 5).await;
    let entry = land_entry(&h, 42).await;
    // The exact-head, non-carried review satisfies allow_carried_review=false on every
    // pass, including the final pre-merge evaluation after the second rebase.
    assert_eq!(entry.state, LandQueueState::Merged, "{entry:?}");
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 2);
    close_writer(h.writer).await;
}

#[tokio::test]
async fn second_base_advance_changing_reviewed_patch_stops_merge_and_emits_attention() {
    let (h, run, head) = recovery_scenario().await;
    let bare = h.bare_repo.clone();
    // Inspect the exact `src/lib.rs` content from the reviewed PR commit so Advance #2
    // can apply the exact same change on `main` (clean 3-way rebase, altered patch!).
    let pr_lib_rs = format!(
        "{}\n",
        git_stdout(&bare, &["show", &format!("{head}:src/lib.rs")])
    );

    let bare_for_first = bare.clone();
    script_merge(&h, move || {
        // Advance #1: disjoint file on main.
        advance_main(&bare_for_first, 101);
        pending_check_refusal()
    });
    let bare_for_second = bare.clone();
    script_merge(&h, move || {
        // Advance #2: main adopts the PR's `src/lib.rs` change so rebasing cleanly drops
        // that hunk and alters the resulting patch (no git conflict, different patch_id).
        let tip = git_stdout(&bare_for_second, &["rev-parse", "refs/heads/main"]);
        push_file_commit(
            &bare_for_second,
            "main",
            Some(&tip),
            "src/lib.rs",
            &pr_lib_rs,
            "feat: upstream adopts lib.rs change",
        );
        pending_check_refusal()
    });

    // Tick 1: enrolls PR #42, rebases onto initial moved main, hits Advance #1 refusal.
    tick_n(&h, 1).await;
    let after_tick1 = land_entry(&h, 42).await;
    let original_patch_id = after_tick1
        .patch_id
        .clone()
        .expect("original reviewed patch_id recorded");
    let branch = after_tick1.branch.clone();

    // Tick 2: rebases cleanly onto disjoint MOVED-101.md (preserving original_patch_id),
    // then hits Advance #2 refusal.
    tick_n(&h, 1).await;
    let after_first_advance = land_entry(&h, 42).await;
    assert_eq!(
        after_first_advance.patch_id.as_deref(),
        Some(original_patch_id.as_str()),
        "first clean rebase must preserve originally reviewed patch_id"
    );
    let head_after_first = after_first_advance.rebased_head.clone().unwrap();

    // Tick 3: rebases onto Advance #2 where the resulting patch changes; must stop
    // before force-pushing or merging and emit `landing_attention`.
    tick_n(&h, 1).await;

    let stopped = land_entry(&h, 42).await;
    assert_eq!(stopped.state, LandQueueState::Dequeued, "{stopped:?}");
    assert!(
        stopped.reason.contains("PATCH_CHANGED"),
        "expected PATCH_CHANGED dequeue, got: {}",
        stopped.reason
    );
    assert_eq!(
        git_stdout(&bare, &["rev-parse", &format!("refs/heads/{branch}")]),
        head_after_first,
        "must not force-push the altered patch"
    );
    assert!(h.github.merged_prs.lock().unwrap().is_empty());
    let kinds = thread_event_kinds(&h, &run).await;
    assert!(
        kinds
            .iter()
            .any(|(k, s)| k == "landing_attention" && s.contains("PATCH_CHANGED")),
        "{kinds:?}"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn promoted_pr_policy_stop_rechecks_bounds_notifies_paseo_and_allows_fresh_review() {
    let h = landing_harness(
        "\n[targets.demo.merge]\nland='forge'\nmode='review'\n[targets.demo.merge.auto_bounds]\nenabled=true\nrequire_zero_unresolved_threads=true\nrequire_cross_family_review=false\n",
        false,
    )
    .await;
    let (run, head, branch) = reviewed_pr(&h).await;
    advance_main(&h.bare_repo, 1);
    script_merge(&h, pending_check_refusal);
    tick_n(&h, 1).await;
    let entry = land_entry(&h, 42).await;
    let rebased = entry.rebased_head.clone().unwrap();
    let patch_id = entry.patch_id.clone().unwrap();
    // Simulate legacy MERGE_FAILED dequeue with original failure reason.
    let prior_reason =
        "MERGE_FAILED: GitHub HTTP 405: Required status check \"CI Result\" is expected.";
    h.db.update_land_queue_state(order_up_db::UpdateLandQueueStateRequest {
        id: entry.id,
        state: LandQueueState::Dequeued,
        rebased_head: Some(rebased.clone()),
        patch_id: Some(patch_id),
        reason: Some(prior_reason.to_owned()),
        failing_checks: Some(Vec::new()),
        batch_id: Some(None),
        failure_card: None,
    })
    .await
    .unwrap();

    // Introduce an unresolved review thread so auto_bounds fails while the profile
    // digest itself is unchanged: recovery must recheck auto_bounds and refuse with
    // fresh-review guidance.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&42)
        .unwrap()
        .unresolved_review_threads = Some(1);
    let err = h
        .controller
        .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":head}))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("kind=\"review\""),
        "expected fresh review guidance, got: {err}"
    );
    assert_eq!(land_entry(&h, 42).await.state, LandQueueState::Dequeued);

    // Operator requests a fresh read-only independent review on the already-promoted
    // PR's current live head (`rebased`). Mirror GitHub's `refs/pull/42/head` ref.
    git_cmd(&h.bare_repo, &["update-ref", "refs/pull/42/head", &rebased]);
    *h.github.head_sha.lock().unwrap() = rebased.clone();
    let review_req = h
        .controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "demo",
            "title": "Fresh independent review for PR #42",
            "instructions": "Perform a fresh read-only independent review of PR #42 after policy stop.",
            "kind": "review",
            "pr_number": 42
        }))
        .await
        .unwrap();
    let review_run_id = review_req["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(&h, &review_run_id, "done", 10).await;
    assert_eq!(stage, "done", "{summary}");
    let review_run =
        h.db.read_handle()
            .run_by_id(&review_run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(review_run.head.as_deref(), Some(rebased.as_str()));

    // Resolve the thread so recovery succeeds; verify prior failure stays visible and
    // atomic recovery count increments in the same transaction.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&42)
        .unwrap()
        .unresolved_review_threads = Some(0);
    let recovered = h
        .controller
        .handle_rpc(json!({"action":"merge_pr","run_id":run,"head":head}))
        .await
        .unwrap();
    assert_eq!(recovered["status"], "recovery_queued");
    assert_eq!(recovered["recovery"], 1);
    assert!(
        recovered["prior_failure"]
            .as_str()
            .unwrap()
            .contains("Required status check"),
        "{recovered}"
    );
    let revived = land_entry(&h, 42).await;
    assert_eq!(revived.state, LandQueueState::Queued);
    assert!(
        revived.reason.contains("Required status check"),
        "original failure must remain visible after recovery: {}",
        revived.reason
    );
    // Re-open an unresolved thread before the revived entry attempts its pre-merge
    // policy check: the stop must dequeue and emit a Paseo `landing_attention` event.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&42)
        .unwrap()
        .unresolved_review_threads = Some(1);
    tick_n(&h, 2).await;
    let stopped = land_entry(&h, 42).await;
    assert_eq!(stopped.state, LandQueueState::Dequeued, "{stopped:?}");
    let kinds = thread_event_kinds(&h, &run).await;
    assert!(
        kinds.iter().any(|(k, _)| k == "landing_attention"),
        "expected landing_attention event on policy stop, got {kinds:?}"
    );
    let _ = branch;
    close_writer(h.writer).await;
}

#[tokio::test]
async fn ambiguous_not_mergeable_on_behind_pr_rebases_instead_of_denied() {
    let (h, _run, _head) = recovery_scenario().await;
    let bare = h.bare_repo.clone();
    let github = h.github.clone();
    script_merge(&h, move || {
        advance_main(&bare, 201);
        github
            .landing_prs
            .lock()
            .unwrap()
            .get_mut(&42)
            .unwrap()
            .merge_state_status = "BEHIND".to_owned();
        Some(AdapterError::refused(
            Some(405),
            "GitHub HTTP 405: Pull Request is not mergeable",
        ))
    });
    tick_n(&h, 1).await;
    let mid = land_entry(&h, 42).await;
    assert_eq!(
        mid.state,
        LandQueueState::Queued,
        "BEHIND PR with ambiguous 'not mergeable' must requeue for rebase, not MERGE_DENIED: {mid:?}"
    );
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&42)
        .unwrap()
        .merge_state_status = "CLEAN".to_owned();
    tick_n(&h, 3).await;
    let done = land_entry(&h, 42).await;
    assert_eq!(done.state, LandQueueState::Merged, "{done:?}");
    assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 2);
    close_writer(h.writer).await;
}

const REVISE_BRANCH: &str = "order-up/pa-3e03eb4f-3e03eb4f";

/// Seed an open controller-owned PR `#number` on `branch` (from the initial
/// `main`), then advance `main` so the PR is behind. Returns `(initial_main, pr_head)`.
fn seed_order_up_pr(h: &TestHarness, number: u64, branch: &str) -> (String, String) {
    let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
    let pr_head = push_file_commit(
        &h.bare_repo,
        branch,
        Some(&initial_main),
        "docs/notes.md",
        "Draft notes from the first Order Up run.\n",
        "docs: draft notes",
    );
    git_cmd(
        &h.bare_repo,
        &["update-ref", &format!("refs/pull/{number}/head"), &pr_head],
    );
    register_open_pr(&h.github, number, branch, &pr_head);
    (initial_main, pr_head)
}

fn revise_request(pr_number: u64) -> Value {
    json!({
        "action": "enqueue_run",
        "target_id": "demo",
        "title": format!("Update PR #{pr_number}"),
        "instructions": "Add the multiplication helper to the existing PR and keep existing tests green.",
        "kind": "revise",
        "pr_number": pr_number,
    })
}

#[tokio::test]
async fn pr_revise_continues_existing_order_up_pr_and_updates_it_in_place() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let cancel = CancellationToken::new();
    let (initial_main, pr_head) = seed_order_up_pr(&h, 77, REVISE_BRANCH);
    let moved_main = push_file_commit(
        &h.bare_repo,
        "main",
        None,
        "NOTES.md",
        "main moved after the PR opened\n",
        "chore: move main",
    );
    let pr_url = "https://github.com/example/demo/pull/77";

    let queued = h.controller.handle_rpc(revise_request(77)).await.unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let row =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        run_task_kind(row.task_spec.as_deref()).as_deref(),
        Some("pr-revise")
    );

    // queued -> preparing -> coding: the coder starts from the PR head on the PR branch.
    h.controller.run_tick(cancel.clone(), true).await.unwrap();
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.stage, "coding", "{}", run.summary);
    assert_eq!(
        run.base.as_deref(),
        Some(initial_main.as_str()),
        "run base is the PR merge-base so review and verification see the whole PR"
    );
    assert_ne!(run.base.as_deref(), Some(moved_main.as_str()));
    assert_eq!(run.published_branch.as_deref(), Some(REVISE_BRANCH));
    assert_eq!(run.pr_url.as_deref(), Some(pr_url));
    let session = h.db.coding_session(&run_id, 1).await.unwrap().unwrap();
    assert_eq!(session.base, pr_head, "coding starts from the live PR head");
    let work = h.state_dir.join("work").join(&run_id).join("1");
    assert!(work.join("docs/notes.md").exists());
    let prompt = h
        .paseo
        .coder_prompts
        .lock()
        .unwrap()
        .last()
        .cloned()
        .unwrap();
    assert!(
        prompt.contains("Revising existing pull request #77"),
        "{prompt}"
    );
    assert!(prompt.contains("force-push"), "{prompt}");

    let (stage, summary) = run_until_stage(&h, &run_id, "ready", 10).await;
    assert_eq!(stage, "ready", "{summary}");
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    let head = run.head.clone().unwrap();
    assert_ne!(head, pr_head);
    git_cmd(&work, &["merge-base", "--is-ancestor", &pr_head, &head]);
    let review_prompt = h
        .paseo
        .review_prompts
        .lock()
        .unwrap()
        .last()
        .cloned()
        .unwrap();
    assert!(
        review_prompt.contains(&initial_main),
        "independent review covers the whole PR from its merge-base: {review_prompt}"
    );

    h.controller
        .handle_rpc(json!({ "action": "publish", "run_id": run_id, "head": head }))
        .await
        .unwrap();
    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 5).await;
    assert_eq!(stage, "pr_open", "{summary}");
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(run.pr_url.as_deref(), Some(pr_url));
    assert!(
        h.github.created_prs.lock().unwrap().is_empty(),
        "a revision updates the existing PR instead of opening a new one"
    );
    assert_eq!(
        git_stdout(
            &h.bare_repo,
            &["rev-parse", &format!("refs/heads/{REVISE_BRANCH}")]
        ),
        head,
        "the PR branch fast-forwarded to the verified head"
    );
    assert_eq!(
        git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]),
        moved_main,
        "main is untouched"
    );
    assert!(h
        .github
        .statuses
        .lock()
        .unwrap()
        .iter()
        .any(|(sha, state)| sha == &head && state == "success"));
    close_writer(h.writer).await;
}

#[tokio::test]
async fn pr_revise_rejects_closed_foreign_fork_and_already_owned_prs() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    let reject = |req: Value| {
        let controller = &h.controller;
        async move { controller.handle_rpc(req).await.unwrap_err().to_string() }
    };

    let missing = reject(json!({
        "action": "enqueue_run", "target_id": "demo", "title": "Update PR",
        "instructions": "Update the docs in the existing pull request please.",
        "kind": "revise",
    }))
    .await;
    assert!(
        missing.contains("require `pr_number` or `pr_url`"),
        "{missing}"
    );

    seed_order_up_pr(&h, 81, "order-up/closed-81");
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&81)
        .unwrap()
        .state = PullRequestState::Closed;
    let closed = reject(revise_request(81)).await;
    assert!(closed.contains("is closed"), "{closed}");
    assert!(closed.contains("Queue a normal run"), "{closed}");

    seed_order_up_pr(&h, 82, "feature/human-82");
    let human = reject(revise_request(82)).await;
    assert!(human.contains("not controller-owned"), "{human}");

    seed_order_up_pr(&h, 83, "order-up/fork-83");
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&83)
        .unwrap()
        .is_cross_repository = Some(true);
    let fork = reject(revise_request(83)).await;
    assert!(fork.contains("fork"), "{fork}");

    let mut wrong_repo = revise_request(84);
    wrong_repo["pr_url"] = json!("https://github.com/other/demo/pull/84");
    let wrong_repo = reject(wrong_repo).await;
    assert!(wrong_repo.contains("does not match target"), "{wrong_repo}");

    // A queued revision owns the PR until it reaches pr_open.
    seed_order_up_pr(&h, 86, "order-up/owned-86");
    let first = h.controller.handle_rpc(revise_request(86)).await.unwrap();
    assert_eq!(first["stage"].as_str(), Some("queued"));
    let owned = reject(revise_request(86)).await;
    assert!(owned.contains("already working on PR #86"), "{owned}");

    assert_eq!(
        h.db.runs_in_stages(order_up_db::ACTIVE_STAGES)
            .await
            .unwrap()
            .len(),
        1,
        "rejected revisions never queue a run"
    );
    close_writer(h.writer).await;
}

#[tokio::test]
async fn pr_revise_rechecks_the_pr_before_coding() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    seed_order_up_pr(&h, 88, "order-up/recheck-88");
    let queued = h.controller.handle_rpc(revise_request(88)).await.unwrap();
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    // The PR merges after queuing; preparation must refuse instead of coding.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&88)
        .unwrap()
        .state = PullRequestState::Merged;
    let _ = h.controller.run_tick(CancellationToken::new(), true).await;
    let run =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_ne!(run.stage, "coding");
    assert!(
        run.summary.contains("Cannot revise PR #88 is merged"),
        "{} {}",
        run.stage,
        run.summary
    );
    assert!(h.paseo.coder_prompts.lock().unwrap().is_empty());
    close_writer(h.writer).await;
}

#[tokio::test]
async fn pr_revise_dedup_retry_and_publication_attention_regressions() {
    let h = setup_harness(CoderBehavior::AddFeatureAndTest, true).await;
    seed_order_up_pr(&h, 89, "order-up/regress-89");

    // Blocker 3: idempotent retry with the same Paseo submission_id deduplicates
    // instead of tripping conflicting_revision_owner on the run it just created.
    let req = revise_request(89);
    let revise_origin = order_up_controller::rpc::TrustedRpcOrigin {
        verified_paseo_origin: Some(order_up_controller::paseo_origin::VerifiedPaseoOrigin {
            owner: "owner".to_owned(),
            server_id: "paseo-test".to_owned(),
            conversation_agent_id: "chat-revise-89".to_owned(),
            workspace_id: None,
            submission_id: "sub-revise-89-dedup".to_owned(),
        }),
        paseo_thread: None,
    };
    let first = h
        .controller
        .handle_rpc_with_origin(
            order_up_controller::rpc::ControllerRpcRequest::from_value(req.clone()).unwrap(),
            revise_origin.clone(),
        )
        .await
        .unwrap();
    assert_eq!(first["deduplicated"], json!(false));
    let second = h
        .controller
        .handle_rpc_with_origin(
            order_up_controller::rpc::ControllerRpcRequest::from_value(req).unwrap(),
            revise_origin,
        )
        .await
        .unwrap();
    assert_eq!(second["deduplicated"], json!(true));
    assert_eq!(second["run_id"], first["run_id"]);
    let run_id = first["run_id"].as_str().unwrap().to_owned();

    // Blocker 4: transient failure on set_commit_status after push_branch pushes
    // the branch moves to publication_attention; an owner retry (`publish` ->
    // `publication_retry`) sees head_ref_oid == head and must still call
    // set_commit_status before moving to pr_open.
    let (stage, summary) = run_until_stage(&h, &run_id, "ready", 15).await;
    assert_eq!(stage, "ready", "{summary}");
    let head1 =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap()
            .head
            .unwrap();
    h.github.set_status_fail_calls.lock().unwrap().insert(1);
    h.controller
        .handle_rpc(json!({ "action": "publish", "run_id": run_id, "head": head1 }))
        .await
        .unwrap();
    let (stage, summary) = run_until_stage(&h, &run_id, "publication_attention", 5).await;
    assert_eq!(stage, "publication_attention", "{summary}");
    assert_eq!(h.github.set_status_calls.load(Ordering::SeqCst), 1);
    // Simulate GitHub reflecting the pushed head on PR #89; ticking in
    // publication_attention must remain observe-only until owner retries.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&89)
        .unwrap()
        .head_ref_oid = head1.clone();
    let _ = h.controller.run_tick(CancellationToken::new(), true).await;
    let paused =
        h.db.read_handle()
            .run_by_id(&run_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(paused.stage, "publication_attention");
    assert_eq!(h.github.set_status_calls.load(Ordering::SeqCst), 1);
    // Owner retries publication: head_ref_oid == head, yet set_commit_status runs!
    h.controller
        .handle_rpc(json!({ "action": "publish", "run_id": run_id, "head": head1 }))
        .await
        .unwrap();
    let (stage, summary) = run_until_stage(&h, &run_id, "pr_open", 10).await;
    assert_eq!(stage, "pr_open", "{summary}");
    assert_eq!(
        h.github.set_status_calls.load(Ordering::SeqCst),
        2,
        "expected set_commit_status retry even when head_ref_oid == head"
    );

    // Blocker 1: a pr-revise run in publication_attention whose live PR head
    // does not match its verified head must remain observe-only across ticks
    // without clobbering its recorded summary.
    seed_order_up_pr(&h, 90, "order-up/regress-90");
    let mut moved_req = revise_request(90);
    moved_req["title"] = json!("Second revise");
    let second_run = h.controller.handle_rpc(moved_req).await.unwrap();
    let run2_id = second_run["run_id"].as_str().unwrap().to_owned();
    let (stage, summary) = run_until_stage(&h, &run2_id, "ready", 15).await;
    assert_eq!(stage, "ready", "{summary}");
    let expected_summary = "PR moved externally; awaiting owner retry.";
    h.db.record_run_event(RecordRunEventRequest {
        run_id: run2_id.clone(),
        stage: "publication_attention".to_owned(),
        summary: expected_summary.to_owned(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    // Ensure live PR head differs from run2's verified head.
    let other_head = "9".repeat(40);
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&90)
        .unwrap()
        .head_ref_oid = other_head;
    let _ = h.controller.run_tick(CancellationToken::new(), true).await;
    let _ = h.controller.run_tick(CancellationToken::new(), true).await;
    let after =
        h.db.read_handle()
            .run_by_id(&run2_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(after.stage, "publication_attention");
    assert_eq!(after.summary, expected_summary);

    // Even if PR #90 is closed/merged externally while paused in
    // publication_attention, ticks stay observe-only without clobbering summary.
    h.github
        .landing_prs
        .lock()
        .unwrap()
        .get_mut(&90)
        .unwrap()
        .state = PullRequestState::Closed;
    let _ = h.controller.run_tick(CancellationToken::new(), true).await;
    let after_closed =
        h.db.read_handle()
            .run_by_id(&run2_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(after_closed.stage, "publication_attention");
    assert_eq!(after_closed.summary, expected_summary);

    close_writer(h.writer).await;
}

mod repair_event_tests {
    use super::*;
    use order_up_controller::controller::repair_events::{validate, Event, Outcome, Rules};
    use order_up_core::repair_events::FailedCheck;

    fn rules(cap: u8) -> Rules {
        serde_json::from_value(json!({"demo":{
            "repository":"example/demo","github_app_id":7,"max_per_hour":cap,
            "checks":{"billing":"billing::test_rounding"},
            "alerts":{"InvoiceFailed":"billing::test_invoice"}
        }}))
        .unwrap()
    }

    fn check(h: &TestHarness) -> FailedCheck {
        FailedCheck {
            repository: "example/demo".into(),
            branch: "main".into(),
            sha: git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]),
            app_id: 7,
            check: "billing".into(),
            run_id: 42,
            delivery: uuid::Uuid::new_v4().to_string(),
            completed_at: h.db.now().unix_timestamp(),
        }
    }

    fn firing(h: &TestHarness) -> Event {
        Event::Firing {
            target: "demo".into(),
            name: "InvoiceFailed".into(),
            fingerprint: "1234567890abcdef".into(),
            started: h.db.now().unix_timestamp() - 5,
        }
    }

    #[tokio::test]
    async fn repair_event_races_retries_and_nightly_queue_only_once() {
        let h = nightly_auto_fix_harness(true).await;
        let cfg = rules(3);
        validate(&cfg).unwrap();
        let event = check(&h);
        let submit = || {
            h.controller
                .accept_repair_event(&cfg, Event::Github(event.clone()))
        };
        let (first, second) = tokio::join!(submit(), submit());
        assert!(matches!(
            (first.unwrap(), second.unwrap()),
            (Outcome::Queued, Outcome::Duplicate) | (Outcome::Duplicate, Outcome::Queued)
        ));
        let mut retry = event.clone();
        retry.delivery = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, Event::Github(retry.clone()))
                .await
                .unwrap(),
            Outcome::Duplicate
        );
        retry.run_id += 1;
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, Event::Github(retry))
                .await
                .unwrap(),
            Outcome::Skipped
        );
        h.controller
            .run_nightly_sweep_now(CancellationToken::new())
            .await
            .unwrap();
        let runs = nightly_fix_runs(&h).await;
        assert_eq!(runs.len(), 1);
        assert!(runs[0].instructions.contains("GitHub check"));
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn repair_event_only_enrolled_current_checks_and_exact_mappings() {
        let h = nightly_auto_fix_harness(false).await;
        let mut cfg = rules(2);
        let mut event = check(&h);
        assert_eq!(
            h.controller
                .accept_repair_event(&Rules::new(), Event::Github(event.clone()))
                .await
                .unwrap(),
            Outcome::Ignored
        );
        event.app_id = 9;
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, Event::Github(event.clone()))
                .await
                .unwrap(),
            Outcome::Ignored
        );
        event.app_id = 7;
        event.branch = "topic".into();
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, Event::Github(event.clone()))
                .await
                .unwrap(),
            Outcome::Ignored
        );
        event.branch = "main".into();
        event.sha = "f".repeat(40);
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, Event::Github(event.clone()))
                .await
                .unwrap(),
            Outcome::Stale
        );
        event.check = "unknown".into();
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, Event::Github(event))
                .await
                .unwrap(),
            Outcome::Unmapped
        );
        cfg.get_mut("demo")
            .unwrap()
            .checks
            .insert("unsafe".into(), "run billing::test".into());
        assert!(validate(&cfg).is_err());
        assert!(nightly_fix_runs(&h).await.is_empty());
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn repair_event_private_firing_alert_respects_replays_and_shared_rate_limit() {
        let h = nightly_auto_fix_harness(false).await;
        let cfg = rules(1);
        let started = h.db.now().unix_timestamp() - 10;
        let alert = || Event::Firing {
            target: "demo".into(),
            name: "InvoiceFailed".into(),
            fingerprint: "1234567890abcdef".into(),
            started,
        };
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, alert())
                .await
                .unwrap(),
            Outcome::Queued
        );
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, alert())
                .await
                .unwrap(),
            Outcome::Duplicate
        );
        assert_eq!(
            h.controller
                .accept_repair_event(&cfg, Event::Github(check(&h)))
                .await
                .unwrap(),
            Outcome::Limited
        );
        let runs = nightly_fix_runs(&h).await;
        assert_eq!(runs.len(), 1);
        assert_eq!(
            order_up_core::lessons::regression_fix_inputs(runs[0].task_spec.as_deref())
                .unwrap()
                .test,
            "billing::test_invoice"
        );
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn repair_event_known_flakes_do_not_queue() {
        let h = nightly_auto_fix_harness(false).await;
        seed_test_outcome(&h, "billing::test_invoice", "flaky").await;
        assert_eq!(
            h.controller
                .accept_repair_event(&rules(2), firing(&h))
                .await
                .unwrap(),
            Outcome::Skipped
        );
        assert!(nightly_fix_runs(&h).await.is_empty());
        close_writer(h.writer).await;
    }
}

mod lab_492_skill_consolidate_land_queue {
    use super::*;

    fn push_multi_file_commit(
        bare: &Path,
        branch: &str,
        from_ref: Option<&str>,
        files: &[(&str, &str, Option<u32>)],
        symlink_files: &[(&str, &str)],
        message: &str,
    ) -> (String, String, String) {
        let tmp = TempDir::new().unwrap();
        let clone = tmp.path().join("work");
        git_cmd(
            tmp.path(),
            &["clone", bare.to_str().unwrap(), clone.to_str().unwrap()],
        );
        if let Some(base) = from_ref {
            git_cmd(&clone, &["checkout", "-B", branch, base]);
        } else {
            git_cmd(&clone, &["checkout", branch]);
        }
        let base_sha = git_stdout(&clone, &["rev-parse", "HEAD"]);
        for &(rel_path, content, mode) in files {
            let full = clone.join(rel_path);
            if let Some(parent) = full.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(&full, content).unwrap();
            if let Some(unix_mode) = mode {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&full, std::fs::Permissions::from_mode(unix_mode))
                        .unwrap();
                }
            }
            git_cmd(&clone, &["add", rel_path]);
        }
        for &(rel_path, target) in symlink_files {
            let full = clone.join(rel_path);
            if let Some(parent) = full.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            #[cfg(unix)]
            std::os::unix::fs::symlink(target, &full).unwrap();
            git_cmd(&clone, &["add", rel_path]);
        }
        git_cmd(&clone, &["commit", "-m", message]);
        let head_sha = git_stdout(&clone, &["rev-parse", "HEAD"]);
        let tree_sha = git_stdout(&clone, &["rev-parse", "HEAD^{tree}"]);
        let patch_id = compute_patch_id(&clone, &base_sha, &head_sha);
        let refspec = format!("+HEAD:refs/heads/{branch}");
        git_cmd(bare, &["fetch", clone.to_str().unwrap(), &refspec]);
        (head_sha, tree_sha, patch_id)
    }

    fn compute_patch_id(repo: &Path, base: &str, head: &str) -> String {
        let diff = std::process::Command::new("git")
            .args([
                "-C",
                repo.to_str().unwrap(),
                "diff",
                "--no-ext-diff",
                "--binary",
                &format!("{base}..{head}"),
            ])
            .output()
            .unwrap();
        assert!(diff.status.success());
        let mut child = std::process::Command::new("git")
            .args(["patch-id", "--stable"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        {
            use std::io::Write;
            child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(&diff.stdout)
                .unwrap();
        }
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
        String::from_utf8(out.stdout)
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_owned()
    }

    fn rebase_branch_in_bare(bare: &Path, branch: &str, onto_ref: &str) -> String {
        let tmp = TempDir::new().unwrap();
        let clone = tmp.path().join("work");
        git_cmd(
            tmp.path(),
            &["clone", bare.to_str().unwrap(), clone.to_str().unwrap()],
        );
        git_cmd(&clone, &["checkout", branch]);
        git_cmd(&clone, &["rebase", onto_ref]);
        let new_sha = git_stdout(&clone, &["rev-parse", "HEAD"]);
        let refspec = format!("+HEAD:refs/heads/{branch}");
        git_cmd(bare, &["fetch", clone.to_str().unwrap(), &refspec]);
        new_sha
    }

    fn push_rename_commit(
        bare: &Path,
        branch: &str,
        from_ref: Option<&str>,
        old_path: &str,
        new_path: &str,
        message: &str,
    ) -> (String, String, String) {
        let tmp = TempDir::new().unwrap();
        let clone = tmp.path().join("work");
        git_cmd(
            tmp.path(),
            &["clone", bare.to_str().unwrap(), clone.to_str().unwrap()],
        );
        if let Some(base) = from_ref {
            git_cmd(&clone, &["checkout", "-B", branch, base]);
        } else {
            git_cmd(&clone, &["checkout", branch]);
        }
        let base_sha = git_stdout(&clone, &["rev-parse", "HEAD"]);
        let dst = clone.join(new_path);
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        git_cmd(&clone, &["mv", old_path, new_path]);
        git_cmd(&clone, &["commit", "-m", message]);
        let head_sha = git_stdout(&clone, &["rev-parse", "HEAD"]);
        let tree_sha = git_stdout(&clone, &["rev-parse", "HEAD^{tree}"]);
        let patch_id = compute_patch_id(&clone, &base_sha, &head_sha);
        let refspec = format!("+HEAD:refs/heads/{branch}");
        git_cmd(bare, &["fetch", clone.to_str().unwrap(), &refspec]);
        (head_sha, tree_sha, patch_id)
    }

    fn write_candidate_bundle(
        bare: &Path,
        inputs_dir: &Path,
        run_id: &str,
        attempt: i64,
        commit_sha: &str,
    ) -> std::path::PathBuf {
        std::fs::create_dir_all(inputs_dir).unwrap();
        let dest = inputs_dir.join(format!("{run_id}-{attempt}-candidate.bundle"));
        let tmp_ref = format!("refs/tmp/bundle-{}", Uuid::new_v4());
        git_cmd(bare, &["update-ref", &tmp_ref, commit_sha]);
        git_cmd(
            bare,
            &["bundle", "create", dest.to_str().unwrap(), &tmp_ref],
        );
        git_cmd(bare, &["update-ref", "-d", &tmp_ref]);
        dest
    }

    async fn setup_policy_harness() -> TestHarness {
        setup_harness_with_land_config(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::enforcing_integrity_policy(),
            None,
            1,
            1,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn seed_linked_run_with_pr_url(
        h: &TestHarness,
        pr_url: &str,
        pr_number: u64,
        branch: &str,
        base_sha: &str,
        head_sha: &str,
        tree_sha: &str,
        published_head: Option<&str>,
        patch_id: &str,
        changed_paths: &[&str],
        task_spec: Option<Value>,
        stage: &str,
        profile_hash_override: Option<String>,
        review_passed: bool,
        with_bundle: bool,
    ) -> String {
        let profile_hash = profile_hash_override
            .unwrap_or_else(|| h.controller.config().load_registry().targets["demo"].digest());
        static NEXT_ISSUE_ID: std::sync::atomic::AtomicI64 =
            std::sync::atomic::AtomicI64::new(91_000);
        let issue_id = NEXT_ISSUE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let run =
            h.db.insert_run(order_up_db::InsertRunRequest {
                run_id: None,
                issue_id,
                identifier: format!("SKILLS-{issue_id}"),
                title: format!("Consolidate skills #{pr_number}"),
                instructions: "Consolidate lessons".into(),
                fingerprint: format!("skills-fp-{pr_number}-{}", Uuid::new_v4()),
                target_id: "demo".into(),
                profile_hash,
                stage_id: String::new(),
                stage_hash: None,
                stage_spec: None,
                task_spec: task_spec.map(|v| v.to_string()),
                feedback_parent: None,
                attach_kind: Some("upkeep".into()),
                initial_stage: stage.into(),
                initial_summary: "Published".into(),
            })
            .await
            .unwrap();
        h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: run.run_id.clone(),
            base: Some(base_sha.to_owned()),
            head: Some(head_sha.to_owned()),
            tree: Some(tree_sha.to_owned()),
            pr_url: Some(pr_url.to_owned()),
            published_head: published_head.map(ToOwned::to_owned),
            published_branch: Some(branch.to_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
        let row =
            h.db.read_handle()
                .run_by_id(&run.run_id)
                .await
                .unwrap()
                .unwrap();
        if with_bundle {
            write_candidate_bundle(
                &h.bare_repo,
                &h.state_dir.join("inputs"),
                &run.run_id,
                row.attempt,
                head_sha,
            );
        }
        h.db.record_change_identity(order_up_db::RecordChangeIdentityRequest {
            run_id: run.run_id.clone(),
            attempt: row.attempt,
            head: head_sha.to_owned(),
            base: base_sha.to_owned(),
            patch_id: patch_id.to_owned(),
            changed_paths: changed_paths.iter().map(|s| (*s).to_owned()).collect(),
            recorded_at: "2026-12-26T12:00:00+00:00".into(),
        })
        .await
        .unwrap();
        if review_passed {
            h.db.mark_change_identity_reviewed(order_up_db::MarkChangeIdentityReviewedRequest {
                run_id: run.run_id.clone(),
                attempt: row.attempt,
                head: head_sha.to_owned(),
                review_detail: r#"{"verdict":"pass"}"#.into(),
            })
            .await
            .unwrap();
        }
        run.run_id
    }

    #[allow(clippy::too_many_arguments)]
    async fn seed_linked_run(
        h: &TestHarness,
        pr_number: u64,
        branch: &str,
        base_sha: &str,
        head_sha: &str,
        tree_sha: &str,
        published_head: Option<&str>,
        patch_id: &str,
        changed_paths: &[&str],
        task_spec: Option<Value>,
        stage: &str,
        profile_hash_override: Option<String>,
        review_passed: bool,
    ) -> String {
        let url = format!("https://github.com/example/demo/pull/{pr_number}");
        seed_linked_run_with_pr_url(
            h,
            &url,
            pr_number,
            branch,
            base_sha,
            head_sha,
            tree_sha,
            published_head,
            patch_id,
            changed_paths,
            task_spec,
            stage,
            profile_hash_override,
            review_passed,
            true,
        )
        .await
    }

    fn skill_task_spec(target_id: &str) -> Value {
        json!({
            "inputs": {
                "kind": order_up_core::lessons::SKILL_CONSOLIDATE_TASK,
                "target_id": target_id,
                "lesson_ids": ["lesson-1"],
            }
        })
    }

    async fn assert_refused_as_ordinary(h: &TestHarness, pr_number: u64, label: &str) {
        let kinds = h.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds.is_empty() && kinds.iter().all(Option::is_none),
            "case `{label}` must pass task_kind=None (Ordinary), got {kinds:?}"
        );
        let entry = land_entry(h, pr_number).await;
        assert_eq!(
            entry.state,
            LandQueueState::Dequeued,
            "case `{label}` must be dequeued by policy refusal, reason={}",
            entry.reason
        );
        assert!(
            entry.reason.contains("POLICY_REFUSAL"),
            "case `{label}` must record POLICY_REFUSAL, got: {}",
            entry.reason
        );
        let receipts =
            h.db.read_handle()
                .list_verification_receipts(Some("example/demo"), None, Some(pr_number), 10)
                .await
                .unwrap();
        assert!(
            receipts.is_empty(),
            "case `{label}` must not persist reusable receipts: {receipts:?}"
        );
    }

    #[tokio::test]
    async fn land_queue_propagates_skill_consolidate_task_kind_across_clean_rebase_requeue_and_rename(
    ) {
        // Case A: Fresh skill-consolidate PR rebased cleanly onto moved main with real
        // IntegrityTaskPolicy enforcement in the verifier.
        let h = setup_policy_harness().await;
        let initial_main = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-01d83c40";
        let (pr_head, pr_tree, patch_id) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&initial_main),
            &[
                ("AGENTS.md", "# Guidance\nKeep gates clean.\n", None),
                (
                    ".agents/skills/fleet-learning/SKILL.md",
                    "# Fleet Learning\nThresholds.\n",
                    None,
                ),
            ],
            &[],
            "feat: consolidate Orderup skills",
        );
        seed_linked_run(
            &h,
            274,
            branch,
            &initial_main,
            &pr_head,
            &pr_tree,
            Some(&pr_head),
            &patch_id,
            &["AGENTS.md", ".agents/skills/fleet-learning/SKILL.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;

        // Advance main in a disjoint file so Land Queue must rebase and re-verify fresh.
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "NOTES_MAIN.md",
            "main moved\n",
            "docs: advance main",
        );
        register_open_pr(&h.github, 274, branch, &pr_head);
        queue_pr(&h, 274).await;

        let report = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(report.land_merged, 1);
        assert_eq!(report.land_dequeued, 0);
        assert_eq!(land_entry(&h, 274).await.state, LandQueueState::Merged);
        let kinds = h.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds.is_empty()
                && kinds
                    .iter()
                    .all(|k| k.as_deref() == Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK)),
            "expected skill-consolidate on every verifier phase, got {kinds:?}"
        );
        // Fresh verification must NOT persist reusable receipts for protected paths.
        let receipts =
            h.db.read_handle()
                .list_verification_receipts(Some("example/demo"), None, Some(274), 10)
                .await
                .unwrap();
        assert!(
            receipts.is_empty(),
            "protected skill-consolidate diff must not write reusable receipts: {receipts:?}"
        );
        close_writer(h.writer).await;

        // Case B: Already-rebased PR requeued (exact mirror of #274 at 808b9932 where
        // run.head is no longer on the remote PR branch and must be reconstructed from
        // the saved candidate bundle onto moved main via exact 3-way merge-tree).
        let h2 = setup_policy_harness().await;
        let base0 = git_stdout(&h2.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch2 = "order-up/skills-requeue";
        let (orig_head, orig_tree, orig_patch_id) = push_multi_file_commit(
            &h2.bare_repo,
            branch2,
            Some(&base0),
            &[
                ("AGENTS.md", "# Guidance\nRule 1.\n", None),
                (
                    ".agents/skills/coder-shadow-scoring/SKILL.md",
                    "# Shadow Scoring\n",
                    None,
                ),
            ],
            &[],
            "feat: consolidate skills v1",
        );
        let mid_main = push_file_commit(
            &h2.bare_repo,
            "main",
            None,
            "MID_MAIN.md",
            "mid\n",
            "docs: mid main",
        );
        let rebased_v1 = rebase_branch_in_bare(&h2.bare_repo, branch2, &mid_main);
        assert_ne!(rebased_v1, orig_head);
        push_file_commit(
            &h2.bare_repo,
            "main",
            None,
            "LATEST_MAIN.md",
            "latest\n",
            "docs: latest main",
        );
        seed_linked_run(
            &h2,
            275,
            branch2,
            &base0,
            &orig_head,
            &orig_tree,
            Some(&rebased_v1),
            &orig_patch_id,
            &["AGENTS.md", ".agents/skills/coder-shadow-scoring/SKILL.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h2.github, 275, branch2, &rebased_v1);
        queue_pr(&h2, 275).await;

        let report2 = h2
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(report2.land_merged, 1);
        assert_eq!(land_entry(&h2, 275).await.state, LandQueueState::Merged);
        let kinds2 = h2.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds2.is_empty()
                && kinds2
                    .iter()
                    .all(|k| k.as_deref() == Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK)),
            "requeued already-rebased skill-consolidate PR must keep task_kind across second rebase: {kinds2:?}"
        );
        let receipts2 = h2
            .db
            .read_handle()
            .list_verification_receipts(Some("example/demo"), None, Some(275), 10)
            .await
            .unwrap();
        assert!(receipts2.is_empty());
        close_writer(h2.writer).await;

        // Case C: Reviewed skill file rename across clean rebase succeeds with real policy.
        let h3 = setup_policy_harness().await;
        let base_with_old_skill = push_multi_file_commit(
            &h3.bare_repo,
            "main",
            None,
            &[(".agents/skills/old-name/SKILL.md", "# Old Skill\n", None)],
            &[],
            "chore: add initial skill",
        )
        .0;
        let branch3 = "order-up/skills-rename";
        let (rename_head, rename_tree, rename_patch) = push_rename_commit(
            &h3.bare_repo,
            branch3,
            Some(&base_with_old_skill),
            ".agents/skills/old-name/SKILL.md",
            ".agents/skills/new-name/SKILL.md",
            "refactor: rename skill",
        );
        seed_linked_run(
            &h3,
            276,
            branch3,
            &base_with_old_skill,
            &rename_head,
            &rename_tree,
            Some(&rename_head),
            &rename_patch,
            &[
                ".agents/skills/old-name/SKILL.md",
                ".agents/skills/new-name/SKILL.md",
            ],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        push_file_commit(
            &h3.bare_repo,
            "main",
            None,
            "RENAME_MAIN.md",
            "main moved\n",
            "docs: advance main",
        );
        register_open_pr(&h3.github, 276, branch3, &rename_head);
        queue_pr(&h3, 276).await;

        let report3 = h3
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(report3.land_merged, 1);
        assert_eq!(land_entry(&h3, 276).await.state, LandQueueState::Merged);
        let kinds3 = h3.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds3.is_empty()
                && kinds3
                    .iter()
                    .all(|k| k.as_deref() == Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK)),
            "reviewed skill rename must preserve skill-consolidate task_kind: {kinds3:?}"
        );
        close_writer(h3.writer).await;
    }

    #[tokio::test]
    async fn land_queue_refuses_skill_consolidate_task_kind_for_unlinked_and_excluded_task_kinds() {
        // 1. Unlinked manual PR touching AGENTS.md (e.g. Ghost Kitchen #234) -> Ordinary + POLICY_REFUSAL.
        let h = setup_policy_harness().await;
        let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let (pr_head, _, _) = push_multi_file_commit(
            &h.bare_repo,
            "docs/manual-agents",
            Some(&base),
            &[("AGENTS.md", "# Manual edit\n", None)],
            &[],
            "docs: manual agents edit",
        );
        register_open_pr(&h.github, 234, "docs/manual-agents", &pr_head);
        queue_pr(&h, 234).await;
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_refused_as_ordinary(&h, 234, "unlinked_manual_pr").await;
        close_writer(h.writer).await;

        // 2. Every excluded task kind (including bootstrap-verification) -> NEVER propagated.
        let excluded_kinds: &[(&str, u64)] = &[
            (order_up_core::lessons::BOOTSTRAP_VERIFICATION_TASK, 235),
            ("implement", 236),
            ("pr-revise", 237),
            ("regression-fix", 238),
            ("friction-upkeep", 239),
        ];
        for &(kind, pr_num) in excluded_kinds {
            let h2 = setup_policy_harness().await;
            let base2 = git_stdout(&h2.bare_repo, &["rev-parse", "refs/heads/main"]);
            let branch = format!("order-up/excluded-{pr_num}");
            let (b_head, b_tree, b_patch) = push_multi_file_commit(
                &h2.bare_repo,
                &branch,
                Some(&base2),
                &[(".agents/skills/boot/SKILL.md", "# Boot\n", None)],
                &[],
                "chore: excluded task kind",
            );
            seed_linked_run(
                &h2,
                pr_num,
                &branch,
                &base2,
                &b_head,
                &b_tree,
                Some(&b_head),
                &b_patch,
                &[".agents/skills/boot/SKILL.md"],
                Some(json!({
                    "inputs": {
                        "kind": kind,
                        "target_id": "demo",
                    }
                })),
                "pr_open",
                None,
                true,
            )
            .await;
            register_open_pr(&h2.github, pr_num, &branch, &b_head);
            queue_pr(&h2, pr_num).await;
            h2.controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
            assert_refused_as_ordinary(&h2, pr_num, kind).await;
            close_writer(h2.writer).await;
        }
    }

    #[tokio::test]
    async fn land_queue_refuses_skill_consolidate_task_kind_on_tampered_content_and_disallowed_paths_or_modes(
    ) {
        // 1. Tampered content after review, with REAL `pr_watch::watch_open_prs` updating
        //    `run.published_head` to the tampered tip before Land Queue verifies.
        let h = setup_policy_harness().await;
        let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-tampered";
        let (reviewed_head, reviewed_tree, reviewed_patch) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base),
            &[("AGENTS.md", "# Reviewed guidance\n", None)],
            &[],
            "feat: reviewed skills",
        );
        let run_id = seed_linked_run(
            &h,
            280,
            branch,
            &base,
            &reviewed_head,
            &reviewed_tree,
            Some(&reviewed_head),
            &reviewed_patch,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        let (tampered_head, _, _) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base),
            &[("AGENTS.md", "# Tampered unreviewed guidance\n", None)],
            &[],
            "feat: tampered skills",
        );
        register_open_pr(&h.github, 280, branch, &tampered_head);
        *h.github.head_sha.lock().unwrap() = tampered_head.clone();
        order_up_controller::pr_watch::watch_open_prs(
            &h.db,
            h.github.as_ref(),
            h.tracker.as_ref(),
            &h.controller.config().load_registry(),
            &h.controller.config().owner,
            OffsetDateTime::now_utc(),
        )
        .await
        .unwrap();
        let watched_run =
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            watched_run.published_head.as_deref(),
            Some(tampered_head.as_str()),
            "pr_watch must persist the tampered head into published_head"
        );
        queue_pr(&h, 280).await;
        h.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_refused_as_ordinary(&h, 280, "tampered_after_real_pr_watch").await;
        close_writer(h.writer).await;

        // 2. Whitespace-only tampering across rebase: same `git patch-id --stable`, different
        //    reconstructed tree SHA -> must fail closed via exact merge-tree verification.
        let h_ws = setup_policy_harness().await;
        let base_ws = git_stdout(&h_ws.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch_ws = "order-up/skills-whitespace";
        let (orig_ws_head, orig_ws_tree, orig_ws_patch) = push_multi_file_commit(
            &h_ws.bare_repo,
            branch_ws,
            Some(&base_ws),
            &[("AGENTS.md", "# Guidance\nKeep gates clean.\n", None)],
            &[],
            "feat: reviewed guidance",
        );
        let run_ws_id = seed_linked_run(
            &h_ws,
            284,
            branch_ws,
            &base_ws,
            &orig_ws_head,
            &orig_ws_tree,
            Some(&orig_ws_head),
            &orig_ws_patch,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        let moved_ws_main = push_file_commit(
            &h_ws.bare_repo,
            "main",
            None,
            "WS_MAIN.md",
            "main moved\n",
            "docs: move main",
        );
        let (ws_tampered_head, _, ws_tampered_patch) = push_multi_file_commit(
            &h_ws.bare_repo,
            branch_ws,
            Some(&moved_ws_main),
            &[("AGENTS.md", "# Guidance   \nKeep gates clean.   \n", None)],
            &[],
            "feat: whitespace-tampered rebase",
        );
        assert_eq!(
            ws_tampered_patch, orig_ws_patch,
            "fixture must produce an identical git patch-id --stable so tree reconstruction is proven"
        );
        register_open_pr(&h_ws.github, 284, branch_ws, &ws_tampered_head);
        *h_ws.github.head_sha.lock().unwrap() = ws_tampered_head.clone();
        order_up_controller::pr_watch::watch_open_prs(
            &h_ws.db,
            h_ws.github.as_ref(),
            h_ws.tracker.as_ref(),
            &h_ws.controller.config().load_registry(),
            &h_ws.controller.config().owner,
            OffsetDateTime::now_utc(),
        )
        .await
        .unwrap();
        assert_eq!(
            h_ws.db
                .read_handle()
                .run_by_id(&run_ws_id)
                .await
                .unwrap()
                .unwrap()
                .published_head
                .as_deref(),
            Some(ws_tampered_head.as_str())
        );
        queue_pr(&h_ws, 284).await;
        h_ws.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_refused_as_ordinary(&h_ws, 284, "whitespace_tampered_rebased").await;
        close_writer(h_ws.writer).await;

        // 3. Missing candidate bundle on an already-rebased PR where `run.head` is no longer
        //    present in the repo -> exact reconstruction unavailable -> fails closed.
        let h_nobundle = setup_policy_harness().await;
        let base_nb = git_stdout(&h_nobundle.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch_nb = "order-up/skills-missing-bundle";
        let (orig_nb_head, orig_nb_tree, orig_nb_patch) = push_multi_file_commit(
            &h_nobundle.bare_repo,
            branch_nb,
            Some(&base_nb),
            &[("AGENTS.md", "# Missing bundle test\n", None)],
            &[],
            "feat: missing bundle",
        );
        let mid_nb_main = push_file_commit(
            &h_nobundle.bare_repo,
            "main",
            None,
            "NB_MAIN.md",
            "mid\n",
            "docs: mid main",
        );
        let rebased_nb = rebase_branch_in_bare(&h_nobundle.bare_repo, branch_nb, &mid_nb_main);
        seed_linked_run_with_pr_url(
            &h_nobundle,
            "https://github.com/example/demo/pull/285",
            285,
            branch_nb,
            &base_nb,
            &orig_nb_head,
            &orig_nb_tree,
            Some(&rebased_nb),
            &orig_nb_patch,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
            false, // omit candidate bundle
        )
        .await;
        register_open_pr(&h_nobundle.github, 285, branch_nb, &rebased_nb);
        queue_pr(&h_nobundle, 285).await;
        h_nobundle
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_refused_as_ordinary(&h_nobundle, 285, "missing_candidate_bundle").await;
        close_writer(h_nobundle.writer).await;

        // 4. Unreviewed skill file rename -> fails closed.
        let h_ren = setup_policy_harness().await;
        let base_ren = git_stdout(&h_ren.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch_ren = "order-up/skills-unreviewed-rename";
        let (rev_ren_head, rev_ren_tree, rev_ren_patch) = push_multi_file_commit(
            &h_ren.bare_repo,
            branch_ren,
            Some(&base_ren),
            &[(".agents/skills/a/SKILL.md", "# Skill A\n", None)],
            &[],
            "feat: add skill A",
        );
        let (unrev_ren_head, _, _) = push_multi_file_commit(
            &h_ren.bare_repo,
            branch_ren,
            Some(&base_ren),
            &[(".agents/skills/b/SKILL.md", "# Skill A\n", None)],
            &[],
            "feat: unreviewed rename to B",
        );
        seed_linked_run(
            &h_ren,
            286,
            branch_ren,
            &base_ren,
            &rev_ren_head,
            &rev_ren_tree,
            Some(&unrev_ren_head),
            &rev_ren_patch,
            &[".agents/skills/a/SKILL.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h_ren.github, 286, branch_ren, &unrev_ren_head);
        queue_pr(&h_ren, 286).await;
        h_ren
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_refused_as_ordinary(&h_ren, 286, "unreviewed_skill_rename").await;
        close_writer(h_ren.writer).await;

        // 5. Disallowed path (.order-up.toml) -> fails closed even with matching change_identity.
        let h2 = setup_policy_harness().await;
        let base2 = git_stdout(&h2.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch2 = "order-up/skills-bad-path";
        let (bad_head, bad_tree, bad_patch) = push_multi_file_commit(
            &h2.bare_repo,
            branch2,
            Some(&base2),
            &[
                ("AGENTS.md", "# Guidance\n", None),
                (".order-up.toml", "# tampered policy\n", None),
            ],
            &[],
            "feat: bad path",
        );
        seed_linked_run(
            &h2,
            281,
            branch2,
            &base2,
            &bad_head,
            &bad_tree,
            Some(&bad_head),
            &bad_patch,
            &["AGENTS.md", ".order-up.toml"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h2.github, 281, branch2, &bad_head);
        queue_pr(&h2, 281).await;
        h2.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_refused_as_ordinary(&h2, 281, "disallowed_path").await;
        close_writer(h2.writer).await;

        // 6. Disallowed executable mode (100755) on AGENTS.md -> fails closed.
        let h3 = setup_policy_harness().await;
        let base3 = git_stdout(&h3.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch3 = "order-up/skills-exec-mode";
        let (exec_head, exec_tree, exec_patch) = push_multi_file_commit(
            &h3.bare_repo,
            branch3,
            Some(&base3),
            &[("AGENTS.md", "# Executable guidance\n", Some(0o755))],
            &[],
            "feat: exec mode",
        );
        seed_linked_run(
            &h3,
            282,
            branch3,
            &base3,
            &exec_head,
            &exec_tree,
            Some(&exec_head),
            &exec_patch,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h3.github, 282, branch3, &exec_head);
        queue_pr(&h3, 282).await;
        h3.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_refused_as_ordinary(&h3, 282, "executable_mode").await;
        close_writer(h3.writer).await;

        // 7. Disallowed symlink mode (120000) under .agents/skills/ -> fails closed.
        let h4 = setup_policy_harness().await;
        let base4 = git_stdout(&h4.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch4 = "order-up/skills-symlink";
        let (sym_head, sym_tree, sym_patch) = push_multi_file_commit(
            &h4.bare_repo,
            branch4,
            Some(&base4),
            &[],
            &[(".agents/skills/evil/SKILL.md", "/etc/passwd")],
            "feat: symlink mode",
        );
        seed_linked_run(
            &h4,
            283,
            branch4,
            &base4,
            &sym_head,
            &sym_tree,
            Some(&sym_head),
            &sym_patch,
            &[".agents/skills/evil/SKILL.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h4.github, 283, branch4, &sym_head);
        queue_pr(&h4, 283).await;
        h4.controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_refused_as_ordinary(&h4, 283, "symlink_mode").await;
        close_writer(h4.writer).await;
    }

    #[tokio::test]
    async fn land_queue_refuses_skill_consolidate_task_kind_on_stale_mismatched_or_ambiguous_bindings(
    ) {
        let cases: &[(&str, u64)] = &[
            ("unreviewed_identity", 290),
            ("carried_review_identity", 301),
            ("stale_profile_hash", 291),
            ("mismatched_spec_target", 292),
            ("wrong_branch", 293),
            ("stale_published_head", 294),
            ("cancelled_run", 295),
            ("non_pr_open_stage", 296),
            ("ambiguous_competing_pr_open", 297),
            ("normalized_url_supersession", 298),
            ("fork_cross_repository", 299),
            ("live_head_branch_renamed", 300),
        ];

        for &(label, pr_num) in cases {
            let h = setup_policy_harness().await;
            let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
            let branch = format!("order-up/skills-{pr_num}");
            let (head, tree, patch_id) = push_multi_file_commit(
                &h.bare_repo,
                &branch,
                Some(&base),
                &[("AGENTS.md", "# Guidance\n", None)],
                &[],
                "feat: skills",
            );
            let spec = if label == "mismatched_spec_target" {
                skill_task_spec("other-target")
            } else {
                skill_task_spec("demo")
            };
            let run_branch = if label == "wrong_branch" {
                "order-up/skills-other"
            } else {
                branch.as_str()
            };
            let stale_sha = "f".repeat(40);
            let pub_head = if label == "stale_published_head" {
                Some(stale_sha.as_str())
            } else {
                Some(head.as_str())
            };
            let profile_override = (label == "stale_profile_hash").then(|| "0".repeat(64));
            let review_passed = label != "unreviewed_identity";
            let stage = match label {
                "cancelled_run" => "cancelled",
                "non_pr_open_stage" => "needs_you",
                _ => "pr_open",
            };

            let first_run_id = seed_linked_run(
                &h,
                pr_num,
                run_branch,
                &base,
                &head,
                &tree,
                pub_head,
                &patch_id,
                &["AGENTS.md"],
                Some(spec),
                stage,
                profile_override,
                review_passed,
            )
            .await;

            if label == "carried_review_identity" {
                let row =
                    h.db.read_handle()
                        .run_by_id(&first_run_id)
                        .await
                        .unwrap()
                        .unwrap();
                h.db.mark_change_identity_reviewed(
                    order_up_db::MarkChangeIdentityReviewedRequest {
                        run_id: first_run_id.clone(),
                        attempt: row.attempt,
                        head: head.clone(),
                        review_detail: json!({
                            "assignment_version": 1,
                            "role": "review",
                            "carried_review_from_head": "1".repeat(40),
                            "carried_review_from_attempt": 1,
                            "patch_id": patch_id,
                            "prior_review_detail": "{\"verdict\":\"pass\"}",
                        })
                        .to_string(),
                    },
                )
                .await
                .unwrap();
            }

            if label == "ambiguous_competing_pr_open" {
                seed_linked_run(
                    &h,
                    pr_num,
                    &branch,
                    &base,
                    &head,
                    &tree,
                    Some(&head),
                    &patch_id,
                    &["AGENTS.md"],
                    Some(skill_task_spec("demo")),
                    "pr_open",
                    None,
                    true,
                )
                .await;
            }

            if label == "normalized_url_supersession" {
                // Newer non-skill run linked to the SAME canonical PR using mixed-case repo
                // and trailing slash: must supersede `first_run_id` even when the queue entry
                // was explicitly bound to `first_run_id`.
                let variant_url = format!("https://github.com/EXAMPLE/Demo/pull/{pr_num}/");
                seed_linked_run_with_pr_url(
                    &h,
                    &variant_url,
                    pr_num,
                    &branch,
                    &base,
                    &head,
                    &tree,
                    Some(&head),
                    &patch_id,
                    &["AGENTS.md"],
                    Some(json!({"inputs": {"kind": "implement", "target_id": "demo"}})),
                    "done",
                    None,
                    true,
                    false,
                )
                .await;
            }

            register_open_pr(&h.github, pr_num, &branch, &head);
            if label == "fork_cross_repository" {
                h.github
                    .landing_prs
                    .lock()
                    .unwrap()
                    .get_mut(&pr_num)
                    .unwrap()
                    .is_cross_repository = Some(true);
            }

            if label == "normalized_url_supersession" {
                // Force queue entry to reference the superseded first_run_id directly so
                // canonical supersession in `resolve_trusted_skill_consolidate_task_kind`
                // is exercised even if enqueue happened before the newer run arrived.
                h.db.enqueue_land_pr(order_up_db::EnqueueLandRequest {
                    repository: "example/demo".into(),
                    target_id: "demo".into(),
                    pr_number: pr_num,
                    pr_url: format!("https://github.com/example/demo/pull/{pr_num}"),
                    branch: branch.clone(),
                    base_branch: "main".into(),
                    queued_head: head.clone(),
                    patch_id: None,
                    run_id: Some(first_run_id),
                    queued_by: "owner".into(),
                    depends_on_pr: None,
                })
                .await
                .unwrap();
            } else {
                queue_pr(&h, pr_num).await;
            }

            if label == "live_head_branch_renamed" {
                // Rename live PR branch on GitHub after enqueue (Squash strategy allows
                // advance_entry through; skill-consolidate resolver must still refuse).
                let renamed_branch = "order-up/skills-renamed-live";
                git_cmd(
                    &h.bare_repo,
                    &["update-ref", &format!("refs/heads/{renamed_branch}"), &head],
                );
                h.github
                    .landing_prs
                    .lock()
                    .unwrap()
                    .get_mut(&pr_num)
                    .unwrap()
                    .head_ref_name = renamed_branch.to_owned();
            }

            h.controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
            assert_refused_as_ordinary(&h, pr_num, label).await;
            close_writer(h.writer).await;
        }
    }

    #[tokio::test]
    async fn land_queue_isolates_skill_consolidate_from_mixed_batches_and_speculative_lanes() {
        // Order 1 (batch_size=2): [ordinary PR #310, skill-consolidate PR #311].
        let h = setup_harness_with_land_config(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::enforcing_integrity_policy(),
            None,
            2,
            1,
        )
        .await;
        let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let ord_head = push_file_commit(
            &h.bare_repo,
            "feat/ordinary-310",
            Some(&base),
            "src/ordinary.rs",
            "pub fn ord() {}\n",
            "feat: ordinary",
        );
        let skill_branch = "order-up/skills-311";
        let (skill_head, skill_tree, skill_patch) = push_multi_file_commit(
            &h.bare_repo,
            skill_branch,
            Some(&base),
            &[("AGENTS.md", "# Guidance 311\n", None)],
            &[],
            "feat: skills 311",
        );
        seed_linked_run(
            &h,
            311,
            skill_branch,
            &base,
            &skill_head,
            &skill_tree,
            Some(&skill_head),
            &skill_patch,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h.github, 310, "feat/ordinary-310", &ord_head);
        register_open_pr(&h.github, 311, skill_branch, &skill_head);
        queue_pr(&h, 310).await;
        queue_pr(&h, 311).await;

        let r1 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r1.land_merged, 1, "ordinary PR must land alone first");
        assert_eq!(land_entry(&h, 310).await.state, LandQueueState::Merged);
        assert_eq!(land_entry(&h, 311).await.state, LandQueueState::Queued);
        let kinds_t1 = h.verifier.task_kinds.lock().unwrap().clone();
        assert!(!kinds_t1.is_empty() && kinds_t1.iter().all(Option::is_none));
        h.verifier.task_kinds.lock().unwrap().clear();

        let r2 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r2.land_merged, 1, "skill PR must land alone second");
        assert_eq!(land_entry(&h, 311).await.state, LandQueueState::Merged);
        let kinds_t2 = h.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds_t2.is_empty()
                && kinds_t2
                    .iter()
                    .all(|k| k.as_deref() == Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK))
        );
        assert!(h
            .db
            .read_handle()
            .list_verification_receipts(Some("example/demo"), None, Some(311), 10)
            .await
            .unwrap()
            .is_empty());
        close_writer(h.writer).await;

        // Order 2 (speculative_lanes=2): [skill-consolidate PR #312, ordinary PR #313] AND
        // Order 3 (speculative_lanes=2): [ordinary PR #314, skill-consolidate PR #315].
        // Neither may form a speculative train across the skill-consolidate barrier.
        for (skill_first, skill_pr, ord_pr) in [(true, 312u64, 313u64), (false, 315u64, 314u64)] {
            let hs = setup_harness_with_land_config(
                CoderBehavior::AddFeatureAndTest,
                MockVerifier::enforcing_integrity_policy(),
                None,
                1,
                2,
            )
            .await;
            let base_s = git_stdout(&hs.bare_repo, &["rev-parse", "refs/heads/main"]);
            let sb = format!("order-up/skills-{skill_pr}");
            let (sh, st, sp) = push_multi_file_commit(
                &hs.bare_repo,
                &sb,
                Some(&base_s),
                &[("AGENTS.md", "# Guidance spec\n", None)],
                &[],
                "feat: skills spec",
            );
            let ob = format!("feat/ordinary-{ord_pr}");
            let oh = push_file_commit(
                &hs.bare_repo,
                &ob,
                Some(&base_s),
                "src/spec_ord.rs",
                "pub fn spec_ord() {}\n",
                "feat: spec ordinary",
            );
            seed_linked_run(
                &hs,
                skill_pr,
                &sb,
                &base_s,
                &sh,
                &st,
                Some(&sh),
                &sp,
                &["AGENTS.md"],
                Some(skill_task_spec("demo")),
                "pr_open",
                None,
                true,
            )
            .await;
            register_open_pr(&hs.github, skill_pr, &sb, &sh);
            register_open_pr(&hs.github, ord_pr, &ob, &oh);
            if skill_first {
                queue_pr(&hs, skill_pr).await;
                queue_pr(&hs, ord_pr).await;
            } else {
                queue_pr(&hs, ord_pr).await;
                queue_pr(&hs, skill_pr).await;
            }

            let rt1 = hs
                .controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
            assert_eq!(rt1.land_merged, 1);
            let lanes = hs
                .db
                .read_handle()
                .list_speculative_lanes(Some("example/demo"), None, false, 20)
                .await
                .unwrap();
            assert!(
                lanes.is_empty(),
                "skill-consolidate barrier must prevent speculative train scheduling: {lanes:?}"
            );
            if skill_first {
                assert_eq!(
                    land_entry(&hs, skill_pr).await.state,
                    LandQueueState::Merged
                );
                assert_eq!(land_entry(&hs, ord_pr).await.state, LandQueueState::Queued);
            } else {
                assert_eq!(land_entry(&hs, ord_pr).await.state, LandQueueState::Merged);
                assert_eq!(
                    land_entry(&hs, skill_pr).await.state,
                    LandQueueState::Queued
                );
            }
            hs.verifier.task_kinds.lock().unwrap().clear();

            let rt2 = hs
                .controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
            assert_eq!(rt2.land_merged, 1);
            assert_eq!(
                land_entry(&hs, skill_pr).await.state,
                LandQueueState::Merged
            );
            assert_eq!(land_entry(&hs, ord_pr).await.state, LandQueueState::Merged);
            close_writer(hs.writer).await;
        }

        // Protected-path speculative lane promotion guard: even if a matching Passed
        // speculative lane exists in DB for a protected-path PR, advance_entry MUST
        // invalidate it and run fresh verification (never promoting speculative reuse).
        let hp = setup_policy_harness().await;
        let base_p = git_stdout(&hp.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch_p = "order-up/skills-spec-promo";
        let (head_p, tree_p, patch_p) = push_multi_file_commit(
            &hp.bare_repo,
            branch_p,
            Some(&base_p),
            &[("AGENTS.md", "# No speculative reuse\n", None)],
            &[],
            "feat: skills no spec promo",
        );
        seed_linked_run(
            &hp,
            316,
            branch_p,
            &base_p,
            &head_p,
            &tree_p,
            Some(&head_p),
            &patch_p,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&hp.github, 316, branch_p, &head_p);
        queue_pr(&hp, 316).await;
        let entry_p = land_entry(&hp, 316).await;
        let manifest_policy_hash = order_up_controller::stages::plan_from_repo_with_fallback(
            &TokioCommandRunner::new(),
            &hp.bare_repo,
            &base_p,
            None,
            None,
        )
        .await
        .unwrap()
        .hash;
        hp.db
            .update_land_queue_state(order_up_db::UpdateLandQueueStateRequest {
                id: entry_p.id,
                state: LandQueueState::Verifying,
                rebased_head: None,
                patch_id: None,
                reason: Some("seeding speculative lane".into()),
                failing_checks: None,
                batch_id: None,
                failure_card: None,
            })
            .await
            .unwrap();
        let lane_id = hp
            .db
            .record_speculative_lane(order_up_db::RecordSpeculativeLaneRequest {
                train_id: "train-316".into(),
                entry_id: entry_p.id,
                repository: "example/demo".into(),
                pr_number: 316,
                lane_index: 1,
                base_sha: base_p.clone(),
                queued_head: head_p.clone(),
                speculative_head: head_p.clone(),
                speculative_tree: tree_p.clone(),
                policy_hash: manifest_policy_hash,
                predecessor_entry_ids: Vec::new(),
                detail: "pre-seeded passed speculative lane".into(),
            })
            .await
            .unwrap()
            .unwrap();
        hp.db
            .update_speculative_lane_state(lane_id, SpeculativeLaneState::Passed, "passed".into())
            .await
            .unwrap();
        hp.db
            .update_land_queue_state(order_up_db::UpdateLandQueueStateRequest {
                id: entry_p.id,
                state: LandQueueState::Queued,
                rebased_head: None,
                patch_id: None,
                reason: Some("ready for speculative promotion check".into()),
                failing_checks: None,
                batch_id: None,
                failure_card: None,
            })
            .await
            .unwrap();

        let rp = hp
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(rp.land_merged, 1);
        assert!(
            !hp.verifier.calls.lock().unwrap().is_empty(),
            "protected-path PR must run fresh verification instead of promoting speculative lane"
        );
        let lanes_after = hp
            .db
            .read_handle()
            .list_speculative_lanes(Some("example/demo"), Some("train-316"), false, 10)
            .await
            .unwrap();
        assert_eq!(lanes_after.len(), 1);
        assert_eq!(
            lanes_after[0].state,
            SpeculativeLaneState::Invalidated,
            "speculative lane for protected paths must be invalidated, not promoted"
        );
        close_writer(hp.writer).await;
    }

    #[tokio::test]
    async fn land_queue_revalidates_skill_consolidate_provenance_before_consuming_pass() {
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let h = setup_harness_with_land_config(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::enforcing_integrity_policy()
                .with_verification_gate(Arc::clone(&started), Arc::clone(&release)),
            None,
            1,
            1,
        )
        .await;
        let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-toctou";
        let (head, tree, patch_id) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base),
            &[("AGENTS.md", "# TOCTOU test\n", None)],
            &[],
            "feat: toctou skills",
        );
        let run_id = seed_linked_run(
            &h,
            320,
            branch,
            &base,
            &head,
            &tree,
            Some(&head),
            &patch_id,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h.github, 320, branch, &head);
        queue_pr(&h, 320).await;

        let (report, ()) = tokio::join!(
            async {
                h.controller
                    .run_tick(CancellationToken::new(), true)
                    .await
                    .unwrap()
            },
            async {
                // Wait until the verifier is actively inside `Verification` with `skill-consolidate`.
                tokio::time::timeout(Duration::from_secs(10), started.notified())
                    .await
                    .expect("verifier must start verification phase");
                // Mutate authoritative provenance mid-flight (move run out of `pr_open`), then let verifier pass.
                h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
                    run_id: run_id.clone(),
                    stage: Some("cancelled".into()),
                    ..Default::default()
                })
                .await
                .unwrap();
                release.notify_one();
            }
        );
        assert_eq!(report.land_merged, 0, "drifted pass must never merge");
        assert_eq!(report.land_dequeued, 1, "drifted pass must dequeue");
        let entry = land_entry(&h, 320).await;
        assert_eq!(entry.state, LandQueueState::Dequeued);
        assert!(
            entry.reason.contains("POLICY_REFUSAL"),
            "expected POLICY_REFUSAL on mid-verification drift, got: {}",
            entry.reason
        );
        assert!(
            h.github.statuses.lock().unwrap().is_empty(),
            "must never post green commit status after rejected pass"
        );
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn land_queue_preserves_skill_consolidate_across_three_base_advances_with_watcher() {
        let h = setup_policy_harness().await;
        let base0 = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-three-advances";
        let (h0, tree0, patch0) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base0),
            &[("AGENTS.md", "# Three base advances\n", None)],
            &[],
            "feat: skills three advances",
        );
        let run_id = seed_linked_run(
            &h,
            321,
            branch,
            &base0,
            &h0,
            &tree0,
            Some(&h0),
            &patch0,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h.github, 321, branch, &h0);
        // First base advance + two BaseMoved merge refusals force three rebase cycles.
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "ADV1.md",
            "advance 1\n",
            "docs: base advance 1",
        );
        for _ in 0..2 {
            h.github
                .merge_script
                .lock()
                .unwrap()
                .push_back(Box::new(|| {
                    Some(AdapterError::conflict(
                        Some(409),
                        "Base branch was modified. Review and try the merge again.",
                    ))
                }));
        }
        queue_pr(&h, 321).await;

        let r1 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r1.land_merged, 0);
        assert_eq!(r1.land_dequeued, 0);
        let entry1 = land_entry(&h, 321).await;
        assert_eq!(entry1.state, LandQueueState::Queued);
        let h1 = entry1
            .rebased_head
            .clone()
            .expect("first rebase must persist rebased_head H1");
        assert_ne!(h1, h0);

        // Real `pr_watch` observes H1 on GitHub and updates `run.published_head = H1`.
        *h.github.head_sha.lock().unwrap() = h1.clone();
        order_up_controller::pr_watch::watch_open_prs(
            &h.db,
            h.github.as_ref(),
            h.tracker.as_ref(),
            &h.controller.config().load_registry(),
            &h.controller.config().owner,
            OffsetDateTime::now_utc(),
        )
        .await
        .unwrap();
        assert_eq!(
            h.db.read_handle()
                .run_by_id(&run_id)
                .await
                .unwrap()
                .unwrap()
                .published_head
                .as_deref(),
            Some(h1.as_str())
        );

        // Second base advance produces H2 (still hits BaseMoved); `published_head` stays H1.
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "ADV2.md",
            "advance 2\n",
            "docs: base advance 2",
        );
        h.verifier.task_kinds.lock().unwrap().clear();
        let r2 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r2.land_merged, 0);
        assert_eq!(r2.land_dequeued, 0);
        let entry2 = land_entry(&h, 321).await;
        assert_eq!(entry2.state, LandQueueState::Queued);
        let h2 = entry2
            .rebased_head
            .clone()
            .expect("second rebase must persist rebased_head H2");
        assert_ne!(h2, h1);
        let kinds2 = h.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds2.is_empty()
                && kinds2
                    .iter()
                    .all(|k| k.as_deref() == Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK))
        );

        // Third base advance produces H3 while `queued_head` is H0, `published_head` is still
        // intermediate H1, and `entry.rebased_head` is H2. Bounded controller-head history
        // must still recognize H1, propagate `skill-consolidate`, merge, and clean up settings.
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "ADV3.md",
            "advance 3\n",
            "docs: base advance 3",
        );
        h.verifier.task_kinds.lock().unwrap().clear();
        let r3 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r3.land_merged, 1, "third rebase cycle must merge cleanly");
        assert_eq!(r3.land_dequeued, 0);
        let final_entry = land_entry(&h, 321).await;
        assert_eq!(final_entry.state, LandQueueState::Merged);
        let kinds3 = h.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds3.is_empty()
                && kinds3
                    .iter()
                    .all(|k| k.as_deref() == Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK)),
            "third rebase with earlier watcher published_head H1 must keep skill-consolidate: {kinds3:?}"
        );
        assert!(
            h.db.setting_value(&format!("land_controller_heads:{}", final_entry.id))
                .await
                .unwrap()
                .is_none(),
            "terminal Merged state must clean up land_controller_heads"
        );
        assert!(
            h.db.setting_value(&format!(
                "land_skill_verification_binding:{}",
                final_entry.id
            ))
            .await
            .unwrap()
            .is_none(),
            "terminal Merged state must clean up land_skill_verification_binding"
        );
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn land_queue_refuses_skill_consolidate_merge_when_provenance_drifts_during_waiting_checks(
    ) {
        // Default target profile uses MergeMode::Manual; prove WaitingChecks merge admission
        // revalidates the persisted skill-consolidate binding even in Manual mode.
        let h = setup_policy_harness().await;
        let base = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-wait-drift";
        let (head, tree, patch_id) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base),
            &[("AGENTS.md", "# WaitingChecks drift\n", None)],
            &[],
            "feat: skills waiting checks drift",
        );
        let run_id = seed_linked_run(
            &h,
            322,
            branch,
            &base,
            &head,
            &tree,
            Some(&head),
            &patch_id,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h.github, 322, branch, &head);
        h.github
            .landing_prs
            .lock()
            .unwrap()
            .get_mut(&322)
            .unwrap()
            .checks
            .pending = 1;
        queue_pr(&h, 322).await;

        // Tick 1: verifies with skill-consolidate and parks in WaitingChecks while CI is pending.
        let r1 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r1.land_merged, 0);
        assert_eq!(r1.land_dequeued, 0);
        assert_eq!(
            land_entry(&h, 322).await.state,
            LandQueueState::WaitingChecks
        );
        assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 0);

        // While waiting for checks, cancel the linked run and finish CI green.
        h.db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: run_id.clone(),
            stage: Some("cancelled".into()),
            ..Default::default()
        })
        .await
        .unwrap();
        h.github
            .landing_prs
            .lock()
            .unwrap()
            .get_mut(&322)
            .unwrap()
            .checks
            .pending = 0;

        // Tick 2: merge admission must detect the drifted binding and refuse before calling merge_pr.
        let r2 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(
            r2.land_merged, 0,
            "drifted waiting skill PR must never merge"
        );
        assert_eq!(r2.land_dequeued, 1, "drifted waiting skill PR must dequeue");
        assert_eq!(
            h.github.merge_attempts.load(Ordering::SeqCst),
            0,
            "merge_pr must never be invoked when skill provenance drifted during WaitingChecks"
        );
        let entry2 = land_entry(&h, 322).await;
        assert_eq!(entry2.state, LandQueueState::Dequeued);
        assert!(
            entry2.reason.contains("POLICY_REFUSAL"),
            "expected POLICY_REFUSAL on WaitingChecks drift, got: {}",
            entry2.reason
        );
        assert!(
            h.db.setting_value(&format!("land_skill_verification_binding:{}", entry2.id))
                .await
                .unwrap()
                .is_none(),
            "terminal Dequeued state must clean up land_skill_verification_binding"
        );
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn land_queue_requeues_waiting_skill_consolidate_when_base_moves_before_merge() {
        let h = setup_policy_harness().await;
        let base0 = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-wait-base-drift";
        let (head, tree, patch_id) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base0),
            &[("AGENTS.md", "# Waiting base drift\n", None)],
            &[],
            "feat: skills waiting base drift",
        );
        seed_linked_run(
            &h,
            323,
            branch,
            &base0,
            &head,
            &tree,
            Some(&head),
            &patch_id,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h.github, 323, branch, &head);
        h.github
            .landing_prs
            .lock()
            .unwrap()
            .get_mut(&323)
            .unwrap()
            .checks
            .pending = 1;
        queue_pr(&h, 323).await;

        // Tick 1: verifies on base0 and waits for pending checks.
        let r1 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r1.land_merged, 0);
        assert_eq!(
            land_entry(&h, 323).await.state,
            LandQueueState::WaitingChecks
        );

        // While waiting, target `main` advances and CI turns green.
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "WAIT_BASE_MOVED.md",
            "moved while waiting\n",
            "docs: move main while waiting",
        );
        h.github
            .landing_prs
            .lock()
            .unwrap()
            .get_mut(&323)
            .unwrap()
            .checks
            .pending = 0;

        // Tick 2: Forge admission must detect base drift vs persisted `binding.base_sha`,
        // refuse to merge stale verification, and return the entry to `Queued`.
        let r2 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r2.land_merged, 0, "stale base must never merge");
        assert_eq!(r2.land_dequeued, 0);
        assert_eq!(
            h.github.merge_attempts.load(Ordering::SeqCst),
            0,
            "merge_pr must not be called when target base moved while waiting"
        );
        let entry_requeued = land_entry(&h, 323).await;
        assert_eq!(entry_requeued.state, LandQueueState::Queued);
        assert!(
            h.db.setting_value(&format!(
                "land_skill_verification_binding:{}",
                entry_requeued.id
            ))
            .await
            .unwrap()
            .is_none(),
            "old verification binding must be cleared after transitioning back to Queued"
        );

        // Tick 3: rebases onto moved main, re-verifies fresh with skill-consolidate, and merges.
        h.verifier.task_kinds.lock().unwrap().clear();
        let r3 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r3.land_merged, 1);
        assert_eq!(land_entry(&h, 323).await.state, LandQueueState::Merged);
        assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 1);
        let kinds3 = h.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds3.is_empty()
                && kinds3
                    .iter()
                    .all(|k| k.as_deref() == Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK))
        );
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn land_queue_propagates_skill_consolidate_on_fast_forward_rebase_and_merge() {
        let h = setup_harness_with_config(
            CoderBehavior::AddFeatureAndTest,
            MockVerifier::enforcing_integrity_policy(),
            None,
            1,
            1,
            0,
            |config| {
                let path = config.projects_file.as_ref().unwrap();
                let mut text = std::fs::read_to_string(path).unwrap();
                text.push_str("land = 'fast-forward'\n");
                std::fs::write(path, text).unwrap();
                std::fs::create_dir_all(&config.state).unwrap();
                let key = config.state.join("ff-sign-key");
                assert!(Command::new("ssh-keygen")
                    .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                    .arg(&key)
                    .status()
                    .unwrap()
                    .success());
                config.signing_key = Some(key);
            },
        )
        .await;
        let base0 = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-ff";
        let (source_head, source_tree, source_patch) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base0),
            &[("AGENTS.md", "# Fast-forward skill guidance\n", None)],
            &[],
            "feat: skills fast-forward",
        );
        seed_linked_run(
            &h,
            324,
            branch,
            &base0,
            &source_head,
            &source_tree,
            Some(&source_head),
            &source_patch,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        // Move main so fast_forward::prepare builds a NEW candidate commit (`head != source_head`).
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "FF_MAIN.md",
            "ff base moved\n",
            "docs: move main for ff",
        );
        register_open_pr(&h.github, 324, branch, &source_head);
        queue_pr(&h, 324).await;

        // Tick 1: fast_forward::prepare verifies the rebased candidate with skill-consolidate,
        // publishes the new candidate SHA to the PR branch, and enters WaitingChecks.
        let r1 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r1.land_merged, 0);
        let entry1 = land_entry(&h, 324).await;
        assert_eq!(
            r1.land_dequeued, 0,
            "fast-forward tick 1 unexpectedly dequeued: {}",
            entry1.reason
        );
        assert_eq!(entry1.state, LandQueueState::WaitingChecks);
        let published_ff_head = entry1
            .rebased_head
            .clone()
            .expect("fast-forward prepare must persist published candidate head");
        assert_ne!(
            published_ff_head, source_head,
            "fast-forward candidate must differ from pre-rebase source head"
        );
        let kinds1 = h.verifier.task_kinds.lock().unwrap().clone();
        assert!(
            !kinds1.is_empty()
                && kinds1
                    .iter()
                    .all(|k| k.as_deref() == Some(order_up_core::lessons::SKILL_CONSOLIDATE_TASK)),
            "fast-forward verification must propagate skill-consolidate: {kinds1:?}"
        );

        // Tick 2: WaitingChecks admission must accept the published verified candidate SHA
        // (even though `published_ff_head != source_head` and `run.published_head` is still
        // `source_head`), fast-forward `main` to `published_ff_head`, and clean up settings.
        let r2 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(
            r2.land_merged, 1,
            "fast-forward admission must land verified skill PR"
        );
        assert_eq!(r2.land_dequeued, 0);
        let entry2 = land_entry(&h, 324).await;
        assert_eq!(entry2.state, LandQueueState::Merged);
        assert_eq!(
            git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]),
            published_ff_head,
            "main must fast-forward to exact verified candidate SHA"
        );
        assert!(
            h.db.setting_value(&format!("land_skill_verification_binding:{}", entry2.id))
                .await
                .unwrap()
                .is_none(),
            "terminal fast-forward merge must clean up land_skill_verification_binding"
        );
        assert!(
            h.db.setting_value(&format!("land_controller_heads:{}", entry2.id))
                .await
                .unwrap()
                .is_none(),
            "terminal fast-forward merge must clean up land_controller_heads"
        );
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn land_queue_exhausts_repeated_waiting_skill_consolidate_base_drift_at_limit() {
        let h = setup_policy_harness().await;
        let base0 = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-drift-exhaust";
        let (head, tree, patch_id) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base0),
            &[("AGENTS.md", "# Bounded drift exhaustion\n", None)],
            &[],
            "feat: skills bounded drift",
        );
        seed_linked_run(
            &h,
            325,
            branch,
            &base0,
            &head,
            &tree,
            Some(&head),
            &patch_id,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h.github, 325, branch, &head);
        queue_pr(&h, 325).await;

        // Repeat admission-time base drift `MAX_BASE_ADVANCES + 1` (6) times:
        // first 5 must requeue via bounded recovery accounting; the 6th must exhaust and dequeue.
        for cycle in 1..=6u32 {
            h.github
                .landing_prs
                .lock()
                .unwrap()
                .get_mut(&325)
                .unwrap()
                .checks
                .pending = 1;
            let r_wait = h
                .controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
            assert_eq!(r_wait.land_merged, 0);
            assert_eq!(r_wait.land_dequeued, 0);
            assert_eq!(
                land_entry(&h, 325).await.state,
                LandQueueState::WaitingChecks,
                "cycle {cycle}: must park in WaitingChecks"
            );

            push_file_commit(
                &h.bare_repo,
                "main",
                None,
                &format!("EXHAUST_DRIFT_{cycle}.md"),
                &format!("drift {cycle}\n"),
                &format!("docs: drift {cycle}"),
            );
            h.github
                .landing_prs
                .lock()
                .unwrap()
                .get_mut(&325)
                .unwrap()
                .checks
                .pending = 0;

            let r_adm = h
                .controller
                .run_tick(CancellationToken::new(), true)
                .await
                .unwrap();
            assert_eq!(r_adm.land_merged, 0);
            assert_eq!(h.github.merge_attempts.load(Ordering::SeqCst), 0);
            let e = land_entry(&h, 325).await;
            if cycle <= 5 {
                assert_eq!(
                    e.state,
                    LandQueueState::Queued,
                    "cycle {cycle}/5 must requeue under MAX_BASE_ADVANCES budget: {}",
                    e.reason
                );
                assert_eq!(r_adm.land_dequeued, 0);
            } else {
                assert_eq!(
                    e.state,
                    LandQueueState::Dequeued,
                    "cycle 6 must exhaust MAX_BASE_ADVANCES and dequeue: {}",
                    e.reason
                );
                assert_eq!(r_adm.land_dequeued, 1);
                assert!(
                    h.db.setting_value(&format!("land_skill_verification_binding:{}", e.id))
                        .await
                        .unwrap()
                        .is_none(),
                    "exhausted dequeue must clean up land_skill_verification_binding"
                );
                assert!(
                    h.db.setting_value(&format!("land_controller_heads:{}", e.id))
                        .await
                        .unwrap()
                        .is_none(),
                    "exhausted dequeue must clean up land_controller_heads"
                );
            }
        }
        close_writer(h.writer).await;
    }

    #[tokio::test]
    async fn land_queue_cleans_transient_state_when_skill_pr_merged_externally() {
        let h = setup_policy_harness().await;
        let base0 = git_stdout(&h.bare_repo, &["rev-parse", "refs/heads/main"]);
        let branch = "order-up/skills-external-merge";
        let (h0, tree0, patch0) = push_multi_file_commit(
            &h.bare_repo,
            branch,
            Some(&base0),
            &[("AGENTS.md", "# External merge cleanup\n", None)],
            &[],
            "feat: skills external merge",
        );
        seed_linked_run(
            &h,
            326,
            branch,
            &base0,
            &h0,
            &tree0,
            Some(&h0),
            &patch0,
            &["AGENTS.md"],
            Some(skill_task_spec("demo")),
            "pr_open",
            None,
            true,
        )
        .await;
        register_open_pr(&h.github, 326, branch, &h0);
        // Move main + trigger BaseMoved once so `land_controller_heads` is populated and
        // entry sits in `Queued`, then mark the PR as already merged externally on GitHub.
        push_file_commit(
            &h.bare_repo,
            "main",
            None,
            "EXT_MAIN.md",
            "ext main\n",
            "docs: ext main",
        );
        h.github
            .merge_script
            .lock()
            .unwrap()
            .push_back(Box::new(|| {
                Some(AdapterError::conflict(
                    Some(409),
                    "Base branch was modified. Review and try the merge again.",
                ))
            }));
        queue_pr(&h, 326).await;

        let r1 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r1.land_merged, 0);
        let e1 = land_entry(&h, 326).await;
        assert_eq!(e1.state, LandQueueState::Queued);
        assert!(
            h.db.setting_value(&format!("land_controller_heads:{}", e1.id))
                .await
                .unwrap()
                .is_some(),
            "controller head history must be populated after first rebase"
        );

        // Mark PR as already merged externally on GitHub and tick `advance_entry`.
        h.github
            .landing_prs
            .lock()
            .unwrap()
            .get_mut(&326)
            .unwrap()
            .state = PullRequestState::Merged;
        let r2 = h
            .controller
            .run_tick(CancellationToken::new(), true)
            .await
            .unwrap();
        assert_eq!(r2.land_merged, 1);
        let e2 = land_entry(&h, 326).await;
        assert_eq!(e2.state, LandQueueState::Merged);
        assert!(
            h.db.setting_value(&format!("land_controller_heads:{}", e2.id))
                .await
                .unwrap()
                .is_none(),
            "externally merged PR must clean up land_controller_heads"
        );
        assert!(
            h.db.setting_value(&format!("land_skill_verification_binding:{}", e2.id))
                .await
                .unwrap()
                .is_none(),
            "externally merged PR must clean up land_skill_verification_binding"
        );
        close_writer(h.writer).await;
    }
}
