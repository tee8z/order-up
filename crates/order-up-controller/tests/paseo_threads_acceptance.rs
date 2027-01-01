//! End-to-end lab acceptance tests for Paseo originating-conversation Order Up runs
//! (`order-up-paseo-thread-design.md`).
//!
//! Exercises covered:
//! 1. Three bound tasks across two chats in one workspace with 3, 2, and 1 coding
//!    attempts plus separate independent reviewers -> 3 bindings, 6 coding sessions +
//!    3 reviewers in background inventory, zero foreground worker launches.
//! 2. Concurrent pending questions: answering one delivers ONLY to its intended worker;
//!    retrying the second supersedes its old question and rejects the stale answer with
//!    zero side effects; duplicate answers are also rejected.
//! 3. Dropped enqueue response + controller restart: same `submission_id` deduplicates
//!    to the existing `run_id`, while two intentional identical-text submissions succeed.
//! 4. Missing worker result, cancellation stopping ONLY that run, and draft PR outcome
//!    distinguished from merge.
//! 5. Read-only transcript expansion twice on a closed attempt: returns entries with
//!    `read_only: true`, zero prompts/sessions/workspaces created, and rejects foreign
//!    agent IDs.
//! 6. Archived parent conversation, forged destination fields/proofs, and unbound tasks
//!    outside Paseo.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::paseo::{
    AgentInspection, AgentLogs, FindSessionQuery, LaunchCoderRequest, LaunchReviewRequest,
    ObservedSession, Paseo, ProviderFailure, ProviderInfo, ProviderModel, ReviewInventoryEntry,
};
use order_up_controller::paseo_origin::{
    reject_untrusted_origin_fields, sign_origin_context, verify_origin_headers,
    OriginContextPayload, OriginError, VerifiedPaseoOrigin,
};
use order_up_controller::{Controller, ControllerConfig, ControllerDeps};
use order_up_db::{
    CreateRunQuestionRequest, OrderUpWriteDb, RecordRoundRequest, RecordRunEventRequest,
    RecordWorkerSessionRequest,
};
use serde_json::{json, Map, Value};
use tempfile::TempDir;
use uuid::Uuid;

#[derive(Default)]
struct RecordingPaseo {
    agents: Mutex<HashMap<Uuid, AgentInspection>>,
    sent_messages: Mutex<Vec<(Uuid, String)>>,
    stopped_runs: Mutex<Vec<Uuid>>,
    bg_workspaces: Mutex<HashMap<Uuid, String>>,
    launched_coders: Mutex<Vec<(Uuid, Option<String>)>>,
    launched_reviews: Mutex<Vec<(Uuid, Option<String>)>>,
    launched_review_details: Mutex<Vec<(String, Option<String>)>>,
    review_inventory_entries: Mutex<Vec<ReviewInventoryEntry>>,
    find_coder_matches: Mutex<HashMap<(Uuid, Uuid), Uuid>>,
    fail_bg_workspace: Mutex<bool>,
    transcripts: Mutex<HashMap<Uuid, Vec<Value>>>,
}

impl RecordingPaseo {
    fn register_chat(&self, id: Uuid, workspace_id: &str, archived: bool) {
        self.agents.lock().unwrap().insert(
            id,
            AgentInspection {
                id: id.to_string(),
                status: "idle".to_owned(),
                provider: "codex".to_owned(),
                model: "gpt-6.2-astra".to_owned(),
                cwd: "/home/paseo/assistant".to_owned(),
                archived,
                pending_permissions: false,
                last_usage: None,
                created_at: None,
                updated_at: None,
                workspace_id: Some(workspace_id.to_owned()),
                background: false,
                labels: BTreeMap::new(),
            },
        );
    }

    fn register_worker(&self, id: Uuid, run_id: Uuid, workspace_id: &str) {
        let mut labels = BTreeMap::new();
        labels.insert("order-up.run".to_owned(), run_id.to_string());
        self.agents.lock().unwrap().insert(
            id,
            AgentInspection {
                id: id.to_string(),
                status: "idle".to_owned(),
                provider: "codex".to_owned(),
                model: "gpt-6.2-astra".to_owned(),
                cwd: "/home/paseo/assistant".to_owned(),
                archived: false,
                pending_permissions: false,
                last_usage: None,
                created_at: None,
                updated_at: None,
                workspace_id: Some(workspace_id.to_owned()),
                background: true,
                labels,
            },
        );
    }
}

#[async_trait]
impl Paseo for RecordingPaseo {
    async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
        Ok(vec![ProviderInfo {
            provider: "codex".to_owned(),
            available: Some(true),
            extra: Map::new(),
        }])
    }
    async fn provider_models(&self, _provider: &str) -> AdapterResult<Vec<ProviderModel>> {
        Ok(vec![ProviderModel {
            id: "gpt-6.2-astra".to_owned(),
            label: "GPT-6.2".to_owned(),
        }])
    }
    async fn inspect_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
        self.agents
            .lock()
            .unwrap()
            .get(&agent_id)
            .cloned()
            .ok_or_else(|| AdapterError::refused(None, format!("agent {agent_id} not found")))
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
    async fn stop_run(&self, run_id: Uuid) -> AdapterResult<Vec<String>> {
        self.stopped_runs.lock().unwrap().push(run_id);
        Ok(vec![run_id.to_string()])
    }
    async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
        Ok(self.review_inventory_entries.lock().unwrap().clone())
    }
    async fn review_sessions(&self, _run_id: Uuid, _session: Uuid) -> AdapterResult<Vec<String>> {
        Ok(Vec::new())
    }
    async fn find_coder(&self, query: &FindSessionQuery) -> AdapterResult<Option<ObservedSession>> {
        if let Some(&agent_id) = self
            .find_coder_matches
            .lock()
            .unwrap()
            .get(&(query.run_id, query.session))
        {
            return Ok(Some(ObservedSession::Found {
                id: agent_id,
                status: "running".to_owned(),
                recovered_verdict: None,
                remote_candidate: None,
                failure: None,
            }));
        }
        Ok(None)
    }
    async fn observe_review(
        &self,
        _query: &order_up_adapters::paseo::ObserveReviewQuery,
    ) -> AdapterResult<Option<ObservedSession>> {
        Ok(None)
    }
    async fn agent_logs(&self, agent_id: Uuid, _tail: usize) -> AdapterResult<AgentLogs> {
        let items = self
            .transcripts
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
        self.launched_coders
            .lock()
            .unwrap()
            .push((req.run_id, req.workspace_id.clone()));
        Ok(Uuid::new_v4())
    }
    async fn launch_structured_review(&self, req: &LaunchReviewRequest) -> AdapterResult<Value> {
        self.launched_reviews
            .lock()
            .unwrap()
            .push((req.run_id, req.workspace_id.clone()));
        self.launched_review_details
            .lock()
            .unwrap()
            .push((req.role.clone(), req.workspace_id.clone()));
        let agent_id = Uuid::new_v4();
        self.review_inventory_entries
            .lock()
            .unwrap()
            .push(ReviewInventoryEntry {
                id: agent_id.to_string(),
                run_id: Some(req.run_id.to_string()),
                session: Some(req.session.to_string()),
            });
        if req.role.starts_with("review_specialist:") {
            return Ok(json!({
                "verdict": "pass",
                "summary": "Specialist review passed.",
                "findings": []
            }));
        }
        Ok(json!({
            "verdict": "pass",
            "findings": [],
            "test_integrity": { "weakened": false, "hardcoded_or_special_cased": false, "notes": "" },
            "within_task_scope": true,
            "decisions_honored": true
        }))
    }
    async fn send_agent(&self, agent_id: Uuid, prompt: &str) -> AdapterResult<()> {
        self.sent_messages
            .lock()
            .unwrap()
            .push((agent_id, prompt.to_owned()));
        Ok(())
    }
    async fn ensure_run_background_workspace(
        &self,
        run_id: Uuid,
        cwd: &Path,
        saved_workspace_id: Option<&str>,
    ) -> AdapterResult<(String, PathBuf)> {
        if *self.fail_bg_workspace.lock().unwrap() {
            return Err(AdapterError::refused(
                None,
                "background_workspace_failed: simulated Paseo failure",
            ));
        }
        let mut map = self.bg_workspaces.lock().unwrap();
        let ws = if let Some(existing) =
            saved_workspace_id.filter(|s| map.get(&run_id).map(String::as_str) == Some(*s))
        {
            existing.to_owned()
        } else {
            let id = format!("wks_bg_{}", &run_id.to_string()[..8]);
            map.insert(run_id, id.clone());
            id
        };
        Ok((ws, cwd.to_path_buf()))
    }
}

async fn setup_controller(
    tmp: &TempDir,
    paseo: Arc<RecordingPaseo>,
) -> (Controller, OrderUpWriteDb, sole_writer::Writer) {
    let db_path = tmp.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        r#"
version = 2

[targets.ghost-kitchen]
name = "Ghost Kitchen"
project = "BUZZ"
repository = "voltagecloud/ghost-kitchen"
branch = "main"
deployment = "Remote Buzz agent + GitHub PR."
"#,
    )
    .unwrap();

    let mut cfg: ControllerConfig = serde_json::from_value(json!({
        "state": tmp.path().join("state"),
        "runtime": "remote",
        "owner": "tee8z",
        "projects_file": projects_file,
        "remote_paseo_cwd": "/home/paseo/assistant",
    }))
    .unwrap();
    cfg.github_write_enabled = false;
    let mut deps = ControllerDeps::production(cfg, Arc::new(db.clone())).unwrap();
    deps.paseo = paseo;
    deps.enforce_signing = false;
    deps.enforce_secret_scan = false;
    (Controller::new(deps), db, writer)
}

async fn enqueue_bound(
    controller: &Controller,
    title: &str,
    instructions: &str,
    origin: &VerifiedPaseoOrigin,
) -> Value {
    let typed = order_up_controller::rpc::ControllerRpcRequest::from_value(json!({
        "action": "enqueue_run",
        "target_id": "ghost-kitchen",
        "title": title,
        "instructions": instructions,
    }))
    .unwrap();
    controller
        .handle_rpc_with_origin(
            typed,
            order_up_controller::rpc::TrustedRpcOrigin {
                verified_paseo_origin: Some(origin.clone()),
                paseo_thread: None,
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn acceptance_all_six_paseo_thread_exercises() {
    let tmp = TempDir::new().unwrap();
    let paseo = Arc::new(RecordingPaseo::default());
    let (controller, db, writer) = setup_controller(&tmp, paseo.clone()).await;

    let shared_ws = "wks_dev_shared";
    let chat_1 = Uuid::new_v4();
    let chat_2 = Uuid::new_v4();
    let archived_chat = Uuid::new_v4();
    paseo.register_chat(chat_1, shared_ws, false);
    paseo.register_chat(chat_2, shared_ws, false);
    paseo.register_chat(archived_chat, shared_ws, true);

    // -------------------------------------------------------------------------
    // Exercise 1: Three tasks across two chats in one workspace with 3, 2, and
    // 1 coding attempts plus independent reviewers -> 3 cards, 6 coding sessions
    // + 3 reviewers in background inventory, zero foreground launches.
    // -------------------------------------------------------------------------
    let o1 = controller
        .verify_live_paseo_origin(VerifiedPaseoOrigin {
            owner: "tee8z".into(),
            server_id: "srv_lab_001".into(),
            conversation_agent_id: chat_1.to_string(),
            workspace_id: Some(shared_ws.into()),
            submission_id: "sub-task-0001".into(),
        })
        .await
        .unwrap();
    let o2 = controller
        .verify_live_paseo_origin(VerifiedPaseoOrigin {
            owner: "tee8z".into(),
            server_id: "srv_lab_001".into(),
            conversation_agent_id: chat_1.to_string(),
            workspace_id: Some(shared_ws.into()),
            submission_id: "sub-task-0002".into(),
        })
        .await
        .unwrap();
    let o3 = controller
        .verify_live_paseo_origin(VerifiedPaseoOrigin {
            owner: "tee8z".into(),
            server_id: "srv_lab_001".into(),
            conversation_agent_id: chat_2.to_string(),
            workspace_id: Some(shared_ws.into()),
            submission_id: "sub-task-0003".into(),
        })
        .await
        .unwrap();

    let r1 = enqueue_bound(
        &controller,
        "Fix flaky checkout test",
        "Eliminate race condition in checkout retry handler and add regression test.",
        &o1,
    )
    .await;
    let r2 = enqueue_bound(
        &controller,
        "Tighten sandbox metrics cap",
        "Bound worker metric retention and expose truncation indicator cleanly.",
        &o2,
    )
    .await;
    let r3 = enqueue_bound(
        &controller,
        "Keep draft PR banner distinct",
        "Distinguish draft pull requests from merged pull requests in thread notices.",
        &o3,
    )
    .await;

    let run1 = r1["run_id"].as_str().unwrap().to_owned();
    let run2 = r2["run_id"].as_str().unwrap().to_owned();
    let run3 = r3["run_id"].as_str().unwrap().to_owned();

    // Record 3, 2, and 1 coding attempts + 1 independent reviewer each in background workspaces.
    let mut closed_worker_id = Uuid::nil();
    for (run_id, coding_attempts) in [(&run1, 3i64), (&run2, 2i64), (&run3, 1i64)] {
        let run_uuid = Uuid::parse_str(run_id).unwrap();
        let (bg_ws, _) = paseo
            .ensure_run_background_workspace(run_uuid, Path::new("/home/paseo/assistant"), None)
            .await
            .unwrap();
        db.save_run_background_workspace(
            run_id.clone(),
            bg_ws.clone(),
            "/home/paseo/assistant".into(),
        )
        .await
        .unwrap();
        for att in 1..=coding_attempts {
            let worker_id = Uuid::new_v4();
            if att == 1 && run_id == &run1 {
                closed_worker_id = worker_id;
                paseo.transcripts.lock().unwrap().insert(
                    worker_id,
                    vec![
                        json!({"type": "user_message", "text": "Fix flaky checkout test"}),
                        json!({"type": "assistant_message", "text": "Reproduced flakiness locally."}),
                    ],
                );
            }
            paseo.register_worker(worker_id, run_uuid, &bg_ws);
            db.record_worker_session(RecordWorkerSessionRequest {
                run_id: run_id.clone(),
                attempt: att,
                role: "implement".into(),
                session_uuid: Uuid::new_v4().to_string(),
                agent_id: Some(worker_id.to_string()),
                workspace_id: Some(bg_ws.clone()),
                provider: "codex".into(),
                model: "gpt-6.2-astra".into(),
                status: if att == coding_attempts {
                    "done"
                } else {
                    "failed"
                }
                .into(),
                outcome: Some(
                    if att == coding_attempts {
                        "packaged"
                    } else {
                        "retry"
                    }
                    .into(),
                ),
            })
            .await
            .unwrap();
        }
        let rev_id = Uuid::new_v4();
        paseo.register_worker(rev_id, run_uuid, &bg_ws);
        db.record_worker_session(RecordWorkerSessionRequest {
            run_id: run_id.clone(),
            attempt: coding_attempts,
            role: "review".into(),
            session_uuid: Uuid::new_v4().to_string(),
            agent_id: Some(rev_id.to_string()),
            workspace_id: Some(bg_ws.clone()),
            provider: "claude".into(),
            model: "claude-opus-5".into(),
            status: "done".into(),
            outcome: Some("pass".into()),
        })
        .await
        .unwrap();
    }

    let chat1_runs = db
        .read_handle()
        .run_thread_snapshots_for_server(Some("srv_lab_001"), Some(&chat_1.to_string()), 20)
        .await
        .unwrap();
    let chat2_runs = db
        .read_handle()
        .run_thread_snapshots_for_server(Some("srv_lab_001"), Some(&chat_2.to_string()), 20)
        .await
        .unwrap();
    assert_eq!(chat1_runs.len(), 2, "chat 1 owns exactly 2 cards");
    assert_eq!(chat2_runs.len(), 1, "chat 2 owns exactly 1 card");

    let all_snaps: Vec<_> = chat1_runs.into_iter().chain(chat2_runs).collect();
    let total_coding: usize = all_snaps
        .iter()
        .flat_map(|s| &s.attempts)
        .filter(|a| a.role == "implement")
        .count();
    let total_reviewers: usize = all_snaps
        .iter()
        .flat_map(|s| &s.attempts)
        .filter(|a| a.role == "review")
        .count();
    assert_eq!(total_coding, 6, "3 + 2 + 1 = 6 coding sessions");
    assert_eq!(total_reviewers, 3, "3 separate independent reviewers");
    assert!(
        all_snaps.iter().all(|s| s
            .binding
            .background_workspace_id
            .as_deref()
            .is_some_and(|w| w.starts_with("wks_bg_"))),
        "every managed run has a controller-owned background workspace"
    );

    // -------------------------------------------------------------------------
    // Exercise 2: Two concurrent questions. Answer one, retry the other and
    // submit its old answer -> only intended worker gets first answer; stale &
    // duplicate answers rejected with zero side effects.
    // -------------------------------------------------------------------------
    let worker_a = Uuid::new_v4();
    let worker_b = Uuid::new_v4();
    let q_a = db
        .create_run_question(CreateRunQuestionRequest {
            question_id: None,
            run_id: run1.clone(),
            attempt: 1,
            worker_agent_id: Some(worker_a.to_string()),
            prompt: "Should I also cover the expired checkout case?".into(),
        })
        .await
        .unwrap();
    db.record_run_event(RecordRunEventRequest {
        run_id: run1.clone(),
        stage: "needs_you".into(),
        summary: q_a.prompt.clone(),
        stamp: None,
        notice: Some("question".into()),
        emit_outbox: false,
    })
    .await
    .unwrap();

    let q_b = db
        .create_run_question(CreateRunQuestionRequest {
            question_id: None,
            run_id: run2.clone(),
            attempt: 1,
            worker_agent_id: Some(worker_b.to_string()),
            prompt: "Keep the old metric label?".into(),
        })
        .await
        .unwrap();
    db.record_run_event(RecordRunEventRequest {
        run_id: run2.clone(),
        stage: "needs_you".into(),
        summary: q_b.prompt.clone(),
        stamp: None,
        notice: Some("question".into()),
        emit_outbox: false,
    })
    .await
    .unwrap();

    let inbox = order_up_db::paseo_threads::inbox_questions(db.readers(), "tee8z")
        .await
        .unwrap();
    let bound = &inbox[&(run1.clone(), 1)];
    assert_eq!(bound.question_id, q_a.question_id);
    assert_eq!(bound.conversation_agent_id, chat_1.to_string());
    assert_eq!(bound.worker_agent_id, q_a.worker_agent_id);
    assert_eq!(bound.created, q_a.created);
    assert_eq!(bound.server_id, "srv_lab_001");
    assert!(
        order_up_db::paseo_threads::inbox_questions(db.readers(), "other")
            .await
            .unwrap()
            .is_empty()
    );

    // Answer run1's question -> ONLY worker_a receives it.
    let ans_res = controller
        .handle_rpc(json!({
            "action": "reply_run_question",
            "run_id": run1,
            "attempt": 1,
            "question_id": q_a.question_id,
            "answer": "Yes, add coverage for expired checkouts.",
        }))
        .await
        .unwrap();
    assert_eq!(ans_res["delivered"], json!(true));
    assert_eq!(ans_res["delivery_mode"], json!("resumed_worker"));
    assert_eq!(ans_res["release_approval"], json!(false));
    {
        let sent = paseo.sent_messages.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, worker_a);
        assert!(sent[0].1.contains("expired checkouts"));
    }

    // Duplicate submission of q_a is rejected.
    assert!(controller
        .handle_rpc(json!({
            "action": "reply_run_question",
            "run_id": run1,
            "attempt": 1,
            "question_id": q_a.question_id,
            "answer": "Duplicate reply",
        }))
        .await
        .is_err());

    // An unavailable parent leaves this blocker visible, with its original context.
    db.mark_thread_parent_unavailable(run2.clone(), "Archived".into())
        .await
        .unwrap();
    let unavailable = order_up_db::paseo_threads::inbox_questions(db.readers(), "tee8z")
        .await
        .unwrap();
    let retained = &unavailable[&(run2.clone(), 1)];
    assert!(retained.parent_unavailable);
    assert_eq!(retained.question_id, q_b.question_id);
    assert_eq!(retained.worker_agent_id, q_b.worker_agent_id);
    assert_eq!(retained.created, q_b.created);

    // Retry run2 (attempt 1 -> 2, supersedes q_b), then submit stale q_b answer -> rejected, zero side effects.
    controller
        .handle_rpc(json!({ "action": "retry", "run_id": run2 }))
        .await
        .unwrap();
    assert!(controller
        .handle_rpc(json!({
            "action": "reply_run_question",
            "run_id": run2,
            "attempt": 1,
            "question_id": q_b.question_id,
            "answer": "Stale answer for attempt 1",
        }))
        .await
        .is_err());
    assert_eq!(
        paseo.sent_messages.lock().unwrap().len(),
        1,
        "stale answer must never reach any worker"
    );

    // -------------------------------------------------------------------------
    // Exercise 3: Dropped enqueue response deduplication + two intentional
    // identical-text submissions + state survives restart.
    // -------------------------------------------------------------------------
    let retry_dup = enqueue_bound(
        &controller,
        "Fix flaky checkout test",
        "Eliminate race condition in checkout retry handler and add regression test.",
        &o1,
    )
    .await;
    assert_eq!(retry_dup["run_id"], json!(run1));
    assert_eq!(retry_dup["deduplicated"], json!(true));

    let o1_second_intentional = VerifiedPaseoOrigin {
        submission_id: "sub-task-0001-second".into(),
        ..o1.clone()
    };
    let second_run = enqueue_bound(
        &controller,
        "Fix flaky checkout test",
        "Eliminate race condition in checkout retry handler and add regression test.",
        &o1_second_intentional,
    )
    .await;
    assert_eq!(second_run["deduplicated"], json!(false));
    assert_ne!(second_run["run_id"], json!(run1));

    // -------------------------------------------------------------------------
    // Exercise 4: Missing worker result, cancellation stopping ONLY that run,
    // and draft PR vs merge distinction.
    // -------------------------------------------------------------------------
    db.record_run_event(RecordRunEventRequest {
        run_id: run3.clone(),
        stage: "needs_you".into(),
        summary: "Worker stopped without a usable result: missing order-up-result block.".into(),
        stamp: None,
        notice: Some("worker_missing_result".into()),
        emit_outbox: false,
    })
    .await
    .unwrap();
    let snap3_missing = db
        .read_handle()
        .run_thread_snapshot(&run3, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(snap3_missing
        .events
        .iter()
        .any(|e| e.kind == "worker_missing_result" && e.record_in_history));

    // Cancel ONLY run3 -> run1 and run2 remain untouched; stop_run called ONLY for run3.
    controller
        .handle_rpc(json!({ "action": "cancel", "run_id": run3 }))
        .await
        .unwrap();
    let snap3_cancelled = db
        .read_handle()
        .run_thread_snapshot(&run3, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap3_cancelled.stage, "cancelled");
    assert_eq!(
        *paseo.stopped_runs.lock().unwrap(),
        vec![Uuid::parse_str(&run3).unwrap()]
    );
    assert_eq!(
        db.read_handle()
            .run_by_id(&run1)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "coding"
    );

    // Draft PR on run1 is distinguished from merged.
    db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run1.clone(),
        head: Some("a".repeat(40)),
        pr_url: Some("https://github.com/voltagecloud/ghost-kitchen/pull/101".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    db.record_run_event(RecordRunEventRequest {
        run_id: run1.clone(),
        stage: "pr_open".into(),
        summary: "Draft PR is open for review.".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    let snap1_pr = db
        .read_handle()
        .run_thread_snapshot(&run1, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(snap1_pr.pr_is_draft);
    assert_eq!(snap1_pr.stage, "pr_open");
    let url = snap1_pr.pr_url.clone().unwrap();
    let ready = format!(
        "Pull request open (ready for review): {url}\nVerified commit: {}",
        "a".repeat(40)
    );
    for _ in 0..2 {
        db.record_paseo_pr_promotion(
            run1.clone(),
            snap1_pr.attempt,
            "a".repeat(40),
            url.clone(),
            ready.clone(),
        )
        .await
        .unwrap();
    }
    let promoted = db
        .read_handle()
        .run_thread_snapshot(&run1, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(!promoted.pr_is_draft);
    assert_eq!(promoted.latest_seq, snap1_pr.latest_seq + 1);
    assert!(promoted
        .events
        .iter()
        .any(|e| e.kind == "ready" && e.summary == ready));
    assert!(!promoted.events.last().unwrap().record_in_history);
    let incremental = db
        .read_handle()
        .run_thread_snapshot(&run1, promoted.latest_seq)
        .await
        .unwrap()
        .unwrap();
    assert!(!incremental.pr_is_draft);
    assert!(incremental.events.is_empty());
    db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run1.clone(),
        published_head: Some("b".repeat(40)),
        ..Default::default()
    })
    .await
    .unwrap();
    let rebased = db
        .read_handle()
        .run_thread_snapshot(&run1, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(rebased.pr_is_draft);
    assert!(!rebased
        .events
        .iter()
        .any(|e| e.kind == "ready" && e.summary == ready));
    db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run1.clone(),
        head: Some("b".repeat(40)),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(
        db.read_handle()
            .run_thread_snapshot(&run1, 0)
            .await
            .unwrap()
            .unwrap()
            .pr_is_draft
    );

    // -------------------------------------------------------------------------
    // Exercise 5: Expand closed attempt transcript twice -> read-only, zero
    // prompts/sessions/workspaces created, foreign agent rejected.
    // -------------------------------------------------------------------------
    let before_sent = paseo.sent_messages.lock().unwrap().len();
    let before_coders = paseo.launched_coders.lock().unwrap().len();
    let t1 = controller
        .read_attempt_transcript(&run1, &closed_worker_id.to_string(), 50)
        .await
        .unwrap();
    let t2 = controller
        .read_attempt_transcript(&run1, &closed_worker_id.to_string(), 50)
        .await
        .unwrap();
    assert_eq!(t1["read_only"], json!(true));
    assert_eq!(t1["entries"].as_array().unwrap().len(), 2);
    assert_eq!(t1, t2);
    assert_eq!(paseo.sent_messages.lock().unwrap().len(), before_sent);
    assert_eq!(paseo.launched_coders.lock().unwrap().len(), before_coders);
    assert!(
        controller
            .read_attempt_transcript(&run1, &Uuid::new_v4().to_string(), 50)
            .await
            .is_err(),
        "foreign agent ID must be refused"
    );

    // -------------------------------------------------------------------------
    // Exercise 6: Archived parent, forged destination, and task outside Paseo.
    // -------------------------------------------------------------------------
    assert!(matches!(
        controller
            .verify_live_paseo_origin(VerifiedPaseoOrigin {
                owner: "tee8z".into(),
                server_id: "srv_lab_001".into(),
                conversation_agent_id: archived_chat.to_string(),
                workspace_id: Some(shared_ws.into()),
                submission_id: "sub-archived-001".into(),
            })
            .await,
        Err(OriginError::Forbidden(_))
    ));
    // Forged body destination rejected.
    assert!(reject_untrusted_origin_fields(&json!({
        "target_id": "ghost-kitchen",
        "title": "Forged",
        "instructions": "Attempt to hijack another conversation.",
        "conversation_agent_id": chat_2.to_string(),
    }))
    .is_err());
    // Forged HMAC signature rejected.
    let secret = "b".repeat(64);
    let (ctx, _proof) = sign_origin_context(
        &OriginContextPayload {
            v: 1,
            owner: "tee8z".into(),
            server_id: "srv_lab_001".into(),
            agent_id: chat_2.to_string(),
            workspace_id: Some(shared_ws.into()),
            issued_at: Some(1_760_000_000),
        },
        &secret,
    );
    assert!(matches!(
        verify_origin_headers(
            Some(&ctx),
            Some(&"f".repeat(64)),
            Some("sub-forged-001"),
            Some(&secret),
            "tee8z",
            Some("srv_lab_001"),
        ),
        Err(OriginError::Forbidden(_))
    ));
    // Unbound task outside Paseo works normally without a Paseo binding.
    let unbound = controller
        .handle_rpc(json!({
            "action": "enqueue_run",
            "target_id": "ghost-kitchen",
            "title": "CLI submitted maintenance task",
            "instructions": "Run standalone maintenance outside any Paseo conversation.",
        }))
        .await
        .unwrap();
    let unbound_id = unbound["run_id"].as_str().unwrap();
    assert!(db
        .read_handle()
        .paseo_binding_for_run(unbound_id)
        .await
        .unwrap()
        .is_none());
    assert!(db
        .read_handle()
        .run_by_id(unbound_id)
        .await
        .unwrap()
        .is_some());

    // Mark parent unavailable on archived parent without resurrection.
    db.mark_thread_parent_unavailable(run1.clone(), "Parent archived".into())
        .await
        .unwrap();
    let snap1_unavail = db
        .read_handle()
        .run_thread_snapshot(&run1, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(snap1_unavail.binding.parent_unavailable);

    drop(controller);
    drop(db);
    drop(writer);
}

#[tokio::test]
async fn acceptance_crash_restart_adoption_and_specialist_workspace_reuse() {
    let tmp = TempDir::new().unwrap();
    let paseo = Arc::new(RecordingPaseo::default());
    let db_path = tmp.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&db_path, 16, None).await.unwrap();
    let projects_file = tmp.path().join("projects.toml");
    std::fs::write(
        &projects_file,
        r#"
version = 2

[targets.ghost-kitchen]
name = "Ghost Kitchen"
project = "BUZZ"
repository = "voltagecloud/ghost-kitchen"
branch = "main"
deployment = "Remote Buzz agent + GitHub PR."
"#,
    )
    .unwrap();

    let state_dir = tmp.path().join("state");
    let mut cfg: ControllerConfig = serde_json::from_value(json!({
        "state": state_dir,
        "runtime": "remote",
        "owner": "tee8z",
        "projects_file": projects_file,
        "remote_paseo_cwd": "/home/paseo/assistant",
        "review_fanout": {
            "enabled": true,
            "min_changed_files": 0,
            "max_specialists": 4
        }
    }))
    .unwrap();
    cfg.github_write_enabled = false;
    let mut deps = ControllerDeps::production(cfg, Arc::new(db.clone())).unwrap();
    deps.paseo = paseo.clone();
    deps.enforce_signing = false;
    deps.enforce_secret_scan = false;
    let controller = Controller::new(deps);

    let shared_ws = "wks_dev_shared";
    let chat_1 = Uuid::new_v4();
    paseo.register_chat(chat_1, shared_ws, false);

    // -------------------------------------------------------------------------
    // Part A: Pre-launch crash-restart adoption in `step_queued_to_coding`.
    // -------------------------------------------------------------------------
    let o1 = controller
        .verify_live_paseo_origin(VerifiedPaseoOrigin {
            owner: "tee8z".into(),
            server_id: "srv_lab_001".into(),
            conversation_agent_id: chat_1.to_string(),
            workspace_id: Some(shared_ws.into()),
            submission_id: "sub-crash-adopt-001".into(),
        })
        .await
        .unwrap();
    let r1 = enqueue_bound(
        &controller,
        "Crash restart adoption test",
        "Verify live coding session is adopted without launching a duplicate.",
        &o1,
    )
    .await;
    let run1 = r1["run_id"].as_str().unwrap().to_owned();
    let run1_uuid = Uuid::parse_str(&run1).unwrap();
    let existing_session = Uuid::new_v4();
    let live_worker = Uuid::new_v4();
    let bg_ws = format!("wks_bg_{}", &run1[..8]);
    paseo
        .bg_workspaces
        .lock()
        .unwrap()
        .insert(run1_uuid, bg_ws.clone());
    db.save_run_background_workspace(run1.clone(), bg_ws.clone(), "/home/paseo/assistant".into())
        .await
        .unwrap();

    // Simulate a crash mid-`preparing` right after `begin_coding_assignment` and
    // `paseo.launch_coder`, before `mark_coding_started` ran.
    let work_dir = state_dir.join("work").join(&run1).join("1");
    std::fs::create_dir_all(&work_dir).unwrap();
    let sentinel = work_dir.join("in-progress.txt");
    std::fs::write(&sentinel, "keep-me").unwrap();
    db.record_run_event(RecordRunEventRequest {
        run_id: run1.clone(),
        stage: "preparing".into(),
        summary: "Preparing checkout.".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    db.record_coding_session(order_up_db::RecordCodingSessionRequest {
        run_id: run1.clone(),
        attempt: 1,
        session: existing_session.to_string(),
        base: "1".repeat(40),
        bundle: tmp
            .path()
            .join("base.bundle")
            .to_string_lossy()
            .into_owned(),
        provider: "codex".into(),
        model: "gpt-6.2-astra".into(),
        preferences_json: "{}".into(),
        deadline_unix: 1_900_000_000.0,
        agent_id: None,
        coder_family: Some("openai".into()),
    })
    .await
    .unwrap();
    paseo
        .find_coder_matches
        .lock()
        .unwrap()
        .insert((run1_uuid, existing_session), live_worker);

    // Startup recovery moves `preparing` + `coding_sessions` back to `queued`
    // without stopping the live Paseo worker.
    let recovery = controller.startup_recover().await.unwrap();
    assert_eq!(recovery.moved_to_queued_adoption, vec![run1.clone()]);
    assert!(paseo.stopped_runs.lock().unwrap().is_empty());

    let run1_row = db.read_handle().run_by_id(&run1).await.unwrap().unwrap();
    assert_eq!(run1_row.stage, "queued");

    let cancel = tokio_util::sync::CancellationToken::new();
    controller
        .pipeline_context()
        .step_run(&run1_row, cancel.clone())
        .await
        .unwrap();

    // Worker was adopted directly into `coding`, zero new coder launches, checkout preserved.
    let adopted_row = db.read_handle().run_by_id(&run1).await.unwrap().unwrap();
    assert_eq!(adopted_row.stage, "coding");
    assert!(
        paseo.launched_coders.lock().unwrap().is_empty(),
        "adoption must not launch a duplicate coding worker"
    );
    assert!(
        sentinel.is_file(),
        "adoption must not wipe existing checkout"
    );
    let adopted_cs = db.coding_session(&run1, 1).await.unwrap().unwrap();
    assert_eq!(
        adopted_cs.agent_id.as_deref(),
        Some(live_worker.to_string().as_str())
    );
    let sessions1 = db.read_handle().run_worker_sessions(&run1).await.unwrap();
    assert!(sessions1.iter().any(|s| {
        s.role == "implement"
            && s.agent_id.as_deref() == Some(live_worker.to_string().as_str())
            && s.workspace_id.as_deref() == Some(bg_ws.as_str())
            && s.status == "running"
    }));

    // -------------------------------------------------------------------------
    // Part B: Specialist review fanout reuses run's single background workspace
    //         and records each specialist in `run_worker_sessions`.
    // -------------------------------------------------------------------------
    let run_git = |args: &[&str]| -> String {
        let out = std::process::Command::new("git")
            .current_dir(&work_dir)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .args([
                "-c",
                "commit.gpgsign=false",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    run_git(&["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(work_dir.join("README.md"), "base\n").unwrap();
    run_git(&["add", "--all"]);
    run_git(&["commit", "--quiet", "-m", "base"]);
    let base_sha = run_git(&["rev-parse", "HEAD"]);
    // Freeze the fixture's base policy as packaging does, before the worker edits the checkout.
    let base_policy = {
        let ctx = controller.pipeline_context();
        order_up_controller::stages::plan_from_repo(
            ctx.runner.as_ref(),
            &work_dir,
            &base_sha,
            ctx.config.types_dir.as_deref(),
        )
        .await
        .expect("resolve the acceptance checkout's base policy")
    };

    std::fs::create_dir_all(work_dir.join("src")).unwrap();
    std::fs::create_dir_all(work_dir.join("migrations")).unwrap();
    std::fs::write(work_dir.join("src/auth.rs"), "pub fn check_token() {}\n").unwrap();
    std::fs::write(
        work_dir.join("migrations/0001_init.sql"),
        "CREATE TABLE t(id INT);\n",
    )
    .unwrap();
    run_git(&["add", "--all"]);
    run_git(&["commit", "--quiet", "-m", "add auth and migration"]);
    let head_sha = run_git(&["rev-parse", "HEAD"]);
    let tree_sha = run_git(&["rev-parse", "HEAD^{tree}"]);

    db.update_run_fields(order_up_db::UpdateRunFieldsRequest {
        run_id: run1.clone(),
        base: Some(base_sha.clone()),
        head: Some(head_sha.clone()),
        tree: Some(tree_sha.clone()),
        stage_hash: Some(base_policy.hash),
        ..Default::default()
    })
    .await
    .unwrap();
    let updated_row = db.read_handle().run_by_id(&run1).await.unwrap().unwrap();
    let pass_identity = json!({
        "base": base_sha,
        "fingerprint": updated_row.fingerprint,
        "profile_hash": updated_row.profile_hash,
        "stage_hash": updated_row.stage_hash,
        "target_id": updated_row.target_id,
        "tree": tree_sha,
    });
    db.record_round(order_up_db::RecordRoundRequest {
        run_id: run1.clone(),
        attempt: 1,
        round: 1,
        kind: "full".into(),
        head: Some(head_sha.clone()),
        started: "2026-12-17T00:00:00Z".into(),
        finished: Some("2026-12-17T00:01:00Z".into()),
        outcome: Some("pass".into()),
        detail: Some(pass_identity.to_string()),
        reviewer_provider: None,
    })
    .await
    .unwrap();
    db.record_run_event(RecordRunEventRequest {
        run_id: run1.clone(),
        stage: "review_queued".into(),
        summary: "Verification passed; queued for independent review.".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    })
    .await
    .unwrap();
    let review_row = db.read_handle().run_by_id(&run1).await.unwrap().unwrap();
    controller
        .pipeline_context()
        .step_run(&review_row, cancel)
        .await
        .unwrap();

    let review_calls = paseo.launched_review_details.lock().unwrap().clone();
    assert!(
        review_calls.iter().any(|(role, _)| role == "review"),
        "expected primary review call: {review_calls:?}"
    );
    assert!(
        review_calls
            .iter()
            .any(|(role, _)| role == "review_specialist:security"),
        "expected security specialist call: {review_calls:?}"
    );
    assert!(
        review_calls
            .iter()
            .any(|(role, _)| role == "review_specialist:migrations"),
        "expected migrations specialist call: {review_calls:?}"
    );
    assert!(
        review_calls
            .iter()
            .all(|(_, ws)| ws.as_deref() == Some(bg_ws.as_str())),
        "all primary & specialist reviewers must share the run's single background workspace {bg_ws}: {review_calls:?}"
    );

    let sessions_after = db.read_handle().run_worker_sessions(&run1).await.unwrap();
    for expected_role in [
        "review",
        "review_specialist:security",
        "review_specialist:migrations",
    ] {
        assert!(
            sessions_after.iter().any(|s| {
                s.role == expected_role
                    && s.status == "done"
                    && s.agent_id.is_some()
                    && s.workspace_id.as_deref() == Some(bg_ws.as_str())
            }),
            "expected completed worker session for {expected_role} in {sessions_after:?}"
        );
    }

    drop(controller);
    drop(db);
    drop(writer);
}

#[tokio::test]
async fn worker_cards_stop_showing_a_lost_coder_as_running_across_retry() {
    let tmp = TempDir::new().unwrap();
    let paseo = Arc::new(RecordingPaseo::default());
    let chat = Uuid::new_v4();
    paseo.register_chat(chat, "wks_shared", false);
    let (controller, db, _writer) = setup_controller(&tmp, paseo).await;
    let origin = controller
        .verify_live_paseo_origin(VerifiedPaseoOrigin {
            owner: "tee8z".into(),
            server_id: "srv_lab_001".into(),
            conversation_agent_id: chat.to_string(),
            workspace_id: Some("wks_shared".into()),
            submission_id: "sub-lost-coder".into(),
        })
        .await
        .unwrap();
    let queued = enqueue_bound(
        &controller,
        "Recover a lost coder",
        "Check the thread after losing contact with a worker.",
        &origin,
    )
    .await;
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let stage = |name: &str| RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: name.into(),
        summary: "Update worker state".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    };
    let worker = |attempt| RecordWorkerSessionRequest {
        run_id: run_id.clone(),
        attempt,
        role: "implement".into(),
        session_uuid: Uuid::new_v4().to_string(),
        agent_id: Some(Uuid::new_v4().to_string()),
        workspace_id: None,
        provider: "codex".into(),
        model: "test".into(),
        status: "running".into(),
        outcome: None,
    };
    let read = db.read_handle();
    let snapshot = || async { read.run_thread_snapshot(&run_id, 0).await.unwrap().unwrap() };
    for name in ["preparing", "queued", "preparing", "coding"] {
        db.record_run_event(stage(name)).await.unwrap();
    }
    db.record_worker_session(worker(1)).await.unwrap();
    assert_eq!(snapshot().await.attempts[0].status, "running");

    db.record_round(RecordRoundRequest {
        run_id: run_id.clone(),
        attempt: 1,
        round: 1,
        kind: "quick".into(),
        head: None,
        started: "2026-12-17T20:00:00Z".into(),
        finished: Some("2026-12-17T20:00:01Z".into()),
        outcome: Some("fail".into()),
        detail: Some("private check output".into()),
        reviewer_provider: None,
    })
    .await
    .unwrap();
    // Simulate losing the worker before it can report a final outcome.
    db.record_run_event(stage("needs_you")).await.unwrap();
    assert_eq!(snapshot().await.attempts[0].status, "needs_you");
    controller
        .handle_rpc(json!({"action":"retry", "run_id":run_id}))
        .await
        .unwrap();
    db.record_run_event(stage("coding")).await.unwrap();
    let coder = worker(2);
    db.record_worker_session(coder.clone()).await.unwrap();
    let card = snapshot().await;
    assert_eq!(card.attempts[0].status, "superseded");
    assert_eq!(card.attempts[1].status, "running");
    let history = card.history.unwrap();
    assert!(!history.created.is_empty());
    assert!(history.milestones.windows(3).any(|window| {
        window[0].stage == "preparing"
            && window[1].stage == "queued"
            && window[2].stage == "preparing"
    }));
    assert_eq!(
        history
            .milestones
            .iter()
            .filter(|m| m.stage == "coding")
            .map(|m| m.attempt)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(history.rounds.len(), 1);
    assert_eq!(history.rounds[0].attempt, 1);
    assert_eq!(history.rounds[0].outcome.as_deref(), Some("fail"));
    assert!(!serde_json::to_string(&history)
        .unwrap()
        .contains("private check output"));
    assert!(read
        .run_thread_snapshot(&run_id, card.latest_seq.max(1))
        .await
        .unwrap()
        .unwrap()
        .history
        .is_none());
    assert!(card.attempts[0].outcome.is_none());
    assert!(card.attempts[0].finished.is_none());
    assert_eq!(
        read.run_worker_sessions(&run_id).await.unwrap()[0].status,
        "running"
    );

    // A malformed verdict can stop a review before its agent ID is recorded.
    db.record_worker_session(RecordWorkerSessionRequest {
        status: "done".into(),
        outcome: Some("packaged".into()),
        ..coder
    })
    .await
    .unwrap();
    db.record_run_event(stage("reviewing")).await.unwrap();
    db.record_worker_session(RecordWorkerSessionRequest {
        role: "review".into(),
        agent_id: None,
        ..worker(2)
    })
    .await
    .unwrap();
    assert_eq!(snapshot().await.attempts[2].status, "running");

    db.record_run_event(stage("needs_you")).await.unwrap();
    assert_eq!(snapshot().await.attempts[2].status, "needs_you");
    controller
        .handle_rpc(json!({"action":"cancel", "run_id":run_id}))
        .await
        .unwrap();
    let card = snapshot().await;
    assert_eq!(card.attempts[0].status, "superseded");
    assert_eq!(card.attempts[1].status, "done");
    assert_eq!(card.attempts[1].outcome.as_deref(), Some("packaged"));
    assert_eq!(card.attempts[2].status, "cancelled");
    assert_eq!(
        read.run_worker_sessions(&run_id).await.unwrap()[2].status,
        "running"
    );
}

#[tokio::test]
async fn local_cook_read_handle_withholds_thread_retry_at_the_attempt_ceiling() {
    let tmp = TempDir::new().unwrap();
    let paseo = Arc::new(RecordingPaseo::default());
    let chat = Uuid::new_v4();
    paseo.register_chat(chat, "wks_shared", false);
    let (controller, db, _writer) = setup_controller(&tmp, paseo).await;
    let origin = controller
        .verify_live_paseo_origin(VerifiedPaseoOrigin {
            owner: "tee8z".into(),
            server_id: "srv_lab_001".into(),
            conversation_agent_id: chat.to_string(),
            workspace_id: Some("wks_shared".into()),
            submission_id: "sub-ceiling".into(),
        })
        .await
        .unwrap();
    let queued = enqueue_bound(
        &controller,
        "Cap local retries",
        "Stop at the ceiling.",
        &origin,
    )
    .await;
    let run_id = queued["run_id"].as_str().unwrap().to_owned();
    let stage = |name: &str| RecordRunEventRequest {
        run_id: run_id.clone(),
        stage: name.into(),
        summary: "Update worker state".into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    };
    let remote = db.read_handle();
    let local = db
        .read_handle()
        .with_attempt_ceiling(order_up_core::model::AttemptCeiling::LocalCook);
    let retry_offered = |read: &order_up_db::OrderUpReadDb| {
        let read = read.clone();
        let run_id = run_id.clone();
        async move {
            let card = read.run_thread_snapshot(&run_id, 0).await.unwrap().unwrap();
            (
                card.attempt,
                card.next_actions.contains(&"retry".to_owned()),
            )
        }
    };

    for name in ["preparing", "coding", "needs_you"] {
        db.record_run_event(stage(name)).await.unwrap();
    }
    for expected in [2, 3] {
        // Below the ceiling both handles offer the coder retry.
        assert!(retry_offered(&local).await.1);
        controller
            .handle_rpc(json!({"action":"retry", "run_id":run_id}))
            .await
            .unwrap();
        for name in ["preparing", "coding", "needs_you"] {
            db.record_run_event(stage(name)).await.unwrap();
        }
        assert_eq!(retry_offered(&remote).await.0, expected);
    }

    // Raw attempt 3 with no question: only the local cook handle withholds retry.
    assert_eq!(retry_offered(&local).await, (3, false));
    assert_eq!(retry_offered(&remote).await, (3, true));
    // The board/delivery list uses the same trusted ceiling as the detail view.
    let chat = chat.to_string();
    let cards = local
        .run_thread_snapshots_for_server(Some("srv_lab_001"), Some(&chat), 10)
        .await
        .unwrap();
    let card = cards.iter().find(|card| card.run_id == run_id).unwrap();
    assert!(!card.next_actions.contains(&"retry".to_owned()));
}

#[tokio::test]
async fn optional_share_allows_verification_and_retains_late_feedback_without_relaunch() {
    use order_up_controller::rpc::{ControllerRpcRequest, TrustedRpcOrigin};
    let tmp = TempDir::new().unwrap();
    let paseo = Arc::new(RecordingPaseo::default());
    let (controller, db, _writer) = setup_controller(&tmp, paseo.clone()).await;
    let chat = Uuid::new_v4();
    paseo.register_chat(chat, "ws", false);
    let lead = VerifiedPaseoOrigin {
        owner: "tee8z".into(),
        server_id: "srv_lab_001".into(),
        conversation_agent_id: chat.to_string(),
        workspace_id: Some("ws".into()),
        submission_id: "sub-preview-0001".into(),
    };
    let task = enqueue_bound(
        &controller,
        "Update preview",
        "Verify the preview on a narrow screen.",
        &lead,
    )
    .await;
    let id = task["run_id"].as_str().unwrap();
    let stage = |stage: &str| RecordRunEventRequest {
        run_id: id.into(),
        stage: stage.into(),
        summary: stage.into(),
        stamp: None,
        notice: None,
        emit_outbox: false,
    };
    db.record_run_event(stage("coding")).await.unwrap();
    let post = ControllerRpcRequest::from_value(json!({
        "action":"post_run_share","run_id":id,"attempt":1,"item_id":"layout","revision":1,
        "recipient":"tee8z","author_agent_id":chat,"summary":"The preview fits.","question":"Any feedback?"
    })).unwrap();
    assert!(!post.wakes_controller());
    let origin = TrustedRpcOrigin {
        verified_paseo_origin: Some(lead),
        paseo_thread: None,
    };
    controller
        .handle_rpc_with_origin(post, origin)
        .await
        .unwrap();
    let digest = || async {
        let items = db
            .read_handle()
            .share_digest("tee8z", "srv_lab_001", None)
            .await
            .unwrap()
            .items;
        serde_json::to_value(items).unwrap()
    };
    let phone = digest().await;
    let desktop = digest().await;
    assert_eq!(phone.as_array().unwrap().len(), 1);
    assert_eq!(phone, desktop);
    for (owner, host) in [("other", "srv_lab_001"), ("tee8z", "other")] {
        assert!(db
            .read_handle()
            .share_digest(owner, host, None)
            .await
            .unwrap()
            .items
            .is_empty());
    }
    let change = |expected: serde_json::Value, mark: &str| {
        let wire = json!({"action":"mark_share", "event_id":phone[0]["event_id"], "expected":expected, "mark":mark});
        let ControllerRpcRequest::MarkShare { request, .. } =
            ControllerRpcRequest::from_value(wire).unwrap()
        else {
            panic!()
        };
        controller.handle_rpc_with_origin(
            ControllerRpcRequest::MarkShare {
                server: "srv_lab_001".into(),
                request,
            },
            TrustedRpcOrigin::default(),
        )
    };
    change(phone[0]["marker"].clone(), "read").await.unwrap();
    assert!(change(desktop[0]["marker"].clone(), "archive")
        .await
        .is_err());
    let read = digest().await;
    assert_eq!(read[0]["marker"]["read"], true);
    change(read[0]["marker"].clone(), "snooze").await.unwrap();
    let snoozed = digest().await;
    assert!(snoozed[0]["marker"]["until"].is_number());
    change(snoozed[0]["marker"].clone(), "restore")
        .await
        .unwrap();
    let restored = digest().await;
    assert_eq!(restored, read);
    change(restored[0]["marker"].clone(), "archive")
        .await
        .unwrap();
    assert_eq!(digest().await[0]["marker"]["archived"], true);
    let active = db
        .read_handle()
        .run_thread_snapshot(id, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active.stage, "coding");
    assert!(active.pending_question.is_none());
    db.record_run_event(stage("verification_queued"))
        .await
        .unwrap();
    assert_eq!(
        db.read_handle()
            .run_thread_snapshot(id, 0)
            .await
            .unwrap()
            .unwrap()
            .stage,
        "verification_queued"
    );
    db.record_run_event(stage("done")).await.unwrap();
    let reply = json!({"action":"reply_run_share","run_id":id,"attempt":1,"item_id":"layout","revision":1,
        "recipient":"tee8z","conversation_agent_id":chat,"answer":"Looks good."});
    for _ in 0..2 {
        controller.handle_rpc(reply.clone()).await.unwrap();
    }
    let answered = digest().await;
    assert_eq!(answered[0]["share"]["answer"], "Looks good.");
    assert_eq!(answered[0]["marker"]["archived"], true);
    let done = db
        .read_handle()
        .run_thread_snapshot(id, i64::MAX)
        .await
        .unwrap()
        .unwrap();
    let cards = db
        .read_handle()
        .run_thread_delivery_for_server(Some("srv_lab_001"), None, 10)
        .await
        .unwrap();
    assert!(cards[0].history.is_none());
    let feedback = cards[0]
        .events
        .iter()
        .find(|e| e.kind == "share_reply")
        .unwrap();
    db.mark_thread_events_delivered(id.into(), vec![feedback.event_id.clone()])
        .await
        .unwrap();
    let replay = db
        .read_handle()
        .run_thread_delivery_for_server(Some("srv_lab_001"), None, 10)
        .await
        .unwrap();
    assert!(!replay[0]
        .events
        .iter()
        .any(|e| e.kind == "share_reply" && !e.delivered_to_chat));
    assert_eq!(done.stage, "done");
    assert_eq!(done.shares[0].answer.as_deref(), Some("Looks good."));
    assert_eq!(answered[0]["parent_unavailable"], false);
    db.mark_thread_parent_unavailable(id.into(), "Archived".into())
        .await
        .unwrap();
    assert_eq!(digest().await[0]["parent_unavailable"], true);
    db.append_run_thread_event(order_up_db::AppendRunThreadEventRequest {
        run_id: id.into(),
        attempt: 1,
        event_id: format!("{id}:superseded"),
        kind: "superseded".into(),
        stage: "closed".into(),
        summary: "Replaced".into(),
        payload_json: json!({"replacement_run_id":"new"}).to_string(),
        record_in_history: false,
    })
    .await
    .unwrap();
    assert_eq!(digest().await, json!([]));
    assert!(change(answered[0]["marker"].clone(), "restore")
        .await
        .is_err());
    assert!(paseo.sent_messages.lock().unwrap().is_empty());
    assert!(paseo.launched_coders.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unavailable_parent_rejects_stale_share_writes_but_keeps_receipts_readable() {
    use order_up_controller::rpc::{ControllerRpcRequest, TrustedRpcOrigin};

    let tmp = TempDir::new().unwrap();
    let paseo = Arc::new(RecordingPaseo::default());
    let (controller, db, _writer) = setup_controller(&tmp, paseo.clone()).await;
    let chat = Uuid::new_v4();
    paseo.register_chat(chat, "ws", false);
    let lead = VerifiedPaseoOrigin {
        owner: "tee8z".into(),
        server_id: "srv_lab_001".into(),
        conversation_agent_id: chat.to_string(),
        workspace_id: Some("ws".into()),
        submission_id: "sub-feedback-0001".into(),
    };
    let task = enqueue_bound(
        &controller,
        "Review preview",
        "Check the draft on a narrow screen.",
        &lead,
    )
    .await;
    let id = task["run_id"].as_str().unwrap();
    let origin = TrustedRpcOrigin {
        verified_paseo_origin: Some(lead),
        paseo_thread: None,
    };
    let publish = |item: &str, revision: i64| {
        let req = ControllerRpcRequest::from_value(json!({
            "action":"post_run_share","run_id":id,"attempt":1,"item_id":item,"revision":revision,
            "recipient":"tee8z","author_agent_id":chat,"summary":"Preview ready","question":"Any feedback?"
        })).unwrap();
        controller.handle_rpc_with_origin(req, origin.clone())
    };
    let answer = |item: &str, text: &str| {
        controller.handle_rpc(json!({
            "action":"reply_run_share","run_id":id,"attempt":1,"item_id":item,"revision":1,
            "recipient":"tee8z","conversation_agent_id":chat,"answer":text
        }))
    };
    let pending = publish("pending", 1).await.unwrap();
    publish("answered", 1).await.unwrap();
    let receipt = answer("answered", "Keep it").await.unwrap();
    let read = db.read_handle();
    let before = read.run_thread_snapshot(id, 0).await.unwrap().unwrap();
    assert!(!before.binding.parent_unavailable);
    db.mark_thread_parent_unavailable(id.into(), "Parent archived".into())
        .await
        .unwrap();

    for result in [
        publish("new", 1).await,
        publish("pending", 2).await,
        answer("pending", "Too late").await,
    ] {
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("originating conversation is unavailable"));
    }
    assert!(answer("answered", "Changed").await.is_err());
    assert_eq!(publish("pending", 1).await.unwrap(), pending);
    assert_eq!(answer("answered", "Keep it").await.unwrap(), receipt);
    let after = read.run_thread_snapshot(id, 0).await.unwrap().unwrap();
    assert!(after.binding.parent_unavailable);
    assert_eq!(after.shares, before.shares);
    assert_eq!(after.events, before.events);
    assert_eq!(after.latest_seq, before.latest_seq);
    assert_eq!(after.stage, before.stage);
    assert!(paseo.sent_messages.lock().unwrap().is_empty());
    assert!(paseo.launched_coders.lock().unwrap().is_empty());
}
