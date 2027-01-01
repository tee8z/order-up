use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_adapters::tracker::{CreateIssueRequest, Issue, Project, Tracker};
use order_up_adapters::{AdapterError, AdapterResult};
use order_up_board::units::Units;
use order_up_board::web::Config as BuilderConfig;
use order_up_controller::paseo_origin::{
    load_or_create_origin_secret, sign_origin_context, OriginContextPayload, HEADER_ORIGIN_CONTEXT,
    HEADER_ORIGIN_PROOF, HEADER_SUBMISSION_ID,
};
use order_up_controller::{Controller, ControllerConfig, ControllerDeps};
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_db::{
    CreateRunQuestionRequest, OrderUpWriteDb, RecordRunEventRequest, RecordWorkerSessionRequest,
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

fn write_mock_paseo_cli(
    dir: &Path,
    live_parent: Uuid,
    archived_parent: Uuid,
    bg_worker: Uuid,
    send_log: &Path,
) -> std::path::PathBuf {
    let bin_dir = dir.join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let script_path = bin_dir.join("paseo");
    let script = format!(
        r#"#!/bin/sh
set -eu
cmd=""
sub=""
arg3=""
all_args=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --home|--host) shift 2 ;;
    --json) shift ;;
    *)
      if [ -z "$cmd" ]; then cmd="$1"
      elif [ -z "$sub" ]; then sub="$1"
      elif [ -z "$arg3" ]; then arg3="$1"
      fi
      all_args="$all_args $1"
      shift
      ;;
  esac
done
if [ "$cmd" = "agent" ] && [ "$sub" = "inspect" ]; then
  if [ "$arg3" = "{live_parent}" ]; then
    printf '{{"Id":"%s","Status":"idle","Provider":"codex","Model":"gpt-5","Cwd":"/tmp/repo","Archived":false,"PendingPermissions":[]}}\n' "$arg3"
    exit 0
  elif [ "$arg3" = "{archived_parent}" ]; then
    printf '{{"Id":"%s","Status":"idle","Provider":"codex","Model":"gpt-5","Cwd":"/tmp/repo","Archived":true,"PendingPermissions":[]}}\n' "$arg3"
    exit 0
  elif [ "$arg3" = "{bg_worker}" ]; then
    printf '{{"Id":"%s","Status":"running","Provider":"codex","Model":"gpt-5","Cwd":"/tmp/repo","Archived":false,"PendingPermissions":[]}}\n' "$arg3"
    exit 0
  fi
  echo "agent not found" >&2
  exit 1
elif [ "$cmd" = "agent" ] && [ "$sub" = "ls" ]; then
  printf '[{{"id":"{live_parent}","background":false,"workspaceId":"wks_live_parent","labels":{{}}}},{{"id":"{archived_parent}","background":false,"workspaceId":"wks_archived","labels":{{}}}},{{"id":"{bg_worker}","background":true,"workspaceId":"wks_bg_worker","labels":{{"order-up.run":"other-run"}}}}]\n'
  exit 0
elif [ "$cmd" = "agent" ] && [ "$sub" = "logs" ]; then
  printf '{{"agentId":"%s","items":[{{"type":"assistant_message","text":"Checked tests and paused for confirmation."}}]}}\n' "$arg3"
  exit 0
elif [ "$cmd" = "send" ]; then
  printf '%s\n' "$all_args" >> "{send_log}"
  printf '{{"ok":true}}\n'
  exit 0
elif [ "$cmd" = "providers" ]; then
  printf '[]\n'
  exit 0
fi
echo "unexpected mock-paseo args: $all_args" >&2
exit 1
"#,
        live_parent = live_parent,
        archived_parent = archived_parent,
        bg_worker = bg_worker,
        send_log = send_log.display(),
    );
    fs::write(&script_path, script).unwrap();
    let mut perms = fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).unwrap();
    bin_dir
}

struct TestHarness {
    _tmp: TempDir,
    app: axum::Router,
    write_db: OrderUpWriteDb,
    writer: Writer,
    secret: String,
    live_parent: Uuid,
    archived_parent: Uuid,
    bg_worker: Uuid,
    run_worker: Uuid,
    send_log: std::path::PathBuf,
}

async fn setup_app() -> TestHarness {
    let tmp = TempDir::new().unwrap();
    let paseo_home = tmp.path().join(".paseo");
    fs::create_dir_all(&paseo_home).unwrap();
    fs::write(paseo_home.join("server-id"), "srv_test_paseo_123\n").unwrap();
    let secret = load_or_create_origin_secret(&paseo_home).unwrap();

    let live_parent = Uuid::new_v4();
    let archived_parent = Uuid::new_v4();
    let bg_worker = Uuid::new_v4();
    let run_worker = Uuid::new_v4();
    let send_log = tmp.path().join("paseo-send.log");
    let mock_bin_dir = write_mock_paseo_cli(
        tmp.path(),
        live_parent,
        archived_parent,
        bg_worker,
        &send_log,
    );
    let orig_path = std::env::var("PATH").unwrap_or_default();
    std::env::set_var("PATH", format!("{}:{orig_path}", mock_bin_dir.display()));
    std::env::remove_var("PASEO_HOST");
    std::env::set_var("PASEO_HOME", &paseo_home);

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
deployment = "Local test."
"#,
    )
    .unwrap();
    let registry =
        ProjectRegistry::from_toml_str(&fs::read_to_string(&projects_toml).unwrap()).unwrap();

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
        .pin(Some(datetime!(2026-12-17 18:00:00 UTC)));

    let mut cfg: ControllerConfig = serde_json::from_value(json!({
        "state": state_dir,
        "owner": "tee8z",
        "projects_file": projects_toml,
        "runtime": "remote",
        "remote_paseo_cwd": "/tmp/assistant"
    }))
    .unwrap();
    cfg.github_write_enabled = false;
    let deps = ControllerDeps::production(cfg, Arc::new(write_db.clone())).unwrap();
    let controller = Arc::new(Controller::new(deps));

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(1_797_530_400.0),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });

    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: Some(controller),
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_toml),
        fallback_registry: registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: Some("lab".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-17 18:00:00 UTC)),
        metrics,
    });

    TestHarness {
        _tmp: tmp,
        app: router(state),
        write_db,
        writer,
        secret,
        live_parent,
        archived_parent,
        bg_worker,
        run_worker,
        send_log,
    }
}

async fn send_req(app: &axum::Router, req: Request<Body>) -> (StatusCode, Value) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, body)
}

fn loopback_get(uri: &str) -> Request<Body> {
    Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:8741")
        .body(Body::empty())
        .unwrap()
}

fn loopback_post(uri: &str, body: &Value, extra_headers: &[(&str, &str)]) -> Request<Body> {
    let mut b = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(header::HOST, "127.0.0.1:8741")
        .header(LOCAL_API_HEADER, "1")
        .header(header::CONTENT_TYPE, "application/json");
    for (k, v) in extra_headers {
        b = b.header(*k, *v);
    }
    b.body(Body::from(body.to_string())).unwrap()
}

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

#[tokio::test]
async fn paseo_thread_http_binding_security_dedup_reply_ack_and_transcript() {
    let TestHarness {
        _tmp,
        app,
        write_db,
        writer,
        secret,
        live_parent,
        archived_parent,
        bg_worker,
        run_worker,
        send_log,
    } = setup_app().await;

    // 1. /api/v1/kitchen advertises canonical owner and paseo_server_id.
    let (st, kitchen) = send_req(&app, loopback_get("/api/v1/kitchen")).await;
    assert_eq!(st, StatusCode::OK, "kitchen={kitchen}");
    assert_eq!(kitchen["owner"], "tee8z");
    assert_eq!(kitchen["paseo_server_id"], "srv_test_paseo_123");

    // 2. Reject untrusted destination/origin fields supplied in the request body.
    for key in [
        "conversation_agent_id",
        "destination",
        "owner",
        "paseo_origin",
    ] {
        let mut bad = json!({
            "target_id": "demo",
            "title": "Forged target",
            "instructions": "Should be refused."
        });
        bad.as_object_mut()
            .unwrap()
            .insert(key.to_owned(), json!("forged-value"));
        let (st, body) = send_req(&app, loopback_post("/api/v1/runs", &bad, &[])).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "key={key} body={body}");
    }

    // 3. Reject forged HMAC proof header.
    let (ctx_b64, _good_proof) = sign_origin_context(
        &OriginContextPayload {
            v: 1,
            owner: "tee8z".to_owned(),
            server_id: "srv_test_paseo_123".to_owned(),
            agent_id: live_parent.to_string(),
            workspace_id: Some("wks_live_parent".to_owned()),
            issued_at: Some(1_797_530_400),
        },
        &secret,
    );
    let task_body = json!({
        "target_id": "demo",
        "title": "Fix widget parser",
        "instructions": "Parse widgets without panicking."
    });
    let (st, body) = send_req(
        &app,
        loopback_post(
            "/api/v1/runs",
            &task_body,
            &[
                (HEADER_ORIGIN_CONTEXT, &ctx_b64),
                (
                    HEADER_ORIGIN_PROOF,
                    "0000000000000000000000000000000000000000000000000000000000000000",
                ),
                (HEADER_SUBMISSION_ID, "sub-forged-001"),
            ],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "forged proof body={body}");

    // 4. Reject archived parent and background/Order Up worker via live Paseo verification
    // (including Paseo 0.17.4 agent-ls enrichment!).
    for (bad_agent, bad_ws, label) in [
        (archived_parent, "wks_archived", "archived parent"),
        (bg_worker, "wks_bg_worker", "background worker"),
        (live_parent, "wks_wrong_workspace", "workspace mismatch"),
    ] {
        let (ctx, proof) = sign_origin_context(
            &OriginContextPayload {
                v: 1,
                owner: "tee8z".to_owned(),
                server_id: "srv_test_paseo_123".to_owned(),
                agent_id: bad_agent.to_string(),
                workspace_id: Some(bad_ws.to_owned()),
                issued_at: Some(1_797_530_400),
            },
            &secret,
        );
        let (st, body) = send_req(
            &app,
            loopback_post(
                "/api/v1/runs",
                &task_body,
                &[
                    (HEADER_ORIGIN_CONTEXT, &ctx),
                    (HEADER_ORIGIN_PROOF, &proof),
                    (HEADER_SUBMISSION_ID, "sub-rejected-001"),
                ],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{label} body={body}");
    }

    // Reject a forged conversation before dispatching any bound action.
    for action in [
        "post_run_share",
        "resume_pr",
        "draft_description",
        "edit_draft_description",
        "link_replacement",
    ] {
        let request = json!({"action":action,"run_id":"missing","head":"a".repeat(40)});
        let (st, _) = send_req(
            &app,
            loopback_post(
                "/api/v1/rpc",
                &request,
                &[
                    (HEADER_ORIGIN_CONTEXT, &ctx_b64),
                    (HEADER_ORIGIN_PROOF, &"0".repeat(64)),
                ],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);
    }
    // 5. Valid signed submission binds to live parent and deduplicates on retry.
    let (live_ctx, live_proof) = sign_origin_context(
        &OriginContextPayload {
            v: 1,
            owner: "tee8z".to_owned(),
            server_id: "srv_test_paseo_123".to_owned(),
            agent_id: live_parent.to_string(),
            workspace_id: Some("wks_live_parent".to_owned()),
            issued_at: Some(1_797_530_400),
        },
        &secret,
    );
    let (st1, created1) = send_req(
        &app,
        loopback_post(
            "/api/v1/runs",
            &task_body,
            &[
                (HEADER_ORIGIN_CONTEXT, &live_ctx),
                (HEADER_ORIGIN_PROOF, &live_proof),
                (HEADER_SUBMISSION_ID, "sub-valid-dedup-01"),
            ],
        ),
    )
    .await;
    assert_eq!(st1, StatusCode::OK, "created1={created1}");
    let run_id = created1["run_id"].as_str().unwrap().to_owned();
    assert_eq!(created1["deduplicated"], false);

    let (st2, created2) = send_req(
        &app,
        loopback_post(
            "/api/v1/runs",
            &task_body,
            &[
                (HEADER_ORIGIN_CONTEXT, &live_ctx),
                (HEADER_ORIGIN_PROOF, &live_proof),
                (HEADER_SUBMISSION_ID, "sub-valid-dedup-01"),
            ],
        ),
    )
    .await;
    assert_eq!(st2, StatusCode::OK, "created2={created2}");
    assert_eq!(created2["run_id"], run_id);
    assert_eq!(created2["deduplicated"], true);

    // 6. Snapshot listing & ack endpoints work cleanly.
    let (st, list_body) = send_req(
        &app,
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs?conversation_agent_id={live_parent}"
        )),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "list_body={list_body}");
    let runs = list_body["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["run_id"], run_id);
    assert_eq!(
        runs[0]["binding"]["conversation_agent_id"],
        live_parent.to_string()
    );
    assert_eq!(runs[0]["binding"]["workspace_id"], "wks_live_parent");

    let first_event_id = runs[0]["events"][0]["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (st, ack_body) = send_req(
        &app,
        loopback_post(
            &format!("/api/v1/paseo/threads/runs/{run_id}/ack"),
            &json!({
                "card_message_id": "card-msg-1",
                "delivered_event_ids": [first_event_id],
            }),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ack={ack_body}");

    // 7. Record a worker session & pending question, verify reply delivery & stale rejection.
    write_db
        .record_worker_session(RecordWorkerSessionRequest {
            run_id: run_id.clone(),
            attempt: 1,
            role: "implement".to_owned(),
            session_uuid: Uuid::new_v4().to_string(),
            agent_id: Some(run_worker.to_string()),
            workspace_id: Some("wks_bg_run_1".to_owned()),
            provider: "codex".to_owned(),
            model: "gpt-5".to_owned(),
            status: "waiting_input".to_owned(),
            outcome: None,
        })
        .await
        .unwrap();
    let path = format!("/api/v1/runs/{run_id}/shares");
    let headers = [
        (HEADER_ORIGIN_CONTEXT, live_ctx.as_str()),
        (HEADER_ORIGIN_PROOF, live_proof.as_str()),
        (HEADER_SUBMISSION_ID, "sub-share-0001"),
    ];
    let mut post = json!({
        "item_id":"preview", "attempt":1, "revision":1, "recipient":"tee8z",
        "author_agent_id": live_parent, "summary":"CSV preview is ready",
        "question":"Which layout?", "options":["Compact","Wide"], "recommendation":"Compact fits mobile."
    });
    assert!(!send_req(&app, loopback_post(&path, &post, &[]))
        .await
        .0
        .is_success());
    for _ in 0..2 {
        let (status, share) = send_req(&app, loopback_post(&path, &post, &headers)).await;
        assert_eq!(status, StatusCode::OK, "{share}");
        assert_eq!(share["conversation_agent_id"], live_parent.to_string());
    }
    let mut marker = json!({"action":"mark_share","event_id":format!("{run_id}:share:preview:1"),
        "expected":null,"mark":"archive"});
    let (status, receipt) = send_req(&app, loopback_post("/api/v1/rpc", &marker, &[])).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    let digest = || async {
        write_db
            .read_handle()
            .share_digest("tee8z", "srv_test_paseo_123", None)
            .await
            .unwrap()
            .items
    };
    let archived = digest().await;
    assert!(archived[0].marker.as_ref().unwrap().archived);
    post["revision"] = json!(2);
    post["author_agent_id"] = json!(run_worker);
    assert!(!send_req(&app, loopback_post(&path, &post, &headers))
        .await
        .0
        .is_success());
    post["artifact_ref"] = json!("preview-v2");
    post["author_agent_id"] = json!(bg_worker);
    assert!(!send_req(&app, loopback_post(&path, &post, &headers))
        .await
        .0
        .is_success());
    post["author_agent_id"] = json!(run_worker);
    let (status, share) = send_req(&app, loopback_post(&path, &post, &headers)).await;
    assert_eq!(status, StatusCode::OK, "{share}");
    // Even a device holding the correct old marker cannot hide a new visual.
    marker["expected"] = json!(archived[0].marker);
    assert!(!send_req(&app, loopback_post("/api/v1/rpc", &marker, &[]))
        .await
        .0
        .is_success());
    let current = digest().await;
    assert_eq!(current.len(), 1);
    assert_eq!(
        current[0].share.post.artifact_ref.as_deref(),
        Some("preview-v2")
    );
    assert!(current[0].marker.is_none());
    let reply_path = format!("/api/v1/runs/{run_id}/reply");
    let reply = json!({"item_id":"preview","revision":2,"attempt":1,"recipient":"tee8z",
        "conversation_agent_id":live_parent,"answer":"Compact"});
    for (key, value) in [
        ("revision", json!(1)),
        ("attempt", json!(2)),
        ("recipient", json!("other")),
        ("conversation_agent_id", json!(bg_worker)),
        ("answer", json!("👍".repeat(1100))),
    ] {
        let mut bad = reply.clone();
        bad[key] = value;
        assert!(!send_req(&app, loopback_post(&reply_path, &bad, &[]))
            .await
            .0
            .is_success());
    }
    for _ in 0..2 {
        let (status, share) = send_req(&app, loopback_post(&reply_path, &reply, &[])).await;
        assert_eq!(status, StatusCode::OK, "{share}");
        assert_eq!(share["answer"], "Compact");
    }
    let mut conflict = reply;
    conflict["answer"] = json!("Wide");
    assert_eq!(
        send_req(&app, loopback_post(&reply_path, &conflict, &[]))
            .await
            .0,
        StatusCode::CONFLICT
    );
    let (status, saved) = send_req(&app, loopback_get(&format!("{path}/preview"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(saved["answer"], "Compact");
    let snap = write_db
        .read_handle()
        .run_thread_snapshot(&run_id, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.shares.len(), 1);
    assert_eq!(snap.events.iter().filter(|e| e.kind == "share").count(), 2);
    assert_eq!(
        snap.events
            .iter()
            .filter(|e| e.kind == "share_reply" && e.record_in_history)
            .count(),
        1
    );
    assert!(snap.pending_question.is_none());

    // Put the next two replies and the active question beyond the first
    // detail page. A delivered observer marker must survive reconnect.
    let marker = format!("run:{run_id}:att:1:pr_resume");
    let mut delivered = vec![marker.clone()];
    for index in 0..=205 {
        let event_id = if index == 0 {
            marker.clone()
        } else {
            format!("old-{index}")
        };
        let history = index % 2 == 1;
        if history {
            delivered.push(event_id.clone());
        }
        write_db
            .append_run_thread_event(order_up_db::AppendRunThreadEventRequest {
                run_id: run_id.clone(),
                event_id,
                attempt: 1,
                kind: if index == 0 {
                    "pr_resume"
                } else if history {
                    "ready"
                } else {
                    "progress"
                }
                .into(),
                stage: "verification_queued".into(),
                summary: "Previous event".into(),
                payload_json: "{}".into(),
                record_in_history: history,
            })
            .await
            .unwrap();
    }
    write_db
        .mark_thread_events_delivered(run_id.clone(), delivered)
        .await
        .unwrap();

    // A full 100-run reconnect would exceed the plugin transport limit.
    // Exercise the shared delivery projection with two large pending replies.
    for item in ["first", "second"] {
        post["item_id"] = json!(item);
        post["summary"] = json!("s".repeat(600));
        post["question"] = json!("q".repeat(400));
        post["recommendation"] = json!("r".repeat(400));
        post["options"] = json!((0..8)
            .map(|i| format!("{i}{}", "x".repeat(119)))
            .collect::<Vec<_>>());
        let (status, body) = send_req(&app, loopback_post(&path, &post, &headers)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let feedback = json!({"item_id":item,"revision":2,"attempt":1,"recipient":"tee8z",
            "conversation_agent_id":live_parent,"answer":"a".repeat(1600)});
        let (status, body) = send_req(&app, loopback_post(&reply_path, &feedback, &[])).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    // Share the visual results while the run can still publish, before it blocks.
    for n in 0..35 {
        let mut visual = post.clone();
        visual["item_id"] = json!(format!("visual-{n:02}"));
        visual["summary"] = json!("🌍".repeat(600));
        visual["revision"] = json!(1);
        let (status, body) = send_req(&app, loopback_post(&path, &visual, &headers)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let question = write_db
        .create_run_question(CreateRunQuestionRequest {
            question_id: None,
            run_id: run_id.clone(),
            attempt: 1,
            worker_agent_id: Some(run_worker.to_string()),
            prompt: "Keep strict CSV parsing or accept trailing commas?".to_owned(),
        })
        .await
        .unwrap();
    write_db
        .record_run_event(RecordRunEventRequest {
            run_id: run_id.clone(),
            stage: "needs_you".to_owned(),
            summary: "Worker asked: Keep strict CSV parsing or accept trailing commas?".to_owned(),
            stamp: None,
            notice: Some("worker_question".to_owned()),
            emit_outbox: false,
        })
        .await
        .unwrap();

    let list = "/api/v1/paseo/threads/runs";
    let (_, full) = send_req(&app, loopback_get(list)).await;
    let batch_size = |body: &Value| {
        serde_json::to_vec(&json!({"runs":vec![&body["runs"][0];100]}))
            .unwrap()
            .len()
    };
    assert!(batch_size(&full) > 2 * 1024 * 1024);
    assert_eq!(full["runs"][0]["shares"].as_array().unwrap().len(), 38);
    let page = full["runs"][0]["events"].as_array().unwrap();
    assert_eq!(page.len(), 200);
    assert!(page.last().unwrap()["seq"].as_i64().unwrap() <= 200);
    let (_, detail) = send_req(
        &app,
        loopback_get(&format!("{list}/{run_id}?after_seq=200")),
    )
    .await;
    assert!(detail["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["kind"] == "question"));
    for item in ["preview", "first", "second"] {
        let (status, compact) =
            send_req(&app, loopback_get(&format!("{list}?delivery=true"))).await;
        assert_eq!(status, StatusCode::OK);
        assert!(batch_size(&compact) < 2 * 1024 * 1024);
        let run = &compact["runs"][0];
        assert_eq!(run["shares"], json!([]));
        let events = run["events"].as_array().unwrap();
        assert!(events
            .windows(2)
            .all(|pair| pair[0]["seq"].as_i64() < pair[1]["seq"].as_i64()));
        assert!(events.iter().any(|e| e["event_id"] == marker));
        assert!(!events
            .iter()
            .any(|e| e["event_id"].as_str().unwrap().starts_with("old-")));
        assert!(events
            .iter()
            .any(|e| e["kind"] == "question" && e["seq"].as_i64().unwrap() > 200));
        let pending: Vec<_> = run["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|ev| ev["kind"] == "share_reply")
            .collect();
        assert_eq!(pending.len(), 1);
        if item != "preview" {
            assert!(pending[0]["seq"].as_i64().unwrap() > 200);
        }
        let event_id = format!("{run_id}:share_reply:{item}:2");
        assert_eq!(pending[0]["event_id"], event_id);
        assert_eq!(pending[0]["payload_json"], "{}");
        write_db
            .mark_thread_events_delivered(run_id.clone(), vec![event_id])
            .await
            .unwrap();
    }

    // The pending decision survives a marker change beyond the first page.
    // Publications share a timestamp, so event IDs must break ties.
    let page = |before: Value| {
        send_req(
            &app,
            loopback_post(
                "/api/v1/rpc",
                &json!({"action":"share_digest","before":before}),
                &[],
            ),
        )
    };
    let (status, first) = page(Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let first = &first["digest"];
    assert_eq!(first["server_id"], "srv_test_paseo_123");
    assert_eq!(first["items"].as_array().unwrap().len(), 32);
    let (status, rest) = page(first["next"].clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(rest["digest"]["next"].is_null());
    let items = rest["digest"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 6);
    let event = &items[0]["event_id"];
    assert!(!first["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["event_id"] == *event));
    let archive = json!({"action":"mark_share","event_id":event,"expected":null,"mark":"archive"});
    let (status, body) = send_req(&app, loopback_post("/api/v1/rpc", &archive, &[])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, refreshed) = page(first["next"].clone()).await;
    assert_eq!(refreshed["digest"]["items"][0]["event_id"], *event);
    assert_eq!(refreshed["digest"]["items"][0]["marker"]["archived"], true);

    let pending = write_db
        .read_handle()
        .run_thread_snapshot(&run_id, i64::MAX)
        .await
        .unwrap()
        .unwrap()
        .pending_question
        .unwrap();
    assert_eq!(pending.question_id, question.question_id);

    // Wrong owner rejected with 409.
    let (st, bad_owner_body) = send_req(
        &app,
        loopback_post(
            &format!("/api/v1/runs/{run_id}/reply"),
            &json!({
                "question_id": question.question_id,
                "attempt": 1,
                "owner": "someone-else",
                "answer": "Strict"
            }),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "wrong owner={bad_owner_body}");

    // Valid owner reply succeeds, delivers via `paseo send`, never implies release approval.
    let (st, reply_body) = send_req(
        &app,
        loopback_post(
            &format!("/api/v1/runs/{run_id}/reply"),
            &json!({
                "question_id": question.question_id,
                "attempt": 1,
                "answer": "Strict"
            }),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "reply={reply_body}");
    assert_eq!(reply_body["release_approval"], false);
    assert_eq!(reply_body["delivery_mode"], "resumed_worker");
    let send_log_text = fs::read_to_string(&send_log).unwrap();
    assert!(
        send_log_text.contains(&run_worker.to_string()),
        "send_log={send_log_text}"
    );

    // Duplicate/stale reply rejected with 409 Conflict.
    let (st, dup_reply) = send_req(
        &app,
        loopback_post(
            &format!("/api/v1/runs/{run_id}/reply"),
            &json!({
                "question_id": question.question_id,
                "attempt": 1,
                "answer": "Trailing commas"
            }),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "dup_reply={dup_reply}");

    // 8. Read-only attempt transcript works for run's worker and refuses unrelated agents.
    let (st, tr_ok) = send_req(
        &app,
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs/{run_id}/attempts/{run_worker}/transcript?tail=20"
        )),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "transcript={tr_ok}");
    assert_eq!(tr_ok["read_only"], true);
    assert_eq!(tr_ok["entries"].as_array().unwrap().len(), 1);

    let unrelated = Uuid::new_v4();
    let (st, tr_404) = send_req(
        &app,
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs/{run_id}/attempts/{unrelated}/transcript"
        )),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "unrelated={tr_404}");

    // 9. Runtime trace diff API + RunThreadSnapshot summary return 404 before capture and
    //    return the bounded spanshot evidence once persisted on regression_proof.
    let (st, missing_trace) = send_req(
        &app,
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs/{run_id}/runtime-trace"
        )),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "missing_trace={missing_trace}");

    let sample_trace_diff = order_up_core::runtime_trace::RuntimeTraceDiffEvidence::build_bounded(
        "land_queue::fixes_bug",
        Vec::new(),
        Vec::new(),
        order_up_core::runtime_trace::RuntimeTraceDiff {
            before_traces: 1,
            after_traces: 1,
            first_divergence: Some(order_up_core::runtime_trace::RuntimeTraceDivergence {
                path: "land.verify".to_owned(),
                before: Some("verifier.phase (error)".to_owned()),
                after: Some("verifier.phase ×1".to_owned()),
            }),
            changes: vec![order_up_core::runtime_trace::RuntimeTraceChange::Errors(
                order_up_core::runtime_trace::RuntimeErrorChange {
                    path: "land.verify > verifier.phase".to_owned(),
                    before: 1,
                    after: 0,
                    new_sites: vec![],
                    gone_sites: vec!["land_queue.rs:24".to_owned()],
                },
            )],
            hidden_by_folding: 0,
        },
    )
    .unwrap();
    write_db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: run_id.clone(),
            attempt: 1,
            round: 1,
            kind: "regression_proof".to_owned(),
            head: Some("a".repeat(40)),
            started: "2026-12-28T20:00:00+00:00".to_owned(),
            finished: Some("2026-12-28T20:00:05+00:00".to_owned()),
            outcome: Some("pass".to_owned()),
            detail: Some(
                json!({
                    "test": "land_queue::fixes_bug",
                    "workspace": ".",
                    "baseline_outcome": "failed",
                    "candidate_outcome": "passed",
                    "trace_diff": sample_trace_diff,
                })
                .to_string(),
            ),
            reviewer_provider: None,
        })
        .await
        .unwrap();

    let (st, snap_with_trace) = send_req(
        &app,
        loopback_get(&format!("/api/v1/paseo/threads/runs/{run_id}")),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "snap={snap_with_trace}");
    assert_eq!(
        snap_with_trace["runtime_trace"]["test"],
        "land_queue::fixes_bug"
    );
    assert_eq!(snap_with_trace["runtime_trace"]["resolved_errors"], 1);
    assert!(snap_with_trace["runtime_trace_round_id"].as_i64().is_some());

    let (st, trace_ok) = send_req(
        &app,
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs/{run_id}/runtime-trace"
        )),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "trace_ok={trace_ok}");
    assert_eq!(trace_ok["run_id"], run_id);
    assert_eq!(
        trace_ok["round_id"],
        snap_with_trace["runtime_trace_round_id"]
    );
    assert_eq!(
        trace_ok["trace_diff"]["summary"]["test"],
        "land_queue::fixes_bug"
    );

    let (st, public_trace_ok) = send_req(
        &app,
        loopback_get(&format!("/api/v1/runs/{run_id}/runtime-trace")),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "public_trace_ok={public_trace_ok}");
    assert_eq!(
        public_trace_ok["trace_diff"]["summary"]["resolved_errors"],
        1
    );

    // 9b. Visual browser QA artifacts surface in RunThreadSnapshot and read-only
    //     metadata/preview/binary endpoints with strict raster security headers.
    let jpeg_bytes = vec![
        0xff, 0xd8, 0xff, 0xc0, 0x00, 0x0b, 0x08, 0x00, 0x09, 0x00, 0x10, 0x01, 0x01, 0x11, 0x00,
        0xff, 0xd9,
    ];
    let visual_payload = order_up_core::visual_qa::build_visual_payload(
        "checkout-flow".to_owned(),
        2,
        order_up_core::visual_qa::VisualArtifactKind::Final,
        order_up_core::visual_qa::VisualArtifactOutcome::Pass,
        order_up_core::visual_qa::VisualArtifactMime::Jpeg,
        &jpeg_bytes,
    )
    .unwrap();
    let visual_refs = write_db
        .record_browser_visual_artifacts(run_id.clone(), 1, "b".repeat(40), vec![visual_payload])
        .await
        .unwrap();
    assert_eq!(visual_refs.len(), 1);
    let art_id = visual_refs[0].artifact_id.clone();

    let (st, snap_with_visual) = send_req(
        &app,
        loopback_get(&format!("/api/v1/paseo/threads/runs/{run_id}")),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(snap_with_visual["visual_evidence"]["criterion_count"], 1);
    assert_eq!(snap_with_visual["visual_evidence"]["artifact_count"], 1);
    assert_eq!(
        snap_with_visual["visual_evidence"]["artifacts"][0]["artifact_id"],
        art_id
    );

    let (st, visual_list) = send_req(
        &app,
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs/{run_id}/visual-artifacts"
        )),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "visual_list={visual_list}");
    assert_eq!(visual_list["artifacts"][0]["artifact_id"], art_id);
    assert!(visual_list["artifacts"][0]["data_url"]
        .as_str()
        .unwrap_or_default()
        .starts_with("data:image/jpeg;base64,"));

    let (st, pub_visual) = send_req(
        &app,
        loopback_get(&format!("/api/v1/runs/{run_id}/visual-artifacts")),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pub_visual["artifacts"][0]["artifact_id"], art_id);

    let raw_resp = tower::ServiceExt::oneshot(
        app.clone(),
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs/{run_id}/visual-artifacts/{art_id}"
        )),
    )
    .await
    .unwrap();
    assert_eq!(raw_resp.status(), StatusCode::OK);
    assert_eq!(
        raw_resp
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap(),
        "image/jpeg"
    );
    assert_eq!(
        raw_resp
            .headers()
            .get(axum::http::header::X_CONTENT_TYPE_OPTIONS)
            .unwrap(),
        "nosniff"
    );
    assert_eq!(
        raw_resp
            .headers()
            .get(axum::http::header::CONTENT_SECURITY_POLICY)
            .unwrap(),
        "default-src 'none'"
    );
    let body_bytes = axum::body::to_bytes(raw_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(body_bytes.as_ref(), jpeg_bytes.as_slice());

    // Advancing runs.head must hide BOTH summary AND direct byte fetch for superseded artifacts.
    write_db
        .update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: run_id.clone(),
            stage: None,
            head: Some("c".repeat(40)),
            tree: None,
            base: None,
            stage_hash: None,
            agent_id: None,
            summary: None,
            pr_url: None,
            published_head: None,
            published_branch: None,
        })
        .await
        .unwrap();
    let stale_resp = tower::ServiceExt::oneshot(
        app.clone(),
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs/{run_id}/visual-artifacts/{art_id}"
        )),
    )
    .await
    .unwrap();
    assert_eq!(stale_resp.status(), StatusCode::NOT_FOUND);
    // Restore head back to None/b* so subsequent runtime_trace assertions in this test stay unaffected.
    write_db
        .update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: run_id.clone(),
            stage: None,
            head: Some("b".repeat(40)),
            tree: None,
            base: None,
            stage_hash: None,
            agent_id: None,
            summary: None,
            pr_url: None,
            published_head: None,
            published_branch: None,
        })
        .await
        .unwrap();

    // A newer passing regression_proof round without trace_diff must suppress
    // the older round's trace rather than falling back to stale evidence.
    write_db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: run_id.clone(),
            attempt: 1,
            round: 2,
            kind: "regression_proof".to_owned(),
            head: Some("b".repeat(40)),
            started: "2026-12-28T20:01:00+00:00".to_owned(),
            finished: Some("2026-12-28T20:01:05+00:00".to_owned()),
            outcome: Some("pass".to_owned()),
            detail: Some(
                json!({
                    "test": "land_queue::fixes_bug",
                    "workspace": ".",
                    "baseline_outcome": "failed",
                    "candidate_outcome": "passed",
                })
                .to_string(),
            ),
            reviewer_provider: None,
        })
        .await
        .unwrap();
    let (st, stale_suppressed) = send_req(
        &app,
        loopback_get(&format!(
            "/api/v1/paseo/threads/runs/{run_id}/runtime-trace"
        )),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "stale trace must be suppressed: {stale_suppressed}"
    );
    let (st, snap_after_suppressed) = send_req(
        &app,
        loopback_get(&format!("/api/v1/paseo/threads/runs/{run_id}")),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(snap_after_suppressed.get("runtime_trace").is_none());

    close_writer(writer).await;
}

// A retained tracker-backed run needs a real issue snapshot for recovery.
// Any mutation of that issue during a status request is a test failure.
struct ApprovalTracker(std::sync::Mutex<Option<Issue>>);

#[async_trait::async_trait]
impl Tracker for ApprovalTracker {
    async fn projects(&self) -> AdapterResult<Vec<Project>> {
        Ok(vec![Project {
            id: 1,
            identifier: "GK".into(),
            name: None,
        }])
    }

    async fn issues(&self) -> AdapterResult<Vec<Issue>> {
        Ok(self.0.lock().unwrap().iter().cloned().collect())
    }

    async fn issue(&self, id: i64, _: Option<&[Project]>) -> AdapterResult<Issue> {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .filter(|issue| issue.id == id)
            .cloned()
            .ok_or_else(|| AdapterError::refused(Some(404), "issue unavailable"))
    }

    async fn comment(&self, _: i64, _: &str) -> AdapterResult<Value> {
        panic!("unexpected tracker comment")
    }
    async fn update_status(&self, _: i64, _: i64, _: &str) -> AdapterResult<Issue> {
        panic!("unexpected tracker status change")
    }
    async fn create_issue(&self, _: &CreateIssueRequest) -> AdapterResult<Issue> {
        panic!("unexpected tracker issue creation")
    }
    async fn resolve(&self, _: &str) -> AdapterResult<Value> {
        panic!("unexpected tracker resolution")
    }
    async fn link(&self, _: &str, _: &str) -> AdapterResult<Value> {
        panic!("unexpected tracker link")
    }
    async fn created_with(&self, _: i64, _: &str, _: &str, _: &str) -> AdapterResult<Vec<Issue>> {
        Ok(Vec::new())
    }
}

#[derive(Clone)]
struct StubApprovalPrGitHub {
    pr: Arc<std::sync::Mutex<order_up_adapters::github::LandingPrInfo>>,
    ready_prs: Arc<std::sync::Mutex<Vec<(u64, String)>>>,
}

#[async_trait::async_trait]
impl order_up_adapters::github::GitHub for StubApprovalPrGitHub {
    async fn view_pr(
        &self,
        _url: &str,
    ) -> order_up_adapters::AdapterResult<order_up_adapters::github::PullRequestView> {
        Err(order_up_adapters::AdapterError::refused(
            None,
            "unexpected view_pr",
        ))
    }

    async fn fetch_pr_lifecycle(
        &self,
        _repository: &str,
        _number: u64,
        _observed_at: time::OffsetDateTime,
    ) -> order_up_adapters::AdapterResult<order_up_adapters::github::PrLifecycleReceipt> {
        Err(order_up_adapters::AdapterError::refused(
            None,
            "unexpected fetch_pr_lifecycle",
        ))
    }

    async fn find_branch_pr(
        &self,
        _repository: &str,
        _base_ref: &str,
        _branch: &str,
        _head: &str,
    ) -> order_up_adapters::AdapterResult<Option<order_up_adapters::github::BranchPrMatch>> {
        Ok(None)
    }

    async fn list_open_order_up_prs(
        &self,
        _repository: &str,
    ) -> order_up_adapters::AdapterResult<Vec<order_up_adapters::github::OpenOrderUpPr>> {
        Ok(Vec::new())
    }

    async fn create_draft_pr(
        &self,
        _req: &order_up_adapters::github::CreateDraftPrRequest,
    ) -> order_up_adapters::AdapterResult<String> {
        Err(order_up_adapters::AdapterError::refused(
            None,
            "unexpected create_draft_pr",
        ))
    }

    async fn set_commit_status(
        &self,
        _repository: &str,
        _head: &str,
        _state: &str,
        _context: &str,
        _description: &str,
    ) -> order_up_adapters::AdapterResult<()> {
        Ok(())
    }

    async fn required_ci_checks(
        &self,
        _repository: &str,
        _number: u64,
        _head: &str,
    ) -> order_up_adapters::AdapterResult<order_up_adapters::github::RequiredCiReport> {
        Ok(order_up_adapters::github::RequiredCiReport::default())
    }

    async fn diagnose_ci_failure(
        &self,
        _repository: &str,
        _head: &str,
        _check: &order_up_adapters::github::CheckRunSummary,
    ) -> order_up_adapters::AdapterResult<Option<order_up_adapters::github::CiFailureReason>> {
        Ok(None)
    }

    async fn owner_reviews(
        &self,
        _repository: &str,
        _number: u64,
        _head: &str,
        _owner: &str,
    ) -> order_up_adapters::AdapterResult<order_up_adapters::github::OwnerReviewSummary> {
        Ok(order_up_adapters::github::OwnerReviewSummary::default())
    }

    async fn investigate_flaky_rerun(
        &self,
        _repository: &str,
        _head: &str,
        _check: &order_up_adapters::github::CheckRunSummary,
    ) -> order_up_adapters::AdapterResult<Vec<order_up_adapters::github::FlakyTestMatch>> {
        Ok(Vec::new())
    }

    async fn inspect_pr_for_landing(
        &self,
        _repository: &str,
        _number: u64,
    ) -> order_up_adapters::AdapterResult<order_up_adapters::github::LandingPrInfo> {
        Ok(self.pr.lock().unwrap().clone())
    }

    async fn merge_pr(
        &self,
        _repository: &str,
        _number: u64,
        _expected_head_sha: &str,
        _method: order_up_adapters::github::PrMergeMethod,
        _commit_body: Option<&str>,
    ) -> order_up_adapters::AdapterResult<()> {
        Err(order_up_adapters::AdapterError::refused(
            None,
            "unexpected merge_pr",
        ))
    }

    async fn mark_pr_ready(
        &self,
        _repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> order_up_adapters::AdapterResult<()> {
        let mut pr = self.pr.lock().unwrap();
        pr.is_draft = false;
        self.ready_prs
            .lock()
            .unwrap()
            .push((number, expected_head_sha.to_owned()));
        Ok(())
    }

    async fn update_pr_body(
        &self,
        _repository: &str,
        _number: u64,
        _body: &str,
    ) -> order_up_adapters::AdapterResult<()> {
        Ok(())
    }

    async fn comment_pr(
        &self,
        _repository: &str,
        _number: u64,
        _body: &str,
    ) -> order_up_adapters::AdapterResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn paseo_pr_actions_http_rpc_approval_target_guidance_and_stale_refusal() {
    let tmp = TempDir::new().unwrap();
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
deployment = "Local test."
auto_open_pr = true
merge = "approval"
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
        .pin(Some(datetime!(2026-12-30 05:00:00 UTC)));

    let head_1 = "1".repeat(40);
    let head_2 = "2".repeat(40);
    let base_sha = "0".repeat(40);
    let tree_sha = "3".repeat(40);
    let pr_url = "https://github.com/acme/demo/pull/42";
    let branch = "order-up/http-approval-test";

    let stub_github = StubApprovalPrGitHub {
        pr: Arc::new(std::sync::Mutex::new(
            order_up_adapters::github::LandingPrInfo {
                url: pr_url.to_owned(),
                number: 42,
                state: order_up_adapters::github::PullRequestState::Open,
                is_draft: true,
                is_cross_repository: Some(false),
                head_ref_name: branch.to_owned(),
                base_ref_name: "main".to_owned(),
                head_ref_oid: head_1.clone(),
                mergeable: "MERGEABLE".to_owned(),
                merge_state_status: "CLEAN".to_owned(),
                review_decision: order_up_adapters::github::LandingReviewDecision::NoneRequired,
                checks: order_up_adapters::github::LandingChecksSummary::default(),
                changed_files: Some(1),
                additions: Some(10),
                deletions: Some(2),
                files: vec!["src/lib.rs".to_owned()],
                files_truncated: false,
                all_commits_signed: Some(true),
                unresolved_review_threads: Some(0),
                squash_commit_body: None,
            },
        )),
        ready_prs: Arc::new(std::sync::Mutex::new(Vec::new())),
    };

    let mut cfg: ControllerConfig = serde_json::from_value(json!({
        "state": state_dir,
        "owner": "tee8z",
        "projects_file": projects_toml,
        "runtime": "remote",
        "remote_paseo_cwd": "/tmp/assistant"
    }))
    .unwrap();
    cfg.github_write_enabled = true;
    cfg.remote_ci_require_checks = true;
    let mut deps = ControllerDeps::production(cfg, Arc::new(write_db.clone())).unwrap();
    let tracker = Arc::new(ApprovalTracker(std::sync::Mutex::new(None)));
    deps.tracker = tracker.clone();
    deps.github = Arc::new(stub_github.clone());
    let controller = Arc::new(Controller::new(deps));

    let builder = Arc::new(BuilderConfig {
        home: tmp.path().to_path_buf(),
        policy: tmp.path().join("missing-policy.toml"),
        units: Units::Fixed {
            states: HashMap::new(),
            memory: HashMap::new(),
        },
        host: None,
        now: Some(1_798_606_800.0),
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        paseo_cgroup: None,
    });
    let state = AppState::new(AppStateInner {
        db: write_db.read_handle(),
        writer: Some(write_db.clone()),
        controller: Some(controller),
        api_write_token: None,
        forecasts: None,
        builder,
        logs_dir: None,
        bundled_benchmarks: None,
        projects_file: Some(projects_toml),
        fallback_registry: registry,
        limits: Limits::default(),
        live_environments: vec![],
        allowed_hosts: vec!["order-up.lab.example".to_owned()],
        paseo_url: None,
        host_alias: Some("lab".to_owned()),
        public_url: None,
        fleet: None,
        fixed_now: Some(datetime!(2026-12-30 05:00:00 UTC)),
        metrics,
    });
    let app = router(state);

    // Seed a verified and independently reviewed draft PR run in `pr_open`.
    let inserted = write_db
        .insert_run(order_up_db::InsertRunRequest {
            run_id: None,
            issue_id: 4242,
            identifier: "DEMO-42".into(),
            title: "HTTP approval RPC test".into(),
            instructions: "Verify HTTP RPC behavior.".into(),
            fingerprint: "fp-http-approval-42".into(),
            target_id: "demo".into(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: Some("stage-hash-42".into()),
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "pr_open".into(),
            initial_summary: "Draft PR open".into(),
        })
        .await
        .unwrap();
    let run_id = inserted.run_id;
    write_db
        .update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: run_id.clone(),
            base: Some(base_sha.clone()),
            head: Some(head_1.clone()),
            tree: Some(tree_sha.clone()),
            pr_url: Some(pr_url.to_owned()),
            published_head: Some(head_1.clone()),
            published_branch: Some(branch.to_owned()),
            ..Default::default()
        })
        .await
        .unwrap();

    let inserted_run = write_db
        .read_handle()
        .run_by_id(&run_id)
        .await
        .unwrap()
        .unwrap();
    let attempt = inserted_run.attempt;
    let coder_session = Uuid::new_v4().to_string();
    let review_session = Uuid::new_v4().to_string();
    write_db
        .record_coding_session(order_up_db::RecordCodingSessionRequest {
            run_id: run_id.clone(),
            attempt,
            session: coder_session.clone(),
            base: base_sha.clone(),
            bundle: String::new(),
            provider: "claude".into(),
            model: "sonnet".into(),
            preferences_json: "{}".into(),
            deadline_unix: 1_798_610_400.0,
            agent_id: None,
            coder_family: None,
        })
        .await
        .unwrap();
    let identity = order_up_core::git_queue::VerificationIdentity {
        base: Some(base_sha),
        fingerprint: "fp-http-approval-42".into(),
        profile_hash: profile.digest(),
        stage_hash: Some("stage-hash-42".into()),
        target_id: "demo".into(),
        tree: Some(tree_sha),
    };
    write_db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: run_id.clone(),
            attempt,
            round: 1,
            kind: "full".into(),
            head: Some(head_1.clone()),
            started: "2026-12-30T05:00:00+00:00".into(),
            finished: Some("2026-12-30T05:01:00+00:00".into()),
            outcome: Some("pass".into()),
            detail: Some(serde_json::to_string(&identity).unwrap()),
            reviewer_provider: None,
        })
        .await
        .unwrap();
    let review_detail = json!({
        "role": "review",
        "coder_session": coder_session,
        "review_session": review_session,
        "verdict": {
            "verdict": "pass",
            "findings": [],
            "test_integrity": {
                "weakened": false,
                "hardcoded_or_special_cased": false,
                "notes": "All tests preserved."
            },
            "within_task_scope": true
        }
    });
    write_db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: run_id.clone(),
            attempt,
            round: 2,
            kind: "review".into(),
            head: Some(head_1.clone()),
            started: "2026-12-30T05:01:00+00:00".into(),
            finished: Some("2026-12-30T05:02:00+00:00".into()),
            outcome: Some("pass".into()),
            detail: Some(review_detail.to_string()),
            reviewer_provider: Some("codex".into()),
        })
        .await
        .unwrap();

    // 1. Draft PR `merge_pr` over HTTP returns safe draft refusal without Approve head guidance.
    let (st, draft_merge) = send_req(
        &app,
        loopback_post(
            "/api/v1/rpc",
            &json!({"action": "merge_pr", "run_id": run_id, "head": head_1}),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={draft_merge}");
    let draft_err = draft_merge["error"].as_str().unwrap_or_default();
    assert!(
        draft_err.contains("draft") && !draft_err.contains("Approve head"),
        "expected draft refusal, got: {draft_err}"
    );

    // 2. `publish_pr` promotes the eligible draft over HTTP.
    let (st, promoted) = send_req(
        &app,
        loopback_post(
            "/api/v1/rpc",
            &json!({"action": "publish_pr", "run_id": run_id, "head": head_1}),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={promoted}");
    assert_eq!(promoted["status"], "ready_for_review");
    assert_eq!(promoted["head"], head_1);
    assert_eq!(promoted["pr_url"], pr_url);
    assert_eq!(
        stub_github.ready_prs.lock().unwrap().as_slice(),
        &[(42, head_1.clone())]
    );

    // 3. Stale live forge head returns distinct refusal and creates no queue entries or receipts.
    stub_github.pr.lock().unwrap().head_ref_oid = head_2;
    let (st, stale) = send_req(
        &app,
        loopback_post(
            "/api/v1/rpc",
            &json!({"action": "merge_pr", "run_id": run_id, "head": head_1}),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={stale}");
    let stale_err = stale["error"].as_str().unwrap_or_default();
    assert!(
        stale_err.contains("PR head changed") && !stale_err.contains("Approve head"),
        "expected stale refusal, got: {stale_err}"
    );
    assert!(write_db.active_land_queue().await.unwrap().is_empty());
    assert!(write_db.git_queue().await.unwrap().is_empty());

    // 4. `merge_pr` on the current reviewed ready PR records explicit human approval as
    //    `person:tee8z` and enqueues the PR in the Land Queue.
    stub_github.pr.lock().unwrap().head_ref_oid = head_1.clone();
    let (st, approved) = send_req(
        &app,
        loopback_post(
            "/api/v1/rpc",
            &json!({"action": "merge_pr", "run_id": run_id, "head": head_1}),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={approved}");
    assert_eq!(approved["status"], "queued");
    assert_eq!(approved["head"], head_1);
    assert_eq!(approved["pr_url"], pr_url);
    assert_eq!(approved["approved_by"], "person:tee8z");
    assert!(approved["id"].as_i64().is_some());

    let active = write_db.active_land_queue().await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].queued_by, "person:tee8z");
    assert_eq!(active[0].queued_head, head_1);

    // 5. Verify `GET /api/v1/runs/{id}/pr-status` aligns advertised actions with RPC preconditions
    //    for a `needs_you` run after a verified `missing_socket` reviewer escalation.
    let issue: Issue = serde_json::from_value(json!({
        "id": 901, "identifier": "GK-306", "project_id": 1, "title": "Infra escalate PR",
        "description": "Repro GK #306", "status": "active"
    }))
    .unwrap();
    let infra_run = write_db
        .insert_run(order_up_db::InsertRunRequest {
            run_id: None,
            issue_id: issue.id,
            identifier: issue.identifier.clone(),
            title: issue.title.clone(),
            instructions: issue.description.clone().unwrap(),
            fingerprint: order_up_controller::controller::issue_fingerprint(&issue),
            target_id: "demo".into(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: Some("stage-hash".into()),
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind: None,
            initial_stage: "needs_you".into(),
            initial_summary: "The independent review needs attention.\nmissing_socket".into(),
        })
        .await
        .unwrap();
    let infra_id = infra_run.run_id;
    let infra_branch = "order-up/gk-306";
    let infra_url = "https://github.com/acme/demo/pull/42";
    write_db
        .update_run_fields(order_up_db::UpdateRunFieldsRequest {
            run_id: infra_id.clone(),
            base: Some("b".repeat(40)),
            head: Some(head_1.clone()),
            tree: Some("c".repeat(40)),
            pr_url: Some(infra_url.into()),
            published_branch: Some(infra_branch.into()),
            ..Default::default()
        })
        .await
        .unwrap();
    let saved_pr = stub_github.pr.lock().unwrap().clone();
    {
        let mut pr = stub_github.pr.lock().unwrap();
        pr.is_draft = true;
        pr.head_ref_name = infra_branch.into();
        pr.head_ref_oid = head_1.clone();
    }
    let infra_row = write_db
        .read_handle()
        .run_by_id(&infra_id)
        .await
        .unwrap()
        .unwrap();
    write_db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: infra_id.clone(),
            attempt: infra_row.attempt,
            round: 1,
            kind: "quick".into(),
            head: Some(head_1.clone()),
            started: infra_row.updated.clone(),
            finished: Some(infra_row.updated.clone()),
            outcome: Some("pass".into()),
            detail: None,
            reviewer_provider: None,
        })
        .await
        .unwrap();
    write_db
        .record_round(order_up_db::RecordRoundRequest {
            run_id: infra_id.clone(),
            attempt: infra_row.attempt,
            round: 1,
            kind: "review".into(),
            head: Some(head_1.clone()),
            started: infra_row.updated.clone(),
            finished: Some(infra_row.updated.clone()),
            outcome: Some("escalate".into()),
            detail: Some(
                json!({
                    "verdict": {
                        "verdict": "escalate",
                        "findings": [{
                            "severity": "blocker",
                            "file": "",
                            "line": 0,
                            "summary": "buzz-job-git failed with missing_socket"
                        }],
                        "test_integrity": {
                            "weakened": false,
                            "hardcoded_or_special_cased": false,
                            "notes": ""
                        },
                        "within_task_scope": true
                    }
                })
                .to_string(),
            ),
            reviewer_provider: Some("codex".into()),
        })
        .await
        .unwrap();

    // The same HTTP endpoint must deny both actions while tracker evidence
    // is missing or stale, then advertise them on the unmodified task.
    let mut changed = issue.clone();
    changed.description = Some("Different acceptance criteria".into());
    for (record, denial) in [
        (None, "issue_unavailable"),
        (Some(changed), "issue_changed"),
    ] {
        *tracker.0.lock().unwrap() = record;
        let (st, denied) = send_req(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri(format!("/api/v1/runs/{infra_id}/pr-status"))
                .header(header::HOST, "127.0.0.1:4173")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        for action in ["resume_pr", "verify_pr"] {
            assert_eq!(denied["denied_actions"][action]["code"], denial, "{denied}");
            assert!(!denied["permitted_actions"]
                .as_array()
                .unwrap()
                .contains(&json!(action)));
        }
    }
    *tracker.0.lock().unwrap() = Some(issue);
    let (st, pr_status) = send_req(
        &app,
        Request::builder()
            .method(Method::GET)
            .uri(format!("/api/v1/runs/{infra_id}/pr-status"))
            .header(header::HOST, "127.0.0.1:4173")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={pr_status}");
    assert_eq!(pr_status["id"], infra_id);
    assert_eq!(pr_status["source"], "controller");
    assert_eq!(pr_status["github_status"], "ok");
    let actions: Vec<&str> = pr_status["permitted_actions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(actions.contains(&"resume_pr"), "pr_status={pr_status}");
    assert!(actions.contains(&"verify_pr"), "pr_status={pr_status}");
    assert!(!actions.contains(&"publish_pr"), "pr_status={pr_status}");
    assert!(!actions.contains(&"merge_pr"), "pr_status={pr_status}");
    assert_eq!(
        pr_status["denied_actions"]["publish_pr"]["code"],
        "stage_not_pr_open"
    );
    assert_eq!(
        pr_status["denied_actions"]["merge_pr"]["code"],
        "stage_not_pr_open"
    );

    let (st, pub_err) = send_req(
        &app,
        loopback_post(
            "/api/v1/rpc",
            &json!({"action": "publish_pr", "run_id": infra_id, "head": head_1}),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={pub_err}");
    *stub_github.pr.lock().unwrap() = saved_pr;

    let receipt_raw = write_db
        .setting_value(&format!(
            "land-authorization:{run_id}:{attempt}:{head_1}:person:tee8z"
        ))
        .await
        .unwrap()
        .expect("land authorization receipt recorded");
    let receipt: order_up_core::git_queue::GitEnqueue =
        serde_json::from_value(receipt_raw).unwrap();
    assert!(receipt.has_explicit_human_approval());

    // 5. Repeat `merge_pr` while already queued refuses safely.
    let (st, dup) = send_req(
        &app,
        loopback_post(
            "/api/v1/rpc",
            &json!({"action": "merge_pr", "run_id": run_id, "head": head_1}),
            &[],
        ),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "body={dup}");
    let dup_err = dup["error"].as_str().unwrap_or_default();
    assert!(
        dup_err.contains("already queued or settled"),
        "expected already-queued refusal, got: {dup_err}"
    );
    assert!(write_db.git_queue().await.unwrap().is_empty());
    close_writer(writer).await;
}
