use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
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

    close_writer(writer).await;
}
