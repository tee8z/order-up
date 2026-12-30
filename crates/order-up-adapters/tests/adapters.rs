use std::collections::{BTreeMap, VecDeque};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec, TokioCommandRunner};
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::git::{mirror_path, GitOps, MirrorLock, MirrorLockMode};
use order_up_adapters::github::{
    classify_ci_billing, classify_ci_runner_image, detect_successful_rerun,
    extract_step_test_names, parse_pr_url, parse_rfc3339_utc, reduce_owner_reviews,
    validate_pr_lifecycle, CheckRunSummary, CiFailureReason, GhCliClient, GitHub, PullRequestState,
    RawInlineComment, RawOwnerReview, TestOutcome,
};
use order_up_adapters::notify::{
    announce, Capability, Notification, NotifyChannel, NtfyClient, NtfyConfig,
};
use order_up_adapters::paseo::{
    carries_labels, classify_provider_failure, evaluate_verdict, evaluate_verdict_with_decisions,
    merge_dual_query_sessions, recover_verdict, session_label, verdict_schema,
    verdict_schema_with_decisions, FindSessionQuery, LaunchCoderRequest, LaunchReviewRequest,
    LaunchStructuredTurnRequest, LaunchWatcherRequest, ObserveReviewQuery, ObservedSession, Paseo,
    PaseoCliClient, PaseoConfig, ProviderFailure, SessionSummary, LABEL_HEAD, LABEL_REVIEW,
    LABEL_ROLE, LABEL_RUN, LABEL_SESSION, LABEL_WATCHER_RUN,
};
use order_up_adapters::tracker::{
    validate_endpoint, CreateIssueRequest, Issue, LificClient, LificConfig, Project, Tracker,
    WaitRecord,
};
use order_up_adapters::verifier::{
    parse_browser_checkout_identity, strip_ansi_and_bound_tail, KitchenCheckRunner,
    VerificationOutcome, Verifier, VerifierLimits, VerifierPhase, VerifierRequest,
};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Shared MockCommandRunner for deterministic CLI adapter tests
// ---------------------------------------------------------------------------

struct MockCommandRunner {
    calls: Mutex<Vec<CommandSpec>>,
    responses: Mutex<VecDeque<AdapterResult<CommandOutput>>>,
}

impl MockCommandRunner {
    fn new(responses: Vec<AdapterResult<CommandOutput>>) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            responses: Mutex::new(responses.into()),
        })
    }

    fn ok_stdout(stdout: impl Into<Vec<u8>>) -> AdapterResult<CommandOutput> {
        Ok(CommandOutput {
            status_code: Some(0),
            stdout: stdout.into(),
            stderr: Vec::new(),
        })
    }

    fn calls(&self) -> Vec<CommandSpec> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl CommandRunner for MockCommandRunner {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        self.calls.lock().unwrap().push(spec);
        self.responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("mock response queue exhausted")
    }

    async fn run_tail(&self, spec: CommandSpec, tail_bytes: usize) -> AdapterResult<CommandOutput> {
        let mut out = self.run(spec).await?;
        if out.stdout.len() > tail_bytes {
            let start = out.stdout.len() - tail_bytes;
            out.stdout = out.stdout[start..].to_vec();
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// 1. Lific Tracker tests (mock HTTP server on 127.0.0.1:0)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct LificMockState {
    seen_auth: Arc<Mutex<Vec<String>>>,
    flaky_get_hits: Arc<AtomicUsize>,
    post_hits: Arc<AtomicUsize>,
}

async fn spawn_lific_mock() -> (String, LificMockState) {
    let state = LificMockState {
        seen_auth: Arc::new(Mutex::new(Vec::new())),
        flaky_get_hits: Arc::new(AtomicUsize::new(0)),
        post_hits: Arc::new(AtomicUsize::new(0)),
    };

    let app = Router::new()
        .route(
            "/api/projects",
            get(|State(s): State<LificMockState>, headers: HeaderMap| async move {
                record_auth(&s, &headers);
                let hit = s.flaky_get_hits.fetch_add(1, Ordering::SeqCst);
                if hit == 0 {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        [("retry-after", "0")],
                        Json(json!({"error": "temporary"})),
                    );
                }
                (
                    StatusCode::OK,
                    [("retry-after", "0")],
                    Json(json!([
                        {"id": 1, "identifier": "LAB", "name": "Lab"}
                    ])),
                )
            }),
        )
        .route(
            "/api/issues",
            get(
                |State(s): State<LificMockState>,
                 headers: HeaderMap,
                 Query(params): Query<BTreeMap<String, String>>| async move {
                    record_auth(&s, &headers);
                    let status = params.get("status").map(String::as_str);
                    let offset: usize = params
                        .get("offset")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    if offset > 0 {
                        return (StatusCode::OK, Json(json!([])));
                    }
                    match status {
                        Some("active") => (
                            StatusCode::OK,
                            Json(json!([{
                                "id": 10,
                                "identifier": "LAB-10",
                                "project_id": 1,
                                "title": "Active item",
                                "description": "marker-abc",
                                "status": "active",
                                "seq": 3,
                                "waits": [
                                    {"kind": "user", "username": "operator", "note": "Approve deploy?"},
                                    {"kind": "agent", "note": "ignored"}
                                ]
                            }])),
                        ),
                        None => (
                            StatusCode::OK,
                            Json(json!([
                                {
                                    "id": 10,
                                    "identifier": "LAB-10",
                                    "project_id": 1,
                                    "title": "Other title",
                                    "description": "contains marker-xyz",
                                    "status": "backlog"
                                },
                                {
                                    "id": 11,
                                    "identifier": "LAB-11",
                                    "project_id": 1,
                                    "title": "Unrelated",
                                    "description": "nope",
                                    "status": "backlog"
                                }
                            ])),
                        ),
                        _ => (StatusCode::OK, Json(json!([]))),
                    }
                },
            )
            .post(|State(s): State<LificMockState>, headers: HeaderMap, Json(body): Json<Value>| async move {
                record_auth(&s, &headers);
                s.post_hits.fetch_add(1, Ordering::SeqCst);
                if body.get("title").and_then(Value::as_str) == Some("trigger-503") {
                    return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error": "down"})));
                }
                (
                    StatusCode::CREATED,
                    Json(json!({
                        "id": 42,
                        "identifier": "LAB-42",
                        "project_id": body["project_id"],
                        "title": body["title"],
                        "description": body["description"],
                        "status": "backlog",
                        "seq": 1,
                        "source": body["source"],
                        "labels": body.get("labels").cloned().unwrap_or_else(|| json!([]))
                    })),
                )
            }),
        )
        .route(
            "/api/issues/{id}",
            get(|State(s): State<LificMockState>, headers: HeaderMap, AxumPath(id): AxumPath<i64>| async move {
                record_auth(&s, &headers);
                match id {
                    10 => (
                        StatusCode::OK,
                        Json(json!({
                            "id": 10,
                            "identifier": "LAB-10",
                            "project_id": 1,
                            "title": "Active item",
                            "description": "contains marker-xyz",
                            "status": "active",
                            "seq": 3,
                            "source": "order-up:ci-flake/deadbeef"
                        })),
                    ),
                    99 => (
                        StatusCode::OK,
                        Json(json!({
                            "id": 99,
                            "identifier": "SECRET-99",
                            "project_id": 999,
                            "title": "Hidden project",
                            "status": "todo",
                            "seq": 1
                        })),
                    ),
                    404 => (StatusCode::NOT_FOUND, Json(json!({"error": "missing"}))),
                    _ => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "boom"}))),
                }
            })
            .put(|State(s): State<LificMockState>, headers: HeaderMap, AxumPath(id): AxumPath<i64>, Json(body): Json<Value>| async move {
                record_auth(&s, &headers);
                if body.get("expected_seq").and_then(Value::as_i64) != Some(3) {
                    return (StatusCode::CONFLICT, Json(json!({"error": "seq mismatch"})));
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "id": id,
                        "identifier": format!("LAB-{id}"),
                        "project_id": 1,
                        "title": "Active item",
                        "status": body["status"],
                        "seq": 4
                    })),
                )
            }),
        )
        .route(
            "/api/issues/{id}/waits",
            post(|AxumPath(id): AxumPath<i64>, Json(body): Json<Value>| async move {
                assert_eq!(id,10);
                assert_eq!(body,json!({"user":"operator","note":"Paseo decision\nPrepare a repair?"}));
                Json(json!({"id":42,"kind":"user","state":"holding","username":body["user"],"note":body["note"]}))
            }),
        )
        .route(
            "/api/issues/{id}/comments",
            get(|Query(query): Query<BTreeMap<String, String>>| async move {
                match query.get("offset").map(String::as_str) {
                    Some("1") => (StatusCode::PAYLOAD_TOO_LARGE, Json(json!({
                        "error": "comment 2 needs at least 5000000 bytes on its own, past the page budget, so no page can include it. Skip it with offset=2."
                    }))),
                    Some("2") => (StatusCode::OK, Json(json!([{ "id": 1, "content": "Earlier comment" }]))),
                    _ => (StatusCode::PAYLOAD_TOO_LARGE, Json(json!({"error": "Proxy request limit"}))),
                }
            }).post(|State(s): State<LificMockState>, headers: HeaderMap, AxumPath(id): AxumPath<i64>, Json(body): Json<Value>| async move {
                record_auth(&s, &headers);
                (StatusCode::CREATED, Json(json!({"issue_id": id, "content": body["content"]})))
            }),
        )
        .route(
            "/api/issues/resolve/{ident}",
            get(|AxumPath(ident): AxumPath<String>| async move {
                (StatusCode::OK, Json(json!({"identifier": ident, "id": 10})))
            }),
        )
        .route(
            "/api/issues/link",
            post(|Json(body): Json<Value>| async move {
                (StatusCode::OK, Json(body))
            }),
        )
        .route(
            "/api/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(400)).await;
                (StatusCode::OK, Json(json!({"ok": true})))
            }),
        )
        .route(
            "/api/bad-json",
            get(|| async { (StatusCode::OK, "not-valid-json{{{") }),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), state)
}

fn record_auth(state: &LificMockState, headers: &HeaderMap) {
    if let Some(val) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        state.seen_auth.lock().unwrap().push(val.to_string());
    }
}

#[test]
fn lific_endpoint_validation_enforces_https_or_loopback() {
    assert_eq!(
        validate_endpoint("https://lific.example.test/").unwrap(),
        "https://lific.example.test"
    );
    assert_eq!(
        validate_endpoint("http://127.0.0.1:8080/").unwrap(),
        "http://127.0.0.1:8080"
    );
    assert_eq!(
        validate_endpoint("http://localhost:9000").unwrap(),
        "http://localhost:9000"
    );
    assert_eq!(
        validate_endpoint("http://[::1]:9000").unwrap(),
        "http://[::1]:9000"
    );

    assert!(validate_endpoint("http://lific.example.test")
        .unwrap_err()
        .is_refused());
    assert!(validate_endpoint("").unwrap_err().is_refused());
    assert!(validate_endpoint("ftp://127.0.0.1")
        .unwrap_err()
        .is_refused());
}

#[tokio::test]
async fn discovery_posts_a_lific_person_blocker() {
    let (base_url, _) = spawn_lific_mock().await;
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("lific.key");
    std::fs::write(&key, "test-key").unwrap();
    let client = LificClient::new(LificConfig::new(base_url, &key)).unwrap();
    let note = "Paseo decision\nPrepare a repair?";
    let wait = client.add_user_wait(10, "operator", note).await.unwrap();
    assert_eq!(wait.id, Some(42));
    assert_eq!(wait.username.as_deref(), Some("operator"));
    assert_eq!(wait.note.as_deref(), Some(note));
    assert!(client.add_user_wait(0, "operator", note).await.is_err());
    assert!(client.add_user_wait(10, "", note).await.is_err());
}

#[tokio::test]
async fn lific_client_retries_get_not_post_and_rotates_token() {
    let (base_url, state) = spawn_lific_mock().await;
    let dir = tempfile::tempdir().unwrap();
    let key_file = dir.path().join("lific.key");
    std::fs::write(&key_file, "token-v1\n").unwrap();

    let mut cfg = LificConfig::new(base_url, &key_file);
    cfg.retry_base_delay = Duration::from_millis(10);
    cfg.request_timeout = Duration::from_millis(150);
    let client = LificClient::new(cfg).unwrap();

    assert!(matches!(
        client.comments_page(10, 200, 0).await.unwrap_err(),
        AdapterError::Refused {
            status: Some(413),
            ..
        }
    ));
    assert!(matches!(
        client.comments_page(10, 200, 1).await.unwrap_err(),
        AdapterError::OversizedTrackerComment
    ));
    assert_eq!(client.comments_page(10, 200, 2).await.unwrap()[0]["id"], 1);

    // First GET hits 503 then retries and succeeds.
    let projects = client.projects().await.unwrap();
    assert_eq!(
        projects,
        vec![Project {
            id: 1,
            identifier: "LAB".into(),
            name: Some("Lab".into())
        }]
    );
    assert_eq!(state.flaky_get_hits.load(Ordering::SeqCst), 2);

    // Rotate key on disk without rebuilding client.
    std::fs::write(&key_file, "token-v2\n").unwrap();

    let issues = client.issues().await.unwrap();
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].identifier, "LAB-10");
    let qs = client.questions(&issues[0]);
    assert_eq!(qs.len(), 1);
    assert_eq!(qs[0].owner.as_deref(), Some("operator"));
    assert_eq!(qs[0].note, "Approve deploy?");

    // Verify rotated token arrived on later requests.
    let auths = state.seen_auth.lock().unwrap().clone();
    assert!(auths.iter().any(|h| h == "Bearer token-v1"));
    assert!(auths.iter().any(|h| h == "Bearer token-v2"));

    // Issue outside visible projects is refused.
    let hidden_err = client.issue(99, Some(&projects)).await.unwrap_err();
    assert!(hidden_err.is_refused());

    // 404 maps to Refused with status 404.
    let missing_err = client.issue(404, Some(&projects)).await.unwrap_err();
    assert!(missing_err.is_refused());
    assert_eq!(missing_err.status_code(), Some(404));

    // Optimistic concurrency 409 maps to Conflict.
    let conflict = client.update_status(10, 1, "done").await.unwrap_err();
    assert!(conflict.is_conflict());
    assert_eq!(conflict.status_code(), Some(409));

    let updated = client.update_status(10, 3, "done").await.unwrap();
    assert_eq!(updated.status, "done");
    assert_eq!(updated.seq, Some(4));

    // POST does NOT auto-retry on 503 (preventing duplicate issue creation).
    let failed_post = client
        .create_issue(&CreateIssueRequest {
            project_id: 1,
            title: "trigger-503".into(),
            description: "desc".into(),
            source: "order-up:test".into(),
            labels: vec![],
        })
        .await
        .unwrap_err();
    assert!(failed_post.is_retryable());
    assert_eq!(failed_post.status_code(), Some(503));
    assert_eq!(state.post_hits.load(Ordering::SeqCst), 1);

    // Lost creation recovery via `created_with` fetches full issue only for candidate.
    let found = client
        .created_with(1, "order-up:ci-flake/deadbeef", "NonMatching", "marker-xyz")
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id, 10);

    // Comment, resolve, link.
    let c = client.comment(10, "hello").await.unwrap();
    assert_eq!(c["content"], "hello");
    let r = client.resolve("LAB-10").await.unwrap();
    assert_eq!(r["identifier"], "LAB-10");
    let l = client.link("LAB-42", "LAB-10").await.unwrap();
    assert_eq!(l["relation_type"], "relates_to");

    // Timeout and malformed JSON handling.
    let timeout_err = client
        .call::<Value>(reqwest::Method::GET, "/slow", None)
        .await
        .unwrap_err();
    assert!(matches!(timeout_err, AdapterError::Timeout { .. }));

    let bad_json = client
        .call::<Value>(reqwest::Method::GET, "/bad-json", None)
        .await
        .unwrap_err();
    assert!(matches!(bad_json, AdapterError::Malformed { .. }));
}

#[test]
fn lific_questions_default_note_and_empty_owner() {
    let issue = Issue {
        id: 1,
        identifier: "LAB-1".into(),
        project_id: 1,
        title: "T".into(),
        description: None,
        status: "active".into(),
        seq: Some(1),
        source: None,
        labels: vec![],
        waits: vec![WaitRecord {
            kind: Some("user".into()),
            ..Default::default()
        }],
        extra: Default::default(),
    };
    let qs = order_up_adapters::tracker::extract_questions(&issue);
    assert_eq!(qs.len(), 1);
    assert_eq!(qs[0].owner, None);
    assert_eq!(qs[0].note, "A decision is waiting.");
}

#[test]
fn wait_record_preserves_id_state_and_extra_fields() {
    let raw = json!({
        "id": 77,
        "kind": "user",
        "state": "holding",
        "username": "alice",
        "note": "Confirm target",
        "created_at": "2026-12-10T10:00:00Z"
    });
    let wait: WaitRecord = serde_json::from_value(raw).unwrap();
    assert_eq!(wait.id, Some(77));
    assert_eq!(wait.state.as_deref(), Some("holding"));
    assert_eq!(wait.username.as_deref(), Some("alice"));
    assert_eq!(
        wait.extra.get("created_at").and_then(Value::as_str),
        Some("2026-12-10T10:00:00Z")
    );
    let roundtrip = serde_json::to_value(&wait).unwrap();
    assert_eq!(roundtrip["id"], 77);
    assert_eq!(roundtrip["state"], "holding");
    assert_eq!(roundtrip["created_at"], "2026-12-10T10:00:00Z");
}

// ---------------------------------------------------------------------------
// 2. Ntfy notification channel tests
// ---------------------------------------------------------------------------

struct RecordOnlyChannel;

#[async_trait]
impl NotifyChannel for RecordOnlyChannel {
    fn name(&self) -> &'static str {
        "RecordOnly"
    }
    fn capabilities(&self) -> &'static [Capability] {
        &[Capability::Record]
    }
    async fn notify(&self, _: &str, _: &Notification, _: Option<&str>) -> AdapterResult<bool> {
        panic!("RecordOnly channel must not be asked to push")
    }
}

#[tokio::test]
async fn ntfy_headers_and_announce_failure_isolation() {
    type ReceivedPush = (String, BTreeMap<String, String>, String);
    let received: Arc<Mutex<Vec<ReceivedPush>>> = Arc::new(Mutex::new(Vec::new()));
    let recv_clone = received.clone();

    let app = Router::new().route(
        "/{topic}",
        post(
            move |AxumPath(topic): AxumPath<String>, headers: HeaderMap, body: String| {
                let recv = recv_clone.clone();
                async move {
                    if topic == "broken" {
                        return StatusCode::INTERNAL_SERVER_ERROR;
                    }
                    let mut map = BTreeMap::new();
                    for (k, v) in &headers {
                        if let Ok(s) = v.to_str() {
                            map.insert(k.as_str().to_ascii_lowercase(), s.to_string());
                        }
                    }
                    recv.lock().unwrap().push((topic, map, body));
                    StatusCode::OK
                }
            },
        ),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("ntfy.token");
    std::fs::write(&token_file, "secret-ntfy-tok\n").unwrap();

    let ok_channel: Arc<dyn NotifyChannel> = Arc::new(
        NtfyClient::new(
            NtfyConfig::new(format!("http://{addr}/"), "order-up-alerts")
                .with_token_file(&token_file),
        )
        .unwrap(),
    );
    let bad_channel: Arc<dyn NotifyChannel> =
        Arc::new(NtfyClient::new(NtfyConfig::new(format!("http://{addr}"), "broken")).unwrap());
    let record_channel: Arc<dyn NotifyChannel> = Arc::new(RecordOnlyChannel);

    let report = announce(
        &[record_channel, bad_channel, ok_channel],
        "operator",
        &Notification::new("Needs decision", "Order #7 is waiting"),
        Some("https://order-up.example.test/calls"),
    )
    .await;

    assert_eq!(report.sent, 1);
    assert_eq!(report.failed.len(), 1);
    assert!(report.failed[0].contains("NtfyChannel"));

    let items = received.lock().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].0, "order-up-alerts");
    assert_eq!(
        items[0].1.get("title").map(String::as_str),
        Some("Needs decision")
    );
    assert_eq!(
        items[0].1.get("tags").map(String::as_str),
        Some("construction")
    );
    assert_eq!(
        items[0].1.get("click").map(String::as_str),
        Some("https://order-up.example.test/calls")
    );
    assert_eq!(
        items[0].1.get("authorization").map(String::as_str),
        Some("Bearer secret-ntfy-tok")
    );
    assert_eq!(items[0].2, "Order #7 is waiting");

    // Empty config is refused.
    assert!(NtfyClient::new(NtfyConfig::new("", "topic")).is_err());
    assert!(NtfyClient::new(NtfyConfig::new("https://ntfy.sh", "")).is_err());
}

// ---------------------------------------------------------------------------
// 3. GitHub CLI adapter + CI / review / flake / lifecycle tests
// ---------------------------------------------------------------------------

#[test]
fn github_pr_url_preserves_adapter_error_precedence() {
    const INVALID: &str = "Expected a GitHub pull request URL";
    const OVERFLOW: &str = "Invalid pull request number";

    let check_error = |url: &str, expected: &str| match parse_pr_url(url) {
        Err(AdapterError::Malformed { message }) => assert_eq!(message, expected, "{url:?}"),
        other => panic!("expected malformed for {url:?}, got {other:?}"),
    };

    assert_eq!(
        parse_pr_url("https://github.com/._-Org/PuLL/pull/18446744073709551615/").unwrap(),
        ("._-org/pull".to_owned(), u64::MAX)
    );
    check_error("https://github.com/O/R/pull/18446744073709551616", OVERFLOW);
    let long = "9".repeat(4096);
    check_error(&format!("https://github.com/O/R/pull/{long}/"), OVERFLOW);
    check_error(&format!("https://github.com/O/R/pull/{long}x"), INVALID);

    // Invalid spelling takes precedence even when the decimal alone would overflow.
    for digits in ["1", "18446744073709551616"] {
        for url in [
            format!("http://github.com/O/R/pull/{digits}"),
            format!("https://GitHub.com/O/R/pull/{digits}"),
            format!("https://github.com/Ö/R/pull/{digits}"),
            format!("https://github.com/O//pull/{digits}"),
            format!("https://github.com/./R/pull/{digits}"),
            format!("https://github.com/O/../pull/{digits}/"),
            format!("https://github.com/O/R/extra/pull/{digits}"),
            format!("https://github.com/O/R/Pull/{digits}"),
            format!("https://github.com/O/R/pulls/{digits}"),
            format!("https://github.com/O/R/-/merge_requests/{digits}"),
            format!("https://github.com/O/R/pull/0{digits}"),
            format!("https://github.com/O/R/pull/+{digits}"),
            format!("https://github.com/O/R/pull/{digits}//"),
            format!("https://github.com/O/R/pull/{digits}?q"),
            format!("https://github.com/O/R/pull/{digits}#files"),
            format!("https://github.com/O/R/pull/{digits}\n"),
        ] {
            check_error(&url, INVALID);
        }
    }
}

#[test]
fn github_url_and_lifecycle_validation() {
    assert_eq!(
        parse_pr_url("https://github.com/Example/order-up/pull/134/").unwrap(),
        ("example/order-up".into(), 134)
    );
    assert!(parse_pr_url("https://github.com/operator/../pull/1").is_err());
    assert!(parse_pr_url("https://gitlab.com/example/order-up/pull/1").is_err());

    let observed = parse_rfc3339_utc("2026-12-09T20:00:00Z").unwrap();
    let valid_merged = json!({
        "number": 134,
        "html_url": "https://github.com/example/order-up/pull/134",
        "base": {"repo": {"full_name": "example/order-up"}},
        "state": "closed",
        "created_at": "2026-12-09T18:00:00Z",
        "merged_at": "2026-12-09T19:00:00Z",
        "closed_at": "2026-12-09T19:00:00Z"
    });
    let receipt = validate_pr_lifecycle("example/order-up", 134, &valid_merged, observed).unwrap();
    assert!(receipt.merged_at.is_some());

    // Reject merged > closed.
    let bad_order = json!({
        "number": 134,
        "html_url": "https://github.com/example/order-up/pull/134",
        "base": {"repo": {"full_name": "example/order-up"}},
        "state": "closed",
        "created_at": "2026-12-09T18:00:00Z",
        "merged_at": "2026-12-09T19:05:00Z",
        "closed_at": "2026-12-09T19:00:00Z"
    });
    assert!(validate_pr_lifecycle("example/order-up", 134, &bad_order, observed).is_err());

    // Reject naive timestamp without UTC offset.
    assert!(parse_rfc3339_utc("2026-12-09T18:00:00").is_err());
}

#[test]
fn github_ci_classifiers_owner_reviews_and_flakes() {
    assert!(
        classify_ci_billing(
            "\"The job was not started because recent account payments have failed or your spending limit needs to be increased.\"\n"
        )
        .unwrap()
    );
    assert!(!classify_ci_billing("\"Some unrelated failure\"\n").unwrap());

    let step_start = parse_rfc3339_utc("2026-12-09T10:00:00Z").unwrap();
    let step_end = parse_rfc3339_utc("2026-12-09T10:01:00Z").unwrap();
    let runner_log = b"2026-12-09T10:00:15.123456Z ERROR: Playwright does not support chromium on ubuntu24.04-x64\n2026-12-09T10:00:15.200000Z ##[error]Process completed with exit code 1.\n";
    assert!(classify_ci_runner_image(runner_log, step_start, step_end));
    let outside_log = b"2026-12-09T10:05:15.123456Z ERROR: Playwright does not support chromium on ubuntu24.04-x64\n2026-12-09T10:05:15.200000Z ##[error]Process completed with exit code 1.\n";
    assert!(!classify_ci_runner_image(outside_log, step_start, step_end));

    // Owner reviews: later approval supersedes earlier CHANGES_REQUESTED, newer COMMENTED survives.
    let summary = reduce_owner_reviews(
        vec![
            RawOwnerReview {
                id: 1,
                body: Some("fix this".into()),
                submitted_at: "2026-12-09T10:00:00Z".into(),
                state: "CHANGES_REQUESTED".into(),
            },
            RawOwnerReview {
                id: 2,
                body: Some("LGTM".into()),
                submitted_at: "2026-12-09T11:00:00Z".into(),
                state: "APPROVED".into(),
            },
            RawOwnerReview {
                id: 3,
                body: Some("".into()),
                submitted_at: "2026-12-09T12:00:00Z".into(),
                state: "COMMENTED".into(),
            },
            RawOwnerReview {
                id: 4,
                body: Some("   ".into()),
                submitted_at: "2026-12-09T12:05:00Z".into(),
                state: "COMMENTED".into(),
            },
        ],
        vec![RawInlineComment {
            id: 100,
            review: Some(3),
            body: Some("nit: rename variable".into()),
            path: Some("src/lib.rs".into()),
            line: Some(12),
            side: Some("RIGHT".into()),
            original_line: Some(12),
        }],
        5,
    );
    assert_eq!(summary.approved_at.as_deref(), Some("2026-12-09T11:00:00Z"));
    assert_eq!(summary.ignored_non_owner, 5);
    assert!(!summary.invalid_review_states);
    assert_eq!(summary.reviews.len(), 1);
    assert_eq!(summary.reviews[0].id, 3);
    assert_eq!(summary.reviews[0].comments.len(), 1);
    assert_eq!(summary.reviews[0].comments[0].body, "nit: rename variable");

    // Malformed / non-canonical submitted owner review states must NOT silently collapse
    // into an apparently clean empty feedback list.
    for bad_state in ["changes_requested", " approved ", "UNKNOWN", "PENDING"] {
        let invalid = reduce_owner_reviews(
            vec![RawOwnerReview {
                id: 99,
                body: Some("please fix".into()),
                submitted_at: "2026-12-09T13:00:00Z".into(),
                state: bad_state.into(),
            }],
            vec![],
            0,
        );
        assert!(
            invalid.invalid_review_states,
            "reduce_owner_reviews must flag invalid state {bad_state:?}"
        );
        assert!(invalid.reviews.is_empty());
        assert!(invalid.approved_at.is_none());
    }

    // Flaky rerun detection & step test name extraction.
    let jobs = vec![
        CheckRunSummary {
            database_id: 101,
            name: "rust".into(),
            status: "COMPLETED".into(),
            conclusion: Some("FAILURE".into()),
            completed_at: Some("2026-12-09T10:00:00Z".into()),
            details_url: "https://github.com/example/order-up/actions/runs/50/job/101".into(),
            workflow_run_id: Some(50),
            run_attempt: Some(1),
        },
        CheckRunSummary {
            database_id: 102,
            name: "rust".into(),
            status: "COMPLETED".into(),
            conclusion: Some("SUCCESS".into()),
            completed_at: Some("2026-12-09T10:10:00Z".into()),
            details_url: "https://github.com/example/order-up/actions/runs/50/job/102".into(),
            workflow_run_id: Some(50),
            run_attempt: Some(2),
        },
    ];
    let rerun = detect_successful_rerun(&jobs).unwrap();
    assert_eq!(rerun.database_id, 102);

    let log = b"2026-12-09T10:00:05.111Z test db::wal::crash_replay ... FAILED\n2026-12-09T10:00:06.111Z test db::read::basic ... ok\n";
    let failed = extract_step_test_names(log, step_start, step_end, TestOutcome::Failed);
    assert!(failed.contains("db::wal::crash_replay"));
    assert!(!failed.contains("db::read::basic"));
}

#[tokio::test]
async fn gh_cli_client_graphql_pagination_and_billing_diagnosis() {
    let head = "a".repeat(40);
    let page1 = json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": true, "endCursor": "cursor-1"},
                    "nodes": [
                        {
                            "databaseId": 500,
                            "name": "ci",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://github.com/example/order-up/actions/runs/77/job/88",
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                        },
                        {
                            "databaseId": 501,
                            "name": "third-party",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://example.com/1",
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 99999}, "workflowRun": null}
                        },
                        {
                            "databaseId": 502,
                            "name": "optional-no-app",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://example.com/2",
                            "isRequired": false,
                            "checkSuite": {"app": null, "workflowRun": null}
                        },
                        {}
                    ]
                }}
            }}]}
        }}}
    });
    let page2 = json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": []
                }}
            }}]}
        }}}
    });
    let job_resp = json!({
        "id": 88,
        "run_id": 77,
        "head_sha": head,
        "status": "completed",
        "conclusion": "failure",
        "check_run_url": "https://api.github.com/repos/example/order-up/check-runs/500",
        "steps": []
    });
    let annotations = "\"The job was not started because recent account payments have failed or your spending limit needs to be increased.\"\n";

    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&page1).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&page2).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&job_resp).unwrap()),
        MockCommandRunner::ok_stdout(annotations.as_bytes().to_vec()),
    ]);
    let gh = GhCliClient::new(runner.clone());

    let report = gh
        .required_ci_checks("example/order-up", 134, &head)
        .await
        .unwrap();
    assert_eq!(report.single_job_failures.len(), 1);
    assert_eq!(report.single_job_failures[0].database_id, 500);
    assert!(!report.groups.contains_key("third-party"));

    let reason = gh
        .diagnose_ci_failure("example/order-up", &head, &report.single_job_failures[0])
        .await
        .unwrap();
    assert_eq!(reason, Some(CiFailureReason::Billing));
}

#[tokio::test]
async fn gh_cli_client_required_ci_checks_rejects_duplicate_keys_and_missing_page_info() {
    let head = "b".repeat(40);
    // Duplicate keys (including sensitive text) in raw GraphQL JSON must fail closed
    // with a fixed diagnostic that never echoes untrusted key names.
    let dup_page = format!(
        r#"{{"data":{{"repository":{{"pullRequest":{{"state":"OPEN","headRefOid":"{head}","commits":{{"nodes":[{{"commit":{{"oid":"{head}","statusCheckRollup":{{"contexts":{{"pageInfo":{{"hasNextPage":false,"endCursor":null}},"nodes":[{{"/srv/private/host_secret_path_xyz":1,"/srv/private/host_secret_path_xyz":2,"databaseId":500,"name":"ci","status":"COMPLETED","conclusion":"SUCCESS","conclusion":"FAILURE","completedAt":"2026-12-09T10:00:00Z","detailsUrl":"https://github.com/example/order-up/actions/runs/77/job/88","isRequired":false,"isRequired":true,"checkSuite":{{"app":{{"databaseId":15368}},"workflowRun":{{"databaseId":77,"runAttempt":1}}}}}}]}}}}}}}}]}}}}}}}}}}"#
    );
    let runner_dup =
        MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(dup_page.into_bytes())]);
    let err_dup = GhCliClient::new(runner_dup)
        .required_ci_checks("example/order-up", 134, &head)
        .await
        .unwrap_err();
    let err_dup_msg = err_dup.to_string();
    assert!(
        err_dup_msg.contains("Invalid GraphQL JSON from gh"),
        "expected fixed duplicate-key rejection in CLI required_ci_checks, got: {err_dup_msg}"
    );
    assert!(
        !err_dup_msg.contains("host_secret_path_xyz") && !err_dup_msg.contains("/srv/private/"),
        "sensitive duplicate key must never leak into CLI AdapterError: {err_dup_msg}"
    );

    // Missing or non-boolean `pageInfo.hasNextPage` must fail closed instead of defaulting false.
    for bad_pi in [json!({}), json!({ "hasNextPage": "false" })] {
        let bad_page = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/example/order-up/pull/134",
                "number": 134,
                "state": "OPEN",
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {"contexts": {
                        "pageInfo": bad_pi,
                        "nodes": [{
                            "databaseId": 500,
                            "name": "ci",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://github.com/example/order-up/actions/runs/77/job/88",
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                        }]
                    }}
                }}]}
            }}}
        });
        let runner_pi = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            serde_json::to_vec(&bad_page).unwrap(),
        )]);
        let err_pi = GhCliClient::new(runner_pi)
            .required_ci_checks("example/order-up", 134, &head)
            .await
            .unwrap_err();
        assert!(
            err_pi.to_string().contains("hasNextPage"),
            "missing/invalid hasNextPage must fail closed in CLI required_ci_checks, got: {err_pi}"
        );
    }

    // Partial GraphQL errors alongside non-null `data` (on page 1 or any subsequent page,
    // e.g., leaving a newer successful rerun without `workflowRun`) MUST fail closed in CLI.
    let partial_err_p1 = json!({
        "data": {"repository": {"pullRequest": {
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": [
                        {
                            "databaseId": 500,
                            "name": "ci",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://github.com/example/order-up/actions/runs/77/job/88",
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                        },
                        {
                            "databaseId": 501,
                            "name": "ci",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://github.com/example/order-up/actions/runs/77/job/89",
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": null}
                        }
                    ]
                }}
            }}]}
        }}},
        "errors": [{"message": "Could not resolve workflowRun"}]
    });
    let err_partial_p1 =
        GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            serde_json::to_vec(&partial_err_p1).unwrap(),
        )]))
        .required_ci_checks("example/order-up", 134, &head)
        .await
        .unwrap_err();
    assert!(
        err_partial_p1
            .to_string()
            .contains("Incomplete GraphQL required-check response from GitHub"),
        "CLI page 1 partial GraphQL error must fail closed, got: {err_partial_p1}"
    );
    let clean_p1 = json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": true, "endCursor": "cur-1"},
                    "nodes": [{
                        "databaseId": 500,
                        "name": "ci",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "completedAt": "2026-12-09T10:00:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/77/job/88",
                        "isRequired": true,
                        "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                    }]
                }}
            }}]}
        }}}
    });
    let err_partial_p2 = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&clean_p1).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&partial_err_p1).unwrap()),
    ]))
    .required_ci_checks("example/order-up", 134, &head)
    .await
    .unwrap_err();
    assert!(
        err_partial_p2
            .to_string()
            .contains("Incomplete GraphQL required-check response from GitHub"),
        "CLI page 2 partial GraphQL error must fail closed, got: {err_partial_p2}"
    );

    // Nonzero `gh api graphql` exit (with partial data on stdout and untrusted error
    // text on stderr) MUST map to the fixed safe malformed error on BOTH page 1 and page 2,
    // without leaking stderr text.
    let nonzero_output = || {
        Ok(CommandOutput {
            status_code: Some(1),
            stdout: serde_json::to_vec(&partial_err_p1).unwrap(),
            stderr: b"gh: secret_graphql_stderr_leak_xyz".to_vec(),
        })
    };
    let err_nz_p1 = GhCliClient::new(MockCommandRunner::new(vec![nonzero_output()]))
        .required_ci_checks("example/order-up", 134, &head)
        .await
        .unwrap_err();
    assert!(matches!(err_nz_p1, AdapterError::Malformed { .. }));
    assert!(err_nz_p1
        .to_string()
        .contains("Incomplete GraphQL required-check response from GitHub"));
    assert!(!err_nz_p1
        .to_string()
        .contains("secret_graphql_stderr_leak_xyz"));

    let err_nz_p2 = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&clean_p1).unwrap()),
        nonzero_output(),
    ]))
    .required_ci_checks("example/order-up", 134, &head)
    .await
    .unwrap_err();
    assert!(matches!(err_nz_p2, AdapterError::Malformed { .. }));
    assert!(err_nz_p2
        .to_string()
        .contains("Incomplete GraphQL required-check response from GitHub"));
    assert!(!err_nz_p2
        .to_string()
        .contains("secret_graphql_stderr_leak_xyz"));

    // Conflicting duplicate `databaseId` across required-check pagination pages (e.g. page 1
    // has a fresh failure, page 2 replaces the same `databaseId` with an older failure that
    // would satisfy the grace period early, or reuses the same `databaseId` under a different
    // check name) MUST fail closed with `Malformed`, while exact identical overlaps succeed.
    let dup_check_p1 = serde_json::json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": true, "endCursor": "c1"},
                    "nodes": [{
                        "__typename": "CheckRun",
                        "databaseId": 901,
                        "name": "cargo test",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "completedAt": "2026-12-09T10:09:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/1/job/901",
                        "isRequired": true,
                        "checkSuite": {
                            "app": {"databaseId": 15368},
                            "workflowRun": {"databaseId": 1, "runAttempt": 1}
                        }
                    }]
                }}
            }}]}
        }}}
    });
    let dup_check_p2_older = serde_json::json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": [{
                        "__typename": "CheckRun",
                        "databaseId": 901,
                        "name": "cargo test",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "completedAt": "2026-12-09T10:00:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/1/job/901",
                        "isRequired": true,
                        "checkSuite": {
                            "app": {"databaseId": 15368},
                            "workflowRun": {"databaseId": 1, "runAttempt": 1}
                        }
                    }]
                }}
            }}]}
        }}}
    });
    let dup_check_p2_renamed = serde_json::json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": [{
                        "__typename": "CheckRun",
                        "databaseId": 901,
                        "name": "other check",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "completedAt": "2026-12-09T10:09:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/1/job/901",
                        "isRequired": true,
                        "checkSuite": {
                            "app": {"databaseId": 15368},
                            "workflowRun": {"databaseId": 1, "runAttempt": 1}
                        }
                    }]
                }}
            }}]}
        }}}
    });
    let dup_check_p2_optional = serde_json::json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": [{
                        "__typename": "CheckRun",
                        "databaseId": 901,
                        "name": "cargo test",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "completedAt": "2026-12-09T10:09:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/1/job/901",
                        "isRequired": false,
                        "checkSuite": {
                            "app": {"databaseId": 15368},
                            "workflowRun": {"databaseId": 1, "runAttempt": 1}
                        }
                    }]
                }}
            }}]}
        }}}
    });
    let dup_check_p2_other_app = serde_json::json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": [{
                        "__typename": "CheckRun",
                        "databaseId": 901,
                        "name": "cargo test",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "completedAt": "2026-12-09T10:09:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/1/job/901",
                        "isRequired": true,
                        "checkSuite": {
                            "app": {"databaseId": 99999},
                            "workflowRun": {"databaseId": 1, "runAttempt": 1}
                        }
                    }]
                }}
            }}]}
        }}}
    });
    let dup_check_p2_identical = serde_json::json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": [
                        {},
                        {
                            "__typename": "CheckRun",
                            "databaseId": 902,
                            "name": "optional lint",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "isRequired": false,
                            "checkSuite": {"app": {"databaseId": 15368}}
                        },
                        {
                            "__typename": "CheckRun",
                            "databaseId": 901,
                            "name": "cargo test",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:09:00Z",
                            "detailsUrl": "https://github.com/example/order-up/actions/runs/1/job/901",
                            "isRequired": true,
                            "checkSuite": {
                                "app": {"databaseId": 15368},
                                "workflowRun": {"databaseId": 1, "runAttempt": 1}
                            }
                        }
                    ]
                }}
            }}]}
        }}}
    });
    for (label, p2) in [
        ("conflicting older completedAt", &dup_check_p2_older),
        ("conflicting check name", &dup_check_p2_renamed),
        ("conflicting isRequired attribution", &dup_check_p2_optional),
        (
            "conflicting app databaseId attribution",
            &dup_check_p2_other_app,
        ),
    ] {
        let err = GhCliClient::new(MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(serde_json::to_vec(&dup_check_p1).unwrap()),
            MockCommandRunner::ok_stdout(serde_json::to_vec(p2).unwrap()),
        ]))
        .required_ci_checks("example/order-up", 134, &head)
        .await
        .unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "CLI required_ci_checks must reject {label} with Malformed, got: {err:?}"
        );
    }
    let dup_check_p1_optional_conflict = serde_json::json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": true, "endCursor": "c-opt"},
                    "nodes": [{
                        "__typename": "CheckRun",
                        "databaseId": 902,
                        "name": "optional lint",
                        "status": "COMPLETED",
                        "conclusion": "SUCCESS",
                        "completedAt": "2026-12-09T10:01:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/2/job/902",
                        "isRequired": false,
                        "checkSuite": {
                            "app": {"databaseId": 15368},
                            "workflowRun": {"databaseId": 2, "runAttempt": 1}
                        }
                    }]
                }}
            }}]}
        }}}
    });
    let dup_check_p2_optional_conflict = serde_json::json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/134",
            "number": 134,
            "state": "OPEN",
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": [{
                        "__typename": "CheckRun",
                        "databaseId": 902,
                        "name": "optional lint",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "completedAt": "2026-12-09T10:05:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/2/job/902",
                        "isRequired": false,
                        "checkSuite": {
                            "app": {"databaseId": 15368},
                            "workflowRun": {"databaseId": 2, "runAttempt": 1}
                        }
                    }]
                }}
            }}]}
        }}}
    });
    let opt_conflict_err = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&dup_check_p1_optional_conflict).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&dup_check_p2_optional_conflict).unwrap()),
    ]))
    .required_ci_checks("example/order-up", 134, &head)
    .await
    .unwrap_err();
    assert!(
        matches!(opt_conflict_err, AdapterError::Malformed { .. }),
        "CLI required_ci_checks must reject conflicting optional CheckRun completion evidence, got: {opt_conflict_err:?}"
    );
    let identical_ci = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&dup_check_p1).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&dup_check_p2_identical).unwrap()),
    ]))
    .required_ci_checks("example/order-up", 134, &head)
    .await
    .unwrap();
    assert_eq!(identical_ci.groups["cargo test"].len(), 1);
    assert_eq!(
        identical_ci.groups["cargo test"][0].completed_at.as_deref(),
        Some("2026-12-09T10:09:00Z")
    );

    // CLI `owner_reviews` MUST strictly reject duplicate JSON keys (e.g. conflicting
    // `"state":"CHANGES_REQUESTED"` followed by `"state":"APPROVED"`) before filtering
    // or reduction, returning `AdapterError::Malformed` rather than a clean empty approval.
    let dup_reviews_raw = format!(
        r#"[{{"id":42,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","state":"APPROVED","body":"fix this"}}]"#
    );
    let err_dup_rev = GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
        dup_reviews_raw.into_bytes(),
    )]))
    .owner_reviews("example/order-up", 134, &head, "operator")
    .await
    .unwrap_err();
    assert!(
        matches!(err_dup_rev, AdapterError::Malformed { .. }),
        "duplicate state keys in CLI owner_reviews must return Malformed, got: {err_dup_rev:?}"
    );
    assert!(err_dup_rev
        .to_string()
        .contains("Invalid owner review JSON from gh"));

    // Exact-head owner `CHANGES_REQUESTED` with missing, null, non-string, or invalid
    // `submitted_at` MUST return `AdapterError::Malformed` (never silently discarded),
    // while legitimate draft `PENDING` reviews with `submitted_at: null` are skipped cleanly.
    for bad_ts_json in [
        format!(
            r#"[{{"id":43,"user":{{"login":"operator"}},"commit_id":"{head}","state":"CHANGES_REQUESTED","body":"missing ts"}}]"#
        ),
        format!(
            r#"[{{"id":44,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":null,"state":"CHANGES_REQUESTED","body":"null ts"}}]"#
        ),
        format!(
            r#"[{{"id":45,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":12345,"state":"CHANGES_REQUESTED","body":"int ts"}}]"#
        ),
        format!(
            r#"[{{"id":46,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"zzzz-not-a-timestamp","state":"CHANGES_REQUESTED","body":"bad ts"}}]"#
        ),
        format!(
            r#"[{{"id":461,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"9999-12-31T23:59:59-01:00","state":"CHANGES_REQUESTED","body":"utc year 10000 overflow"}}]"#
        ),
        format!(
            r#"[{{"id":462,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"0000-01-01T00:00:00+01:00","state":"CHANGES_REQUESTED","body":"utc year -1 underflow"}}]"#
        ),
        format!(
            r#"[{{"id":463,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z\n","state":"CHANGES_REQUESTED","body":"trailing newline"}}]"#
        ),
    ] {
        let err_ts = GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            bad_ts_json.into_bytes(),
        )]))
        .owner_reviews("example/order-up", 134, &head, "operator")
        .await
        .unwrap_err();
        assert!(
            matches!(err_ts, AdapterError::Malformed { .. }),
            "invalid/missing submitted_at on submitted owner review must return Malformed, got: {err_ts:?}"
        );
    }
    let pending_draft_json = format!(
        r#"[{{"id":47,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":null,"state":"PENDING","body":"draft"}}]"#
    );
    let pending_summary =
        GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            pending_draft_json.into_bytes(),
        )]))
        .owner_reviews("example/order-up", 134, &head, "operator")
        .await
        .unwrap();
    assert!(!pending_summary.invalid_review_states);
    assert!(pending_summary.reviews.is_empty());

    // Owner reviews with missing, null, non-string, or invalid `commit_id` MUST fail
    // closed with `AdapterError::Malformed` before head filtering (never silently dropped
    // as an unrelated commit), while valid older-head 40-hex SHAs and draft `PENDING`
    // reviews with `commit_id: null, submitted_at: null` are skipped cleanly.
    for bad_commit_json in [
        r#"[{"id":48,"user":{"login":"operator"},"submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"missing commit_id"}]"#.to_owned(),
        r#"[{"id":49,"user":{"login":"operator"},"commit_id":null,"submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"null commit_id"}]"#.to_owned(),
        r#"[{"id":50,"user":{"login":"operator"},"commit_id":12345,"submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"int commit_id"}]"#.to_owned(),
        r#"[{"id":51,"user":{"login":"operator"},"commit_id":"not-a-40-hex-sha","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"short commit_id"}]"#.to_owned(),
    ] {
        let err_commit =
            GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
                bad_commit_json.into_bytes(),
            )]))
            .owner_reviews("example/order-up", 134, &head, "operator")
            .await
            .unwrap_err();
        assert!(
            matches!(err_commit, AdapterError::Malformed { .. }),
            "malformed owner commit_id must return Malformed, got: {err_commit:?}"
        );
    }
    let older_head = "9".repeat(40);
    let older_and_pending_null_commit = format!(
        r#"[{{"id":52,"user":{{"login":"operator"}},"commit_id":"{older_head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"older commit"}},{{"id":53,"user":{{"login":"operator"}},"commit_id":null,"submitted_at":null,"state":"PENDING","body":"draft"}}]"#
    );
    let skipped_ok = GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
        older_and_pending_null_commit.into_bytes(),
    )]))
    .owner_reviews("example/order-up", 134, &head, "operator")
    .await
    .unwrap();
    assert!(!skipped_ok.invalid_review_states);
    assert!(skipped_ok.reviews.is_empty());

    // Mixed/uppercase ASCII hex for the SAME head SHA MUST match case-insensitively and
    // preserve the owner's `CHANGES_REQUESTED` review (never silently discarded).
    let upper_head = head.to_ascii_uppercase();
    let mixed_case_same_head = format!(
        r#"[{{"id":54,"user":{{"login":"operator"}},"commit_id":"{upper_head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"mixed-case sha"}}]"#
    );
    let mixed_ok = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(mixed_case_same_head.into_bytes()),
        MockCommandRunner::ok_stdout(Vec::new()),
    ]))
    .owner_reviews("example/order-up", 134, &head, "operator")
    .await
    .unwrap();
    assert!(!mixed_ok.invalid_review_states);
    assert_eq!(mixed_ok.reviews.len(), 1);
    assert_eq!(mixed_ok.reviews[0].id, 54);
    assert_eq!(mixed_ok.reviews[0].state, "CHANGES_REQUESTED");

    // Missing, null, non-string, or blank `user.login` MUST fail closed with `Malformed`
    // rather than being silently ignored as a non-owner review.
    for (label, bad_user_raw) in [
        (
            "missing user",
            format!(
                r#"[{{"id":55,"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"missing user"}}]"#
            ),
        ),
        (
            "null user",
            format!(
                r#"[{{"id":56,"user":null,"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"null user"}}]"#
            ),
        ),
        (
            "null login",
            format!(
                r#"[{{"id":57,"user":{{"login":null}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"null login"}}]"#
            ),
        ),
        (
            "non-string login",
            format!(
                r#"[{{"id":58,"user":{{"login":123}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"non-string login"}}]"#
            ),
        ),
        (
            "blank login",
            format!(
                r#"[{{"id":59,"user":{{"login":"   "}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"blank login"}}]"#
            ),
        ),
        (
            "padded owner login",
            format!(
                r#"[{{"id":60,"user":{{"login":" operator "}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"padded owner"}}]"#
            ),
        ),
        (
            "control-char login",
            format!(
                r#"[{{"id":61,"user":{{"login":"operator\n"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"control char"}}]"#
            ),
        ),
    ] {
        let err = GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            bad_user_raw.into_bytes(),
        )]))
        .owner_reviews("example/order-up", 134, &head, "operator")
        .await
        .unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "CLI owner_reviews must reject {label} with Malformed, got: {err:?}"
        );
    }

    // Valid `[bot]` non-owner is ignored while case-insensitive owner (`OPERATOR`) still matches.
    let bot_and_owner_raw = format!(
        r#"[{{"id":62,"user":{{"login":"coderabbitai[bot]"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:04:00Z","state":"CHANGES_REQUESTED","body":"bot"}},{{"id":63,"user":{{"login":"OPERATOR"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"upper owner"}}]"#
    );
    let bot_and_owner = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(bot_and_owner_raw.into_bytes()),
        MockCommandRunner::ok_stdout(Vec::new()),
    ]))
    .owner_reviews("example/order-up", 134, &head, "operator")
    .await
    .unwrap();
    assert!(!bot_and_owner.invalid_review_states);
    assert_eq!(bot_and_owner.ignored_non_owner, 1);
    assert_eq!(bot_and_owner.reviews.len(), 1);
    assert_eq!(bot_and_owner.reviews[0].id, 63);

    // Non-string `body` MUST fail closed with `Malformed` in CLI `owner_reviews`.
    for (label, bad_body_raw) in [
        (
            "numeric body",
            format!(
                r#"[{{"id":64,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":123}}]"#
            ),
        ),
        (
            "object body",
            format!(
                r#"[{{"id":65,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":{{"text":"fix"}}}}]"#
            ),
        ),
    ] {
        let err = GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            bad_body_raw.into_bytes(),
        )]))
        .owner_reviews("example/order-up", 134, &head, "operator")
        .await
        .unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "CLI owner_reviews must reject {label} with Malformed, got: {err:?}"
        );
    }

    // Exact-head owner `CHANGES_REQUESTED` with empty, null, or missing `body` and zero
    // inline comments MUST be preserved as blocking feedback (never collapsed to clean).
    for (label, empty_cr_raw, expected_id) in [
        (
            "empty string body",
            format!(
                r#"[{{"id":66,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":""}}]"#
            ),
            66u64,
        ),
        (
            "null body",
            format!(
                r#"[{{"id":67,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":null}}]"#
            ),
            67u64,
        ),
        (
            "missing body",
            format!(
                r#"[{{"id":68,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED"}}]"#
            ),
            68u64,
        ),
    ] {
        let empty_cr = GhCliClient::new(MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(empty_cr_raw.into_bytes()),
            MockCommandRunner::ok_stdout(Vec::new()),
        ]))
        .owner_reviews("example/order-up", 134, &head, "operator")
        .await
        .unwrap();
        assert!(!empty_cr.invalid_review_states, "{label}");
        assert_eq!(
            empty_cr.reviews.len(),
            1,
            "CLI owner_reviews must preserve empty-body CHANGES_REQUESTED ({label})"
        );
        assert_eq!(empty_cr.reviews[0].id, expected_id);
        assert_eq!(empty_cr.reviews[0].state, "CHANGES_REQUESTED");
        assert!(empty_cr.reviews[0].comments.is_empty());
    }

    // Direct `reduce_owner_reviews` preserves empty/null/whitespace `CHANGES_REQUESTED`
    // while still dropping empty `COMMENTED` reviews with no inline comments.
    let direct_empty_cr = reduce_owner_reviews(
        vec![
            RawOwnerReview {
                id: 69,
                body: None,
                submitted_at: "2026-12-09T10:05:00Z".into(),
                state: "CHANGES_REQUESTED".into(),
            },
            RawOwnerReview {
                id: 70,
                body: Some("   ".into()),
                submitted_at: "2026-12-09T10:06:00Z".into(),
                state: "COMMENTED".into(),
            },
        ],
        vec![],
        0,
    );
    assert!(!direct_empty_cr.invalid_review_states);
    assert_eq!(direct_empty_cr.reviews.len(), 1);
    assert_eq!(direct_empty_cr.reviews[0].id, 69);
    assert_eq!(direct_empty_cr.reviews[0].state, "CHANGES_REQUESTED");

    // Conflicting duplicate submitted owner review IDs MUST fail closed before approval
    // reduction (same ID with CHANGES_REQUESTED + COMMENTED or CHANGES_REQUESTED + APPROVED),
    // while identical pagination overlap deduplicates cleanly and distinct-ID later APPROVED
    // still supersedes bodyless CHANGES_REQUESTED.
    for (label, second_state, second_ts) in [
        (
            "CHANGES_REQUESTED vs COMMENTED",
            "COMMENTED",
            "2026-12-09T10:05:00Z",
        ),
        (
            "CHANGES_REQUESTED vs APPROVED",
            "APPROVED",
            "2026-12-09T10:06:00Z",
        ),
    ] {
        let dup_conflict = reduce_owner_reviews(
            vec![
                RawOwnerReview {
                    id: 71,
                    body: Some("fix bug".into()),
                    submitted_at: "2026-12-09T10:05:00Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                },
                RawOwnerReview {
                    id: 71,
                    body: Some("".into()),
                    submitted_at: second_ts.into(),
                    state: second_state.into(),
                },
            ],
            vec![],
            0,
        );
        assert!(
            dup_conflict.invalid_review_states,
            "direct reduce_owner_reviews must reject conflicting duplicate ID ({label})"
        );
        assert!(dup_conflict.reviews.is_empty());
        assert!(dup_conflict.approved_at.is_none());
    }
    let identical_dup = reduce_owner_reviews(
        vec![
            RawOwnerReview {
                id: 72,
                body: None,
                submitted_at: "2026-12-09T10:05:00Z".into(),
                state: "CHANGES_REQUESTED".into(),
            },
            RawOwnerReview {
                id: 72,
                body: Some("".into()),
                submitted_at: "2026-12-09T10:05:00+00:00".into(),
                state: "CHANGES_REQUESTED".into(),
            },
        ],
        vec![],
        0,
    );
    assert!(!identical_dup.invalid_review_states);
    assert_eq!(identical_dup.reviews.len(), 1);
    assert_eq!(identical_dup.reviews[0].id, 72);

    let distinct_approved = reduce_owner_reviews(
        vec![
            RawOwnerReview {
                id: 73,
                body: None,
                submitted_at: "2026-12-09T10:05:00Z".into(),
                state: "CHANGES_REQUESTED".into(),
            },
            RawOwnerReview {
                id: 74,
                body: Some("LGTM".into()),
                submitted_at: "2026-12-09T10:06:00Z".into(),
                state: "APPROVED".into(),
            },
        ],
        vec![],
        0,
    );
    assert!(!distinct_approved.invalid_review_states);
    assert!(distinct_approved.reviews.is_empty());
    assert_eq!(
        distinct_approved.approved_at.as_deref(),
        Some("2026-12-09T10:06:00Z")
    );

    // Paginated CLI `owner_reviews` (page 1 has 100 items, page 2 carries conflicting
    // duplicate review ID 80 as COMMENTED or APPROVED) MUST reject with Malformed.
    let mut page1_items = Vec::with_capacity(100);
    page1_items.push(serde_json::json!({
        "id": 80,
        "user": { "login": "operator" },
        "commit_id": head,
        "submitted_at": "2026-12-09T10:05:00Z",
        "state": "CHANGES_REQUESTED",
        "body": "must fix"
    }));
    for filler_idx in 1..100u64 {
        page1_items.push(serde_json::json!({
            "id": 1000 + filler_idx,
            "user": { "login": "other-reviewer" },
            "commit_id": head,
            "submitted_at": "2026-12-09T10:00:00Z",
            "state": "COMMENTED",
            "body": "nit"
        }));
    }
    let page1_bytes = serde_json::to_vec(&page1_items).unwrap();
    for (label, page2_state) in [
        ("cross-page CR vs COMMENTED", "COMMENTED"),
        ("cross-page CR vs APPROVED", "APPROVED"),
    ] {
        let page2_bytes = serde_json::to_vec(&serde_json::json!([{
            "id": 80,
            "user": { "login": "operator" },
            "commit_id": head,
            "submitted_at": "2026-12-09T10:06:00Z",
            "state": page2_state,
            "body": ""
        }]))
        .unwrap();
        let err = GhCliClient::new(MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(page1_bytes.clone()),
            MockCommandRunner::ok_stdout(page2_bytes),
        ]))
        .owner_reviews("example/order-up", 134, &head, "operator")
        .await
        .unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "CLI owner_reviews must reject {label} with Malformed, got: {err:?}"
        );
    }

    // Cross-commit conflicting duplicate submitted owner review IDs (same ID as
    // CHANGES_REQUESTED on `older_head` and APPROVED on `head`, in either order)
    // MUST fail closed BEFORE head filtering.
    for (label, raw_cross_commit) in [
        (
            "older-commit CR then head APPROVED",
            format!(
                r#"[{{"id":81,"user":{{"login":"operator"}},"commit_id":"{older_head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"fix"}},{{"id":81,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:06:00Z","state":"APPROVED","body":"LGTM"}}]"#
            ),
        ),
        (
            "head APPROVED then older-commit CR",
            format!(
                r#"[{{"id":81,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:06:00Z","state":"APPROVED","body":"LGTM"}},{{"id":81,"user":{{"login":"operator"}},"commit_id":"{older_head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"fix"}}]"#
            ),
        ),
    ] {
        let err = GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            raw_cross_commit.into_bytes(),
        )]))
        .owner_reviews("example/order-up", 134, &head, "operator")
        .await
        .unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "CLI owner_reviews must reject cross-commit duplicate ID ({label}), got: {err:?}"
        );
    }

    // Direct `reduce_owner_reviews` also rejects unparseable/out-of-range `submitted_at`
    // without panicking and compares timezone-offset RFC3339 timestamps by UTC instant.
    for bad_direct_ts in [
        "zzzz-not-rfc3339",
        "9999-12-31T23:59:59-01:00",
        "0000-01-01T00:00:00+01:00",
    ] {
        let bad_ts_reduced = reduce_owner_reviews(
            vec![RawOwnerReview {
                id: 48,
                body: Some("fix".into()),
                submitted_at: bad_direct_ts.into(),
                state: "CHANGES_REQUESTED".into(),
            }],
            vec![],
            0,
        );
        assert!(
            bad_ts_reduced.invalid_review_states,
            "direct reduce_owner_reviews must reject {bad_direct_ts:?}"
        );
    }
    let tz_reduced = reduce_owner_reviews(
        vec![
            RawOwnerReview {
                id: 49,
                body: Some("earlier UTC instant despite higher lexical clock".into()),
                submitted_at: "2026-12-09T12:00:00+02:00".into(), // 10:00:00Z
                state: "CHANGES_REQUESTED".into(),
            },
            RawOwnerReview {
                id: 50,
                body: Some("later approval".into()),
                submitted_at: "2026-12-09T10:30:00Z".into(),
                state: "APPROVED".into(),
            },
        ],
        vec![],
        0,
    );
    assert!(!tz_reduced.invalid_review_states);
    assert!(tz_reduced.reviews.is_empty());

    // Fractional-second inversion: `10:00:00.500Z` is AFTER `10:00:00Z` even though `.` < `Z`
    // lexically, so the later `CHANGES_REQUESTED` MUST survive!
    let frac_reduced = reduce_owner_reviews(
        vec![
            RawOwnerReview {
                id: 51,
                body: Some("LGTM".into()),
                submitted_at: "2026-12-09T10:00:00Z".into(),
                state: "APPROVED".into(),
            },
            RawOwnerReview {
                id: 50,
                body: Some("wait, fix this".into()),
                submitted_at: "2026-12-09T10:00:00.500Z".into(),
                state: "CHANGES_REQUESTED".into(),
            },
        ],
        vec![],
        0,
    );
    assert!(!frac_reduced.invalid_review_states);
    assert_eq!(frac_reduced.reviews.len(), 1);
    assert_eq!(frac_reduced.reviews[0].id, 50);

    // Equal UTC instant tie-breaker: review ID breaks ties cleanly (`id 53 > id 52` survives,
    // `id 51 <= id 52` is superseded).
    let tie_reduced = reduce_owner_reviews(
        vec![
            RawOwnerReview {
                id: 51,
                body: Some("older id at same instant".into()),
                submitted_at: "2026-12-09T10:00:00+00:00".into(),
                state: "CHANGES_REQUESTED".into(),
            },
            RawOwnerReview {
                id: 52,
                body: Some("approval".into()),
                submitted_at: "2026-12-09T10:00:00Z".into(),
                state: "APPROVED".into(),
            },
            RawOwnerReview {
                id: 53,
                body: Some("newer id at same instant".into()),
                submitted_at: "2026-12-09T12:00:00+02:00".into(),
                state: "CHANGES_REQUESTED".into(),
            },
        ],
        vec![],
        0,
    );
    assert!(!tie_reduced.invalid_review_states);
    assert_eq!(tie_reduced.reviews.len(), 1);
    assert_eq!(tie_reduced.reviews[0].id, 53);

    // CLI `inspect_pr_for_landing` nonzero exit MUST map to fixed safe `AdapterError::Malformed`
    // on BOTH page 1 and paginated page 2 without leaking raw stderr / private paths.
    let landing_nonzero = || {
        Ok(CommandOutput {
            status_code: Some(1),
            stdout: Vec::new(),
            stderr: b"gh: /srv/private/host_secret_landing_stderr".to_vec(),
        })
    };
    let err_land_p1 = GhCliClient::new(MockCommandRunner::new(vec![landing_nonzero()]))
        .inspect_pr_for_landing("example/order-up", 134)
        .await
        .unwrap_err();
    assert!(matches!(err_land_p1, AdapterError::Malformed { .. }));
    assert!(err_land_p1
        .to_string()
        .contains("Incomplete GraphQL landing PR response from GitHub"));
    assert!(!err_land_p1
        .to_string()
        .contains("host_secret_landing_stderr"));
    assert!(!err_land_p1.to_string().contains("/srv/private/"));

    let landing_p1_has_next = json!({
        "data": {
            "repository": {
                "pullRequest": {
                    "url": "https://github.com/example/order-up/pull/134",
                    "number": 134,
                    "state": "OPEN",
                    "isDraft": false,
                    "isCrossRepository": false,
                    "headRefName": "order-up/test",
                    "baseRefName": "main",
                    "headRefOid": head,
                    "mergeable": "MERGEABLE",
                    "mergeStateStatus": "CLEAN",
                    "reviewDecision": null,
                    "reviewThreads": { "totalCount": 0, "nodes": [] },
                    "commits": {
                        "nodes": [{
                            "commit": {
                                "oid": head,
                                "statusCheckRollup": {
                                    "state": "SUCCESS",
                                    "contexts": {
                                        "pageInfo": { "hasNextPage": true, "endCursor": "cur-land-2" },
                                        "nodes": [{
                                            "__typename": "CheckRun",
                                            "name": "cargo test",
                                            "status": "COMPLETED",
                                            "conclusion": "SUCCESS"
                                        }]
                                    }
                                }
                            }
                        }]
                    }
                }
            }
        }
    });
    let err_land_p2 = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&landing_p1_has_next).unwrap()),
        landing_nonzero(),
    ]))
    .inspect_pr_for_landing("example/order-up", 134)
    .await
    .unwrap_err();
    assert!(matches!(err_land_p2, AdapterError::Malformed { .. }));
    assert!(err_land_p2
        .to_string()
        .contains("Incomplete GraphQL landing PR response from GitHub"));
    assert!(!err_land_p2
        .to_string()
        .contains("host_secret_landing_stderr"));
    assert!(!err_land_p2.to_string().contains("/srv/private/"));

    // Valid observed failure plus a second required Actions failure missing `name` (or
    // `databaseId`) MUST return Err rather than silently filtering out the malformed row.
    for bad_required_node in [
        json!({
            "databaseId": 502,
            "status": "COMPLETED",
            "conclusion": "FAILURE",
            "completedAt": "2026-12-09T10:00:00Z",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
        }),
        json!({
            "name": "other-required",
            "status": "COMPLETED",
            "conclusion": "FAILURE",
            "completedAt": "2026-12-09T10:00:00Z",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
        }),
        json!({
            "databaseId": 503,
            "name": "missing-conclusion",
            "status": "COMPLETED",
            "completedAt": "2026-12-09T10:00:00Z",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
        }),
        json!({
            "databaseId": 504,
            "name": "bad-conclusion",
            "status": "COMPLETED",
            "conclusion": "BOGUS",
            "completedAt": "2026-12-09T10:00:00Z",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
        }),
        json!({
            "databaseId": 505,
            "name": "bad-timestamp",
            "status": "COMPLETED",
            "conclusion": "FAILURE",
            "completedAt": "not-rfc3339",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
        }),
        json!({
            "databaseId": 506,
            "name": "in-progress-omitted-null",
            "status": "IN_PROGRESS",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
        }),
        json!({
            "databaseId": 507,
            "name": "bad-status",
            "status": "BOGUS_STATUS",
            "conclusion": "FAILURE",
            "completedAt": "2026-12-09T10:00:00Z",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
        }),
        json!({
            "databaseId": 508,
            "name": "missing-app-id",
            "status": "COMPLETED",
            "conclusion": "FAILURE",
            "completedAt": "2026-12-09T10:00:00Z",
            "isRequired": true,
            "checkSuite": {"app": null, "workflowRun": null}
        }),
        json!({
            "databaseId": 509,
            "name": "wrong-type-app-id",
            "status": "COMPLETED",
            "conclusion": "FAILURE",
            "completedAt": "2026-12-09T10:00:00Z",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": "15368"}, "workflowRun": null}
        }),
        json!({
            "databaseId": 510,
            "name": "missing-check-suite",
            "status": "COMPLETED",
            "conclusion": "FAILURE",
            "completedAt": "2026-12-09T10:00:00Z",
            "isRequired": true
        }),
    ] {
        let bad_node_page = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/example/order-up/pull/134",
                "number": 134,
                "state": "OPEN",
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {"contexts": {
                        "pageInfo": {"hasNextPage": false, "endCursor": null},
                        "nodes": [
                            {
                                "databaseId": 500,
                                "name": "ci",
                                "status": "COMPLETED",
                                "conclusion": "FAILURE",
                                "completedAt": "2026-12-09T10:00:00Z",
                                "detailsUrl": "https://github.com/example/order-up/actions/runs/77/job/88",
                                "isRequired": true,
                                "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                            },
                            bad_required_node
                        ]
                    }}
                }}]}
            }}}
        });
        let runner_bad_node = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            serde_json::to_vec(&bad_node_page).unwrap(),
        )]);
        let err_bad = GhCliClient::new(runner_bad_node)
            .required_ci_checks("example/order-up", 134, &head)
            .await
            .unwrap_err();
        assert!(
            err_bad.to_string().contains("CheckRun"),
            "malformed required Actions node must fail closed in CLI transport, got: {err_bad}"
        );
    }

    // Missing or mismatched PR `number` / `url` (repo or PR number) on page 1 OR page 2
    // MUST fail closed in CLI `required_ci_checks` even when `state`, `headRefOid`, and
    // commit `oid` all match.
    let make_ci_page = |url: Option<&str>, number: Option<u64>, has_next: bool| {
        let mut pr_obj = serde_json::Map::new();
        if let Some(u) = url {
            pr_obj.insert("url".to_owned(), json!(u));
        }
        if let Some(n) = number {
            pr_obj.insert("number".to_owned(), json!(n));
        }
        pr_obj.insert("state".to_owned(), json!("OPEN"));
        pr_obj.insert("headRefOid".to_owned(), json!(head));
        pr_obj.insert(
            "commits".to_owned(),
            json!({"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {"contexts": {
                    "pageInfo": {"hasNextPage": has_next, "endCursor": if has_next { json!("cur-1") } else { json!(null) }},
                    "nodes": [{
                        "databaseId": 500,
                        "name": "ci",
                        "status": "COMPLETED",
                        "conclusion": "FAILURE",
                        "completedAt": "2026-12-09T10:00:00Z",
                        "detailsUrl": "https://github.com/example/order-up/actions/runs/77/job/88",
                        "isRequired": true,
                        "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                    }]
                }}
            }}]}),
        );
        json!({ "data": { "repository": { "pullRequest": pr_obj } } })
    };
    let valid_p1 = make_ci_page(
        Some("https://github.com/example/order-up/pull/134"),
        Some(134),
        true,
    );
    for (label, bad_page) in [
        ("missing url/number", make_ci_page(None, None, false)),
        (
            "wrong PR number",
            make_ci_page(
                Some("https://github.com/example/order-up/pull/134"),
                Some(999),
                false,
            ),
        ),
        (
            "wrong URL PR number",
            make_ci_page(
                Some("https://github.com/example/order-up/pull/999"),
                Some(134),
                false,
            ),
        ),
        (
            "wrong URL repo",
            make_ci_page(
                Some("https://github.com/other/repo/pull/134"),
                Some(134),
                false,
            ),
        ),
    ] {
        // Page 1 mismatch -> Malformed.
        let err_p1 = GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            serde_json::to_vec(&bad_page).unwrap(),
        )]))
        .required_ci_checks("example/order-up", 134, &head)
        .await
        .unwrap_err();
        assert!(
            matches!(err_p1, AdapterError::Malformed { .. }),
            "CLI required_ci_checks page 1 with {label} must return Malformed, got: {err_p1:?}"
        );
        // Page 2 mismatch -> Malformed.
        let err_p2 = GhCliClient::new(MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(serde_json::to_vec(&valid_p1).unwrap()),
            MockCommandRunner::ok_stdout(serde_json::to_vec(&bad_page).unwrap()),
        ]))
        .required_ci_checks("example/order-up", 134, &head)
        .await
        .unwrap_err();
        assert!(
            matches!(err_p2, AdapterError::Malformed { .. }),
            "CLI required_ci_checks page 2 with {label} must return Malformed, got: {err_p2:?}"
        );
    }
}

#[tokio::test]
async fn gh_cli_client_inspect_pr_for_landing_paginates_contexts_and_hides_duplicate_keys() {
    let head = "c".repeat(40);
    let drifted = "d".repeat(40);
    let page1_ok = json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/135",
            "number": 135,
            "state": "OPEN",
            "isDraft": false,
            "isCrossRepository": false,
            "headRefName": "order-up/cli-multi-page",
            "baseRefName": "main",
            "headRefOid": head,
            "mergeable": "MERGEABLE",
            "mergeStateStatus": "CLEAN",
            "reviewDecision": null,
            "reviewThreads": { "totalCount": 0, "nodes": [] },
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {
                    "state": "SUCCESS",
                    "contexts": {
                        "pageInfo": { "hasNextPage": true, "endCursor": "cli-cur-1" },
                        "nodes": [{
                            "__typename": "CheckRun",
                            "name": "cli-page1-pass",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS"
                        }]
                    }
                }
            }}]}
        }}}
    });
    let page2_ok = json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/135",
            "number": 135,
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": head,
                "statusCheckRollup": {
                    "state": "SUCCESS",
                    "contexts": {
                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                        "nodes": [{
                            "__typename": "CheckRun",
                            "name": "cli-page2-pass",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS"
                        }]
                    }
                }
            }}]}
        }}}
    });
    let runner_ok = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&page1_ok).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&page2_ok).unwrap()),
    ]);
    let info_ok = GhCliClient::new(runner_ok)
        .inspect_pr_for_landing("example/order-up", 135)
        .await
        .unwrap();
    assert!(!info_ok.checks.incomplete);
    assert_eq!(info_ok.checks.passed, 2);
    assert!(info_ok.checks.failed.is_empty());

    // Page 2 missing or mismatched PR identity (same OID & rollup state, wrong PR/repo
    // or missing url/number) MUST fail closed without folding page-2 contexts.
    for (label, bad_page2) in [
        (
            "missing url and number",
            json!({
                "data": {"repository": {"pullRequest": {
                    "headRefOid": head,
                    "commits": {"nodes": [{"commit": {
                        "oid": head,
                        "statusCheckRollup": {
                            "state": "SUCCESS",
                            "contexts": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "__typename": "CheckRun",
                                    "name": "cli-page2-pass",
                                    "status": "COMPLETED",
                                    "conclusion": "SUCCESS"
                                }]
                            }
                        }
                    }}]}
                }}}
            }),
        ),
        (
            "wrong PR number",
            json!({
                "data": {"repository": {"pullRequest": {
                    "url": "https://github.com/example/order-up/pull/135",
                    "number": 999,
                    "headRefOid": head,
                    "commits": {"nodes": [{"commit": {
                        "oid": head,
                        "statusCheckRollup": {
                            "state": "SUCCESS",
                            "contexts": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "__typename": "CheckRun",
                                    "name": "cli-page2-pass",
                                    "status": "COMPLETED",
                                    "conclusion": "SUCCESS"
                                }]
                            }
                        }
                    }}]}
                }}}
            }),
        ),
        (
            "wrong URL PR number",
            json!({
                "data": {"repository": {"pullRequest": {
                    "url": "https://github.com/example/order-up/pull/999",
                    "number": 135,
                    "headRefOid": head,
                    "commits": {"nodes": [{"commit": {
                        "oid": head,
                        "statusCheckRollup": {
                            "state": "SUCCESS",
                            "contexts": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "__typename": "CheckRun",
                                    "name": "cli-page2-pass",
                                    "status": "COMPLETED",
                                    "conclusion": "SUCCESS"
                                }]
                            }
                        }
                    }}]}
                }}}
            }),
        ),
        (
            "wrong URL repository",
            json!({
                "data": {"repository": {"pullRequest": {
                    "url": "https://github.com/other/repo/pull/135",
                    "number": 135,
                    "headRefOid": head,
                    "commits": {"nodes": [{"commit": {
                        "oid": head,
                        "statusCheckRollup": {
                            "state": "SUCCESS",
                            "contexts": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "__typename": "CheckRun",
                                    "name": "cli-page2-pass",
                                    "status": "COMPLETED",
                                    "conclusion": "SUCCESS"
                                }]
                            }
                        }
                    }}]}
                }}}
            }),
        ),
    ] {
        let runner_bad = MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(serde_json::to_vec(&page1_ok).unwrap()),
            MockCommandRunner::ok_stdout(serde_json::to_vec(&bad_page2).unwrap()),
        ]);
        let info_bad = GhCliClient::new(runner_bad)
            .inspect_pr_for_landing("example/order-up", 135)
            .await
            .unwrap();
        assert!(
            info_bad.checks.incomplete,
            "CLI page 2 with {label} must mark checks incomplete"
        );
        assert_eq!(
            info_bad.checks.passed, 1,
            "CLI page 2 with {label} must not fold foreign contexts"
        );
    }

    // Page 2 commit OID drift -> incomplete=true.
    let page2_drift = json!({
        "data": {"repository": {"pullRequest": {
            "url": "https://github.com/example/order-up/pull/135",
            "number": 135,
            "headRefOid": head,
            "commits": {"nodes": [{"commit": {
                "oid": drifted,
                "statusCheckRollup": {
                    "state": "SUCCESS",
                    "contexts": {
                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                        "nodes": [{
                            "__typename": "CheckRun",
                            "name": "cli-page2-pass",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS"
                        }]
                    }
                }
            }}]}
        }}}
    });
    let runner_drift = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&page1_ok).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&page2_drift).unwrap()),
    ]);
    let info_drift = GhCliClient::new(runner_drift)
        .inspect_pr_for_landing("example/order-up", 135)
        .await
        .unwrap();
    assert!(info_drift.checks.incomplete);

    // Paginated `FAILURE`/`ERROR` rollup with only pending contexts across 2 pages -> incomplete=true.
    for fail_state in ["FAILURE", "ERROR"] {
        let mut p1 = page1_ok.clone();
        p1["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["state"] = json!(fail_state);
        let p2 = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/example/order-up/pull/135",
                "number": 135,
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {
                        "state": fail_state,
                        "contexts": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [{
                                "__typename": "CheckRun",
                                "name": "cli-page2-pending",
                                "status": "IN_PROGRESS",
                                "conclusion": null
                            }]
                        }
                    }
                }}]}
            }}}
        });
        let runner_contra = MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(serde_json::to_vec(&p1).unwrap()),
            MockCommandRunner::ok_stdout(serde_json::to_vec(&p2).unwrap()),
        ]);
        let info_contra = GhCliClient::new(runner_contra)
            .inspect_pr_for_landing("example/order-up", 135)
            .await
            .unwrap();
        assert!(
            info_contra.checks.incomplete,
            "CLI paginated {fail_state} rollup with only pending contexts must mark checks incomplete"
        );
    }

    // Paginated CLI failing CheckRun + StatusContext carrying URL credentials must be sanitized.
    {
        let mut p1 = page1_ok.clone();
        p1["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["state"] = json!("FAILURE");
        let p2 = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/example/order-up/pull/135",
                "number": 135,
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {
                        "state": "FAILURE",
                        "contexts": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [
                                {
                                    "__typename": "CheckRun",
                                    "name": "cli-fail https://cliuser:clipass@ci.example/j/1",
                                    "status": "COMPLETED",
                                    "conclusion": "FAILURE"
                                },
                                {
                                    "__typename": "StatusContext",
                                    "context": "cli-status https://stuser:stpass@ci.example/s/2",
                                    "state": "FAILURE"
                                }
                            ]
                        }
                    }
                }}]}
            }}}
        });
        let runner_fail = MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(serde_json::to_vec(&p1).unwrap()),
            MockCommandRunner::ok_stdout(serde_json::to_vec(&p2).unwrap()),
        ]);
        let info_fail = GhCliClient::new(runner_fail)
            .inspect_pr_for_landing("example/order-up", 135)
            .await
            .unwrap();
        assert!(!info_fail.checks.incomplete);
        assert_eq!(info_fail.checks.failed.len(), 2);
        for item in &info_fail.checks.failed {
            assert!(
                !item.contains("clipass")
                    && !item.contains("stpass")
                    && !item.contains("cliuser:")
                    && !item.contains("stuser:"),
                "CLI paginated checks.failed must sanitize URL credentials: {item}"
            );
        }
    }

    // Duplicate sensitive key in CLI inspect_pr_for_landing must return fixed malformed message.
    let dup_raw = format!(
        r#"{{"data":{{"repository":{{"pullRequest":{{"url":"https://github.com/example/order-up/pull/135","number":135,"state":"OPEN","isDraft":false,"isCrossRepository":false,"headRefName":"order-up/cli-dup","baseRefName":"main","headRefOid":"{head}","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","reviewThreads":{{"/srv/private/host_secret_path_xyz":1,"/srv/private/host_secret_path_xyz":2,"totalCount":0,"nodes":[]}},"commits":{{"nodes":[]}}}}}}}}}}"#
    );
    let runner_dup =
        MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(dup_raw.into_bytes())]);
    let dup_err = GhCliClient::new(runner_dup)
        .inspect_pr_for_landing("example/order-up", 135)
        .await
        .unwrap_err();
    let dup_msg = dup_err.to_string();
    assert!(
        dup_msg.contains("Invalid GraphQL JSON from GitHub"),
        "expected fixed malformed message from CLI inspect_pr_for_landing, got: {dup_msg}"
    );
    assert!(
        !dup_msg.contains("host_secret_path_xyz") && !dup_msg.contains("/srv/private/"),
        "sensitive duplicate key must never leak into CLI inspect_pr_for_landing error: {dup_msg}"
    );

    // Mismatched PR number, mismatched URL number, or mismatched repository in CLI
    // `inspect_pr_for_landing` MUST fail closed with `AdapterError::Malformed`.
    for (label, bad_url, bad_num) in [
        (
            "mismatched number",
            "https://github.com/example/order-up/pull/135",
            999u64,
        ),
        (
            "mismatched url number",
            "https://github.com/example/order-up/pull/999",
            135u64,
        ),
        (
            "mismatched repo",
            "https://github.com/other/repo/pull/135",
            135u64,
        ),
    ] {
        let mut mismatch_page = page1_ok.clone();
        mismatch_page["data"]["repository"]["pullRequest"]["url"] = json!(bad_url);
        mismatch_page["data"]["repository"]["pullRequest"]["number"] = json!(bad_num);
        let err = GhCliClient::new(MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            serde_json::to_vec(&mismatch_page).unwrap(),
        )]))
        .inspect_pr_for_landing("example/order-up", 135)
        .await
        .unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "CLI inspect_pr_for_landing must reject {label} with Malformed, got: {err:?}"
        );
    }
}

#[tokio::test]
async fn gh_cli_client_open_order_up_prs_and_branch_match() {
    let head = "b".repeat(40);
    let open_lines = format!(
        "[\"example/order-up\",\"order-up/lab-91-abcd1234\",\"{head}\",\"main\",135]\n\
         [null,\"order-up/deleted-fork\",\"{head}\",\"main\",136]\n\
         [\"other/fork\",\"kitchen/legacy\",\"{head}\",\"main\",137]\n"
    );
    let pr_list = json!([
        {"isCrossRepository": true, "headRefName": "order-up/lab-91-abcd1234", "headRefOid": head, "baseRefName": "main", "number": 1, "state": "OPEN"},
        {"isCrossRepository": false, "headRefName": "order-up/lab-91-abcd1234", "headRefOid": head, "baseRefName": "main", "number": 135, "state": "OPEN"}
    ]);
    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(open_lines.into_bytes()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&pr_list).unwrap()),
    ]);
    let gh = GhCliClient::new(runner);

    let open = gh.list_open_order_up_prs("example/order-up").await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].number, 135);

    let found = gh
        .find_branch_pr(
            "example/order-up",
            "main",
            "order-up/lab-91-abcd1234",
            &head,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.number, 135);
    assert_eq!(found.state, PullRequestState::Open);
}

// ---------------------------------------------------------------------------
// 4. Paseo CLI adapter + verdict recovery + failure classifier tests
// ---------------------------------------------------------------------------

#[test]
fn paseo_provider_failure_classification_and_labels() {
    assert_eq!(
        classify_provider_failure("error", "HTTP 401 Unauthorized: invalid_api_key"),
        Some(ProviderFailure::Authentication)
    );
    assert_eq!(
        classify_provider_failure("error", "You’ve hit your usage limit for today"),
        Some(ProviderFailure::Quota)
    );
    assert_eq!(
        classify_provider_failure("error", "429 Too Many Requests"),
        Some(ProviderFailure::Quota)
    );
    // Codex workspace and Buzz bridge wording for an account without credits.
    assert_eq!(
        classify_provider_failure(
            "error",
            "Your workspace is out of credits. Add credits to continue."
        ),
        Some(ProviderFailure::Quota)
    );
    assert_eq!(
        classify_provider_failure(
            "error",
            "I couldn't process the last request: this agent's model account is out of credits."
        ),
        Some(ProviderFailure::Quota)
    );
    // Idle status NEVER triggers cooldown even if agent text mentions quota!
    assert_eq!(
        classify_provider_failure("idle", "invalid_api_key insufficient_quota"),
        None
    );

    let mut legacy = BTreeMap::new();
    legacy.insert("kitchen.run".into(), "r1".into());
    legacy.insert("kitchen.session".into(), "s1".into());
    assert_eq!(session_label(&legacy, LABEL_RUN), Some("r1"));
    let mut wanted = BTreeMap::new();
    wanted.insert(LABEL_RUN.into(), "r1".into());
    wanted.insert(LABEL_SESSION.into(), "s1".into());
    assert!(carries_labels(&legacy, &wanted));

    let merged = merge_dual_query_sessions(
        vec![SessionSummary {
            id: "a".into(),
            labels: legacy.clone(),
        }],
        vec![
            SessionSummary {
                id: "a".into(),
                labels: legacy.clone(),
            },
            SessionSummary {
                id: "b".into(),
                labels: legacy,
            },
        ],
    );
    assert_eq!(merged.len(), 2);
}

#[test]
fn hosted_finding_format_keeps_the_review_gate_strict() {
    let valid = json!({
        "verdict": "pass",
        "findings": [{"severity":"minor", "file":"src/lib.rs", "line":5, "summary":"Clarify the error message."}],
        "within_task_scope":true,
        "test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":""}
    });
    assert_eq!(evaluate_verdict(&valid, &[]).unwrap().1, "pass");
    for level in ["major", "blocker"] {
        let mut verdict = valid.clone();
        verdict["findings"][0]["severity"] = json!(level);
        assert_eq!(evaluate_verdict(&verdict, &[]).unwrap().1, "escalate");
    }
    for level in ["low", "info"] {
        let mut verdict = valid.clone();
        verdict["findings"][0]["severity"] = json!(level);
        assert!(evaluate_verdict(&verdict, &[]).is_err());
    }
    for key in ["fix", "failure_scenario"] {
        let mut verdict = valid.clone();
        verdict["findings"][0][key] = json!("unexpected field");
        assert!(evaluate_verdict(&verdict, &[]).is_err());
    }
    let mut extra = valid;
    extra["agentId"] = json!("reviewer");
    assert!(evaluate_verdict(&extra, &[]).is_err());
}

#[test]
fn paseo_verdict_recovery_and_escalation_rules() {
    let prompt = "Review this patch carefully.";
    let schema = verdict_schema(&[]);
    let full_prompt = format!(
        "{}\n\nYou must respond with JSON only that matches this JSON Schema:\n{}",
        prompt,
        serde_json::to_string_pretty(&schema).unwrap()
    );
    let good_verdict = json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true
    });
    let items = vec![
        json!({"type": "user_message", "text": full_prompt}),
        json!({"type": "assistant_message", "text": format!("```json\n{}\n```", serde_json::to_string(&good_verdict).unwrap())}),
    ];
    let recovered = recover_verdict(&items, prompt, &[]).unwrap();
    let (_, decision) = evaluate_verdict(&recovered, &[]).unwrap();
    assert_eq!(decision, "pass");

    // Recovery retains exact prompt matching for sessions started before assumptions.
    let mut previous_schema = schema.clone();
    previous_schema["properties"]
        .as_object_mut()
        .unwrap()
        .remove("assumptions");
    let mut previous_items = items.clone();
    previous_items[0]["text"] = json!(format!(
        "{prompt}\n\nYou must respond with JSON only that matches this JSON Schema:\n{}",
        serde_json::to_string_pretty(&previous_schema).unwrap()
    ));
    assert_eq!(
        recover_verdict(&previous_items, prompt, &[]).unwrap(),
        good_verdict
    );

    // Passing verdict with a major finding escalates.
    let major_verdict = json!({
        "verdict": "pass",
        "findings": [{"severity": "major", "file": "src/lib.rs", "line": 42, "summary": "race"}],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": ""},
        "within_task_scope": true
    });
    let (_, esc) = evaluate_verdict(&major_verdict, &[]).unwrap();
    assert_eq!(esc, "escalate");

    // Weakened test integrity escalates.
    let weakened = json!({
        "verdict": "changes",
        "findings": [],
        "test_integrity": {"weakened": true, "hardcoded_or_special_cased": false, "notes": "removed assert"},
        "within_task_scope": true
    });
    let (_, esc2) = evaluate_verdict(&weakened, &[]).unwrap();
    assert_eq!(esc2, "escalate");

    // Tampered prompt is rejected.
    let bad_items = vec![
        json!({"type": "user_message", "text": "wrong prompt"}),
        json!({"type": "assistant_message", "text": serde_json::to_string(&good_verdict).unwrap()}),
    ];
    assert!(recover_verdict(&bad_items, prompt, &[]).is_err());

    // Requiring decisions_honored adds it to schema `required` and enforces presence.
    let req_schema = verdict_schema_with_decisions(&[], true);
    let mut decision_items = items.clone();
    decision_items[0]["text"] = json!(format!(
        "{}\n\nYou must respond with JSON only that matches this JSON Schema:\n{}",
        prompt,
        serde_json::to_string_pretty(&req_schema).unwrap()
    ));
    let mut respected = good_verdict.clone();
    respected["decisions_honored"] = json!(true);
    decision_items[1]["text"] = json!(respected.to_string());
    let recovered = recover_verdict(&decision_items, prompt, &[]).unwrap();
    assert_eq!(
        evaluate_verdict_with_decisions(&recovered, &[], true)
            .unwrap()
            .1,
        "pass"
    );
    assert!(recover_verdict(&decision_items, "another prompt", &[]).is_err());
    let required: Vec<&str> = req_schema["required"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(required.contains(&"decisions_honored"));
    assert!(evaluate_verdict_with_decisions(&good_verdict, &[], true).is_err());

    // Passing verdict with decisions_honored=false deterministically escalates.
    let unhonored_pass = json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true,
        "decisions_honored": false
    });
    let (_, esc3) = evaluate_verdict_with_decisions(&unhonored_pass, &[], true).unwrap();
    assert_eq!(esc3, "escalate");

    // `changes` verdict with decisions_honored=false stays `changes` so bounded coder
    // revision can apply the missed owner decision.
    let unhonored_changes = json!({
        "verdict": "changes",
        "findings": [{"severity": "major", "file": "src/lib.rs", "line": 12, "summary": "missing owner decision"}],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true,
        "decisions_honored": false
    });
    let (parsed_changes, chg) =
        evaluate_verdict_with_decisions(&unhonored_changes, &[], true).unwrap();
    assert_eq!(chg, "changes");
    assert_eq!(parsed_changes.decisions_honored, Some(false));
    for path in [
        "/within_task_scope",
        "/test_integrity/weakened",
        "/test_integrity/hardcoded_or_special_cased",
    ] {
        let mut unsafe_change = unhonored_changes.clone();
        *unsafe_change.pointer_mut(path).unwrap() = json!(path != "/within_task_scope");
        let (_, decision) = evaluate_verdict_with_decisions(&unsafe_change, &[], true).unwrap();
        assert_eq!(decision, "escalate", "{path}");
    }
}

#[test]
fn paseo_verdict_supports_legacy_and_repeat_violation_finding_fields() {
    // Schema stays backward-compatible on `required` while advertising optional lesson fields.
    let schema = verdict_schema(&[]);
    let finding_schema = &schema["properties"]["findings"]["items"];
    assert_eq!(
        finding_schema["required"],
        json!(["severity", "file", "line", "summary"])
    );
    assert_eq!(
        finding_schema["properties"]["rule_ref"],
        json!({"anyOf": [{"type": "string", "minLength": 1, "maxLength": 200}, {"type": "null"}]})
    );
    assert_eq!(
        finding_schema["properties"]["repeat_violation"]["type"],
        "boolean"
    );
    assert_eq!(
        finding_schema["properties"]["deterministic_check_candidate"]["type"],
        "boolean"
    );

    // Legacy verdict without the optional fields parses with safe defaults.
    let legacy = json!({
        "verdict": "changes",
        "findings": [
            {"severity": "minor", "file": "crates/order-up-db/src/store.rs", "line": 12, "summary": "missing doc"}
        ],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true
    });
    let (parsed_legacy, dec_legacy) = evaluate_verdict(&legacy, &[]).unwrap();
    assert_eq!(dec_legacy, "changes");
    assert_eq!(parsed_legacy.findings.len(), 1);
    assert_eq!(parsed_legacy.findings[0].rule_ref, None);
    assert!(!parsed_legacy.findings[0].repeat_violation);
    assert!(!parsed_legacy.findings[0].deterministic_check_candidate);

    // Enriched verdict parses, trims `rule_ref`, and preserves boolean flags.
    let enriched = json!({
        "verdict": "changes",
        "findings": [
            {
                "severity": "major",
                "file": "crates/order-up-controller/src/pipeline.rs",
                "line": 1280,
                "summary": "Forgot to run cargo fmt before gate",
                "rule_ref": "  AGENTS.md#gate-hygiene  ",
                "repeat_violation": true,
                "deterministic_check_candidate": true
            },
            {
                "severity": "minor",
                "file": "docs/quality.md",
                "line": 10,
                "summary": "Clarify trait boundary",
                "rule_ref": null,
                "repeat_violation": false
            }
        ],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true
    });
    let (parsed_enriched, dec_enriched) = evaluate_verdict(&enriched, &[]).unwrap();
    assert_eq!(dec_enriched, "changes");
    assert_eq!(parsed_enriched.findings.len(), 2);
    assert_eq!(
        parsed_enriched.findings[0].rule_ref.as_deref(),
        Some("AGENTS.md#gate-hygiene")
    );
    assert!(parsed_enriched.findings[0].repeat_violation);
    assert!(parsed_enriched.findings[0].deterministic_check_candidate);
    assert_eq!(parsed_enriched.findings[1].rule_ref, None);
    assert!(!parsed_enriched.findings[1].repeat_violation);
    assert!(!parsed_enriched.findings[1].deterministic_check_candidate);

    // Empty/whitespace `rule_ref` normalizes to `None` rather than aborting a valid review.
    let empty_rule_ref = json!({
        "verdict": "changes",
        "findings": [
            {
                "severity": "minor",
                "file": "src/lib.rs",
                "line": 1,
                "summary": "minor style note",
                "rule_ref": "   "
            }
        ],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true
    });
    let (parsed_empty, dec_empty) = evaluate_verdict(&empty_rule_ref, &[]).unwrap();
    assert_eq!(dec_empty, "changes");
    assert_eq!(parsed_empty.findings[0].rule_ref, None);

    // Overlong (>200 chars) `rule_ref` is rejected.
    let too_long_rule_ref = json!({
        "verdict": "changes",
        "findings": [
            {
                "severity": "minor",
                "file": "src/lib.rs",
                "line": 1,
                "summary": "bad",
                "rule_ref": "a".repeat(201)
            }
        ],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true
    });
    assert!(evaluate_verdict(&too_long_rule_ref, &[]).is_err());

    // Unknown fields inside findings remain rejected (`deny_unknown_fields`).
    let unknown_field = json!({
        "verdict": "changes",
        "findings": [
            {
                "severity": "minor",
                "file": "src/lib.rs",
                "line": 1,
                "summary": "bad",
                "unexpected_extra": true
            }
        ],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true
    });
    assert!(evaluate_verdict(&unknown_field, &[]).is_err());
}

#[test]
fn paseo_verdict_advisory_efficiency_is_non_blocking_and_matches_schema_file() {
    // `kitchen/review-schema.json` stays in exact sync with `verdict_schema(&[])`.
    let schema_file = std::fs::read_to_string(
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../kitchen/review-schema.json"),
    )
    .unwrap();
    let on_disk: serde_json::Value = serde_json::from_str(&schema_file).unwrap();
    assert_eq!(on_disk, verdict_schema(&[]));

    // A passing verdict with `efficiency.rating == "wasteful"` and high-impact suggestions
    // MUST still return decision `"pass"` (strictly advisory, never causes false holds).
    let wasteful_pass = json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true,
        "efficiency": {
            "rating": "wasteful",
            "summary": "  Coder re-read pipeline.rs four times and ran full workspace tests before cargo check.  ",
            "suggestions": [
                {
                    "category": "prompt",
                    "target": "  kitchen/prompts/implement-v2.txt  ",
                    "summary": "  Remind coders to use rg + line ranges instead of whole-file reads.  ",
                    "estimated_impact": "high",
                    "rule_ref": "  AGENTS.md#read-hygiene  ",
                    "deterministic_check_candidate": false
                },
                {
                    "category": "verifier_gate",
                    "target": "order-up-verifier",
                    "summary": "Add pre-gate cargo fmt check.",
                    "estimated_impact": "medium",
                    "rule_ref": null,
                    "deterministic_check_candidate": true
                }
            ]
        }
    });
    let (parsed, decision) = evaluate_verdict(&wasteful_pass, &[]).unwrap();
    assert_eq!(decision, "pass");
    let eff = parsed.efficiency.expect("efficiency parsed");
    assert_eq!(eff.rating, order_up_core::usage::EfficiencyRating::Wasteful);
    assert_eq!(
        eff.summary,
        "Coder re-read pipeline.rs four times and ran full workspace tests before cargo check."
    );
    assert_eq!(eff.suggestions.len(), 2);
    assert_eq!(
        eff.suggestions[0].target,
        "kitchen/prompts/implement-v2.txt"
    );
    assert_eq!(
        eff.suggestions[0].rule_ref.as_deref(),
        Some("AGENTS.md#read-hygiene")
    );
    assert!(eff.suggestions[1].deterministic_check_candidate);

    // Malformed / oversized / unknown-field advisory `efficiency` payloads are sanitized
    // or dropped defensively and MUST NEVER fail or hold a valid passing review.
    let bad_rating = json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true,
        "efficiency": {"rating": "terrible", "summary": "bad", "suggestions": []}
    });
    let (parsed_bad_rating, dec_bad_rating) = evaluate_verdict(&bad_rating, &[]).unwrap();
    assert_eq!(dec_bad_rating, "pass");
    assert!(parsed_bad_rating.efficiency.is_none());

    let oversized_and_mixed = json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "ok"},
        "within_task_scope": true,
        "efficiency": {
            "rating": "moderate",
            "summary": "x".repeat(750),
            "extra_llm_note": "ignored",
            "suggestions": [
                {
                    "category": "unknown_cat",
                    "target": "AGENTS.md",
                    "summary": "dropped because category invalid",
                    "estimated_impact": "low"
                },
                {
                    "category": "prompt",
                    "target": "kitchen/prompts/implement-v2.txt",
                    "summary": "y".repeat(600),
                    "estimated_impact": "high",
                    "extra_field": 123
                }
            ]
        }
    });
    let (parsed_mixed, dec_mixed) = evaluate_verdict(&oversized_and_mixed, &[]).unwrap();
    assert_eq!(dec_mixed, "pass");
    let eff_mixed = parsed_mixed
        .efficiency
        .expect("sanitized efficiency retained");
    assert_eq!(eff_mixed.summary.chars().count(), 600);
    assert_eq!(eff_mixed.suggestions.len(), 1);
    assert_eq!(
        eff_mixed.suggestions[0].category,
        order_up_core::usage::EfficiencyCategory::Prompt
    );
    assert_eq!(eff_mixed.suggestions[0].summary.chars().count(), 500);
}

#[test]
fn paseo_parse_usage_and_summarize_agent_logs_extracts_churn_and_tokens() {
    use order_up_adapters::paseo::{
        compute_duration_secs, parse_usage_object, summarize_agent_logs, AgentLogs,
    };

    let inspect_usage = json!({
        "InputTokens": 81421,
        "OutputTokens": 27373,
        "CachedTokens": 3917722,
        "CostUsd": 0.48
    });
    let parsed = parse_usage_object(inspect_usage.as_object().unwrap()).unwrap();
    assert_eq!(parsed.input_tokens, 81421);
    assert_eq!(parsed.output_tokens, 27373);
    assert_eq!(parsed.cached_tokens, 3917722);
    assert_eq!(parsed.total_tokens, 81421 + 27373 + 3917722);
    assert!((parsed.cost_usd - 0.48).abs() < 1e-9);

    assert_eq!(
        compute_duration_secs(Some("2026-12-12T20:00:00Z"), Some("2026-12-12T20:02:15Z")),
        Some(135)
    );

    let logs = AgentLogs {
        agent_id: Some("a1".to_owned()),
        items: vec![
            json!({"type": "tool_call", "name": "read_file", "status": "ok", "detail": {"path": "crates/a/src/lib.rs"}}),
            json!({"type": "tool_call", "name": "read_file", "status": "ok", "detail": {"path": "crates/a/src/lib.rs"}}),
            json!({"type": "tool_call", "name": "read_file", "status": "ok", "detail": {"path": "crates/a/src/lib.rs"}}),
            json!({"type": "tool_call", "name": "Bash", "status": "error", "error": "exit 1"}),
            json!({"type": "assistant_message", "usage": {"input_tokens": 1000, "output_tokens": 250, "cache_creation_input_tokens": 500}}),
        ],
    };
    let (log_usage, churn) = summarize_agent_logs(&logs);
    let lu = log_usage.expect("log usage");
    assert_eq!(lu.input_tokens, 1000);
    assert_eq!(lu.output_tokens, 250);
    assert_eq!(lu.cache_write_tokens, 500);
    assert_eq!(churn.tool_calls, 4);
    assert_eq!(churn.tool_errors, 1);
    assert_eq!(churn.repeated_file_reads, 2);
    assert_eq!(
        churn.top_read_files,
        vec![("crates/a/src/lib.rs".to_owned(), 3)]
    );
    assert_eq!(churn.top_tools[0], ("read_file".to_owned(), 3));
}

#[tokio::test]
async fn paseo_cli_client_observe_review_and_launch_coder() {
    let run_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let agent_id = Uuid::new_v4();
    let head = "c".repeat(40);
    let prompt = "Check the diff.";
    let schema_pretty = serde_json::to_string_pretty(&verdict_schema(&[])).unwrap();
    let full_prompt = format!(
        "{prompt}\n\nYou must respond with JSON only that matches this JSON Schema:\n{schema_pretty}"
    );
    let verdict = json!({
        "verdict": "pass",
        "findings": [],
        "test_integrity": {"weakened": false, "hardcoded_or_special_cased": false, "notes": "good"},
        "within_task_scope": true
    });

    let mut labels = BTreeMap::new();
    labels.insert(LABEL_RUN.to_string(), run_id.to_string());
    labels.insert(LABEL_SESSION.to_string(), session_id.to_string());
    labels.insert(LABEL_ROLE.to_string(), "review".to_string());
    labels.insert(LABEL_REVIEW.to_string(), "structured".to_string());
    labels.insert(LABEL_HEAD.to_string(), head.clone());

    let runner = MockCommandRunner::new(vec![
        // observe_review: order-up.* query, kitchen.* query, inspect, logs
        MockCommandRunner::ok_stdout(
            serde_json::to_vec(&json!([{"id": agent_id.to_string(), "labels": labels}])).unwrap(),
        ),
        MockCommandRunner::ok_stdout(b"[]".to_vec()),
        MockCommandRunner::ok_stdout(
            serde_json::to_vec(&json!([{
                "Id": agent_id.to_string(),
                "Status": "idle",
                "Provider": "codex",
                "Model": "gpt-5.4",
                "Cwd": "/tmp/work",
                "Archived": false
            }]))
            .unwrap(),
        ),
        MockCommandRunner::ok_stdout(
            serde_json::to_vec(&json!({
                "agentId": agent_id.to_string(),
                "items": [
                    {"type": "user_message", "text": full_prompt},
                    {"type": "assistant_message", "text": serde_json::to_string(&verdict).unwrap()}
                ]
            }))
            .unwrap(),
        ),
        // launch_coder: workspace ls --background, workspace create --background, run
        MockCommandRunner::ok_stdout(b"[]".to_vec()),
        MockCommandRunner::ok_stdout(
            serde_json::to_vec(&json!({
                "workspaceId": "wks_local_bg",
                "cwd": "/tmp/work",
                "name": format!("order-up-run:{run_id}"),
                "background": true
            }))
            .unwrap(),
        ),
        MockCommandRunner::ok_stdout(
            serde_json::to_vec(&json!({"agentId": agent_id.to_string()})).unwrap(),
        ),
    ]);

    let paseo = PaseoCliClient::new(
        runner.clone(),
        PaseoConfig::new("/tmp/paseo-home").with_cli_path("paseo"),
    );

    let obs = paseo
        .observe_review(&ObserveReviewQuery {
            base_query: FindSessionQuery {
                run_id,
                session: session_id,
                role: "review".into(),
                provider: "codex".into(),
                model: "gpt-5.4".into(),
                expected_cwd: PathBuf::from("/tmp/work"),
                for_cleanup: false,
            },
            head,
            expected_agent_id: Some(agent_id),
            prompt: prompt.into(),
            browser_criteria: vec![],
            review_checks: vec![],
            dispute_ids: vec![],
        })
        .await
        .unwrap()
        .unwrap();

    match obs {
        ObservedSession::Found {
            id,
            status,
            recovered_verdict,
            ..
        } => {
            assert_eq!(id, agent_id);
            assert_eq!(status, "idle");
            assert_eq!(recovered_verdict, Some(verdict));
        }
        ObservedSession::Conflict(msg) => panic!("unexpected conflict: {msg}"),
    }

    let launched = paseo
        .launch_coder(&LaunchCoderRequest {
            run_id,
            attempt: 1,
            session: session_id,
            provider: "codex".into(),
            model: "gpt-5.4".into(),
            mode: "workspace-write".into(),
            cwd: PathBuf::from("/tmp/work"),
            prompt: "Implement feature".into(),
            title: "LAB-91 · Attempt 1 · Codex".into(),
            identifier: Some("LAB-91".into()),
            project_name: Some("order up".into()),
            task_title: Some("Port adapters".into()),
            kitchen_id: None,
            repository: None,
            target_id: None,
            extra_env: vec![],
            resume: None,
            workspace_id: None,
        })
        .await
        .unwrap();
    assert_eq!(launched, agent_id);
    let calls = runner.calls();
    assert_eq!(calls.len(), 7);
    assert!(calls[0].args.iter().any(|arg| arg == "--background"));
    assert!(calls[1].args.iter().any(|arg| arg == "--background"));
    // Local launch_coder must always create/reuse a background workspace and never rename projects.
    assert!(calls[4]
        .args
        .windows(3)
        .any(|w| w == ["workspace", "ls", "--background"]));
    assert!(calls[5]
        .args
        .windows(2)
        .any(|w| w == ["workspace", "create"]));
    assert!(calls[5].args.iter().any(|arg| arg == "--background"));
    assert!(calls[6]
        .args
        .windows(2)
        .any(|w| w == ["--workspace", "wks_local_bg"]));
    assert!(!calls.iter().any(|c| {
        c.args
            .iter()
            .any(|arg| arg == "rename" || arg.contains("order up checkout"))
    }));
}

#[tokio::test]
async fn local_launch_coder_fails_closed_when_background_workspace_creation_fails() {
    let run_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(b"[]".to_vec()),
        MockCommandRunner::ok_stdout(
            serde_json::to_vec(&json!({
                "workspaceId": "wks_visible",
                "cwd": "/tmp/work",
                "name": format!("order-up-run:{run_id}"),
                "background": false
            }))
            .unwrap(),
        ),
    ]);
    let paseo = PaseoCliClient::new(
        runner.clone(),
        PaseoConfig::new("/tmp/paseo-home").with_cli_path("paseo"),
    );

    let err = paseo
        .launch_coder(&LaunchCoderRequest {
            run_id,
            attempt: 1,
            session: session_id,
            provider: "codex".into(),
            model: "gpt-5.4".into(),
            mode: "workspace-write".into(),
            cwd: PathBuf::from("/tmp/work"),
            prompt: "Implement feature".into(),
            title: "SKILLS-1234 · Attempt 1 · codex".into(),
            identifier: Some("SKILLS-1234".into()),
            project_name: Some("order up (public)".into()),
            task_title: Some("Consolidate skills".into()),
            kitchen_id: None,
            repository: None,
            target_id: None,
            extra_env: vec![],
            resume: None,
            workspace_id: None,
        })
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("background_workspace_failed"),
        "expected fail-closed background workspace error, got: {err}"
    );
    // Must stop before calling `paseo run` or renaming any foreground project.
    let calls = runner.calls();
    assert_eq!(calls.len(), 2);
    assert!(!calls.iter().any(|c| c.args.iter().any(|a| a == "run")));
}

#[tokio::test]
async fn hosted_result_request_queues_only_on_the_same_idle_agent() {
    let id = Uuid::new_v4();
    let inspect = |who: Uuid, status: &str, pending: bool| {
        MockCommandRunner::ok_stdout(
            json!({
                "Id":who, "Status":status, "PendingPermissions": pending,
                "Cwd":"/home/paseo/assistant", "Provider":"bifrost", "Model":"buzz"
            })
            .to_string(),
        )
    };
    let runner = MockCommandRunner::new(vec![
        inspect(Uuid::new_v4(), "idle", false),
        inspect(id, "running", false),
        inspect(id, "idle", true),
        inspect(id, "idle", false),
        MockCommandRunner::ok_stdout(json!({"agentId":id}).to_string()),
    ]);
    let local = PaseoCliClient::new(runner.clone(), PaseoConfig::new("/tmp/home"));
    assert!(!local.request_coder_result(id).await.unwrap());
    assert!(runner.calls().is_empty());
    let hosted = PaseoCliClient::new(runner.clone(), PaseoConfig::hosted("/tmp/home"));
    for _ in 0..3 {
        assert!(!hosted.request_coder_result(id).await.unwrap());
    }
    assert!(hosted.request_coder_result(id).await.unwrap());
    let calls = runner.calls();
    assert_eq!(calls.len(), 5);
    let args = &calls[4].args;
    assert_eq!(args[0], "send");
    assert_eq!(args[1], id.to_string());
    assert!(args[2].contains("order-up-result"));
    assert_eq!(&args[3..6], ["--behavior", "queue", "--no-wait"]);
}

#[tokio::test]
async fn hosted_launch_omits_only_an_unset_mode() {
    let agent_id = Uuid::new_v4();
    let runner = MockCommandRunner::new(
        (0..2)
            .map(|_| MockCommandRunner::ok_stdout(json!({"agentId": agent_id}).to_string()))
            .collect(),
    );
    let client = PaseoCliClient::new(runner.clone(), PaseoConfig::hosted("/tmp/home"));
    let req = LaunchCoderRequest {
        run_id: Uuid::new_v4(),
        attempt: 1,
        session: Uuid::new_v4(),
        provider: "helper".into(),
        model: "buzz".into(),
        mode: String::new(),
        cwd: "/tmp/work".into(),
        prompt: "Implement feature".into(),
        title: "Test".into(),
        identifier: None,
        project_name: None,
        task_title: None,
        kitchen_id: None,
        repository: None,
        target_id: None,
        extra_env: vec![],
        resume: None,
        workspace_id: Some("wks_hosted_bg".into()),
    };
    assert_eq!(client.launch_coder(&req).await.unwrap(), agent_id);
    client
        .launch_coder(&LaunchCoderRequest {
            mode: "workspace-write".into(),
            ..req
        })
        .await
        .unwrap();
    let calls = runner.calls();
    assert!(calls[0]
        .args
        .iter()
        .any(|arg| arg.contains("Do not poll or wait for external CI")));
    assert_eq!(
        &calls[0].args[2..6],
        ["--provider", "helper", "--model", "buzz"]
    );
    assert!(calls[0]
        .args
        .windows(2)
        .any(|pair| pair == ["--workspace", "wks_hosted_bg"]));
    assert!(!calls[0]
        .args
        .iter()
        .any(|arg| arg == "--mode" || arg.is_empty()));
    assert!(calls[1]
        .args
        .windows(2)
        .any(|pair| pair == ["--mode", "workspace-write"]));
}

#[test]
fn paseo_provider_info_parses_live_cli_status_and_enabled_strings() {
    let raw = json!([
        {
            "provider": "kitchen-antigravity",
            "label": "order up Antigravity",
            "status": "available",
            "enabled": "Enabled"
        },
        {
            "provider": "omp",
            "label": "Oh My Pi",
            "status": "available",
            "enabled": "Disabled"
        },
        {
            "provider": "muse",
            "label": "Muse Code",
            "status": "error",
            "enabled": "Enabled"
        },
        {
            "provider": "copilot",
            "label": "Copilot",
            "status": "unavailable",
            "enabled": "Enabled"
        },
        {
            "provider": "legacy-bool-off",
            "status": "available",
            "enabled": false
        },
        {
            "provider": "legacy-mock",
            "available": true
        },
        {
            "provider": "explicit-error-beats-flag",
            "status": "error",
            "available": true,
            "enabled": "Enabled"
        }
    ]);
    let providers: Vec<order_up_adapters::paseo::ProviderInfo> =
        serde_json::from_value(raw).expect("parse provider list");
    assert_eq!(providers.len(), 7);

    assert!(providers[0].is_available());
    assert_eq!(providers[0].effective_status(), "available");
    assert_eq!(providers[0].label(), Some("order up Antigravity"));

    assert!(!providers[1].is_enabled());
    assert!(!providers[1].is_available());
    assert_eq!(providers[1].effective_status(), "disabled");

    assert!(!providers[2].is_available());
    assert_eq!(providers[2].effective_status(), "error");

    assert!(!providers[3].is_available());
    assert_eq!(providers[3].effective_status(), "unavailable");

    assert!(!providers[4].is_enabled());
    assert!(!providers[4].is_available());
    assert_eq!(providers[4].effective_status(), "disabled");

    assert!(providers[5].is_available());
    assert_eq!(providers[5].effective_status(), "available");

    assert!(!providers[6].is_available());
    assert_eq!(providers[6].effective_status(), "error");
}

// ---------------------------------------------------------------------------
// 5. Verifier runner + protocol-2 control record tests
// ---------------------------------------------------------------------------

#[test]
fn verifier_browser_identity_and_ansi_tail_sanitization() {
    assert_eq!(
        parse_browser_checkout_identity("1").unwrap(),
        (1, None, None)
    );
    assert_eq!(
        parse_browser_checkout_identity("2-3").unwrap(),
        (2, Some(3), None)
    );
    assert_eq!(
        parse_browser_checkout_identity("3-4-verification-2").unwrap(),
        (3, Some(4), Some(2))
    );
    assert!(parse_browser_checkout_identity("4").is_err());
    assert!(parse_browser_checkout_identity("1-verification-1").is_err());
    assert!(parse_browser_checkout_identity("../1").is_err());

    let dirty = b"\x1b[31merror[E0001]\x1b[0m: bad\x07\n\x1b]0;title\x07line2\tok\n";
    let clean = strip_ansi_and_bound_tail(dirty);
    assert_eq!(clean, "error[E0001]: bad\nline2\tok");

    // 250 lines capped to last 200 lines.
    let many: String = (1..=250).map(|i| format!("line-{i}\n")).collect();
    let bounded = strip_ansi_and_bound_tail(many.as_bytes());
    let lines: Vec<&str> = bounded.lines().collect();
    assert_eq!(lines.len(), 200);
    assert_eq!(lines.first().copied(), Some("line-51"));
    assert_eq!(lines.last().copied(), Some("line-250"));
}

#[tokio::test]
async fn verifier_runner_pass_stage_fail_cancel_and_validation() {
    let dir = tempfile::tempdir().unwrap();
    let head = "d".repeat(40);

    // Fake verifier script driven by request.payload["mode"].
    // Invoked via `sh <script>` so it works inside hermetic Nix sandboxes without /usr/bin/env.
    let script = dir.path().join("fake-verifier.sh");
    std::fs::write(
        &script,
        r#"set -eu
req=$(cat)
if printf '%s' "$req" | grep -q '"probe"'; then
  printf '{"control":1}\n'
  exit 0
fi
if printf '%s' "$req" | grep -q '"mode":"pass"'; then
  printf 'running stage ok\n' >&2
  printf '{"head":"%s","phase":"verification","passed":true,"part":1,"peak_bytes":1048576}' \
    "dddddddddddddddddddddddddddddddddddddddd"
  exit 0
fi
if printf '%s' "$req" | grep -q '"mode":"stage_fail"'; then
  printf '\033[31mFAILED stage check\033[0m\n' >&2
  printf '{"head":"%s","phase":"verification","passed":false,"failed_stage":"test","output_start":0,"output_end":28}' \
    "dddddddddddddddddddddddddddddddddddddddd"
  exit 20
fi
if printf '%s' "$req" | grep -q '"mode":"bad_head"'; then
  printf '{"head":"0000000000000000000000000000000000000000","phase":"verification","passed":true}'
  exit 0
fi
if printf '%s' "$req" | grep -q '"mode":"sleep"'; then
  sleep 30
  exit 0
fi
exit 1
"#,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let runner =
        KitchenCheckRunner::with_argv(vec!["sh".into(), script.to_string_lossy().into_owned()])
            .unwrap();
    let probed = runner.probe("verification-result").await.unwrap();
    assert_eq!(probed, Some(json!({"control": 1})));

    // Pass with part + peak_bytes.
    let log_pass = dir.path().join("pass.log");
    let mut payload = serde_json::Map::new();
    payload.insert("mode".into(), json!("pass"));
    let req_pass = VerifierRequest {
        head: head.clone(),
        phase: VerifierPhase::Verification,
        target_id: Some("order-up".into()),
        expected_stages: vec!["test".into()],
        part: Some(1),
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: None,
        payload,
    };
    let out = runner
        .run(
            &req_pass,
            &log_pass,
            VerifierLimits::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    match out {
        VerificationOutcome::Passed(Some(ev)) => {
            assert!(ev.passed);
            assert_eq!(ev.part, Some(1));
            assert_eq!(ev.peak_bytes, Some(1_048_576));
        }
        other => panic!("expected Passed, got {other:?}"),
    }

    // Stage failure (exit 20) with ANSI-stripped diagnostic tail.
    let log_fail = dir.path().join("fail.log");
    let mut payload_fail = serde_json::Map::new();
    payload_fail.insert("mode".into(), json!("stage_fail"));
    let req_fail = VerifierRequest {
        head: head.clone(),
        phase: VerifierPhase::Verification,
        target_id: Some("order-up".into()),
        expected_stages: vec!["test".into()],
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: None,
        payload: payload_fail,
    };
    let out_fail = runner
        .run(
            &req_fail,
            &log_fail,
            VerifierLimits::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    match out_fail {
        VerificationOutcome::StageFailed(ev) => {
            assert!(!ev.passed);
            assert_eq!(ev.failed_stage.as_deref(), Some("test"));
            assert_eq!(ev.tail, "FAILED stage check");
        }
        other => panic!("expected StageFailed, got {other:?}"),
    }

    // Mismatched head in control record -> Malformed.
    let log_bad = dir.path().join("bad.log");
    let mut payload_bad = serde_json::Map::new();
    payload_bad.insert("mode".into(), json!("bad_head"));
    let req_bad = VerifierRequest {
        head: head.clone(),
        phase: VerifierPhase::Verification,
        target_id: Some("order-up".into()),
        expected_stages: vec!["test".into()],
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: None,
        payload: payload_bad,
    };
    let err = runner
        .run(
            &req_bad,
            &log_bad,
            VerifierLimits::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AdapterError::Malformed { .. }));

    // Cancellation stops sleeping verifier promptly.
    let log_cancel = dir.path().join("cancel.log");
    let mut payload_sleep = serde_json::Map::new();
    payload_sleep.insert("mode".into(), json!("sleep"));
    let req_sleep = VerifierRequest {
        head,
        phase: VerifierPhase::Verification,
        target_id: Some("order-up".into()),
        expected_stages: vec!["test".into()],
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: None,
        payload: payload_sleep,
    };
    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        cancel_trigger.cancel();
    });
    let limits = VerifierLimits {
        poll_interval: Duration::from_millis(50),
        ..Default::default()
    };
    let cancel_err = runner
        .run(&req_sleep, &log_cancel, limits, cancel)
        .await
        .unwrap_err();
    assert!(matches!(cancel_err, AdapterError::Cancelled { .. }));
}

// ---------------------------------------------------------------------------
// 6. Git mirror, flock, checkout fallback, and atomic bundle tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn git_mirror_parity_checkout_fallback_and_atomic_bundle() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");

    // Verify mirror_path matches Python's `json.dumps(["example/order-up", "main"])` SHA-256.
    // hashlib.sha256(b'["example/order-up", "main"]').hexdigest()
    let expected_hash = {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(br#"["example/order-up", "main"]"#))
    };
    let computed = mirror_path(&state, "order-up", "example/order-up", "main");
    assert_eq!(
        computed,
        state
            .join("mirrors")
            .join(format!("order-up-{expected_hash}.git"))
    );

    // Create a local upstream bare repo + seed one commit.
    let upstream = dir.path().join("upstream.git");
    let seed = dir.path().join("seed");
    std::fs::create_dir_all(&seed).unwrap();
    let runner = Arc::new(TokioCommandRunner::new());
    let run_plain = |cwd: &std::path::Path, args: &[&str]| {
        let mut cmd = std::process::Command::new("git");
        cmd.current_dir(cwd)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .args([
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args);
        let st = cmd.status().unwrap();
        assert!(st.success(), "git {:?} failed", args);
    };
    run_plain(&seed, &["init", "--initial-branch=main"]);
    std::fs::write(seed.join("README.md"), "hello order up\n").unwrap();
    run_plain(&seed, &["add", "README.md"]);
    run_plain(&seed, &["commit", "-m", "initial"]);
    run_plain(
        dir.path(),
        &[
            "clone",
            "--bare",
            seed.to_str().unwrap(),
            upstream.to_str().unwrap(),
        ],
    );

    let git_ops = GitOps::new(runner).without_gh_credential_helper();
    let upstream_url = upstream.to_string_lossy().into_owned();
    let head = git_ops.rev_parse(&seed, "HEAD").await.unwrap();

    // Refresh bare mirror.
    let mirror = git_ops
        .refresh_mirror(
            &state,
            "order-up",
            "example/order-up",
            "main",
            &upstream_url,
            None,
        )
        .await
        .unwrap();
    assert!(mirror.is_dir());

    // MirrorLock contention check.
    {
        let _ex = MirrorLock::try_acquire(&mirror, MirrorLockMode::Exclusive).unwrap();
        assert!(MirrorLock::try_acquire(&mirror, MirrorLockMode::Shared)
            .unwrap_err()
            .is_conflict());
    }
    {
        let _sh1 = MirrorLock::try_acquire(&mirror, MirrorLockMode::Shared).unwrap();
        let _sh2 = MirrorLock::try_acquire(&mirror, MirrorLockMode::Shared).unwrap();
        assert!(MirrorLock::try_acquire(&mirror, MirrorLockMode::Exclusive)
            .unwrap_err()
            .is_conflict());
    }

    // Checkout via mirror succeeds (returns Ok(true)).
    let checkout1 = dir.path().join("work/c1");
    let used_mirror = git_ops
        .prepare_checkout(
            &state,
            "order-up",
            "example/order-up",
            "main",
            &upstream_url,
            &checkout1,
        )
        .await
        .unwrap();
    assert!(used_mirror);
    assert_eq!(git_ops.rev_parse(&checkout1, "HEAD").await.unwrap(), head);

    // Corrupt mirror -> falls back to cold clone (returns Ok(false)) and touches .repair.
    std::fs::remove_dir_all(mirror.join("objects")).unwrap();
    let checkout2 = dir.path().join("work/c2");
    let used_mirror2 = git_ops
        .prepare_checkout(
            &state,
            "order-up",
            "example/order-up",
            "main",
            &upstream_url,
            &checkout2,
        )
        .await
        .unwrap();
    assert!(!used_mirror2);
    assert!(mirror.with_extension("repair").exists());
    assert_eq!(git_ops.rev_parse(&checkout2, "HEAD").await.unwrap(), head);

    // Atomic bundle staging sets mode 0640 and produces a verifiable git bundle.
    let inputs = dir.path().join("inputs");
    let bundle = git_ops
        .create_bundle_atomic(&checkout2, &inputs, "run1-1-base.bundle")
        .await
        .unwrap();
    let mode = std::fs::metadata(&bundle).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o640);
    run_plain(&checkout2, &["bundle", "verify", bundle.to_str().unwrap()]);
}

#[tokio::test]
async fn failed_watcher_archives_only_its_own_agent_even_if_stop_fails() {
    let run_id = Uuid::new_v4();
    let id = Uuid::new_v4();
    let response = |v: serde_json::Value| MockCommandRunner::ok_stdout(v.to_string());
    let runner = MockCommandRunner::new(vec![
        response(json!([{"workspaceId":"wks_watcher", "cwd":"/tmp/watcher",
            "name":"Order Up builder watcher", "background":true}])),
        Err(AdapterError::unavailable("launch refused")),
        response(json!([
            {"id":Uuid::new_v4(), "labels":{(LABEL_RUN):run_id, (LABEL_ROLE):"builder-watcher"}},
            {"id":Uuid::new_v4(), "labels":{(LABEL_RUN):run_id, (LABEL_WATCHER_RUN):run_id, (LABEL_ROLE):"review"}},
            {"id":Uuid::new_v4(), "labels":{(LABEL_RUN):run_id, (LABEL_WATCHER_RUN):Uuid::new_v4(), (LABEL_ROLE):"builder-watcher"}},
            {"id":id, "labels":{(LABEL_RUN):run_id, (LABEL_WATCHER_RUN):run_id, (LABEL_ROLE):"builder-watcher"}}
        ])),
        Err(AdapterError::refused(None, "already stopped")),
        response(json!({})),
    ]);
    let client = PaseoCliClient::new(runner.clone(), PaseoConfig::new("/tmp/home"));
    let err = client
        .launch_builder_watcher(&LaunchWatcherRequest {
            run_id,
            provider: "kitchen-claude".into(),
            model: "test".into(),
            mode: "plan".into(),
            cwd: "/tmp/watcher".into(),
            prompt: "Check".into(),
            title: "Builder watcher".into(),
            schema_path: "/tmp/schema.json".into(),
            wait_timeout: "5m".into(),
            extra_labels: vec![],
        })
        .await
        .unwrap_err();
    assert!(err.to_string().contains("launch refused"));
    let calls = runner.calls();
    assert_eq!(calls.len(), 5);
    assert_eq!(&calls[2].args[..3], ["ls", "--global", "--background"]);
    assert_eq!(&calls[3].args[..3], ["agent", "stop", &id.to_string()]);
    assert_eq!(&calls[4].args[..2], ["archive", &id.to_string()]);
    assert!(!calls[4].args.iter().any(|a| a == "--force"));
}

#[tokio::test]
async fn watcher_translates_codex_mode_only_for_local_review_checkouts() {
    let local = || PaseoConfig::new("/tmp/home");
    let root = PaseoCliClient::new(MockCommandRunner::new(vec![]), local())
        .cook_launcher()
        .unwrap()
        .root
        .join(Uuid::new_v4().to_string())
        .join("1");
    let review = root.join("review").join(Uuid::new_v4().to_string());
    let implementation = root.join("implement").join(Uuid::new_v4().to_string());
    for (config, cwd, expected) in [
        (local(), review.clone(), "auto"),
        (local(), implementation, "read-only"),
        (local(), "/tmp/state".into(), "read-only"),
        (PaseoConfig::hosted("/tmp/home"), review, "read-only"),
    ] {
        let runner = MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(
                json!([{
                    "workspaceId": "wks_watcher", "cwd": cwd,
                    "name": "Order Up builder watcher", "background": true
                }])
                .to_string(),
            ),
            MockCommandRunner::ok_stdout(json!({"agentId": Uuid::new_v4()}).to_string()),
        ]);
        let client = PaseoCliClient::new(runner.clone(), config);
        client
            .launch_builder_watcher(&LaunchWatcherRequest {
                run_id: Uuid::new_v4(),
                provider: "kitchen-codex".into(),
                model: "test".into(),
                mode: "read-only".into(),
                cwd: cwd.clone(),
                prompt: "Check the builder".into(),
                title: "Builder watcher".into(),
                schema_path: "/tmp/schema.json".into(),
                wait_timeout: "5m".into(),
                extra_labels: vec![],
            })
            .await
            .unwrap();
        let calls = runner.calls();
        let args = &calls[1].args;
        assert_eq!(args[0], "run");
        assert!(args
            .windows(2)
            .any(|p| p == ["--cwd", cwd.to_str().unwrap()]));
        assert!(args.windows(2).any(|p| p == ["--mode", expected]));
    }
}

#[tokio::test]
async fn watcher_reuses_only_its_background_workspace_across_runs() {
    let req = LaunchWatcherRequest {
        run_id: Uuid::new_v4(),
        provider: "codex".into(),
        model: "test".into(),
        mode: "read-only".into(),
        cwd: "/tmp/state".into(),
        prompt: "Check the builder".into(),
        title: "Builder watcher".into(),
        schema_path: "/tmp/schema.json".into(),
        wait_timeout: "5m".into(),
        extra_labels: vec![],
    };
    let workspace = json!({
        "workspaceId":"wks_watcher", "cwd":"/tmp/state",
        "name":"Order Up builder watcher", "background":true
    });
    let others = json!([
        {"workspaceId":"wks_user", "cwd":"/tmp/state", "name":"Order Up builder watcher", "background":false},
        {"workspaceId":"wks_other", "cwd":"/tmp/other", "name":"Order Up builder watcher", "background":true},
        {"workspaceId":"wks_worker", "cwd":"/tmp/state", "name":"worker", "background":true}
    ]);
    let response = |v: serde_json::Value| MockCommandRunner::ok_stdout(v.to_string());
    let agent = json!({"agentId":Uuid::new_v4()});
    let runner = MockCommandRunner::new(vec![
        response(others.clone()),
        response(workspace.clone()),
        response(agent.clone()),
        response(json!([workspace])),
        response(agent),
    ]);
    // If a host ignores the background flag, never start a visible agent.
    let rejected = MockCommandRunner::new(vec![response(json!([])), response(others[0].clone())]);
    let client = PaseoCliClient::new(rejected.clone(), PaseoConfig::new("/tmp/home"));
    assert!(client.launch_builder_watcher(&req).await.is_err());
    assert_eq!(rejected.calls().len(), 2);

    let client = PaseoCliClient::new(runner.clone(), PaseoConfig::new("/tmp/home"));
    client.launch_builder_watcher(&req).await.unwrap();
    client
        .launch_builder_watcher(&LaunchWatcherRequest {
            run_id: Uuid::new_v4(),
            ..req
        })
        .await
        .unwrap();
    let calls = runner.calls();
    assert_eq!(calls.len(), 5);
    for i in [0, 3] {
        assert_eq!(&calls[i].args[..3], ["workspace", "ls", "--background"]);
    }
    assert_eq!(&calls[1].args[..2], ["workspace", "create"]);
    assert!(calls[1].args.iter().any(|arg| arg == "--background"));
    for i in [2, 4] {
        assert!(calls[i]
            .args
            .windows(2)
            .any(|pair| pair == ["--workspace", "wks_watcher"]));
        assert!(!calls[i].args.iter().any(|arg| arg == "--new-workspace"));
    }
}

#[tokio::test]
async fn hosted_review_distinguishes_paseo_errors_from_verdicts() {
    let dir = tempfile::tempdir().unwrap();
    let schema_path = dir.path().join("review.json");
    std::fs::write(
        &schema_path,
        verdict_schema_with_decisions(&[], false).to_string(),
    )
    .unwrap();
    let req = LaunchReviewRequest {
        run_id: Uuid::new_v4(),
        session: Uuid::new_v4(),
        role: "review".into(),
        head: "a".repeat(40),
        provider: "helper".into(),
        model: "buzz".into(),
        mode: String::new(),
        cwd: dir.path().into(),
        prompt: "Review diff".into(),
        title: "review".into(),
        schema_path,
        wait_timeout: "5m".into(),
        extra_env: vec![],
        workspace_id: Some("wks_review".into()),
    };
    let id = Uuid::new_v4();
    let verdict = "```order-up-review\n{\"verdict\":\"pass\"}\n```";
    for result in [
        MockCommandRunner::ok_stdout(
            json!({"agentId":id,"status":"timeout","output": verdict}).to_string(),
        ),
        MockCommandRunner::ok_stdout(json!({"agentId":id,"status":"error"}).to_string()),
        Err(AdapterError::unavailable("transport failure")),
    ] {
        let runner = MockCommandRunner::new(vec![
            result,
            MockCommandRunner::ok_stdout(
                json!({"agentId":id,"items":[{"type":"assistant_message","text":verdict}]})
                    .to_string(),
            ),
        ]);
        let client = PaseoCliClient::new(runner, PaseoConfig::hosted("/tmp/home"));
        let err = client.launch_structured_review(&req).await.unwrap_err();
        assert!(
            err.to_string().starts_with("Hosted review interrupted:"),
            "{err}"
        );
    }
    let client = |output: &str, agent: Uuid, text: &str| {
        let runner = MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(json!({"agentId":id,"output":output}).to_string()),
            MockCommandRunner::ok_stdout(
                json!({"agentId":agent,"items":[
                    {"type":"assistant_message","text":text}
                ]})
                .to_string(),
            ),
        ]);
        PaseoCliClient::new(runner, PaseoConfig::hosted("/tmp/home"))
    };
    for (output, text) in [
        (
            "[System Error] Worker pickup unconfirmed after 180s. private detail",
            verdict,
        ),
        (
            "",
            "[System Error] worker did not pick up the prompt within 180s. private detail",
        ),
    ] {
        let err = client(output, id, text)
            .launch_structured_review(&req)
            .await
            .unwrap_err();
        assert!(matches!(err, AdapterError::Unavailable { .. }));
        assert!(err.to_string().contains("worker pickup unconfirmed"));
        assert!(!err.to_string().contains("private detail"));
    }
    for (agent, text) in [(id, "no verdict"), (Uuid::new_v4(), verdict)] {
        let err = client("", agent, text)
            .launch_structured_review(&req)
            .await
            .unwrap_err();
        assert!(
            err.to_string().starts_with("Hosted review interrupted:"),
            "{err}"
        );
    }
    for (output, text) in [(verdict, ""), ("", verdict)] {
        assert_eq!(
            client(output, id, text)
                .launch_structured_review(&req)
                .await
                .unwrap(),
            json!({"verdict":"pass"})
        );
    }
    // Invalid CLI JSON in remote mode must preserve `AdapterError::Malformed` (never
    // downgrade to `Unavailable`) so controller recovery treats it as terminal.
    let malformed_cli_runner =
        MockCommandRunner::new(vec![MockCommandRunner::ok_stdout("{not valid cli json")]);
    let malformed_cli_client =
        PaseoCliClient::new(malformed_cli_runner, PaseoConfig::hosted("/tmp/home"));
    let malformed_err = malformed_cli_client
        .launch_structured_review(&req)
        .await
        .unwrap_err();
    assert!(
        matches!(malformed_err, AdapterError::Malformed { .. }),
        "expected Malformed for invalid remote CLI JSON, got {malformed_err:?}"
    );
    assert!(
        malformed_err
            .to_string()
            .starts_with("Hosted review interrupted:"),
        "{malformed_err}"
    );
    // Two-command hosted sequence: valid initial envelope with only `agentId`, followed
    // by malformed JSON from `agent_logs`, must also preserve `AdapterError::Malformed`.
    let malformed_logs_runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(json!({"agentId": id, "output": ""}).to_string()),
        MockCommandRunner::ok_stdout("{not valid logs json"),
    ]);
    let malformed_logs_client =
        PaseoCliClient::new(malformed_logs_runner, PaseoConfig::hosted("/tmp/home"));
    let malformed_logs_err = malformed_logs_client
        .launch_structured_review(&req)
        .await
        .unwrap_err();
    assert!(
        matches!(malformed_logs_err, AdapterError::Malformed { .. }),
        "expected Malformed for invalid remote agent_logs JSON, got {malformed_logs_err:?}"
    );
    assert!(
        malformed_logs_err
            .to_string()
            .starts_with("Hosted review interrupted:"),
        "{malformed_logs_err}"
    );
    // Strict duplicate-key rejection on structured review stdout (both direct verdict
    // payloads and hosted object-valued envelope responses).
    for (cfg, raw_stdout) in [
        (
            PaseoConfig::new("/tmp/home"),
            r#"{"verdict":"changes","verdict":"pass","findings":[],"test_integrity":{"weakened":false,"hardcoded_or_special_cased":false,"notes":"ok"},"within_task_scope":true}"#,
        ),
        (
            PaseoConfig::hosted("/tmp/home"),
            r#"{"agentId":"00000000-0000-0000-0000-000000000001","output":{"verdict":"changes","verdict":"pass","findings":[]}}"#,
        ),
    ] {
        let dup_runner = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(raw_stdout)]);
        let dup_client = PaseoCliClient::new(dup_runner, cfg);
        let err = dup_client.launch_structured_review(&req).await.unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "expected Malformed for duplicate keys in stdout, got {err:?}"
        );
    }
    let mut tb_req = req.clone();
    tb_req.role = "tie-breaker".into();
    for (cfg, raw_stdout) in [
        (
            PaseoConfig::new("/tmp/home"),
            r#"{"resolutions":[{"finding_id":"F1","decision":"uphold_reviewer","decision":"accept_coder","rationale":"ok"}],"summary":"s"}"#,
        ),
        (
            PaseoConfig::hosted("/tmp/home"),
            r#"{"agentId":"00000000-0000-0000-0000-000000000001","output":{"resolutions":[{"finding_id":"F1","decision":"uphold_reviewer","decision":"accept_coder","rationale":"ok"}],"summary":"s"}}"#,
        ),
    ] {
        let dup_runner = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(raw_stdout)]);
        let dup_client = PaseoCliClient::new(dup_runner, cfg);
        let err = dup_client
            .launch_structured_review(&tb_req)
            .await
            .unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "expected Malformed for duplicate decision keys in tie-breaker stdout, got {err:?}"
        );
    }
}

#[tokio::test]
async fn structured_review_and_turn_use_background_workspaces_and_queries() {
    let dir = tempfile::tempdir().unwrap();
    let schema_path = dir.path().join("review.json");
    let schema = verdict_schema_with_decisions(&[], true);
    std::fs::write(&schema_path, schema.to_string()).unwrap();
    let review_req = LaunchReviewRequest {
        run_id: Uuid::new_v4(),
        session: Uuid::new_v4(),
        role: "review-eval".into(),
        head: "a".repeat(40),
        provider: "codex".into(),
        model: "test".into(),
        mode: "read-only".into(),
        cwd: "/tmp/.tmpEval1".into(),
        prompt: "Review diff".into(),
        title: "order up reviewer eval".into(),
        schema_path: schema_path.clone(),
        wait_timeout: "5m".into(),
        extra_env: vec![],
        workspace_id: None,
    };
    let response = |v: serde_json::Value| MockCommandRunner::ok_stdout(v.to_string());
    let visible_ws = json!({
        "workspaceId": "wks_visible",
        "cwd": "/tmp/.tmpEval1",
        "name": "order up reviewer eval",
        "background": false
    });
    let bg_review_ws = json!({
        "workspaceId": "wks_eval_bg",
        "cwd": "/tmp/.tmpEval1",
        "name": "order up reviewer eval",
        "background": true
    });
    let verdict = json!({"verdict": "pass", "findings": []});

    // Reject a visible workspace returned for a background request without launching an agent.
    let rejected_review = MockCommandRunner::new(vec![response(visible_ws.clone())]);
    let client = PaseoCliClient::new(rejected_review.clone(), PaseoConfig::new("/tmp/home"));
    assert!(client.launch_structured_review(&review_req).await.is_err());
    assert_eq!(rejected_review.calls().len(), 1);

    let review_runner = MockCommandRunner::new(vec![response(bg_review_ws), response(verdict)]);
    let client = PaseoCliClient::new(review_runner.clone(), PaseoConfig::new("/tmp/home"));
    client.launch_structured_review(&review_req).await.unwrap();
    let review_calls = review_runner.calls();
    assert_eq!(review_calls.len(), 2);
    assert_eq!(&review_calls[0].args[..2], ["workspace", "create"]);
    assert!(review_calls[0].args.iter().any(|arg| arg == "--background"));
    assert!(review_calls[1]
        .args
        .windows(2)
        .any(|pair| pair == ["--workspace", "wks_eval_bg"]));
    assert!(!review_calls[1]
        .args
        .iter()
        .any(|arg| arg == "--new-workspace"));

    assert!(review_calls[1]
        .args
        .windows(2)
        .any(|pair| pair == ["--mode", "read-only"]));

    let hosted_bg_ws = json!({
        "workspaceId": "wks_hosted_review_bg",
        "cwd": "/tmp/.tmpEval1",
        "name": "order up reviewer eval",
        "background": true
    });
    let hosted_runner = MockCommandRunner::new(vec![
        response(hosted_bg_ws),
        response(json!({"verdict": "pass"})),
    ]);
    let hosted = PaseoCliClient::new(hosted_runner.clone(), PaseoConfig::hosted("/tmp/home"));
    hosted
        .launch_structured_review(&LaunchReviewRequest {
            role: "review".into(),
            provider: "helper".into(),
            model: "buzz".into(),
            mode: String::new(),
            ..review_req
        })
        .await
        .unwrap();
    let calls = hosted_runner.calls();
    assert_eq!(calls.len(), 2);
    let args = &calls[1].args;
    let prompt = args.iter().find(|arg| arg.contains("Review diff")).unwrap();
    assert!(prompt.contains("`order-up-review`"));
    assert!(prompt.contains(&schema.to_string()));
    assert!(prompt.contains(r#"["blocker","major","minor"]"#));
    assert!(!prompt.contains("pass|changes|escalate"));
    assert!(!args
        .iter()
        .any(|arg| arg == "--output-schema" || arg.contains(schema_path.to_str().unwrap())));
    assert_eq!(&calls[0].args[..2], ["workspace", "create"]);
    assert!(calls[0].args.iter().any(|arg| arg == "--background"));
    assert!(calls[1]
        .args
        .windows(2)
        .any(|pair| pair == ["--workspace", "wks_hosted_review_bg"]));
    assert!(!calls[1]
        .args
        .iter()
        .any(|arg| arg == "--mode" || arg.is_empty()));

    // Structured turns use background workspaces and include --background when recovering agent IDs.
    let turn_run_id = Uuid::new_v4();
    let turn_session = Uuid::new_v4();
    let recovered_id = Uuid::new_v4();
    let turn_req = LaunchStructuredTurnRequest {
        run_id: turn_run_id,
        session: turn_session,
        role: "discovery".into(),
        provider: "codex".into(),
        model: "test".into(),
        mode: "read-only".into(),
        cwd: "/tmp/.tmpTurn1".into(),
        prompt: "Inspect repo".into(),
        title: "Integration discovery".into(),
        schema_path: "/tmp/turn-schema.json".into(),
        wait_timeout: "5m".into(),
        extra_labels: vec![],
        workspace_id: None,
        max_cost_usd: None,
    };
    let bg_turn_ws = json!({
        "workspaceId": "wks_turn_bg",
        "cwd": "/tmp/.tmpTurn1",
        "name": "Integration discovery",
        "background": true
    });
    let turn_runner = MockCommandRunner::new(vec![
        response(bg_turn_ws),
        response(json!({"findings": []})),
        response(json!([{
            "id": recovered_id.to_string(),
            "labels": {
                LABEL_RUN: turn_run_id.to_string(),
                LABEL_SESSION: turn_session.to_string()
            }
        }])),
    ]);
    let client = PaseoCliClient::new(turn_runner.clone(), PaseoConfig::new("/tmp/home"));
    let result = client.launch_structured_turn(&turn_req).await.unwrap();
    assert_eq!(result.agent_id, Some(recovered_id));
    let turn_calls = turn_runner.calls();
    assert_eq!(turn_calls.len(), 3);
    assert_eq!(&turn_calls[0].args[..2], ["workspace", "create"]);
    assert!(turn_calls[0].args.iter().any(|arg| arg == "--background"));
    assert!(turn_calls[1]
        .args
        .windows(2)
        .any(|pair| pair == ["--workspace", "wks_turn_bg"]));
    assert!(!turn_calls[1]
        .args
        .iter()
        .any(|arg| arg == "--new-workspace"));
    assert!(turn_calls[2].args.iter().any(|arg| arg == "--background"));

    // review_inventory queries background workspaces too.
    let inv_runner = MockCommandRunner::new(vec![response(json!([])), response(json!([]))]);
    let client = PaseoCliClient::new(inv_runner.clone(), PaseoConfig::new("/tmp/home"));
    client.review_inventory().await.unwrap();
    for call in inv_runner.calls() {
        assert!(call.args.iter().any(|arg| arg == "--background"));
    }
}

#[tokio::test]
async fn quality_scorer_enforces_strict_read_only_mode_and_refuses_remote_cwd_override() {
    let response = |v: serde_json::Value| MockCommandRunner::ok_stdout(v.to_string());
    let run_id = Uuid::new_v4();
    let session = Uuid::new_v4();
    let agent_id = Uuid::new_v4();
    let make_req = |mode: &str| LaunchStructuredTurnRequest {
        run_id,
        session,
        role: "quality-scorer".into(),
        provider: "codex".into(),
        model: "gpt-5.4-mini".into(),
        mode: mode.into(),
        cwd: PathBuf::from("/tmp/isolated-quality-scorers"),
        prompt: "Grade this run".into(),
        title: "Quality scorer".into(),
        schema_path: PathBuf::from("/tmp/isolated-quality-scorers/schema.json"),
        wait_timeout: "45s".into(),
        extra_labels: vec![],
        workspace_id: None,
        max_cost_usd: None,
    };

    // 1. Write-capable and unknown modes are rejected fail-closed without spawning Paseo.
    for bad_mode in [
        "workspace-write",
        "auto",
        "auto-review",
        "bypassPermissions",
        "custom",
    ] {
        let runner = MockCommandRunner::new(vec![]);
        let client = PaseoCliClient::new(runner.clone(), PaseoConfig::new("/tmp/home"));
        let err = client
            .launch_structured_turn(&make_req(bad_mode))
            .await
            .expect_err("non-read-only mode must be rejected");
        assert!(err.to_string().contains("read-only"), "got: {err}");
        assert!(
            runner.calls().is_empty(),
            "must not invoke paseo for mode `{bad_mode}`"
        );
    }

    // 2. Remote mode (which would replace isolated scratch cwd with remote_cwd) is rejected fail-closed.
    let mut remote_cfg = PaseoConfig::new("/tmp/home");
    remote_cfg.remote_mode = true;
    remote_cfg.remote_cwd = Some(PathBuf::from("/workspace/repo-checkout"));
    let remote_runner = MockCommandRunner::new(vec![]);
    let remote_client = PaseoCliClient::new(remote_runner.clone(), remote_cfg);
    let err = remote_client
        .launch_structured_turn(&make_req("read-only"))
        .await
        .expect_err("remote_mode must be refused for quality-scorer");
    assert!(err.to_string().contains("remote_mode"), "got: {err}");
    assert!(remote_runner.calls().is_empty());

    // 3. Local read-only mode succeeds with exact `--mode read-only`, isolated `--cwd`, and `--output-schema`.
    let local_runner = MockCommandRunner::new(vec![
        response(json!({
            "workspaceId": "wks_qs_bg",
            "cwd": "/tmp/isolated-quality-scorers",
            "name": "Quality scorer",
            "background": true
        })),
        response(json!({
            "agentId": agent_id.to_string(),
            "label": "good",
            "reason": "Clean diff"
        })),
    ]);
    let local_client = PaseoCliClient::new(local_runner.clone(), PaseoConfig::new("/tmp/home"));
    let res = local_client
        .launch_structured_turn(&make_req("read-only"))
        .await
        .expect("local read-only quality scorer succeeds");
    assert_eq!(res.agent_id, Some(agent_id));
    let calls = local_runner.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls[1]
        .args
        .windows(2)
        .any(|w| w == ["--mode", "read-only"]));
    assert!(calls[1]
        .args
        .windows(2)
        .any(|w| w == ["--cwd", "/tmp/isolated-quality-scorers"]));
    assert!(calls[1].args.windows(2).any(|w| w
        == [
            "--output-schema",
            "/tmp/isolated-quality-scorers/schema.json"
        ]));

    // 4. Capped dispatch (max_cost_usd = Some(..)) is refused fail-closed when Paseo CLI lacks cost-limit enforcement.
    assert!(!local_client.supports_structured_turn_cost_limit("codex"));
    let cap_runner = MockCommandRunner::new(vec![]);
    let cap_client = PaseoCliClient::new(cap_runner.clone(), PaseoConfig::new("/tmp/home"));
    let mut capped_req = make_req("read-only");
    capped_req.max_cost_usd = Some(0.25);
    let err = cap_client
        .launch_structured_turn(&capped_req)
        .await
        .expect_err("PaseoCliClient must refuse capped max_cost_usd fail-closed");
    assert!(err.to_string().contains("max_cost_usd"), "got: {err}");
    assert!(
        cap_runner.calls().is_empty(),
        "must not invoke paseo when cost limit cannot be enforced"
    );
}

#[test]
fn review_pairing_verdict_is_last_schema_property() {
    use order_up_adapters::paseo::ordered_review_schema;
    let disk = include_str!("../../../kitchen/review-schema.json");
    let static_schema = verdict_schema(&[]);
    let dynamic_schema = verdict_schema_with_decisions(&["login".into()], true);
    for (schema, raw) in [
        (&static_schema, disk.to_owned()),
        (
            &dynamic_schema,
            serde_json::to_string(&ordered_review_schema(&dynamic_schema)).unwrap(),
        ),
    ] {
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&raw).unwrap(),
            *schema
        );
        let normalized: String = raw.chars().filter(|c| !c.is_whitespace()).collect();
        let last = normalized.rsplit_once("\"verdict\":").unwrap().1;
        let verdict = last.strip_suffix("}}").unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(verdict).unwrap(),
            schema["properties"]["verdict"]
        );
    }
}

#[tokio::test]
async fn review_pairing_reads_standard_revert_and_squash_subject() {
    let sha = "a".repeat(40);
    let log = format!(
        "b\0tree\0Revert something\0This reverts commit {sha}.\n\0\n{sha}\0tree\0Fix (#8)\0\0\n"
    );
    let runner = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(log.into_bytes())]);
    let history = GitOps::new(runner)
        .review_history(std::path::Path::new("."))
        .await
        .unwrap();
    assert_eq!(history[0].reverts.as_ref(), Some(&sha));
    assert_eq!(history[1].sha, sha);
    assert!(history[1].matches_pr(8));
}

#[tokio::test]
async fn paseo_host_replaces_the_home_selector() {
    let req = LaunchWatcherRequest {
        run_id: Uuid::new_v4(),
        provider: "codex".into(),
        model: "test".into(),
        mode: "read-only".into(),
        cwd: "/tmp/state".into(),
        prompt: "Check the builder".into(),
        title: "Builder watcher".into(),
        schema_path: "/tmp/schema.json".into(),
        wait_timeout: "5m".into(),
        extra_labels: vec![],
    };
    for (config, selector) in [
        (
            PaseoConfig::new("/tmp/home").with_host("127.0.0.1:6767"),
            ["--host", "127.0.0.1:6767"],
        ),
        (PaseoConfig::new("/tmp/home"), ["--home", "/tmp/home"]),
    ] {
        let runner =
            MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(b"not json".to_vec())]);
        let client = PaseoCliClient::new(runner.clone(), config);
        assert!(client.launch_builder_watcher(&req).await.is_err());
        let calls = runner.calls();
        assert_eq!(calls.len(), 1);
        let args = &calls[0].args;
        assert_eq!(
            &args[args.len() - 3..],
            ["--json", selector[0], selector[1]]
        );
        let other = if selector[0] == "--host" {
            "--home"
        } else {
            "--host"
        };
        assert!(!args.iter().any(|arg| arg == other));
    }
}

#[test]
fn commit_checks_keep_actions_job_identity_and_timing_for_observation() {
    let report = order_up_adapters::github::parse_commit_checks(
        &serde_json::json!({"check_runs": [
            {"id": 9001, "name": "ci / test", "head_sha": "abc", "status": "completed",
             "conclusion": "success", "app": {"id": 15368},
             "started_at": "2026-12-15T17:55:00Z", "completed_at": "2026-12-15T17:59:00Z",
             "details_url": "https://github.com/acme/widgets/actions/runs/555/job/9001"},
            {"id": 9002, "name": "ci / lint", "head_sha": "abc", "status": "queued",
             "app": {"id": 15368},
             "details_url": "https://github.com/acme/widgets/actions/runs/555/attempts/2/job/9002"},
            {"id": 9003, "name": "other-app", "head_sha": "abc", "status": "completed",
             "conclusion": "success", "app": {"id": 1}}
        ]}),
        None,
    );
    assert_eq!(
        report.actions_runs.len(),
        2,
        "other apps are never observed jobs"
    );
    let test = &report.actions_runs["ci / test"];
    assert_eq!(test.check_run_id, Some(9001));
    assert_eq!((test.workflow_run_id, test.run_attempt), (Some(555), None));
    assert_eq!(test.started_at.as_deref(), Some("2026-12-15T17:55:00Z"));
    assert_eq!(test.completed_at.as_deref(), Some("2026-12-15T17:59:00Z"));
    let lint = &report.actions_runs["ci / lint"];
    assert_eq!(
        (lint.workflow_run_id, lint.run_attempt),
        (Some(555), Some(2))
    );
    assert_eq!(
        (lint.started_at.as_deref(), lint.completed_at.as_deref()),
        (None, None)
    );
}

#[tokio::test]
async fn cli_commit_checks_paginates_statuses_preserves_same_name_failure_and_rejects_truncation() {
    let sha_a = "c".repeat(40);
    let sha_b = "d".repeat(40);
    let check_runs_p1 = serde_json::json!({
        "total_count": 1,
        "check_runs": [{
            "id": 100,
            "name": "ci",
            "head_sha": sha_a,
            "status": "completed",
            "conclusion": "success",
            "app": {"id": 15368}
        }]
    });

    // Case 1: 100 passing statuses on page 1 + 1 failing status on page 2 sharing CheckRun
    // name `"ci"` on the same resolved SHA -> CLI paginates page 2 and preserves failure.
    let page1_statuses: Vec<serde_json::Value> = (0..100)
        .map(|i| serde_json::json!({"context": format!("ctx-{i}"), "state": "success"}))
        .collect();
    let status_p1 = serde_json::json!({
        "sha": sha_a,
        "state": "failure",
        "total_count": 101,
        "statuses": page1_statuses,
    });
    let status_p2 = serde_json::json!({
        "sha": sha_a,
        "state": "failure",
        "total_count": 101,
        "statuses": [{"context": "ci", "state": "failure", "description": "red on main"}],
    });
    let report = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&check_runs_p1).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&status_p1).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&status_p2).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(!report.incomplete_or_contradictory);
    assert!(
        report.failed.iter().any(|f| f.name == "ci"),
        "CLI page-2 failing status sharing CheckRun name must be preserved: {report:?}"
    );

    // Case 2: moving-ref SHA mismatch (`check-runs` on `sha_a`, `status` on `sha_b`) fails closed.
    let status_sha_b = serde_json::json!({
        "sha": sha_b,
        "state": "pending",
        "total_count": 0,
        "statuses": [],
    });
    let mixed_sha = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&check_runs_p1).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&status_sha_b).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(
        mixed_sha.incomplete_or_contradictory,
        "CLI commit_checks must flag mixed commit SHA between check-runs and status"
    );

    // Case 3: truncated check-runs `total_count: 2` with only 1 run fails closed.
    let truncated_runs = serde_json::json!({
        "total_count": 2,
        "check_runs": [{
            "id": 100,
            "name": "ci",
            "head_sha": sha_a,
            "status": "completed",
            "conclusion": "success",
            "app": {"id": 15368}
        }]
    });
    let clean_status_a = serde_json::json!({
        "sha": sha_a,
        "state": "pending",
        "total_count": 0,
        "statuses": [],
    });
    let trunc_runs = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&truncated_runs).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&clean_status_a).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(
        trunc_runs.incomplete_or_contradictory,
        "CLI commit_checks must flag truncated check-runs total_count"
    );

    // Case 4: legitimate zero-status / zero-check-run commit stays clean (including pinned check-runs re-query on resolved `sha_a`).
    let empty_runs = serde_json::json!({
        "total_count": 0,
        "check_runs": [],
    });
    let no_ci = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&empty_runs).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&clean_status_a).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&empty_runs).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(!no_ci.incomplete_or_contradictory);
    assert!(no_ci.failed.is_empty());

    // Case 5: moving ref `main` returned 0 check-runs on old commit, then moved to `sha_b`
    // which has a failing check-run -> pinned `/commits/{sha_b}/check-runs` catches the failure.
    let failing_runs_b = serde_json::json!({
        "total_count": 1,
        "check_runs": [{
            "id": 200,
            "name": "ci",
            "head_sha": sha_b,
            "status": "completed",
            "conclusion": "failure",
            "app": {"id": 15368}
        }]
    });
    let moved_empty = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&empty_runs).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&status_sha_b).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&failing_runs_b).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(
        moved_empty.failed.iter().any(|f| f.name == "ci"),
        "CLI pinned check-runs re-query must catch failure on resolved commit sha_b: {moved_empty:?}"
    );

    // Case 6: conflicting duplicate check-run ID (`failure` -> `success`, `total_count: 2`)
    // fails closed and preserves failure.
    let dup_conflict_runs = serde_json::json!({
        "total_count": 2,
        "check_runs": [
            {
                "id": 100,
                "name": "ci",
                "head_sha": sha_a,
                "status": "completed",
                "conclusion": "failure",
                "app": {"id": 15368}
            },
            {
                "id": 100,
                "name": "ci",
                "head_sha": sha_a,
                "status": "completed",
                "conclusion": "success",
                "app": {"id": 15368}
            }
        ]
    });
    let dup_conflict = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&dup_conflict_runs).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&clean_status_a).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(dup_conflict.incomplete_or_contradictory);
    assert!(dup_conflict.failed.iter().any(|f| f.name == "ci"));

    // Case 7: repeated identical check-run ID across 2 CLI pages (100 runs on page 1 +
    // repeated `id: 1` on page 2 with `total_count: 101`) hiding a missing run fails closed.
    let runs_page1_items: Vec<serde_json::Value> = (1..=100u64)
        .map(|id| {
            serde_json::json!({
                "id": id,
                "name": format!("job-{id}"),
                "head_sha": sha_a,
                "status": "completed",
                "conclusion": "success",
                "app": {"id": 15368}
            })
        })
        .collect();
    let runs_p1 = serde_json::json!({
        "total_count": 101,
        "check_runs": runs_page1_items,
    });
    let runs_p2_dup = serde_json::json!({
        "total_count": 101,
        "check_runs": [{
            "id": 1,
            "name": "job-1",
            "head_sha": sha_a,
            "status": "completed",
            "conclusion": "success",
            "app": {"id": 15368}
        }],
    });
    let dup_hidden = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&runs_p1).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&runs_p2_dup).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&clean_status_a).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(dup_hidden.incomplete_or_contradictory);

    // Case 8: missing check-run `id` fails closed.
    let missing_id_runs = serde_json::json!({
        "total_count": 1,
        "check_runs": [{
            "name": "ci",
            "head_sha": sha_a,
            "status": "completed",
            "conclusion": "success",
            "app": {"id": 15368}
        }]
    });
    let missing_id = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&missing_id_runs).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&clean_status_a).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(missing_id.incomplete_or_contradictory);

    // Case 9: valid distinct-ID rerun (`id: 100` failure superseded by `id: 200` success) stays clean.
    let valid_rerun_runs = serde_json::json!({
        "total_count": 2,
        "check_runs": [
            {
                "id": 100,
                "name": "ci",
                "head_sha": sha_a,
                "status": "completed",
                "conclusion": "failure",
                "app": {"id": 15368}
            },
            {
                "id": 200,
                "name": "ci",
                "head_sha": sha_a,
                "status": "completed",
                "conclusion": "success",
                "app": {"id": 15368}
            }
        ]
    });
    let valid_rerun = GhCliClient::new(MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(serde_json::to_vec(&valid_rerun_runs).unwrap()),
        MockCommandRunner::ok_stdout(serde_json::to_vec(&clean_status_a).unwrap()),
    ]))
    .commit_checks("example/order-up", "main")
    .await
    .unwrap();
    assert!(!valid_rerun.incomplete_or_contradictory);
    assert!(valid_rerun.failed.is_empty());
    assert_eq!(valid_rerun.passed, vec!["ci".to_owned()]);
}

/// Observe one hosted coder whose session reports `status`, with these log replies.
async fn observe_hosted_coder(
    status: &str,
    logs: AdapterResult<CommandOutput>,
    agent_id: Uuid,
) -> AdapterResult<Option<ObservedSession>> {
    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(
            serde_json::to_vec(&json!([{
                "Id": agent_id.to_string(),
                "Status": status,
                "Provider": "codex",
                "Model": "gpt-5.4",
                "Cwd": "/tmp/work",
                "Archived": false
            }]))
            .unwrap(),
        ),
        logs,
    ]);
    PaseoCliClient::new(runner, PaseoConfig::hosted("/tmp/home"))
        .observe_coder_by_id(agent_id)
        .await
}

fn coder_logs(agent_id: Uuid, items: serde_json::Value) -> AdapterResult<CommandOutput> {
    MockCommandRunner::ok_stdout(
        serde_json::to_vec(&json!({"agentId": agent_id.to_string(), "items": items})).unwrap(),
    )
}

#[tokio::test]
async fn hosted_coder_failures_come_from_the_current_identified_turn() {
    use order_up_adapters::buzz::CoderFailureCategory;
    let agent_id = Uuid::new_v4();
    let denial = json!({"type":"assistant_message","text":
        "```order-up-result\n{\"status\":\"error\",\"category\":\"publication_unavailable\",\"reason\":\"synthetic\"}\n```"});
    let observed = |observation| match observation {
        Some(ObservedSession::Found {
            status, failure, ..
        }) => (status, failure),
        other => panic!("unexpected observation: {other:?}"),
    };

    for status in ["idle", "error"] {
        let logs = coder_logs(agent_id, json!([denial.clone()]));
        let found = observe_hosted_coder(status, logs, agent_id).await.unwrap();
        assert_eq!(
            observed(found),
            (
                "error".to_owned(),
                Some(CoderFailureCategory::PublicationUnavailable)
            )
        );
    }

    // A denial from an earlier turn no longer applies.
    let stale = coder_logs(
        agent_id,
        json!([
            denial.clone(),
            {"type":"user_message","text":"Continue."},
            {"type":"assistant_message","text":"Working on it."}
        ]),
    );
    let found = observe_hosted_coder("idle", stale, agent_id).await.unwrap();
    assert_eq!(observed(found), ("idle".to_owned(), None));

    // Another session's log, or an unreadable one, is never classified. The
    // session stays identified so no second worker is launched for it.
    let mismatched = coder_logs(Uuid::new_v4(), json!([denial]));
    let failed = Err(AdapterError::unavailable("synthetic log failure"));
    for logs in [mismatched, failed] {
        let found = observe_hosted_coder("error", logs, agent_id).await.unwrap();
        assert_eq!(observed(found), ("reply_unread".to_owned(), None));
    }
}

#[tokio::test]
async fn inspect_agent_and_expediter_fail_closed_on_ambiguous_permissions_and_enrich_labels() {
    let agent_id = Uuid::new_v4();

    // 1. General inspect_agent fails closed on null or malformed PendingPermissions.
    for malformed_perm in [json!(null), json!("false"), json!({}), json!(-1)] {
        let runner = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            json!({
                "Id": agent_id.to_string(),
                "Status": "idle",
                "Provider": "codex",
                "Model": "gpt-5.4",
                "Cwd": "/tmp/work",
                "Archived": false,
                "PendingPermissions": malformed_perm
            })
            .to_string(),
        )]);
        let client = PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"));
        let insp = client.inspect_agent(agent_id).await.unwrap();
        assert!(
            insp.pending_permissions,
            "malformed PendingPermissions={malformed_perm} must fail closed"
        );
        assert_eq!(insp.effective_status(), "permission");
    }

    // 2. Strict inspect_expediter_agent rejects absent/null/malformed PendingPermissions
    // and absent/malformed Archived.
    for invalid_payload in [
        json!({
            "Id": agent_id.to_string(),
            "Status": "idle",
            "Provider": "codex",
            "Model": "gpt-5.4",
            "Cwd": "/tmp/work",
            "Archived": false
        }),
        json!({
            "Id": agent_id.to_string(),
            "Status": "idle",
            "Provider": "codex",
            "Model": "gpt-5.4",
            "Cwd": "/tmp/work",
            "Archived": false,
            "PendingPermissions": null
        }),
        json!({
            "Id": agent_id.to_string(),
            "Status": "idle",
            "Provider": "codex",
            "Model": "gpt-5.4",
            "Cwd": "/tmp/work",
            "Archived": false,
            "PendingPermissions": "none"
        }),
        json!({
            "Id": agent_id.to_string(),
            "Status": "idle",
            "Provider": "codex",
            "Model": "gpt-5.4",
            "Cwd": "/tmp/work",
            "PendingPermissions": []
        }),
    ] {
        let runner = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            invalid_payload.to_string(),
        )]);
        let client = PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"));
        assert!(
            client.inspect_expediter_agent(agent_id).await.is_err(),
            "inspect_expediter_agent must reject ambiguous payload {invalid_payload}"
        );
    }

    // 3. Valid Paseo 0.21.6 inspect (omitting Labels) enriches labels from `agent ls`
    // and succeeds when status, archivedAt, and waitingOn=0 all agree.
    let inspect_ok = json!({
        "Id": agent_id.to_string(),
        "Status": "idle",
        "Provider": "codex",
        "Model": "gpt-5.4",
        "Cwd": "/tmp/work",
        "Archived": false,
        "PendingPermissions": []
    });
    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(inspect_ok.to_string()),
        MockCommandRunner::ok_stdout(
            json!([{
                "id": agent_id.to_string(),
                "status": "idle",
                "archivedAt": null,
                "waitingOn": 0,
                "labels": {
                    "order-up.role": "workstream-expediter"
                }
            }])
            .to_string(),
        ),
    ]);
    let client = PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"));
    let insp = client.inspect_expediter_agent(agent_id).await.unwrap();
    assert!(!insp.pending_permissions);
    assert!(!insp.archived);
    assert_eq!(insp.effective_status(), "idle");
    assert_eq!(
        insp.labels
            .get(order_up_adapters::paseo::LABEL_ROLE)
            .map(String::as_str),
        Some("workstream-expediter")
    );

    // 4. waitingOn > 0 marks the agent non-idle (`waiting_on`) so rotation/post defers.
    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(inspect_ok.to_string()),
        MockCommandRunner::ok_stdout(
            json!([{
                "id": agent_id.to_string(),
                "status": "idle",
                "archivedAt": null,
                "waitingOn": 2,
                "labels": {
                    "order-up.role": "workstream-expediter"
                }
            }])
            .to_string(),
        ),
    ]);
    let client = PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"));
    let insp = client.inspect_expediter_agent(agent_id).await.unwrap();
    assert_eq!(insp.effective_status(), "waiting_on");

    // 5. Negative cross-check cases fail closed: mismatched ID, missing ls entry,
    // conflicting status, conflicting archivedAt, or malformed waitingOn.
    let mismatched_id_runner = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
        json!({
            "Id": Uuid::new_v4().to_string(),
            "Status": "idle",
            "Provider": "codex",
            "Model": "gpt-5.4",
            "Cwd": "/tmp/work",
            "Archived": false,
            "PendingPermissions": []
        })
        .to_string(),
    )]);
    assert!(
        PaseoCliClient::new(mismatched_id_runner, PaseoConfig::new("/tmp/home"))
            .inspect_expediter_agent(agent_id)
            .await
            .is_err()
    );

    for bad_ls in [
        json!([]),
        // Missing status / waitingOn / archivedAt / labels (minimal ID-only or ID+labels row)
        json!([{
            "id": agent_id.to_string(),
            "labels": { "order-up.role": "workstream-expediter" }
        }]),
        json!([{
            "id": agent_id.to_string(),
            "status": "idle",
            "archivedAt": null,
            "labels": { "order-up.role": "workstream-expediter" }
        }]),
        json!([{
            "id": agent_id.to_string(),
            "status": "idle",
            "waitingOn": 0,
            "labels": { "order-up.role": "workstream-expediter" }
        }]),
        json!([{
            "id": agent_id.to_string(),
            "status": "idle",
            "archivedAt": null,
            "waitingOn": 0
        }]),
        // Contradictory archived=false + non-null archivedAt
        json!([{
            "id": agent_id.to_string(),
            "status": "idle",
            "archived": false,
            "archivedAt": "2026-12-29T20:00:00Z",
            "waitingOn": 0,
            "labels": { "order-up.role": "workstream-expediter" }
        }]),
        json!([{
            "id": agent_id.to_string(),
            "status": "running",
            "archivedAt": null,
            "waitingOn": 0,
            "labels": { "order-up.role": "workstream-expediter" }
        }]),
        json!([{
            "id": agent_id.to_string(),
            "status": "idle",
            "archivedAt": "2026-12-29T20:00:00Z",
            "waitingOn": 0,
            "labels": { "order-up.role": "workstream-expediter" }
        }]),
        json!([{
            "id": agent_id.to_string(),
            "status": "idle",
            "archivedAt": null,
            "waitingOn": "bad",
            "labels": { "order-up.role": "workstream-expediter" }
        }]),
    ] {
        let runner = MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(inspect_ok.to_string()),
            MockCommandRunner::ok_stdout(bad_ls.to_string()),
        ]);
        let client = PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"));
        assert!(
            client.inspect_expediter_agent(agent_id).await.is_err(),
            "inspect_expediter_agent must reject conflicting/missing ls payload {bad_ls}"
        );
    }

    // 6. Duplicate JSON keys and contradictory field aliases must be rejected on both calls.
    let dup_inspect = format!(
        r#"{{"Id":"{agent_id}","Status":"idle","Provider":"codex","Model":"gpt-5.4","Cwd":"/tmp/work","Archived":false,"PendingPermissions":[{{"id":"p1"}}],"PendingPermissions":[]}}"#
    );
    let runner = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(dup_inspect)]);
    assert!(
        PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"))
            .inspect_expediter_agent(agent_id)
            .await
            .is_err(),
        "duplicate PendingPermissions key in inspect must fail closed"
    );

    let alias_inspect = json!({
        "Id": agent_id.to_string(),
        "Status": "idle",
        "Provider": "codex",
        "Model": "gpt-5.4",
        "Cwd": "/tmp/work",
        "Archived": false,
        "PendingPermissions": [{"id": "p1"}],
        "pendingPermissions": []
    });
    let runner = MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
        alias_inspect.to_string(),
    )]);
    assert!(
        PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"))
            .inspect_expediter_agent(agent_id)
            .await
            .is_err(),
        "conflicting PendingPermissions aliases in inspect must fail closed"
    );

    let dup_ls = format!(
        r#"[{{"id":"{agent_id}","status":"idle","archivedAt":null,"waitingOn":0,"labels":{{"order-up.run":"w1"}},"labels":{{"order-up.role":"workstream-expediter"}}}}]"#
    );
    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(inspect_ok.to_string()),
        MockCommandRunner::ok_stdout(dup_ls),
    ]);
    assert!(
        PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"))
            .inspect_expediter_agent(agent_id)
            .await
            .is_err(),
        "duplicate labels key in agent ls must fail closed"
    );

    // 7. Closed rows in Paseo may omit `waitingOn` while still providing status/archivedAt/labels.
    let closed_inspect = json!({
        "Id": agent_id.to_string(),
        "Status": "closed",
        "Provider": "codex",
        "Model": "gpt-5.4",
        "Cwd": "/tmp/work",
        "Archived": false,
        "PendingPermissions": []
    });
    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(closed_inspect.to_string()),
        MockCommandRunner::ok_stdout(
            json!([{
                "id": agent_id.to_string(),
                "status": "closed",
                "archivedAt": null,
                "labels": {
                    "order-up.role": "workstream-expediter"
                }
            }])
            .to_string(),
        ),
    ]);
    let closed_insp = PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"))
        .inspect_expediter_agent(agent_id)
        .await
        .unwrap();
    assert_eq!(closed_insp.effective_status(), "closed");

    // 8. Explicitly empty inspect `Labels: {}` conflicts with populated `agent ls` labels
    // and must fail closed instead of silently overwriting.
    let empty_labels_inspect = json!({
        "Id": agent_id.to_string(),
        "Status": "idle",
        "Provider": "codex",
        "Model": "gpt-5.4",
        "Cwd": "/tmp/work",
        "Archived": false,
        "PendingPermissions": [],
        "Labels": {}
    });
    let matching_ls = json!([{
        "id": agent_id.to_string(),
        "status": "idle",
        "archivedAt": null,
        "waitingOn": 0,
        "labels": {
            "order-up.role": "workstream-expediter"
        }
    }]);
    let runner = MockCommandRunner::new(vec![
        MockCommandRunner::ok_stdout(empty_labels_inspect.to_string()),
        MockCommandRunner::ok_stdout(matching_ls.to_string()),
    ]);
    assert!(
        PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"))
            .inspect_expediter_agent(agent_id)
            .await
            .is_err(),
        "explicit empty Labels:{{}} in inspect must conflict with populated agent ls labels"
    );

    // 9. Multi-element or empty inspect arrays must fail closed (never discard extra rows).
    for bad_array in [
        json!([]),
        json!([
            inspect_ok,
            {
                "Id": agent_id.to_string(),
                "Status": "running",
                "Provider": "codex",
                "Model": "gpt-5.4",
                "Cwd": "/tmp/work",
                "Archived": false,
                "PendingPermissions": [{"id": "p1"}]
            }
        ]),
    ] {
        let runner = MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(bad_array.to_string()),
            MockCommandRunner::ok_stdout(matching_ls.to_string()),
        ]);
        assert!(
            PaseoCliClient::new(runner, PaseoConfig::new("/tmp/home"))
                .inspect_expediter_agent(agent_id)
                .await
                .is_err(),
            "inspect array with len != 1 must fail closed"
        );
    }

    // 10. Malformed inspection diagnostics must NOT interpolate untrusted label keys,
    // mismatched agent IDs, or conflicting status values into error messages.
    let secret_label_inspect = json!({
        "Id": agent_id.to_string(),
        "Status": "idle",
        "Provider": "codex",
        "Model": "gpt-5.4",
        "Cwd": "/tmp/work",
        "Archived": false,
        "PendingPermissions": [],
        "Labels": {
            "ghp_secret_label_key_999": 123
        }
    });
    let err = PaseoCliClient::new(
        MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            secret_label_inspect.to_string(),
        )]),
        PaseoConfig::new("/tmp/home"),
    )
    .inspect_expediter_agent(agent_id)
    .await
    .unwrap_err();
    assert!(!err.to_string().contains("ghp_secret_label_key_999"));

    let secret_ls_label = json!([{
        "id": agent_id.to_string(),
        "status": "idle",
        "archivedAt": null,
        "waitingOn": 0,
        "labels": {
            "AKIAIOSFODNN7SECRET1": 42
        }
    }]);
    let err = PaseoCliClient::new(
        MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(inspect_ok.to_string()),
            MockCommandRunner::ok_stdout(secret_ls_label.to_string()),
        ]),
        PaseoConfig::new("/tmp/home"),
    )
    .inspect_expediter_agent(agent_id)
    .await
    .unwrap_err();
    assert!(!err.to_string().contains("AKIAIOSFODNN7SECRET1"));

    let secret_id_inspect = json!({
        "Id": "ghp_secret_agent_id_888",
        "Status": "idle",
        "Provider": "codex",
        "Model": "gpt-5.4",
        "Cwd": "/tmp/work",
        "Archived": false,
        "PendingPermissions": []
    });
    let err = PaseoCliClient::new(
        MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            secret_id_inspect.to_string(),
        )]),
        PaseoConfig::new("/tmp/home"),
    )
    .inspect_expediter_agent(agent_id)
    .await
    .unwrap_err();
    assert!(!err.to_string().contains("ghp_secret_agent_id_888"));

    let secret_status_ls = json!([{
        "id": agent_id.to_string(),
        "status": "running-ghp_secret_status_777",
        "archivedAt": null,
        "waitingOn": 0,
        "labels": {
            "order-up.role": "workstream-expediter"
        }
    }]);
    let err = PaseoCliClient::new(
        MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(inspect_ok.to_string()),
            MockCommandRunner::ok_stdout(secret_status_ls.to_string()),
        ]),
        PaseoConfig::new("/tmp/home"),
    )
    .inspect_expediter_agent(agent_id)
    .await
    .unwrap_err();
    assert!(!err.to_string().contains("ghp_secret_status_777"));

    // 11. Duplicate JSON keys in either `inspect` or `agent ls` must map to fixed
    // diagnostics without echoing the untrusted duplicate key name.
    let dup_secret_inspect = format!(
        r#"{{"Id":"{agent_id}","Status":"idle","Provider":"codex","Model":"gpt-5.4","Cwd":"/tmp/work","Archived":false,"PendingPermissions":[],"Labels":{{"ghp_dup_inspect_key_111":"a","ghp_dup_inspect_key_111":"b"}}}}"#
    );
    let err = PaseoCliClient::new(
        MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(dup_secret_inspect)]),
        PaseoConfig::new("/tmp/home"),
    )
    .inspect_expediter_agent(agent_id)
    .await
    .unwrap_err();
    assert!(!err.to_string().contains("ghp_dup_inspect_key_111"));

    let dup_secret_ls = format!(
        r#"[{{"id":"{agent_id}","status":"idle","archivedAt":null,"waitingOn":0,"labels":{{"secret_dup_ls_key_222":"a","secret_dup_ls_key_222":"b"}}}}]"#
    );
    let err = PaseoCliClient::new(
        MockCommandRunner::new(vec![
            MockCommandRunner::ok_stdout(inspect_ok.to_string()),
            MockCommandRunner::ok_stdout(dup_secret_ls),
        ]),
        PaseoConfig::new("/tmp/home"),
    )
    .inspect_expediter_agent(agent_id)
    .await
    .unwrap_err();
    assert!(!err.to_string().contains("secret_dup_ls_key_222"));

    // 12. Strict launch_expediter_thread must reject duplicate agentId keys,
    // multi-object/empty arrays, and malformed UUIDs with fixed diagnostics.
    let launch_req = order_up_adapters::paseo::LaunchExpediterThreadRequest {
        provider: "codex".to_owned(),
        model: "gpt-5.4".to_owned(),
        mode: "auto".to_owned(),
        cwd: std::path::PathBuf::from("/tmp/work"),
        title: "Order Up Expediter".to_owned(),
        prompt: "Initial handoff".to_owned(),
    };
    let id1 = Uuid::new_v4();
    let id2 = Uuid::new_v4();
    for (raw_out, forbidden_secret) in [
        (
            format!(r#"{{"agentId":"{id1}","agentId":"{id2}"}}"#),
            id2.to_string(),
        ),
        (
            json!([{"agentId": id1.to_string()}, {"agentId": id2.to_string()}]).to_string(),
            id1.to_string(),
        ),
        (json!([]).to_string(), "never-present".to_owned()),
        (
            json!({"agentId": "ghp_bad_launch_id_999"}).to_string(),
            "ghp_bad_launch_id_999".to_owned(),
        ),
        (
            json!({"agentId": id1.to_string(), "AgentId": id2.to_string()}).to_string(),
            id2.to_string(),
        ),
        (
            json!({"agentId": format!(" {id1} ")}).to_string(),
            id1.to_string(),
        ),
        (
            json!({"agentId": format!("{id1}\n")}).to_string(),
            id1.to_string(),
        ),
    ] {
        let client = PaseoCliClient::new(
            MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(raw_out)]),
            PaseoConfig::new("/tmp/home"),
        );
        let err = client
            .launch_expediter_thread(&launch_req)
            .await
            .unwrap_err();
        assert!(
            !err.to_string().contains(&forbidden_secret),
            "launch error leaked `{forbidden_secret}`: {err}"
        );
    }
    let ok_client = PaseoCliClient::new(
        MockCommandRunner::new(vec![MockCommandRunner::ok_stdout(
            json!({"agentId": id1.to_string()}).to_string(),
        )]),
        PaseoConfig::new("/tmp/home"),
    );
    assert_eq!(
        ok_client
            .launch_expediter_thread(&launch_req)
            .await
            .unwrap(),
        id1
    );
}
