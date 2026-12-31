//! Shared required-CI check pagination and landing PR review-decision validation
//! tests across both [`GhCliClient`] and [`HttpGitHubClient`].

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::Router;
use serde_json::{json, Value};

use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec};
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::github::{
    detect_successful_rerun, GhCliClient, GitHub, LandingReviewDecision, RequiredCiReport,
    ACTIONS_APP_ID,
};
use order_up_adapters::github_http::{HttpGitHubClient, HttpGitHubConfig};

const REPO: &str = "example/buzz";
const PR_NUM: u64 = 42;

fn sha(ch: char) -> String {
    std::iter::repeat_n(ch, 40).collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedRequest {
    cursor: Option<String>,
}

struct MockGhGraphqlRunner {
    responses: Vec<Vec<u8>>,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
}

#[async_trait]
impl CommandRunner for MockGhGraphqlRunner {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        assert_eq!(spec.program, "gh");
        assert_eq!(spec.args.first().map(String::as_str), Some("api"));
        assert_eq!(spec.args.get(1).map(String::as_str), Some("graphql"));
        let cursor = spec
            .args
            .iter()
            .find_map(|arg| arg.strip_prefix("endCursor=").map(ToOwned::to_owned));
        let idx = {
            let mut log = self.requests.lock().unwrap();
            let idx = log.len();
            log.push(RecordedRequest { cursor });
            idx
        };
        let body = self
            .responses
            .get(idx)
            .cloned()
            .ok_or_else(|| AdapterError::malformed(format!("unexpected gh request #{idx}")))?;
        Ok(CommandOutput {
            status_code: Some(0),
            stdout: body,
            stderr: Vec::new(),
        })
    }

    async fn run_tail(&self, spec: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
        self.run(spec).await
    }
}

async fn spawn_http_graphql_mock(
    responses: Vec<Vec<u8>>,
) -> (HttpGitHubClient, Arc<Mutex<Vec<RecordedRequest>>>) {
    let requests = Arc::new(Mutex::new(Vec::<RecordedRequest>::new()));
    let state = (Arc::new(responses), Arc::clone(&requests));
    let app = Router::new().route(
        "/graphql",
        post({
            let state = state.clone();
            move |body: axum::body::Bytes| {
                let (responses, requests) = state.clone();
                async move {
                    let parsed: Value =
                        serde_json::from_slice(&body).expect("valid outgoing GraphQL JSON");
                    let cursor = parsed
                        .pointer("/variables/endCursor")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned);
                    let idx = {
                        let mut log = requests.lock().unwrap();
                        let idx = log.len();
                        log.push(RecordedRequest { cursor });
                        idx
                    };
                    match responses.get(idx) {
                        Some(raw) => (StatusCode::OK, raw.clone()).into_response(),
                        None => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "unexpected extra request",
                        )
                            .into_response(),
                    }
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = HttpGitHubClient::new(HttpGitHubConfig {
        api_base_url: format!("http://{addr}"),
        graphql_url: None,
        token: Some("test-token".to_owned()),
        read_token_file: None,
        owner_read_token_files: BTreeMap::new(),
        repository_write_token_files: BTreeMap::new(),
        write_token_file: None,
        timeout: Duration::from_secs(10),
        read_only: true,
    })
    .unwrap();
    (client, requests)
}

#[allow(clippy::too_many_arguments)]
fn check_run(
    database_id: u64,
    name: &str,
    is_required: bool,
    app_id: Option<u64>,
    status: &str,
    conclusion: Option<&str>,
    completed_at: Option<&str>,
    workflow_run: Option<(u64, u64)>,
) -> Value {
    let app = app_id.map(|id| json!({ "databaseId": id }));
    let wr = workflow_run.map(|(wf, attempt)| json!({ "databaseId": wf, "runAttempt": attempt }));
    json!({
        "__typename": "CheckRun",
        "databaseId": database_id,
        "name": name,
        "status": status,
        "conclusion": conclusion,
        "completedAt": completed_at,
        "detailsUrl": format!("https://github.com/{REPO}/actions/runs/77/job/{database_id}"),
        "isRequired": is_required,
        "checkSuite": {
            "app": app,
            "workflowRun": wr
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn ci_page(
    repo_slug: &str,
    pr_number: u64,
    state: &str,
    head_ref_oid: &str,
    commit_oid: &str,
    has_next: bool,
    end_cursor: Option<&str>,
    nodes: Vec<Value>,
) -> Value {
    json!({
        "data": {
            "repository": {
                "nameWithOwner": repo_slug,
                "pullRequest": {
                    "number": pr_number,
                    "state": state,
                    "headRefOid": head_ref_oid,
                    "commits": {
                        "nodes": [{
                            "commit": {
                                "oid": commit_oid,
                                "statusCheckRollup": {
                                    "contexts": {
                                        "pageInfo": {
                                            "hasNextPage": has_next,
                                            "endCursor": end_cursor
                                        },
                                        "nodes": nodes
                                    }
                                }
                            }
                        }]
                    }
                }
            }
        }
    })
}

fn to_bytes(v: &Value) -> Vec<u8> {
    serde_json::to_vec(v).unwrap()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrClass {
    Malformed,
    Conflict,
    Refused,
}

fn assert_err_class(case: &str, transport: &str, err: AdapterError, expected: ErrClass) {
    let matched = match expected {
        ErrClass::Malformed => matches!(err, AdapterError::Malformed { .. }),
        ErrClass::Conflict => matches!(err, AdapterError::Conflict { .. }),
        ErrClass::Refused => err.is_refused(),
    };
    assert!(
        matched,
        "{case} ({transport}): expected {expected:?}, got {err:?}"
    );
}

async fn run_required_ci_both(
    repo: &str,
    number: u64,
    head: &str,
    responses: Vec<Vec<u8>>,
) -> (
    AdapterResult<RequiredCiReport>,
    Vec<RecordedRequest>,
    AdapterResult<RequiredCiReport>,
    Vec<RecordedRequest>,
) {
    let cli_requests = Arc::new(Mutex::new(Vec::new()));
    let cli = GhCliClient::new(Arc::new(MockGhGraphqlRunner {
        responses: responses.clone(),
        requests: Arc::clone(&cli_requests),
    }));
    let cli_out = cli.required_ci_checks(repo, number, head).await;
    let cli_log = cli_requests.lock().unwrap().clone();

    let (http, http_requests) = spawn_http_graphql_mock(responses).await;
    let http_out = http.required_ci_checks(repo, number, head).await;
    let http_log = http_requests.lock().unwrap().clone();

    (cli_out, cli_log, http_out, http_log)
}

#[tokio::test]
async fn required_ci_checks_rejects_invalid_inputs_without_requests() {
    let valid_head = sha('a');
    let cases: [(&str, &str, u64, &str, ErrClass); 10] = [
        ("empty repo", "", PR_NUM, &valid_head, ErrClass::Refused),
        (
            "missing slash",
            "example",
            PR_NUM,
            &valid_head,
            ErrClass::Refused,
        ),
        (
            "extra slash",
            "example/buzz/extra",
            PR_NUM,
            &valid_head,
            ErrClass::Refused,
        ),
        (
            "dot segment owner",
            "../buzz",
            PR_NUM,
            &valid_head,
            ErrClass::Refused,
        ),
        (
            "dot segment repo",
            "example/.",
            PR_NUM,
            &valid_head,
            ErrClass::Refused,
        ),
        (
            "whitespace repo",
            "example/bu zz",
            PR_NUM,
            &valid_head,
            ErrClass::Refused,
        ),
        ("zero pr number", REPO, 0, &valid_head, ErrClass::Malformed),
        (
            "overflow pr number",
            REPO,
            i32::MAX as u64 + 1,
            &valid_head,
            ErrClass::Malformed,
        ),
        ("short head", REPO, PR_NUM, "deadbeef", ErrClass::Malformed),
        (
            "non-hex head",
            REPO,
            PR_NUM,
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            ErrClass::Malformed,
        ),
    ];

    for (name, repo, number, head, expected) in cases {
        let (cli_out, cli_log, http_out, http_log) =
            run_required_ci_both(repo, number, head, Vec::new()).await;
        assert_err_class(name, "cli", cli_out.unwrap_err(), expected);
        assert_err_class(name, "http", http_out.unwrap_err(), expected);
        assert!(cli_log.is_empty(), "{name} (cli): expected 0 requests");
        assert!(http_log.is_empty(), "{name} (http): expected 0 requests");
    }
}

#[tokio::test]
async fn required_ci_checks_preserves_optional_third_party_status_context_overlap_and_rerun() {
    let head = sha('a');
    let page1 = ci_page(
        "Example/Buzz",
        PR_NUM,
        "OPEN",
        &head.to_ascii_uppercase(),
        &head,
        true,
        Some("cursor-1"),
        vec![
            check_run(
                500,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T12:00:00+02:00"),
                Some((77, 1)),
            ),
            check_run(
                501,
                "optional-lint",
                false,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
            check_run(
                502,
                "third-party",
                true,
                Some(99999),
                "COMPLETED",
                Some("FAILURE"),
                None,
                None,
            ),
            json!({
                "__typename": "CheckRun",
                "databaseId": 503,
                "name": "deleted-optional-app",
                "status": "COMPLETED",
                "conclusion": "FAILURE",
                "completedAt": null,
                "detailsUrl": null,
                "isRequired": false,
                "checkSuite": { "app": null, "workflowRun": null }
            }),
            json!({ "__typename": "StatusContext" }),
            check_run(
                510,
                "clippy",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:01:00Z"),
                Some((78, 1)),
            ),
        ],
    );
    let page2 = ci_page(
        REPO,
        PR_NUM,
        "OPEN",
        &head,
        &head,
        false,
        None,
        vec![
            // Exact same CheckRun 500 across pages with canonical UTC representation of the
            // same instant must deduplicate cleanly.
            check_run(
                500,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
            check_run(
                504,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:05:00Z"),
                Some((77, 2)),
            ),
            check_run(
                520,
                "in-flight",
                true,
                Some(ACTIONS_APP_ID),
                "IN_PROGRESS",
                None,
                None,
                Some((79, 1)),
            ),
        ],
    );

    let (cli_out, cli_log, http_out, http_log) = run_required_ci_both(
        REPO,
        PR_NUM,
        &head,
        vec![to_bytes(&page1), to_bytes(&page2)],
    )
    .await;
    let cli_report = cli_out.expect("cli report");
    let http_report = http_out.expect("http report");
    assert_eq!(cli_report, http_report);
    assert_eq!(cli_log.len(), 2);
    assert_eq!(http_log.len(), 2);
    assert_eq!(cli_log[0].cursor, None);
    assert_eq!(cli_log[1].cursor.as_deref(), Some("cursor-1"));
    assert_eq!(http_log, cli_log);

    assert_eq!(cli_report.single_job_failures.len(), 1);
    assert_eq!(cli_report.single_job_failures[0].database_id, 510);
    assert_eq!(cli_report.single_job_failures[0].name, "clippy");

    assert!(!cli_report.groups.contains_key("optional-lint"));
    assert!(!cli_report.groups.contains_key("third-party"));
    assert!(!cli_report.groups.contains_key("deleted-optional-app"));

    let ci_jobs = &cli_report.groups["ci"];
    assert_eq!(ci_jobs.len(), 2);
    assert_eq!(ci_jobs[0].database_id, 500);
    assert_eq!(
        ci_jobs[0].completed_at.as_deref(),
        Some("2026-12-09T10:00:00Z")
    );
    assert_eq!(ci_jobs[1].database_id, 504);
    let rerun = detect_successful_rerun(ci_jobs).expect("rerun detected");
    assert_eq!(rerun.database_id, 504);
    assert_eq!(rerun.run_attempt, Some(2));

    let in_flight = &cli_report.groups["in-flight"];
    assert_eq!(in_flight.len(), 1);
    assert_eq!(in_flight[0].status, "IN_PROGRESS");
    assert_eq!(in_flight[0].conclusion, None);
    assert_eq!(in_flight[0].completed_at, None);
}

#[tokio::test]
async fn required_ci_checks_same_second_fractional_reruns_preserve_utc_order_and_ties() {
    let head = sha('a');

    // Direction 1: attempt 1 FAILURE at .000Z (canonicalized to ...00Z), attempt 2 SUCCESS at .100Z
    // (canonicalized to ...00.1Z). UTC instant comparison must pick attempt 2 even though 'Z' > '.'.
    let recovered_page = ci_page(
        REPO,
        PR_NUM,
        "OPEN",
        &head,
        &head,
        false,
        None,
        vec![
            check_run(
                700,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:00:00.000Z"),
                Some((77, 1)),
            ),
            check_run(
                701,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00.100Z"),
                Some((77, 2)),
            ),
        ],
    );
    let (cli_out, _, http_out, _) =
        run_required_ci_both(REPO, PR_NUM, &head, vec![to_bytes(&recovered_page)]).await;
    let cli_report = cli_out.expect("cli recovered");
    let http_report = http_out.expect("http recovered");
    assert_eq!(cli_report, http_report);
    assert_eq!(
        cli_report.groups["ci"][0].completed_at.as_deref(),
        Some("2026-12-09T10:00:00Z")
    );
    assert_eq!(
        cli_report.groups["ci"][1].completed_at.as_deref(),
        Some("2026-12-09T10:00:00.1Z")
    );
    let rerun = detect_successful_rerun(&cli_report.groups["ci"]).expect("later .100Z rerun");
    assert_eq!(rerun.database_id, 701);
    assert_eq!(
        detect_successful_rerun(&http_report.groups["ci"]).map(|r| r.database_id),
        Some(701)
    );

    // Direction 2: attempt 2 SUCCESS at .000Z followed by attempt 3 FAILURE at .100Z.
    // Must NOT falsely claim a successful rerun.
    let later_failure_page = ci_page(
        REPO,
        PR_NUM,
        "OPEN",
        &head,
        &head,
        false,
        None,
        vec![
            check_run(
                710,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00.000Z"),
                Some((77, 2)),
            ),
            check_run(
                711,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:00:00.100Z"),
                Some((77, 3)),
            ),
        ],
    );
    let (cli_out, _, http_out, _) =
        run_required_ci_both(REPO, PR_NUM, &head, vec![to_bytes(&later_failure_page)]).await;
    assert_eq!(
        detect_successful_rerun(&cli_out.unwrap().groups["ci"]),
        None
    );
    assert_eq!(
        detect_successful_rerun(&http_out.unwrap().groups["ci"]),
        None
    );

    // Direction 3: attempt 1 FAILURE at .100Z vs earlier attempt 2 SUCCESS at .000Z.
    let earlier_success_page = ci_page(
        REPO,
        PR_NUM,
        "OPEN",
        &head,
        &head,
        false,
        None,
        vec![
            check_run(
                720,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:00:00.100Z"),
                Some((77, 1)),
            ),
            check_run(
                721,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00.000Z"),
                Some((77, 2)),
            ),
        ],
    );
    let (cli_out, _, http_out, _) =
        run_required_ci_both(REPO, PR_NUM, &head, vec![to_bytes(&earlier_success_page)]).await;
    assert_eq!(
        detect_successful_rerun(&cli_out.unwrap().groups["ci"]),
        None
    );
    assert_eq!(
        detect_successful_rerun(&http_out.unwrap().groups["ci"]),
        None
    );

    // Exact same UTC instant across offset/precision variants must preserve tie refusal (None).
    let tie_page = ci_page(
        REPO,
        PR_NUM,
        "OPEN",
        &head,
        &head,
        false,
        None,
        vec![
            check_run(
                730,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T12:00:00.100+02:00"),
                Some((77, 1)),
            ),
            check_run(
                731,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00.1Z"),
                Some((77, 2)),
            ),
        ],
    );
    let (cli_out, _, http_out, _) =
        run_required_ci_both(REPO, PR_NUM, &head, vec![to_bytes(&tie_page)]).await;
    assert_eq!(
        detect_successful_rerun(&cli_out.unwrap().groups["ci"]),
        None
    );
    assert_eq!(
        detect_successful_rerun(&http_out.unwrap().groups["ci"]),
        None
    );

    // Direct call with uncanonicalized equivalent instants or invalid timestamp also fails closed.
    let raw_tie = vec![
        order_up_adapters::github::CheckRunSummary {
            database_id: 740,
            name: "ci".to_owned(),
            status: "COMPLETED".to_owned(),
            conclusion: Some("FAILURE".to_owned()),
            completed_at: Some("2026-12-09T12:00:00.100+02:00".to_owned()),
            details_url: String::new(),
            workflow_run_id: Some(77),
            run_attempt: Some(1),
        },
        order_up_adapters::github::CheckRunSummary {
            database_id: 741,
            name: "ci".to_owned(),
            status: "COMPLETED".to_owned(),
            conclusion: Some("SUCCESS".to_owned()),
            completed_at: Some("2026-12-09T10:00:00.1Z".to_owned()),
            details_url: String::new(),
            workflow_run_id: Some(77),
            run_attempt: Some(2),
        },
    ];
    assert_eq!(detect_successful_rerun(&raw_tie), None);
    let mut bad_ts = raw_tie;
    bad_ts[0].completed_at = Some("not-a-timestamp".to_owned());
    assert_eq!(detect_successful_rerun(&bad_ts), None);
}

#[tokio::test]
async fn required_ci_checks_accepts_legitimate_page1_null_rollup() {
    let head = sha('a');
    let page1 = json!({
        "data": {
            "repository": {
                "nameWithOwner": "Example/Buzz",
                "pullRequest": {
                    "number": PR_NUM,
                    "state": "OPEN",
                    "headRefOid": head,
                    "commits": {
                        "nodes": [{
                            "commit": {
                                "oid": head,
                                "statusCheckRollup": null
                            }
                        }]
                    }
                }
            }
        }
    });
    let (cli_out, cli_log, http_out, http_log) =
        run_required_ci_both(REPO, PR_NUM, &head, vec![to_bytes(&page1)]).await;
    assert_eq!(cli_out.unwrap(), RequiredCiReport::default());
    assert_eq!(http_out.unwrap(), RequiredCiReport::default());
    assert_eq!(cli_log.len(), 1);
    assert_eq!(http_log.len(), 1);
}

#[tokio::test]
async fn required_ci_checks_rejects_bad_page2_without_requesting_page3() {
    let head = sha('a');
    let other_head = sha('b');
    let valid_page1 = ci_page(
        REPO,
        PR_NUM,
        "OPEN",
        &head,
        &head,
        true,
        Some("c1"),
        vec![
            check_run(
                500,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
            check_run(
                501,
                "optional-check",
                false,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
            check_run(
                502,
                "third-party",
                true,
                Some(99999),
                "COMPLETED",
                Some("FAILURE"),
                Some("2026-12-09T10:00:00Z"),
                None,
            ),
        ],
    );
    let decoy_page3 = ci_page(REPO, PR_NUM, "OPEN", &head, &head, false, None, vec![]);

    let mut missing_repo = ci_page(REPO, PR_NUM, "OPEN", &head, &head, true, Some("c2"), vec![]);
    missing_repo["data"]["repository"]
        .as_object_mut()
        .unwrap()
        .remove("nameWithOwner");

    let mut missing_has_next =
        ci_page(REPO, PR_NUM, "OPEN", &head, &head, true, Some("c2"), vec![]);
    missing_has_next["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
        ["statusCheckRollup"]["contexts"]["pageInfo"]
        .as_object_mut()
        .unwrap()
        .remove("hasNextPage");

    let mut non_bool_has_next =
        ci_page(REPO, PR_NUM, "OPEN", &head, &head, true, Some("c2"), vec![]);
    non_bool_has_next["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
        ["statusCheckRollup"]["contexts"]["pageInfo"]["hasNextPage"] = json!("true");

    let mut bad_done_cursor = ci_page(REPO, PR_NUM, "OPEN", &head, &head, false, None, vec![]);
    bad_done_cursor["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
        ["statusCheckRollup"]["contexts"]["pageInfo"]["endCursor"] = json!(123);

    let mut null_rollup_page2 =
        ci_page(REPO, PR_NUM, "OPEN", &head, &head, true, Some("c2"), vec![]);
    null_rollup_page2["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
        ["statusCheckRollup"] = Value::Null;

    let mut missing_rollup_page2 =
        ci_page(REPO, PR_NUM, "OPEN", &head, &head, true, Some("c2"), vec![]);
    missing_rollup_page2["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
        .as_object_mut()
        .unwrap()
        .remove("statusCheckRollup");

    let mut partial_errors_page2 =
        ci_page(REPO, PR_NUM, "OPEN", &head, &head, true, Some("c2"), vec![]);
    partial_errors_page2["errors"] = json!([{ "message": "partial timeout" }]);

    let dup_key_page2 = format!(
        r#"{{"data":{{"repository":{{"nameWithOwner":"{REPO}","pullRequest":{{"number":{PR_NUM},"state":"OPEN","headRefOid":"{head}","commits":{{"nodes":[{{"commit":{{"oid":"{head}","statusCheckRollup":{{"contexts":{{"pageInfo":{{"hasNextPage":true,"endCursor":"c2"}},"nodes":[{{"__typename":"CheckRun","databaseId":600,"name":"ci","status":"COMPLETED","conclusion":"FAILURE","conclusion":"SUCCESS","completedAt":"2026-12-09T10:02:00Z","detailsUrl":"https://github.com/{REPO}/actions/runs/77/job/600","isRequired":true,"checkSuite":{{"app":{{"databaseId":15368}},"workflowRun":{{"databaseId":77,"runAttempt":1}}}}}}]}}}}}}}}]}}}}}}}}}}"#
    );

    let cases: Vec<(&str, Vec<u8>, ErrClass)> = vec![
        (
            "wrong repository",
            to_bytes(&ci_page(
                "other/buzz",
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2"),
                vec![],
            )),
            ErrClass::Malformed,
        ),
        (
            "missing repository nameWithOwner",
            to_bytes(&missing_repo),
            ErrClass::Malformed,
        ),
        (
            "wrong PR number",
            to_bytes(&ci_page(
                REPO,
                PR_NUM + 1,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2"),
                vec![],
            )),
            ErrClass::Malformed,
        ),
        (
            "wrong headRefOid",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &other_head,
                &head,
                true,
                Some("c2"),
                vec![],
            )),
            ErrClass::Conflict,
        ),
        (
            "invalid headRefOid",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                "not-a-sha",
                &head,
                true,
                Some("c2"),
                vec![],
            )),
            ErrClass::Malformed,
        ),
        (
            "wrong commit oid",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &other_head,
                true,
                Some("c2"),
                vec![],
            )),
            ErrClass::Conflict,
        ),
        (
            "closed state mid-pagination",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "CLOSED",
                &head,
                &head,
                true,
                Some("c2"),
                vec![],
            )),
            ErrClass::Conflict,
        ),
        (
            "merged state mid-pagination",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "MERGED",
                &head,
                &head,
                true,
                Some("c2"),
                vec![],
            )),
            ErrClass::Conflict,
        ),
        (
            "unknown PR state",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "DRAFT",
                &head,
                &head,
                true,
                Some("c2"),
                vec![],
            )),
            ErrClass::Malformed,
        ),
        (
            "null rollup on page 2",
            to_bytes(&null_rollup_page2),
            ErrClass::Conflict,
        ),
        (
            "missing rollup on page 2",
            to_bytes(&missing_rollup_page2),
            ErrClass::Malformed,
        ),
        (
            "missing hasNextPage",
            to_bytes(&missing_has_next),
            ErrClass::Malformed,
        ),
        (
            "non-bool hasNextPage",
            to_bytes(&non_bool_has_next),
            ErrClass::Malformed,
        ),
        (
            "hasNextPage true with null cursor",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                None,
                vec![],
            )),
            ErrClass::Malformed,
        ),
        (
            "hasNextPage true with blank cursor",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("   "),
                vec![],
            )),
            ErrClass::Malformed,
        ),
        (
            "hasNextPage true with control cursor",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2\n"),
                vec![],
            )),
            ErrClass::Malformed,
        ),
        (
            "hasNextPage false with non-string cursor",
            to_bytes(&bad_done_cursor),
            ErrClass::Malformed,
        ),
        (
            "repeated cursor c1 -> c1",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c1"),
                vec![],
            )),
            ErrClass::Malformed,
        ),
        (
            "conflicting duplicate required Actions check ID conclusion",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2"),
                vec![check_run(
                    500,
                    "ci",
                    true,
                    Some(ACTIONS_APP_ID),
                    "COMPLETED",
                    Some("SUCCESS"),
                    Some("2026-12-09T10:00:00Z"),
                    Some((77, 1)),
                )],
            )),
            ErrClass::Malformed,
        ),
        (
            "conflicting duplicate required check ID flipped to optional",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2"),
                vec![check_run(
                    500,
                    "ci",
                    false,
                    Some(ACTIONS_APP_ID),
                    "COMPLETED",
                    Some("FAILURE"),
                    Some("2026-12-09T10:00:00Z"),
                    Some((77, 1)),
                )],
            )),
            ErrClass::Malformed,
        ),
        (
            "conflicting duplicate optional check ID evidence",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2"),
                vec![check_run(
                    501,
                    "optional-check",
                    false,
                    Some(ACTIONS_APP_ID),
                    "COMPLETED",
                    Some("SUCCESS"),
                    Some("2026-12-09T10:00:00Z"),
                    Some((77, 1)),
                )],
            )),
            ErrClass::Malformed,
        ),
        (
            "conflicting duplicate third-party check ID evidence",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2"),
                vec![check_run(
                    502,
                    "third-party",
                    true,
                    Some(99999),
                    "COMPLETED",
                    Some("SUCCESS"),
                    Some("2026-12-09T10:00:00Z"),
                    None,
                )],
            )),
            ErrClass::Malformed,
        ),
        (
            "conflicting duplicate required Actions check ID workflowRun attempt",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2"),
                vec![check_run(
                    500,
                    "ci",
                    true,
                    Some(ACTIONS_APP_ID),
                    "COMPLETED",
                    Some("FAILURE"),
                    Some("2026-12-09T10:00:00Z"),
                    Some((77, 2)),
                )],
            )),
            ErrClass::Malformed,
        ),
        (
            "conflicting duplicate required Actions check ID completedAt 1ns apart",
            to_bytes(&ci_page(
                REPO,
                PR_NUM,
                "OPEN",
                &head,
                &head,
                true,
                Some("c2"),
                vec![check_run(
                    500,
                    "ci",
                    true,
                    Some(ACTIONS_APP_ID),
                    "COMPLETED",
                    Some("FAILURE"),
                    Some("2026-12-09T10:00:00.000000001Z"),
                    Some((77, 1)),
                )],
            )),
            ErrClass::Malformed,
        ),
        (
            "duplicate JSON keys on page 2",
            dup_key_page2.into_bytes(),
            ErrClass::Malformed,
        ),
        (
            "partial GraphQL errors on page 2",
            to_bytes(&partial_errors_page2),
            ErrClass::Refused,
        ),
    ];

    for (case, page2_bytes, expected) in cases {
        let (cli_out, cli_log, http_out, http_log) = run_required_ci_both(
            REPO,
            PR_NUM,
            &head,
            vec![to_bytes(&valid_page1), page2_bytes, to_bytes(&decoy_page3)],
        )
        .await;
        assert_err_class(case, "cli", cli_out.unwrap_err(), expected);
        assert_err_class(case, "http", http_out.unwrap_err(), expected);
        assert_eq!(
            cli_log.len(),
            2,
            "{case} (cli): must stop at page 2 without requesting page 3"
        );
        assert_eq!(
            http_log.len(),
            2,
            "{case} (http): must stop at page 2 without requesting page 3"
        );
    }
}

#[tokio::test]
async fn required_ci_checks_rejects_multi_page_cursor_cycle_and_enforces_page_cap() {
    let head = sha('a');

    // 2-step cycle: None -> c1 -> c2 -> c1 must fail at page 3 (never fetch page 4).
    let cycle_pages = vec![
        to_bytes(&ci_page(
            REPO,
            PR_NUM,
            "OPEN",
            &head,
            &head,
            true,
            Some("c1"),
            vec![],
        )),
        to_bytes(&ci_page(
            REPO,
            PR_NUM,
            "OPEN",
            &head,
            &head,
            true,
            Some("c2"),
            vec![],
        )),
        to_bytes(&ci_page(
            REPO,
            PR_NUM,
            "OPEN",
            &head,
            &head,
            true,
            Some("c1"),
            vec![],
        )),
        to_bytes(&ci_page(
            REPO,
            PR_NUM,
            "OPEN",
            &head,
            &head,
            false,
            None,
            vec![],
        )),
    ];
    let (cli_out, cli_log, http_out, http_log) =
        run_required_ci_both(REPO, PR_NUM, &head, cycle_pages).await;
    assert_err_class(
        "cursor cycle",
        "cli",
        cli_out.unwrap_err(),
        ErrClass::Malformed,
    );
    assert_err_class(
        "cursor cycle",
        "http",
        http_out.unwrap_err(),
        ErrClass::Malformed,
    );
    assert_eq!(cli_log.len(), 3);
    assert_eq!(http_log.len(), 3);

    // Page-cap exhaustion: 20 pages all claiming hasNextPage=true fails at page 20 (never 21).
    let mut overflow_pages = Vec::new();
    for i in 1..=21 {
        let cursor = format!("c{i}");
        overflow_pages.push(to_bytes(&ci_page(
            REPO,
            PR_NUM,
            "OPEN",
            &head,
            &head,
            true,
            Some(&cursor),
            vec![],
        )));
    }
    let (cli_out, cli_log, http_out, http_log) =
        run_required_ci_both(REPO, PR_NUM, &head, overflow_pages).await;
    assert_err_class("page cap", "cli", cli_out.unwrap_err(), ErrClass::Malformed);
    assert_err_class(
        "page cap",
        "http",
        http_out.unwrap_err(),
        ErrClass::Malformed,
    );
    assert_eq!(cli_log.len(), 20);
    assert_eq!(http_log.len(), 20);

    // Valid exact-20-page boundary control succeeds cleanly.
    let mut exact_20_pages = Vec::new();
    for i in 1..=20u64 {
        let has_next = i < 20;
        let cursor = has_next.then(|| format!("c{i}"));
        exact_20_pages.push(to_bytes(&ci_page(
            REPO,
            PR_NUM,
            "OPEN",
            &head,
            &head,
            has_next,
            cursor.as_deref(),
            vec![check_run(
                1000 + i,
                &format!("job-{i}"),
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            )],
        )));
    }
    let (cli_out, cli_log, http_out, http_log) =
        run_required_ci_both(REPO, PR_NUM, &head, exact_20_pages).await;
    let cli_report = cli_out.expect("20-page boundary cli");
    let http_report = http_out.expect("20-page boundary http");
    assert_eq!(cli_report, http_report);
    assert_eq!(cli_report.groups.len(), 20);
    assert_eq!(cli_log.len(), 20);
    assert_eq!(http_log.len(), 20);
}

#[tokio::test]
async fn required_ci_checks_rejects_malformed_page1_nodes_before_requesting_page2() {
    let head = sha('a');
    let decoy_page2 = ci_page(REPO, PR_NUM, "OPEN", &head, &head, false, None, vec![]);

    let bad_nodes: Vec<(&str, Value)> = vec![
        ("null node", Value::Null),
        ("empty object missing __typename", json!({})),
        (
            "unknown __typename",
            json!({ "__typename": "UnknownContext" }),
        ),
        (
            "zero databaseId",
            check_run(
                0,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
        ),
        (
            "blank name",
            check_run(
                10,
                "   ",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
        ),
        (
            "required check missing app",
            check_run(
                11,
                "ci",
                true,
                None,
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
        ),
        (
            "completed missing conclusion",
            check_run(
                12,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                None,
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
        ),
        (
            "completed required Actions missing completedAt",
            check_run(
                13,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                None,
                Some((77, 1)),
            ),
        ),
        (
            "completed invalid leap-second completedAt",
            check_run(
                14,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2016-12-31T23:59:60Z"),
                Some((77, 1)),
            ),
        ),
        (
            "in-progress with non-null conclusion",
            check_run(
                15,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "IN_PROGRESS",
                Some("FAILURE"),
                None,
                Some((77, 1)),
            ),
        ),
        (
            "in-progress with non-null completedAt",
            check_run(
                16,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "IN_PROGRESS",
                None,
                Some("2026-12-09T10:00:00Z"),
                Some((77, 1)),
            ),
        ),
        (
            "zero runAttempt",
            check_run(
                17,
                "ci",
                true,
                Some(ACTIONS_APP_ID),
                "COMPLETED",
                Some("SUCCESS"),
                Some("2026-12-09T10:00:00Z"),
                Some((77, 0)),
            ),
        ),
    ];

    for (case, bad_node) in bad_nodes {
        let page1 = ci_page(
            REPO,
            PR_NUM,
            "OPEN",
            &head,
            &head,
            true,
            Some("c1"),
            vec![bad_node],
        );
        let (cli_out, cli_log, http_out, http_log) = run_required_ci_both(
            REPO,
            PR_NUM,
            &head,
            vec![to_bytes(&page1), to_bytes(&decoy_page2)],
        )
        .await;
        assert_err_class(case, "cli", cli_out.unwrap_err(), ErrClass::Malformed);
        assert_err_class(case, "http", http_out.unwrap_err(), ErrClass::Malformed);
        assert_eq!(
            cli_log.len(),
            1,
            "{case} (cli): must stop at page 1 before requesting page 2"
        );
        assert_eq!(
            http_log.len(),
            1,
            "{case} (http): must stop at page 1 before requesting page 2"
        );
    }

    // Invalid UTF-8 bytes on page 1 also stop before page 2 on both transports.
    let (cli_out, cli_log, http_out, http_log) = run_required_ci_both(
        REPO,
        PR_NUM,
        &head,
        vec![vec![0xff, 0xfe, 0xfd], to_bytes(&decoy_page2)],
    )
    .await;
    assert_err_class(
        "invalid utf8",
        "cli",
        cli_out.unwrap_err(),
        ErrClass::Malformed,
    );
    assert_err_class(
        "invalid utf8",
        "http",
        http_out.unwrap_err(),
        ErrClass::Malformed,
    );
    assert_eq!(cli_log.len(), 1);
    assert_eq!(http_log.len(), 1);
}

fn landing_pr_payload(
    repo: &str,
    number: u64,
    head: &str,
    review_decision: Option<Value>,
) -> Value {
    let mut pr = json!({
        "url": format!("https://github.com/{repo}/pull/{number}"),
        "number": number,
        "state": "OPEN",
        "isDraft": false,
        "isCrossRepository": false,
        "headRefName": "order-up/task-1",
        "baseRefName": "main",
        "headRefOid": head,
        "mergeable": "MERGEABLE",
        "mergeStateStatus": "CLEAN",
        "commits": { "nodes": [] }
    });
    if let Some(rd) = review_decision {
        pr.as_object_mut()
            .unwrap()
            .insert("reviewDecision".to_owned(), rd);
    }
    json!({ "data": { "repository": { "pullRequest": pr } } })
}

async fn run_inspect_landing_both(
    repo: &str,
    number: u64,
    raw_body: Vec<u8>,
) -> (
    AdapterResult<order_up_adapters::github::LandingPrInfo>,
    Vec<RecordedRequest>,
    AdapterResult<order_up_adapters::github::LandingPrInfo>,
    Vec<RecordedRequest>,
) {
    let cli_requests = Arc::new(Mutex::new(Vec::new()));
    let cli = GhCliClient::new(Arc::new(MockGhGraphqlRunner {
        responses: vec![raw_body.clone()],
        requests: Arc::clone(&cli_requests),
    }));
    let cli_out = cli.inspect_pr_for_landing(repo, number).await;
    let cli_log = cli_requests.lock().unwrap().clone();

    let (http, http_requests) = spawn_http_graphql_mock(vec![raw_body]).await;
    let http_out = http.inspect_pr_for_landing(repo, number).await;
    let http_log = http_requests.lock().unwrap().clone();

    (cli_out, cli_log, http_out, http_log)
}

#[tokio::test]
async fn inspect_pr_for_landing_distinguishes_null_policy_from_invalid_review_decision() {
    let head = sha('a');
    let cases: Vec<(&str, Option<Value>, LandingReviewDecision, bool, bool)> = vec![
        (
            "explicit null",
            Some(Value::Null),
            LandingReviewDecision::NoneRequired,
            false,
            true,
        ),
        (
            "APPROVED",
            Some(json!("APPROVED")),
            LandingReviewDecision::Approved,
            true,
            true,
        ),
        (
            "CHANGES_REQUESTED",
            Some(json!("CHANGES_REQUESTED")),
            LandingReviewDecision::ChangesRequested,
            false,
            false,
        ),
        (
            "REVIEW_REQUIRED",
            Some(json!("REVIEW_REQUIRED")),
            LandingReviewDecision::ReviewRequired,
            false,
            false,
        ),
        (
            "missing reviewDecision key",
            None,
            LandingReviewDecision::Invalid,
            false,
            false,
        ),
        (
            "empty string",
            Some(json!("")),
            LandingReviewDecision::Invalid,
            false,
            false,
        ),
        (
            "integer",
            Some(json!(123)),
            LandingReviewDecision::Invalid,
            false,
            false,
        ),
        (
            "boolean",
            Some(json!(true)),
            LandingReviewDecision::Invalid,
            false,
            false,
        ),
        (
            "object",
            Some(json!({})),
            LandingReviewDecision::Invalid,
            false,
            false,
        ),
        (
            "unknown enum",
            Some(json!("UNKNOWN")),
            LandingReviewDecision::Invalid,
            false,
            false,
        ),
        (
            "lowercase approved",
            Some(json!("approved")),
            LandingReviewDecision::Invalid,
            false,
            false,
        ),
        (
            "padded APPROVED",
            Some(json!(" APPROVED ")),
            LandingReviewDecision::Invalid,
            false,
            false,
        ),
    ];

    for (case, raw_rd, expected_rd, expected_approved, expected_ff) in cases {
        let payload = landing_pr_payload(REPO, PR_NUM, &head, raw_rd);
        let (cli_out, cli_log, http_out, http_log) =
            run_inspect_landing_both(REPO, PR_NUM, to_bytes(&payload)).await;
        let cli_info = cli_out.unwrap_or_else(|e| panic!("{case} (cli): {e}"));
        let http_info = http_out.unwrap_or_else(|e| panic!("{case} (http): {e}"));
        assert_eq!(cli_info, http_info, "{case}: cli/http parity");
        assert_eq!(cli_info.review_decision, expected_rd, "{case}");
        assert_eq!(
            cli_info.review_decision.is_approved(),
            expected_approved,
            "{case}"
        );
        assert_eq!(
            cli_info.review_decision.permits_fast_forward(),
            expected_ff,
            "{case}"
        );
        assert_eq!(cli_log.len(), 1);
        assert_eq!(http_log.len(), 1);
    }
}

#[tokio::test]
async fn inspect_pr_for_landing_rejects_duplicate_keys_partial_errors_and_wrong_identity() {
    let head = sha('a');

    // Duplicate reviewDecision keys collapse in lenient parsers; strict GraphQL decoding must reject.
    let dup_keys = format!(
        r#"{{"data":{{"repository":{{"pullRequest":{{"url":"https://github.com/{REPO}/pull/{PR_NUM}","number":{PR_NUM},"state":"OPEN","isDraft":false,"isCrossRepository":false,"headRefName":"order-up/task-1","baseRefName":"main","headRefOid":"{head}","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","reviewDecision":"CHANGES_REQUESTED","reviewDecision":"APPROVED","commits":{{"nodes":[]}}}}}}}}}}"#
    );
    let mut partial_errors = landing_pr_payload(REPO, PR_NUM, &head, Some(Value::Null));
    partial_errors["errors"] = json!([{ "message": "reviewDecision field failed" }]);

    let mut wrong_number = landing_pr_payload(REPO, PR_NUM, &head, Some(json!("APPROVED")));
    wrong_number["data"]["repository"]["pullRequest"]["number"] = json!(PR_NUM + 1);

    let wrong_url_repo = landing_pr_payload("other/buzz", PR_NUM, &head, Some(json!("APPROVED")));

    let cases: Vec<(&str, Vec<u8>, ErrClass)> = vec![
        ("duplicate keys", dup_keys.into_bytes(), ErrClass::Malformed),
        (
            "partial GraphQL errors",
            to_bytes(&partial_errors),
            ErrClass::Refused,
        ),
        (
            "wrong PR number",
            to_bytes(&wrong_number),
            ErrClass::Malformed,
        ),
        (
            "wrong PR URL repo",
            to_bytes(&wrong_url_repo),
            ErrClass::Malformed,
        ),
    ];

    for (case, raw, expected) in cases {
        let (cli_out, cli_log, http_out, http_log) =
            run_inspect_landing_both(REPO, PR_NUM, raw).await;
        assert_err_class(case, "cli", cli_out.unwrap_err(), expected);
        assert_err_class(case, "http", http_out.unwrap_err(), expected);
        assert_eq!(cli_log.len(), 1);
        assert_eq!(http_log.len(), 1);
    }

    // Invalid repository or PR number rejected before hitting transport.
    for (case, repo, num, expected) in [
        ("invalid repo", "../buzz", PR_NUM, ErrClass::Refused),
        ("zero pr", REPO, 0, ErrClass::Malformed),
    ] {
        let (cli_out, cli_log, http_out, http_log) =
            run_inspect_landing_both(repo, num, Vec::new()).await;
        assert_err_class(case, "cli", cli_out.unwrap_err(), expected);
        assert_err_class(case, "http", http_out.unwrap_err(), expected);
        assert!(cli_log.is_empty());
        assert!(http_log.is_empty());
    }
}

#[tokio::test]
async fn inspect_pr_for_landing_requires_affirmative_boolean_is_draft_across_both_transports() {
    let head = sha('b');

    // Missing, null, or mistyped `isDraft` must fail closed as Malformed on BOTH CLI and HTTP
    // transports rather than silently defaulting to `is_draft = false`.
    let mut missing = landing_pr_payload(REPO, PR_NUM, &head, Some(Value::Null));
    missing["data"]["repository"]["pullRequest"]
        .as_object_mut()
        .unwrap()
        .remove("isDraft");

    let mut null_draft = landing_pr_payload(REPO, PR_NUM, &head, Some(Value::Null));
    null_draft["data"]["repository"]["pullRequest"]["isDraft"] = Value::Null;

    let mut string_false = landing_pr_payload(REPO, PR_NUM, &head, Some(Value::Null));
    string_false["data"]["repository"]["pullRequest"]["isDraft"] = json!("false");

    let mut int_zero = landing_pr_payload(REPO, PR_NUM, &head, Some(Value::Null));
    int_zero["data"]["repository"]["pullRequest"]["isDraft"] = json!(0);

    let dup_is_draft = format!(
        r#"{{"data":{{"repository":{{"pullRequest":{{"url":"https://github.com/{REPO}/pull/{PR_NUM}","number":{PR_NUM},"state":"OPEN","isDraft":true,"isDraft":false,"isCrossRepository":false,"headRefName":"order-up/task-1","baseRefName":"main","headRefOid":"{head}","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","reviewDecision":null,"commits":{{"nodes":[]}}}}}}}}}}"#
    );

    for (case, raw) in [
        ("missing isDraft", to_bytes(&missing)),
        ("null isDraft", to_bytes(&null_draft)),
        ("string isDraft", to_bytes(&string_false)),
        ("integer isDraft", to_bytes(&int_zero)),
        ("duplicate isDraft", dup_is_draft.into_bytes()),
    ] {
        let (cli_out, cli_log, http_out, http_log) =
            run_inspect_landing_both(REPO, PR_NUM, raw).await;
        assert_err_class(case, "cli", cli_out.unwrap_err(), ErrClass::Malformed);
        assert_err_class(case, "http", http_out.unwrap_err(), ErrClass::Malformed);
        assert_eq!(cli_log.len(), 1);
        assert_eq!(http_log.len(), 1);
    }

    // Positive controls: explicit boolean `false` and `true` succeed identically on both transports.
    for expected in [false, true] {
        let mut payload = landing_pr_payload(REPO, PR_NUM, &head, Some(Value::Null));
        payload["data"]["repository"]["pullRequest"]["isDraft"] = json!(expected);
        let (cli_out, cli_log, http_out, http_log) =
            run_inspect_landing_both(REPO, PR_NUM, to_bytes(&payload)).await;
        let cli_info = cli_out.unwrap_or_else(|e| panic!("isDraft={expected} (cli): {e}"));
        let http_info = http_out.unwrap_or_else(|e| panic!("isDraft={expected} (http): {e}"));
        assert_eq!(cli_info, http_info);
        assert_eq!(cli_info.is_draft, expected);
        assert_eq!(cli_log.len(), 1);
        assert_eq!(http_log.len(), 1);
    }
}
