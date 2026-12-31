//! Shared owner-review fixture corpus and transport-integrity checks for both
//! [`GhCliClient`] and [`HttpGitHubClient`].

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::Request;
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use serde_json::json;

use order_up_adapters::command::{CommandOutput, CommandRunner, CommandSpec};
use order_up_adapters::error::{AdapterError, AdapterResult};
use order_up_adapters::github::{
    GhCliClient, GitHub, OwnerInlineComment, OwnerReview, OwnerReviewSummary,
};
use order_up_adapters::github_http::{HttpGitHubClient, HttpGitHubConfig};

const REPO: &str = "example/buzz";
const PR_NUM: u64 = 42;
const OWNER: &str = "operator";

fn sha(ch: char) -> String {
    std::iter::repeat_n(ch, 40).collect()
}

#[derive(Clone)]
struct RawPage {
    /// Expected relative path+query (without leading `/`), e.g.
    /// `"repos/example/buzz/pulls/42/reviews?per_page=100"` or
    /// `"repositories/98765/pulls/42/reviews?per_page=100&page=2"`.
    path_and_query: String,
    /// Raw `Link` header values; `{BASE}` is substituted with each transport's API origin.
    link_headers: Vec<Vec<u8>>,
    /// Raw response body bytes.
    body: Vec<u8>,
}

impl RawPage {
    fn json(path_and_query: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            path_and_query: path_and_query.into(),
            link_headers: Vec::new(),
            body: body.into().into_bytes(),
        }
    }

    fn with_links(mut self, links: Vec<&str>) -> Self {
        self.link_headers = links.into_iter().map(|s| s.as_bytes().to_vec()).collect();
        self
    }

    fn with_raw_links(mut self, links: Vec<Vec<u8>>) -> Self {
        self.link_headers = links;
        self
    }
}

#[derive(Clone)]
enum ExpectedOutcome {
    Ok(OwnerReviewSummary),
    Malformed,
    Refused,
}

struct SharedFixture {
    name: &'static str,
    head: String,
    owner: &'static str,
    pages: Vec<RawPage>,
    expected: ExpectedOutcome,
    expect_comments_fetched: bool,
}

fn substitute_base(raw: &[u8], base: &str) -> Vec<u8> {
    let (scheme, authority) = base.split_once("://").expect("base URL with scheme");
    let replacements: [(&[u8], &[u8]); 3] = [
        (b"{BASE}", base.as_bytes()),
        (b"{SCHEME}", scheme.as_bytes()),
        (b"{AUTHORITY}", authority.as_bytes()),
    ];
    let mut out = Vec::with_capacity(raw.len() + base.len());
    let mut i = 0usize;
    'outer: while i < raw.len() {
        for (needle, value) in replacements {
            if raw[i..].starts_with(needle) {
                out.extend_from_slice(value);
                i += needle.len();
                continue 'outer;
            }
        }
        out.push(raw[i]);
        i += 1;
    }
    out
}

fn find_page(pages: &[RawPage], target: &str) -> Option<RawPage> {
    pages.iter().find(|p| p.path_and_query == target).cloned()
}

struct MockGhRunner {
    pages: Vec<RawPage>,
    requests: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl CommandRunner for MockGhRunner {
    async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
        assert_eq!(spec.program, "gh");
        assert_eq!(
            spec.args.len(),
            6,
            "expected `gh api --include --hostname github.com -- <url>`"
        );
        assert_eq!(spec.args[0], "api");
        assert_eq!(spec.args[1], "--include");
        assert_eq!(spec.args[2], "--hostname");
        assert_eq!(spec.args[3], "github.com");
        assert_eq!(spec.args[4], "--");
        let full_url = &spec.args[5];
        let endpoint = full_url
            .strip_prefix("https://api.github.com/")
            .unwrap_or_else(|| {
                panic!("CLI request must preserve api.github.com origin: {full_url}")
            })
            .to_owned();
        self.requests.lock().unwrap().push(endpoint.clone());

        let page = find_page(&self.pages, &endpoint)
            .unwrap_or_else(|| panic!("unexpected gh api endpoint: {endpoint}"));
        let mut stdout = Vec::new();
        stdout.extend_from_slice(b"HTTP/2.0 200 OK\n");
        stdout.extend_from_slice(b"Content-Type: application/json\r\n");
        for link in &page.link_headers {
            stdout.extend_from_slice(b"Link: ");
            stdout.extend_from_slice(&substitute_base(link, "https://api.github.com"));
            stdout.extend_from_slice(b"\r\n");
        }
        stdout.extend_from_slice(b"\r\n");
        stdout.extend_from_slice(&page.body);

        Ok(CommandOutput {
            status_code: Some(0),
            stdout,
            stderr: Vec::new(),
        })
    }

    async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
        panic!("unexpected run_tail")
    }
}

async fn spawn_http_fixture_server(
    pages: Vec<RawPage>,
) -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
    let requests: Arc<Mutex<Vec<String>>> = Arc::default();
    let req_log = Arc::clone(&requests);
    let base_holder: Arc<Mutex<String>> = Arc::default();
    let base_for_handler = Arc::clone(&base_holder);

    let app = Router::new().fallback(move |req: Request| {
        let pages = pages.clone();
        let req_log = Arc::clone(&req_log);
        let base_for_handler = Arc::clone(&base_for_handler);
        async move {
            let path = req.uri().path().trim_start_matches('/');
            let path_and_query = match req.uri().query() {
                Some(q) if !q.is_empty() => format!("{path}?{q}"),
                _ => path.to_owned(),
            };
            req_log.lock().unwrap().push(path_and_query.clone());
            let Some(page) = find_page(&pages, &path_and_query) else {
                return (
                    StatusCode::NOT_FOUND,
                    format!("unexpected path: {path_and_query}"),
                )
                    .into_response();
            };
            let base = base_for_handler.lock().unwrap().clone();
            let mut resp = Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json");
            for link in &page.link_headers {
                let bytes = substitute_base(link, &base);
                let val = HeaderValue::from_bytes(&bytes).expect("valid HTTP header bytes");
                resp = resp.header(HeaderName::from_static("link"), val);
            }
            resp.body(axum::body::Body::from(page.body))
                .expect("valid response")
        }
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    *base_holder.lock().unwrap() = base.clone();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve fixture");
    });
    (base, requests, handle)
}

fn assert_outcome(
    name: &str,
    transport: &str,
    got: AdapterResult<OwnerReviewSummary>,
    expected: &ExpectedOutcome,
) {
    match (got, expected) {
        (Ok(actual), ExpectedOutcome::Ok(want)) => {
            assert_eq!(&actual, want, "[{name} / {transport}] summary mismatch");
        }
        (Err(AdapterError::Malformed { .. }), ExpectedOutcome::Malformed) => {}
        (Err(err), ExpectedOutcome::Refused) if err.is_refused() => {}
        (other, _) => {
            panic!("[{name} / {transport}] unexpected outcome: {other:?}");
        }
    }
}

fn reviews_p1() -> String {
    format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100")
}

fn comments_p1() -> String {
    format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100")
}

fn shared_corpus() -> Vec<SharedFixture> {
    let head = sha('a');
    let other = sha('b');
    let rev_p1 = reviews_p1();
    let rev_p2 = format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2");
    let repo_id_rev_p2 = format!("repositories/98765/pulls/{PR_NUM}/reviews?per_page=100&page=2");
    let com_p1 = comments_p1();
    let com_p2 = format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100&page=2");

    vec![
        // 1. Absent vs malformed distinctions
        SharedFixture {
            name: "empty_absent_reviews",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]")],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary::default()),
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "only_non_owner_including_bots_and_dismissed_and_pending",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([
                    { "id": 1, "user": { "login": "alice" }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "non-owner" },
                    { "id": 2, "user": { "login": "coderabbitai[bot]" }, "commit_id": head, "submitted_at": "2026-12-30T10:01:00Z", "state": "COMMENTED", "body": "bot" },
                    { "id": 3, "user": { "login": "github-actions[bot]" }, "commit_id": other, "submitted_at": "2026-12-30T10:02:00Z", "state": "APPROVED", "body": "" },
                    { "id": 4, "user": { "login": OWNER }, "commit_id": other, "submitted_at": "2026-12-30T10:03:00Z", "state": "CHANGES_REQUESTED", "body": "old commit" },
                    { "id": 5, "user": { "login": OWNER }, "commit_id": null, "submitted_at": null, "state": "PENDING", "body": "draft" },
                    { "id": 6, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:04:00Z", "state": "DISMISSED", "body": "dismissed" },
                ])
                .to_string(),
            )],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: None,
                ignored_non_owner: 3,
            }),
            expect_comments_fetched: false,
        },
        // 2. Identity validation BEFORE non-owner and head filtering
        SharedFixture {
            name: "missing_user_object_rejected_before_head_filter",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 1, "commit_id": other, "submitted_at": "2026-12-30T10:00:00Z", "state": "COMMENTED", "body": "x" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "null_user_rejected_before_non_owner_filter",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 1, "user": null, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "x" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "whitespace_padded_login_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 1, "user": { "login": " operator " }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "x" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "control_char_login_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 1, "user": { "login": "operator\n" }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "x" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "non_string_login_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 1, "user": { "login": 123 }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "x" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "case_insensitive_owner_and_uppercase_head_matched",
            head: head.to_ascii_uppercase(),
            owner: "OpErAtOr",
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([{ "id": 11, "user": { "login": "operator" }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "Fix it" }]).to_string(),
                ),
                RawPage::json(&com_p1, "[]"),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 11,
                    body: "Fix it".into(),
                    submitted_at: "2026-12-30T10:00:00Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: Vec::new(),
                }],
                approved_at: None,
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "inline_comment_malformed_login_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([{ "id": 11, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "COMMENTED", "body": "" }]).to_string(),
                ),
                RawPage::json(
                    &com_p1,
                    json!([{ "id": 50, "user": { "login": " operator" }, "pull_request_review_id": 11, "body": "inline" }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: true,
        },
        // 3. Strict JSON duplicate keys & field validation
        SharedFixture {
            name: "duplicate_json_key_in_review_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                format!(
                    r#"[{{"id":10,"user":{{"login":"{OWNER}"}},"commit_id":"{head}","submitted_at":"2026-12-30T10:00:00Z","state":"CHANGES_REQUESTED","state":"APPROVED","body":""}}]"#
                ),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "duplicate_json_key_in_comment_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([{ "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "" }]).to_string(),
                ),
                RawPage::json(
                    &com_p1,
                    format!(
                        r#"[{{"id":50,"user":{{"login":"{OWNER}"}},"pull_request_review_id":10,"body":"keep","body":""}}]"#
                    ),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "zero_review_id_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 0, "user": { "login": "alice" }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "COMMENTED", "body": "" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "non_canonical_state_rejected_even_on_other_commit",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 10, "user": { "login": OWNER }, "commit_id": other, "submitted_at": "2026-12-30T10:00:00Z", "state": "changes_requested", "body": "fix" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "pending_review_with_submitted_at_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "PENDING", "body": "" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "non_string_review_body_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": 42 }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "non_string_comment_body_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([{ "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "" }]).to_string(),
                ),
                RawPage::json(
                    &com_p1,
                    json!([{ "id": 50, "user": { "login": OWNER }, "pull_request_review_id": 10, "body": ["bad"] }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: true,
        },
        // 4. Timestamp range & subsecond/offset chronological ordering
        SharedFixture {
            name: "timestamp_overflow_9999_rejected_without_panic",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "9999-12-31T23:59:59-01:00", "state": "APPROVED", "body": "" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "timestamp_underflow_0000_rejected_without_panic",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "0000-01-01T00:00:00+01:00", "state": "APPROVED", "body": "" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "timestamp_bad_separator_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{ "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30X10:00:00Z", "state": "APPROVED", "body": "" }]).to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "subsecond_lowercase_t_change_request_beats_earlier_offset_approval",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T12:00:00+02:00", "state": "APPROVED", "body": "lgtm" },
                        { "id": 5, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30t10:00:00.500z", "state": "CHANGES_REQUESTED", "body": null },
                    ])
                    .to_string(),
                ),
                RawPage::json(&com_p1, "[]"),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 5,
                    body: String::new(),
                    submitted_at: "2026-12-30T10:00:00.5Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: Vec::new(),
                }],
                approved_at: Some("2026-12-30T10:00:00Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: true,
        },
        // 5. Duplicate IDs across pages & commits vs identical overlaps
        SharedFixture {
            name: "identical_overlap_across_pages_deduplicated_cleanly",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 1, "user": { "login": "alice" }, "commit_id": head, "submitted_at": "2026-12-30T09:00:00Z", "state": "COMMENTED", "body": "hi" },
                        { "id": 20, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": null },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 1, "user": { "login": "alice" }, "commit_id": head, "submitted_at": "2026-12-30T09:00:00Z", "state": "COMMENTED", "body": "hi" },
                        { "id": 20, "user": { "login": OWNER }, "commit_id": head.to_ascii_uppercase(), "submitted_at": "2026-12-30T10:00:00+00:00", "state": "CHANGES_REQUESTED", "body": "" },
                    ])
                    .to_string(),
                ),
                RawPage::json(
                    &com_p1,
                    json!([
                        { "id": 9, "user": { "login": "bob" }, "pull_request_review_id": 1, "body": "non-owner comment" },
                        { "id": 99, "user": { "login": OWNER }, "pull_request_review_id": 20, "body": "add test", "path": "src/lib.rs", "line": 12, "side": "RIGHT", "original_line": 12 },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{com_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &com_p2,
                    json!([
                        { "id": 9, "user": { "login": "bob" }, "pull_request_review_id": 1, "body": "non-owner comment" },
                        { "id": 99, "user": { "login": OWNER }, "pull_request_review_id": 20, "body": "add test", "path": "src/lib.rs", "line": 12, "side": "RIGHT", "original_line": 12 },
                    ])
                    .to_string(),
                ),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 20,
                    body: String::new(),
                    submitted_at: "2026-12-30T10:00:00Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: vec![OwnerInlineComment {
                        id: 99,
                        body: "add test".into(),
                        path: Some("src/lib.rs".into()),
                        line: Some(12),
                        side: Some("RIGHT".into()),
                        original_line: Some(12),
                    }],
                }],
                approved_at: None,
                ignored_non_owner: 2,
            }),
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "conflicting_duplicate_id_across_commits_rejected_before_head_filter",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 30, "user": { "login": OWNER }, "commit_id": other, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "blocker" },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 30, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "APPROVED", "body": "lgtm" },
                    ])
                    .to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "conflicting_duplicate_id_changes_requested_vs_commented_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 31, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "blocker" },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 31, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "COMMENTED", "body": "blocker" },
                    ])
                    .to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "conflicting_duplicate_id_owner_vs_non_owner_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 32, "user": { "login": "alice" }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "x" },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 32, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "APPROVED", "body": "ok" },
                    ])
                    .to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "conflicting_duplicate_id_pending_vs_approved_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 33, "user": { "login": OWNER }, "commit_id": head, "submitted_at": null, "state": "PENDING", "body": "" },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 33, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "APPROVED", "body": "" },
                    ])
                    .to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "conflicting_duplicate_inline_comment_id_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([{ "id": 34, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "COMMENTED", "body": "see inline" }]).to_string(),
                ),
                RawPage::json(
                    &com_p1,
                    json!([{ "id": 88, "user": { "login": OWNER }, "pull_request_review_id": 34, "body": "" }]).to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{com_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &com_p2,
                    json!([{ "id": 88, "user": { "login": OWNER }, "pull_request_review_id": 34, "body": "must fix" }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: true,
        },
        // 6. Bodyless CHANGES_REQUESTED & later distinct-ID approval recovery
        SharedFixture {
            name: "bodyless_changes_requested_preserved_while_empty_commented_omitted",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 40, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": null },
                        { "id": 41, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:05:00Z", "state": "COMMENTED", "body": "   " },
                    ])
                    .to_string(),
                ),
                RawPage::json(&com_p1, "[]"),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 40,
                    body: String::new(),
                    submitted_at: "2026-12-30T10:00:00Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: Vec::new(),
                }],
                approved_at: None,
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "later_distinct_approval_supersedes_bodyless_changes_requested",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([
                    { "id": 40, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": null },
                    { "id": 41, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T11:00:00Z", "state": "APPROVED", "body": "" },
                ])
                .to_string(),
            )],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: Some("2026-12-30T11:00:00Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: false,
        },
        // 7. Pagination integrity (split/combined Link headers, mixed-case REL, repo-ID links, conflicts, loops)
        SharedFixture {
            name: "split_link_headers_mixed_case_rel_and_repo_id_pagination_finds_page2_blocker",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(&rev_p1, "[]").with_links(vec![
                    &format!("<{{BASE}}/{rev_p1}>; title=\"a, b; rel=next\"; rel=\"prev\""),
                    &format!("<{{BASE}}/{repo_id_rev_p2}>; REL=\"Next\""),
                ]),
                RawPage::json(
                    &repo_id_rev_p2,
                    json!([
                        { "id": 51, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:30:00Z", "state": "CHANGES_REQUESTED", "body": "" },
                    ])
                    .to_string(),
                ),
                RawPage::json(&com_p1, "[]"),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 51,
                    body: String::new(),
                    submitted_at: "2026-12-30T10:30:00Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: Vec::new(),
                }],
                approved_at: None,
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "ambiguous_distinct_next_within_one_header_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]").with_links(vec![&format!(
                "<{{BASE}}/{rev_p2}>; rel=\"next\", <{{BASE}}/{repo_id_rev_p2}>; rel=\"next\""
            )])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "ambiguous_distinct_next_across_split_headers_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]").with_links(vec![
                &format!("<{{BASE}}/{rev_p2}>; rel=\"next\""),
                &format!("<{{BASE}}/{repo_id_rev_p2}>; REL=\"Next\""),
            ])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "non_utf8_link_header_after_valid_next_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]").with_raw_links(vec![
                format!("<{{BASE}}/{rev_p2}>; rel=\"next\"").into_bytes(),
                vec![0xff, 0xfe],
            ])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "cross_origin_next_link_refused",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]")
                .with_links(vec![r#"<https://evil.example/reviews?page=2>; rel="next""#])],
            expected: ExpectedOutcome::Refused,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "pagination_loop_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(&rev_p1, "[]")
                    .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(&rev_p2, "[]")
                    .with_links(vec![&format!("<{{BASE}}/{rev_p1}>; rel=\"next\"")]),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        // 8. Additional identity, timestamp precision, non-owner duplicates, UTF-8 & rel checks
        SharedFixture {
            name: "malformed_login_punctuation_slash_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{
                    "id": 60,
                    "user": { "login": "operator/" },
                    "commit_id": head,
                    "submitted_at": "2026-12-30T10:00:00Z",
                    "state": "CHANGES_REQUESTED",
                    "body": "blocked"
                }])
                .to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "malformed_login_punctuation_at_sign_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([{
                    "id": 61,
                    "user": { "login": "@operator" },
                    "commit_id": head,
                    "submitted_at": "2026-12-30T10:00:00Z",
                    "state": "CHANGES_REQUESTED",
                    "body": "blocked"
                }])
                .to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "valid_emu_underscore_and_bot_logins_preserved",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([
                    { "id": 62, "user": { "login": "jdoe_acme" }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "COMMENTED", "body": "emu" },
                    { "id": 63, "user": { "login": "dependabot[bot]" }, "commit_id": head, "submitted_at": "2026-12-30T10:01:00Z", "state": "APPROVED", "body": "" },
                ])
                .to_string(),
            )],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: None,
                ignored_non_owner: 2,
            }),
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "sub_nanosecond_timestamp_precision_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([
                    { "id": 64, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00.1234567891Z", "state": "APPROVED", "body": "" },
                    { "id": 63, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00.1234567892Z", "state": "CHANGES_REQUESTED", "body": "later" },
                ])
                .to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "equal_instant_higher_id_approval_supersedes_change_request",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([
                    { "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "fix" },
                    { "id": 20, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T12:00:00+02:00", "state": "APPROVED", "body": "ok" },
                ])
                .to_string(),
            )],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: Some("2026-12-30T10:00:00Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "equal_instant_higher_id_change_request_survives_approval",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "APPROVED", "body": "ok" },
                        { "id": 20, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T12:00:00+02:00", "state": "CHANGES_REQUESTED", "body": null },
                    ])
                    .to_string(),
                ),
                RawPage::json(&com_p1, "[]"),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 20,
                    body: String::new(),
                    submitted_at: "2026-12-30T10:00:00Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: Vec::new(),
                }],
                approved_at: Some("2026-12-30T10:00:00Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "isolated_timestamp_only_duplicate_review_conflict_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([{ "id": 65, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00.000000001Z", "state": "APPROVED", "body": "ok" }]).to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([{ "id": 65, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00.000000002Z", "state": "APPROVED", "body": "ok" }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "conflicting_duplicate_non_owner_review_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([{ "id": 66, "user": { "login": "alice" }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "first" }]).to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([{ "id": 66, "user": { "login": "alice" }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "COMMENTED", "body": "first" }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "conflicting_duplicate_non_owner_inline_comment_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([{ "id": 67, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "CHANGES_REQUESTED", "body": "check" }]).to_string(),
                ),
                RawPage::json(
                    &com_p1,
                    json!([{ "id": 91, "user": { "login": "bob" }, "pull_request_review_id": 67, "body": "note a" }]).to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{com_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &com_p2,
                    json!([{ "id": 91, "user": { "login": "bob" }, "pull_request_review_id": 67, "body": "note b" }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "empty_unquoted_rel_rejected_without_extra_requests",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]")
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=")])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "invalid_unquoted_rel_token_rejected",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]")
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=next=")])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "utf8_quoted_title_in_link_header_succeeds_on_both_transports",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(&rev_p1, "[]").with_raw_links(vec![format!(
                    "<{{BASE}}/{rev_p2}>; title=\"caf\u{00e9}\"; rel=\"next\""
                )
                .into_bytes()]),
                RawPage::json(
                    &rev_p2,
                    json!([{ "id": 68, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "APPROVED", "body": "" }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: Some("2026-12-30T10:00:00Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "invalid_utf8_inside_quoted_json_body_rejected_without_lossy_decode",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage {
                path_and_query: rev_p1.clone(),
                link_headers: Vec::new(),
                body: {
                    let mut body = format!(
                        r#"[{{"id":69,"user":{{"login":"{OWNER}"}},"commit_id":"{head}","submitted_at":"2026-12-30T10:00:00Z","state":"APPROVED","body":"ok"#
                    )
                    .into_bytes();
                    body.push(0xff);
                    body.extend_from_slice(br#""}]"#);
                    body
                },
            }],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "quoted_rel_repeated_interior_spaces_follows_next",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(&rev_p1, "[]")
                    .with_links(vec![&format!("<{{BASE}}/{rev_p2}>;  rel = \"prev   next\" ")]),
                RawPage::json(
                    &rev_p2,
                    json!([{ "id": 72, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "APPROVED", "body": "" }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: Some("2026-12-30T10:00:00Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "quoted_rel_tab_separator_rejected_without_extra_requests",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]")
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"prev\tnext\"")])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "quoted_rel_leading_space_rejected_without_extra_requests",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]")
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\" next\"")])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "quoted_rel_trailing_space_rejected_without_extra_requests",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]")
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next \"")])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "quoted_rel_escaped_leading_space_rejected_without_extra_requests",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]")
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"\\ next\"")])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "leap_second_60_rejected_fail_closed",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(
                &rev_p1,
                json!([
                    { "id": 20, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2016-12-31T23:59:59.999999999Z", "state": "APPROVED", "body": "" },
                    { "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2016-12-31T23:59:60Z", "state": "CHANGES_REQUESTED", "body": "later" },
                ])
                .to_string(),
            )],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "max_nanosecond_59_999999999_ordered_above_59_999999998",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 20, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2016-12-31T23:59:59.999999998Z", "state": "APPROVED", "body": "" },
                        { "id": 10, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2016-12-31T23:59:59.999999999Z", "state": "CHANGES_REQUESTED", "body": null },
                    ])
                    .to_string(),
                ),
                RawPage::json(&com_p1, "[]"),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 10,
                    body: String::new(),
                    submitted_at: "2016-12-31T23:59:59.999999999Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: Vec::new(),
                }],
                approved_at: Some("2016-12-31T23:59:59.999999998Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "equal_instants_changes_requested_offset_then_z_emits_canonical_utc",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 73, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30t12:00:00.500+02:00", "state": "CHANGES_REQUESTED", "body": "" },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 73, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00.500z", "state": "CHANGES_REQUESTED", "body": null },
                    ])
                    .to_string(),
                ),
                RawPage::json(&com_p1, "[]"),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 73,
                    body: String::new(),
                    submitted_at: "2026-12-30T10:00:00.5Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: Vec::new(),
                }],
                approved_at: None,
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "equal_instants_changes_requested_z_then_offset_emits_identical_canonical_utc",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 73, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00.500z", "state": "CHANGES_REQUESTED", "body": null },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 73, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30t12:00:00.500+02:00", "state": "CHANGES_REQUESTED", "body": "" },
                    ])
                    .to_string(),
                ),
                RawPage::json(&com_p1, "[]"),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: vec![OwnerReview {
                    id: 73,
                    body: String::new(),
                    submitted_at: "2026-12-30T10:00:00.5Z".into(),
                    state: "CHANGES_REQUESTED".into(),
                    comments: Vec::new(),
                }],
                approved_at: None,
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: true,
        },
        SharedFixture {
            name: "equal_instants_approved_offset_then_z_emits_canonical_utc",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 75, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30t12:00:00.500+02:00", "state": "APPROVED", "body": "" },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 75, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00.500z", "state": "APPROVED", "body": null },
                    ])
                    .to_string(),
                ),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: Some("2026-12-30T10:00:00.5Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "equal_instants_approved_z_then_offset_emits_identical_canonical_utc",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(
                    &rev_p1,
                    json!([
                        { "id": 75, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00.500z", "state": "APPROVED", "body": null },
                    ])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([
                        { "id": 75, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30t12:00:00.500+02:00", "state": "APPROVED", "body": "" },
                    ])
                    .to_string(),
                ),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: Some("2026-12-30T10:00:00.5Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "quoted_rel_valid_extension_uri_and_next_follows_page2",
            head: head.clone(),
            owner: OWNER,
            pages: vec![
                RawPage::json(&rev_p1, "[]").with_links(vec![&format!(
                    "<{{BASE}}/{rev_p2}>; rel=\"https://example.org/rel/custom  next\""
                )]),
                RawPage::json(
                    &rev_p2,
                    json!([{ "id": 74, "user": { "login": OWNER }, "commit_id": head, "submitted_at": "2026-12-30T10:00:00Z", "state": "APPROVED", "body": "" }]).to_string(),
                ),
            ],
            expected: ExpectedOutcome::Ok(OwnerReviewSummary {
                reviews: Vec::new(),
                approved_at: Some("2026-12-30T10:00:00Z".into()),
                ignored_non_owner: 0,
            }),
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "quoted_rel_unicode_nbsp_in_extension_uri_rejected_without_extra_requests",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]").with_raw_links(vec![format!(
                "<{{BASE}}/{rev_p2}>; rel=\"https://example.org/a\u{00a0} next\""
            )
            .into_bytes()])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
        SharedFixture {
            name: "quoted_rel_unicode_em_space_separator_rejected_without_extra_requests",
            head: head.clone(),
            owner: OWNER,
            pages: vec![RawPage::json(&rev_p1, "[]").with_raw_links(vec![format!(
                "<{{BASE}}/{rev_p2}>; rel=\"prev\u{2003}next\""
            )
            .into_bytes()])],
            expected: ExpectedOutcome::Malformed,
            expect_comments_fetched: false,
        },
    ]
}

#[path = "owner_reviews/commit_checks.rs"]
mod commit_checks;

fn http_fixture_client(base: String) -> HttpGitHubClient {
    HttpGitHubClient::new(HttpGitHubConfig {
        api_base_url: base,
        graphql_url: None,
        token: Some("test-read-token".to_owned()),
        read_token_file: None,
        owner_read_token_files: BTreeMap::new(),
        repository_write_token_files: BTreeMap::new(),
        write_token_file: None,
        timeout: Duration::from_secs(10),
        read_only: true,
    })
    .unwrap()
}

#[tokio::test]
async fn owner_reviews_shared_fixture_corpus_matches_across_cli_and_http() {
    for fixture in shared_corpus() {
        // 1. CLI transport
        let cli_reqs: Arc<Mutex<Vec<String>>> = Arc::default();
        let cli = GhCliClient::new(Arc::new(MockGhRunner {
            pages: fixture.pages.clone(),
            requests: Arc::clone(&cli_reqs),
        }));
        let cli_res = cli
            .owner_reviews(REPO, PR_NUM, &fixture.head, fixture.owner)
            .await;
        assert_outcome(fixture.name, "cli", cli_res, &fixture.expected);
        let cli_fetched_comments = cli_reqs
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.contains("/comments"));
        assert_eq!(
            cli_fetched_comments, fixture.expect_comments_fetched,
            "[{} / cli] comments fetch expectation mismatch",
            fixture.name
        );

        // 2. HTTP transport
        let (base, http_reqs, handle) = spawn_http_fixture_server(fixture.pages.clone()).await;
        let http = http_fixture_client(base);
        let http_res = http
            .owner_reviews(REPO, PR_NUM, &fixture.head, fixture.owner)
            .await;
        handle.abort();
        assert_outcome(fixture.name, "http", http_res, &fixture.expected);
        let http_fetched_comments = http_reqs
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.contains("/comments"));
        assert_eq!(
            http_fetched_comments, fixture.expect_comments_fetched,
            "[{} / http] comments fetch expectation mismatch",
            fixture.name
        );
        assert_eq!(
            cli_reqs.lock().unwrap().len(),
            http_reqs.lock().unwrap().len(),
            "[{}] CLI and HTTP request count diverged",
            fixture.name
        );
    }
}

#[tokio::test]
async fn owner_reviews_link_ows_boundaries_reject_non_ows_without_extra_requests_on_both_transports(
) {
    let head = sha('e');
    let rev_p1 = reviews_p1();
    let rev_p2 = format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2");
    let page2 = RawPage::json(
        &rev_p2,
        json!([{
            "id": 76,
            "user": { "login": OWNER },
            "commit_id": head,
            "submitted_at": "2026-12-30T10:00:00Z",
            "state": "APPROVED",
            "body": ""
        }])
        .to_string(),
    );

    // Table of malformed Link headers (non-OWS boundaries, missing rel, invalid RFC 3986 URI
    // characters/percent escapes, and scheme-slash repairs). Each case includes a valid page 2
    // so any regression would follow pagination and trigger 2 requests instead of 1.
    let invalid_links: Vec<(&str, String)> = vec![
        (
            "leading_header_nel",
            format!("\u{0085}<{{BASE}}/{rev_p2}>; rel=\"next\""),
        ),
        (
            "trailing_header_nel",
            format!("<{{BASE}}/{rev_p2}>; rel=\"next\"\u{0085}"),
        ),
        (
            "after_comma_nbsp",
            format!("<{{BASE}}/{rev_p1}>; rel=\"prev\",\u{00a0}<{{BASE}}/{rev_p2}>; rel=\"next\""),
        ),
        (
            "trailing_comma_nel",
            format!("<{{BASE}}/{rev_p2}>; rel=\"next\",\u{0085}"),
        ),
        (
            "between_angle_and_semicolon_nbsp",
            format!("<{{BASE}}/{rev_p2}>\u{00a0}; rel=\"next\""),
        ),
        (
            "after_semicolon_before_rel_nbsp",
            format!("<{{BASE}}/{rev_p2}>;\u{00a0}rel=\"next\""),
        ),
        (
            "between_rel_and_equals_nbsp",
            format!("<{{BASE}}/{rev_p2}>; rel\u{00a0}=\"next\""),
        ),
        (
            "unquoted_rel_leading_nel",
            format!("<{{BASE}}/{rev_p2}>; rel=\u{0085}next"),
        ),
        (
            "unquoted_rel_trailing_nel",
            format!("<{{BASE}}/{rev_p2}>; rel=next\u{0085}"),
        ),
        (
            "quoted_rel_leading_nel",
            format!("<{{BASE}}/{rev_p2}>; rel=\u{0085}\"next\""),
        ),
        (
            "trailing_nel_after_utf8_quoted_title",
            format!("<{{BASE}}/{rev_p2}>; rel=\"next\"; title=\"caf\u{00e9}\"\u{0085}"),
        ),
        (
            "non_ows_in_unquoted_other_param_value",
            format!("<{{BASE}}/{rev_p2}>; rel=\"next\"; foo=bar\u{00a0}"),
        ),
        (
            "trailing_semicolon_non_ows_token",
            format!("<{{BASE}}/{rev_p2}>; rel=\"next\"; \u{0085}"),
        ),
        (
            "space_inside_angle_uri",
            format!("< {{BASE}}/{rev_p2} >; rel=\"next\""),
        ),
        (
            "tab_inside_angle_uri",
            format!("<{{BASE}}/{rev_p2}\t>; rel=\"next\""),
        ),
        (
            "nel_inside_angle_uri",
            format!("<\u{0085}{{BASE}}/{rev_p2}>; rel=\"next\""),
        ),
        (
            "missing_rel_with_title_only",
            format!("<{{BASE}}/{rev_p2}>; title=\"next\""),
        ),
        ("missing_rel_with_no_params", format!("<{{BASE}}/{rev_p2}>")),
        (
            "missing_rel_on_second_entry_blocks_first_next",
            format!("<{{BASE}}/{rev_p2}>; rel=\"next\", <{{BASE}}/{rev_p1}>; title=\"prev\""),
        ),
        (
            "backslash_in_target_uri",
            format!("<{{BASE}}\\{rev_p2}>; rel=next"),
        ),
        (
            "backslash_in_prev_uri_blocks_next",
            format!("<{{BASE}}\\{rev_p1}>; rel=\"prev\", <{{BASE}}/{rev_p2}>; rel=\"next\""),
        ),
        (
            "malformed_percent_escape_in_target_uri",
            format!("<{{BASE}}/{rev_p2}&x=%GG>; rel=next"),
        ),
        (
            "truncated_percent_escape_in_target_uri",
            format!("<{{BASE}}/{rev_p2}&x=%2>; rel=next"),
        ),
        (
            "braces_in_target_uri",
            format!("<{{BASE}}/{rev_p2}&q={{bad}}>; rel=next"),
        ),
        (
            "backslash_in_extension_rel_uri",
            format!("<{{BASE}}/{rev_p2}>; rel=\"https://example.org\\\\rel next\""),
        ),
        (
            "malformed_percent_in_extension_rel_uri",
            format!("<{{BASE}}/{rev_p2}>; rel=\"https://example.org/rel%ZZ next\""),
        ),
        (
            "missing_authority_slashes_in_next_uri",
            format!("<https:api.github.com/{rev_p2}>; rel=\"next\""),
        ),
        (
            "triple_authority_slashes_in_next_uri",
            format!("<https:///api.github.com/{rev_p2}>; rel=\"next\""),
        ),
        (
            "missing_authority_slashes_in_prev_uri_blocks_next",
            format!("<https:api.github.com/{rev_p1}>; rel=prev, <{{BASE}}/{rev_p2}>; rel=next"),
        ),
        (
            "triple_authority_slashes_in_prev_uri_blocks_next",
            format!("<https:///api.github.com/{rev_p1}>; rel=prev, <{{BASE}}/{rev_p2}>; rel=next"),
        ),
        (
            "brackets_in_next_path",
            "<{BASE}/repos/example/buzz/p[bad]>; rel=\"next\"".to_owned(),
        ),
        (
            "brackets_in_prev_path_blocks_next",
            format!(
                "<{{BASE}}/repos/example/buzz/p[bad]>; rel=\"prev\", <{{BASE}}/{rev_p2}>; rel=\"next\""
            ),
        ),
        (
            "brackets_in_query",
            format!("<{{BASE}}/{rev_p2}&a[0]=1>; rel=\"next\""),
        ),
        (
            "double_hash_in_fragment",
            format!("<{{BASE}}/{rev_p2}#one#two>; rel=\"next\""),
        ),
        (
            "double_hash_in_extension_rel_fragment",
            format!("<{{BASE}}/{rev_p2}>; rel=\"https://example.org/rel#one#two next\""),
        ),
        (
            "brackets_in_extension_rel_path",
            format!("<{{BASE}}/{rev_p2}>; rel=\"https://example.org/rel[bad] next\""),
        ),
        (
            "invalid_bracketed_ipv6_host_in_prev",
            format!("<https://[not-ipv6]/{rev_p1}>; rel=\"prev\", <{{BASE}}/{rev_p2}>; rel=\"next\""),
        ),
        (
            "anchor_on_next_rejected",
            format!(
                "<{{BASE}}/{rev_p2}>; rel=next; anchor=\"/repos/example/buzz/pulls/43/reviews\""
            ),
        ),
        (
            "uppercase_anchor_on_next_rejected",
            format!(
                "<{{BASE}}/{rev_p2}>; rel=\"next\"; ANCHOR=\"/repos/example/buzz/pulls/43/reviews\""
            ),
        ),
        (
            "valueless_anchor_on_next_rejected",
            format!("<{{BASE}}/{rev_p2}>; rel=\"next\"; anchor"),
        ),
        (
            "anchor_on_prev_blocks_next",
            format!(
                "<{{BASE}}/{rev_p1}>; rel=\"prev\"; anchor=\"/repos/example/buzz/pulls/43/reviews\", <{{BASE}}/{rev_p2}>; rel=\"next\""
            ),
        ),
        (
            "valueless_anchor_on_prev_blocks_next",
            format!("<{{BASE}}/{rev_p1}>; rel=\"prev\"; anchor, <{{BASE}}/{rev_p2}>; rel=\"next\""),
        ),
    ];

    for (case, link) in &invalid_links {
        let pages = vec![
            RawPage::json(&rev_p1, "[]").with_raw_links(vec![link.as_bytes().to_vec()]),
            page2.clone(),
        ];

        let cli_reqs: Arc<Mutex<Vec<String>>> = Arc::default();
        let cli = GhCliClient::new(Arc::new(MockGhRunner {
            pages: pages.clone(),
            requests: Arc::clone(&cli_reqs),
        }));
        let cli_err = cli
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        assert!(
            matches!(cli_err, AdapterError::Malformed { .. }),
            "[{case} / cli] expected Malformed, got {cli_err:?}"
        );
        {
            let reqs = cli_reqs.lock().unwrap();
            assert_eq!(
                reqs.len(),
                1,
                "[{case} / cli] must not issue subsequent requests after malformed Link: {reqs:?}"
            );
        }

        let (base, http_reqs, handle) = spawn_http_fixture_server(pages).await;
        let http = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: true,
        })
        .unwrap();
        let http_err = http
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        handle.abort();
        assert!(
            matches!(http_err, AdapterError::Malformed { .. }),
            "[{case} / http] expected Malformed, got {http_err:?}"
        );
        {
            let reqs = http_reqs.lock().unwrap();
            assert_eq!(
                reqs.len(),
                1,
                "[{case} / http] must not issue subsequent requests after malformed Link: {reqs:?}"
            );
        }
    }

    // Raw userinfo delimiters (`@`, `:@`, and `user:pass@`) in `rel="next"` authority are
    // refused on both transports with zero subsequent requests even when empty userinfo would
    // otherwise be stripped by URL normalization.
    let refused_links: [(&str, String); 3] = [
        (
            "empty_userinfo_at_refused",
            format!("<{{SCHEME}}://@{{AUTHORITY}}/{rev_p2}>; rel=\"next\""),
        ),
        (
            "empty_userinfo_colon_at_refused",
            format!("<{{SCHEME}}://:@{{AUTHORITY}}/{rev_p2}>; rel=\"next\""),
        ),
        (
            "credentialed_userinfo_refused",
            format!("<{{SCHEME}}://user:pass@{{AUTHORITY}}/{rev_p2}>; rel=\"next\""),
        ),
    ];

    for (case, link) in &refused_links {
        let pages = vec![
            RawPage::json(&rev_p1, "[]").with_raw_links(vec![link.as_bytes().to_vec()]),
            page2.clone(),
        ];

        let cli_reqs: Arc<Mutex<Vec<String>>> = Arc::default();
        let cli = GhCliClient::new(Arc::new(MockGhRunner {
            pages: pages.clone(),
            requests: Arc::clone(&cli_reqs),
        }));
        let cli_err = cli
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        assert!(
            cli_err.is_refused(),
            "[{case} / cli] expected Refused, got {cli_err:?}"
        );
        {
            let reqs = cli_reqs.lock().unwrap();
            assert_eq!(
                reqs.len(),
                1,
                "[{case} / cli] must not issue subsequent requests after refused Link: {reqs:?}"
            );
        }

        let (base, http_reqs, handle) = spawn_http_fixture_server(pages).await;
        let http = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: true,
        })
        .unwrap();
        let http_err = http
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        handle.abort();
        assert!(
            http_err.is_refused(),
            "[{case} / http] expected Refused, got {http_err:?}"
        );
        {
            let reqs = http_reqs.lock().unwrap();
            assert_eq!(
                reqs.len(),
                1,
                "[{case} / http] must not issue subsequent requests after refused Link: {reqs:?}"
            );
        }
    }

    // Valid controls: SP/HTAB OWS at every structural boundary, UTF-8 quoted title, RFC 8187
    // ext-value token, relative non-next reference, bracketed IPv6 literal, escaped delimiters,
    // valid `@` in path/query/fragment outside authority, percent-encoded extension rel URI,
    // multi-SP quoted rel, and unquoted `rel = next` all follow page 2 cleanly.
    let rev_p2_at = format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2&actor=a@b");
    let page2_at = RawPage::json(
        &rev_p2_at,
        json!([{
            "id": 76,
            "user": { "login": OWNER },
            "commit_id": head,
            "submitted_at": "2026-12-30T10:00:00Z",
            "state": "APPROVED",
            "body": ""
        }])
        .to_string(),
    );
    let valid_controls: [(&str, String, RawPage); 4] = [
        (
            "sp_htab_ows_and_utf8_title_and_ext_value",
            format!(
                "\t <{{BASE}}/{rev_p1}>\t;\ttitle\t=\t\"caf\u{00e9}\"\t;\trel\t=\t\"prev\"\t,\t<{{BASE}}/{rev_p2}>\t;\ttitle*=UTF-8''caf%C3%A9\t;\trel\t=\t\"https://example.org/rel%20v1  next\"\t "
            ),
            page2.clone(),
        ),
        (
            "relative_prev_ipv6_first_and_escaped_delimiters",
            format!(
                "</{rev_p1}>; rel=\"prev\", <http://[::1]:8080/p%5B1%5D?q=a%23b#sec%231>; rel=\"first\", <{{BASE}}/{rev_p2}>; rel=\"https://example.org/rel%231 next\""
            ),
            page2.clone(),
        ),
        (
            "valid_at_in_query_and_fragment_outside_authority",
            format!("<{{BASE}}/{rev_p2_at}#tag@1>; rel=\"next\""),
            page2_at,
        ),
        (
            "sp_htab_ows_unquoted_rel_next",
            format!(" <{{BASE}}/{rev_p2}> ;\trel\t=\tnext\t"),
            page2.clone(),
        ),
    ];

    for (case, link, next_page) in &valid_controls {
        let pages = vec![
            RawPage::json(&rev_p1, "[]").with_raw_links(vec![link.as_bytes().to_vec()]),
            next_page.clone(),
        ];

        let cli_reqs: Arc<Mutex<Vec<String>>> = Arc::default();
        let cli = GhCliClient::new(Arc::new(MockGhRunner {
            pages: pages.clone(),
            requests: Arc::clone(&cli_reqs),
        }));
        let cli_summary = cli.owner_reviews(REPO, PR_NUM, &head, OWNER).await.unwrap();
        assert_eq!(
            cli_summary.approved_at.as_deref(),
            Some("2026-12-30T10:00:00Z"),
            "[{case} / cli] expected page 2 approval"
        );
        {
            let reqs = cli_reqs.lock().unwrap();
            assert_eq!(
                reqs.len(),
                2,
                "[{case} / cli] expected exactly 2 requests: {reqs:?}"
            );
        }

        let (base, http_reqs, handle) = spawn_http_fixture_server(pages).await;
        let http = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: true,
        })
        .unwrap();
        let http_summary = http
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap();
        handle.abort();
        assert_eq!(
            http_summary.approved_at.as_deref(),
            Some("2026-12-30T10:00:00Z"),
            "[{case} / http] expected page 2 approval"
        );
        {
            let reqs = http_reqs.lock().unwrap();
            assert_eq!(
                reqs.len(),
                2,
                "[{case} / http] expected exactly 2 requests: {reqs:?}"
            );
        }
    }
}

#[tokio::test]
async fn owner_reviews_per_page_validation_stops_before_next_request_on_both_transports() {
    let head = sha('f');
    let rev_p1 = reviews_p1();
    let rev_p2 = format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2");
    let rev_p3 = format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=3");
    let com_p1 = comments_p1();
    let com_p2 = format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100&page=2");
    let com_p3 = format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100&page=3");

    let cases: Vec<(&str, Vec<RawPage>, usize)> = vec![
        (
            "reviews_page1_null_stops_before_page2",
            vec![
                RawPage::json(&rev_p1, "[null]")
                    .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(&rev_p2, "[]"),
            ],
            1,
        ),
        (
            "reviews_page2_duplicate_id_conflict_stops_before_page3",
            vec![
                RawPage::json(
                    &rev_p1,
                    json!([{
                        "id": 80,
                        "user": { "login": OWNER },
                        "commit_id": head,
                        "submitted_at": "2026-12-30T10:00:00Z",
                        "state": "CHANGES_REQUESTED",
                        "body": "fix"
                    }])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &rev_p2,
                    json!([{
                        "id": 80,
                        "user": { "login": OWNER },
                        "commit_id": head,
                        "submitted_at": "2026-12-30T10:00:00Z",
                        "state": "APPROVED",
                        "body": "fix"
                    }])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{rev_p3}>; rel=\"next\"")]),
                RawPage::json(&rev_p3, "[]"),
            ],
            2,
        ),
        (
            "comments_page1_null_stops_before_comments_page2",
            vec![
                RawPage::json(
                    &rev_p1,
                    json!([{
                        "id": 81,
                        "user": { "login": OWNER },
                        "commit_id": head,
                        "submitted_at": "2026-12-30T10:00:00Z",
                        "state": "CHANGES_REQUESTED",
                        "body": "fix"
                    }])
                    .to_string(),
                ),
                RawPage::json(&com_p1, "[null]")
                    .with_links(vec![&format!("<{{BASE}}/{com_p2}>; rel=\"next\"")]),
                RawPage::json(&com_p2, "[]"),
            ],
            2,
        ),
        (
            "comments_page2_duplicate_id_conflict_stops_before_comments_page3",
            vec![
                RawPage::json(
                    &rev_p1,
                    json!([{
                        "id": 82,
                        "user": { "login": OWNER },
                        "commit_id": head,
                        "submitted_at": "2026-12-30T10:00:00Z",
                        "state": "CHANGES_REQUESTED",
                        "body": "fix"
                    }])
                    .to_string(),
                ),
                RawPage::json(
                    &com_p1,
                    json!([{
                        "id": 800,
                        "user": { "login": OWNER },
                        "pull_request_review_id": 82,
                        "body": "first",
                        "path": "src/lib.rs",
                        "line": 10
                    }])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{com_p2}>; rel=\"next\"")]),
                RawPage::json(
                    &com_p2,
                    json!([{
                        "id": 800,
                        "user": { "login": OWNER },
                        "pull_request_review_id": 82,
                        "body": "tampered",
                        "path": "src/lib.rs",
                        "line": 10
                    }])
                    .to_string(),
                )
                .with_links(vec![&format!("<{{BASE}}/{com_p3}>; rel=\"next\"")]),
                RawPage::json(&com_p3, "[]"),
            ],
            3,
        ),
    ];

    for (case, pages, expected_reqs) in cases {
        let cli_reqs: Arc<Mutex<Vec<String>>> = Arc::default();
        let cli = GhCliClient::new(Arc::new(MockGhRunner {
            pages: pages.clone(),
            requests: Arc::clone(&cli_reqs),
        }));
        let cli_err = cli
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        assert!(
            matches!(cli_err, AdapterError::Malformed { .. }),
            "[{case} / cli] expected Malformed, got {cli_err:?}"
        );
        {
            let reqs = cli_reqs.lock().unwrap();
            assert_eq!(
                reqs.len(),
                expected_reqs,
                "[{case} / cli] unexpected request count: {reqs:?}"
            );
        }

        let (base, http_reqs, handle) = spawn_http_fixture_server(pages).await;
        let http = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: true,
        })
        .unwrap();
        let http_err = http
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        handle.abort();
        assert!(
            matches!(http_err, AdapterError::Malformed { .. }),
            "[{case} / http] expected Malformed, got {http_err:?}"
        );
        {
            let reqs = http_reqs.lock().unwrap();
            assert_eq!(
                reqs.len(),
                expected_reqs,
                "[{case} / http] unexpected request count: {reqs:?}"
            );
        }
    }
}

#[tokio::test]
async fn owner_reviews_http_transport_checks_page_cap_utf8_body_and_repo_id_token_routing() {
    let head = sha('c');

    // A. Page-cap exhaustion (> 20 pages) fails closed on HTTP.
    {
        let pages: Vec<RawPage> = (1..=21usize)
            .map(|p| {
                let path = if p == 1 {
                    reviews_p1()
                } else {
                    format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page={p}")
                };
                let next = format!(
                    "<{{BASE}}/repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page={}>; rel=\"next\"",
                    p + 1
                );
                RawPage::json(path, "[]").with_links(vec![&next])
            })
            .collect();
        let (base, reqs, handle) = spawn_http_fixture_server(pages).await;
        let http = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: true,
        })
        .unwrap();
        let err = http
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        handle.abort();
        assert!(matches!(err, AdapterError::Malformed { .. }));
        assert_eq!(reqs.lock().unwrap().len(), 20);
    }

    // B. Owner-scoped read token file stays selected across `/repositories/<id>/...` page 2,
    // and invalid query owner punctuation fails closed before making HTTP requests.
    {
        let (base, reqs, handle) = spawn_http_fixture_server(Vec::new()).await;
        let http = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: true,
        })
        .unwrap();
        for bad_owner in ["@operator", "operator/", " operator "] {
            assert!(matches!(
                http.owner_reviews(REPO, PR_NUM, &head, bad_owner).await,
                Err(AdapterError::Malformed { .. })
            ));
        }
        handle.abort();
        assert!(reqs.lock().unwrap().is_empty());
    }

    // C. Owner-scoped read token file stays selected across `/repositories/<id>/...` page 2.
    {
        let tmp = tempfile::tempdir().unwrap();
        let owner_token_path = tmp.path().join("owner.token");
        let default_token_path = tmp.path().join("default.token");
        std::fs::write(&owner_token_path, "owner-scoped-secret-token\n").unwrap();
        std::fs::write(&default_token_path, "default-fallback-token\n").unwrap();

        let seen_auth: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
        let seen_auth_handler = Arc::clone(&seen_auth);
        let base_holder: Arc<Mutex<String>> = Arc::default();
        let base_for_handler = Arc::clone(&base_holder);
        let head_for_handler = head.clone();

        let app = Router::new().fallback(move |req: Request| {
            let seen_auth = Arc::clone(&seen_auth_handler);
            let base_holder = Arc::clone(&base_for_handler);
            let head = head_for_handler.clone();
            async move {
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                let path = req.uri().path().to_owned();
                seen_auth.lock().unwrap().push((path.clone(), auth));
                let base = base_holder.lock().unwrap().clone();
                if path == format!("/repos/{REPO}/pulls/{PR_NUM}/reviews") {
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .header(
                            "link",
                            format!("<{base}/repositories/555/pulls/{PR_NUM}/reviews?per_page=100&page=2>; rel=\"next\""),
                        )
                        .body(axum::body::Body::from("[]"))
                        .unwrap()
                } else if path == format!("/repositories/555/pulls/{PR_NUM}/reviews") {
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(
                            json!([{
                                "id": 70,
                                "user": { "login": OWNER },
                                "commit_id": head,
                                "submitted_at": "2026-12-30T10:00:00Z",
                                "state": "APPROVED",
                                "body": ""
                            }])
                            .to_string(),
                        ))
                        .unwrap()
                } else {
                    (StatusCode::NOT_FOUND, "unexpected").into_response()
                }
            }
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        *base_holder.lock().unwrap() = base.clone();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let mut owner_tokens = BTreeMap::new();
        owner_tokens.insert("example".to_owned(), owner_token_path);
        let http = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: None,
            read_token_file: Some(default_token_path),
            owner_read_token_files: owner_tokens,
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: true,
        })
        .unwrap();
        let summary = http
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap();
        handle.abort();
        assert_eq!(summary.approved_at.as_deref(), Some("2026-12-30T10:00:00Z"));
        let auth_log = seen_auth.lock().unwrap();
        assert_eq!(auth_log.len(), 2);
        for (path, auth) in auth_log.iter() {
            assert_eq!(
                auth, "Bearer owner-scoped-secret-token",
                "owner token lost on {path}"
            );
        }
    }
}

#[tokio::test]
async fn owner_reviews_cli_transport_checks_page_cap_framing_and_flag_injection() {
    let head = sha('d');

    // A. Page-cap exhaustion (> 20 pages) fails closed on CLI.
    {
        let calls = Arc::new(AtomicUsize::new(0));
        struct CapRunner(Arc<AtomicUsize>);
        #[async_trait]
        impl CommandRunner for CapRunner {
            async fn run(&self, _spec: CommandSpec) -> AdapterResult<CommandOutput> {
                let page = self.0.fetch_add(1, Ordering::SeqCst) + 1;
                let stdout = format!(
                    "HTTP/2.0 200 OK\nLink: <https://api.github.com/repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page={}>; rel=\"next\"\r\n\r\n[]",
                    page + 1
                );
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: stdout.into_bytes(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
                panic!("unexpected run_tail")
            }
        }

        let cli = GhCliClient::new(Arc::new(CapRunner(Arc::clone(&calls))));
        let err = cli
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        assert!(matches!(err, AdapterError::Malformed { .. }));
        assert_eq!(calls.load(Ordering::SeqCst), 20);
    }

    // B. URL-shaped paths and dash-prefixed paths preserve the validated `api.github.com`
    // origin verbatim behind `--` so `gh api` cannot pivot origin or parse flags.
    for tricky_next in [
        "https://api.github.com/https://other.example/reviews?page=2",
        "https://api.github.com/--method=DELETE",
    ] {
        let seen_args: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
        struct OriginPreservingRunner {
            next: &'static str,
            head: String,
            seen_args: Arc<Mutex<Vec<Vec<String>>>>,
        }
        #[async_trait]
        impl CommandRunner for OriginPreservingRunner {
            async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
                let call = {
                    let mut log = self.seen_args.lock().unwrap();
                    log.push(spec.args.clone());
                    log.len()
                };
                let stdout = if call == 1 {
                    format!(
                        "HTTP/2.0 200 OK\nLink: <{}>; rel=\"next\"\r\n\r\n[]",
                        self.next
                    )
                } else {
                    format!(
                        "HTTP/2.0 200 OK\n\r\n{}",
                        json!([{
                            "id": 71,
                            "user": { "login": OWNER },
                            "commit_id": self.head,
                            "submitted_at": "2026-12-30T10:00:00Z",
                            "state": "APPROVED",
                            "body": ""
                        }])
                    )
                };
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: stdout.into_bytes(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
                panic!("unexpected run_tail")
            }
        }

        let cli = GhCliClient::new(Arc::new(OriginPreservingRunner {
            next: tricky_next,
            head: head.clone(),
            seen_args: Arc::clone(&seen_args),
        }));
        let summary = cli.owner_reviews(REPO, PR_NUM, &head, OWNER).await.unwrap();
        assert_eq!(summary.approved_at.as_deref(), Some("2026-12-30T10:00:00Z"));
        let log = seen_args.lock().unwrap();
        assert_eq!(log.len(), 2);
        assert_eq!(
            log[1],
            vec![
                "api",
                "--include",
                "--hostname",
                "github.com",
                "--",
                tricky_next,
            ]
        );
    }

    // C. Malformed framing, invalid HTTP status versions, non-array payloads, and folded headers
    // all fail closed on CLI with exactly one invocation even when a valid next Link is present.
    for raw_stdout in [
        b"[]".to_vec(),
        b"HTTP/2.0 200 OK\n\r\n{\"not\":\"an array\"}".to_vec(),
        b"HTTP/2.0 200 OK\n\tfolded-link\r\n\r\n[]".to_vec(),
        format!(
            "HTTP/bogus 200 OK\nLink: <https://api.github.com/repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2>; rel=\"next\"\r\n\r\n[]"
        )
        .into_bytes(),
        format!(
            "HTTP/1.9 200 OK\nLink: <https://api.github.com/repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2>; rel=\"next\"\r\n\r\n[]"
        )
        .into_bytes(),
        format!(
            "HTTP/2.0  200 OK\nLink: <https://api.github.com/repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2>; rel=\"next\"\r\n\r\n[]"
        )
        .into_bytes(),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        struct CountingStaticRunner {
            stdout: Vec<u8>,
            calls: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl CommandRunner for CountingStaticRunner {
            async fn run(&self, _: CommandSpec) -> AdapterResult<CommandOutput> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: self.stdout.clone(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
                panic!("unexpected run_tail")
            }
        }

        let cli = GhCliClient::new(Arc::new(CountingStaticRunner {
            stdout: raw_stdout.clone(),
            calls: Arc::clone(&calls),
        }));
        let err = cli
            .owner_reviews(REPO, PR_NUM, &head, OWNER)
            .await
            .unwrap_err();
        assert!(
            matches!(err, AdapterError::Malformed { .. }),
            "expected malformed for {:?}",
            String::from_utf8_lossy(&raw_stdout)
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "malformed CLI response must stop after 1 invocation for {:?}",
            String::from_utf8_lossy(&raw_stdout)
        );
    }

    // C2. Valid HTTP status-line versions emitted by `gh api --include` follow pagination cleanly.
    for valid_status in [
        "HTTP/1.0 200 OK",
        "HTTP/1.1 200 OK",
        "HTTP/2 200",
        "HTTP/2.0 200 OK",
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        struct ValidStatusRunner {
            status: &'static str,
            head: String,
            calls: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl CommandRunner for ValidStatusRunner {
            async fn run(&self, _: CommandSpec) -> AdapterResult<CommandOutput> {
                let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                let stdout = if n == 1 {
                    format!(
                        "{}\nLink: <https://api.github.com/repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2>; rel=\"next\"\r\n\r\n[]",
                        self.status
                    )
                } else {
                    format!(
                        "{}\n\r\n{}",
                        self.status,
                        json!([{
                            "id": 83,
                            "user": { "login": OWNER },
                            "commit_id": self.head,
                            "submitted_at": "2026-12-30T10:00:00Z",
                            "state": "APPROVED",
                            "body": ""
                        }])
                    )
                };
                Ok(CommandOutput {
                    status_code: Some(0),
                    stdout: stdout.into_bytes(),
                    stderr: Vec::new(),
                })
            }

            async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
                panic!("unexpected run_tail")
            }
        }

        let cli = GhCliClient::new(Arc::new(ValidStatusRunner {
            status: valid_status,
            head: head.clone(),
            calls: Arc::clone(&calls),
        }));
        let summary = cli.owner_reviews(REPO, PR_NUM, &head, OWNER).await.unwrap();
        assert_eq!(
            summary.approved_at.as_deref(),
            Some("2026-12-30T10:00:00Z"),
            "valid CLI status {valid_status:?} must follow page 2"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "valid CLI status {valid_status:?} expected 2 invocations"
        );
    }

    // D. Invalid query arguments fail closed before invoking subprocess.
    struct PanicRunner;
    #[async_trait]
    impl CommandRunner for PanicRunner {
        async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
            panic!(
                "subprocess should not run for invalid query: {:?}",
                spec.args
            )
        }

        async fn run_tail(&self, _: CommandSpec, _: usize) -> AdapterResult<CommandOutput> {
            panic!("unexpected run_tail")
        }
    }
    let cli = GhCliClient::new(Arc::new(PanicRunner));
    assert!(matches!(
        cli.owner_reviews(REPO, PR_NUM, "not-a-sha", OWNER).await,
        Err(AdapterError::Malformed { .. })
    ));
    for bad_owner in [" owner ", "@operator", "operator/"] {
        assert!(matches!(
            cli.owner_reviews(REPO, PR_NUM, &head, bad_owner).await,
            Err(AdapterError::Malformed { .. })
        ));
    }
}
