//! Shared external PR feedback fixture corpus exercising BOTH [`GhCliClient`]
//! and [`HttpGitHubClient`] across reviews (including `COMMENTED`), inline review
//! comments, PR conversation comments, pagination, edits, and fail-closed validation.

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
    ExternalReviewState, FeedbackHeadBinding, GhCliClient, GitHub,
    MAX_EXTERNAL_FEEDBACK_BODY_BYTES, MAX_EXTERNAL_FEEDBACK_ITEMS,
};
use order_up_adapters::github_http::{HttpGitHubClient, HttpGitHubConfig};
use order_up_core::external_feedback::ExternalFeedbackSourceKind;

const REPO: &str = "example/repo";
const PR_NUM: u64 = 392;
const OWNER: &str = "operator";

fn sha(ch: char) -> String {
    std::iter::repeat_n(ch, 40).collect()
}

#[derive(Clone)]
struct RawPage {
    path_and_query: String,
    link_headers: Vec<Vec<u8>>,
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
}

fn substitute_base(raw: &[u8], base: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len() + base.len());
    let mut i = 0usize;
    while i < raw.len() {
        if raw[i..].starts_with(b"{BASE}") {
            out.extend_from_slice(base.as_bytes());
            i += b"{BASE}".len();
        } else {
            out.push(raw[i]);
            i += 1;
        }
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
        assert_eq!(spec.args.len(), 6);
        let endpoint = spec.args[5]
            .strip_prefix("https://api.github.com/")
            .expect("origin-locked api.github.com URL")
            .to_owned();
        self.requests.lock().unwrap().push(endpoint.clone());
        let page = find_page(&self.pages, &endpoint)
            .unwrap_or_else(|| panic!("unexpected gh api endpoint: {endpoint}"));
        let mut stdout = Vec::new();
        stdout.extend_from_slice(b"HTTP/2.0 200 OK\r\n");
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

async fn run_both_transports(
    pages: Vec<RawPage>,
    head: &str,
    trusted: &[String],
) -> (
    AdapterResult<order_up_adapters::github::ExternalPrFeedbackSnapshot>,
    AdapterResult<order_up_adapters::github::ExternalPrFeedbackSnapshot>,
) {
    let cli_reqs = Arc::new(Mutex::new(Vec::new()));
    let cli = GhCliClient::new(Arc::new(MockGhRunner {
        pages: pages.clone(),
        requests: cli_reqs,
    }));
    let cli_res = cli.external_pr_feedback(REPO, PR_NUM, head, trusted).await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test server");
    let addr = listener.local_addr().expect("local addr");
    let base_url = format!("http://{addr}");
    let pages_arc = Arc::new(pages);
    let base_for_handler = base_url.clone();
    let app = Router::new().fallback(move |req: Request| {
        let pages = Arc::clone(&pages_arc);
        let base = base_for_handler.clone();
        async move {
            let pq = req
                .uri()
                .path_and_query()
                .map(|v| v.as_str().trim_start_matches('/').to_owned())
                .unwrap_or_default();
            let Some(page) = find_page(&pages, &pq) else {
                return (StatusCode::NOT_FOUND, format!("missing page: {pq}")).into_response();
            };
            let mut builder = Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json");
            for link in &page.link_headers {
                let rendered = substitute_base(link, &base);
                let val = HeaderValue::from_bytes(&rendered).expect("valid Link header");
                builder = builder.header(HeaderName::from_static("link"), val);
            }
            builder
                .body(axum::body::Body::from(page.body))
                .expect("build response")
        }
    });
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let http = HttpGitHubClient::new(HttpGitHubConfig {
        api_base_url: base_url,
        graphql_url: None,
        token: Some("test-token".to_owned()),
        read_token_file: None,
        owner_read_token_files: Default::default(),
        repository_write_token_files: Default::default(),
        write_token_file: None,
        timeout: Duration::from_secs(10),
        read_only: true,
    })
    .expect("http client");
    let http_res = http.external_pr_feedback(REPO, PR_NUM, head, trusted).await;
    handle.abort();
    (cli_res, http_res)
}

#[tokio::test]
async fn collects_third_party_commented_review_inline_and_conversation_across_pages() {
    let head = sha('a');
    let trusted = vec![OWNER.to_owned()];
    let pages = vec![
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100"),
            json!([
                {
                    "id": 10,
                    "user": { "login": "operator" },
                    "state": "APPROVED",
                    "commit_id": head,
                    "submitted_at": "2026-12-30T10:00:00Z",
                    "body": "LGTM"
                },
                {
                    "id": 11,
                    "user": { "login": "outside-reviewer" },
                    "state": "COMMENTED",
                    "commit_id": head,
                    "submitted_at": "2026-12-30T10:05:00Z",
                    "body": "Found a potential race in lock acquisition."
                },
                {
                    "id": 13,
                    "user": { "login": "outside-reviewer" },
                    "state": "PENDING",
                    "submitted_at": null,
                    "body": "Draft review without a commit"
                }
            ])
            .to_string(),
        )
        .with_links(vec![
            "<{BASE}/repos/example/repo/pulls/392/reviews?per_page=100&page=2>; rel=\"next\"",
        ]),
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100&page=2"),
            json!([
                // Exact duplicate pagination overlap must be deduplicated cleanly.
                {
                    "id": 11,
                    "user": { "login": "outside-reviewer" },
                    "state": "COMMENTED",
                    "commit_id": head,
                    "submitted_at": "2026-12-30T10:05:00Z",
                    "body": "Found a potential race in lock acquisition."
                },
                // Bodyless COMMENTED review (inline comment attached below) should not produce empty body item.
                {
                    "id": 12,
                    "user": { "login": "bot-check[bot]" },
                    "state": "COMMENTED",
                    "commit_id": head,
                    "submitted_at": "2026-12-30T10:06:00Z",
                    "body": ""
                }
            ])
            .to_string(),
        ),
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100"),
            json!([
                {
                    "id": 201,
                    "pull_request_review_id": 12,
                    "user": { "login": "bot-check[bot]" },
                    "body": "Missing bounds check on index.",
                    "path": "src/queue.rs",
                    "line": 42,
                    "original_line": 42,
                    "created_at": "2026-12-30T10:06:00Z",
                    "updated_at": "2026-12-30T10:06:00Z"
                }
            ])
            .to_string(),
        ),
        RawPage::json(
            format!("repos/{REPO}/issues/{PR_NUM}/comments?per_page=100"),
            json!([
                {
                    "id": 301,
                    "user": { "login": "Operator" },
                    "body": "Owner note excluded",
                    "created_at": "2026-12-30T10:07:00Z",
                    "updated_at": "2026-12-30T10:07:00Z"
                },
                {
                    "id": 302,
                    "user": { "login": "community-user" },
                    "body": "Does this handle empty input?",
                    "created_at": "2026-12-30T10:08:00Z",
                    "updated_at": "2026-12-30T10:08:00Z"
                }
            ])
            .to_string(),
        ),
    ];

    let (cli, http) = run_both_transports(pages, &head, &trusted).await;
    let cli_snap = cli.expect("CLI snapshot");
    let http_snap = http.expect("HTTP snapshot");
    assert_eq!(cli_snap, http_snap);
    assert_eq!(cli_snap.ignored_trusted_count, 2);
    assert_eq!(cli_snap.items.len(), 3);
    assert_eq!(
        cli_snap.items[0].kind,
        ExternalFeedbackSourceKind::ReviewBody
    );
    assert_eq!(
        cli_snap.items[0].state,
        Some(ExternalReviewState::Commented)
    );
    assert_eq!(
        cli_snap.items[1].kind,
        ExternalFeedbackSourceKind::InlineReviewComment
    );
    assert_eq!(
        cli_snap.items[1].head_binding,
        FeedbackHeadBinding::ExactCommit {
            commit_id: head.clone()
        }
    );
    assert_eq!(
        cli_snap.items[2].kind,
        ExternalFeedbackSourceKind::ConversationComment
    );
    assert_eq!(
        cli_snap.items[2].head_binding,
        FeedbackHeadBinding::Unpinned
    );
}

#[tokio::test]
async fn edit_past_body_truncation_cap_still_changes_version_and_snapshot_digests() {
    let head = sha('b');
    let trusted = vec![OWNER.to_owned()];
    let prefix = "x".repeat(MAX_EXTERNAL_FEEDBACK_BODY_BYTES + 64);
    let body_v1 = format!("{prefix}-v1");
    let body_v2 = format!("{prefix}-v2");

    let make_pages = |body: &str| {
        vec![
            RawPage::json(
                format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100"),
                "[]",
            ),
            RawPage::json(
                format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100"),
                "[]",
            ),
            RawPage::json(
                format!("repos/{REPO}/issues/{PR_NUM}/comments?per_page=100"),
                json!([{
                    "id": 500,
                    "user": { "login": "outside" },
                    "body": body,
                    "created_at": "2026-12-30T10:00:00Z",
                    "updated_at": "2026-12-30T10:00:00Z"
                }])
                .to_string(),
            ),
        ]
    };

    let (cli1, http1) = run_both_transports(make_pages(&body_v1), &head, &trusted).await;
    let (cli2, http2) = run_both_transports(make_pages(&body_v2), &head, &trusted).await;
    let s1 = cli1.expect("v1");
    let s2 = cli2.expect("v2");
    assert_eq!(s1, http1.unwrap());
    assert_eq!(s2, http2.unwrap());
    assert!(s1.items[0].body_truncated);
    assert!(s2.items[0].body_truncated);
    assert_eq!(s1.items[0].body, s2.items[0].body);
    assert_ne!(s1.items[0].version_digest, s2.items[0].version_digest);
    assert_ne!(s1.snapshot_digest, s2.snapshot_digest);
}

#[tokio::test]
async fn incomplete_comment_bodies_fail_closed_on_both_transports() {
    for endpoint in ["pulls", "issues"] {
        for body in [None, Some(json!(null)), Some(json!(42)), Some(json!("  "))] {
            let mut comment = json!({
                "id": 9,
                "user": {"login": "outside"},
                "created_at": "2026-12-30T10:00:00Z",
                "updated_at": "2026-12-30T10:00:00Z"
            });
            if let Some(value) = body {
                comment["body"] = value;
            }
            let mut pages = vec![RawPage::json(
                format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100"),
                "[]",
            )];
            for kind in ["pulls", "issues"] {
                let rows = if kind == endpoint {
                    json!([comment])
                } else {
                    json!([])
                };
                pages.push(RawPage::json(
                    format!("repos/{REPO}/{kind}/{PR_NUM}/comments?per_page=100"),
                    rows.to_string(),
                ));
            }
            let (cli, http) = run_both_transports(pages, &sha('c'), &[]).await;
            for result in [cli, http] {
                assert!(
                    matches!(result, Err(AdapterError::Malformed { .. })),
                    "{endpoint}: {comment}"
                );
            }
        }
    }
}

#[tokio::test]
async fn fails_closed_on_malformed_login_duplicate_keys_conflicting_ids_and_item_cap() {
    let head = sha('c');
    let trusted = vec![OWNER.to_owned()];

    // 1. Duplicate JSON object keys rejected on both transports.
    let dup_key_pages = vec![RawPage::json(
        format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100"),
        format!(
            r#"[{{"id":1,"id":2,"user":{{"login":"outside"}},"state":"COMMENTED","commit_id":"{head}","submitted_at":"2026-12-30T10:00:00Z","body":"hi"}}]"#
        ),
    )];
    let (c, h) = run_both_transports(dup_key_pages, &head, &trusted).await;
    assert!(matches!(c, Err(AdapterError::Malformed { .. })));
    assert!(matches!(h, Err(AdapterError::Malformed { .. })));

    // 2. Conflicting duplicate conversation comment ID fails closed.
    let conflict_pages = vec![
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100"),
            "[]",
        ),
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100"),
            "[]",
        ),
        RawPage::json(
            format!("repos/{REPO}/issues/{PR_NUM}/comments?per_page=100"),
            json!([
                {
                    "id": 9,
                    "user": { "login": "outside" },
                    "body": "first",
                    "created_at": "2026-12-30T10:00:00Z",
                    "updated_at": "2026-12-30T10:00:00Z"
                },
                {
                    "id": 9,
                    "user": { "login": "outside" },
                    "body": "mutated",
                    "created_at": "2026-12-30T10:00:00Z",
                    "updated_at": "2026-12-30T10:01:00Z"
                }
            ])
            .to_string(),
        ),
    ];
    let (c, h) = run_both_transports(conflict_pages, &head, &trusted).await;
    assert!(matches!(c, Err(AdapterError::Malformed { .. })));
    assert!(matches!(h, Err(AdapterError::Malformed { .. })));

    // 3. Invalid login on trusted/non-trusted row fails closed before filtering.
    let bad_login_pages = vec![
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100"),
            "[]",
        ),
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100"),
            "[]",
        ),
        RawPage::json(
            format!("repos/{REPO}/issues/{PR_NUM}/comments?per_page=100"),
            json!([{
                "id": 10,
                "user": { "login": "../evil" },
                "body": "bad",
                "created_at": "2026-12-30T10:00:00Z",
                "updated_at": "2026-12-30T10:00:00Z"
            }])
            .to_string(),
        ),
    ];
    let (c, h) = run_both_transports(bad_login_pages, &head, &trusted).await;
    assert!(matches!(c, Err(AdapterError::Malformed { .. })));
    assert!(matches!(h, Err(AdapterError::Malformed { .. })));

    // 4. Exceeding MAX_EXTERNAL_FEEDBACK_ITEMS fails closed as incomplete evidence.
    let overflow_rows: Vec<_> = (1..=(MAX_EXTERNAL_FEEDBACK_ITEMS as u64 + 1))
        .map(|id| {
            json!({
                "id": id,
                "user": { "login": "outside" },
                "body": format!("comment {id}"),
                "created_at": "2026-12-30T10:00:00Z",
                "updated_at": "2026-12-30T10:00:00Z"
            })
        })
        .collect();
    let overflow_pages = vec![
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/reviews?per_page=100"),
            "[]",
        ),
        RawPage::json(
            format!("repos/{REPO}/pulls/{PR_NUM}/comments?per_page=100"),
            "[]",
        ),
        RawPage::json(
            format!("repos/{REPO}/issues/{PR_NUM}/comments?per_page=100"),
            serde_json::to_string(&overflow_rows).unwrap(),
        ),
    ];
    let (c, h) = run_both_transports(overflow_pages, &head, &trusted).await;
    assert!(matches!(c, Err(AdapterError::Malformed { .. })));
    assert!(matches!(h, Err(AdapterError::Malformed { .. })));
}

#[tokio::test]
async fn reads_only_regular_committed_blobs() {
    use order_up_adapters::command::TokioCommandRunner;
    use order_up_adapters::git::GitOps;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-q"]);
    std::fs::create_dir(root.join("src")).unwrap();
    std::fs::write(root.join("src/lib.rs"), "original").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("src/lib.rs", root.join("link")).unwrap();
    git(&["add", "."]);
    // A synthetic commit object for the fixture, without invoking commit hooks.
    let tree = git(&["write-tree"]);
    let head = git(&[
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.com",
        "commit-tree",
        &tree,
        "-m",
        "fixture",
    ]);
    std::fs::write(root.join("src/lib.rs"), "modified").unwrap();
    let ops = GitOps::new(std::sync::Arc::new(TokioCommandRunner::new()));
    assert_eq!(
        ops.show_file_at_commit(root, &head, "src/lib.rs", 128)
            .await
            .unwrap()
            .as_deref(),
        Some("original")
    );
    for name in ["src", "link", "missing"] {
        assert_eq!(
            ops.show_file_at_commit(root, &head, name, 128)
                .await
                .unwrap(),
            None
        );
    }
}
