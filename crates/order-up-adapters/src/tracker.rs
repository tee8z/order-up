use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use url::Url;

use crate::error::{AdapterError, AdapterResult};
pub use crate::linear::{LinearBackend, LinearClient as LinearTracker, LinearSettings};

const OPEN_STATUSES: [&str; 3] = ["backlog", "todo", "active"];
const ISSUES_PAGE_LIMIT: usize = 200;
const CREATED_WITH_PAGE_LIMIT: usize = 100;
const MAX_PAGINATION_OFFSET: usize = 10_000;
const MAX_RETRY_AFTER: Duration = Duration::from_secs(5);

/// Project visible to the connected tracker credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Project {
    pub id: i64,
    pub identifier: String,
    #[serde(default)]
    pub name: Option<String>,
}

/// Wait/blocker record attached to a Lific issue.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WaitRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<i64>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub can_clear: Option<bool>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

/// Open question projected from an issue's user waits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Question {
    pub owner: Option<String>,
    pub note: String,
}

/// Tracker issue returned by Lific.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Issue {
    pub id: i64,
    pub identifier: String,
    pub project_id: i64,
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
    pub status: String,
    #[serde(default)]
    pub seq: Option<i64>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub waits: Vec<WaitRecord>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

/// Request payload for creating a backlog issue carrying a creator `source`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateIssueRequest {
    pub project_id: i64,
    pub title: String,
    pub description: String,
    pub source: String,
    pub labels: Vec<String>,
}

/// Issue tracker contract used by order up's controller and intake loops.
///
/// Callers depend on typed variants
/// (`Conflict`, `Unavailable`, `Refused`) rather than provider-specific wording.
#[async_trait]
pub trait Tracker: Send + Sync {
    async fn projects(&self) -> AdapterResult<Vec<Project>>;

    async fn issues(&self) -> AdapterResult<Vec<Issue>>;

    async fn issue(
        &self,
        issue_id: i64,
        allowed_projects: Option<&[Project]>,
    ) -> AdapterResult<Issue>;

    async fn comment(&self, issue_id: i64, text: &str) -> AdapterResult<Value>;

    async fn comments(&self, _issue_id: i64, _limit: usize) -> AdapterResult<Vec<Value>> {
        Ok(Vec::new())
    }

    async fn comments_page(
        &self,
        issue_id: i64,
        limit: usize,
        offset: usize,
    ) -> AdapterResult<Vec<Value>> {
        if offset == 0 {
            self.comments(issue_id, limit).await
        } else {
            Ok(Vec::new())
        }
    }

    async fn update_status(
        &self,
        issue_id: i64,
        expected_seq: i64,
        status: &str,
    ) -> AdapterResult<Issue>;

    async fn edit_issue(
        &self,
        _issue_id: i64,
        _expected_seq: i64,
        _title: &str,
        _description: &str,
    ) -> AdapterResult<Issue> {
        Err(AdapterError::refused(
            None,
            "Editing tasks is not supported by this tracker.",
        ))
    }

    async fn add_user_wait(
        &self,
        _issue_id: i64,
        _user: &str,
        _note: &str,
    ) -> AdapterResult<WaitRecord> {
        Err(AdapterError::refused(
            None,
            "This tracker does not support person blockers.",
        ))
    }

    async fn clear_wait(&self, _issue_id: i64, _wait_id: i64) -> AdapterResult<Value> {
        Err(AdapterError::refused(
            None,
            "Clearing blockers is not supported by this tracker.",
        ))
    }

    fn questions(&self, issue: &Issue) -> Vec<Question> {
        extract_questions(issue)
    }

    async fn create_issue(&self, req: &CreateIssueRequest) -> AdapterResult<Issue>;

    async fn resolve(&self, identifier: &str) -> AdapterResult<Value>;

    async fn link(&self, identifier: &str, other: &str) -> AdapterResult<Value>;

    async fn created_with(
        &self,
        project_id: i64,
        source: &str,
        title: &str,
        marker: &str,
    ) -> AdapterResult<Vec<Issue>>;
}

/// Extract open user questions from an issue's waits (`kind == "user"`).
pub fn extract_questions(issue: &Issue) -> Vec<Question> {
    let mut asked = Vec::new();
    for wait in &issue.waits {
        if wait.kind.as_deref() != Some("user") {
            continue;
        }
        let owner = wait
            .user
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| wait.username.as_deref().filter(|s| !s.is_empty()))
            .map(ToOwned::to_owned);
        let note = wait
            .note
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("A decision is waiting.")
            .to_string();
        asked.push(Question { owner, note });
    }
    asked
}

/// Validate a tracker base URL.
///
/// A bearer token travels on every request, so plain `http://` is refused
/// unless the hostname is loopback (`127.0.0.1`, `::1`, or `localhost`).
pub fn validate_endpoint(raw: &str) -> AdapterResult<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(AdapterError::refused(
            None,
            "Configure the tracker address before starting order up.",
        ));
    }
    let parsed = Url::parse(trimmed).map_err(|_| {
        AdapterError::refused(
            None,
            "The tracker address must be https, or http on this machine for a fixture.",
        )
    })?;
    let host = parsed.host_str().unwrap_or_default();
    let is_loopback = matches!(host, "127.0.0.1" | "::1" | "[::1]" | "localhost");
    match parsed.scheme() {
        "https" if !host.is_empty() => Ok(trimmed.to_string()),
        "http" if is_loopback => Ok(trimmed.to_string()),
        _ => Err(AdapterError::refused(
            None,
            "The tracker address must be https, or http on this machine for a fixture.",
        )),
    }
}

/// Translate an HTTP status code into the semantic tracker error class.
pub fn translate_status(status: u16, retry_after: Option<Duration>) -> AdapterError {
    if status == 409 {
        return AdapterError::conflict(
            Some(status),
            "This task changed. Refresh it before trying again.",
        );
    }
    if status == 408 || status == 429 || status >= 500 {
        return AdapterError::unavailable_status(
            status,
            retry_after,
            format!("The tracker is unavailable (HTTP {status})."),
        );
    }
    AdapterError::refused(
        Some(status),
        format!("The tracker refused the request (HTTP {status})."),
    )
}

/// Configuration for [`LificClient`].
#[derive(Debug, Clone)]
pub struct LificConfig {
    pub base_url: String,
    pub key_file: PathBuf,
    pub request_timeout: Duration,
    /// Number of additional retries for idempotent GET calls on transient failures.
    pub max_get_retries: u32,
    pub retry_base_delay: Duration,
}

impl LificConfig {
    pub fn new(base_url: impl Into<String>, key_file: impl Into<PathBuf>) -> Self {
        Self {
            base_url: base_url.into(),
            key_file: key_file.into(),
            request_timeout: Duration::from_secs(12),
            max_get_retries: 2,
            retry_base_delay: Duration::from_millis(200),
        }
    }
}

/// Lific HTTP client with per-request bearer token reads and bounded GET retries.
#[derive(Debug, Clone)]
pub struct LificClient {
    base_url: String,
    key_file: PathBuf,
    http: reqwest::Client,
    request_timeout: Duration,
    max_get_retries: u32,
    retry_base_delay: Duration,
}

impl LificClient {
    pub fn new(config: LificConfig) -> AdapterResult<Self> {
        let base_url = validate_endpoint(&config.base_url)?;
        let http = reqwest::Client::builder()
            .connect_timeout(config.request_timeout)
            .build()
            .map_err(|err| AdapterError::unavailable(format!("HTTP client setup failed: {err}")))?;
        Ok(Self {
            base_url,
            key_file: config.key_file,
            http,
            request_timeout: config.request_timeout,
            max_get_retries: config.max_get_retries,
            retry_base_delay: config.retry_base_delay,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    async fn read_token(&self) -> AdapterResult<String> {
        let raw = tokio::fs::read_to_string(&self.key_file)
            .await
            .map_err(|err| {
                AdapterError::unavailable(format!(
                    "Could not read tracker key file {}: {err}",
                    self.key_file.display()
                ))
            })?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(AdapterError::refused(
                None,
                "Tracker API key file is empty.",
            ));
        }
        Ok(trimmed.to_string())
    }

    /// Low-level JSON API call (`/api` prefix added automatically).
    ///
    /// Retries ONLY idempotent `GET` requests on transient `Unavailable` or
    /// `Timeout` responses; `POST`/`PUT` mutations fail fast so callers can
    /// explicitly reconcile lost replies via [`Tracker::created_with`].
    pub async fn call<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> AdapterResult<T> {
        let retries = if method == Method::GET {
            self.max_get_retries
        } else {
            0
        };
        let url = format!("{}/api{path}", self.base_url);

        let mut attempt = 0u32;
        loop {
            match self.call_once(&method, &url, body).await {
                Ok(value) => return Ok(value),
                Err(err) if attempt < retries && err.is_retryable() => {
                    let delay = match &err {
                        AdapterError::Unavailable {
                            retry_after: Some(ra),
                            ..
                        } => (*ra).min(MAX_RETRY_AFTER),
                        _ => self
                            .retry_base_delay
                            .saturating_mul(1u32.checked_shl(attempt).unwrap_or(u32::MAX))
                            .min(MAX_RETRY_AFTER),
                    };
                    attempt += 1;
                    tokio::time::sleep(delay).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn call_once<T: serde::de::DeserializeOwned>(
        &self,
        method: &Method,
        url: &str,
        body: Option<&Value>,
    ) -> AdapterResult<T> {
        let token = self.read_token().await?;
        let mut req = self
            .http
            .request(method.clone(), url)
            .timeout(self.request_timeout)
            .bearer_auth(token)
            .header(reqwest::header::CONTENT_TYPE, "application/json");
        if let Some(payload) = body {
            req = req.json(payload);
        }

        let resp = match req.send().await {
            Ok(resp) => resp,
            Err(err) if err.is_timeout() => {
                return Err(AdapterError::Timeout {
                    operation: format!("Lific {method} {url}"),
                    timeout: self.request_timeout,
                });
            }
            Err(_) => {
                return Err(AdapterError::unavailable(
                    "The tracker is unavailable. Your local run history is retained.",
                ));
            }
        };

        let status = resp.status();
        if !status.is_success() {
            if status == reqwest::StatusCode::PAYLOAD_TOO_LARGE
                && *method == Method::GET
                && resp.url().path().ends_with("/comments")
            {
                return if resp.json::<Value>().await.is_ok_and(|body| {
                    body.get("error")
                        .and_then(Value::as_str)
                        .is_some_and(|error| error.contains("so no page can include it"))
                }) {
                    Err(AdapterError::OversizedTrackerComment)
                } else {
                    Err(translate_status(status.as_u16(), None))
                };
            }
            let retry_after = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok())
                .map(Duration::from_secs);
            return Err(translate_status(status.as_u16(), retry_after));
        }

        let bytes = resp.bytes().await.map_err(|_| {
            AdapterError::unavailable(
                "The tracker is unavailable. Your local run history is retained.",
            )
        })?;
        if bytes.iter().all(u8::is_ascii_whitespace) {
            return serde_json::from_value(Value::Null).map_err(|err| {
                AdapterError::malformed(format!("invalid JSON from tracker: {err}"))
            });
        }
        serde_json::from_slice(&bytes)
            .map_err(|err| AdapterError::malformed(format!("invalid JSON from tracker: {err}")))
    }
}

#[async_trait]
impl Tracker for LificClient {
    async fn projects(&self) -> AdapterResult<Vec<Project>> {
        self.call(Method::GET, "/projects", None).await
    }

    async fn issues(&self) -> AdapterResult<Vec<Issue>> {
        let projects = self.projects().await?;
        let mut rows = Vec::new();
        for project in &projects {
            for status in OPEN_STATUSES {
                let mut offset = 0usize;
                loop {
                    let path = format!(
                        "/issues?project_id={}&status={status}&limit={ISSUES_PAGE_LIMIT}&offset={offset}",
                        project.id
                    );
                    let page: Vec<Issue> = self.call(Method::GET, &path, None).await?;
                    let page_len = page.len();
                    rows.extend(page);
                    if page_len < ISSUES_PAGE_LIMIT {
                        break;
                    }
                    offset += page_len;
                    if offset >= MAX_PAGINATION_OFFSET {
                        return Err(AdapterError::refused(
                            None,
                            "Too many open tasks; narrow the inbox before continuing.",
                        ));
                    }
                }
            }
        }
        Ok(rows)
    }

    async fn issue(
        &self,
        issue_id: i64,
        allowed_projects: Option<&[Project]>,
    ) -> AdapterResult<Issue> {
        if issue_id <= 0 {
            return Err(AdapterError::refused(None, "Invalid task"));
        }
        let issue: Issue = self
            .call(Method::GET, &format!("/issues/{issue_id}"), None)
            .await?;
        let owned_projects;
        let visible = match allowed_projects {
            Some(list) => list,
            None => {
                owned_projects = self.projects().await?;
                &owned_projects
            }
        };
        let allowed_ids: HashSet<i64> = visible.iter().map(|p| p.id).collect();
        if !allowed_ids.contains(&issue.project_id) {
            return Err(AdapterError::refused(
                None,
                "This task is outside the connected account's projects",
            ));
        }
        Ok(issue)
    }

    async fn comment(&self, issue_id: i64, text: &str) -> AdapterResult<Value> {
        if issue_id <= 0 {
            return Err(AdapterError::refused(None, "Invalid task"));
        }
        let payload = json!({ "content": text });
        self.call(
            Method::POST,
            &format!("/issues/{issue_id}/comments"),
            Some(&payload),
        )
        .await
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
        if issue_id <= 0 {
            return Err(AdapterError::refused(None, "Invalid task"));
        }
        let capped = limit.clamp(1, 200);
        let mut path = format!("/issues/{issue_id}/comments?order=desc&limit={capped}");
        if offset > 0 {
            path.push_str(&format!("&offset={offset}"));
        }
        self.call(Method::GET, &path, None).await
    }

    async fn update_status(
        &self,
        issue_id: i64,
        expected_seq: i64,
        status: &str,
    ) -> AdapterResult<Issue> {
        if issue_id <= 0 {
            return Err(AdapterError::refused(None, "Invalid task"));
        }
        let payload = json!({
            "expected_seq": expected_seq,
            "status": status,
        });
        self.call(Method::PUT, &format!("/issues/{issue_id}"), Some(&payload))
            .await
    }

    async fn edit_issue(
        &self,
        issue_id: i64,
        expected_seq: i64,
        title: &str,
        description: &str,
    ) -> AdapterResult<Issue> {
        if issue_id <= 0 {
            return Err(AdapterError::refused(None, "Invalid task"));
        }
        let payload = json!({
            "expected_seq": expected_seq,
            "title": title,
            "description": description,
        });
        self.call(Method::PUT, &format!("/issues/{issue_id}"), Some(&payload))
            .await
    }

    async fn add_user_wait(
        &self,
        issue_id: i64,
        user: &str,
        note: &str,
    ) -> AdapterResult<WaitRecord> {
        if issue_id <= 0 || user.trim().is_empty() || note.trim().is_empty() {
            return Err(AdapterError::refused(None, "Invalid person blocker"));
        }
        self.call(
            Method::POST,
            &format!("/issues/{issue_id}/waits"),
            Some(&json!({"user": user, "note": note})),
        )
        .await
    }

    async fn clear_wait(&self, issue_id: i64, wait_id: i64) -> AdapterResult<Value> {
        if issue_id <= 0 || wait_id <= 0 {
            return Err(AdapterError::refused(None, "Invalid blocker"));
        }
        self.call(
            Method::DELETE,
            &format!("/issues/{issue_id}/waits/{wait_id}"),
            None,
        )
        .await
    }

    async fn create_issue(&self, req: &CreateIssueRequest) -> AdapterResult<Issue> {
        let mut payload = json!({
            "project_id": req.project_id,
            "title": req.title,
            "description": req.description,
            "status": "backlog",
            "source": req.source,
        });
        if !req.labels.is_empty() {
            payload["labels"] = json!(req.labels);
        }
        self.call(Method::POST, "/issues", Some(&payload)).await
    }

    async fn resolve(&self, identifier: &str) -> AdapterResult<Value> {
        let encoded = utf8_percent_encode(identifier, NON_ALPHANUMERIC).to_string();
        self.call(Method::GET, &format!("/issues/resolve/{encoded}"), None)
            .await
    }

    async fn link(&self, identifier: &str, other: &str) -> AdapterResult<Value> {
        let payload = json!({
            "source": identifier,
            "target": other,
            "relation_type": "relates_to",
        });
        self.call(Method::POST, "/issues/link", Some(&payload))
            .await
    }

    async fn created_with(
        &self,
        project_id: i64,
        source: &str,
        title: &str,
        marker: &str,
    ) -> AdapterResult<Vec<Issue>> {
        let mut found = Vec::new();
        let mut offset = 0usize;
        loop {
            let path = format!(
                "/issues?project_id={project_id}&limit={CREATED_WITH_PAGE_LIMIT}&offset={offset}"
            );
            let batch: Vec<Issue> = self.call(Method::GET, &path, None).await?;
            if batch.is_empty() {
                return Ok(found);
            }
            for row in &batch {
                let desc = row.description.as_deref().unwrap_or("");
                if row.title == title || (!marker.is_empty() && desc.contains(marker)) {
                    let full: Issue = self
                        .call(Method::GET, &format!("/issues/{}", row.id), None)
                        .await?;
                    if full.source.as_deref() == Some(source) {
                        found.push(full);
                    }
                }
            }
            offset += batch.len();
            if offset >= MAX_PAGINATION_OFFSET {
                return Err(AdapterError::refused(
                    None,
                    "Too many issues in the project to look for a lost creation safely.",
                ));
            }
        }
    }
}

/// Standalone / remote-runtime tracker used when no Lific backend is configured.
///
/// Allows `order-up-server` (Land Queue, Test Health, Paseo UI, and future Buzz/Linear
/// integrations) to run without requiring a Lific server or API key.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopTracker;

#[async_trait]
impl Tracker for NoopTracker {
    async fn projects(&self) -> AdapterResult<Vec<Project>> {
        Ok(Vec::new())
    }

    async fn issues(&self) -> AdapterResult<Vec<Issue>> {
        Ok(Vec::new())
    }

    async fn issue(
        &self,
        issue_id: i64,
        _allowed_projects: Option<&[Project]>,
    ) -> AdapterResult<Issue> {
        Err(AdapterError::refused(
            None,
            format!("No issue tracker configured; cannot load issue #{issue_id}."),
        ))
    }

    async fn comment(&self, _issue_id: i64, _text: &str) -> AdapterResult<Value> {
        Ok(json!({ "noop": true }))
    }

    async fn update_status(
        &self,
        _issue_id: i64,
        _expected_seq: i64,
        _status: &str,
    ) -> AdapterResult<Issue> {
        Err(AdapterError::refused(
            None,
            "No issue tracker configured; status updates are unavailable.",
        ))
    }

    async fn create_issue(&self, _req: &CreateIssueRequest) -> AdapterResult<Issue> {
        Err(AdapterError::refused(
            None,
            "No issue tracker configured; creating issues is unavailable.",
        ))
    }

    async fn resolve(&self, _identifier: &str) -> AdapterResult<Value> {
        Err(AdapterError::refused(
            None,
            "No issue tracker configured; resolving identifiers is unavailable.",
        ))
    }

    async fn link(&self, _identifier: &str, _other: &str) -> AdapterResult<Value> {
        Ok(json!({ "noop": true }))
    }

    async fn created_with(
        &self,
        _project_id: i64,
        _source: &str,
        _title: &str,
        _marker: &str,
    ) -> AdapterResult<Vec<Issue>> {
        Ok(Vec::new())
    }
}
