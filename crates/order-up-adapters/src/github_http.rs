//! Pure-Rust HTTP GitHub client (`reqwest` + `rustls`) implementing [`GitHub`].
//!
//! Designed for rootless / hosted Paseo daemon environments (`runtime = "remote"`)
//! such as Voltage Buzz's `paseo-daemon` image where the `gh` CLI is intentionally
//! absent. A mounted `GITHUB_READ_TOKEN_FILE` supports rotating credentials.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, RANGE, USER_AGENT};
use reqwest::{Client, Method, Response, StatusCode};
use serde_json::{json, Value};
use time::OffsetDateTime;
use tokio::io::AsyncReadExt;
use url::Url;

use crate::error::{bounded_utf8_tail, AdapterError, AdapterResult};
use crate::github::{
    classify_ci_billing, classify_ci_runner_image, extract_step_test_names,
    finalize_landing_rollup_state, fold_landing_checks_page, install_step_regex,
    parse_landing_pr_graphql_page1, parse_pr_ready_state, parse_pr_ref, parse_rfc3339_utc,
    reduce_owner_reviews, test_step_regex, validate_expected_head_sha, validate_pr_lifecycle,
    verify_mark_pr_ready_response, BranchPrMatch, CheckRunSummary, CiFailureReason,
    CommitChecksReport, CreateDraftPrRequest, FlakyTestMatch, GitHub, LandingPrInfo, OpenOrderUpPr,
    OwnerReviewSummary, PrLifecycleReceipt, PrMergeMethod, PullRequestState, PullRequestView,
    RawInlineComment, RequiredCiReport, TestOutcome, BRANCH_PREFIXES,
    LANDING_PR_CONTEXTS_PAGE_GRAPHQL, LANDING_PR_GRAPHQL, LOG_TAIL_BYTES, MARK_PR_READY_GRAPHQL,
    PR_READY_STATE_GRAPHQL, REQUIRED_CHECKS_GRAPHQL,
};

pub const DEFAULT_GITHUB_API_URL: &str = "https://api.github.com";
const MAX_PAGINATION_PAGES: usize = 20;
const MAX_ERROR_BODY_BYTES: usize = 4096;
const MAX_TOKEN_FILE_BYTES: usize = 16 * 1024;

/// Configuration for [`HttpGitHubClient`].
#[derive(Clone)]
pub struct HttpGitHubConfig {
    /// Base URL for GitHub REST API (default `https://api.github.com`).
    pub api_base_url: String,
    /// Optional explicit GraphQL URL (defaults to `{api_base_url}/graphql`).
    pub graphql_url: Option<String>,
    /// Optional Bearer token (`GITHUB_READ_TOKEN`, `GH_TOKEN`, or `GITHUB_TOKEN`).
    pub token: Option<String>,
    /// Read API credential reopened on each read request, including pagination.
    pub read_token_file: Option<PathBuf>,
    /// Read credentials for repositories of specific owners, keyed by lowercase login.
    /// These replace `read_token_file` for the owner. The client refuses writes to the
    /// owner's repositories unless `repository_write_token_files` names them.
    pub owner_read_token_files: BTreeMap<String, PathBuf>,
    /// Write credentials for single repositories, keyed by lowercase `owner/name`.
    pub repository_write_token_files: BTreeMap<String, PathBuf>,
    /// Write API credential reopened on each write request (when `!read_only`).
    pub write_token_file: Option<PathBuf>,
    /// Per-request HTTP timeout.
    pub timeout: Duration,
    /// When `true`, refuse all write methods locally without sending HTTP requests.
    pub read_only: bool,
}

impl std::fmt::Debug for HttpGitHubConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpGitHubConfig")
            .field("api_base_url", &self.api_base_url)
            .field("graphql_url", &self.graphql_url)
            .field("token", &self.token.as_ref().map(|_| "[redacted]"))
            .field("read_token_file", &self.read_token_file.is_some())
            .field(
                "owner_read_token_files",
                &self.owner_read_token_files.keys().collect::<Vec<_>>(),
            )
            .field(
                "repository_write_token_files",
                &self.repository_write_token_files.keys().collect::<Vec<_>>(),
            )
            .field("write_token_file", &self.write_token_file.is_some())
            .field("timeout", &self.timeout)
            .field("read_only", &self.read_only)
            .finish()
    }
}

impl Default for HttpGitHubConfig {
    fn default() -> Self {
        Self {
            api_base_url: DEFAULT_GITHUB_API_URL.to_owned(),
            graphql_url: None,
            token: None,
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(30),
            read_only: false,
        }
    }
}

impl HttpGitHubConfig {
    /// Configured token files take precedence over static credentials:
    /// - `GITHUB_WRITE_TOKEN_FILE` (write requests when writes are enabled)
    /// - `GITHUB_TOKEN_FILE` (shared projected repo-scoped token file)
    /// - `GITHUB_READ_TOKEN_FILE` (read requests; also used for writes when
    ///   `read_only_override == Some(false)` and no explicit write/shared file is set)
    /// - `GITHUB_OWNER_READ_TOKEN_FILES` (`owner=/path,...`: read requests for those owners)
    /// - `GITHUB_REPOSITORY_WRITE_TOKEN_FILES` (`owner/name=/path,...`: write requests there)
    ///
    /// Without a file, use `GITHUB_TOKEN`, `GH_TOKEN`, then `GITHUB_READ_TOKEN`.
    pub fn from_env(read_only_override: Option<bool>) -> Self {
        Self::resolve(read_only_override, |key| std::env::var_os(key))
    }

    fn resolve(
        read_only_override: Option<bool>,
        get: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Self {
        let non_empty = |key: &str| {
            get(key)
                .and_then(|s| s.into_string().ok())
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        };
        let non_empty_path = |key: &str| get(key).filter(|s| !s.is_empty()).map(PathBuf::from);
        let explicit_write_file = non_empty_path("GITHUB_WRITE_TOKEN_FILE");
        let shared_token_file = non_empty_path("GITHUB_TOKEN_FILE");
        let explicit_read_file = non_empty_path("GITHUB_READ_TOKEN_FILE");
        let has_token_file = explicit_write_file.is_some()
            || shared_token_file.is_some()
            || explicit_read_file.is_some();

        let (token, from_read_token) = if has_token_file {
            let default_read_only = explicit_write_file.is_none() && shared_token_file.is_none();
            (None, default_read_only)
        } else if let Some(t) = non_empty("GITHUB_TOKEN") {
            (Some(t), false)
        } else if let Some(t) = non_empty("GH_TOKEN") {
            let matches_read = non_empty("GITHUB_READ_TOKEN").as_deref() == Some(t.as_str());
            (Some(t), matches_read)
        } else if let Some(t) = non_empty("GITHUB_READ_TOKEN") {
            (Some(t), true)
        } else {
            (None, true)
        };
        let read_only = read_only_override.unwrap_or(from_read_token);
        let read_token_file = explicit_read_file
            .clone()
            .or_else(|| shared_token_file.clone())
            .or_else(|| explicit_write_file.clone());
        let write_token_file = if read_only {
            None
        } else {
            explicit_write_file
                .or(shared_token_file)
                .or(explicit_read_file)
        };
        let api_base_url =
            non_empty("GITHUB_API_URL").unwrap_or_else(|| DEFAULT_GITHUB_API_URL.to_owned());
        let token_files = |key: &str| {
            non_empty(key)
                .map(|value| parse_token_files(&value))
                .unwrap_or_default()
        };
        let owner_read_token_files = token_files("GITHUB_OWNER_READ_TOKEN_FILES");
        let repository_write_token_files = if read_only {
            BTreeMap::new()
        } else {
            token_files("GITHUB_REPOSITORY_WRITE_TOKEN_FILES")
        };
        Self {
            api_base_url,
            graphql_url: non_empty("GITHUB_GRAPHQL_URL"),
            token,
            read_token_file,
            owner_read_token_files,
            repository_write_token_files,
            write_token_file,
            timeout: Duration::from_secs(30),
            read_only,
        }
    }
}

/// Pure-Rust GitHub API client requiring no `gh` CLI subprocess.
#[derive(Clone)]
pub struct HttpGitHubClient {
    client: Client,
    api_base_url: String,
    graphql_url: String,
    token: Option<String>,
    read_token_file: Option<PathBuf>,
    owner_read_token_files: BTreeMap<String, PathBuf>,
    repository_write_token_files: BTreeMap<String, PathBuf>,
    write_token_file: Option<PathBuf>,
    timeout: Duration,
    read_only: bool,
}

impl HttpGitHubClient {
    pub fn new(config: HttpGitHubConfig) -> AdapterResult<Self> {
        if let Some(path) = &config.read_token_file {
            if !path.is_absolute() || config.token.is_some() {
                return Err(AdapterError::refused(
                    None,
                    "GITHUB_READ_TOKEN_FILE requires an absolute path and no static API token",
                ));
            }
            if !config.read_only && config.write_token_file.is_none() {
                return Err(AdapterError::refused(
                    None,
                    "GITHUB_READ_TOKEN_FILE requires a read-only API client or an explicit write_token_file",
                ));
            }
        }
        for (owner, path) in &config.owner_read_token_files {
            if !valid_owner(owner) || !path.is_absolute() || config.read_token_file.is_none() {
                return Err(AdapterError::refused(
                    None,
                    "GITHUB_OWNER_READ_TOKEN_FILES requires GITHUB_READ_TOKEN_FILE and unique owner=/absolute/path entries",
                ));
            }
        }
        for (repository, path) in &config.repository_write_token_files {
            let known_owner = repository.split_once('/').is_some_and(|(owner, name)| {
                config.owner_read_token_files.contains_key(owner)
                    && !name.is_empty()
                    && !name.contains('/')
            });
            if config.read_only || !known_owner || !path.is_absolute() {
                return Err(AdapterError::refused(
                    None,
                    "GITHUB_REPOSITORY_WRITE_TOKEN_FILES requires a write-enabled API client, unique owner/name=/absolute/path entries and a GITHUB_OWNER_READ_TOKEN_FILES entry for each owner",
                ));
            }
        }
        if let Some(path) = &config.write_token_file {
            if config.read_only || !path.is_absolute() || config.token.is_some() {
                return Err(AdapterError::refused(
                    None,
                    "GITHUB_WRITE_TOKEN_FILE requires an absolute path, write-enabled API client, and no static API token",
                ));
            }
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        headers.insert(USER_AGENT, HeaderValue::from_static("order-up"));
        headers.insert(
            "X-GitHub-Api-Version",
            HeaderValue::from_static("2022-11-28"),
        );

        let client = Client::builder()
            .default_headers(headers)
            .timeout(config.timeout)
            .build()
            .map_err(|e| AdapterError::unavailable(format!("build GitHub HTTP client: {e}")))?;

        let api_base_url = config.api_base_url.trim_end_matches('/').to_owned();
        let graphql_url = config
            .graphql_url
            .map(|u| u.trim_end_matches('/').to_owned())
            .unwrap_or_else(|| format!("{api_base_url}/graphql"));

        Ok(Self {
            client,
            api_base_url,
            graphql_url,
            token: config.token.filter(|t| !t.trim().is_empty()),
            read_token_file: config.read_token_file,
            owner_read_token_files: config.owner_read_token_files,
            repository_write_token_files: config.repository_write_token_files,
            write_token_file: config.write_token_file,
            timeout: config.timeout,
            read_only: config.read_only,
        })
    }

    pub fn from_env(read_only_override: Option<bool>) -> AdapterResult<Self> {
        Self::new(HttpGitHubConfig::from_env(read_only_override))
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn require_write(&self, repository: &str, operation: &str) -> AdapterResult<()> {
        if self.is_read_only_for(repository) {
            return Err(AdapterError::refused(
                Some(403),
                format!(
                    "GitHub HTTP client is configured read-only for {repository}; cannot {operation}. \
                     Delegate GitHub writes to a remote Sandbox."
                ),
            ));
        }
        Ok(())
    }

    /// Repository named in a REST path such as `repos/{owner}/{name}/...`.
    fn path_repository(path: &str) -> Option<&str> {
        let path = path.trim_start_matches('/').strip_prefix("repos/")?;
        let name = path.find('/')? + 1;
        let end = path[name..]
            .find(['/', '?'])
            .map_or(path.len(), |end| name + end);
        Some(&path[..end])
    }

    fn owner_read_token_file(&self, repository: Option<&str>) -> Option<&PathBuf> {
        let owner = repository?.split('/').next()?;
        self.owner_read_token_files.get(&owner.to_ascii_lowercase())
    }

    /// Select one credential file. Never use another owner's file as a fallback.
    fn token_file(
        &self,
        repository: Option<&str>,
        is_write: bool,
    ) -> (Option<&Path>, &'static str) {
        let owner_file = self.owner_read_token_file(repository);
        let (file, label) = match (is_write, owner_file) {
            (true, Some(_)) => (
                repository.and_then(|name| {
                    self.repository_write_token_files
                        .get(&name.to_ascii_lowercase())
                }),
                "GITHUB_REPOSITORY_WRITE_TOKEN_FILES",
            ),
            (true, None) => (self.write_token_file.as_ref(), "GITHUB_WRITE_TOKEN_FILE"),
            (false, Some(path)) => (Some(path), "GITHUB_OWNER_READ_TOKEN_FILES"),
            (false, None) => (self.read_token_file.as_ref(), "GITHUB_READ_TOKEN_FILE"),
        };
        (file.map(PathBuf::as_path), label)
    }

    fn endpoint_url(&self, path: &str) -> String {
        let trimmed = path.trim_start_matches('/');
        format!("{}/{trimmed}", self.api_base_url)
    }

    async fn send_request(
        &self,
        method: Method,
        url: &str,
        repository: Option<&str>,
        extra_range: Option<&str>,
    ) -> AdapterResult<Response> {
        self.send_request_inner(method, url, repository, None, extra_range, false)
            .await
    }

    async fn send_write_request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> AdapterResult<Response> {
        let url = self.endpoint_url(path);
        self.send_request_inner(method, &url, Self::path_repository(path), body, None, true)
            .await
    }

    async fn send_request_inner(
        &self,
        method: Method,
        url: &str,
        repository: Option<&str>,
        body: Option<Value>,
        extra_range: Option<&str>,
        is_write: bool,
    ) -> AdapterResult<Response> {
        let (token_file, label) = self.token_file(repository, is_write);
        let token = match token_file {
            Some(path) => Some(read_token(path, label).await?),
            None => self.token.clone(),
        };
        let resp = self
            .send_once(
                method.clone(),
                url,
                body.as_ref(),
                extra_range,
                token.as_deref(),
            )
            .await?;
        // A projected token can rotate while a request is in flight. Re-read it once
        // after a 401 and retry only with a different token; never fall back to env.
        if resp.status() == StatusCode::UNAUTHORIZED {
            if let (Some(path), Some(used)) = (token_file, token.as_deref()) {
                if let Ok(fresh) = read_token(path, label).await {
                    if fresh != used {
                        let retry = self
                            .send_once(method, url, body.as_ref(), extra_range, Some(&fresh))
                            .await?;
                        return check_response_status(retry).await;
                    }
                }
            }
        }
        check_response_status(resp).await
    }

    async fn send_once(
        &self,
        method: Method,
        url: &str,
        body: Option<&Value>,
        extra_range: Option<&str>,
        token: Option<&str>,
    ) -> AdapterResult<Response> {
        let mut req = self.client.request(method, url);
        if let Some(token) = token {
            req = req.bearer_auth(token);
        }
        if let Some(range) = extra_range {
            req = req.header(RANGE, range);
        }
        if let Some(payload) = body {
            req = req.json(payload);
        }
        req.send().await.map_err(|err| {
            if err.is_timeout() {
                AdapterError::Timeout {
                    operation: format!("GitHub HTTP {url}"),
                    timeout: self.timeout,
                }
            } else {
                AdapterError::unavailable(format!("GitHub HTTP request failed: {err}"))
            }
        })
    }

    async fn get_json(&self, path: &str) -> AdapterResult<Value> {
        let url = self.endpoint_url(path);
        let resp = self
            .send_request(Method::GET, &url, Self::path_repository(path), None)
            .await?;
        resp.json::<Value>()
            .await
            .map_err(|e| AdapterError::malformed(format!("invalid JSON from GitHub: {e}")))
    }

    async fn get_paginated_array(&self, path: &str) -> AdapterResult<Vec<Value>> {
        // GitHub's next links name the repository by ID, so keep the first page's repository.
        let repository = Self::path_repository(path);
        let mut next_url = Some(self.endpoint_url(path));
        let mut all = Vec::new();
        for _ in 0..MAX_PAGINATION_PAGES {
            let Some(url) = next_url.take() else {
                break;
            };
            let resp = self
                .send_request(Method::GET, &url, repository, None)
                .await?;
            let link_next = parse_next_link_from_headers(resp.headers(), &self.api_base_url)?;
            let page: Value = resp
                .json()
                .await
                .map_err(|e| AdapterError::malformed(format!("invalid JSON from GitHub: {e}")))?;
            let Value::Array(arr) = page else {
                return Err(AdapterError::malformed(
                    "GitHub paginated endpoint returned non-array",
                ));
            };
            all.extend(arr);
            next_url = link_next;
        }
        if next_url.is_some() {
            return Err(AdapterError::malformed(
                "GitHub pagination exceeded page cap",
            ));
        }
        Ok(all)
    }

    async fn get_paginated_array_strict(&self, path: &str) -> AdapterResult<Vec<Value>> {
        let repository = Self::path_repository(path);
        let mut next_url = Some(self.endpoint_url(path));
        let mut all = Vec::new();
        for _ in 0..MAX_PAGINATION_PAGES {
            let Some(url) = next_url.take() else {
                break;
            };
            let resp = self
                .send_request(Method::GET, &url, repository, None)
                .await?;
            let link_next = parse_next_link_from_headers(resp.headers(), &self.api_base_url)?;
            let raw = resp
                .text()
                .await
                .map_err(|_| AdapterError::malformed("Invalid JSON response body from GitHub"))?;
            let page = order_up_core::expediter::parse_json_no_duplicate_keys(&raw)
                .map_err(|_| AdapterError::malformed("Invalid owner review JSON from GitHub"))?;
            let Value::Array(arr) = page else {
                return Err(AdapterError::malformed(
                    "GitHub paginated endpoint returned non-array",
                ));
            };
            all.extend(arr);
            next_url = link_next;
        }
        if next_url.is_some() {
            return Err(AdapterError::malformed(
                "GitHub pagination exceeded page cap",
            ));
        }
        Ok(all)
    }

    async fn get_paginated_field(&self, path: &str, field: &str) -> AdapterResult<Vec<Value>> {
        // GitHub's next links name the repository by ID, so keep the first page's repository.
        let repository = Self::path_repository(path);
        let mut next_url = Some(self.endpoint_url(path));
        let mut all = Vec::new();
        for _ in 0..MAX_PAGINATION_PAGES {
            let Some(url) = next_url.take() else {
                break;
            };
            let resp = self
                .send_request(Method::GET, &url, repository, None)
                .await?;
            let link_next = parse_next_link_from_headers(resp.headers(), &self.api_base_url)?;
            let mut page: Value = resp
                .json()
                .await
                .map_err(|e| AdapterError::malformed(format!("invalid JSON from GitHub: {e}")))?;
            let Some(Value::Array(arr)) = page.as_object_mut().and_then(|obj| obj.remove(field))
            else {
                return Err(AdapterError::malformed(format!(
                    "GitHub paginated object missing array field `{field}`"
                )));
            };
            all.extend(arr);
            next_url = link_next;
        }
        if next_url.is_some() {
            return Err(AdapterError::malformed(
                "GitHub pagination exceeded page cap",
            ));
        }
        Ok(all)
    }

    async fn graphql(
        &self,
        repository: &str,
        query: &str,
        variables: Value,
    ) -> AdapterResult<Value> {
        self.graphql_inner(repository, query, variables, false)
            .await
    }

    async fn graphql_write(
        &self,
        repository: &str,
        query: &str,
        variables: Value,
    ) -> AdapterResult<Value> {
        self.graphql_inner(repository, query, variables, true).await
    }

    async fn graphql_inner(
        &self,
        repository: &str,
        query: &str,
        variables: Value,
        is_write: bool,
    ) -> AdapterResult<Value> {
        let payload = json!({
            "query": query,
            "variables": variables,
        });
        let resp = self
            .send_request_inner(
                Method::POST,
                &self.graphql_url,
                Some(repository),
                Some(payload),
                None,
                is_write,
            )
            .await?;
        let raw = resp
            .text()
            .await
            .map_err(|_| AdapterError::malformed("Invalid GraphQL response body from GitHub"))?;
        let body = order_up_core::expediter::parse_json_no_duplicate_keys(&raw)
            .map_err(|_| AdapterError::malformed("Invalid GraphQL JSON from GitHub"))?;
        if let Some(errors) = body.get("errors").and_then(Value::as_array) {
            if !errors.is_empty() && body.get("data").map(Value::is_null).unwrap_or(true) {
                let msg = errors
                    .iter()
                    .filter_map(|e| e.get("message").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("; ");
                return Err(AdapterError::refused(
                    None,
                    format!("GitHub GraphQL error: {msg}"),
                ));
            }
        }
        Ok(body)
    }

    async fn log_tail(&self, path: &str) -> AdapterResult<Vec<u8>> {
        let url = self.endpoint_url(path);
        let range = format!("bytes=-{LOG_TAIL_BYTES}");
        let mut resp = self
            .send_request(Method::GET, &url, Self::path_repository(path), Some(&range))
            .await?;
        let mut tail: VecDeque<u8> = VecDeque::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| AdapterError::unavailable(format!("read GitHub log tail: {e}")))?
        {
            if chunk.len() >= LOG_TAIL_BYTES {
                tail.clear();
                tail.extend(&chunk[chunk.len() - LOG_TAIL_BYTES..]);
            } else {
                let overflow = tail
                    .len()
                    .saturating_add(chunk.len())
                    .saturating_sub(LOG_TAIL_BYTES);
                if overflow > 0 {
                    tail.drain(..overflow);
                }
                tail.extend(chunk.as_ref());
            }
        }
        let (a, b) = tail.as_slices();
        let mut out = Vec::with_capacity(tail.len());
        out.extend_from_slice(a);
        out.extend_from_slice(b);
        Ok(out)
    }

    async fn attempt_job(
        &self,
        repository: &str,
        workflow: u64,
        attempt: u64,
        name: &str,
        head: &str,
        conclusion: &str,
    ) -> AdapterResult<Option<Value>> {
        let path = format!(
            "repos/{repository}/actions/runs/{workflow}/attempts/{attempt}/jobs?per_page=100"
        );
        let all_jobs = self.get_paginated_field(&path, "jobs").await?;
        let matching: Vec<Value> = all_jobs
            .into_iter()
            .filter(|j| j.get("name").and_then(Value::as_str) == Some(name))
            .collect();
        if matching.len() != 1 {
            return Ok(None);
        }
        let job = matching.into_iter().next().expect("one job");
        let ok = job.get("name").and_then(Value::as_str) == Some(name)
            && job.get("head_sha").and_then(Value::as_str) == Some(head)
            && job.get("run_id").and_then(Value::as_u64) == Some(workflow)
            && job.get("run_attempt").and_then(Value::as_u64) == Some(attempt)
            && job.get("status").and_then(Value::as_str) == Some("completed")
            && job.get("conclusion").and_then(Value::as_str) == Some(conclusion);
        Ok(if ok { Some(job) } else { None })
    }
}

async fn check_response_status(mut resp: Response) -> AdapterResult<Response> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let code = status.as_u16();
    let retry_after = resp
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(Duration::from_secs);
    let rate_limit_remaining_zero = resp
        .headers()
        .get("x-ratelimit-remaining")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        == Some("0");
    let rate_limit_reset = resp
        .headers()
        .get("x-ratelimit-reset")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok())
        .map(|reset_ts| {
            let now = OffsetDateTime::now_utc().unix_timestamp();
            Duration::from_secs(reset_ts.saturating_sub(now).clamp(1, 300) as u64)
        });
    let mut body = Vec::new();
    while body.len() < MAX_ERROR_BODY_BYTES {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let take = (MAX_ERROR_BODY_BYTES - body.len()).min(chunk.len());
                body.extend_from_slice(&chunk[..take]);
            }
            _ => break,
        }
    }
    let snippet = bounded_utf8_tail(&body, MAX_ERROR_BODY_BYTES);
    let msg = if snippet.is_empty() {
        format!("GitHub HTTP {code}")
    } else {
        format!("GitHub HTTP {code}: {snippet}")
    };
    let is_rate_limited_403 = status == StatusCode::FORBIDDEN
        && (rate_limit_remaining_zero
            || retry_after.is_some()
            || snippet.to_ascii_lowercase().contains("rate limit"));
    if is_rate_limited_403 {
        return Err(AdapterError::unavailable_status(
            code,
            retry_after.or(rate_limit_reset),
            msg,
        ));
    }
    match status {
        StatusCode::CONFLICT | StatusCode::UNPROCESSABLE_ENTITY => {
            Err(AdapterError::conflict(Some(code), msg))
        }
        StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT => {
            Err(AdapterError::unavailable_status(code, retry_after, msg))
        }
        s if s.is_server_error() => Err(AdapterError::unavailable_status(code, retry_after, msg)),
        _ => Err(AdapterError::refused(Some(code), msg)),
    }
}

/// Extract RFC 5988 `rel="next"` URL from a GitHub `Link` header while ensuring
/// the pagination target stays on the configured API origin without userinfo
/// (prevents credential leaks and silent truncation on cross-origin links).
fn parse_next_link_from_headers(
    headers: &reqwest::header::HeaderMap,
    expected_base: &str,
) -> AdapterResult<Option<String>> {
    let mut found: Option<String> = None;
    for value in headers.get_all(reqwest::header::LINK) {
        let raw = value
            .to_str()
            .map_err(|_| AdapterError::malformed("Unreadable GitHub Link pagination header"))?;
        if let Some(candidate) = parse_next_link(raw, expected_base)? {
            if let Some(prev) = &found {
                if prev != &candidate {
                    return Err(AdapterError::malformed(
                        "Conflicting GitHub Link rel=next headers",
                    ));
                }
            } else {
                found = Some(candidate);
            }
        }
    }
    Ok(found)
}

fn parse_next_link(header: &str, expected_base: &str) -> AdapterResult<Option<String>> {
    let base_url = Url::parse(expected_base)
        .map_err(|e| AdapterError::refused(None, format!("invalid GitHub API base URL: {e}")))?;
    let mut found: Option<String> = None;
    for part in header.split(',') {
        let mut segments = part.split(';').map(str::trim);
        let Some(raw_url) = segments.next() else {
            continue;
        };
        let is_next = segments.any(|seg| {
            seg.split_once('=')
                .filter(|(k, _)| k.trim().eq_ignore_ascii_case("rel"))
                .map(|(_, val)| {
                    val.trim()
                        .trim_matches('"')
                        .split_whitespace()
                        .any(|t| t.eq_ignore_ascii_case("next"))
                })
                .unwrap_or(false)
        });
        if !is_next {
            continue;
        }
        let Some(candidate) = raw_url.strip_prefix('<').and_then(|s| s.strip_suffix('>')) else {
            return Err(AdapterError::malformed(
                "Malformed GitHub Link rel=next header",
            ));
        };
        let parsed = Url::parse(candidate)
            .map_err(|_| AdapterError::malformed("Invalid URL in GitHub Link rel=next header"))?;
        if parsed.scheme() != base_url.scheme()
            || parsed.host_str() != base_url.host_str()
            || parsed.port_or_known_default() != base_url.port_or_known_default()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
        {
            return Err(AdapterError::refused(
                None,
                "Refused cross-origin or credentialed GitHub pagination link",
            ));
        }
        let next_str = parsed.to_string();
        if let Some(prev) = &found {
            if prev != &next_str {
                return Err(AdapterError::malformed(
                    "Conflicting GitHub Link rel=next headers",
                ));
            }
        } else {
            found = Some(next_str);
        }
    }
    Ok(found)
}

fn rest_pr_state(pr: &Value) -> AdapterResult<PullRequestState> {
    if pr.get("merged_at").and_then(Value::as_str).is_some()
        || pr.get("merged").and_then(Value::as_bool) == Some(true)
    {
        return Ok(PullRequestState::Merged);
    }
    match pr
        .get("state")
        .and_then(Value::as_str)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("open") => Ok(PullRequestState::Open),
        Some("closed") => Ok(PullRequestState::Closed),
        Some("merged") => Ok(PullRequestState::Merged),
        _ => Err(AdapterError::malformed(
            "Unexpected pull request identity or state",
        )),
    }
}

#[async_trait]
impl GitHub for HttpGitHubClient {
    fn is_read_only_for(&self, repository: &str) -> bool {
        self.read_only
            || (self.owner_read_token_file(Some(repository)).is_some()
                && !self
                    .repository_write_token_files
                    .contains_key(&repository.to_ascii_lowercase()))
    }

    async fn view_pr(&self, url: &str) -> AdapterResult<PullRequestView> {
        let pr = parse_pr_ref(url)?;
        let raw = self
            .get_json(&format!("repos/{}/pulls/{}", pr.repo().path(), pr.number()))
            .await?;

        let remote_url = raw
            .get("html_url")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("Unexpected pull request identity or state"))?;
        if !remote_url.eq_ignore_ascii_case(url.trim_end_matches('/')) {
            return Err(AdapterError::malformed(
                "Unexpected pull request identity or state",
            ));
        }
        let state = rest_pr_state(&raw)?;
        let head_ref_oid = raw
            .pointer("/head/sha")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("Missing pull request head sha"))?
            .to_owned();
        let parse_opt = |key: &str| -> AdapterResult<Option<OffsetDateTime>> {
            match raw.get(key) {
                Some(Value::String(s)) if !s.is_empty() => Ok(Some(parse_rfc3339_utc(s)?)),
                Some(Value::Null) | Some(Value::String(_)) | None => Ok(None),
                _ => Err(AdapterError::malformed(format!(
                    "Invalid timestamp field `{key}`"
                ))),
            }
        };
        let created_at = parse_opt("created_at")?;
        let merged_at = parse_opt("merged_at")?;
        let closed_at = parse_opt("closed_at")?;

        if state != PullRequestState::Open {
            let opened = created_at
                .ok_or_else(|| AdapterError::malformed("Invalid GitHub lifecycle timestamps"))?;
            let finished = match state {
                PullRequestState::Merged => merged_at,
                PullRequestState::Closed => closed_at,
                PullRequestState::Open => unreachable!(),
            }
            .ok_or_else(|| AdapterError::malformed("Invalid GitHub lifecycle timestamps"))?;
            if finished < opened {
                return Err(AdapterError::malformed(
                    "Invalid GitHub lifecycle timestamps",
                ));
            }
        }

        Ok(PullRequestView {
            url: remote_url.to_owned(),
            state,
            created_at,
            merged_at,
            closed_at,
            head_ref_oid,
        })
    }

    async fn fetch_pr_lifecycle(
        &self,
        repository: &str,
        number: u64,
        observed_at: OffsetDateTime,
    ) -> AdapterResult<PrLifecycleReceipt> {
        let raw = self
            .get_json(&format!("repos/{repository}/pulls/{number}"))
            .await?;
        validate_pr_lifecycle(repository, number, &raw, observed_at)
    }

    async fn find_branch_pr(
        &self,
        repository: &str,
        base_ref: &str,
        branch: &str,
        head: &str,
    ) -> AdapterResult<Option<BranchPrMatch>> {
        let (owner, _) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::refused(None, "Invalid repository slug"))?;
        let head_param = format!("{owner}:{branch}");
        let encoded_head = utf8_percent_encode(&head_param, NON_ALPHANUMERIC);
        let arr = self
            .get_paginated_array(&format!(
                "repos/{repository}/pulls?state=all&head={encoded_head}&per_page=100"
            ))
            .await?;
        let matches: Vec<&Value> = arr
            .iter()
            .filter(|pr| {
                let same_repo = pr
                    .pointer("/head/repo/full_name")
                    .and_then(Value::as_str)
                    .is_some_and(|full| full.eq_ignore_ascii_case(repository));
                let same_ref = pr.pointer("/head/ref").and_then(Value::as_str) == Some(branch);
                same_repo && same_ref
            })
            .collect();
        if matches.is_empty() {
            return Ok(None);
        }
        if matches.len() != 1 {
            return Err(AdapterError::conflict(
                None,
                "Inspect the existing order up branch and pull request before publishing.",
            ));
        }
        let pr = matches[0];
        let number = pr.get("number").and_then(Value::as_u64).unwrap_or(0);
        let state = rest_pr_state(pr).map_err(|_| {
            AdapterError::conflict(
                None,
                "Inspect the existing order up branch and pull request before publishing.",
            )
        })?;
        if pr.pointer("/head/sha").and_then(Value::as_str) != Some(head)
            || pr.pointer("/base/ref").and_then(Value::as_str) != Some(base_ref)
            || number < 1
        {
            return Err(AdapterError::conflict(
                None,
                "Inspect the existing order up branch and pull request before publishing.",
            ));
        }
        Ok(Some(BranchPrMatch {
            url: format!("https://github.com/{repository}/pull/{number}"),
            number,
            state,
        }))
    }

    async fn list_open_order_up_prs(&self, repository: &str) -> AdapterResult<Vec<OpenOrderUpPr>> {
        let pulls = self
            .get_paginated_array(&format!("repos/{repository}/pulls?state=open&per_page=100"))
            .await?;
        let mut results = Vec::new();
        for pr in pulls {
            let Some(head_ref) = pr.pointer("/head/ref").and_then(Value::as_str) else {
                continue;
            };
            if !BRANCH_PREFIXES.iter().any(|p| head_ref.starts_with(p)) {
                continue;
            }
            let Some(origin) = pr.pointer("/head/repo/full_name").and_then(Value::as_str) else {
                continue;
            };
            if !origin.eq_ignore_ascii_case(repository) {
                continue;
            }
            let head_sha = pr
                .pointer("/head/sha")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    AdapterError::malformed("Incomplete GitHub pull request identity")
                })?;
            let base_ref = pr
                .pointer("/base/ref")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    AdapterError::malformed("Incomplete GitHub pull request identity")
                })?;
            let number = pr
                .get("number")
                .and_then(Value::as_u64)
                .filter(|n| *n >= 1)
                .ok_or_else(|| {
                    AdapterError::malformed("Incomplete GitHub pull request identity")
                })?;
            results.push(OpenOrderUpPr {
                repository: repository.to_owned(),
                head_ref: head_ref.to_owned(),
                head_sha: head_sha.to_owned(),
                base_ref: base_ref.to_owned(),
                number,
            });
        }
        Ok(results)
    }

    async fn create_draft_pr(&self, req: &CreateDraftPrRequest) -> AdapterResult<String> {
        self.require_write(&req.repository, "create draft pull request")?;
        let body = std::fs::read_to_string(&req.body_file)?;
        let resp = self
            .send_write_request(
                Method::POST,
                &format!("repos/{}/pulls", req.repository),
                Some(json!({
                    "title": req.title,
                    "head": req.head_branch,
                    "base": req.base_branch,
                    "body": body,
                    "draft": true,
                })),
            )
            .await?;
        let parsed: Value = resp
            .json()
            .await
            .map_err(|e| AdapterError::malformed(format!("invalid PR create JSON: {e}")))?;
        let url = parsed
            .get("html_url")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::malformed("PR create response missing html_url"))?
            .to_owned();
        parse_pr_ref(&url)?;
        Ok(url)
    }

    async fn set_commit_status(
        &self,
        repository: &str,
        head: &str,
        state: &str,
        context: &str,
        description: &str,
    ) -> AdapterResult<()> {
        self.require_write(repository, "set commit status")?;
        self.send_write_request(
            Method::POST,
            &format!("repos/{repository}/statuses/{head}"),
            Some(json!({
                "state": state,
                "context": context,
                "description": description,
            })),
        )
        .await?;
        Ok(())
    }

    async fn required_ci_checks(
        &self,
        repository: &str,
        number: u64,
        head: &str,
    ) -> AdapterResult<RequiredCiReport> {
        let (owner, repo) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::refused(None, "Invalid repository slug"))?;

        let mut cursor: Option<String> = None;
        let mut seen_by_id: BTreeMap<u64, crate::github::ObservedCheckRunNode> = BTreeMap::new();
        let mut by_name: BTreeMap<String, BTreeMap<u64, CheckRunSummary>> = BTreeMap::new();

        let mut hit_page_cap = true;
        for _ in 0..MAX_PAGINATION_PAGES {
            let vars = json!({
                "owner": owner,
                "repo": repo,
                "number": number,
                "endCursor": cursor,
            });
            let page = self
                .graphql(repository, REQUIRED_CHECKS_GRAPHQL, vars)
                .await?;
            if crate::github::graphql_response_has_errors(&page) {
                return Err(AdapterError::malformed(
                    "Incomplete GraphQL required-check response from GitHub",
                ));
            }
            let pr = page
                .pointer("/data/repository/pullRequest")
                .filter(|v| v.is_object())
                .ok_or_else(|| {
                    AdapterError::malformed("Missing pullRequest in GraphQL response")
                })?;
            crate::github::validate_required_checks_pr_identity(pr, repository, number)?;
            if pr.get("state").and_then(Value::as_str) != Some("OPEN")
                || pr.get("headRefOid").and_then(Value::as_str) != Some(head)
            {
                return Ok(RequiredCiReport::default());
            }
            let commit_nodes = pr
                .pointer("/commits/nodes")
                .and_then(Value::as_array)
                .ok_or_else(|| AdapterError::malformed("PR commit unavailable"))?;
            if commit_nodes.len() != 1 {
                return Err(AdapterError::malformed("PR commit unavailable"));
            }
            let commit = commit_nodes[0]
                .get("commit")
                .ok_or_else(|| AdapterError::malformed("PR commit unavailable"))?;
            if commit.get("oid").and_then(Value::as_str) != Some(head) {
                return Err(AdapterError::conflict(
                    None,
                    "PR check results are still changing",
                ));
            }
            let Some(rollup) = commit.get("statusCheckRollup").filter(|v| !v.is_null()) else {
                return Ok(RequiredCiReport::default());
            };
            let contexts = rollup
                .get("contexts")
                .ok_or_else(|| AdapterError::malformed("Missing statusCheckRollup contexts"))?;
            let nodes = contexts
                .get("nodes")
                .and_then(Value::as_array)
                .ok_or_else(|| AdapterError::malformed("Missing statusCheckRollup nodes"))?;

            for node in nodes {
                let Some(observed) = crate::github::parse_required_check_node(node)? else {
                    continue;
                };
                crate::github::insert_required_check_node(&mut seen_by_id, &mut by_name, observed)?;
            }

            let has_next = contexts
                .pointer("/pageInfo/hasNextPage")
                .and_then(Value::as_bool)
                .ok_or_else(|| {
                    AdapterError::malformed(
                        "Missing or invalid GitHub check pagination hasNextPage",
                    )
                })?;
            if !has_next {
                hit_page_cap = false;
                break;
            }
            let following = contexts
                .pointer("/pageInfo/endCursor")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
            match following {
                Some(next) if cursor.as_deref() != Some(next.as_str()) => cursor = Some(next),
                _ => {
                    return Err(AdapterError::malformed(
                        "Incomplete GitHub check pagination",
                    ));
                }
            }
        }
        if hit_page_cap {
            return Err(AdapterError::malformed(
                "GitHub check pagination exceeded page cap",
            ));
        }

        let mut single_job_failures = Vec::new();
        let mut groups = BTreeMap::new();
        for (name, job_map) in by_name {
            let jobs: Vec<CheckRunSummary> = job_map.into_values().collect();
            if jobs.len() == 1
                && jobs[0].status == "COMPLETED"
                && jobs[0].conclusion.as_deref() == Some("FAILURE")
            {
                single_job_failures.push(jobs[0].clone());
            }
            groups.insert(name, jobs);
        }

        Ok(RequiredCiReport {
            single_job_failures,
            groups,
        })
    }

    async fn diagnose_ci_failure(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Option<CiFailureReason>> {
        let prefix = format!("https://github.com/{repository}/actions/runs/");
        if !check
            .details_url
            .to_ascii_lowercase()
            .starts_with(&prefix.to_ascii_lowercase())
        {
            return Ok(None);
        }
        let rest = &check.details_url[prefix.len()..];
        let Some((run_id_str, job_id_str)) = rest.split_once("/job/") else {
            return Ok(None);
        };
        let (Ok(run_id), Ok(job_id)) = (run_id_str.parse::<u64>(), job_id_str.parse::<u64>())
        else {
            return Ok(None);
        };

        let endpoint = format!("repos/{repository}/actions/jobs/{job_id}");
        let job = self.get_json(&endpoint).await?;

        let expected_check_run_url = format!(
            "{}/repos/{repository}/check-runs/{}",
            self.api_base_url, check.database_id
        );
        let check_run_url = job
            .get("check_run_url")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if job.get("head_sha").and_then(Value::as_str) != Some(head)
            || job.get("status").and_then(Value::as_str) != Some("completed")
            || job.get("conclusion").and_then(Value::as_str) != Some("failure")
            || job.get("run_id").and_then(Value::as_u64) != Some(run_id)
            || job.get("id").and_then(Value::as_u64) != Some(job_id)
            || !check_run_url.eq_ignore_ascii_case(&expected_check_run_url)
        {
            return Err(AdapterError::conflict(
                None,
                "GitHub job identity changed during CI observation",
            ));
        }

        let steps = job
            .get("steps")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::malformed("GitHub job steps unavailable"))?;

        if steps.is_empty() {
            let annotations = self
                .get_paginated_array(&format!(
                    "repos/{repository}/check-runs/{}/annotations?per_page=100",
                    check.database_id
                ))
                .await?;
            let mut jsonl = String::new();
            for ann in annotations {
                if ann.get("path").and_then(Value::as_str) == Some(".github")
                    && ann.get("annotation_level").and_then(Value::as_str) == Some("failure")
                {
                    if let Some(msg) = ann.get("message").and_then(Value::as_str) {
                        jsonl.push_str(&serde_json::to_string(msg).unwrap_or_default());
                        jsonl.push('\n');
                    }
                }
            }
            if classify_ci_billing(&jsonl)? {
                return Ok(Some(CiFailureReason::Billing));
            }
            return Ok(None);
        }

        let failed_steps: Vec<&Value> = steps
            .iter()
            .filter(|s| s.get("conclusion").and_then(Value::as_str) == Some("failure"))
            .collect();
        if failed_steps.len() == 1 {
            let step = failed_steps[0];
            let step_name = step.get("name").and_then(Value::as_str).unwrap_or_default();
            if install_step_regex().is_match(step_name) {
                let start = parse_rfc3339_utc(
                    step.get("started_at")
                        .and_then(Value::as_str)
                        .ok_or_else(|| AdapterError::malformed("Missing step started_at"))?,
                )?;
                let end = parse_rfc3339_utc(
                    step.get("completed_at")
                        .and_then(Value::as_str)
                        .ok_or_else(|| AdapterError::malformed("Missing step completed_at"))?,
                )?;
                let tail = self.log_tail(&format!("{endpoint}/logs")).await?;
                if classify_ci_runner_image(&tail, start, end) {
                    return Ok(Some(CiFailureReason::RunnerImage));
                }
            }
        }
        Ok(None)
    }

    async fn owner_reviews(
        &self,
        repository: &str,
        number: u64,
        head: &str,
        owner: &str,
    ) -> AdapterResult<OwnerReviewSummary> {
        let base_endpoint = format!("repos/{repository}/pulls/{number}");
        let all_reviews = self
            .get_paginated_array_strict(&format!("{base_endpoint}/reviews?per_page=100"))
            .await?;

        let (raw_reviews, mut ignored) =
            crate::github::parse_owner_review_rows(all_reviews, head, owner)?;

        if raw_reviews
            .iter()
            .any(|r| !crate::github::is_valid_submitted_owner_review_state(&r.state))
        {
            return Ok(reduce_owner_reviews(raw_reviews, Vec::new(), ignored));
        }

        let has_candidate = {
            let approved = raw_reviews
                .iter()
                .filter(|r| r.state == "APPROVED")
                .filter_map(|r| Some((parse_rfc3339_utc(&r.submitted_at).ok()?, r.id)))
                .max();
            raw_reviews.iter().any(|r| {
                matches!(r.state.as_str(), "COMMENTED" | "CHANGES_REQUESTED")
                    && parse_rfc3339_utc(&r.submitted_at)
                        .ok()
                        .is_some_and(|ts| approved.is_none_or(|a| (ts, r.id) > a))
            })
        };

        let mut raw_comments = Vec::new();
        if has_candidate {
            let all_comments = self
                .get_paginated_array(&format!("{base_endpoint}/comments?per_page=100"))
                .await?;
            for row in all_comments {
                let login = row
                    .pointer("/user/login")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !login.eq_ignore_ascii_case(owner) {
                    ignored += 1;
                    continue;
                }
                let id = row
                    .get("id")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| AdapterError::malformed("invalid owner inline comment id"))?;
                raw_comments.push(RawInlineComment {
                    id,
                    review: row.get("pull_request_review_id").and_then(Value::as_u64),
                    body: row
                        .get("body")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned),
                    path: row
                        .get("path")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned),
                    line: row.get("line").and_then(Value::as_i64),
                    side: row
                        .get("side")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned),
                    original_line: row.get("original_line").and_then(Value::as_i64),
                });
            }
        }

        Ok(reduce_owner_reviews(raw_reviews, raw_comments, ignored))
    }

    async fn investigate_flaky_rerun(
        &self,
        repository: &str,
        head: &str,
        check: &CheckRunSummary,
    ) -> AdapterResult<Vec<FlakyTestMatch>> {
        let (Some(workflow), Some(attempt)) = (check.workflow_run_id, check.run_attempt) else {
            return Ok(Vec::new());
        };
        if attempt < 2 {
            return Ok(Vec::new());
        }
        let Some(passed) = self
            .attempt_job(repository, workflow, attempt, &check.name, head, "success")
            .await?
        else {
            return Ok(Vec::new());
        };
        let passed_id = passed
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| AdapterError::malformed("Missing passed job id"))?;
        let prefix = format!("https://github.com/{repository}/actions/runs/{workflow}/job/");
        let expected_details = format!("{prefix}{passed_id}");
        let expected_check_run = format!(
            "{}/repos/{repository}/check-runs/{}",
            self.api_base_url, check.database_id
        );
        let passed_check_run = passed
            .get("check_run_url")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !check.details_url.eq_ignore_ascii_case(&expected_details)
            || !passed_check_run.eq_ignore_ascii_case(&expected_check_run)
        {
            return Ok(Vec::new());
        }

        let Some(failed) = self
            .attempt_job(
                repository,
                workflow,
                attempt - 1,
                &check.name,
                head,
                "failure",
            )
            .await?
        else {
            return Ok(Vec::new());
        };
        let failed_id = failed
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| AdapterError::malformed("Missing failed job id"))?;
        if failed_id == passed_id {
            return Ok(Vec::new());
        }

        let failed_steps = failed
            .get("steps")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::malformed("Missing failed job steps"))?;
        let failing: Vec<&Value> = failed_steps
            .iter()
            .filter(|s| s.get("conclusion").and_then(Value::as_str) == Some("failure"))
            .collect();
        if failing.len() != 1 {
            return Ok(Vec::new());
        }
        let failed_step = failing[0];
        let step_name = failed_step
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !test_step_regex().is_match(step_name) {
            return Ok(Vec::new());
        }
        let step_num = failed_step
            .get("number")
            .and_then(Value::as_u64)
            .ok_or_else(|| AdapterError::malformed("Missing step number"))?;

        let passed_steps = passed
            .get("steps")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::malformed("Missing passed job steps"))?;
        let matching: Vec<&Value> = passed_steps
            .iter()
            .filter(|s| {
                s.get("number").and_then(Value::as_u64) == Some(step_num)
                    && s.get("name").and_then(Value::as_str) == Some(step_name)
                    && s.get("conclusion").and_then(Value::as_str) == Some("success")
            })
            .collect();
        if matching.len() != 1 {
            return Ok(Vec::new());
        }
        let passed_step = matching[0];

        let f_start = parse_rfc3339_utc(
            failed_step
                .get("started_at")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::malformed("Missing failed step started_at"))?,
        )?;
        let f_end = parse_rfc3339_utc(
            failed_step
                .get("completed_at")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::malformed("Missing failed step completed_at"))?,
        )?;
        let failed_log = self
            .log_tail(&format!(
                "repos/{repository}/actions/jobs/{failed_id}/steps/{step_num}/logs"
            ))
            .await?;
        let failed_tests =
            extract_step_test_names(&failed_log, f_start, f_end, TestOutcome::Failed);
        if failed_tests.is_empty() {
            return Ok(Vec::new());
        }

        let p_start = parse_rfc3339_utc(
            passed_step
                .get("started_at")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::malformed("Missing passed step started_at"))?,
        )?;
        let p_end = parse_rfc3339_utc(
            passed_step
                .get("completed_at")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::malformed("Missing passed step completed_at"))?,
        )?;
        let passed_log = self
            .log_tail(&format!(
                "repos/{repository}/actions/jobs/{passed_id}/steps/{step_num}/logs"
            ))
            .await?;
        let passed_tests = extract_step_test_names(&passed_log, p_start, p_end, TestOutcome::Ok);

        Ok(failed_tests
            .intersection(&passed_tests)
            .map(|test| FlakyTestMatch {
                test: test.clone(),
                workflow_run_id: workflow,
                failed_job_url: format!("{prefix}{failed_id}"),
                passed_job_url: format!("{prefix}{passed_id}"),
                attempt,
            })
            .collect())
    }

    async fn inspect_pr_for_landing(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<LandingPrInfo> {
        let (owner, name) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::malformed(format!("Invalid repository: {repository}")))?;
        let parsed = self
            .graphql(
                repository,
                LANDING_PR_GRAPHQL,
                json!({ "owner": owner, "name": name, "number": number }),
            )
            .await?;
        let (mut info, pagination) = parse_landing_pr_graphql_page1(&parsed, number)?;
        let (returned_repo, returned_num) = crate::github::parse_pr_url(&info.url)
            .map_err(|_| AdapterError::malformed("Invalid PR url in GraphQL reply"))?;
        if !returned_repo.eq_ignore_ascii_case(repository) || returned_num != number {
            return Err(AdapterError::malformed(
                "Mismatched PR identity in GraphQL reply",
            ));
        }
        if let Some(mut pag) = pagination {
            for _ in 1..MAX_PAGINATION_PAGES {
                let Some(cursor) = pag.next_cursor.as_deref() else {
                    break;
                };
                let page = self
                    .graphql(
                        repository,
                        LANDING_PR_CONTEXTS_PAGE_GRAPHQL,
                        json!({
                            "owner": owner,
                            "name": name,
                            "number": number,
                            "endCursor": cursor,
                        }),
                    )
                    .await?;
                if !fold_landing_checks_page(&page, &mut info.checks, &mut pag) {
                    break;
                }
            }
            if pag.next_cursor.is_some() {
                info.checks.incomplete = true;
            }
            finalize_landing_rollup_state(pag.rollup_state.as_deref(), &mut info.checks);
        }
        Ok(info)
    }

    async fn merge_pr(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
        method: PrMergeMethod,
        commit_body: Option<&str>,
    ) -> AdapterResult<()> {
        self.require_write(repository, "merge pull request")?;
        validate_expected_head_sha(expected_head_sha, "PR merge")?;
        let mut payload = json!({
            "sha": expected_head_sha,
            "merge_method": method.as_api_str(),
        });
        if method != PrMergeMethod::Rebase {
            if let Some(body) = commit_body.map(str::trim).filter(|b| !b.is_empty()) {
                payload["commit_message"] = Value::String(body.to_owned());
            }
        }
        self.send_write_request(
            Method::PUT,
            &format!("repos/{repository}/pulls/{number}/merge"),
            Some(payload),
        )
        .await?;
        Ok(())
    }

    async fn open_pr_for_head_branch(
        &self,
        repository: &str,
        branch: &str,
    ) -> AdapterResult<Option<u64>> {
        let (owner, _) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::refused(None, "Invalid repository slug"))?;
        let head_param = format!("{owner}:{branch}");
        let encoded_head = utf8_percent_encode(&head_param, NON_ALPHANUMERIC);
        let arr = self
            .get_paginated_array(&format!(
                "repos/{repository}/pulls?state=open&head={encoded_head}&per_page=100"
            ))
            .await?;
        Ok(arr
            .iter()
            .find(|pr| {
                pr.pointer("/head/repo/full_name")
                    .and_then(Value::as_str)
                    .is_some_and(|full| full.eq_ignore_ascii_case(repository))
                    && pr.pointer("/head/ref").and_then(Value::as_str) == Some(branch)
            })
            .and_then(|pr| pr.get("number").and_then(Value::as_u64)))
    }

    async fn update_pr_base(&self, repository: &str, number: u64, base: &str) -> AdapterResult<()> {
        self.require_write(repository, "update pull request base")?;
        self.send_write_request(
            Method::PATCH,
            &format!("repos/{repository}/pulls/{number}"),
            Some(json!({ "base": base })),
        )
        .await?;
        Ok(())
    }

    async fn mark_pr_ready(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> AdapterResult<()> {
        self.require_write(repository, "mark pull request ready for review")?;
        validate_expected_head_sha(expected_head_sha, "mark PR ready")?;
        let (owner, name) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::malformed(format!("Invalid repository: {repository}")))?;
        let state = self
            .graphql(
                repository,
                PR_READY_STATE_GRAPHQL,
                json!({ "owner": owner, "name": name, "number": number }),
            )
            .await?;
        let (pr_id, is_draft) = parse_pr_ready_state(&state, expected_head_sha)?;
        if !is_draft {
            return Ok(());
        }
        let mutated = self
            .graphql_write(repository, MARK_PR_READY_GRAPHQL, json!({ "id": pr_id }))
            .await?;
        verify_mark_pr_ready_response(&mutated)
    }

    async fn draft_body(
        &self,
        repo: &str,
        number: u64,
        branch: &str,
        base: &str,
        head: &str,
    ) -> AdapterResult<String> {
        let path = format!("repos/{repo}/pulls/{number}");
        let pr = self.get_json(&path).await?;
        crate::github::checked_draft_body(&pr, repo, number, branch, base, head)
    }

    async fn update_pr_body(&self, repository: &str, number: u64, body: &str) -> AdapterResult<()> {
        self.require_write(repository, "update pull request body")?;
        self.send_write_request(
            Method::PATCH,
            &format!("repos/{repository}/pulls/{number}"),
            Some(json!({ "body": body })),
        )
        .await?;
        Ok(())
    }

    async fn comment_pr(&self, repository: &str, number: u64, body: &str) -> AdapterResult<()> {
        self.require_write(repository, "comment on pull request")?;
        self.send_write_request(
            Method::POST,
            &format!("repos/{repository}/issues/{number}/comments"),
            Some(json!({ "body": body })),
        )
        .await?;
        Ok(())
    }

    async fn commit_checks(
        &self,
        repository: &str,
        head: &str,
    ) -> AdapterResult<CommitChecksReport> {
        let runs_path = format!("repos/{repository}/commits/{head}/check-runs?per_page=100");
        let repo_for_auth = Self::path_repository(&runs_path);
        let mut next_runs_url = Some(self.endpoint_url(&runs_path));
        let mut check_run_pages = Vec::new();
        for _ in 0..MAX_PAGINATION_PAGES {
            let Some(url) = next_runs_url.take() else {
                break;
            };
            let resp = self
                .send_request(Method::GET, &url, repo_for_auth, None)
                .await?;
            let link_next = parse_next_link_from_headers(resp.headers(), &self.api_base_url)?;
            let page: Value = resp
                .json()
                .await
                .map_err(|e| AdapterError::malformed(format!("invalid JSON from GitHub: {e}")))?;
            check_run_pages.push(page);
            next_runs_url = link_next;
        }
        let check_runs_hit_cap = next_runs_url.is_some();

        let status_path = format!("repos/{repository}/commits/{head}/status?per_page=100");
        let mut next_status_url = Some(self.endpoint_url(&status_path));
        let mut status_pages = Vec::new();
        for _ in 0..MAX_PAGINATION_PAGES {
            let Some(url) = next_status_url.take() else {
                break;
            };
            let resp = self
                .send_request(Method::GET, &url, repo_for_auth, None)
                .await?;
            let link_next = parse_next_link_from_headers(resp.headers(), &self.api_base_url)?;
            let page: Value = resp
                .json()
                .await
                .map_err(|e| AdapterError::malformed(format!("invalid JSON from GitHub: {e}")))?;
            status_pages.push(page);
            next_status_url = link_next;
        }
        let status_hit_cap = next_status_url.is_some();

        // When `head` is a moving ref (not a 40-hex commit SHA) and check-runs came back
        // empty (carrying no `head_sha`), re-query check-runs pinned to the resolved
        // commit SHA from `/status` so a ref move between endpoints cannot hide check runs
        // on the resolved commit.
        let mut effective_head = head.to_owned();
        let mut check_runs_hit_cap = check_runs_hit_cap;
        let pinned_sha = if !crate::github::is_commit_sha_40_hex(head)
            && crate::github::check_run_pages_all_empty(&check_run_pages)
        {
            crate::github::single_resolved_status_sha(&status_pages)
        } else {
            None
        };
        if let Some(resolved_sha) = pinned_sha {
            let pinned_path =
                format!("repos/{repository}/commits/{resolved_sha}/check-runs?per_page=100");
            let mut next_pinned = Some(self.endpoint_url(&pinned_path));
            check_run_pages.clear();
            for _ in 0..MAX_PAGINATION_PAGES {
                let Some(url) = next_pinned.take() else {
                    break;
                };
                let resp = self
                    .send_request(Method::GET, &url, repo_for_auth, None)
                    .await?;
                let link_next = parse_next_link_from_headers(resp.headers(), &self.api_base_url)?;
                let page: Value = resp.json().await.map_err(|e| {
                    AdapterError::malformed(format!("invalid JSON from GitHub: {e}"))
                })?;
                check_run_pages.push(page);
                next_pinned = link_next;
            }
            check_runs_hit_cap = next_pinned.is_some();
            effective_head = resolved_sha;
        }

        Ok(crate::github::assemble_commit_checks_from_pages(
            &effective_head,
            check_run_pages,
            status_pages,
            check_runs_hit_cap || status_hit_cap,
        ))
    }
}

/// Parse `name=/path,...`. `HttpGitHubClient::new` rejects an empty path, so a malformed
/// or repeated entry stops startup instead of selecting another credential.
fn parse_token_files(value: &str) -> BTreeMap<String, PathBuf> {
    let mut files = BTreeMap::new();
    for entry in value.split(',') {
        let (name, path) = entry.split_once('=').unwrap_or((entry, ""));
        files
            .entry(name.trim().to_ascii_lowercase())
            .and_modify(|path: &mut PathBuf| *path = PathBuf::new())
            .or_insert_with(|| PathBuf::from(path.trim()));
    }
    files
}

fn valid_owner(owner: &str) -> bool {
    (1..=39).contains(&owner.len())
        && owner
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

// A projected Secret can be replaced atomically between any two API calls.
// Never use a stale or ambient token when the projection is unavailable.
async fn read_token(path: &Path, env_label: &str) -> AdapterResult<String> {
    let unavailable = || AdapterError::unavailable(format!("cannot read {env_label}"));
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    let file = options.open(path).await.map_err(|_| unavailable())?;
    if !file.metadata().await.map_err(|_| unavailable())?.is_file() {
        return Err(unavailable());
    }
    let mut value = String::new();
    file.take((MAX_TOKEN_FILE_BYTES + 1) as u64)
        .read_to_string(&mut value)
        .await
        .map_err(|_| unavailable())?;
    let token = value.trim_end_matches(['\r', '\n']);
    if value.len() > MAX_TOKEN_FILE_BYTES
        || token.is_empty()
        || !token.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(unavailable());
    }
    Ok(token.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::github::parse_landing_pr_graphql;
    use axum::extract::{Path as AxumPath, Query};
    use axum::http::HeaderMap as AxumHeaderMap;
    use axum::response::IntoResponse;
    use axum::routing::{get, patch, post, put};
    use axum::{Json, Router};
    use std::collections::HashMap;
    use tokio::net::TcpListener;

    async fn spawn_mock_github(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn projected_token_rotates_across_ci_requests_and_never_falls_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "first\n").unwrap();
        let rotated = dir.path().join("next");
        std::fs::write(&rotated, "second").unwrap();
        let destination = path.clone();
        let app = Router::new()
            .route(
                "/repos/example/app/commits/abc/check-runs",
                get(move |headers: AxumHeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer first");
                    std::fs::rename(rotated, destination).unwrap();
                    Json(json!({"check_runs": []}))
                }),
            )
            .route(
                "/repos/example/app/commits/abc/status",
                get(|headers: AxumHeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer second");
                    Json(json!({"statuses": []}))
                }),
            );
        let base = spawn_mock_github(app).await;
        let config = HttpGitHubConfig::resolve(None, |key| match key {
            "GITHUB_READ_TOKEN_FILE" => Some(path.clone().into_os_string()),
            "GITHUB_API_URL" => Some(base.clone().into()),
            "GITHUB_TOKEN" | "GH_TOKEN" | "GITHUB_READ_TOKEN" => Some("ambient".into()),
            _ => None,
        });
        assert!(config.token.is_none());
        let client = HttpGitHubClient::new(config.clone()).unwrap();
        assert!(client.is_read_only());
        client.commit_checks("example/app", "abc").await.unwrap();
        assert!(client
            .comment_pr("example/app", 1, "blocked")
            .await
            .unwrap_err()
            .is_refused());
        for bad in [
            String::new(),
            "hidden\nvalue".to_owned(),
            "x".repeat(MAX_TOKEN_FILE_BYTES + 1),
        ] {
            std::fs::write(&path, bad).unwrap();
            let err = client
                .commit_checks("example/app", "abc")
                .await
                .unwrap_err();
            assert_eq!(err.to_string(), "cannot read GITHUB_READ_TOKEN_FILE");
        }
        std::fs::remove_file(&path).unwrap();
        assert!(client
            .commit_checks("example/app", "abc")
            .await
            .unwrap_err()
            .is_retryable());
        assert!(HttpGitHubClient::new(HttpGitHubConfig {
            read_only: false,
            ..config
        })
        .is_err());
    }

    /// Lay out a projected Secret like kubelet: `token -> ..data/token`, `..data -> ..<ts>`.
    #[cfg(unix)]
    fn project_token(dir: &Path, generation: &str, value: &str) {
        let versioned = dir.join(format!("..{generation}"));
        std::fs::create_dir(&versioned).unwrap();
        std::fs::write(versioned.join("token"), value).unwrap();
        let staged = dir.join("..data_tmp");
        std::os::unix::fs::symlink(format!("..{generation}"), &staged).unwrap();
        // kubelet swaps `..data` with one atomic rename.
        std::fs::rename(&staged, dir.join("..data")).unwrap();
        let link = dir.join("token");
        if std::fs::symlink_metadata(&link).is_err() {
            std::os::unix::fs::symlink("..data/token", &link).unwrap();
        }
    }

    #[cfg(unix)]
    async fn token_rotation_client(
        rotate_on_first: bool,
        accept_second: bool,
    ) -> (
        tempfile::TempDir,
        HttpGitHubClient,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        project_token(dir.path(), "2026_12_15_00_00_00.1", "first\n");
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let projected = dir.path().to_path_buf();
        let counter = hits.clone();
        let app = Router::new()
            .route(
                "/repos/example/app/commits/abc/check-runs",
                get(move |headers: AxumHeaderMap| {
                    let projected = projected.clone();
                    let counter = counter.clone();
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        let auth = headers["authorization"].to_str().unwrap().to_owned();
                        if auth == "Bearer first" {
                            if rotate_on_first {
                                project_token(&projected, "2026_12_15_01_00_00.2", "second");
                            }
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({"message": "Bad credentials"})),
                            )
                                .into_response();
                        }
                        assert_eq!(auth, "Bearer second");
                        if !accept_second {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({"message": "Bad credentials"})),
                            )
                                .into_response();
                        }
                        Json(json!({"check_runs": []})).into_response()
                    }
                }),
            )
            .route(
                "/repos/example/app/commits/abc/status",
                get(|headers: AxumHeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer second");
                    Json(json!({"statuses": []}))
                }),
            );
        let base = spawn_mock_github(app).await;
        let token_path = dir.path().join("token");
        let config = HttpGitHubConfig::resolve(None, |key| match key {
            "GITHUB_READ_TOKEN_FILE" => Some(token_path.clone().into_os_string()),
            "GITHUB_API_URL" => Some(base.clone().into()),
            "GITHUB_TOKEN" | "GH_TOKEN" | "GITHUB_READ_TOKEN" => Some("ambient".into()),
            _ => None,
        });
        (dir, HttpGitHubClient::new(config).unwrap(), hits)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unauthorized_request_retries_once_after_projected_symlink_swap() {
        use std::sync::atomic::Ordering;
        let (_dir, client, hits) = token_rotation_client(true, true).await;
        client.commit_checks("example/app", "abc").await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unauthorized_request_with_unchanged_token_is_refused_without_retry() {
        use std::sync::atomic::Ordering;
        let (_dir, client, hits) = token_rotation_client(false, true).await;
        let err = client
            .commit_checks("example/app", "abc")
            .await
            .unwrap_err();
        assert!(err.is_refused());
        assert_eq!(err.status_code(), Some(401));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unauthorized_retry_with_rotated_token_is_attempted_only_once() {
        use std::sync::atomic::Ordering;
        let (_dir, client, hits) = token_rotation_client(true, false).await;
        let err = client
            .commit_checks("example/app", "abc")
            .await
            .unwrap_err();
        assert!(err.is_refused());
        assert_eq!(err.status_code(), Some(401));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn http_pr_lookup_normalizes_only_the_request_path() {
        const CREATED: &str = "https://github.com/Acme/App/pull/42/";
        const OVERFLOW: &str = "https://github.com/acme/overflow/pull/18446744073709551616";
        let app = Router::new()
            .route(
                "/repos/acme/app/pulls",
                post(|| async { Json(json!({"html_url": CREATED})) }),
            )
            .route(
                "/repos/acme/overflow/pulls",
                post(|| async { Json(json!({"html_url": OVERFLOW})) }),
            )
            .route(
                "/repos/acme/app/pulls/42",
                get(|| async {
                    Json(json!({
                        "html_url": "https://github.com/ACME/app/pull/42",
                        "state": "open", "head": {"sha": "abc"}
                    }))
                }),
            );
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: spawn_mock_github(app).await,
            ..Default::default()
        })
        .unwrap();
        let body = tempfile::NamedTempFile::new().unwrap();
        let request = CreateDraftPrRequest {
            repository: "acme/app".into(),
            base_branch: "main".into(),
            head_branch: "topic".into(),
            title: "Draft".into(),
            body_file: body.path().to_owned(),
            cwd: None,
        };
        let url = client.create_draft_pr(&request).await.unwrap();
        assert_eq!(url, CREATED);
        let view = client.view_pr(&url).await.unwrap();
        assert_eq!(view.url, "https://github.com/ACME/app/pull/42");

        let overflow = CreateDraftPrRequest {
            repository: "acme/overflow".into(),
            ..request
        };
        for error in [
            client.view_pr(OVERFLOW).await.unwrap_err(),
            client.create_draft_pr(&overflow).await.unwrap_err(),
        ] {
            assert!(matches!(
                error,
                AdapterError::Malformed { message } if message == "Invalid pull request number"
            ));
        }
    }

    #[tokio::test]
    async fn http_github_reads_pr_checks_reviews_and_enforces_read_only() {
        let head = "a".repeat(40);
        let head_for_routes = head.clone();

        let app = Router::new()
            .route(
                "/repos/example/buzz/pulls/42",
                get({
                    let head = head_for_routes.clone();
                    move |headers: AxumHeaderMap| {
                        let head = head.clone();
                        async move {
                            assert_eq!(
                                headers.get("authorization").and_then(|v| v.to_str().ok()),
                                Some("Bearer test-read-token")
                            );
                            Json(json!({
                                "number": 42,
                                "state": "open",
                                "html_url": "https://github.com/example/buzz/pull/42",
                                "created_at": "2026-12-12T10:00:00Z",
                                "merged_at": null,
                                "closed_at": null,
                                "head": { "sha": head, "ref": "order-up/task-1", "repo": { "full_name": "example/buzz" } },
                                "base": { "ref": "main", "repo": { "full_name": "example/buzz" } }
                            }))
                        }
                    }
                }),
            )
            .route(
                "/repos/example/buzz/pulls",
                get({
                    let head = head_for_routes.clone();
                    move |Query(_params): Query<HashMap<String, String>>| {
                        let head = head.clone();
                        async move {
                            Json(json!([{
                                "number": 42,
                                "state": "open",
                                "head": { "sha": head, "ref": "order-up/task-1", "repo": { "full_name": "example/buzz" } },
                                "base": { "ref": "main" }
                            }]))
                        }
                    }
                }),
            )
            .route(
                "/repos/example/buzz/commits/{sha}/check-runs",
                get(|AxumPath(_sha): AxumPath<String>| async move {
                    Json(json!({
                        "total_count": 3,
                        "check_runs": [
                            { "id": 10, "name": "cargo test", "status": "completed", "conclusion": "failure" },
                            { "id": 20, "name": "cargo test", "status": "completed", "conclusion": "success" },
                            { "id": 21, "name": "clippy", "status": "in_progress", "conclusion": null }
                        ]
                    }))
                }),
            )
            .route(
                "/repos/example/buzz/commits/{sha}/status",
                get(|AxumPath(_sha): AxumPath<String>| async move {
                    Json(json!({
                        "state": "failure",
                        "statuses": [
                            { "context": "dco", "state": "failure", "description": "Missing Signed-off-by", "target_url": "https://dco.example/1" }
                        ]
                    }))
                }),
            )
            .route(
                "/repos/example/buzz/pulls/42/reviews",
                get({
                    let head = head_for_routes.clone();
                    move || {
                        let head = head.clone();
                        async move {
                            Json(json!([
                                { "id": 1, "user": { "login": "other" }, "commit_id": head, "submitted_at": "2026-12-12T10:05:00Z", "state": "CHANGES_REQUESTED", "body": "ignore me" },
                                { "id": 2, "user": { "login": "operator" }, "commit_id": head, "submitted_at": "2026-12-12T10:06:00Z", "state": "CHANGES_REQUESTED", "body": "Please add a test" }
                            ]))
                        }
                    }
                }),
            )
            .route(
                "/repos/example/buzz/pulls/42/comments",
                get(|| async { Json(json!([])) }),
            )
            .route(
                "/graphql",
                post({
                    let head = head_for_routes.clone();
                    move || {
                        let head = head.clone();
                        async move {
                            Json(json!({
                                "data": {
                                    "repository": {
                                        "pullRequest": {
                                            "url": "https://github.com/example/buzz/pull/42",
                                            "number": 42,
                                            "state": "OPEN",
                                            "isDraft": false,
                                            "isCrossRepository": false,
                                            "headRefName": "order-up/task-1",
                                            "baseRefName": "main",
                                            "headRefOid": head,
                                            "mergeable": "MERGEABLE",
                                            "mergeStateStatus": "CLEAN",
                                            "reviewDecision": "APPROVED",
                                            "commits": {
                                                "nodes": [{
                                                    "commit": {
                                                        "statusCheckRollup": {
                                                            "contexts": {
                                                                "nodes": [
                                                                    { "__typename": "CheckRun", "name": "cargo test", "status": "COMPLETED", "conclusion": "SUCCESS" }
                                                                ]
                                                            }
                                                        }
                                                    }
                                                }]
                                            }
                                        }
                                    }
                                }
                            }))
                        }
                    }
                }),
            )
            .route(
                "/repos/example/buzz/pulls/42/merge",
                put(|Json(body): Json<Value>| async move {
                    let method = body.get("merge_method").and_then(Value::as_str);
                    match method {
                        Some("squash") => assert_eq!(
                            body.get("commit_message").and_then(Value::as_str),
                            Some("Verified-by: fmt,test,review(anthropic)")
                        ),
                        Some("rebase") => assert!(
                            body.get("commit_message").is_none(),
                            "rebase merge must omit commit_message: {body}"
                        ),
                        other => panic!("unexpected merge_method: {other:?}"),
                    }
                    (StatusCode::OK, Json(json!({ "merged": true })))
                }),
            )
            .route(
                "/repos/example/buzz/issues/42/comments",
                post(|| async { (StatusCode::CREATED, Json(json!({ "id": 99 }))) }),
            );

        let base = spawn_mock_github(app).await;
        let ro_client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base.clone(),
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

        let view = ro_client
            .view_pr("https://github.com/example/buzz/pull/42")
            .await
            .unwrap();
        assert_eq!(view.state, PullRequestState::Open);
        assert_eq!(view.head_ref_oid, head);

        let branch_pr = ro_client
            .find_branch_pr("example/buzz", "main", "order-up/task-1", &head)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(branch_pr.number, 42);

        let open = ro_client
            .list_open_order_up_prs("example/buzz")
            .await
            .unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].number, 42);

        // Deduped check run (id 20 success supersedes id 10 failure) + pending + legacy status failure.
        let checks = ro_client
            .commit_checks("example/buzz", &head)
            .await
            .unwrap();
        assert_eq!(checks.passed, vec!["cargo test".to_owned()]);
        assert_eq!(checks.pending, vec!["clippy".to_owned()]);
        assert_eq!(checks.failed.len(), 1);
        assert_eq!(checks.failed[0].name, "dco");

        let reviews = ro_client
            .owner_reviews("example/buzz", 42, &head, "operator")
            .await
            .unwrap();
        assert_eq!(reviews.ignored_non_owner, 1);
        assert_eq!(reviews.reviews.len(), 1);
        assert_eq!(reviews.reviews[0].body, "Please add a test");

        let landing = ro_client
            .inspect_pr_for_landing("example/buzz", 42)
            .await
            .unwrap();
        assert_eq!(landing.checks.passed, 1);
        assert_eq!(landing.is_cross_repository, Some(false));
        assert_eq!(landing.merge_state_status, "CLEAN");

        // Read-only client refuses writes locally without hitting the server.
        let err = ro_client
            .comment_pr("example/buzz", 42, "hello")
            .await
            .unwrap_err();
        assert!(err.is_refused());
        assert_eq!(err.status_code(), Some(403));

        // Write-enabled client succeeds against REST endpoints.
        let rw_client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: false,
        })
        .unwrap();
        rw_client
            .comment_pr("example/buzz", 42, "hello")
            .await
            .unwrap();
        rw_client
            .merge_pr(
                "example/buzz",
                42,
                &head,
                PrMergeMethod::Squash,
                Some("Verified-by: fmt,test,review(anthropic)"),
            )
            .await
            .unwrap();
        rw_client
            .merge_pr(
                "example/buzz",
                42,
                &head,
                PrMergeMethod::Rebase,
                Some("Verified-by: fmt,test,review(anthropic)"),
            )
            .await
            .unwrap();
    }

    #[test]
    fn parse_next_link_rejects_cross_origin_targets_and_redacts_token_debug() {
        let same = parse_next_link(
            r#"<https://api.github.com/repos/a/b/pulls?page=2>; rel="next", <https://api.github.com/repos/a/b/pulls?page=5>; rel="last""#,
            "https://api.github.com",
        )
        .unwrap();
        assert_eq!(
            same.as_deref(),
            Some("https://api.github.com/repos/a/b/pulls?page=2")
        );

        let evil = parse_next_link(
            r#"<https://evil.example/steal?page=2>; rel="next""#,
            "https://api.github.com",
        )
        .unwrap_err();
        assert!(evil.is_refused());

        let cfg = HttpGitHubConfig {
            token: Some("github_pat_super_secret".to_owned()),
            ..Default::default()
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("github_pat_super_secret"));
        assert!(dbg.contains("[redacted]"));
    }

    #[tokio::test]
    async fn owner_token_files_select_credentials_without_fallback() {
        use std::sync::{Arc, Mutex};

        type Seen = Arc<Mutex<Vec<(String, String)>>>;
        let seen: Seen = Arc::default();
        let base_holder = Arc::new(Mutex::new(String::new()));
        let log = seen.clone();
        let base_for_handler = base_holder.clone();
        let app = Router::new().fallback(
            move |method: Method, uri: axum::http::Uri, headers: AxumHeaderMap| {
                let log = log.clone();
                let base = base_for_handler.lock().unwrap().clone();
                async move {
                    let auth = headers["authorization"].to_str().unwrap().to_owned();
                    log.lock().unwrap().push((format!("{method} {}", uri.path()), auth));
                    match uri.path() {
                        "/graphql" => Json(json!({ "data": { "repository": { "pullRequest": {
                            "id": "PR_1", "state": "OPEN", "isDraft": false, "headRefOid": "a".repeat(40)
                        } } } }))
                        .into_response(),
                        // GitHub's own next links name the repository by ID.
                        "/repos/Alice/app/pulls" => {
                            let mut headers = AxumHeaderMap::new();
                            let next = format!(r#"<{base}/repositories/7/pulls?page=2>; rel="next""#);
                            headers.insert("link", HeaderValue::from_str(&next).unwrap());
                            (headers, Json(json!([]))).into_response()
                        }
                        _ => Json(json!([])).into_response(),
                    }
                }
            },
        );
        let base = spawn_mock_github(app).await;
        *base_holder.lock().unwrap() = base.clone();

        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, name).unwrap();
            path
        };
        let config = HttpGitHubConfig {
            api_base_url: base,
            read_token_file: Some(file("org-read")),
            write_token_file: Some(file("org-write")),
            owner_read_token_files: BTreeMap::from([("alice".to_owned(), file("alice-read"))]),
            repository_write_token_files: BTreeMap::from([(
                "alice/app".to_owned(),
                file("alice-write"),
            )]),
            ..Default::default()
        };
        let client = HttpGitHubClient::new(config.clone()).unwrap();
        let requests = || std::mem::take(&mut *seen.lock().unwrap());
        let head = "a".repeat(40);

        client.list_open_order_up_prs("Alice/app").await.unwrap();
        client.list_open_order_up_prs("acme/app").await.unwrap();
        client.mark_pr_ready("Alice/app", 1, &head).await.unwrap();
        client.mark_pr_ready("acme/app", 1, &head).await.unwrap();
        client.comment_pr("Alice/app", 1, "hi").await.unwrap();
        client.comment_pr("acme/app", 1, "hi").await.unwrap();
        let expected = [
            ("GET /repos/Alice/app/pulls", "Bearer alice-read"),
            ("GET /repositories/7/pulls", "Bearer alice-read"),
            ("GET /repos/acme/app/pulls", "Bearer org-read"),
            ("POST /graphql", "Bearer alice-read"),
            ("POST /graphql", "Bearer org-read"),
            (
                "POST /repos/Alice/app/issues/1/comments",
                "Bearer alice-write",
            ),
            ("POST /repos/acme/app/issues/1/comments", "Bearer org-write"),
        ];
        let expected: Vec<_> = expected
            .iter()
            .map(|(path, auth)| ((*path).to_owned(), (*auth).to_owned()))
            .collect();
        assert_eq!(requests(), expected);

        // Another repository of the owner stays read-only and sends no request.
        assert!(!client.is_read_only_for("ALICE/APP"));
        assert!(client.is_read_only_for("alice/other"));
        assert!(!client.is_read_only_for("acme/app"));
        let refused = client.comment_pr("alice/other", 1, "hi").await.unwrap_err();
        assert!(refused.is_refused());
        assert!(requests().is_empty());

        // A missing owner token stops the request instead of using the shared token.
        std::fs::remove_file(dir.path().join("alice-read")).unwrap();
        assert!(client.list_open_order_up_prs("alice/app").await.is_err());
        assert!(requests().is_empty());

        let rejects = |change: &dyn Fn(&mut HttpGitHubConfig)| {
            let mut config = config.clone();
            change(&mut config);
            assert!(HttpGitHubClient::new(config).is_err_and(|error| error.is_refused()));
        };
        rejects(&|c| c.read_token_file = None);
        rejects(&|c| c.read_only = true);
        rejects(&|c| c.owner_read_token_files.clear());
        rejects(&|c| {
            c.owner_read_token_files
                .insert("alice".to_owned(), PathBuf::new());
        });
        rejects(&|c| {
            c.owner_read_token_files
                .insert("bad/owner".to_owned(), PathBuf::from("/token"));
        });
        for name in ["alice", "alice/", "alice/a/b", "bob/app"] {
            rejects(&|c| {
                c.repository_write_token_files
                    .insert(name.to_owned(), PathBuf::from("/token"));
            });
        }
    }

    #[test]
    fn token_file_lists_reject_malformed_and_repeated_entries() {
        let files = parse_token_files("Alice=/a, bob = /b");
        assert_eq!(files["alice"], PathBuf::from("/a"));
        assert_eq!(files["bob"], PathBuf::from("/b"));
        for value in ["alice", "alice=", "alice=/a,ALICE=/b", "alice=/a,"] {
            let files = parse_token_files(value);
            assert!(files.values().any(|path| path.as_os_str().is_empty()));
        }
    }

    #[tokio::test]
    async fn http_github_follows_same_origin_pagination() {
        let base_holder = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let base_for_handler = base_holder.clone();

        let app = Router::new().route(
            "/repos/acme/app/pulls",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let base_for_handler = base_for_handler.clone();
                async move {
                    let page = params.get("page").map(String::as_str).unwrap_or("1");
                    let base = base_for_handler.lock().unwrap().clone();
                    if page == "1" {
                        let mut headers = AxumHeaderMap::new();
                        headers.insert(
                            "link",
                            HeaderValue::from_str(&format!(
                                r#"<{base}/repos/acme/app/pulls?state=open&per_page=100&page=2>; rel="next""#
                            ))
                            .unwrap(),
                        );
                        (
                            headers,
                            Json(json!([{
                                "number": 1,
                                "head": { "ref": "order-up/one", "sha": "1".repeat(40), "repo": { "full_name": "acme/app" } },
                                "base": { "ref": "main" }
                            }])),
                        )
                            .into_response()
                    } else {
                        Json(json!([{
                            "number": 2,
                            "head": { "ref": "order-up/two", "sha": "2".repeat(40), "repo": { "full_name": "acme/app" } },
                            "base": { "ref": "main" }
                        }]))
                        .into_response()
                    }
                }
            }),
        );

        let base = spawn_mock_github(app).await;
        *base_holder.lock().unwrap() = base.clone();

        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base,
            graphql_url: None,
            token: None,
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(10),
            read_only: true,
        })
        .unwrap();

        let prs = client.list_open_order_up_prs("acme/app").await.unwrap();
        assert_eq!(prs.len(), 2);
        assert_eq!(prs[0].number, 1);
        assert_eq!(prs[1].number, 2);
    }

    #[tokio::test]
    async fn mark_pr_ready_and_update_pr_body_enforce_toctou_and_token_routing() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};

        let head = "a".repeat(40);
        let other_head = "b".repeat(40);
        let is_draft = Arc::new(AtomicBool::new(true));
        let pr_state = Arc::new(Mutex::new("OPEN".to_owned()));
        let pr_head = Arc::new(Mutex::new(head.clone()));
        let mutations = Arc::new(AtomicUsize::new(0));
        let last_body = Arc::new(Mutex::new(String::new()));

        let is_draft_q = is_draft.clone();
        let pr_state_q = pr_state.clone();
        let pr_head_q = pr_head.clone();
        let mutations_q = mutations.clone();
        let last_body_p = last_body.clone();
        let last_body_get = last_body.clone();
        let head_get = pr_head.clone();
        let draft_get = is_draft.clone();

        let app = Router::new()
            .route(
                "/graphql",
                post(move |headers: AxumHeaderMap, Json(payload): Json<Value>| {
                    let is_draft_q = is_draft_q.clone();
                    let pr_state_q = pr_state_q.clone();
                    let pr_head_q = pr_head_q.clone();
                    let mutations_q = mutations_q.clone();
                    async move {
                        let query = payload["query"].as_str().unwrap_or("");
                        let auth = headers["authorization"].to_str().unwrap_or("");
                        if query.contains("markPullRequestReadyForReview") {
                            assert_eq!(auth, "Bearer write-tok");
                            assert_eq!(payload["variables"]["id"], "PR_kwDO_42");
                            mutations_q.fetch_add(1, Ordering::SeqCst);
                            is_draft_q.store(false, Ordering::SeqCst);
                            return Json(json!({
                                "data": {
                                    "markPullRequestReadyForReview": {
                                        "pullRequest": { "id": "PR_kwDO_42", "isDraft": false }
                                    }
                                }
                            }));
                        }
                        assert_eq!(auth, "Bearer read-tok");
                        Json(json!({
                            "data": {
                                "repository": {
                                    "pullRequest": {
                                        "id": "PR_kwDO_42",
                                        "state": *pr_state_q.lock().unwrap(),
                                        "isDraft": is_draft_q.load(Ordering::SeqCst),
                                        "headRefOid": *pr_head_q.lock().unwrap(),
                                    }
                                }
                            }
                        }))
                    }
                }),
            )
            .route(
                "/repos/example/app/pulls/42",
                patch(move |headers: AxumHeaderMap, Json(payload): Json<Value>| {
                    let last_body_p = last_body_p.clone();
                    async move {
                        assert_eq!(headers["authorization"], "Bearer write-tok");
                        *last_body_p.lock().unwrap() =
                            payload["body"].as_str().unwrap_or("").to_owned();
                        Json(json!({ "number": 42 }))
                    }
                }).get(move |headers: AxumHeaderMap| {
                    let head=head_get.lock().unwrap().clone();
                    let body=last_body_get.lock().unwrap().clone();
                    let draft=draft_get.load(Ordering::SeqCst);
                    async move {
                        assert_eq!(headers["authorization"], "Bearer read-tok");
                        Json(json!({"number":42,"state":"open","draft":draft,"body":body,
                            "head":{"repo":{"full_name":"example/app"},"ref":"order-up/example","sha":head},
                            "base":{"repo":{"full_name":"example/app"},"ref":"main"}}))
                    }
                }),
            );

        let base = spawn_mock_github(app).await;
        let dir = tempfile::tempdir().unwrap();
        let read_path = dir.path().join("read-token");
        let write_path = dir.path().join("write-token");
        std::fs::write(&read_path, "read-tok\n").unwrap();
        std::fs::write(&write_path, "write-tok\n").unwrap();

        // When read_only_override = Some(true) (github_write_enabled = false), writes are refused
        // even if GITHUB_WRITE_TOKEN_FILE is configured.
        let ro_cfg = HttpGitHubConfig::resolve(Some(true), |key| match key {
            "GITHUB_READ_TOKEN_FILE" => Some(read_path.clone().into_os_string()),
            "GITHUB_WRITE_TOKEN_FILE" => Some(write_path.clone().into_os_string()),
            "GITHUB_API_URL" => Some(base.clone().into()),
            _ => None,
        });
        assert!(ro_cfg.read_only);
        assert!(ro_cfg.write_token_file.is_none());
        let ro_client = HttpGitHubClient::new(ro_cfg).unwrap();
        assert!(ro_client
            .mark_pr_ready("example/app", 42, &head)
            .await
            .unwrap_err()
            .is_refused());
        assert!(ro_client
            .update_pr_body("example/app", 42, "evidence")
            .await
            .unwrap_err()
            .is_refused());

        // Separate read & write token files route read GraphQL to read-tok and writes to write-tok.
        let rw_cfg = HttpGitHubConfig::resolve(Some(false), |key| match key {
            "GITHUB_READ_TOKEN_FILE" => Some(read_path.clone().into_os_string()),
            "GITHUB_WRITE_TOKEN_FILE" => Some(write_path.clone().into_os_string()),
            "GITHUB_API_URL" => Some(base.clone().into()),
            _ => None,
        });
        let rw_client = HttpGitHubClient::new(rw_cfg).unwrap();
        rw_client
            .update_pr_body("example/app", 42, "## Verification\nPassed")
            .await
            .unwrap();
        assert_eq!(*last_body.lock().unwrap(), "## Verification\nPassed");
        let read_draft =
            || rw_client.draft_body("example/app", 42, "order-up/example", "main", &head);
        assert_eq!(read_draft().await.unwrap(), "## Verification\nPassed");
        for (branch, base, sha) in [
            ("other", "main", &head),
            ("order-up/example", "other", &head),
            ("order-up/example", "main", &other_head),
        ] {
            assert!(rw_client
                .draft_body("example/app", 42, branch, base, sha)
                .await
                .unwrap_err()
                .is_refused());
        }
        is_draft.store(false, Ordering::SeqCst);
        assert!(read_draft().await.unwrap_err().is_refused());
        is_draft.store(true, Ordering::SeqCst);

        // TOCTOU: mismatched head SHA fails closed without invoking mutation.
        let err = rw_client
            .mark_pr_ready("example/app", 42, &other_head)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("head SHA changed"));
        assert_eq!(mutations.load(Ordering::SeqCst), 0);

        // Matching OPEN draft PR executes markPullRequestReadyForReview once.
        rw_client
            .mark_pr_ready("example/app", 42, &head)
            .await
            .unwrap();
        assert_eq!(mutations.load(Ordering::SeqCst), 1);

        // Already non-draft PR is a no-op (no second mutation).
        rw_client
            .mark_pr_ready("example/app", 42, &head)
            .await
            .unwrap();
        assert_eq!(mutations.load(Ordering::SeqCst), 1);

        // Non-OPEN PR fails closed.
        *pr_state.lock().unwrap() = "CLOSED".to_owned();
        let err = rw_client
            .mark_pr_ready("example/app", 42, &head)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("state is CLOSED"));

        // Fallback resolution when github_write_enabled = true (`read_only_override = Some(false)`):
        // GITHUB_TOKEN_FILE and GITHUB_READ_TOKEN_FILE both populate write_token_file.
        let shared_cfg = HttpGitHubConfig::resolve(Some(false), |key| match key {
            "GITHUB_TOKEN_FILE" => Some(write_path.clone().into_os_string()),
            "GITHUB_API_URL" => Some(base.clone().into()),
            _ => None,
        });
        assert!(!shared_cfg.read_only);
        assert_eq!(
            shared_cfg.read_token_file.as_deref(),
            Some(write_path.as_path())
        );
        assert_eq!(
            shared_cfg.write_token_file.as_deref(),
            Some(write_path.as_path())
        );
        assert!(HttpGitHubClient::new(shared_cfg).is_ok());

        let fallback_cfg = HttpGitHubConfig::resolve(Some(false), |key| match key {
            "GITHUB_READ_TOKEN_FILE" => Some(read_path.clone().into_os_string()),
            "GITHUB_API_URL" => Some(base.clone().into()),
            _ => None,
        });
        assert!(!fallback_cfg.read_only);
        assert_eq!(
            fallback_cfg.read_token_file.as_deref(),
            Some(read_path.as_path())
        );
        assert_eq!(
            fallback_cfg.write_token_file.as_deref(),
            Some(read_path.as_path())
        );
        assert!(HttpGitHubClient::new(fallback_cfg).is_ok());
    }

    #[test]
    fn parse_landing_pr_graphql_extracts_bounds_metadata_and_fails_closed_on_truncation() {
        let head = "c".repeat(40);
        let full = json!({
            "data": {
                "repository": {
                    "pullRequest": {
                        "url": "https://github.com/acme/backend/pull/5",
                        "number": 5,
                        "state": "OPEN",
                        "isDraft": false,
                        "isCrossRepository": false,
                        "headRefName": "order-up/small",
                        "baseRefName": "main",
                        "headRefOid": head,
                        "mergeable": "MERGEABLE",
                        "mergeStateStatus": "CLEAN",
                        "changedFiles": 2,
                        "additions": 15,
                        "deletions": 4,
                        "files": {
                            "nodes": [{ "path": "src/a.rs" }, { "path": "src/b.rs" }],
                            "pageInfo": { "hasNextPage": false }
                        },
                        "allCommits": {
                            "totalCount": 2,
                            "nodes": [
                                { "commit": { "signature": { "isValid": true } } },
                                { "commit": { "signature": { "isValid": true } } }
                            ]
                        },
                        "reviewThreads": {
                            "totalCount": 1,
                            "nodes": [{ "isResolved": true }]
                        },
                        "commits": { "nodes": [] }
                    }
                }
            }
        });
        let info = parse_landing_pr_graphql(&full, 5).unwrap();
        assert_eq!(info.changed_files, Some(2));
        assert_eq!(info.additions, Some(15));
        assert_eq!(info.deletions, Some(4));
        assert_eq!(info.files, vec!["src/a.rs", "src/b.rs"]);
        assert!(!info.files_truncated);
        assert_eq!(info.all_commits_signed, Some(true));
        assert_eq!(info.unresolved_review_threads, Some(0));

        // Truncated commits or unsigned commit => all_commits_signed == Some(false),
        // unresolved thread or truncated reviewThreads => unresolved_review_threads > 0.
        let mut degraded = full.clone();
        degraded["data"]["repository"]["pullRequest"]["allCommits"]["totalCount"] = json!(3);
        degraded["data"]["repository"]["pullRequest"]["reviewThreads"] = json!({
            "totalCount": 3,
            "nodes": [{ "isResolved": true }, { "isResolved": false }]
        });
        degraded["data"]["repository"]["pullRequest"]["files"]["pageInfo"]["hasNextPage"] =
            json!(true);
        let degraded_info = parse_landing_pr_graphql(&degraded, 5).unwrap();
        assert_eq!(degraded_info.all_commits_signed, Some(false));
        assert_eq!(degraded_info.unresolved_review_threads, Some(2));
        assert!(degraded_info.files_truncated);
        // Empty `commits.nodes` has no statusCheckRollup evidence -> incomplete.
        assert!(degraded_info.checks.incomplete);

        // Complete paginated check rollup (`hasNextPage: false`, `state: "SUCCESS"`) is complete;
        // truncated rollup (`hasNextPage: true`) or missing `pageInfo` MUST mark `incomplete: true`.
        let mut with_complete_checks = full.clone();
        with_complete_checks["data"]["repository"]["pullRequest"]["commits"] = json!({
            "nodes": [{
                "commit": {
                    "oid": head,
                    "statusCheckRollup": {
                        "state": "SUCCESS",
                        "contexts": {
                            "pageInfo": { "hasNextPage": false },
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
        });
        let complete_info = parse_landing_pr_graphql(&with_complete_checks, 5).unwrap();
        assert!(!complete_info.checks.incomplete);
        assert_eq!(complete_info.checks.passed, 1);

        let mut with_truncated_checks = with_complete_checks.clone();
        with_truncated_checks["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]
            ["commit"]["statusCheckRollup"]["contexts"]["pageInfo"]["hasNextPage"] = json!(true);
        let truncated_info = parse_landing_pr_graphql(&with_truncated_checks, 5).unwrap();
        assert!(truncated_info.checks.incomplete);

        let mut with_missing_pageinfo = with_complete_checks.clone();
        with_missing_pageinfo["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["contexts"]
            .as_object_mut()
            .unwrap()
            .remove("pageInfo");
        let missing_pi_info = parse_landing_pr_graphql(&with_missing_pageinfo, 5).unwrap();
        assert!(missing_pi_info.checks.incomplete);

        // Missing or non-string commit OID and missing rollup state MUST mark checks incomplete.
        let mut with_missing_oid = with_complete_checks.clone();
        with_missing_oid["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            .as_object_mut()
            .unwrap()
            .remove("oid");
        assert!(
            parse_landing_pr_graphql(&with_missing_oid, 5)
                .unwrap()
                .checks
                .incomplete
        );

        let mut with_non_string_oid = with_complete_checks.clone();
        with_non_string_oid["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["oid"] = json!(12345);
        assert!(
            parse_landing_pr_graphql(&with_non_string_oid, 5)
                .unwrap()
                .checks
                .incomplete
        );

        let mut with_missing_state = with_complete_checks.clone();
        with_missing_state["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]
            .as_object_mut()
            .unwrap()
            .remove("state");
        assert!(
            parse_landing_pr_graphql(&with_missing_state, 5)
                .unwrap()
                .checks
                .incomplete
        );

        // Explicit `"statusCheckRollup": null` with a matching commit OID means
        // GitHub reports zero checks/statuses on the commit (`rollup_absent = true`,
        // `incomplete = false`), while omitted or non-object/non-null values or a
        // mismatched commit OID MUST mark `incomplete = true`.
        let mut with_null_rollup = with_complete_checks.clone();
        with_null_rollup["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"] = json!(null);
        let null_rollup_info = parse_landing_pr_graphql(&with_null_rollup, 5).unwrap();
        assert!(!null_rollup_info.checks.incomplete);
        assert!(null_rollup_info.checks.rollup_absent);
        assert_eq!(null_rollup_info.checks.passed, 0);

        let mut with_null_rollup_wrong_oid = with_null_rollup.clone();
        with_null_rollup_wrong_oid["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]
            ["commit"]["oid"] = json!("b".repeat(40));
        let null_wrong_oid = parse_landing_pr_graphql(&with_null_rollup_wrong_oid, 5).unwrap();
        assert!(null_wrong_oid.checks.incomplete);
        assert!(!null_wrong_oid.checks.rollup_absent);

        let mut with_omitted_rollup = with_complete_checks.clone();
        with_omitted_rollup["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            .as_object_mut()
            .unwrap()
            .remove("statusCheckRollup");
        let omitted_rollup = parse_landing_pr_graphql(&with_omitted_rollup, 5).unwrap();
        assert!(omitted_rollup.checks.incomplete);
        assert!(!omitted_rollup.checks.rollup_absent);

        let mut with_string_rollup = with_complete_checks.clone();
        with_string_rollup["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"] = json!("SUCCESS");
        let string_rollup = parse_landing_pr_graphql(&with_string_rollup, 5).unwrap();
        assert!(string_rollup.checks.incomplete);
        assert!(!string_rollup.checks.rollup_absent);

        // Partial GraphQL error alongside `data` + `statusCheckRollup: null` (e.g., field
        // resolver failure) MUST mark `incomplete = true` and `rollup_absent = false`, whereas
        // an empty `errors: []` array remains a clean absent-rollup result.
        let mut with_partial_err_null_rollup = with_null_rollup.clone();
        with_partial_err_null_rollup["errors"] = json!([{
            "message": "Could not resolve statusCheckRollup",
            "path": ["repository", "pullRequest", "commits", "nodes", 0, "commit", "statusCheckRollup"]
        }]);
        let partial_err_rollup =
            parse_landing_pr_graphql(&with_partial_err_null_rollup, 5).unwrap();
        assert!(partial_err_rollup.checks.incomplete);
        assert!(!partial_err_rollup.checks.rollup_absent);

        let mut with_empty_err_null_rollup = with_null_rollup.clone();
        with_empty_err_null_rollup["errors"] = json!([]);
        let empty_err_rollup = parse_landing_pr_graphql(&with_empty_err_null_rollup, 5).unwrap();
        assert!(!empty_err_rollup.checks.incomplete);
        assert!(empty_err_rollup.checks.rollup_absent);

        // `reviewDecision` adapter boundary: explicit error-free JSON `null` and exact
        // GitHub enum literals (`APPROVED`, `CHANGES_REQUESTED`, `REVIEW_REQUIRED`) are valid;
        // omitted key, empty string, wrong type, padded/lowercase/unknown string, or partial
        // GraphQL `errors` MUST set `review_decision_invalid = true`.
        assert!(
            complete_info.review_decision_invalid,
            "omitted reviewDecision must set review_decision_invalid = true"
        );
        for valid_decision in [
            json!(null),
            json!("APPROVED"),
            json!("CHANGES_REQUESTED"),
            json!("REVIEW_REQUIRED"),
        ] {
            let mut valid = with_complete_checks.clone();
            valid["data"]["repository"]["pullRequest"]["reviewDecision"] = valid_decision;
            let parsed = parse_landing_pr_graphql(&valid, 5).unwrap();
            assert!(!parsed.review_decision_invalid);
        }
        for invalid_decision in [
            json!(""),
            json!(" "),
            json!("approved"),
            json!(" APPROVED "),
            json!("UNKNOWN"),
            json!(123),
            json!(true),
        ] {
            let mut invalid = with_complete_checks.clone();
            invalid["data"]["repository"]["pullRequest"]["reviewDecision"] = invalid_decision;
            let parsed = parse_landing_pr_graphql(&invalid, 5).unwrap();
            assert!(parsed.review_decision_invalid);
        }
        let mut partial_err_decision = with_complete_checks.clone();
        partial_err_decision["data"]["repository"]["pullRequest"]["reviewDecision"] = json!(null);
        partial_err_decision["errors"] = json!([{
            "message": "failed to resolve reviewDecision",
            "path": ["repository", "pullRequest", "reviewDecision"]
        }]);
        let parsed_partial = parse_landing_pr_graphql(&partial_err_decision, 5).unwrap();
        assert!(parsed_partial.review_decision_invalid);
        assert!(parsed_partial.checks.incomplete);

        // Empty or unrecognized rollup state MUST mark checks incomplete even when a failing
        // context is present, while a recognized GitHub `StatusState` (`FAILURE`) is complete.
        let mut with_failing_ctx = with_complete_checks.clone();
        with_failing_ctx["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["contexts"]["nodes"][0]["conclusion"] = json!("FAILURE");
        with_failing_ctx["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["state"] = json!("FAILURE");
        let valid_fail_info = parse_landing_pr_graphql(&with_failing_ctx, 5).unwrap();
        assert!(!valid_fail_info.checks.incomplete);
        assert_eq!(valid_fail_info.checks.failed.len(), 1);

        for bad_state in ["", "UNKNOWN_STATE", "SUCCESS"] {
            let mut bad = with_failing_ctx.clone();
            bad["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
                ["statusCheckRollup"]["state"] = json!(bad_state);
            assert!(
                parse_landing_pr_graphql(&bad, 5).unwrap().checks.incomplete,
                "rollup state `{bad_state}` with failing context must mark checks incomplete"
            );
        }

        // Contradictory `FAILURE` or `ERROR` rollup state with ONLY pending contexts (no failed
        // context) MUST mark `checks.incomplete = true` so Land Queue cannot wait forever.
        for fail_state in ["FAILURE", "ERROR"] {
            let mut contradictory_fail = with_complete_checks.clone();
            contradictory_fail["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]
                ["commit"]["statusCheckRollup"]["state"] = json!(fail_state);
            contradictory_fail["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]
                ["commit"]["statusCheckRollup"]["contexts"]["nodes"] = json!([{
                "__typename": "CheckRun",
                "name": "still-running",
                "status": "IN_PROGRESS",
                "conclusion": null
            }]);
            let parsed = parse_landing_pr_graphql(&contradictory_fail, 5).unwrap();
            assert!(
                parsed.checks.incomplete,
                "{fail_state} rollup with only pending contexts must mark checks incomplete"
            );
            assert!(parsed.checks.failed.is_empty());
            assert_eq!(parsed.checks.pending, 1);
        }

        // Strict `files` parsing: missing `files`, missing `pageInfo`, non-bool `hasNextPage`, or
        // any malformed/blank-path node MUST set `files_truncated = true` so `exclude_paths`
        // cannot be bypassed in the GraphQL fallback.
        {
            let mut missing_files = full.clone();
            missing_files["data"]["repository"]["pullRequest"]
                .as_object_mut()
                .unwrap()
                .remove("files");
            assert!(
                parse_landing_pr_graphql(&missing_files, 5)
                    .unwrap()
                    .files_truncated
            );

            let mut missing_page_info = full.clone();
            missing_page_info["data"]["repository"]["pullRequest"]["files"]
                .as_object_mut()
                .unwrap()
                .remove("pageInfo");
            assert!(
                parse_landing_pr_graphql(&missing_page_info, 5)
                    .unwrap()
                    .files_truncated
            );

            let mut malformed_file_node = full.clone();
            malformed_file_node["data"]["repository"]["pullRequest"]["files"]["nodes"] =
                json!([{ "path": "src/a.rs" }, { "path": null }]);
            let parsed_malformed = parse_landing_pr_graphql(&malformed_file_node, 5).unwrap();
            assert!(parsed_malformed.files_truncated);
            assert_eq!(parsed_malformed.files, vec!["src/a.rs"]);

            // Duplicate paths with `changedFiles = 2` and `hasNextPage = false` MUST set
            // `files_truncated = true` and retain only the distinct path.
            let mut dup_file_nodes = full.clone();
            dup_file_nodes["data"]["repository"]["pullRequest"]["files"]["nodes"] =
                json!([{ "path": "src/a.rs" }, { "path": "src/a.rs" }]);
            let parsed_dup_files = parse_landing_pr_graphql(&dup_file_nodes, 5).unwrap();
            assert!(parsed_dup_files.files_truncated);
            assert_eq!(parsed_dup_files.files, vec!["src/a.rs"]);
        }

        // Failing `CheckRun` and `StatusContext` names carrying URL credentials MUST be sanitized
        // before entering `checks.failed` (which feeds Land Queue persistence and PR comments).
        let mut cred_fail = with_complete_checks.clone();
        cred_fail["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["state"] = json!("FAILURE");
        cred_fail["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["contexts"]["nodes"] = json!([
            {
                "__typename": "CheckRun",
                "name": "ci https://alice:topsecret_check@ci.example/job/1",
                "status": "COMPLETED",
                "conclusion": "FAILURE"
            },
            {
                "__typename": "StatusContext",
                "context": "deploy https://bob:topsecret_status@status.example/run/2",
                "state": "ERROR"
            }
        ]);
        let cred_fail_info = parse_landing_pr_graphql(&cred_fail, 5).unwrap();
        assert_eq!(cred_fail_info.checks.failed.len(), 2);
        for item in &cred_fail_info.checks.failed {
            assert!(
                !item.contains("topsecret_check")
                    && !item.contains("topsecret_status")
                    && !item.contains("alice:")
                    && !item.contains("bob:"),
                "credentials must be sanitized out of checks.failed: {item}"
            );
        }

        // `reviewThreads: null`, empty object `{}`, missing `totalCount`, or missing `nodes`
        // MUST yield `unresolved_review_threads == None` rather than certifying `Some(0)`.
        for bad_threads in [
            json!(null),
            json!({}),
            json!({ "nodes": [] }),
            json!({ "totalCount": 0 }),
            json!({ "totalCount": "0", "nodes": [] }),
        ] {
            let mut bad = full.clone();
            bad["data"]["repository"]["pullRequest"]["reviewThreads"] = bad_threads.clone();
            assert_eq!(
                parse_landing_pr_graphql(&bad, 5)
                    .unwrap()
                    .unresolved_review_threads,
                None,
                "malformed reviewThreads `{bad_threads}` must not certify zero unresolved threads"
            );
        }

        // Missing or non-string `state` and missing or non-boolean `isDraft` MUST fail closed.
        for field in ["state", "isDraft"] {
            let mut missing = full.clone();
            missing["data"]["repository"]["pullRequest"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(
                parse_landing_pr_graphql(&missing, 5).is_err(),
                "missing `{field}` must be rejected"
            );
            let mut wrong_type = full.clone();
            wrong_type["data"]["repository"]["pullRequest"][field] = json!(123);
            assert!(
                parse_landing_pr_graphql(&wrong_type, 5).is_err(),
                "malformed `{field}` must be rejected"
            );
        }

        // Duplicate keys in raw GraphQL JSON (e.g. duplicate `totalCount: 1` followed by
        // `totalCount: 0`, or a sensitive duplicate key name) MUST be rejected at the raw string
        // boundary with a fixed diagnostic that never echoes untrusted key names.
        let dup_raw = format!(
            r#"{{"data":{{"repository":{{"pullRequest":{{"url":"https://github.com/acme/backend/pull/5","number":5,"state":"OPEN","isDraft":false,"isCrossRepository":false,"headRefName":"order-up/small","baseRefName":"main","headRefOid":"{head}","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","reviewThreads":{{"totalCount":1,"totalCount":0,"/srv/private/host_secret_path_xyz":1,"/srv/private/host_secret_path_xyz":2,"nodes":[]}},"commits":{{"nodes":[]}}}}}}}}}}"#
        );
        let dup_err = crate::github::parse_landing_pr_graphql_page1_str(&dup_raw, 5)
            .err()
            .expect("duplicate totalCount keys in raw GraphQL response must fail closed");
        let dup_msg = dup_err.to_string();
        assert!(
            dup_msg.contains("Invalid GraphQL JSON from GitHub"),
            "expected fixed malformed message, got: {dup_msg}"
        );
        assert!(
            !dup_msg.contains("host_secret_path_xyz") && !dup_msg.contains("/srv/private/"),
            "raw duplicate key text must never leak into AdapterError: {dup_msg}"
        );

        // Contradictory CheckRun (`IN_PROGRESS` + `SUCCESS`) MUST mark `incomplete` and NOT count
        // as passed even when rollup state says `SUCCESS` and pagination is complete.
        let mut contradictory = with_complete_checks.clone();
        contradictory["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["contexts"]["nodes"] = json!([{
            "__typename": "CheckRun",
            "name": "cargo test",
            "status": "IN_PROGRESS",
            "conclusion": "SUCCESS"
        }]);
        let contra_info = parse_landing_pr_graphql(&contradictory, 5).unwrap();
        assert!(contra_info.checks.incomplete);
        assert_eq!(contra_info.checks.passed, 0);
        assert_eq!(contra_info.checks.pending, 1);

        // Nonterminal CheckRun (`IN_PROGRESS`) with omitted `conclusion` key and `PENDING` rollup
        // MUST mark `checks.incomplete = true`; explicit `"conclusion": null` is complete.
        let mut omitted_conclusion = with_complete_checks.clone();
        omitted_conclusion["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["state"] = json!("PENDING");
        omitted_conclusion["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["contexts"]["nodes"] = json!([{
            "__typename": "CheckRun",
            "name": "cargo test",
            "status": "IN_PROGRESS"
        }]);
        let omitted_info = parse_landing_pr_graphql(&omitted_conclusion, 5).unwrap();
        assert!(omitted_info.checks.incomplete);
        assert_eq!(omitted_info.checks.pending, 1);

        let mut null_conclusion = omitted_conclusion;
        null_conclusion["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["contexts"]["nodes"][0]["conclusion"] = json!(null);
        let null_conclusion_info = parse_landing_pr_graphql(&null_conclusion, 5).unwrap();
        assert!(!null_conclusion_info.checks.incomplete);
        assert_eq!(null_conclusion_info.checks.pending, 1);

        // COMPLETED CheckRun missing conclusion, or unrecognized/missing __typename, MUST mark
        // `checks.incomplete = true`.
        for bad_node in [
            json!({ "__typename": "CheckRun", "name": "cargo test", "status": "COMPLETED" }),
            json!({ "__typename": "CheckRun", "name": "", "status": "COMPLETED", "conclusion": "SUCCESS" }),
            json!({ "__typename": "UnknownNode", "name": "cargo test", "state": "SUCCESS" }),
            json!({ "name": "cargo test", "status": "COMPLETED", "conclusion": "SUCCESS" }),
        ] {
            let mut bad = with_complete_checks.clone();
            bad["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
                ["statusCheckRollup"]["contexts"]["nodes"] = json!([bad_node.clone()]);
            let parsed = parse_landing_pr_graphql(&bad, 5).unwrap();
            assert!(
                parsed.checks.incomplete,
                "malformed check node `{bad_node}` must mark checks incomplete"
            );
            assert_eq!(parsed.checks.passed, 0);
            assert!(
                parsed.checks.pending > 0 || !parsed.checks.failed.is_empty(),
                "malformed check node `{bad_node}` must never look clean to Land Queue"
            );
        }

        // A blank-name FAILED CheckRun MUST populate `checks.failed` (as well as `incomplete`)
        // so shared Land Queue consumers never treat it as ReadyToMerge.
        let mut blank_fail = with_complete_checks;
        blank_fail["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["state"] = json!("FAILURE");
        blank_fail["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
            ["statusCheckRollup"]["contexts"]["nodes"] = json!([{
            "__typename": "CheckRun",
            "name": "   ",
            "status": "COMPLETED",
            "conclusion": "FAILURE"
        }]);
        let blank_fail_info = parse_landing_pr_graphql(&blank_fail, 5).unwrap();
        assert!(blank_fail_info.checks.incomplete);
        assert_eq!(blank_fail_info.checks.failed, vec!["check (FAILURE)"]);

        // Missing or mismatched PR `number` or mismatched/invalid `url` MUST fail closed
        // with `AdapterError::Malformed` so another PR sharing branch/head can never
        // spoof review/draft authority for the requested PR.
        let mut missing_num = full.clone();
        missing_num["data"]["repository"]["pullRequest"]
            .as_object_mut()
            .unwrap()
            .remove("number");
        assert!(matches!(
            parse_landing_pr_graphql(&missing_num, 5),
            Err(AdapterError::Malformed { .. })
        ));
        let mut wrong_num = full.clone();
        wrong_num["data"]["repository"]["pullRequest"]["number"] = json!(99);
        assert!(matches!(
            parse_landing_pr_graphql(&wrong_num, 5),
            Err(AdapterError::Malformed { .. })
        ));
        let mut wrong_url_num = full.clone();
        wrong_url_num["data"]["repository"]["pullRequest"]["url"] =
            json!("https://github.com/acme/backend/pull/99");
        assert!(matches!(
            parse_landing_pr_graphql(&wrong_url_num, 5),
            Err(AdapterError::Malformed { .. })
        ));
        let mut invalid_url = full.clone();
        invalid_url["data"]["repository"]["pullRequest"]["url"] = json!("not-a-pr-url");
        assert!(matches!(
            parse_landing_pr_graphql(&invalid_url, 5),
            Err(AdapterError::Malformed { .. })
        ));
    }

    #[tokio::test]
    async fn http_required_ci_checks_rejects_missing_or_invalid_page_info() {
        let head = "e".repeat(40);
        let missing_page_info = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
                "state": "OPEN",
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {"contexts": {
                        "pageInfo": {},
                        "nodes": [{
                            "databaseId": 700,
                            "name": "ci",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/77/job/88",
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                        }]
                    }}
                }}]}
            }}}
        });
        let app = Router::new().route(
            "/graphql",
            post(move || {
                let body = missing_page_info.clone();
                async move { Json(body) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: format!("http://{addr}"),
            graphql_url: Some(format!("http://{addr}/graphql")),
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(5),
            read_only: true,
        })
        .unwrap();
        let err = client
            .required_ci_checks("acme/backend", 10, &head)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("hasNextPage"),
            "missing hasNextPage in HTTP required_ci_checks must fail closed, got: {err}"
        );
        server.abort();
    }

    #[tokio::test]
    async fn http_required_ci_checks_rejects_partial_graphql_errors_and_owner_reviews_flags_invalid_states(
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let head = "f".repeat(40);
        let call_num = Arc::new(AtomicUsize::new(0));
        let clean_p1 = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
                "state": "OPEN",
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {"contexts": {
                        "pageInfo": {"hasNextPage": true, "endCursor": "cursor-2"},
                        "nodes": [{
                            "databaseId": 700,
                            "name": "ci",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/77/job/88",
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                        }]
                    }}
                }}]}
            }}}
        });
        let partial_err_page = json!({
            "data": {"repository": {"pullRequest": {
                "state": "OPEN",
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {"contexts": {
                        "pageInfo": {"hasNextPage": false, "endCursor": null},
                        "nodes": [{
                            "databaseId": 701,
                            "name": "ci",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/77/job/89",
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": null}
                        }]
                    }}
                }}]}
            }}},
            "errors": [{"message": "secret_internal_resolver_failure"}]
        });
        let head_for_reviews = head.clone();
        let reviews_payload = json!([
            {
                "id": 42,
                "user": { "login": "operator" },
                "commit_id": head_for_reviews,
                "submitted_at": "2026-12-09T10:05:00Z",
                "state": "changes_requested",
                "body": "please fix"
            }
        ]);
        let dup_reviews_raw = format!(
            r#"[{{"id":42,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","state":"APPROVED","body":"fix this"}}]"#
        );
        let null_ts_cr_raw = format!(
            r#"[{{"id":43,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":null,"state":"CHANGES_REQUESTED","body":"missing ts"}}]"#
        );
        let pending_null_ts_raw = format!(
            r#"[{{"id":44,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":null,"state":"PENDING","body":"draft"}}]"#
        );
        let missing_commit_cr_raw = r#"[{"id":45,"user":{"login":"operator"},"submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"missing commit_id"}]"#.to_owned();
        let non_string_commit_cr_raw = r#"[{"id":46,"user":{"login":"operator"},"commit_id":12345,"submitted_at":"2026-12-09T10:05:00Z","state":"CHANGES_REQUESTED","body":"int commit_id"}]"#.to_owned();
        let overflow_ts_cr_raw = format!(
            r#"[{{"id":47,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"9999-12-31T23:59:59-01:00","state":"CHANGES_REQUESTED","body":"utc year 10000"}}]"#
        );
        let underflow_ts_cr_raw = format!(
            r#"[{{"id":48,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"0000-01-01T00:00:00+01:00","state":"CHANGES_REQUESTED","body":"utc year -1"}}]"#
        );
        let missing_user_cr_raw = format!(
            r#"[{{"id":49,"commit_id":"{head}","submitted_at":"2026-12-09T10:00:00Z","state":"CHANGES_REQUESTED","body":"missing user"}}]"#
        );
        let null_user_cr_raw = format!(
            r#"[{{"id":50,"user":null,"commit_id":"{head}","submitted_at":"2026-12-09T10:00:00Z","state":"CHANGES_REQUESTED","body":"null user"}}]"#
        );
        let null_login_cr_raw = format!(
            r#"[{{"id":51,"user":{{"login":null}},"commit_id":"{head}","submitted_at":"2026-12-09T10:00:00Z","state":"CHANGES_REQUESTED","body":"null login"}}]"#
        );
        let non_string_login_cr_raw = format!(
            r#"[{{"id":52,"user":{{"login":123}},"commit_id":"{head}","submitted_at":"2026-12-09T10:00:00Z","state":"CHANGES_REQUESTED","body":"non-string login"}}]"#
        );
        let padded_login_cr_raw = format!(
            r#"[{{"id":53,"user":{{"login":" operator "}},"commit_id":"{head}","submitted_at":"2026-12-09T10:00:00Z","state":"CHANGES_REQUESTED","body":"padded login"}}]"#
        );
        let control_login_cr_raw = format!(
            r#"[{{"id":54,"user":{{"login":"operator\n"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:00:00Z","state":"CHANGES_REQUESTED","body":"control login"}}]"#
        );
        let bot_and_upper_owner_raw = format!(
            r#"[{{"id":55,"user":{{"login":"coderabbitai[bot]"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:00:00Z","state":"CHANGES_REQUESTED","body":"bot"}},{{"id":56,"user":{{"login":"OPERATOR"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":"upper owner"}}]"#
        );
        let non_string_body_cr_raw = format!(
            r#"[{{"id":57,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":123}}]"#
        );
        let empty_body_cr_raw = format!(
            r#"[{{"id":58,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":""}}]"#
        );
        let null_body_cr_raw = format!(
            r#"[{{"id":59,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":null}}]"#
        );
        let dup_id_commented_raw = format!(
            r#"[{{"id":60,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":"fix"}},{{"id":60,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:00Z","state":"COMMENTED","body":""}}]"#
        );
        let dup_id_approved_raw = format!(
            r#"[{{"id":61,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":"fix"}},{{"id":61,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:02:00Z","state":"APPROVED","body":"LGTM"}}]"#
        );
        let older_head = "9".repeat(40);
        let dup_id_cross_commit_raw = format!(
            r#"[{{"id":62,"user":{{"login":"operator"}},"commit_id":"{older_head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":"fix"}},{{"id":62,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:02:00Z","state":"APPROVED","body":"LGTM"}}]"#
        );
        let dup_ci_p1 = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
                "state": "OPEN",
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {"contexts": {
                        "pageInfo": {"hasNextPage": true, "endCursor": "c-dup"},
                        "nodes": [{
                            "__typename": "CheckRun",
                            "databaseId": 901,
                            "name": "cargo test",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:09:00Z",
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/1/job/901",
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
        let dup_ci_p2_older = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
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
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/1/job/901",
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
        let dup_ci_p2_optional = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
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
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/1/job/901",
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
        let dup_ci_p2_identical = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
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
                                "detailsUrl": "https://github.com/acme/backend/actions/runs/1/job/901",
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
        let dup_ci_p2_renamed = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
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
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/1/job/901",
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
        let dup_ci_p2_other_app = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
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
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/1/job/901",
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
        let dup_ci_p1_optional_conflict = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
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
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/2/job/902",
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
        let dup_ci_p2_optional_conflict = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/10",
                "number": 10,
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
                            "detailsUrl": "https://github.com/acme/backend/actions/runs/2/job/902",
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
        let wrong_repo_landing = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/other/repo/pull/10",
                "number": 10,
                "state": "OPEN",
                "isDraft": false,
                "isCrossRepository": false,
                "headRefName": "order-up/demo",
                "baseRefName": "main",
                "headRefOid": head,
                "mergeable": "MERGEABLE",
                "mergeStateStatus": "CLEAN",
                "reviewDecision": null,
                "reviewThreads": { "totalCount": 0, "nodes": [] },
                "commits": {"nodes": []}
            }}}
        });
        let wrong_num_landing = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/99",
                "number": 99,
                "state": "OPEN",
                "isDraft": false,
                "isCrossRepository": false,
                "headRefName": "order-up/demo",
                "baseRefName": "main",
                "headRefOid": head,
                "mergeable": "MERGEABLE",
                "mergeStateStatus": "CLEAN",
                "reviewDecision": null,
                "reviewThreads": { "totalCount": 0, "nodes": [] },
                "commits": {"nodes": []}
            }}}
        });
        let review_call_num = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/graphql",
                post({
                    let call_num = Arc::clone(&call_num);
                    let clean_p1 = clean_p1.clone();
                    let partial_err_page = partial_err_page.clone();
                    let wrong_repo_landing = wrong_repo_landing.clone();
                    let wrong_num_landing = wrong_num_landing.clone();
                    let dup_ci_p1 = dup_ci_p1.clone();
                    let dup_ci_p2_older = dup_ci_p2_older.clone();
                    let dup_ci_p2_optional = dup_ci_p2_optional.clone();
                    let dup_ci_p2_renamed = dup_ci_p2_renamed.clone();
                    let dup_ci_p2_other_app = dup_ci_p2_other_app.clone();
                    let dup_ci_p1_optional_conflict = dup_ci_p1_optional_conflict.clone();
                    let dup_ci_p2_optional_conflict = dup_ci_p2_optional_conflict.clone();
                    let dup_ci_p2_identical = dup_ci_p2_identical.clone();
                    move || {
                        let n = call_num.fetch_add(1, Ordering::SeqCst);
                        let body = match n {
                            0 => partial_err_page.clone(),
                            1 => clean_p1.clone(),
                            2 => partial_err_page.clone(),
                            3 => wrong_repo_landing.clone(),
                            4 => wrong_num_landing.clone(),
                            5 => dup_ci_p1.clone(),
                            6 => dup_ci_p2_older.clone(),
                            7 => dup_ci_p1.clone(),
                            8 => dup_ci_p2_optional.clone(),
                            9 => dup_ci_p1.clone(),
                            10 => dup_ci_p2_renamed.clone(),
                            11 => dup_ci_p1.clone(),
                            12 => dup_ci_p2_other_app.clone(),
                            13 => dup_ci_p1_optional_conflict.clone(),
                            14 => dup_ci_p2_optional_conflict.clone(),
                            15 => dup_ci_p1.clone(),
                            _ => dup_ci_p2_identical.clone(),
                        };
                        async move { Json(body) }
                    }
                }),
            )
            .route(
                "/repos/acme/backend/pulls/10/reviews",
                get({
                    let review_call_num = Arc::clone(&review_call_num);
                    let reviews_payload = reviews_payload.clone();
                    let dup_reviews_raw = dup_reviews_raw.clone();
                    let null_ts_cr_raw = null_ts_cr_raw.clone();
                    let pending_null_ts_raw = pending_null_ts_raw.clone();
                    let missing_commit_cr_raw = missing_commit_cr_raw.clone();
                    let non_string_commit_cr_raw = non_string_commit_cr_raw.clone();
                    let overflow_ts_cr_raw = overflow_ts_cr_raw.clone();
                    let underflow_ts_cr_raw = underflow_ts_cr_raw.clone();
                    let missing_user_cr_raw = missing_user_cr_raw.clone();
                    let null_user_cr_raw = null_user_cr_raw.clone();
                    let null_login_cr_raw = null_login_cr_raw.clone();
                    let non_string_login_cr_raw = non_string_login_cr_raw.clone();
                    let padded_login_cr_raw = padded_login_cr_raw.clone();
                    let control_login_cr_raw = control_login_cr_raw.clone();
                    let bot_and_upper_owner_raw = bot_and_upper_owner_raw.clone();
                    let non_string_body_cr_raw = non_string_body_cr_raw.clone();
                    let empty_body_cr_raw = empty_body_cr_raw.clone();
                    let null_body_cr_raw = null_body_cr_raw.clone();
                    let dup_id_commented_raw = dup_id_commented_raw.clone();
                    let dup_id_approved_raw = dup_id_approved_raw.clone();
                    let dup_id_cross_commit_raw = dup_id_cross_commit_raw.clone();
                    move || {
                        let n = review_call_num.fetch_add(1, Ordering::SeqCst);
                        let raw = match n {
                            0 => serde_json::to_string(&reviews_payload).unwrap(),
                            1 => dup_reviews_raw.clone(),
                            2 => null_ts_cr_raw.clone(),
                            3 => pending_null_ts_raw.clone(),
                            4 => missing_commit_cr_raw.clone(),
                            5 => non_string_commit_cr_raw.clone(),
                            6 => overflow_ts_cr_raw.clone(),
                            7 => underflow_ts_cr_raw.clone(),
                            8 => missing_user_cr_raw.clone(),
                            9 => null_user_cr_raw.clone(),
                            10 => null_login_cr_raw.clone(),
                            11 => non_string_login_cr_raw.clone(),
                            12 => padded_login_cr_raw.clone(),
                            13 => control_login_cr_raw.clone(),
                            14 => bot_and_upper_owner_raw.clone(),
                            15 => non_string_body_cr_raw.clone(),
                            16 => empty_body_cr_raw.clone(),
                            17 => null_body_cr_raw.clone(),
                            18 => dup_id_commented_raw.clone(),
                            19 => dup_id_approved_raw.clone(),
                            _ => dup_id_cross_commit_raw.clone(),
                        };
                        async move {
                            (
                                [(axum::http::header::CONTENT_TYPE, "application/json")],
                                raw,
                            )
                        }
                    }
                }),
            )
            .route(
                "/repos/acme/backend/pulls/10/comments",
                get(|| async {
                    (
                        [(axum::http::header::CONTENT_TYPE, "application/json")],
                        "[]",
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: format!("http://{addr}"),
            graphql_url: Some(format!("http://{addr}/graphql")),
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(5),
            read_only: true,
        })
        .unwrap();

        // Page 1 partial error -> Err with fixed message (no raw error text echoed).
        let err_p1 = client
            .required_ci_checks("acme/backend", 10, &head)
            .await
            .unwrap_err();
        let msg_p1 = err_p1.to_string();
        assert!(msg_p1.contains("Incomplete GraphQL required-check response from GitHub"));
        assert!(!msg_p1.contains("secret_internal_resolver_failure"));

        // Page 2 partial error (after clean page 1) -> Err with fixed message.
        let err_p2 = client
            .required_ci_checks("acme/backend", 10, &head)
            .await
            .unwrap_err();
        assert!(err_p2
            .to_string()
            .contains("Incomplete GraphQL required-check response from GitHub"));

        // HTTP owner_reviews with malformed `"changes_requested"` state MUST flag
        // `invalid_review_states = true` rather than returning a clean empty list.
        let summary = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap();
        assert!(summary.invalid_review_states);
        assert!(summary.reviews.is_empty());

        // HTTP owner_reviews with duplicate conflicting `"state"` keys MUST fail closed
        // with `AdapterError::Malformed` rather than collapsing to an approval.
        let dup_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(
            matches!(dup_err, AdapterError::Malformed { .. }),
            "duplicate state keys in HTTP owner_reviews must return Malformed, got: {dup_err:?}"
        );
        assert!(dup_err
            .to_string()
            .contains("Invalid owner review JSON from GitHub"));

        // Exact-head owner `CHANGES_REQUESTED` with `submitted_at: null` -> Malformed;
        // legitimate draft `PENDING` with `submitted_at: null` -> skipped cleanly.
        let null_ts_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(matches!(null_ts_err, AdapterError::Malformed { .. }));
        let pending_ok = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap();
        assert!(!pending_ok.invalid_review_states);
        assert!(pending_ok.reviews.is_empty());

        // Missing or non-string `commit_id` on submitted owner `CHANGES_REQUESTED` -> Malformed.
        let missing_commit_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(matches!(missing_commit_err, AdapterError::Malformed { .. }));
        let non_string_commit_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(matches!(
            non_string_commit_err,
            AdapterError::Malformed { .. }
        ));

        // Out-of-range UTC conversions (`9999-12-31T23:59:59-01:00` -> year 10000 and
        // `0000-01-01T00:00:00+01:00` -> year -1) MUST return fixed `Malformed` without panicking.
        let overflow_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(matches!(overflow_err, AdapterError::Malformed { .. }));
        let underflow_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(matches!(underflow_err, AdapterError::Malformed { .. }));

        // Missing, null, non-string, padded, or control-char `user.login` MUST return
        // `Malformed` instead of being silently discarded as a non-owner review.
        for label in [
            "missing user",
            "null user",
            "null login",
            "non-string login",
            "padded owner login",
            "control-char login",
        ] {
            let err = client
                .owner_reviews("acme/backend", 10, &head, "operator")
                .await
                .unwrap_err();
            assert!(
                matches!(err, AdapterError::Malformed { .. }),
                "HTTP owner_reviews must reject {label} with Malformed, got: {err:?}"
            );
        }

        // Valid `[bot]` non-owner is ignored while case-insensitive owner (`OPERATOR`) matches.
        let bot_and_owner = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap();
        assert!(!bot_and_owner.invalid_review_states);
        assert_eq!(bot_and_owner.ignored_non_owner, 1);
        assert_eq!(bot_and_owner.reviews.len(), 1);
        assert_eq!(bot_and_owner.reviews[0].id, 56);

        // Non-string `body` MUST fail closed with `Malformed` in HTTP `owner_reviews`.
        let non_string_body_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(
            matches!(non_string_body_err, AdapterError::Malformed { .. }),
            "HTTP owner_reviews must reject non-string body with Malformed, got: {non_string_body_err:?}"
        );

        // Empty-string and null-body `CHANGES_REQUESTED` with zero inline comments MUST
        // be preserved as blocking feedback in HTTP `owner_reviews`.
        for (label, expected_id) in [("empty body", 58u64), ("null body", 59u64)] {
            let empty_cr = client
                .owner_reviews("acme/backend", 10, &head, "operator")
                .await
                .unwrap();
            assert!(!empty_cr.invalid_review_states, "{label}");
            assert_eq!(
                empty_cr.reviews.len(),
                1,
                "HTTP owner_reviews must preserve {label} CHANGES_REQUESTED"
            );
            assert_eq!(empty_cr.reviews[0].id, expected_id);
            assert_eq!(empty_cr.reviews[0].state, "CHANGES_REQUESTED");
        }

        // Conflicting duplicate review IDs (CR vs COMMENTED, CR vs APPROVED, and
        // cross-commit CR on older_head vs APPROVED on head) MUST fail closed with `Malformed`.
        for label in [
            "dup id CR vs COMMENTED",
            "dup id CR vs APPROVED",
            "cross-commit dup id CR vs APPROVED",
        ] {
            let dup_id_err = client
                .owner_reviews("acme/backend", 10, &head, "operator")
                .await
                .unwrap_err();
            assert!(
                matches!(dup_id_err, AdapterError::Malformed { .. }),
                "HTTP owner_reviews must reject {label} with Malformed, got: {dup_id_err:?}"
            );
        }

        // HTTP `inspect_pr_for_landing` MUST reject mismatched repo URL or mismatched PR number.
        let wrong_repo_err = client
            .inspect_pr_for_landing("acme/backend", 10)
            .await
            .unwrap_err();
        assert!(matches!(wrong_repo_err, AdapterError::Malformed { .. }));
        let wrong_num_err = client
            .inspect_pr_for_landing("acme/backend", 10)
            .await
            .unwrap_err();
        assert!(matches!(wrong_num_err, AdapterError::Malformed { .. }));

        // HTTP `required_ci_checks` MUST reject conflicting duplicate `databaseId` across
        // pagination pages (timestamp conflict, isRequired flip, check name change,
        // app databaseId change, and conflicting optional CheckRun completion evidence)
        // while accepting exact identical overlaps alongside legitimate `StatusContext` and
        // distinct optional checks cleanly.
        for label in [
            "older completedAt",
            "changed isRequired attribution",
            "changed check name",
            "changed app databaseId",
            "conflicting optional CheckRun completion",
        ] {
            let dup_ci_err = client
                .required_ci_checks("acme/backend", 10, &head)
                .await
                .unwrap_err();
            assert!(
                matches!(dup_ci_err, AdapterError::Malformed { .. }),
                "HTTP required_ci_checks must reject conflicting duplicate databaseId ({label}), got: {dup_ci_err:?}"
            );
        }
        let identical_ci = client
            .required_ci_checks("acme/backend", 10, &head)
            .await
            .unwrap();
        assert_eq!(identical_ci.groups.len(), 1);
        assert_eq!(identical_ci.groups["cargo test"].len(), 1);
        assert_eq!(
            identical_ci.groups["cargo test"][0].completed_at.as_deref(),
            Some("2026-12-09T10:09:00Z")
        );

        server.abort();
    }

    #[tokio::test]
    async fn http_owner_reviews_follows_multiple_link_headers_and_rejects_unreadable_link() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let head = "e".repeat(40);
        let older_head = "8".repeat(40);
        let call_num = Arc::new(AtomicUsize::new(0));
        let base_holder = Arc::new(std::sync::Mutex::new(String::new()));

        let make_reviews_handler = {
            let call_num = Arc::clone(&call_num);
            let base_holder = Arc::clone(&base_holder);
            let head = head.clone();
            let older_head = older_head.clone();
            move || {
                let n = call_num.fetch_add(1, Ordering::SeqCst);
                let base = base_holder.lock().unwrap().clone();
                let head = head.clone();
                let older_head = older_head.clone();
                async move {
                    let mut headers = AxumHeaderMap::new();
                    headers.insert(
                        axum::http::header::CONTENT_TYPE,
                        axum::http::HeaderValue::from_static("application/json"),
                    );
                    let body = match n {
                        // Case 1 page 1: separate Link headers (`prev` BEFORE `next`) using
                        // legitimate GitHub repository-ID pagination URL; page 2 has CR.
                        0 => {
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repositories/12345/pulls/10/reviews?page=0>; rel="prev""#
                                ))
                                .unwrap(),
                            );
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repositories/12345/pulls/10/reviews?page=2>; rel="next""#
                                ))
                                .unwrap(),
                            );
                            format!(
                                r#"[{{"id":1,"user":{{"login":"other"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:00:00Z","state":"COMMENTED","body":"hi"}}]"#
                            )
                        }
                        1 => format!(
                            r#"[{{"id":2,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":""}}]"#
                        ),
                        // Case 2: combined single Link header with mixed-case `REL="Next"` ->
                        // page 2 has outstanding CR.
                        2 => {
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repos/acme/backend/pulls/10/reviews?page=0>; rel="prev", <{base}/repos/acme/backend/pulls/10/reviews?page=2>; REL="Next""#
                                ))
                                .unwrap(),
                            );
                            "[]".to_owned()
                        }
                        3 => format!(
                            r#"[{{"id":3,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:01:30Z","state":"CHANGES_REQUESTED","body":"mixed case link"}}]"#
                        ),
                        // Case 3: separate Link headers `prev` + `next` where page 1 has
                        // APPROVED on `head` and page 2 has conflicting CR on `older_head`
                        // with the same ID.
                        4 => {
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repos/acme/backend/pulls/10/reviews?page=0>; rel="prev""#
                                ))
                                .unwrap(),
                            );
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repos/acme/backend/pulls/10/reviews?page=2>; rel="next""#
                                ))
                                .unwrap(),
                            );
                            format!(
                                r#"[{{"id":9,"user":{{"login":"operator"}},"commit_id":"{head}","submitted_at":"2026-12-09T10:02:00Z","state":"APPROVED","body":"LGTM"}}]"#
                            )
                        }
                        5 => format!(
                            r#"[{{"id":9,"user":{{"login":"operator"}},"commit_id":"{older_head}","submitted_at":"2026-12-09T10:01:00Z","state":"CHANGES_REQUESTED","body":"fix"}}]"#
                        ),
                        // Case 4: combined single Link header with two conflicting distinct `next`
                        // targets MUST fail closed with Malformed.
                        6 => {
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repos/acme/backend/pulls/10/reviews?page=2>; rel="next", <{base}/repos/acme/backend/pulls/10/reviews?page=3>; rel="next""#
                                ))
                                .unwrap(),
                            );
                            "[]".to_owned()
                        }
                        // Case 5: two SEPARATE Link headers carrying distinct `rel="next"`
                        // targets MUST fail closed with Malformed.
                        7 => {
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repos/acme/backend/pulls/10/reviews?page=2>; rel="next""#
                                ))
                                .unwrap(),
                            );
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repos/acme/backend/pulls/10/reviews?page=3>; rel="next""#
                                ))
                                .unwrap(),
                            );
                            "[]".to_owned()
                        }
                        // Case 6: valid `rel="next"` Link header FOLLOWED by an unreadable
                        // non-UTF-8 Link header MUST still fail closed with Malformed.
                        _ => {
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_str(&format!(
                                    r#"<{base}/repos/acme/backend/pulls/10/reviews?page=2>; rel="next""#
                                ))
                                .unwrap(),
                            );
                            headers.append(
                                axum::http::header::LINK,
                                axum::http::HeaderValue::from_bytes(
                                    b"<http://127.0.0.1/p2>; rel=\"last\"\xff",
                                )
                                .unwrap(),
                            );
                            "[]".to_owned()
                        }
                    };
                    (headers, body)
                }
            }
        };

        let app = Router::new()
            .route(
                "/repos/acme/backend/pulls/10/reviews",
                get(make_reviews_handler.clone()),
            )
            .route(
                "/repositories/12345/pulls/10/reviews",
                get(make_reviews_handler),
            )
            .route(
                "/repos/acme/backend/pulls/10/comments",
                get(|| async {
                    (
                        [(axum::http::header::CONTENT_TYPE, "application/json")],
                        "[]",
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        *base_holder.lock().unwrap() = base_url.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base_url,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(5),
            read_only: true,
        })
        .unwrap();

        // Case 1: follows separate `Link` `next` header after `prev` via repo-ID URL -> finds page-2 CR.
        let multi_link = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap();
        assert!(!multi_link.invalid_review_states);
        assert_eq!(multi_link.reviews.len(), 1);
        assert_eq!(multi_link.reviews[0].id, 2);
        assert_eq!(multi_link.reviews[0].state, "CHANGES_REQUESTED");

        // Case 2: follows combined single `Link` header with mixed-case `REL="Next"` -> finds page-2 CR.
        let mixed_case_link = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap();
        assert!(!mixed_case_link.invalid_review_states);
        assert_eq!(mixed_case_link.reviews.len(), 1);
        assert_eq!(mixed_case_link.reviews[0].id, 3);
        assert_eq!(mixed_case_link.reviews[0].state, "CHANGES_REQUESTED");

        // Case 3: follows separate `Link` `next` header and rejects cross-commit duplicate ID.
        let dup_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(
            matches!(dup_err, AdapterError::Malformed { .. }),
            "multi-Link page 2 cross-commit duplicate ID must fail closed, got: {dup_err:?}"
        );

        // Case 4: combined single `Link` header with conflicting distinct `next` targets fails closed.
        let conflicting_next_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(
            matches!(conflicting_next_err, AdapterError::Malformed { .. }),
            "conflicting distinct next Link targets must fail closed, got: {conflicting_next_err:?}"
        );

        // Case 5: two SEPARATE `Link` headers carrying distinct `rel="next"` targets fail closed.
        let split_conflicting_next_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(
            matches!(split_conflicting_next_err, AdapterError::Malformed { .. }),
            "distinct next Link targets across separate headers must fail closed, got: {split_conflicting_next_err:?}"
        );

        // Case 6: unreadable non-UTF-8 `Link` header AFTER a valid `rel="next"` fails closed.
        let bad_link_err = client
            .owner_reviews("acme/backend", 10, &head, "operator")
            .await
            .unwrap_err();
        assert!(
            matches!(bad_link_err, AdapterError::Malformed { .. }),
            "unreadable Link header after valid next must fail closed with Malformed, got: {bad_link_err:?}"
        );

        server.abort();
    }

    #[tokio::test]
    async fn http_commit_checks_paginates_statuses_preserves_same_name_failure_and_rejects_truncation(
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let sha_a = "d".repeat(40);
        let sha_b = "e".repeat(40);
        let runs_call = Arc::new(AtomicUsize::new(0));
        let status_call = Arc::new(AtomicUsize::new(0));
        let base_holder = Arc::new(std::sync::Mutex::new(String::new()));

        let app = Router::new()
            .route(
                "/repos/acme/backend/commits/main/check-runs",
                get({
                    let runs_call = Arc::clone(&runs_call);
                    let base_holder = Arc::clone(&base_holder);
                    let sha_a = sha_a.clone();
                    move || {
                        let n = runs_call.fetch_add(1, Ordering::SeqCst);
                        let base = base_holder.lock().unwrap().clone();
                        let sha_a = sha_a.clone();
                        async move {
                            let mut headers = AxumHeaderMap::new();
                            headers.insert(
                                axum::http::header::CONTENT_TYPE,
                                axum::http::HeaderValue::from_static("application/json"),
                            );
                            let body = match n {
                                // Cases 0, 1, 2, 3: 1 passing check run on `sha_a`.
                                0..=3 => json!({
                                    "total_count": 1,
                                    "check_runs": [{
                                        "id": 100,
                                        "name": "ci",
                                        "head_sha": sha_a,
                                        "status": "completed",
                                        "conclusion": "success",
                                        "app": {"id": 15368}
                                    }]
                                }),
                                // Case 4: truncated check-runs `total_count: 2` with only 1 run.
                                4 => json!({
                                    "total_count": 2,
                                    "check_runs": [{
                                        "id": 100,
                                        "name": "ci",
                                        "head_sha": sha_a,
                                        "status": "completed",
                                        "conclusion": "success",
                                        "app": {"id": 15368}
                                    }]
                                }),
                                // Case 5 & 6: empty check-runs on moving ref `main`.
                                5 | 6 => json!({
                                    "total_count": 0,
                                    "check_runs": []
                                }),
                                // Case 7: conflicting duplicate check-run ID (`failure` -> `success`) with `total_count: 2`.
                                7 => json!({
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
                                }),
                                // Case 8 (2 pages): page 1 returns `id: 100` with Link rel="next",
                                // page 2 repeats `id: 100` hiding the missing second run (`total_count: 2`).
                                8 => {
                                    headers.append(
                                        axum::http::header::LINK,
                                        axum::http::HeaderValue::from_str(&format!(
                                            r#"<{base}/repos/acme/backend/commits/main/check-runs?per_page=100&page=2>; rel="next""#
                                        ))
                                        .unwrap(),
                                    );
                                    json!({
                                        "total_count": 2,
                                        "check_runs": [{
                                            "id": 100,
                                            "name": "ci",
                                            "head_sha": sha_a,
                                            "status": "completed",
                                            "conclusion": "success",
                                            "app": {"id": 15368}
                                        }]
                                    })
                                }
                                9 => json!({
                                    "total_count": 2,
                                    "check_runs": [{
                                        "id": 100,
                                        "name": "ci",
                                        "head_sha": sha_a,
                                        "status": "completed",
                                        "conclusion": "success",
                                        "app": {"id": 15368}
                                    }]
                                }),
                                // Case 9: missing check-run `id` (`total_count: 1`).
                                10 => json!({
                                    "total_count": 1,
                                    "check_runs": [{
                                        "name": "ci",
                                        "head_sha": sha_a,
                                        "status": "completed",
                                        "conclusion": "success",
                                        "app": {"id": 15368}
                                    }]
                                }),
                                // Case 10: valid distinct-ID rerun control (`id: 100` failure superseded by `id: 200` success).
                                _ => json!({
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
                                }),
                            };
                            (headers, body.to_string())
                        }
                    }
                }),
            )
            .route(
                "/repos/acme/backend/commits/main/status",
                get({
                    let status_call = Arc::clone(&status_call);
                    let base_holder = Arc::clone(&base_holder);
                    let sha_a = sha_a.clone();
                    let sha_b = sha_b.clone();
                    move || {
                        let n = status_call.fetch_add(1, Ordering::SeqCst);
                        let base = base_holder.lock().unwrap().clone();
                        let sha_a = sha_a.clone();
                        let sha_b = sha_b.clone();
                        async move {
                            let mut headers = AxumHeaderMap::new();
                            headers.insert(
                                axum::http::header::CONTENT_TYPE,
                                axum::http::HeaderValue::from_static("application/json"),
                            );
                            let body = match n {
                                // Case 0 page 1: passing status on `sha_a` + Link rel="next" to page 2
                                // carrying failing status sharing the check run name `"ci"`.
                                0 => {
                                    headers.append(
                                        axum::http::header::LINK,
                                        axum::http::HeaderValue::from_str(&format!(
                                            r#"<{base}/repos/acme/backend/commits/main/status?per_page=100&page=2>; rel="next""#
                                        ))
                                        .unwrap(),
                                    );
                                    json!({
                                        "sha": sha_a,
                                        "state": "failure",
                                        "total_count": 2,
                                        "statuses": [{"context": "lint", "state": "success"}]
                                    })
                                }
                                1 => json!({
                                    "sha": sha_a,
                                    "state": "failure",
                                    "total_count": 2,
                                    "statuses": [{"context": "ci", "state": "failure", "description": "red on main"}]
                                }),
                                // Case 1: contradictory aggregate `failure` with 0 statuses on `sha_a`.
                                2 => json!({
                                    "sha": sha_a,
                                    "state": "failure",
                                    "total_count": 0,
                                    "statuses": []
                                }),
                                // Case 2: truncated status `total_count: 2` with only 1 status.
                                3 => json!({
                                    "sha": sha_a,
                                    "state": "success",
                                    "total_count": 2,
                                    "statuses": [{"context": "lint", "state": "success"}]
                                }),
                                // Case 3: moving ref `main` drifted -> check-runs on `sha_a`, status on `sha_b`!
                                4 => json!({
                                    "sha": sha_b,
                                    "state": "pending",
                                    "total_count": 0,
                                    "statuses": []
                                }),
                                // Case 4: clean status on `sha_a` paired with truncated check-runs `total_count: 2`.
                                5 => json!({
                                    "sha": sha_a,
                                    "state": "pending",
                                    "total_count": 0,
                                    "statuses": []
                                }),
                                // Case 5: legitimate zero-status / zero-check-run commit on `sha_a`.
                                6 => json!({
                                    "sha": sha_a,
                                    "state": "pending",
                                    "total_count": 0,
                                    "statuses": []
                                }),
                                // Case 6: moving ref `main` returned 0 check-runs on old commit, then
                                // moved to `sha_b` which has a failing check-run and 0 statuses.
                                7 => json!({
                                    "sha": sha_b,
                                    "state": "pending",
                                    "total_count": 0,
                                    "statuses": []
                                }),
                                // Cases 7..=10: clean zero-status `sha_a` paired with check-run ID tests.
                                _ => json!({
                                    "sha": sha_a,
                                    "state": "pending",
                                    "total_count": 0,
                                    "statuses": []
                                }),
                            };
                            (headers, body.to_string())
                        }
                    }
                }),
            )
            .route(
                &format!("/repos/acme/backend/commits/{sha_a}/check-runs"),
                get(|| async {
                    Json(json!({
                        "total_count": 0,
                        "check_runs": []
                    }))
                }),
            )
            .route(
                &format!("/repos/acme/backend/commits/{sha_b}/check-runs"),
                get({
                    let sha_b = sha_b.clone();
                    move || {
                        let sha_b = sha_b.clone();
                        async move {
                            Json(json!({
                                "total_count": 1,
                                "check_runs": [{
                                    "id": 200,
                                    "name": "ci",
                                    "head_sha": sha_b,
                                    "status": "completed",
                                    "conclusion": "failure",
                                    "app": {"id": 15368}
                                }]
                            }))
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        *base_holder.lock().unwrap() = base_url.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: base_url,
            graphql_url: None,
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(5),
            read_only: true,
        })
        .unwrap();

        // Case 0: page-2 failing status with same name `"ci"` as passing CheckRun is preserved.
        let report_p2 = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(!report_p2.incomplete_or_contradictory);
        assert!(
            report_p2.failed.iter().any(|f| f.name == "ci"),
            "page-2 failing commit status sharing CheckRun name must be preserved: {report_p2:?}"
        );

        // Case 1: contradictory aggregate `failure` with empty statuses marks incomplete + failed.
        let report_contra = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(report_contra.incomplete_or_contradictory);
        assert!(!report_contra.failed.is_empty());

        // Case 2: truncated status `total_count: 2` with only 1 status marks incomplete.
        let report_trunc_status = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(report_trunc_status.incomplete_or_contradictory);

        // Case 3: mixed commit SHA (`check-runs` on `sha_a`, `status` on `sha_b`) marks incomplete.
        let report_mixed_sha = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(
            report_mixed_sha.incomplete_or_contradictory,
            "moving-ref SHA mismatch between check-runs and status must fail closed"
        );

        // Case 4: truncated check-runs `total_count: 2` with only 1 check run marks incomplete.
        let report_trunc_runs = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(
            report_trunc_runs.incomplete_or_contradictory,
            "truncated check-runs total_count must fail closed"
        );

        // Case 5: legitimate zero-status / zero-check-run commit stays clean.
        let report_no_ci = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(!report_no_ci.incomplete_or_contradictory);
        assert!(report_no_ci.failed.is_empty());

        // Case 6: moving ref `main` returned 0 check-runs on old commit, then moved to `sha_b`
        // (with a failing check-run) -> pinned `/commits/{sha_b}/check-runs` catches the failure.
        let report_moved_empty = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(
            report_moved_empty.failed.iter().any(|f| f.name == "ci"),
            "pinned check-runs re-query must catch failure on resolved commit sha_b: {report_moved_empty:?}"
        );

        // Case 7: conflicting duplicate check-run ID (`failure` -> `success`, `total_count: 2`)
        // fails closed and preserves the failure instead of overwriting.
        let report_dup_conflict = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(
            report_dup_conflict.incomplete_or_contradictory,
            "conflicting duplicate check-run ID must fail closed"
        );
        assert!(
            report_dup_conflict.failed.iter().any(|f| f.name == "ci"),
            "equal-ID duplicate must not overwrite earlier failure: {report_dup_conflict:?}"
        );

        // Case 8: repeated identical check-run ID hiding a missing second run (`total_count: 2`)
        // fails closed against distinct ID completeness.
        let report_dup_hidden = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(
            report_dup_hidden.incomplete_or_contradictory,
            "repeated identical check-run ID with total_count=2 must fail closed"
        );

        // Case 9: missing check-run `id` fails closed instead of defaulting to 0.
        let report_missing_id = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(
            report_missing_id.incomplete_or_contradictory,
            "missing check-run id must fail closed"
        );

        // Case 10: valid distinct-ID rerun (`id: 100` failure superseded by `id: 200` success)
        // stays clean and green.
        let report_valid_rerun = client.commit_checks("acme/backend", "main").await.unwrap();
        assert!(
            !report_valid_rerun.incomplete_or_contradictory,
            "valid distinct-ID rerun control must stay clean: {report_valid_rerun:?}"
        );
        assert!(report_valid_rerun.failed.is_empty());
        assert_eq!(report_valid_rerun.passed, vec!["ci".to_owned()]);

        server.abort();
    }

    #[tokio::test]
    async fn http_required_ci_checks_rejects_malformed_required_check_node() {
        let head = "f".repeat(40);
        let valid_actions_failure = json!({
            "databaseId": 701,
            "name": "ci",
            "status": "COMPLETED",
            "conclusion": "FAILURE",
            "completedAt": "2026-12-09T10:00:00Z",
            "detailsUrl": "https://github.com/acme/backend/actions/runs/77/job/88",
            "isRequired": true,
            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
        });
        // Control: valid Actions failure alongside optional CheckRun, real non-Actions app
        // (databaseId 99999), and StatusContext `{}` MUST succeed and keep only the Actions failure.
        let control_payload = json!({
            "data": {"repository": {"pullRequest": {
                "url": "https://github.com/acme/backend/pull/11",
                "number": 11,
                "state": "OPEN",
                "headRefOid": head,
                "commits": {"nodes": [{"commit": {
                    "oid": head,
                    "statusCheckRollup": {"contexts": {
                        "pageInfo": {"hasNextPage": false, "endCursor": null},
                        "nodes": [
                            valid_actions_failure.clone(),
                            {},
                            {
                                "databaseId": 790,
                                "name": "optional-check",
                                "status": "COMPLETED",
                                "conclusion": "FAILURE",
                                "completedAt": "2026-12-09T10:00:00Z",
                                "isRequired": false,
                                "checkSuite": {"app": null}
                            },
                            {
                                "databaseId": 791,
                                "name": "third-party-required",
                                "status": "COMPLETED",
                                "conclusion": "FAILURE",
                                "completedAt": "2026-12-09T10:00:00Z",
                                "isRequired": true,
                                "checkSuite": {"app": {"databaseId": 99999}, "workflowRun": null}
                            }
                        ]
                    }}
                }}]}
            }}}
        });

        let payload_cell = std::sync::Arc::new(std::sync::Mutex::new(control_payload));
        let payload_for_route = payload_cell.clone();
        let app = Router::new().route(
            "/graphql",
            post(move || {
                let body = payload_for_route.lock().unwrap().clone();
                async move { Json(body) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: format!("http://{addr}"),
            graphql_url: Some(format!("http://{addr}/graphql")),
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(5),
            read_only: true,
        })
        .unwrap();

        let ok_report = client
            .required_ci_checks("acme/backend", 11, &head)
            .await
            .unwrap();
        assert_eq!(ok_report.single_job_failures.len(), 1);
        assert_eq!(ok_report.single_job_failures[0].name, "ci");
        assert_eq!(ok_report.groups.len(), 1);

        // Paired negative cases: valid Actions failure PLUS a second required CheckRun with
        // missing name or missing/null/wrong-type `checkSuite.app.databaseId` MUST fail closed.
        for (label, bad_node, expected_msg) in [
            (
                "missing name",
                json!({
                    "databaseId": 702,
                    "status": "COMPLETED",
                    "conclusion": "FAILURE",
                    "completedAt": "2026-12-09T10:00:00Z",
                    "isRequired": true,
                    "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                }),
                "CheckRun name",
            ),
            (
                "null app",
                json!({
                    "databaseId": 703,
                    "name": "ambiguous-app-null",
                    "status": "COMPLETED",
                    "conclusion": "FAILURE",
                    "completedAt": "2026-12-09T10:00:00Z",
                    "isRequired": true,
                    "checkSuite": {"app": null, "workflowRun": null}
                }),
                "checkSuite.app.databaseId",
            ),
            (
                "wrong-type app id",
                json!({
                    "databaseId": 704,
                    "name": "ambiguous-app-str",
                    "status": "COMPLETED",
                    "conclusion": "FAILURE",
                    "completedAt": "2026-12-09T10:00:00Z",
                    "isRequired": true,
                    "checkSuite": {"app": {"databaseId": "15368"}, "workflowRun": null}
                }),
                "checkSuite.app.databaseId",
            ),
            (
                "missing checkSuite",
                json!({
                    "databaseId": 705,
                    "name": "ambiguous-no-suite",
                    "status": "COMPLETED",
                    "conclusion": "FAILURE",
                    "completedAt": "2026-12-09T10:00:00Z",
                    "isRequired": true
                }),
                "checkSuite.app.databaseId",
            ),
        ] {
            *payload_cell.lock().unwrap() = json!({
                "data": {"repository": {"pullRequest": {
                    "url": "https://github.com/acme/backend/pull/11",
                    "number": 11,
                    "state": "OPEN",
                    "headRefOid": head,
                    "commits": {"nodes": [{"commit": {
                        "oid": head,
                        "statusCheckRollup": {"contexts": {
                            "pageInfo": {"hasNextPage": false, "endCursor": null},
                            "nodes": [valid_actions_failure.clone(), bad_node]
                        }}
                    }}]}
                }}}
            });
            let err = client
                .required_ci_checks("acme/backend", 11, &head)
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains(expected_msg),
                "{label} on required CheckRun must fail closed in HTTP transport, got: {err}"
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn http_required_ci_checks_rejects_missing_or_mismatched_pr_identity_across_pages() {
        use std::collections::VecDeque;
        use std::sync::{Arc, Mutex};

        let head = "e".repeat(40);
        let responses: Arc<Mutex<VecDeque<Value>>> = Arc::new(Mutex::new(VecDeque::new()));
        let app = Router::new().route(
            "/graphql",
            post({
                let responses = Arc::clone(&responses);
                move || {
                    let body = responses.lock().unwrap().pop_front().unwrap();
                    async move { Json(body) }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: format!("http://{addr}"),
            graphql_url: Some(format!("http://{addr}/graphql")),
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(5),
            read_only: true,
        })
        .unwrap();

        let make_page = |url: Option<&str>, number: Option<u64>, has_next: bool, job_id: u64| {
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
                            "databaseId": job_id,
                            "name": format!("ci-{job_id}"),
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "completedAt": "2026-12-09T10:00:00Z",
                            "detailsUrl": format!("https://github.com/acme/backend/actions/runs/77/job/{job_id}"),
                            "isRequired": true,
                            "checkSuite": {"app": {"databaseId": 15368}, "workflowRun": {"databaseId": 77, "runAttempt": 1}}
                        }]
                    }}
                }}]}),
            );
            json!({ "data": { "repository": { "pullRequest": pr_obj } } })
        };

        let valid_p1 = make_page(
            Some("https://github.com/acme/backend/pull/12"),
            Some(12),
            true,
            701,
        );
        let valid_p2 = make_page(
            Some("https://github.com/acme/backend/pull/12"),
            Some(12),
            false,
            702,
        );
        {
            let mut q = responses.lock().unwrap();
            q.push_back(valid_p1.clone());
            q.push_back(valid_p2);
        }
        let ok = client
            .required_ci_checks("acme/backend", 12, &head)
            .await
            .unwrap();
        assert_eq!(ok.single_job_failures.len(), 2);

        for (label, bad_page) in [
            ("missing url/number", make_page(None, None, false, 703)),
            (
                "wrong PR number",
                make_page(
                    Some("https://github.com/acme/backend/pull/12"),
                    Some(99),
                    false,
                    703,
                ),
            ),
            (
                "wrong URL PR number",
                make_page(
                    Some("https://github.com/acme/backend/pull/99"),
                    Some(12),
                    false,
                    703,
                ),
            ),
            (
                "wrong URL repository",
                make_page(
                    Some("https://github.com/other/repo/pull/12"),
                    Some(12),
                    false,
                    703,
                ),
            ),
        ] {
            // Page 1 mismatch -> Malformed.
            responses.lock().unwrap().push_back(bad_page.clone());
            let err_p1 = client
                .required_ci_checks("acme/backend", 12, &head)
                .await
                .unwrap_err();
            assert!(
                matches!(err_p1, AdapterError::Malformed { .. }),
                "HTTP required_ci_checks page 1 with {label} must return Malformed, got: {err_p1:?}"
            );
            // Page 2 mismatch -> Malformed.
            {
                let mut q = responses.lock().unwrap();
                q.push_back(valid_p1.clone());
                q.push_back(bad_page);
            }
            let err_p2 = client
                .required_ci_checks("acme/backend", 12, &head)
                .await
                .unwrap_err();
            assert!(
                matches!(err_p2, AdapterError::Malformed { .. }),
                "HTTP required_ci_checks page 2 with {label} must return Malformed, got: {err_p2:?}"
            );
        }

        server.abort();
    }

    #[tokio::test]
    async fn http_inspect_pr_for_landing_rejects_duplicate_json_keys() {
        let head = "d".repeat(40);
        let dup_raw = format!(
            r#"{{"data":{{"repository":{{"pullRequest":{{"url":"https://github.com/acme/backend/pull/9","number":9,"state":"OPEN","isDraft":false,"isCrossRepository":false,"headRefName":"order-up/dup","baseRefName":"main","headRefOid":"{head}","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","reviewThreads":{{"/srv/private/host_secret_path_xyz":1,"/srv/private/host_secret_path_xyz":2,"totalCount":1,"totalCount":0,"nodes":[]}},"commits":{{"nodes":[]}}}}}}}}}}"#
        );
        let app = Router::new().route(
            "/graphql",
            post(move || {
                let body = dup_raw.clone();
                async move {
                    (
                        [(axum::http::header::CONTENT_TYPE, "application/json")],
                        body,
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: format!("http://{addr}"),
            graphql_url: Some(format!("http://{addr}/graphql")),
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(5),
            read_only: true,
        })
        .unwrap();
        let err = client
            .inspect_pr_for_landing("acme/backend", 9)
            .await
            .unwrap_err();
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("Invalid GraphQL JSON from GitHub"),
            "expected fixed malformed-response rejection over HTTP transport, got: {err_msg}"
        );
        assert!(
            !err_msg.contains("host_secret_path_xyz") && !err_msg.contains("/srv/private/"),
            "sensitive duplicate key must never leak into HTTP AdapterError: {err_msg}"
        );
        server.abort();
    }

    #[tokio::test]
    async fn http_inspect_pr_for_landing_paginates_contexts_and_fails_closed_on_drift() {
        let head = "e".repeat(40);
        let drifted = "f".repeat(40);
        let responses: std::sync::Arc<std::sync::Mutex<VecDeque<Value>>> =
            std::sync::Arc::new(std::sync::Mutex::new(VecDeque::new()));
        let resp_handle = responses.clone();
        let app = Router::new().route(
            "/graphql",
            post(move || {
                let resp_handle = resp_handle.clone();
                async move {
                    let next = resp_handle
                        .lock()
                        .unwrap()
                        .pop_front()
                        .expect("expected queued GraphQL response");
                    Json(next)
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = HttpGitHubClient::new(HttpGitHubConfig {
            api_base_url: format!("http://{addr}"),
            graphql_url: Some(format!("http://{addr}/graphql")),
            token: Some("test-read-token".to_owned()),
            read_token_file: None,
            owner_read_token_files: BTreeMap::new(),
            repository_write_token_files: BTreeMap::new(),
            write_token_file: None,
            timeout: Duration::from_secs(5),
            read_only: true,
        })
        .unwrap();

        let make_page1 = |rollup_state: &str| {
            json!({
                "data": {"repository": {"pullRequest": {
                    "url": "https://github.com/acme/backend/pull/15",
                    "number": 15,
                    "state": "OPEN",
                    "isDraft": false,
                    "isCrossRepository": false,
                    "headRefName": "order-up/multi-page",
                    "baseRefName": "main",
                    "headRefOid": head,
                    "mergeable": "MERGEABLE",
                    "mergeStateStatus": "CLEAN",
                    "reviewDecision": null,
                    "reviewThreads": { "totalCount": 0, "nodes": [] },
                    "commits": {"nodes": [{"commit": {
                        "oid": head,
                        "statusCheckRollup": {
                            "state": rollup_state,
                            "contexts": {
                                "pageInfo": { "hasNextPage": true, "endCursor": "cur-1" },
                                "nodes": [{
                                    "__typename": "CheckRun",
                                    "name": "page1-pass",
                                    "status": "COMPLETED",
                                    "conclusion": "SUCCESS"
                                }]
                            }
                        }
                    }}]}
                }}}
            })
        };

        // 1. Complete 2-page SUCCESS -> incomplete=false, passed=2.
        {
            let mut q = responses.lock().unwrap();
            q.push_back(make_page1("SUCCESS"));
            q.push_back(json!({
                "data": {"repository": {"pullRequest": {
                    "url": "https://github.com/acme/backend/pull/15",
                    "number": 15,
                    "headRefOid": head,
                    "commits": {"nodes": [{"commit": {
                        "oid": head,
                        "statusCheckRollup": {
                            "state": "SUCCESS",
                            "contexts": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "__typename": "CheckRun",
                                    "name": "page2-pass",
                                    "status": "COMPLETED",
                                    "conclusion": "SUCCESS"
                                }]
                            }
                        }
                    }}]}
                }}}
            }));
        }
        let info_ok = client
            .inspect_pr_for_landing("acme/backend", 15)
            .await
            .unwrap();
        assert!(!info_ok.checks.incomplete);
        assert_eq!(info_ok.checks.passed, 2);
        assert_eq!(info_ok.checks.pending, 0);
        assert!(info_ok.checks.failed.is_empty());

        // 2. Complete 2-page FAILURE where failing check is on page 2 -> incomplete=false, failed populated.
        {
            let mut q = responses.lock().unwrap();
            q.push_back(make_page1("FAILURE"));
            q.push_back(json!({
                "data": {"repository": {"pullRequest": {
                    "url": "https://github.com/acme/backend/pull/15",
                    "number": 15,
                    "headRefOid": head,
                    "commits": {"nodes": [{"commit": {
                        "oid": head,
                        "statusCheckRollup": {
                            "state": "FAILURE",
                            "contexts": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "__typename": "CheckRun",
                                    "name": "page2-fail https://u:pw_http_p2@ci.example/run/9",
                                    "status": "COMPLETED",
                                    "conclusion": "FAILURE"
                                }]
                            }
                        }
                    }}]}
                }}}
            }));
        }
        let info_fail = client
            .inspect_pr_for_landing("acme/backend", 15)
            .await
            .unwrap();
        assert!(!info_fail.checks.incomplete);
        assert_eq!(info_fail.checks.passed, 1);
        assert_eq!(info_fail.checks.failed.len(), 1);
        assert!(
            info_fail.checks.failed[0].contains("page2-fail")
                && !info_fail.checks.failed[0].contains("pw_http_p2")
                && !info_fail.checks.failed[0].contains("u:"),
            "paginated HTTP check failure must sanitize URL credentials: {:?}",
            info_fail.checks.failed
        );

        // 3. Page 2 commit OID drifts mid-pagination -> incomplete=true.
        {
            let mut q = responses.lock().unwrap();
            q.push_back(make_page1("SUCCESS"));
            q.push_back(json!({
                "data": {"repository": {"pullRequest": {
                    "url": "https://github.com/acme/backend/pull/15",
                    "number": 15,
                    "headRefOid": head,
                    "commits": {"nodes": [{"commit": {
                        "oid": drifted,
                        "statusCheckRollup": {
                            "state": "SUCCESS",
                            "contexts": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "__typename": "CheckRun",
                                    "name": "page2-pass",
                                    "status": "COMPLETED",
                                    "conclusion": "SUCCESS"
                                }]
                            }
                        }
                    }}]}
                }}}
            }));
        }
        let info_drift = client
            .inspect_pr_for_landing("acme/backend", 15)
            .await
            .unwrap();
        assert!(info_drift.checks.incomplete);

        // 4. Paginated `FAILURE`/`ERROR` rollup with ONLY pending contexts across 2 pages (zero
        // failed contexts) -> incomplete=true!
        for fail_state in ["FAILURE", "ERROR"] {
            {
                let mut q = responses.lock().unwrap();
                q.push_back(make_page1(fail_state));
                q.push_back(json!({
                    "data": {"repository": {"pullRequest": {
                        "url": "https://github.com/acme/backend/pull/15",
                        "number": 15,
                        "headRefOid": head,
                        "commits": {"nodes": [{"commit": {
                            "oid": head,
                            "statusCheckRollup": {
                                "state": fail_state,
                                "contexts": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [{
                                        "__typename": "CheckRun",
                                        "name": "page2-pending",
                                        "status": "IN_PROGRESS",
                                        "conclusion": null
                                    }]
                                }
                            }
                        }}]}
                    }}}
                }));
            }
            let info_contradictory = client
                .inspect_pr_for_landing("acme/backend", 15)
                .await
                .unwrap();
            assert!(
                info_contradictory.checks.incomplete,
                "paginated {fail_state} rollup with only pending contexts must mark checks incomplete"
            );
            assert!(info_contradictory.checks.failed.is_empty());
            assert_eq!(info_contradictory.checks.pending, 1);
        }

        // 5. Page 2 missing or mismatched PR identity (same OID & rollup state, wrong PR/repo
        // or missing url/number) -> fail closed (`incomplete=true`, page-2 check NOT folded).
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
                                        "name": "page2-pass",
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
                        "url": "https://github.com/acme/backend/pull/15",
                        "number": 99,
                        "headRefOid": head,
                        "commits": {"nodes": [{"commit": {
                            "oid": head,
                            "statusCheckRollup": {
                                "state": "SUCCESS",
                                "contexts": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [{
                                        "__typename": "CheckRun",
                                        "name": "page2-pass",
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
                        "url": "https://github.com/acme/backend/pull/99",
                        "number": 15,
                        "headRefOid": head,
                        "commits": {"nodes": [{"commit": {
                            "oid": head,
                            "statusCheckRollup": {
                                "state": "SUCCESS",
                                "contexts": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [{
                                        "__typename": "CheckRun",
                                        "name": "page2-pass",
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
                        "url": "https://github.com/other/repo/pull/15",
                        "number": 15,
                        "headRefOid": head,
                        "commits": {"nodes": [{"commit": {
                            "oid": head,
                            "statusCheckRollup": {
                                "state": "SUCCESS",
                                "contexts": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [{
                                        "__typename": "CheckRun",
                                        "name": "page2-pass",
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
            {
                let mut q = responses.lock().unwrap();
                q.push_back(make_page1("SUCCESS"));
                q.push_back(bad_page2);
            }
            let info_bad = client
                .inspect_pr_for_landing("acme/backend", 15)
                .await
                .unwrap();
            assert!(
                info_bad.checks.incomplete,
                "HTTP page 2 with {label} must mark checks incomplete"
            );
            assert_eq!(
                info_bad.checks.passed, 1,
                "HTTP page 2 with {label} must not fold foreign contexts"
            );
        }
        server.abort();
    }

    #[test]
    fn parse_commit_checks_preserves_raw_names_and_does_not_collapse_padded_actions_jobs() {
        let head = "a".repeat(40);
        let payload = json!({
            "check_runs": [
                {
                    "id": 10,
                    "name": "build",
                    "head_sha": head,
                    "status": "completed",
                    "conclusion": "success",
                    "app": { "id": 15368 }
                },
                {
                    "id": 20,
                    "name": "build ",
                    "head_sha": head,
                    "status": "completed",
                    "conclusion": "success",
                    "app": { "id": 15368 }
                }
            ]
        });
        let report = crate::github::parse_commit_checks(&payload, None);
        assert!(
            report.actions_runs.contains_key("build"),
            "exact `build` Actions job must not be overwritten by newer padded `build ` job: {:?}",
            report.actions_runs.keys().collect::<Vec<_>>()
        );
        assert!(report.actions_runs.contains_key("build "));
        let required = order_up_core::config::RequiredActionsChecks {
            checks: vec!["build".to_owned()],
            allow_skipped: Vec::new(),
        };
        let gate = report.required_actions_gate(&head, &required);
        assert!(gate.missing.is_empty(), "gate.missing={:?}", gate.missing);
        assert!(gate.failed.is_empty(), "gate.failed={:?}", gate.failed);
        assert!(gate.pending.is_empty(), "gate.pending={:?}", gate.pending);
    }
}
