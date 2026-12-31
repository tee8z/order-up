//! Pure-Rust HTTP GitHub client (`reqwest` + `rustls`) implementing [`GitHub`].
//!
//! Designed for rootless / hosted Paseo daemon environments (`runtime = "remote"`)
//! such as Voltage Buzz's `paseo-daemon` image where the `gh` CLI is intentionally
//! absent. A mounted `GITHUB_READ_TOKEN_FILE` supports rotating credentials.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, LINK, RANGE, USER_AGENT};
use reqwest::{Client, Method, Response, StatusCode};
use serde_json::{json, Value};
use time::OffsetDateTime;
use tokio::io::AsyncReadExt;

use crate::error::{bounded_utf8_tail, AdapterError, AdapterResult};
use crate::github::{
    canonical_pagination_url, classify_ci_billing, classify_ci_runner_image,
    decode_link_header_bytes, extract_step_test_names, install_step_regex,
    parse_branch_update_pr_graphql, parse_commit_checks, parse_compare_behind_by,
    parse_landing_pr_graphql, parse_next_link_values, parse_pr_ready_state, parse_pr_ref,
    parse_rfc3339_utc, parse_strict_json_array_bytes, test_step_regex, validate_expected_head_sha,
    validate_pr_lifecycle, verify_mark_pr_ready_response, BranchPrMatch, CheckRunSummary,
    CiFailureReason, CommitChecksReport, CreateDraftPrRequest, FlakyTestMatch, GitHub,
    LandingPrInfo, OpenOrderUpPr, OwnerReviewSummary, OwnerReviewsAccumulator,
    PrBranchUpdateAccepted, PrBranchUpdateInfo, PrLifecycleReceipt, PrMergeMethod,
    PullRequestState, PullRequestView, RequiredCiReport, TestOutcome, ACTIONS_APP_ID,
    BRANCH_PREFIXES, BRANCH_UPDATE_PR_GRAPHQL, LANDING_PR_GRAPHQL, LOG_TAIL_BYTES,
    MARK_PR_READY_GRAPHQL, MAX_PAGINATION_PAGES, PR_READY_STATE_GRAPHQL, REQUIRED_CHECKS_GRAPHQL,
};

pub const DEFAULT_GITHUB_API_URL: &str = "https://api.github.com";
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

    async fn paginate_array_strict<F>(&self, path: &str, mut on_page: F) -> AdapterResult<()>
    where
        F: FnMut(Vec<Value>) -> AdapterResult<()>,
    {
        // GitHub's next links name the repository by ID, so keep the first page's repository.
        let repository = Self::path_repository(path);
        let mut next_url = Some(self.endpoint_url(path));
        let mut seen_urls: BTreeSet<String> = BTreeSet::new();
        for _ in 0..MAX_PAGINATION_PAGES {
            let Some(url) = next_url.take() else {
                break;
            };
            let canonical_key = canonical_pagination_url(&url)?;
            if !seen_urls.insert(canonical_key) {
                return Err(AdapterError::malformed("GitHub pagination loop detected"));
            }
            let resp = self
                .send_request(Method::GET, &url, repository, None)
                .await?;
            let link_next = parse_next_link_from_headers(resp.headers(), &self.api_base_url)?;
            let bytes = resp
                .bytes()
                .await
                .map_err(|_| AdapterError::malformed("Invalid JSON response body from GitHub"))?;
            let arr = parse_strict_json_array_bytes(&bytes)?;
            on_page(arr)?;
            next_url = link_next;
        }
        if next_url.is_some() {
            return Err(AdapterError::malformed(
                "GitHub pagination exceeded page cap",
            ));
        }
        Ok(())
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
        let body: Value = resp.json().await.map_err(|e| {
            AdapterError::malformed(format!("invalid GraphQL JSON from GitHub: {e}"))
        })?;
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

/// Extract RFC 8288 `rel="next"` URL across all `Link` header fields while ensuring
/// every header is readable UTF-8 and every pagination target stays on the configured API
/// origin without userinfo or ambiguous distinct targets.
fn parse_next_link_from_headers(
    headers: &HeaderMap,
    expected_base: &str,
) -> AdapterResult<Option<String>> {
    let mut raw_links = Vec::new();
    for value in headers.get_all(LINK) {
        raw_links.push(decode_link_header_bytes(value.as_bytes())?);
    }
    parse_next_link_values(&raw_links, expected_base)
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
            let pr = page
                .pointer("/data/repository/pullRequest")
                .filter(|v| v.is_object())
                .ok_or_else(|| {
                    AdapterError::malformed("Missing pullRequest in GraphQL response")
                })?;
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
                let is_required = node
                    .get("isRequired")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let app_id = node
                    .pointer("/checkSuite/app/databaseId")
                    .and_then(Value::as_u64);
                if !is_required || app_id != Some(ACTIONS_APP_ID) {
                    continue;
                }
                let Some(database_id) = node.get("databaseId").and_then(Value::as_u64) else {
                    continue;
                };
                let Some(name) = node.get("name").and_then(Value::as_str) else {
                    continue;
                };
                by_name.entry(name.to_owned()).or_default().insert(
                    database_id,
                    CheckRunSummary {
                        database_id,
                        name: name.to_owned(),
                        status: node
                            .get("status")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                        conclusion: node
                            .get("conclusion")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned),
                        completed_at: node
                            .get("completedAt")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned),
                        details_url: node
                            .get("detailsUrl")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                        workflow_run_id: node
                            .pointer("/checkSuite/workflowRun/databaseId")
                            .and_then(Value::as_u64),
                        run_attempt: node
                            .pointer("/checkSuite/workflowRun/runAttempt")
                            .and_then(Value::as_u64),
                    },
                );
            }

            let has_next = contexts
                .pointer("/pageInfo/hasNextPage")
                .and_then(Value::as_bool)
                .unwrap_or(false);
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
        let mut reviews = OwnerReviewsAccumulator::new(head, owner)?;
        let base_endpoint = format!("repos/{repository}/pulls/{number}");
        self.paginate_array_strict(&format!("{base_endpoint}/reviews?per_page=100"), |page| {
            reviews.ingest_page(page)
        })
        .await?;
        let mut parsed = reviews.finish_reviews();
        if parsed.needs_inline_comments() {
            self.paginate_array_strict(&format!("{base_endpoint}/comments?per_page=100"), |page| {
                parsed.ingest_comment_page(page)
            })
            .await?;
        }
        Ok(parsed.finish())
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
        parse_landing_pr_graphql(&parsed, number)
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

    async fn inspect_pr_for_branch_update(
        &self,
        repository: &str,
        number: u64,
    ) -> AdapterResult<PrBranchUpdateInfo> {
        let (owner, name) = repository
            .split_once('/')
            .ok_or_else(|| AdapterError::malformed(format!("Invalid repository: {repository}")))?;
        let parsed = self
            .graphql(
                repository,
                BRANCH_UPDATE_PR_GRAPHQL,
                json!({ "owner": owner, "name": name, "number": number }),
            )
            .await?;
        let mut info = parse_branch_update_pr_graphql(&parsed, number)?;
        if let Some(base_oid) = info.base_ref_oid.as_deref() {
            if validate_expected_head_sha(&info.head_ref_oid, "compare PR head").is_ok() {
                let compare_path = format!(
                    "repos/{repository}/compare/{base_oid}...{}",
                    info.head_ref_oid
                );
                if let Ok(cmp) = self.get_json(&compare_path).await {
                    info.behind_by = parse_compare_behind_by(&cmp);
                }
            }
        }
        Ok(info)
    }

    async fn update_pr_branch(
        &self,
        repository: &str,
        number: u64,
        expected_head_sha: &str,
    ) -> AdapterResult<PrBranchUpdateAccepted> {
        self.require_write(repository, "update pull request branch")?;
        validate_expected_head_sha(expected_head_sha, "update PR branch")?;
        let resp = self
            .send_write_request(
                Method::PUT,
                &format!("repos/{repository}/pulls/{number}/update-branch"),
                Some(json!({ "expected_head_sha": expected_head_sha })),
            )
            .await?;
        let accepted = resp.status() == StatusCode::ACCEPTED || resp.status() == StatusCode::OK;
        let message = resp.json::<Value>().await.ok().and_then(|v| {
            v.get("message")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        });
        Ok(PrBranchUpdateAccepted { accepted, message })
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
        let runs = self
            .get_paginated_field(
                &format!("repos/{repository}/commits/{head}/check-runs?per_page=100"),
                "check_runs",
            )
            .await?;
        let check_runs = json!({ "check_runs": runs });
        let combined_status = self
            .get_json(&format!("repos/{repository}/commits/{head}/status"))
            .await?;
        Ok(parse_commit_checks(&check_runs, Some(&combined_status)))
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
        let same = parse_next_link_values(
            &[r#"<https://api.github.com/repos/a/b/pulls?page=2>; rel="next", <https://api.github.com/repos/a/b/pulls?page=5>; rel="last""#],
            "https://api.github.com",
        )
        .unwrap();
        assert_eq!(
            same.as_deref(),
            Some("https://api.github.com/repos/a/b/pulls?page=2")
        );

        let evil = parse_next_link_values(
            &[r#"<https://evil.example/steal?page=2>; rel="next""#],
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
                            "nodes": [
                                { "path": "src/a.rs", "changeType": "MODIFIED" },
                                { "path": "src/b.rs", "changeType": "ADDED" }
                            ],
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

        // Positive control: all five supported non-rename PatchStatus values attest complete.
        let mut all_supported = full.clone();
        all_supported["data"]["repository"]["pullRequest"]["changedFiles"] = json!(5);
        all_supported["data"]["repository"]["pullRequest"]["files"]["nodes"] = json!([
            { "path": "src/added.rs", "changeType": "ADDED" },
            { "path": "src/deleted.rs", "changeType": "DELETED" },
            { "path": "src/modified.rs", "changeType": "MODIFIED" },
            { "path": "src/changed.rs", "changeType": "CHANGED" },
            { "path": "src/copied.rs", "changeType": "COPIED" }
        ]);
        let all_supported_info = parse_landing_pr_graphql(&all_supported, 5).unwrap();
        assert!(!all_supported_info.files_truncated);
        assert_eq!(all_supported_info.files.len(), 5);

        // Known-empty PR (`changedFiles == 0`, explicit empty `nodes`, `hasNextPage == false`)
        // stays complete and distinct from missing `files`.
        let mut known_empty = full.clone();
        known_empty["data"]["repository"]["pullRequest"]["changedFiles"] = json!(0);
        known_empty["data"]["repository"]["pullRequest"]["files"]["nodes"] = json!([]);
        let known_empty_info = parse_landing_pr_graphql(&known_empty, 5).unwrap();
        assert!(known_empty_info.files.is_empty());
        assert!(!known_empty_info.files_truncated);

        // Legitimate leading/trailing whitespace paths stay distinct and verbatim.
        let mut whitespace_paths = full.clone();
        whitespace_paths["data"]["repository"]["pullRequest"]["changedFiles"] = json!(2);
        whitespace_paths["data"]["repository"]["pullRequest"]["files"]["nodes"] = json!([
            { "path": " src/a.rs", "changeType": "MODIFIED" },
            { "path": "src/a.rs ", "changeType": "ADDED" }
        ]);
        let ws_info = parse_landing_pr_graphql(&whitespace_paths, 5).unwrap();
        assert_eq!(ws_info.files, vec![" src/a.rs", "src/a.rs "]);
        assert!(!ws_info.files_truncated);

        // Fail-closed completeness controls: missing/invalid fields, count mismatch,
        // duplicates, blank paths, RENAMED, and missing/unsupported changeType.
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

        let mut null_files = full.clone();
        null_files["data"]["repository"]["pullRequest"]["files"] = Value::Null;
        assert!(
            parse_landing_pr_graphql(&null_files, 5)
                .unwrap()
                .files_truncated
        );

        let mut missing_nodes = full.clone();
        missing_nodes["data"]["repository"]["pullRequest"]["files"]
            .as_object_mut()
            .unwrap()
            .remove("nodes");
        assert!(
            parse_landing_pr_graphql(&missing_nodes, 5)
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

        let mut non_bool_has_next = full.clone();
        non_bool_has_next["data"]["repository"]["pullRequest"]["files"]["pageInfo"]
            ["hasNextPage"] = Value::Null;
        assert!(
            parse_landing_pr_graphql(&non_bool_has_next, 5)
                .unwrap()
                .files_truncated
        );

        let mut missing_count = full.clone();
        missing_count["data"]["repository"]["pullRequest"]
            .as_object_mut()
            .unwrap()
            .remove("changedFiles");
        assert!(
            parse_landing_pr_graphql(&missing_count, 5)
                .unwrap()
                .files_truncated
        );

        let mut invalid_count = full.clone();
        invalid_count["data"]["repository"]["pullRequest"]["changedFiles"] = json!(-1);
        assert!(
            parse_landing_pr_graphql(&invalid_count, 5)
                .unwrap()
                .files_truncated
        );

        let mut count_mismatch = full.clone();
        count_mismatch["data"]["repository"]["pullRequest"]["changedFiles"] = json!(2);
        count_mismatch["data"]["repository"]["pullRequest"]["files"]["nodes"] =
            json!([{ "path": "src/a.rs", "changeType": "MODIFIED" }]);
        let mismatch_info = parse_landing_pr_graphql(&count_mismatch, 5).unwrap();
        assert_eq!(mismatch_info.files, vec!["src/a.rs"]);
        assert!(mismatch_info.files_truncated);

        let mut duplicate_count_two = full.clone();
        duplicate_count_two["data"]["repository"]["pullRequest"]["changedFiles"] = json!(2);
        duplicate_count_two["data"]["repository"]["pullRequest"]["files"]["nodes"] = json!([
            { "path": "src/a.rs", "changeType": "MODIFIED" },
            { "path": "src/a.rs", "changeType": "MODIFIED" }
        ]);
        assert!(
            parse_landing_pr_graphql(&duplicate_count_two, 5)
                .unwrap()
                .files_truncated
        );

        let mut duplicate_count_one = full.clone();
        duplicate_count_one["data"]["repository"]["pullRequest"]["changedFiles"] = json!(1);
        duplicate_count_one["data"]["repository"]["pullRequest"]["files"]["nodes"] = json!([
            { "path": "src/a.rs", "changeType": "MODIFIED" },
            { "path": "src/a.rs", "changeType": "MODIFIED" }
        ]);
        assert!(
            parse_landing_pr_graphql(&duplicate_count_one, 5)
                .unwrap()
                .files_truncated
        );

        for bad_node in [
            json!({ "changeType": "MODIFIED" }),
            json!({ "path": "", "changeType": "MODIFIED" }),
            json!({ "path": "   \t ", "changeType": "MODIFIED" }),
            json!({ "path": 42, "changeType": "MODIFIED" }),
        ] {
            let mut bad_path = full.clone();
            bad_path["data"]["repository"]["pullRequest"]["changedFiles"] = json!(1);
            bad_path["data"]["repository"]["pullRequest"]["files"]["nodes"] = json!([bad_node]);
            assert!(
                parse_landing_pr_graphql(&bad_path, 5)
                    .unwrap()
                    .files_truncated
            );
        }

        let mut renamed = full.clone();
        renamed["data"]["repository"]["pullRequest"]["changedFiles"] = json!(2);
        renamed["data"]["repository"]["pullRequest"]["files"]["nodes"] = json!([
            { "path": "src/a.rs", "changeType": "MODIFIED" },
            { "path": "src/renamed_dst.rs", "changeType": "RENAMED" }
        ]);
        let renamed_info = parse_landing_pr_graphql(&renamed, 5).unwrap();
        assert_eq!(renamed_info.files, vec!["src/a.rs", "src/renamed_dst.rs"]);
        assert!(renamed_info.files_truncated);

        for bad_change in [
            json!({ "path": "src/a.rs" }),
            json!({ "path": "src/a.rs", "changeType": Value::Null }),
            json!({ "path": "src/a.rs", "changeType": "modified" }),
            json!({ "path": "src/a.rs", "changeType": "UNKNOWN" }),
        ] {
            let mut bad_ct = full.clone();
            bad_ct["data"]["repository"]["pullRequest"]["changedFiles"] = json!(1);
            bad_ct["data"]["repository"]["pullRequest"]["files"]["nodes"] = json!([bad_change]);
            assert!(
                parse_landing_pr_graphql(&bad_ct, 5)
                    .unwrap()
                    .files_truncated
            );
        }
    }

    #[tokio::test]
    async fn inspect_and_update_pr_branch_sends_expected_head_sha_and_parses_state() {
        let head = "a".repeat(40);
        let base_oid = "b".repeat(40);
        let head_q = head.clone();
        let base_q = base_oid.clone();
        let head_put = head.clone();

        let app = Router::new()
            .route(
                "/graphql",
                post(move |headers: AxumHeaderMap, Json(_payload): Json<Value>| {
                    let head_q = head_q.clone();
                    let base_q = base_q.clone();
                    async move {
                        assert_eq!(headers["authorization"], "Bearer read-tok");
                        Json(json!({
                            "data": {
                                "repository": {
                                    "defaultBranchRef": { "name": "main" },
                                    "pullRequest": {
                                        "url": "https://github.com/acme/demo/pull/42",
                                        "number": 42,
                                        "state": "OPEN",
                                        "isDraft": true,
                                        "isCrossRepository": false,
                                        "headRefName": "order-up/feat",
                                        "headRefOid": head_q,
                                        "baseRefName": "main",
                                        "baseRefOid": base_q,
                                        "mergeable": "MERGEABLE",
                                        "mergeStateStatus": "BEHIND",
                                        "autoMergeRequest": null,
                                        "mergeQueueEntry": null,
                                        "headCommit": {
                                            "nodes": [{
                                                "commit": {
                                                    "oid": head_q,
                                                    "parents": {
                                                        "totalCount": 2,
                                                        "pageInfo": { "hasNextPage": false },
                                                        "nodes": [
                                                            { "oid": "1".repeat(40) },
                                                            { "oid": base_q }
                                                        ]
                                                    }
                                                }
                                            }]
                                        },
                                        "allCommits": {
                                            "totalCount": 1,
                                            "nodes": [{ "commit": { "signature": { "isValid": true } } }]
                                        }
                                    }
                                }
                            }
                        }))
                    }
                }),
            )
            .route(
                &format!("/repos/acme/demo/compare/{base_oid}...{head}"),
                get(move |headers: AxumHeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer read-tok");
                    Json(json!({ "status": "diverged", "ahead_by": 1, "behind_by": 3 }))
                }),
            )
            .route(
                "/repos/acme/demo/pulls/42/update-branch",
                put(move |headers: AxumHeaderMap, Json(payload): Json<Value>| {
                    let head_put = head_put.clone();
                    async move {
                        assert_eq!(headers["authorization"], "Bearer write-tok");
                        if payload.get("expected_head_sha").and_then(Value::as_str)
                            == Some(head_put.as_str())
                        {
                            (
                                axum::http::StatusCode::ACCEPTED,
                                Json(json!({ "message": "Updating pull request branch." })),
                            )
                        } else {
                            (
                                axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                                Json(json!({ "message": "expected head sha didn't match current ref" })),
                            )
                        }
                    }
                }),
            );

        let base_url = spawn_mock_github(app).await;
        let dir = tempfile::tempdir().unwrap();
        let read_path = dir.path().join("read-token");
        let write_path = dir.path().join("write-token");
        std::fs::write(&read_path, "read-tok\n").unwrap();
        std::fs::write(&write_path, "write-tok\n").unwrap();

        // Read-only client refuses update_pr_branch.
        let ro_cfg = HttpGitHubConfig::resolve(Some(true), |key| match key {
            "GITHUB_READ_TOKEN_FILE" => Some(read_path.clone().into_os_string()),
            "GITHUB_WRITE_TOKEN_FILE" => Some(write_path.clone().into_os_string()),
            "GITHUB_API_URL" => Some(base_url.clone().into()),
            _ => None,
        });
        let ro_client = HttpGitHubClient::new(ro_cfg).unwrap();
        assert!(ro_client
            .update_pr_branch("acme/demo", 42, &head)
            .await
            .unwrap_err()
            .is_refused());

        // Read-write client routes reads to read-tok and update-branch to write-tok.
        let rw_cfg = HttpGitHubConfig::resolve(Some(false), |key| match key {
            "GITHUB_READ_TOKEN_FILE" => Some(read_path.clone().into_os_string()),
            "GITHUB_WRITE_TOKEN_FILE" => Some(write_path.clone().into_os_string()),
            "GITHUB_API_URL" => Some(base_url.clone().into()),
            _ => None,
        });
        let client = HttpGitHubClient::new(rw_cfg).unwrap();

        let info = client
            .inspect_pr_for_branch_update("acme/demo", 42)
            .await
            .unwrap();
        assert_eq!(info.default_branch_name.as_deref(), Some("main"));
        assert_eq!(info.behind_by, Some(3));
        assert_eq!(info.auto_merge_enabled, Some(false));
        assert_eq!(info.in_merge_queue, Some(false));
        assert_eq!(info.all_commits_signed, Some(true));
        assert_eq!(
            info.head_commit,
            Some(crate::github::HeadCommitLineage {
                oid: head.clone(),
                parents: vec!["1".repeat(40), base_oid],
                total_parent_count: 2,
                parents_has_next_page: false,
            })
        );

        let accepted = client
            .update_pr_branch("acme/demo", 42, &head)
            .await
            .unwrap();
        assert!(accepted.accepted);
        assert_eq!(
            accepted.message.as_deref(),
            Some("Updating pull request branch.")
        );

        // Stale SHA -> 422 error.
        let stale = "f".repeat(40);
        assert!(client
            .update_pr_branch("acme/demo", 42, &stale)
            .await
            .is_err());

        // Uppercase SHA rejected locally before network call.
        let upper = "A".repeat(40);
        assert!(client
            .update_pr_branch("acme/demo", 42, &upper)
            .await
            .is_err());
    }
}
