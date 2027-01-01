//! Dedicated, default-off GitHub App adapter for staging image builds.
//!
//! Strictly scoped to the two allowlisted repositories
//! (`voltagecloud/ghost-kitchen` and `voltagecloud/voltage-terraform`), minting
//! one-repository short-lived installation tokens per operation and never
//! exposing raw credentials to callers, logs, or persisted state.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use order_up_core::parse_strict_rfc3339_utc;
use order_up_core::staging_image_builds::{
    LowerHex40, ObservedWorkflowRun, ResolvedStagingImageBuildIntent, BUZZ_AGENT_REPOSITORY,
    EVIDENCE_ARTIFACT_NAME, EVIDENCE_FILENAME, MAX_EVIDENCE_JSON_BYTES, PRIVATE_WORKER_REPOSITORY,
};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, USER_AGENT};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::error::{AdapterError, AdapterResult};

pub const DEFAULT_GITHUB_API_URL: &str = "https://api.github.com";
const DEFAULT_TIMEOUT_SECS: u64 = 15;
const MAX_TIMEOUT_SECS: u64 = 60;
const MAX_JWT_FILE_BYTES: usize = 16 * 1024;
const MAX_RESPONSE_BODY_BYTES: usize = 256 * 1024;

fn default_api_base_url() -> String {
    DEFAULT_GITHUB_API_URL.to_owned()
}

const fn default_timeout_secs() -> u64 {
    DEFAULT_TIMEOUT_SECS
}

const fn default_max_artifact_bytes() -> usize {
    MAX_EVIDENCE_JSON_BYTES
}

/// Configuration for the dedicated staging image build GitHub App adapter.
///
/// Defaults to `enabled = false` (disabled by default).
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StagingImageBuildAdapterConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_api_base_url")]
    pub api_base_url: String,
    #[serde(default)]
    pub app_id: Option<u64>,
    #[serde(default)]
    pub app_jwt_file: Option<PathBuf>,
    #[serde(default)]
    pub installation_ids: BTreeMap<String, u64>,
    #[serde(default)]
    pub trusted_actors: BTreeSet<String>,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_max_artifact_bytes")]
    pub max_artifact_bytes: usize,
}

impl Default for StagingImageBuildAdapterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            api_base_url: default_api_base_url(),
            app_id: None,
            app_jwt_file: None,
            installation_ids: BTreeMap::new(),
            trusted_actors: BTreeSet::new(),
            timeout_secs: default_timeout_secs(),
            max_artifact_bytes: default_max_artifact_bytes(),
        }
    }
}

impl std::fmt::Debug for StagingImageBuildAdapterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagingImageBuildAdapterConfig")
            .field("enabled", &self.enabled)
            .field("api_base_url", &self.api_base_url)
            .field("app_id", &self.app_id)
            .field("app_jwt_file_configured", &self.app_jwt_file.is_some())
            .field(
                "installation_repos",
                &self.installation_ids.keys().collect::<Vec<_>>(),
            )
            .field("trusted_actors", &self.trusted_actors)
            .field("timeout_secs", &self.timeout_secs)
            .field("max_artifact_bytes", &self.max_artifact_bytes)
            .finish()
    }
}

impl StagingImageBuildAdapterConfig {
    pub fn validate(&self) -> Result<(), String> {
        for repo in self.installation_ids.keys() {
            if !is_allowed_repository(repo) {
                return Err(format!(
                    "staging_image_builds.installation_ids contains disallowed repository '{repo}'; only '{BUZZ_AGENT_REPOSITORY}' and '{PRIVATE_WORKER_REPOSITORY}' are permitted"
                ));
            }
        }
        if !(1..=MAX_TIMEOUT_SECS).contains(&self.timeout_secs) {
            return Err(format!(
                "staging_image_builds.timeout_secs must be between 1 and {MAX_TIMEOUT_SECS}"
            ));
        }
        if self.max_artifact_bytes == 0 || self.max_artifact_bytes > MAX_RESPONSE_BODY_BYTES {
            return Err(format!(
                "staging_image_builds.max_artifact_bytes must be between 1 and {MAX_RESPONSE_BODY_BYTES}"
            ));
        }
        if !self.enabled {
            return Ok(());
        }
        if self.app_id.is_none_or(|id| id == 0) {
            return Err("staging_image_builds.app_id is required when enabled".to_owned());
        }
        if self.app_jwt_file.is_none() {
            return Err("staging_image_builds.app_jwt_file is required when enabled".to_owned());
        }
        if self.trusted_actors.is_empty() || self.trusted_actors.iter().any(|a| a.trim().is_empty())
        {
            return Err(
                "staging_image_builds.trusted_actors must contain at least one non-empty actor login when enabled"
                    .to_owned(),
            );
        }
        let parsed = url::Url::parse(&self.api_base_url)
            .map_err(|_| "staging_image_builds.api_base_url is not a valid URL".to_owned())?;
        if !matches!(parsed.scheme(), "https" | "http") {
            return Err("staging_image_builds.api_base_url must use http or https".to_owned());
        }
        Ok(())
    }
}

pub fn is_allowed_repository(repo: &str) -> bool {
    matches!(repo, BUZZ_AGENT_REPOSITORY | PRIVATE_WORKER_REPOSITORY)
}

/// Snapshot of the target branch ref HEAD before dispatching a workflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefHeadSnapshot {
    pub head_sha: LowerHex40,
}

/// Outcome of a `workflow_dispatch` HTTP call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchOutcome {
    /// GitHub confirmed dispatch acceptance (`204 No Content`).
    Accepted,
    /// Outcome is unknown (timeout, transport failure, or 5xx). Caller MUST NOT
    /// redispatch and must reconcile read-only via workflow run inspection.
    Uncertain(String),
    /// GitHub definitively rejected dispatch (`4xx`).
    Rejected(String),
}

/// Narrow GitHub App adapter trait for staging image builds.
#[async_trait]
pub trait StagingImageBuildGitHub: Send + Sync {
    fn is_enabled(&self) -> bool;
    fn trusted_actors(&self) -> &BTreeSet<String>;

    async fn read_ref_head(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
    ) -> AdapterResult<RefHeadSnapshot>;

    async fn dispatch_workflow(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
    ) -> AdapterResult<DispatchOutcome>;

    async fn list_workflow_runs(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
        created_after_unix: i64,
    ) -> AdapterResult<Vec<ObservedWorkflowRun>>;

    async fn read_evidence_artifact(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
        run_id: &str,
    ) -> AdapterResult<Option<String>>;
}

fn disabled_err() -> AdapterError {
    AdapterError::Refused {
        status: Some(403),
        message: "staging image build GitHub App adapter is disabled".to_owned(),
    }
}

/// Default-off adapter that fails closed on every operation.
#[derive(Debug, Default)]
pub struct DisabledStagingImageBuildGitHub {
    empty_actors: BTreeSet<String>,
}

#[async_trait]
impl StagingImageBuildGitHub for DisabledStagingImageBuildGitHub {
    fn is_enabled(&self) -> bool {
        false
    }

    fn trusted_actors(&self) -> &BTreeSet<String> {
        &self.empty_actors
    }

    async fn read_ref_head(
        &self,
        _intent: &ResolvedStagingImageBuildIntent,
    ) -> AdapterResult<RefHeadSnapshot> {
        Err(disabled_err())
    }

    async fn dispatch_workflow(
        &self,
        _intent: &ResolvedStagingImageBuildIntent,
    ) -> AdapterResult<DispatchOutcome> {
        Err(disabled_err())
    }

    async fn list_workflow_runs(
        &self,
        _intent: &ResolvedStagingImageBuildIntent,
        _created_after_unix: i64,
    ) -> AdapterResult<Vec<ObservedWorkflowRun>> {
        Err(disabled_err())
    }

    async fn read_evidence_artifact(
        &self,
        _intent: &ResolvedStagingImageBuildIntent,
        _run_id: &str,
    ) -> AdapterResult<Option<String>> {
        Err(disabled_err())
    }
}

#[derive(Clone, Copy)]
enum TokenScope {
    ReadOnly,
    WorkflowDispatch,
}

/// Dedicated HTTP GitHub App adapter using one-repo short-lived installation tokens.
pub struct HttpStagingImageBuildGitHub {
    config: StagingImageBuildAdapterConfig,
    client: Client,
}

impl HttpStagingImageBuildGitHub {
    pub fn new(config: StagingImageBuildAdapterConfig) -> AdapterResult<Self> {
        config.validate().map_err(|message| AdapterError::Refused {
            status: None,
            message,
        })?;
        let client = Client::builder()
            .timeout(Duration::from_secs(config.timeout_secs))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| AdapterError::Malformed {
                message: format!("failed to build staging GitHub App HTTP client: {e}"),
            })?;
        Ok(Self { config, client })
    }

    fn require_enabled(&self) -> AdapterResult<()> {
        if !self.config.enabled {
            return Err(disabled_err());
        }
        Ok(())
    }

    fn repo_parts(repo: &str) -> AdapterResult<(&str, &str)> {
        if !is_allowed_repository(repo) {
            return Err(AdapterError::Refused {
                status: Some(403),
                message: format!("repository '{repo}' is not allowlisted"),
            });
        }
        repo.split_once('/').ok_or_else(|| AdapterError::Malformed {
            message: "invalid owner/repo slug".to_owned(),
        })
    }

    fn read_app_jwt(&self) -> AdapterResult<String> {
        let path = self
            .config
            .app_jwt_file
            .as_deref()
            .ok_or_else(|| AdapterError::Refused {
                status: None,
                message: "staging image build GitHub App JWT file is not configured".to_owned(),
            })?;
        let meta = std::fs::metadata(path).map_err(|_| AdapterError::Refused {
            status: None,
            message: "unable to stat staging image build GitHub App JWT file".to_owned(),
        })?;
        if meta.len() as usize > MAX_JWT_FILE_BYTES {
            return Err(AdapterError::Refused {
                status: None,
                message: "staging image build GitHub App JWT file exceeds maximum size".to_owned(),
            });
        }
        let raw = std::fs::read_to_string(path).map_err(|_| AdapterError::Refused {
            status: None,
            message: "unable to read staging image build GitHub App JWT file".to_owned(),
        })?;
        let token = raw.trim();
        if token.is_empty() || token.bytes().any(|b| b.is_ascii_control()) {
            return Err(AdapterError::Refused {
                status: None,
                message: "staging image build GitHub App JWT file is empty or malformed".to_owned(),
            });
        }
        Ok(token.to_owned())
    }

    /// Mints a short-lived installation token scoped strictly to ONE allowlisted
    /// repository and minimal permissions. The raw token is never logged or
    /// returned outside this adapter.
    async fn mint_single_repo_token(
        &self,
        repository: &str,
        scope: TokenScope,
    ) -> AdapterResult<String> {
        self.require_enabled()?;
        let (_, repo_name) = Self::repo_parts(repository)?;
        let installation_id = self
            .config
            .installation_ids
            .get(repository)
            .copied()
            .ok_or_else(|| AdapterError::Refused {
                status: Some(403),
                message: format!(
                    "no GitHub App installation_id configured for repository '{repository}'"
                ),
            })?;
        let app_jwt = self.read_app_jwt()?;
        let url = format!(
            "{}/app/installations/{installation_id}/access_tokens",
            self.config.api_base_url.trim_end_matches('/')
        );
        let permissions = match scope {
            TokenScope::ReadOnly => json!({ "actions": "read", "contents": "read" }),
            TokenScope::WorkflowDispatch => json!({ "actions": "write", "contents": "read" }),
        };
        let body = json!({
            "repositories": [repo_name],
            "permissions": permissions,
        });
        let resp = self
            .client
            .post(&url)
            .headers(github_headers(&app_jwt)?)
            .json(&body)
            .send()
            .await
            .map_err(|_| AdapterError::Unavailable {
                status: None,
                retry_after: None,
                message: "GitHub App token exchange request failed".to_owned(),
            })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(AdapterError::Refused {
                status: Some(status.as_u16()),
                message: format!(
                    "GitHub App token exchange denied with HTTP {}",
                    status.as_u16()
                ),
            });
        }
        let bytes = read_bounded_bytes(resp, MAX_RESPONSE_BODY_BYTES).await?;
        let parsed: Value =
            serde_json::from_slice(&bytes).map_err(|_| AdapterError::Malformed {
                message: "invalid JSON in installation token response".to_owned(),
            })?;
        let token = parsed
            .get("token")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|t| !t.is_empty() && !t.bytes().any(|b| b.is_ascii_control()))
            .ok_or_else(|| AdapterError::Malformed {
                message: "installation token response missing valid token".to_owned(),
            })?;
        Ok(token.to_owned())
    }
}

#[async_trait]
impl StagingImageBuildGitHub for HttpStagingImageBuildGitHub {
    fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    fn trusted_actors(&self) -> &BTreeSet<String> {
        &self.config.trusted_actors
    }

    async fn read_ref_head(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
    ) -> AdapterResult<RefHeadSnapshot> {
        let token = self
            .mint_single_repo_token(intent.repository(), TokenScope::ReadOnly)
            .await?;
        let (owner, repo) = Self::repo_parts(intent.repository())?;
        let url = format!(
            "{}/repos/{owner}/{repo}/git/ref/heads/{}",
            self.config.api_base_url.trim_end_matches('/'),
            intent.ref_name()
        );
        let resp = self
            .client
            .get(&url)
            .headers(github_headers(&token)?)
            .send()
            .await
            .map_err(|_| AdapterError::Unavailable {
                status: None,
                retry_after: None,
                message: "GitHub ref HEAD lookup failed".to_owned(),
            })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(AdapterError::Unavailable {
                status: Some(status.as_u16()),
                retry_after: None,
                message: format!("GitHub ref HEAD lookup returned HTTP {}", status.as_u16()),
            });
        }
        let bytes = read_bounded_bytes(resp, MAX_RESPONSE_BODY_BYTES).await?;
        let parsed: Value =
            serde_json::from_slice(&bytes).map_err(|_| AdapterError::Malformed {
                message: "invalid JSON in git ref response".to_owned(),
            })?;
        let sha_raw = parsed
            .get("object")
            .and_then(|o| o.get("sha"))
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::Malformed {
                message: "git ref response missing object.sha".to_owned(),
            })?;
        let head_sha =
            LowerHex40::parse(sha_raw, "ref_head.sha").map_err(|e| AdapterError::Malformed {
                message: e.to_string(),
            })?;
        Ok(RefHeadSnapshot { head_sha })
    }

    async fn dispatch_workflow(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
    ) -> AdapterResult<DispatchOutcome> {
        let token = self
            .mint_single_repo_token(intent.repository(), TokenScope::WorkflowDispatch)
            .await?;
        let (owner, repo) = Self::repo_parts(intent.repository())?;
        let url = format!(
            "{}/repos/{owner}/{repo}/actions/workflows/{}/dispatches",
            self.config.api_base_url.trim_end_matches('/'),
            intent.workflow_filename()
        );
        let body = json!({
            "ref": intent.ref_name(),
            "inputs": intent.workflow_dispatch_inputs(),
        });
        let resp = match self
            .client
            .post(&url)
            .headers(github_headers(&token)?)
            .json(&body)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                let kind = if err.is_timeout() {
                    "timed out"
                } else {
                    "transport error"
                };
                return Ok(DispatchOutcome::Uncertain(format!(
                    "workflow_dispatch {kind}; reconcile read-only before taking further action"
                )));
            }
        };
        let status = resp.status();
        if status == StatusCode::NO_CONTENT
            || status == StatusCode::OK
            || status == StatusCode::ACCEPTED
        {
            return Ok(DispatchOutcome::Accepted);
        }
        if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
            return Ok(DispatchOutcome::Uncertain(format!(
                "workflow_dispatch returned ambiguous HTTP {}; reconcile read-only",
                status.as_u16()
            )));
        }
        Ok(DispatchOutcome::Rejected(format!(
            "workflow_dispatch rejected with HTTP {}",
            status.as_u16()
        )))
    }

    async fn list_workflow_runs(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
        created_after_unix: i64,
    ) -> AdapterResult<Vec<ObservedWorkflowRun>> {
        let token = self
            .mint_single_repo_token(intent.repository(), TokenScope::ReadOnly)
            .await?;
        let (owner, repo) = Self::repo_parts(intent.repository())?;
        let url = format!(
            "{}/repos/{owner}/{repo}/actions/workflows/{}/runs?branch={}&head_sha={}&event=workflow_dispatch&per_page=20",
            self.config.api_base_url.trim_end_matches('/'),
            intent.workflow_filename(),
            intent.ref_name(),
            intent.expected_sha().as_str()
        );
        let resp = self
            .client
            .get(&url)
            .headers(github_headers(&token)?)
            .send()
            .await
            .map_err(|_| AdapterError::Unavailable {
                status: None,
                retry_after: None,
                message: "GitHub workflow runs lookup failed".to_owned(),
            })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(AdapterError::Unavailable {
                status: Some(status.as_u16()),
                retry_after: None,
                message: format!(
                    "GitHub workflow runs lookup returned HTTP {}",
                    status.as_u16()
                ),
            });
        }
        let bytes = read_bounded_bytes(resp, MAX_RESPONSE_BODY_BYTES).await?;
        let parsed: Value =
            serde_json::from_slice(&bytes).map_err(|_| AdapterError::Malformed {
                message: "invalid JSON in workflow runs response".to_owned(),
            })?;
        let arr = parsed
            .get("workflow_runs")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::Malformed {
                message: "workflow runs response missing workflow_runs array".to_owned(),
            })?;
        let mut runs = Vec::new();
        for item in arr {
            let Some(id) = item.get("id").and_then(Value::as_u64) else {
                continue;
            };
            let Some(run_attempt) = item
                .get("run_attempt")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
            else {
                continue;
            };
            let Some(workflow_path) = item.get("path").and_then(Value::as_str) else {
                continue;
            };
            let Some(head_branch) = item.get("head_branch").and_then(Value::as_str) else {
                continue;
            };
            let Some(head_sha) = item.get("head_sha").and_then(Value::as_str) else {
                continue;
            };
            let Some(actor_login) = item
                .get("triggering_actor")
                .or_else(|| item.get("actor"))
                .and_then(|a| a.get("login"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            let Some(event) = item.get("event").and_then(Value::as_str) else {
                continue;
            };
            let Some(run_status) = item.get("status").and_then(Value::as_str) else {
                continue;
            };
            let conclusion = item
                .get("conclusion")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let html_url = item
                .get("html_url")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let created_at_unix = item
                .get("created_at")
                .and_then(Value::as_str)
                .and_then(parse_strict_rfc3339_utc)
                .map(|dt| dt.unix_timestamp())
                .unwrap_or(0);
            if created_at_unix < created_after_unix {
                continue;
            }
            runs.push(ObservedWorkflowRun {
                run_id: id.to_string(),
                run_attempt,
                workflow_path: workflow_path.to_owned(),
                head_branch: head_branch.to_owned(),
                head_sha: head_sha.to_owned(),
                actor_login: actor_login.to_owned(),
                event: event.to_owned(),
                status: run_status.to_owned(),
                conclusion,
                html_url,
                created_at_unix,
            });
        }
        Ok(runs)
    }

    async fn read_evidence_artifact(
        &self,
        intent: &ResolvedStagingImageBuildIntent,
        run_id: &str,
    ) -> AdapterResult<Option<String>> {
        let token = self
            .mint_single_repo_token(intent.repository(), TokenScope::ReadOnly)
            .await?;
        let (owner, repo) = Self::repo_parts(intent.repository())?;
        let list_url = format!(
            "{}/repos/{owner}/{repo}/actions/runs/{run_id}/artifacts?name={EVIDENCE_ARTIFACT_NAME}",
            self.config.api_base_url.trim_end_matches('/')
        );
        let resp = self
            .client
            .get(&list_url)
            .headers(github_headers(&token)?)
            .send()
            .await
            .map_err(|_| AdapterError::Unavailable {
                status: None,
                retry_after: None,
                message: "GitHub artifacts lookup failed".to_owned(),
            })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(AdapterError::Unavailable {
                status: Some(status.as_u16()),
                retry_after: None,
                message: format!("GitHub artifacts lookup returned HTTP {}", status.as_u16()),
            });
        }
        let bytes = read_bounded_bytes(resp, MAX_RESPONSE_BODY_BYTES).await?;
        let parsed: Value =
            serde_json::from_slice(&bytes).map_err(|_| AdapterError::Malformed {
                message: "invalid JSON in artifacts response".to_owned(),
            })?;
        let artifacts = parsed
            .get("artifacts")
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::Malformed {
                message: "artifacts response missing artifacts array".to_owned(),
            })?;
        let Some(artifact) = artifacts.iter().find(|a| {
            a.get("name").and_then(Value::as_str) == Some(EVIDENCE_ARTIFACT_NAME)
                && a.get("expired").and_then(Value::as_bool) != Some(true)
        }) else {
            return Ok(None);
        };
        let artifact_id =
            artifact
                .get("id")
                .and_then(Value::as_u64)
                .ok_or_else(|| AdapterError::Malformed {
                    message: "artifact missing numeric id".to_owned(),
                })?;
        if let Some(size) = artifact.get("size_in_bytes").and_then(Value::as_u64) {
            if size as usize > self.config.max_artifact_bytes {
                return Err(AdapterError::Malformed {
                    message: format!(
                        "artifact size {size} exceeds max_artifact_bytes {}",
                        self.config.max_artifact_bytes
                    ),
                });
            }
        }
        let download_url = format!(
            "{}/repos/{owner}/{repo}/actions/artifacts/{artifact_id}/zip",
            self.config.api_base_url.trim_end_matches('/')
        );
        let dl_resp = self
            .client
            .get(&download_url)
            .headers(github_headers(&token)?)
            .send()
            .await
            .map_err(|_| AdapterError::Unavailable {
                status: None,
                retry_after: None,
                message: "GitHub artifact download failed".to_owned(),
            })?;
        let dl_status = dl_resp.status();
        if !dl_status.is_success() {
            return Err(AdapterError::Unavailable {
                status: Some(dl_status.as_u16()),
                retry_after: None,
                message: format!(
                    "GitHub artifact download returned HTTP {}",
                    dl_status.as_u16()
                ),
            });
        }
        let body = read_bounded_bytes(dl_resp, self.config.max_artifact_bytes).await?;
        let extracted = extract_evidence_json_from_artifact_bytes(&body)?;
        Ok(Some(extracted))
    }
}

fn github_headers(bearer: &str) -> AdapterResult<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(
        ACCEPT,
        HeaderValue::from_static("application/vnd.github+json"),
    );
    headers.insert(
        USER_AGENT,
        HeaderValue::from_static("order-up-staging-builds"),
    );
    headers.insert(
        "X-GitHub-Api-Version",
        HeaderValue::from_static("2022-11-28"),
    );
    let auth_val = HeaderValue::from_str(&format!("Bearer {bearer}")).map_err(|_| {
        AdapterError::Malformed {
            message: "invalid characters in authorization token".to_owned(),
        }
    })?;
    headers.insert(AUTHORIZATION, auth_val);
    Ok(headers)
}

async fn read_bounded_bytes(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> AdapterResult<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|_| AdapterError::Unavailable {
        status: None,
        retry_after: None,
        message: "failed reading GitHub response body".to_owned(),
    })? {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(AdapterError::Malformed {
                message: format!("response body exceeds limit of {max_bytes} bytes"),
            });
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// Extracts `staging-image-build-v1.json` from a stored ZIP archive (or raw JSON
/// fixture) with strict entry-name and size bounds.
pub fn extract_evidence_json_from_artifact_bytes(bytes: &[u8]) -> AdapterResult<String> {
    if bytes.starts_with(b"PK\x03\x04") {
        if bytes.len() < 30 {
            return Err(AdapterError::Malformed {
                message: "truncated ZIP header".to_owned(),
            });
        }
        let flags = u16::from_le_bytes([bytes[6], bytes[7]]);
        if flags & 0x0008 != 0 {
            return Err(AdapterError::Malformed {
                message: "streaming ZIP data descriptors are not supported".to_owned(),
            });
        }
        let compression = u16::from_le_bytes([bytes[8], bytes[9]]);
        if compression != 0 {
            return Err(AdapterError::Malformed {
                message: format!("unsupported ZIP compression method {compression}"),
            });
        }
        let comp_size = u32::from_le_bytes([bytes[18], bytes[19], bytes[20], bytes[21]]) as usize;
        let uncomp_size = u32::from_le_bytes([bytes[22], bytes[23], bytes[24], bytes[25]]) as usize;
        let name_len = u16::from_le_bytes([bytes[26], bytes[27]]) as usize;
        let extra_len = u16::from_le_bytes([bytes[28], bytes[29]]) as usize;
        if comp_size != uncomp_size || uncomp_size > MAX_EVIDENCE_JSON_BYTES {
            return Err(AdapterError::Malformed {
                message: "invalid or oversized ZIP entry".to_owned(),
            });
        }
        let name_start = 30;
        let name_end = name_start + name_len;
        let data_start = name_end + extra_len;
        let data_end = data_start + comp_size;
        if data_end > bytes.len() {
            return Err(AdapterError::Malformed {
                message: "ZIP entry extends past archive end".to_owned(),
            });
        }
        let name = std::str::from_utf8(&bytes[name_start..name_end]).map_err(|_| {
            AdapterError::Malformed {
                message: "non-UTF8 ZIP entry filename".to_owned(),
            }
        })?;
        if name != EVIDENCE_FILENAME {
            return Err(AdapterError::Malformed {
                message: format!(
                    "unexpected evidence filename '{name}'; expected '{EVIDENCE_FILENAME}'"
                ),
            });
        }
        if bytes[data_end..].starts_with(b"PK\x03\x04") {
            return Err(AdapterError::Malformed {
                message: "evidence artifact archive must contain exactly one file".to_owned(),
            });
        }
        let json_str = std::str::from_utf8(&bytes[data_start..data_end]).map_err(|_| {
            AdapterError::Malformed {
                message: "evidence JSON is not valid UTF-8".to_owned(),
            }
        })?;
        return Ok(json_str.to_owned());
    }
    if bytes.len() > MAX_EVIDENCE_JSON_BYTES {
        return Err(AdapterError::Malformed {
            message: "evidence JSON exceeds size limit".to_owned(),
        });
    }
    std::str::from_utf8(bytes)
        .map(ToOwned::to_owned)
        .map_err(|_| AdapterError::Malformed {
            message: "evidence payload is not valid UTF-8".to_owned(),
        })
}

/// Builds a minimal single-entry stored ZIP archive for offline tests.
pub fn build_stored_zip_fixture(filename: &str, content: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let name_bytes = filename.as_bytes();
    let len = content.len() as u32;
    out.extend_from_slice(b"PK\x03\x04");
    out.extend_from_slice(&20u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(content);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Path, State};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use std::sync::{Arc, Mutex};

    const SAMPLE_UUID: &str = "11111111-2222-4333-8444-555555555555";
    const SAMPLE_SHA: &str = "0123456789abcdef0123456789abcdef01234567";

    #[test]
    fn default_config_is_disabled_and_rejects_disallowed_repos() {
        let cfg = StagingImageBuildAdapterConfig::default();
        assert!(!cfg.enabled);
        assert!(cfg.validate().is_ok());

        let mut bad = cfg.clone();
        bad.installation_ids
            .insert("voltagecloud/backend".to_owned(), 999);
        assert!(bad.validate().is_err());
    }

    #[tokio::test]
    async fn disabled_adapter_fails_closed() {
        let adapter = DisabledStagingImageBuildGitHub::default();
        assert!(!adapter.is_enabled());
        let intent = ResolvedStagingImageBuildIntent::parse_json_str(&format!(
            r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}"}}"#
        ))
        .unwrap();
        assert!(adapter.read_ref_head(&intent).await.is_err());
        assert!(adapter.dispatch_workflow(&intent).await.is_err());
        assert!(adapter.list_workflow_runs(&intent, 0).await.is_err());
        assert!(adapter.read_evidence_artifact(&intent, "1").await.is_err());
    }

    #[tokio::test]
    async fn http_adapter_scopes_installation_token_to_single_repo_and_reads_stored_zip() {
        let recorded_token_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_dispatch_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let tb = recorded_token_bodies.clone();
        let db = recorded_dispatch_bodies.clone();

        let evidence_json = format!(
            r#"{{"schema_version":1,"request_id":"{SAMPLE_UUID}","kind":"buzz_agent","repository":"voltagecloud/ghost-kitchen","workflow":".github/workflows/images.yml","ref":"refs/heads/main","sha":"{SAMPLE_SHA}","run_id":"42","run_attempt":1,"tag":"staging-1","digest":"sha256:{}","ecr_digest":"sha256:{}","scan":{{"status":"passed","severity_counts":{{"critical":0,"high":0}},"requires_follow_up":false}}}}"#,
            "a".repeat(64),
            "b".repeat(64)
        );
        let zip_bytes = build_stored_zip_fixture(EVIDENCE_FILENAME, evidence_json.as_bytes());
        let zip_state = Arc::new(zip_bytes);

        let app = Router::new()
            .route(
                "/app/installations/{id}/access_tokens",
                post({
                    let tb = tb.clone();
                    move |Path(_id): Path<u64>, Json(body): Json<Value>| async move {
                        tb.lock().unwrap().push(body);
                        Json(json!({"token": "ghs_short_lived_secret_token"}))
                    }
                }),
            )
            .route(
                "/repos/voltagecloud/ghost-kitchen/git/ref/heads/main",
                get(|| async { Json(json!({"object": {"sha": SAMPLE_SHA}})) }),
            )
            .route(
                "/repos/voltagecloud/ghost-kitchen/actions/workflows/images.yml/dispatches",
                post({
                    let db = db.clone();
                    move |Json(body): Json<Value>| async move {
                        db.lock().unwrap().push(body);
                        StatusCode::NO_CONTENT
                    }
                }),
            )
            .route(
                "/repos/voltagecloud/ghost-kitchen/actions/runs/42/artifacts",
                get(|| async {
                    Json(json!({
                        "artifacts": [{"id": 77, "name": EVIDENCE_ARTIFACT_NAME, "expired": false, "size_in_bytes": 512}]
                    }))
                }),
            )
            .route(
                "/repos/voltagecloud/ghost-kitchen/actions/artifacts/77/zip",
                get(|State(zip): State<Arc<Vec<u8>>>| async move { (*zip).clone() }),
            )
            .with_state(zip_state);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let dir = tempfile::tempdir().unwrap();
        let jwt_path = dir.path().join("app.jwt");
        std::fs::write(&jwt_path, "eyJhbGciOiJSUzI1NiJ9.fixture.sig\n").unwrap();

        let mut installation_ids = BTreeMap::new();
        installation_ids.insert(BUZZ_AGENT_REPOSITORY.to_owned(), 1001);
        let cfg = StagingImageBuildAdapterConfig {
            enabled: true,
            api_base_url: format!("http://{addr}"),
            app_id: Some(12345),
            app_jwt_file: Some(jwt_path),
            installation_ids,
            trusted_actors: BTreeSet::from(["voltage-staging-builder[bot]".to_owned()]),
            timeout_secs: 5,
            max_artifact_bytes: MAX_EVIDENCE_JSON_BYTES,
        };
        let adapter = HttpStagingImageBuildGitHub::new(cfg).unwrap();
        let intent = ResolvedStagingImageBuildIntent::parse_json_str(&format!(
            r#"{{"kind":"buzz_agent","expected_sha":"{SAMPLE_SHA}","request_id":"{SAMPLE_UUID}"}}"#
        ))
        .unwrap();

        let head = adapter.read_ref_head(&intent).await.unwrap();
        assert_eq!(head.head_sha.as_str(), SAMPLE_SHA);

        let outcome = adapter.dispatch_workflow(&intent).await.unwrap();
        assert_eq!(outcome, DispatchOutcome::Accepted);

        let extracted = adapter
            .read_evidence_artifact(&intent, "42")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(extracted, evidence_json);

        let token_bodies = recorded_token_bodies.lock().unwrap();
        assert_eq!(token_bodies.len(), 3);
        for body in token_bodies.iter() {
            assert_eq!(body["repositories"], json!(["ghost-kitchen"]));
        }
        assert_eq!(
            token_bodies[0]["permissions"],
            json!({"actions": "read", "contents": "read"})
        );
        assert_eq!(
            token_bodies[1]["permissions"],
            json!({"actions": "write", "contents": "read"})
        );

        let dispatch_bodies = recorded_dispatch_bodies.lock().unwrap();
        assert_eq!(dispatch_bodies.len(), 1);
        assert_eq!(dispatch_bodies[0]["ref"], json!("main"));
        assert_eq!(dispatch_bodies[0]["inputs"]["publish"], json!("true"));
        assert_eq!(dispatch_bodies[0]["inputs"]["buzz_agent"], json!("true"));
        assert_eq!(dispatch_bodies[0]["inputs"]["ci_rust"], json!("false"));
    }
}
