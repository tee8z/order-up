//! Dedicated, default-off GitHub App adapter for staging image builds.
//!
//! Strictly scoped to the two allowlisted repositories
//! (`voltagecloud/ghost-kitchen` and `voltagecloud/voltage-terraform`), minting
//! one-repository short-lived installation tokens per operation and never
//! exposing raw credentials to callers, logs, or persisted state.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use flate2::read::DeflateDecoder;
use flate2::Crc;
use order_up_core::parse_strict_rfc3339_utc;
use order_up_core::staging_image_builds::{
    validate_decimal_run_id, LowerHex40, ObservedWorkflowRun, ResolvedStagingImageBuildIntent,
    BUZZ_AGENT_REPOSITORY, EVIDENCE_ARTIFACT_NAME, EVIDENCE_FILENAME, MAX_EVIDENCE_JSON_BYTES,
    PRIVATE_WORKER_REPOSITORY,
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
    /// GitHub confirmed dispatch acceptance (`204 No Content`, or `200`/`201`/`202`
    /// optionally returning the exact `workflow_run_id`).
    Accepted {
        workflow_run_id: Option<String>,
        run_url: Option<String>,
    },
    /// Outcome is unknown (timeout, transport failure, 5xx, or ambiguous body).
    /// Caller MUST NOT redispatch and must reconcile read-only via workflow runs.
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
        if status == StatusCode::NO_CONTENT {
            return Ok(DispatchOutcome::Accepted {
                workflow_run_id: None,
                run_url: None,
            });
        }
        if status == StatusCode::OK
            || status == StatusCode::CREATED
            || status == StatusCode::ACCEPTED
        {
            let bytes = match read_bounded_bytes(resp, MAX_RESPONSE_BODY_BYTES).await {
                Ok(b) => b,
                Err(_) => {
                    return Ok(DispatchOutcome::Uncertain(
                        "workflow_dispatch returned unreadable success body; reconcile read-only"
                            .to_owned(),
                    ));
                }
            };
            if bytes.iter().all(u8::is_ascii_whitespace) {
                return Ok(DispatchOutcome::Accepted {
                    workflow_run_id: None,
                    run_url: None,
                });
            }
            return Ok(parse_dispatch_success_body(&bytes, intent.repository()));
        }
        if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
            return Ok(DispatchOutcome::Uncertain(format!(
                "workflow_dispatch returned ambiguous HTTP {}; reconcile read-only",
                status.as_u16()
            )));
        }
        if status.is_client_error() {
            return Ok(DispatchOutcome::Rejected(format!(
                "workflow_dispatch rejected with HTTP {}",
                status.as_u16()
            )));
        }
        Ok(DispatchOutcome::Uncertain(format!(
            "workflow_dispatch returned ambiguous HTTP {}; reconcile read-only",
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
            let repository = item
                .get("repository")
                .and_then(|r| r.get("full_name"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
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
                repository,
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
        let extracted = extract_evidence_json_from_zip_bytes(
            &body,
            self.config.max_artifact_bytes.min(MAX_EVIDENCE_JSON_BYTES),
        )?;
        Ok(Some(extracted))
    }
}

fn parse_dispatch_success_body(bytes: &[u8], expected_repo: &str) -> DispatchOutcome {
    let Ok(parsed) = serde_json::from_slice::<Value>(bytes) else {
        return DispatchOutcome::Uncertain(
            "workflow_dispatch returned non-JSON success body; reconcile read-only".to_owned(),
        );
    };
    let Some(obj) = parsed.as_object() else {
        return DispatchOutcome::Uncertain(
            "workflow_dispatch returned non-object success body; reconcile read-only".to_owned(),
        );
    };
    let raw_run_id = match obj.get("workflow_run_id") {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => n.as_u64().map(|v| v.to_string()),
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            return DispatchOutcome::Uncertain(
                "workflow_dispatch returned invalid workflow_run_id; reconcile read-only"
                    .to_owned(),
            );
        }
    };
    let workflow_run_id = match raw_run_id {
        None => None,
        Some(raw) => match validate_decimal_run_id(&raw) {
            Ok(valid) => Some(valid),
            Err(_) => {
                return DispatchOutcome::Uncertain(
                    "workflow_dispatch returned non-decimal workflow_run_id; reconcile read-only"
                        .to_owned(),
                );
            }
        },
    };
    let expected_prefix = format!("https://github.com/{expected_repo}/actions/runs/");
    let run_url = obj
        .get("html_url")
        .or_else(|| obj.get("run_url"))
        .and_then(Value::as_str)
        .filter(|u| {
            workflow_run_id
                .as_deref()
                .is_some_and(|id| *u == format!("{expected_prefix}{id}"))
        })
        .map(ToOwned::to_owned);
    DispatchOutcome::Accepted {
        workflow_run_id,
        run_url,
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

/// Strictly extracts `staging-image-build-v1.json` from a bounded GitHub Actions
/// artifact ZIP archive supporting STORED (method 0) and DEFLATE (method 8).
///
/// Enforces:
/// - valid single-disk ZIP with EOCD + Central Directory + Local File Header
/// - exactly ONE entry in the Central Directory (rejects empty or multi-entry archives)
/// - exact filename `staging-image-build-v1.json` (no directories, symlinks, or path traversal)
/// - unencrypted regular file with declared & actual uncompressed size `<= max_bytes`
/// - verified CRC-32 checksum and valid UTF-8.
///
/// Raw non-ZIP JSON is rejected in production.
pub fn extract_evidence_json_from_zip_bytes(
    bytes: &[u8],
    max_bytes: usize,
) -> AdapterResult<String> {
    let cap = max_bytes.min(MAX_EVIDENCE_JSON_BYTES);
    if !bytes.starts_with(b"PK\x03\x04") || bytes.len() < 22 {
        return Err(AdapterError::Malformed {
            message: "evidence artifact is not a valid ZIP archive".to_owned(),
        });
    }

    // Locate End of Central Directory (EOCD: PK\x05\x06) within the last 65557 bytes.
    let min_eocd_pos = bytes.len().saturating_sub(22 + 65535);
    let mut eocd_pos = None;
    for pos in (min_eocd_pos..=bytes.len() - 22).rev() {
        if &bytes[pos..pos + 4] == b"PK\x05\x06" {
            let comment_len = u16::from_le_bytes([bytes[pos + 20], bytes[pos + 21]]) as usize;
            if pos + 22 + comment_len == bytes.len() {
                eocd_pos = Some(pos);
                break;
            }
        }
    }
    let eocd = eocd_pos.ok_or_else(|| AdapterError::Malformed {
        message: "ZIP archive missing valid End of Central Directory".to_owned(),
    })?;

    let disk_num = u16::from_le_bytes([bytes[eocd + 4], bytes[eocd + 5]]);
    let cd_disk = u16::from_le_bytes([bytes[eocd + 6], bytes[eocd + 7]]);
    let entries_on_disk = u16::from_le_bytes([bytes[eocd + 8], bytes[eocd + 9]]);
    let total_entries = u16::from_le_bytes([bytes[eocd + 10], bytes[eocd + 11]]);
    let cd_size = u32::from_le_bytes([
        bytes[eocd + 12],
        bytes[eocd + 13],
        bytes[eocd + 14],
        bytes[eocd + 15],
    ]) as usize;
    let cd_offset = u32::from_le_bytes([
        bytes[eocd + 16],
        bytes[eocd + 17],
        bytes[eocd + 18],
        bytes[eocd + 19],
    ]) as usize;

    if disk_num != 0 || cd_disk != 0 {
        return Err(AdapterError::Malformed {
            message: "multi-disk ZIP archives are not supported".to_owned(),
        });
    }
    if entries_on_disk != 1 || total_entries != 1 {
        return Err(AdapterError::Malformed {
            message: format!(
                "evidence artifact ZIP must contain exactly 1 entry (found {total_entries})"
            ),
        });
    }
    let cd_end = cd_offset
        .checked_add(cd_size)
        .filter(|&end| end <= eocd)
        .ok_or_else(|| AdapterError::Malformed {
            message: "ZIP Central Directory bounds are invalid".to_owned(),
        })?;
    if cd_size < 46 || &bytes[cd_offset..cd_offset + 4] != b"PK\x01\x02" {
        return Err(AdapterError::Malformed {
            message: "invalid ZIP Central Directory header".to_owned(),
        });
    }

    let cd = &bytes[cd_offset..cd_end];
    let version_made_by = u16::from_le_bytes([cd[4], cd[5]]);
    let cd_flags = u16::from_le_bytes([cd[8], cd[9]]);
    let cd_method = u16::from_le_bytes([cd[10], cd[11]]);
    let cd_crc = u32::from_le_bytes([cd[16], cd[17], cd[18], cd[19]]);
    let cd_comp_size = u32::from_le_bytes([cd[20], cd[21], cd[22], cd[23]]) as usize;
    let cd_uncomp_size = u32::from_le_bytes([cd[24], cd[25], cd[26], cd[27]]) as usize;
    let cd_name_len = u16::from_le_bytes([cd[28], cd[29]]) as usize;
    let cd_extra_len = u16::from_le_bytes([cd[30], cd[31]]) as usize;
    let cd_comment_len = u16::from_le_bytes([cd[32], cd[33]]) as usize;
    let ext_attrs = u32::from_le_bytes([cd[38], cd[39], cd[40], cd[41]]);
    let lfh_offset = u32::from_le_bytes([cd[42], cd[43], cd[44], cd[45]]) as usize;

    let cd_entry_total = 46usize
        .checked_add(cd_name_len)
        .and_then(|v| v.checked_add(cd_extra_len))
        .and_then(|v| v.checked_add(cd_comment_len))
        .ok_or_else(|| AdapterError::Malformed {
            message: "ZIP Central Directory entry length overflow".to_owned(),
        })?;
    if cd_entry_total != cd.len() {
        return Err(AdapterError::Malformed {
            message: "ZIP Central Directory contains trailing or extra entry bytes".to_owned(),
        });
    }
    if cd_flags & 0x0001 != 0 {
        return Err(AdapterError::Malformed {
            message: "encrypted ZIP entries are rejected".to_owned(),
        });
    }
    if !matches!(cd_method, 0 | 8) {
        return Err(AdapterError::Malformed {
            message: format!("unsupported ZIP compression method {cd_method}"),
        });
    }
    if cd_uncomp_size > cap {
        return Err(AdapterError::Malformed {
            message: format!("evidence entry size {cd_uncomp_size} exceeds limit {cap}"),
        });
    }
    if cd_method == 0 && cd_comp_size != cd_uncomp_size {
        return Err(AdapterError::Malformed {
            message: "stored ZIP entry compressed and uncompressed sizes differ".to_owned(),
        });
    }

    // Check Unix/DOS file mode to reject directories, symlinks, FIFOs, devices.
    let host_os = version_made_by >> 8;
    if host_os == 3 {
        let unix_mode = (ext_attrs >> 16) as u16;
        let file_type = unix_mode & 0o170000;
        if file_type != 0 && file_type != 0o100000 {
            return Err(AdapterError::Malformed {
                message: "evidence artifact ZIP entry must be a regular file".to_owned(),
            });
        }
    }
    if ext_attrs & 0x10 != 0 {
        return Err(AdapterError::Malformed {
            message: "evidence artifact ZIP entry must not be a directory".to_owned(),
        });
    }

    let cd_name =
        std::str::from_utf8(&cd[46..46 + cd_name_len]).map_err(|_| AdapterError::Malformed {
            message: "non-UTF8 ZIP Central Directory filename".to_owned(),
        })?;
    if cd_name != EVIDENCE_FILENAME {
        return Err(AdapterError::Malformed {
            message: format!(
                "unexpected evidence filename '{cd_name}'; expected '{EVIDENCE_FILENAME}'"
            ),
        });
    }

    // Validate matching Local File Header (LFH: PK\x03\x04).
    if lfh_offset != 0
        || lfh_offset + 30 > cd_offset
        || &bytes[lfh_offset..lfh_offset + 4] != b"PK\x03\x04"
    {
        return Err(AdapterError::Malformed {
            message: "invalid ZIP Local File Header offset".to_owned(),
        });
    }
    let lfh_flags = u16::from_le_bytes([bytes[lfh_offset + 6], bytes[lfh_offset + 7]]);
    let lfh_method = u16::from_le_bytes([bytes[lfh_offset + 8], bytes[lfh_offset + 9]]);
    let lfh_name_len =
        u16::from_le_bytes([bytes[lfh_offset + 26], bytes[lfh_offset + 27]]) as usize;
    let lfh_extra_len =
        u16::from_le_bytes([bytes[lfh_offset + 28], bytes[lfh_offset + 29]]) as usize;
    if lfh_method != cd_method || lfh_flags & 0x0001 != 0 {
        return Err(AdapterError::Malformed {
            message: "ZIP Local File Header disagrees with Central Directory".to_owned(),
        });
    }
    let lfh_name_start = lfh_offset + 30;
    let lfh_name_end = lfh_name_start + lfh_name_len;
    let data_start = lfh_name_end + lfh_extra_len;
    let data_end = data_start
        .checked_add(cd_comp_size)
        .filter(|&end| end <= cd_offset)
        .ok_or_else(|| AdapterError::Malformed {
            message: "ZIP compressed payload extends past Central Directory".to_owned(),
        })?;
    let lfh_name = std::str::from_utf8(&bytes[lfh_name_start..lfh_name_end]).map_err(|_| {
        AdapterError::Malformed {
            message: "non-UTF8 ZIP Local File Header filename".to_owned(),
        }
    })?;
    if lfh_name != EVIDENCE_FILENAME {
        return Err(AdapterError::Malformed {
            message: "ZIP Local File Header filename disagrees with Central Directory".to_owned(),
        });
    }

    let compressed = &bytes[data_start..data_end];
    let decompressed: Vec<u8> = if cd_method == 0 {
        compressed.to_vec()
    } else {
        let mut decoder = DeflateDecoder::new(compressed).take((cap + 1) as u64);
        let mut out = Vec::with_capacity(cd_uncomp_size.min(cap));
        decoder
            .read_to_end(&mut out)
            .map_err(|_| AdapterError::Malformed {
                message: "DEFLATE decompression of evidence artifact failed".to_owned(),
            })?;
        if out.len() > cap {
            return Err(AdapterError::Malformed {
                message: format!("decompressed evidence exceeds limit of {cap} bytes"),
            });
        }
        out
    };

    if decompressed.len() != cd_uncomp_size {
        return Err(AdapterError::Malformed {
            message: "decompressed evidence size does not match ZIP Central Directory".to_owned(),
        });
    }
    let mut crc = Crc::new();
    crc.update(&decompressed);
    if crc.sum() != cd_crc {
        return Err(AdapterError::Malformed {
            message: "evidence artifact ZIP CRC-32 checksum mismatch".to_owned(),
        });
    }

    String::from_utf8(decompressed).map_err(|_| AdapterError::Malformed {
        message: "evidence JSON is not valid UTF-8".to_owned(),
    })
}

/// Builds a valid single-entry ZIP archive (STORED or DEFLATE) with EOCD,
/// Central Directory, and real CRC-32 for offline tests.
pub fn build_zip_fixture(filename: &str, content: &[u8], deflate: bool) -> Vec<u8> {
    build_zip_fixture_with_entries(&[(filename, content, deflate, 0o100644)])
}

/// Builds a multi-entry or custom-mode ZIP archive for offline negative tests.
pub fn build_zip_fixture_with_entries(entries: &[(&str, &[u8], bool, u16)]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut cd_entries: Vec<Vec<u8>> = Vec::new();

    for &(filename, content, deflate, unix_mode) in entries {
        let mut crc = Crc::new();
        crc.update(content);
        let crc_val = crc.sum();
        let (method, payload): (u16, Vec<u8>) = if deflate {
            let mut enc =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
            use std::io::Write as _;
            enc.write_all(content).unwrap();
            (8, enc.finish().unwrap())
        } else {
            (0, content.to_vec())
        };
        let lfh_offset = out.len() as u32;
        let name_bytes = filename.as_bytes();
        let comp_len = payload.len() as u32;
        let uncomp_len = content.len() as u32;

        // Local File Header
        out.extend_from_slice(b"PK\x03\x04");
        out.extend_from_slice(&20u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&method.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&crc_val.to_le_bytes());
        out.extend_from_slice(&comp_len.to_le_bytes());
        out.extend_from_slice(&uncomp_len.to_le_bytes());
        out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(name_bytes);
        out.extend_from_slice(&payload);

        // Central Directory Header
        let mut cd = Vec::new();
        cd.extend_from_slice(b"PK\x01\x02");
        cd.extend_from_slice(&((3u16 << 8) | 20u16).to_le_bytes()); // Unix
        cd.extend_from_slice(&20u16.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&method.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&crc_val.to_le_bytes());
        cd.extend_from_slice(&comp_len.to_le_bytes());
        cd.extend_from_slice(&uncomp_len.to_le_bytes());
        cd.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        cd.extend_from_slice(&0u16.to_le_bytes());
        let ext_attrs = (u32::from(unix_mode)) << 16;
        cd.extend_from_slice(&ext_attrs.to_le_bytes());
        cd.extend_from_slice(&lfh_offset.to_le_bytes());
        cd.extend_from_slice(name_bytes);
        cd_entries.push(cd);
    }

    let cd_offset = out.len() as u32;
    let mut cd_size = 0u32;
    for cd in &cd_entries {
        cd_size += cd.len() as u32;
        out.extend_from_slice(cd);
    }
    let count = cd_entries.len() as u16;
    // EOCD
    out.extend_from_slice(b"PK\x05\x06");
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&cd_size.to_le_bytes());
    out.extend_from_slice(&cd_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Path, State};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use std::sync::{Arc, Mutex};

    const SAMPLE_UUID: &str = "11111111-2222-4333-8444-abcdefabcdef";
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

    #[test]
    fn zip_extractor_handles_stored_and_deflate_and_rejects_malformed_or_extra_entries() {
        let json = br#"{"schema_version":1,"ok":true}"#;

        let stored = build_zip_fixture(EVIDENCE_FILENAME, json, false);
        assert_eq!(
            extract_evidence_json_from_zip_bytes(&stored, MAX_EVIDENCE_JSON_BYTES).unwrap(),
            std::str::from_utf8(json).unwrap()
        );

        let deflated = build_zip_fixture(EVIDENCE_FILENAME, json, true);
        assert_eq!(
            extract_evidence_json_from_zip_bytes(&deflated, MAX_EVIDENCE_JSON_BYTES).unwrap(),
            std::str::from_utf8(json).unwrap()
        );

        // Raw JSON is rejected in production ZIP extractor.
        assert!(extract_evidence_json_from_zip_bytes(json, MAX_EVIDENCE_JSON_BYTES).is_err());

        // Extra entry rejected.
        let multi = build_zip_fixture_with_entries(&[
            (EVIDENCE_FILENAME, json, true, 0o100644),
            ("extra.txt", b"nope", false, 0o100644),
        ]);
        assert!(extract_evidence_json_from_zip_bytes(&multi, MAX_EVIDENCE_JSON_BYTES).is_err());

        // Wrong filename / path traversal rejected.
        let bad_name = build_zip_fixture("../staging-image-build-v1.json", json, true);
        assert!(extract_evidence_json_from_zip_bytes(&bad_name, MAX_EVIDENCE_JSON_BYTES).is_err());

        // Symlink entry rejected.
        let symlink = build_zip_fixture_with_entries(&[(EVIDENCE_FILENAME, json, false, 0o120777)]);
        assert!(extract_evidence_json_from_zip_bytes(&symlink, MAX_EVIDENCE_JSON_BYTES).is_err());

        // Oversized decompressed payload rejected.
        let big = vec![b'a'; 2048];
        let big_zip = build_zip_fixture(EVIDENCE_FILENAME, &big, true);
        assert!(extract_evidence_json_from_zip_bytes(&big_zip, 1024).is_err());

        // Corrupted CRC rejected.
        let mut bad_crc = deflated.clone();
        let len = bad_crc.len();
        bad_crc[len - 40] ^= 0xff;
        assert!(extract_evidence_json_from_zip_bytes(&bad_crc, MAX_EVIDENCE_JSON_BYTES).is_err());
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
    async fn http_adapter_scopes_token_binds_run_id_and_reads_deflate_zip() {
        let recorded_token_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_dispatch_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let tb = recorded_token_bodies.clone();
        let db = recorded_dispatch_bodies.clone();

        let evidence_json = format!(
            r#"{{"schema_version":1,"request_id":"{SAMPLE_UUID}","kind":"buzz_agent","repository":"voltagecloud/ghost-kitchen","workflow":".github/workflows/images.yml","ref":"refs/heads/main","sha":"{SAMPLE_SHA}","run_id":"42","run_attempt":1,"tag":"staging-1","digest":"sha256:{}","ecr_digest":"sha256:{}","scan":{{"status":"complete","severity_counts":{{"critical":0,"high":0,"medium":0,"low":0,"informational":0,"undefined":0}},"requires_follow_up":false}}}}"#,
            "a".repeat(64),
            "a".repeat(64)
        );
        let zip_bytes = build_zip_fixture(EVIDENCE_FILENAME, evidence_json.as_bytes(), true);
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
                        (
                            StatusCode::OK,
                            Json(json!({
                                "workflow_run_id": 42,
                                "html_url": "https://github.com/voltagecloud/ghost-kitchen/actions/runs/42"
                            })),
                        )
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
        assert_eq!(
            outcome,
            DispatchOutcome::Accepted {
                workflow_run_id: Some("42".to_owned()),
                run_url: Some(
                    "https://github.com/voltagecloud/ghost-kitchen/actions/runs/42".to_owned()
                ),
            }
        );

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
    }
}
