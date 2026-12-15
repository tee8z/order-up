//! Headless, credential-free verification through a dedicated SandboxClaim.
use super::{
    parse_control_record, RemoteCiVerifier, VerificationOutcome, Verifier, VerifierLimits,
    VerifierRequest, MAX_CONTROL_RECORD_BYTES,
};
use crate::cluster::{validate_k8s_dns_label, RemoteExecutionBackend};
use crate::{AdapterError, AdapterResult};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fs::OpenOptions;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Controller-generated identity and the allowlisted inputs sent to a worker.
/// Contains no controller paths, credentials or candidate-supplied commands.
#[derive(Debug, Serialize, Deserialize)]
pub struct SandboxTask {
    pub task_id: String,
    /// Explicit Git sources resolve from the worker's read-only registry.
    /// Never send the controller's remote or a local checkout path in a claim.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_url: Option<String>,
    pub request: VerifierRequest,
}

impl SandboxTask {
    pub fn new(request: &VerifierRequest) -> AdapterResult<Self> {
        if !matches!(
            request.phase.as_str(),
            "quick" | "verification" | "scheduled" | "pre-release" | "regression-proof"
        ) || request.part.is_some()
            || request.payload.contains_key("policy_revision")
            || request.payload.contains_key("reviewed_pr")
        {
            return Err(AdapterError::refused(None, "Sandbox verification requires base policy. Verification policy changes require manual review"));
        }
        let text = |key: &str| {
            request
                .payload
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
        };
        let repository = text("repository");
        if repository.split('/').count() != 2
            || repository.split('/').any(|s| {
                matches!(s, "" | "." | "..")
                    || !s
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
            })
        {
            return Err(AdapterError::refused(
                None,
                "expected owner/repository for sandbox verification",
            ));
        }
        for (value, len) in [
            (request.head.as_str(), 40),
            (text("base"), 40),
            (text("stage_hash"), 64),
            (text("profile_hash"), 64),
        ] {
            if value.len() != len || !value.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err(AdapterError::refused(
                    None,
                    "invalid sandbox verification revision or policy digest",
                ));
            }
        }
        let repository_url = match request.payload.get("enrolled_git_source") {
            None => Some(format!("https://github.com/{repository}.git")),
            Some(Value::Bool(true)) => None,
            _ => {
                return Err(AdapterError::refused(
                    None,
                    "invalid sandbox source selection",
                ))
            }
        };
        let mut input = request.clone();
        input.payload.retain(|key, _| {
            matches!(
                key.as_str(),
                "repository"
                    | "enrolled_git_source"
                    | "base"
                    | "profile_hash"
                    | "stage_hash"
                    | "manifest"
                    | "stage"
                    | "tier"
                    | "run_id"
                    | "task_kind"
                    | "regression_test"
                    | "regression_workspace"
            )
        });
        Ok(Self {
            task_id: format!("verify-{}", Uuid::new_v4().simple()),
            repository_url,
            request: input,
        })
    }

    /// Bind the existing control record to this claim and its exact base policy.
    pub fn receipt(&self, control: Value) -> Value {
        json!({
            "task_id":self.task_id, "base": self.request.payload["base"],
            "stage_hash": self.request.payload["stage_hash"],
            "profile_hash": self.request.payload["profile_hash"], "control":control
        })
    }

    fn validate(
        &self,
        result: SandboxResult,
        log_path: &Path,
    ) -> AdapterResult<VerificationOutcome> {
        if result.message.len() > MAX_CONTROL_RECORD_BYTES {
            return Err(AdapterError::malformed("oversized sandbox result"));
        }
        let receipt: Value = serde_json::from_str(&result.message)
            .map_err(|_| AdapterError::malformed("missing or malformed sandbox result"))?;
        let control = &receipt["control"];
        if receipt != self.receipt(control.clone()) {
            return Err(AdapterError::malformed(
                "sandbox result belongs to another claim or policy",
            ));
        }
        if let Some(parent) = log_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut log = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(log_path)?;
        let pos = log.metadata()?.len();
        let mut evidence = parse_control_record(
            control.to_string().as_bytes(),
            &mut log,
            pos,
            pos,
            &self.request,
            result.exit_code,
        )?;
        if evidence.passed {
            Ok(VerificationOutcome::Passed(Some(evidence)))
        } else {
            evidence.tail = format!(
                "Sandbox verification failed at {}",
                evidence.failed_stage.as_deref().unwrap_or("unknown stage")
            );
            Ok(VerificationOutcome::StageFailed(evidence))
        }
    }
}

/// Kubernetes supplies the process exit code independently of the result bytes.
pub struct SandboxResult {
    pub exit_code: i32,
    pub message: String,
}

pub struct RemoteSandboxVerifier {
    backend: Arc<dyn RemoteExecutionBackend>,
    template: String,
}

impl RemoteSandboxVerifier {
    pub fn new(backend: Arc<dyn RemoteExecutionBackend>, template: &str) -> AdapterResult<Self> {
        validate_k8s_dns_label(template, "remote_verifier_template")?;
        Ok(Self {
            backend,
            template: template.to_owned(),
        })
    }
}

#[async_trait]
impl Verifier for RemoteSandboxVerifier {
    async fn probe(&self, _: &str) -> AdapterResult<Option<Value>> {
        Ok(Some(json!({"protocol":2, "stages":true})))
    }

    async fn run(
        &self,
        request: &VerifierRequest,
        log_path: &Path,
        limits: VerifierLimits,
        cancel: CancellationToken,
    ) -> AdapterResult<VerificationOutcome> {
        let task = SandboxTask::new(request)?;
        let name = format!("worker-{}", task.task_id);
        let deadline = OffsetDateTime::now_utc() + limits.timeout;
        let work = async {
            let handle = self
                .backend
                .spawn_verifier(&self.template, &task, deadline)
                .await?;
            if handle.task_id != task.task_id || handle.claim_name != name {
                return Err(AdapterError::malformed(
                    "unexpected verifier claim identity",
                ));
            }
            loop {
                if let Some(result) = self.backend.verifier_result(&handle).await? {
                    return task.validate(result, log_path);
                }
                tokio::time::sleep(limits.poll_interval.max(Duration::from_secs(1))).await;
            }
        };
        let outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(AdapterError::Cancelled { operation: "sandbox verification".to_owned() }),
            _ = tokio::time::sleep(limits.timeout) => Err(AdapterError::unavailable("sandbox verification expired")),
            result = work => result,
        };
        // The claim deadline also covers a controller crash or a lost DELETE.
        let _ =
            tokio::time::timeout(Duration::from_secs(5), self.backend.cancel_worker(&name)).await;
        match outcome {
            Ok(outcome) => Ok(outcome),
            Err(err @ AdapterError::Cancelled { .. }) => Err(err),
            Err(err) => {
                let detail = format!("Sandbox verification failed: {err}");
                RemoteCiVerifier::append_log(log_path, &detail);
                Ok(RemoteCiVerifier::evidence_failed(
                    request,
                    "sandbox".to_owned(),
                    detail,
                ))
            }
        }
    }
}
