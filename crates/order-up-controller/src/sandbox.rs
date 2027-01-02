//! The owner database is the only durable handoff for sandbox results, plus
//! DAG wave orchestration, per-stage commit statuses, and in-cluster mirror push.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use async_trait::async_trait;
use order_up_adapters::command::{CommandRunner, CommandSpec};
use order_up_adapters::github::GitHub;
use order_up_adapters::verifier::{
    sign_artifact_get_url, sign_artifact_put_url, SandboxJournal, VerificationEvidence,
    VerificationOutcome, Verifier, VerifierLimits, VerifierRequest,
};
use order_up_adapters::{AdapterError, AdapterResult};
use order_up_core::config::TargetProfile;
use order_up_core::land_queue::scrub_secrets;
use order_up_core::sandbox::{
    PendingSandboxClaimItem, PendingSandboxCursor, SandboxAttempt, SandboxCompletion, SandboxUpdate,
};
use order_up_db::OrderUpWriteDb;
use serde_json::json;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::config::ControllerConfig;
use crate::stages::{
    stage_consumes_artifact, stage_depends_on, stage_parallel_sandbox, stage_produces_artifact,
    stage_sandbox_template, StageEntry, StagePlan,
};

pub const DEFAULT_ARTIFACT_URL_TTL_SECS: i64 = 3600;

pub struct OwnerJournal(pub Arc<OrderUpWriteDb>);

#[async_trait]
impl SandboxJournal for OwnerJournal {
    async fn record(&self, attempt: &SandboxAttempt, update: SandboxUpdate) -> AdapterResult<()> {
        crate::retry_idempotent_write(|| {
            self.0
                .record_sandbox_update(attempt.clone(), update.clone())
        })
        .await
        .map_err(|err| AdapterError::unavailable(format!("sandbox receipt commit: {err}")))
    }

    async fn pending(
        &self,
        after: PendingSandboxCursor,
    ) -> AdapterResult<Vec<PendingSandboxClaimItem>> {
        self.0
            .read_handle()
            .pending_sandbox_claims(after)
            .await
            .map_err(|err| AdapterError::unavailable(format!("pending sandbox receipts: {err}")))
    }

    async fn dispatches(
        &self,
        prefix: &str,
    ) -> AdapterResult<Vec<(SandboxAttempt, Option<SandboxCompletion>)>> {
        self.0
            .read_handle()
            .sandbox_dispatches(prefix)
            .await
            .map_err(|err| AdapterError::unavailable(format!("sandbox dispatch receipts: {err}")))
    }
}

/// Resolve `mirror_push_url` for `repository` (`owner/repo`).
///
/// Supports:
/// - template placeholder `{repository}`
/// - direct repository URLs ending in `.git`, `file:///`, or an existing local directory
/// - base mirror server URLs (e.g. `https://git-mirror.order-up-ci.svc:8443`), appending `/{repository}.git`
pub fn resolve_mirror_push_url(mirror_push_url: &str, repository: &str) -> String {
    if mirror_push_url.contains("{repository}") {
        return mirror_push_url.replace("{repository}", repository);
    }
    if mirror_push_url.ends_with(".git")
        || mirror_push_url.starts_with("file:///")
        || Path::new(mirror_push_url).is_dir()
    {
        return mirror_push_url.to_owned();
    }
    format!("{}/{repository}.git", mirror_push_url.trim_end_matches('/'))
}

fn is_full_hex_sha(sha: &str) -> bool {
    sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Push a locally created (rebased/batched/speculative) commit `head` to the configured
/// in-cluster `mirror_push_url` at `refs/order-up/verify/<head>` so verifier pods can fetch
/// it from the mirror without pushing anything to GitHub.
///
/// Returns `Ok(true)` when a push was performed, `Ok(false)` when `mirror_push_url` is unset.
pub async fn push_verify_ref_to_mirror(
    runner: &dyn CommandRunner,
    config: &ControllerConfig,
    profile: &TargetProfile,
    repo_dir: &Path,
    head: &str,
) -> Result<bool> {
    Box::pin(push_verify_ref_to_mirror_inner(
        runner, config, profile, repo_dir, head,
    ))
    .await
}

async fn push_verify_ref_to_mirror_inner(
    runner: &dyn CommandRunner,
    config: &ControllerConfig,
    profile: &TargetProfile,
    repo_dir: &Path,
    head: &str,
) -> Result<bool> {
    let Some(ref raw_url) = config.mirror_push_url else {
        return Ok(false);
    };
    ensure!(
        is_full_hex_sha(head),
        "Refusing to push non-SHA head `{head}` to mirror_push_url"
    );
    let target_url = resolve_mirror_push_url(raw_url, &profile.repository);
    let refspec = format!("{head}:refs/order-up/verify/{head}");
    let spec = CommandSpec::new(
        "git",
        vec![
            "-c".into(),
            "core.hooksPath=/dev/null".into(),
            "-c".into(),
            "core.fsmonitor=false".into(),
            "-c".into(),
            "push.followTags=false".into(),
            "-c".into(),
            "protocol.ext.allow=never".into(),
            "push".into(),
            "--no-verify".into(),
            "--".into(),
            target_url.clone(),
            refspec.clone(),
        ],
    )
    .with_cwd(repo_dir.to_owned())
    .with_timeout(Duration::from_secs(120))
    .with_env("GIT_TERMINAL_PROMPT", "0")
    .with_env("GIT_NO_REPLACE_OBJECTS", "1");

    let output = runner.run(spec).await?;
    ensure!(
        output.success(),
        "Failed to push {refspec} to mirror_push_url: {}",
        scrub_secrets(&output.stderr_tail())
    );
    Ok(true)
}

/// Publish a per-stage commit status (`order-up/<stage_id>`) when `status_per_stage = true`.
pub(crate) async fn sandbox_stage_status(
    config: &ControllerConfig,
    github: &dyn GitHub,
    profile: &TargetProfile,
    head: &str,
    stage_id: &str,
    state: &str,
) {
    if !config.status_per_stage
        || profile.uses_git_queue()
        || !config.sandbox_verification()
        || !config.github_write_enabled
    {
        return;
    }
    let context = format!("order-up/{stage_id}");
    let description = match state {
        "success" => format!("Sandbox stage `{stage_id}` passed"),
        "pending" => format!("Running sandbox stage `{stage_id}`"),
        "error" => format!("Sandbox stage `{stage_id}` infrastructure error"),
        _ => format!("Sandbox stage `{stage_id}` failed"),
    };
    if let Err(error) = github
        .set_commit_status(&profile.repository, head, state, &context, &description)
        .await
    {
        tracing::warn!(%error, head, stage_id, "failed to post per-stage sandbox status");
    }
}

/// Returns true when the selected stages should execute through `run_dag_waves()`
/// (per-stage sandbox dispatch with topological waves, per-stage templates, artifacts,
/// or per-stage commit statuses) rather than a single combined verifier claim.
pub(crate) fn should_run_dag_waves(config: &ControllerConfig, stages: &[StageEntry]) -> bool {
    if !config.sandbox_verification() || stages.is_empty() {
        return false;
    }
    config.status_per_stage
        || stages.iter().any(|(_, spec)| {
            stage_parallel_sandbox(spec)
                || !stage_depends_on(spec).is_empty()
                || stage_sandbox_template(spec).is_some()
                || stage_produces_artifact(spec).is_some()
                || stage_consumes_artifact(spec).is_some()
        })
}

/// Result recorded for a single completed stage in [`run_dag_waves`].
#[derive(Debug, Clone)]
pub struct DagStageRecord {
    pub stage_key: String,
    pub elapsed_ms: u64,
    pub evidence: Option<VerificationEvidence>,
    pub artifact_sha256: Option<String>,
}

/// Aggregate outcome of [`run_dag_waves`].
#[derive(Debug, Clone)]
pub enum DagWavesOutcome {
    Passed {
        stages: Vec<DagStageRecord>,
        merged_evidence: VerificationEvidence,
    },
    StageFailed {
        failed_stage: String,
        evidence: VerificationEvidence,
        completed_stages: Vec<DagStageRecord>,
    },
}

/// Inputs for [`run_dag_waves`].
pub struct DagWavesParams<'a> {
    pub verifier: Arc<dyn Verifier>,
    pub config: &'a ControllerConfig,
    pub github: Option<(&'a dyn GitHub, &'a TargetProfile)>,
    pub policy: &'a StagePlan,
    pub stages: &'a [StageEntry],
    pub base_request: &'a VerifierRequest,
    pub log_path: &'a Path,
    pub cancel: CancellationToken,
    pub artifact_ttl_secs: i64,
}

fn load_artifact_hmac_key(config: &ControllerConfig) -> Result<(&str, Vec<u8>)> {
    let base_url = config
        .artifact_proxy_url
        .as_deref()
        .ok_or_else(|| anyhow!("Stage artifact transfer requires controller artifact_proxy_url"))?;
    let key_file = config.artifact_hmac_key_file.as_deref().ok_or_else(|| {
        anyhow!("Stage artifact transfer requires controller artifact_hmac_key_file")
    })?;
    let raw = std::fs::read(key_file).with_context(|| {
        format!(
            "Failed to read artifact_hmac_key_file {}",
            key_file.display()
        )
    })?;
    // Trim a single trailing ASCII newline if stored as a text secret file.
    let trimmed = match raw
        .strip_suffix(b"\r\n")
        .or_else(|| raw.strip_suffix(b"\n"))
    {
        Some(stripped) => stripped.to_vec(),
        None => raw,
    };
    ensure!(
        !trimmed.is_empty(),
        "artifact_hmac_key_file {} is empty",
        key_file.display()
    );
    Ok((base_url, trimmed))
}

fn sanitize_artifact_key_segment(raw: &str) -> String {
    let clean: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '-'
            }
        })
        .take(48)
        .collect();
    if clean.is_empty() {
        "run".to_owned()
    } else {
        clean
    }
}

fn stage_log_path_for(base_log: &Path, stage_key: &str) -> PathBuf {
    let stem = base_log
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("verify");
    let ext = base_log
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("log");
    base_log.with_file_name(format!("{stem}.{stage_key}.{ext}"))
}

async fn run_stage_with_sandbox_backoff(
    verifier: &dyn Verifier,
    request: &VerifierRequest,
    log_path: &Path,
    limits: VerifierLimits,
    cancel: &CancellationToken,
) -> AdapterResult<VerificationOutcome> {
    let mut remaining = limits.timeout;
    loop {
        let result = verifier
            .run(request, log_path, limits, cancel.clone())
            .await;
        let Err(AdapterError::SandboxInfra { retry_after, .. }) = &result else {
            return result;
        };
        let delay = (*retry_after).max(Duration::from_millis(1));
        let Some(budget) = remaining.checked_sub(delay) else {
            if cancel.is_cancelled() {
                return verifier
                    .run(request, log_path, limits, cancel.clone())
                    .await;
            }
            return result;
        };
        remaining = budget;
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return verifier.run(request, log_path, limits, cancel.clone()).await;
            }
            _ = tokio::time::sleep(delay) => {}
        }
    }
}

/// Execute stages in topological waves (`StagePlan::topo_waves`), running `parallel_sandbox`
/// stages concurrently via [`JoinSet`] bounded by `config.max_concurrent_verifiers` (`0` =
/// unlimited, every parallel stage of a wave dispatched at once), forwarding
/// `artifact_sha256` from Stage A receipts into HMAC-signed GET URLs for Stage B consumers,
/// and posting per-stage commit statuses (`order-up/<stage-id>`) when `status_per_stage = true`.
pub async fn run_dag_waves(params: DagWavesParams<'_>) -> Result<DagWavesOutcome> {
    Box::pin(run_dag_waves_inner(params)).await
}

/// Verifier-slot semaphore for one DAG run: `None` (unlimited) when `max_concurrent_verifiers`
/// is `0`, otherwise a semaphore with exactly that many permits.
fn verifier_semaphore(max_concurrent_verifiers: usize) -> Option<Arc<Semaphore>> {
    (max_concurrent_verifiers > 0).then(|| Arc::new(Semaphore::new(max_concurrent_verifiers)))
}

async fn run_dag_waves_inner(params: DagWavesParams<'_>) -> Result<DagWavesOutcome> {
    let default_tmpl = params.config.remote_verifier_template.as_deref();
    for (stage_key, spec) in params.stages {
        if let Some(tmpl) = stage_sandbox_template(spec) {
            ensure!(
                !tmpl.contains("warmer"),
                "Stage `{stage_key}` cannot select trusted warmer template `{tmpl}`"
            );
            if params.config.sandbox_templates.is_empty() && default_tmpl != Some(tmpl) {
                bail!(
                    "Stage `{stage_key}` selects sandbox_template `{tmpl}`, which requires explicit allowlisting in sandbox_templates"
                );
            }
        }
    }
    if !params.config.sandbox_templates.is_empty() {
        params
            .policy
            .validate_sandbox_templates(&params.config.sandbox_templates)?;
    }

    let waves = params.policy.topo_waves(params.stages)?;
    let needs_artifacts = params.stages.iter().any(|(_, spec)| {
        stage_produces_artifact(spec).is_some() || stage_consumes_artifact(spec).is_some()
    });
    let artifact_signing = if needs_artifacts {
        Some(load_artifact_hmac_key(params.config)?)
    } else {
        None
    };

    // `max_concurrent_verifiers = 0` means unlimited: no semaphore, every parallel stage in a
    // wave is dispatched at once and the cluster scheduler/autoscaler absorbs the demand.
    let semaphore = verifier_semaphore(params.config.max_concurrent_verifiers);
    let mut produced_artifacts: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut completed_stages: Vec<DagStageRecord> = Vec::new();
    let mut merged_phase_durations: BTreeMap<String, u64> = BTreeMap::new();
    let mut merged_timings: BTreeMap<String, u64> = BTreeMap::new();
    let mut merged_browser: Option<BTreeMap<String, i64>> = None;
    let mut merged_browser_checkout: Option<String> = None;
    let mut merged_browser_visual: Vec<order_up_core::visual_qa::BrowserVisualArtifactPayload> =
        Vec::new();
    let mut last_artifact_sha256: Option<String> = None;

    let run_id_seg = params
        .base_request
        .payload
        .get("run_id")
        .and_then(|v| v.as_str())
        .map(sanitize_artifact_key_segment)
        .unwrap_or_else(|| "run".to_owned());
    let head_short = &params.base_request.head[..params.base_request.head.len().min(12)];
    let ttl_secs = params.artifact_ttl_secs.max(60);

    for wave in waves {
        if params.cancel.is_cancelled() {
            return Err(AdapterError::Cancelled {
                operation: "dag wave verification".into(),
            }
            .into());
        }

        let (parallel_items, serial_items): (Vec<StageEntry>, Vec<StageEntry>) = wave
            .into_iter()
            .partition(|(_, spec)| stage_parallel_sandbox(spec));

        let build_stage_request = |stage_key: &str,
                                   stage_spec: &serde_json::Value,
                                   produced: &BTreeMap<String, (String, String)>|
         -> Result<(VerifierRequest, Option<(String, String)>)> {
            let mut req = params.base_request.clone();
            req.expected_stages = vec![stage_key.to_owned()];
            req.payload.insert("stage".into(), json!(stage_key));
            if let Some(tmpl) = stage_sandbox_template(stage_spec) {
                req.payload.insert("sandbox_template".into(), json!(tmpl));
            }
            let expires_at = time::OffsetDateTime::now_utc().unix_timestamp() + ttl_secs;
            if let Some(art_name) = stage_consumes_artifact(stage_spec) {
                let (art_key, sha256) = produced.get(art_name).ok_or_else(|| {
                    anyhow!(
                        "Stage `{stage_key}` requires artifact `{art_name}`, which was not produced by an earlier wave"
                    )
                })?;
                let (base_url, hmac_key) = artifact_signing
                    .as_ref()
                    .expect("artifact signing validated");
                let get_url =
                    sign_artifact_get_url(base_url, hmac_key, art_key, sha256, expires_at)?;
                req.payload
                    .insert("artifact_get_url".into(), json!(get_url));
                req.payload
                    .insert("artifact_get_sha256".into(), json!(sha256));
            }
            let produced_meta = if let Some(art_name) = stage_produces_artifact(stage_spec) {
                let (base_url, hmac_key) = artifact_signing
                    .as_ref()
                    .expect("artifact signing validated");
                let art_key = format!("{run_id_seg}/{head_short}/{stage_key}/{art_name}.tar.zst");
                let put_url = sign_artifact_put_url(base_url, hmac_key, &art_key, expires_at)?;
                req.payload
                    .insert("artifact_put_url".into(), json!(put_url));
                Some((art_name.to_owned(), art_key))
            } else {
                None
            };
            Ok((req, produced_meta))
        };

        // 1. Run parallel_sandbox stages concurrently via JoinSet bounded by max_concurrent_verifiers.
        if !parallel_items.is_empty() {
            type DagStageTaskOutput = (
                String,
                Option<(String, String)>,
                u64,
                AdapterResult<VerificationOutcome>,
            );
            let wave_cancel = params.cancel.child_token();
            let mut join_set: JoinSet<DagStageTaskOutput> = JoinSet::new();

            for (stage_key, stage_spec) in parallel_items {
                let (stage_req, produced_meta) =
                    build_stage_request(&stage_key, &stage_spec, &produced_artifacts)?;
                if let Some((github, profile)) = params.github {
                    sandbox_stage_status(
                        params.config,
                        github,
                        profile,
                        &params.base_request.head,
                        &stage_key,
                        "pending",
                    )
                    .await;
                }
                let stage_limits = params
                    .config
                    .verifier_limits(&[(stage_key.clone(), stage_spec.clone())]);
                let stage_log = stage_log_path_for(params.log_path, &stage_key);
                let verifier = Arc::clone(&params.verifier);
                let permit_sem = semaphore.clone();
                let task_cancel = wave_cancel.clone();

                join_set.spawn(async move {
                    let permit = match permit_sem {
                        None => None,
                        Some(sem) => tokio::select! {
                            biased;
                            _ = task_cancel.cancelled() => {
                                return (
                                    stage_key,
                                    produced_meta,
                                    0,
                                    Err(AdapterError::Cancelled {
                                        operation: "dag stage cancelled while waiting for verifier slot".into(),
                                    }),
                                );
                            }
                            res = sem.acquire_owned() => match res {
                                Ok(p) => Some(p),
                                Err(_) => {
                                    return (
                                        stage_key,
                                        produced_meta,
                                        0,
                                        Err(AdapterError::unavailable("verifier semaphore closed")),
                                    );
                                }
                            }
                        },
                    };
                    let started = Instant::now();
                    let outcome = run_stage_with_sandbox_backoff(
                        verifier.as_ref(),
                        &stage_req,
                        &stage_log,
                        stage_limits,
                        &task_cancel,
                    )
                    .await;
                    drop(permit);
                    let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                    (stage_key, produced_meta, elapsed_ms, outcome)
                });
            }

            while let Some(joined) = join_set.join_next().await {
                let (stage_key, produced_meta, elapsed_ms, outcome) = match joined {
                    Ok(res) => res,
                    Err(join_err) => {
                        wave_cancel.cancel();
                        while join_set.join_next().await.is_some() {}
                        bail!("DAG stage worker task panicked: {join_err}");
                    }
                };
                match outcome {
                    Ok(VerificationOutcome::Passed(ev)) => {
                        if let Some((github, profile)) = params.github {
                            sandbox_stage_status(
                                params.config,
                                github,
                                profile,
                                &params.base_request.head,
                                &stage_key,
                                "success",
                            )
                            .await;
                        }
                        let art_sha = ev.as_ref().and_then(|e| e.artifact_sha256.clone());
                        if let Some((art_name, art_key)) = produced_meta {
                            let Some(sha) = art_sha.clone() else {
                                wave_cancel.cancel();
                                while join_set.join_next().await.is_some() {}
                                bail!(
                                    "Stage `{stage_key}` declared produces_artifact `{art_name}` but returned no artifact_sha256 in its receipt"
                                );
                            };
                            last_artifact_sha256 = Some(sha.clone());
                            produced_artifacts.insert(art_name, (art_key, sha));
                        }
                        merged_phase_durations.insert(stage_key.clone(), elapsed_ms);
                        if let Some(ref e) = ev {
                            for (k, v) in &e.phase_durations_ms {
                                merged_phase_durations.insert(format!("{stage_key}:{k}"), *v);
                            }
                            for (k, v) in &e.timings_ms {
                                *merged_timings.entry(k.clone()).or_insert(0) += *v;
                            }
                            if e.browser.is_some() {
                                merged_browser = e.browser.clone();
                            }
                            if e.browser_checkout.is_some() {
                                merged_browser_checkout = e.browser_checkout.clone();
                            }
                            if !e.browser_visual.is_empty() {
                                merged_browser_visual.extend(e.browser_visual.clone());
                            }
                        }
                        completed_stages.push(DagStageRecord {
                            stage_key,
                            elapsed_ms,
                            evidence: ev,
                            artifact_sha256: art_sha,
                        });
                    }
                    Ok(VerificationOutcome::StageFailed(ev)) => {
                        if let Some((github, profile)) = params.github {
                            sandbox_stage_status(
                                params.config,
                                github,
                                profile,
                                &params.base_request.head,
                                &stage_key,
                                "failure",
                            )
                            .await;
                        }
                        wave_cancel.cancel();
                        while join_set.join_next().await.is_some() {}
                        let failed_stage = ev.failed_stage.clone().unwrap_or(stage_key);
                        return Ok(DagWavesOutcome::StageFailed {
                            failed_stage,
                            evidence: ev,
                            completed_stages,
                        });
                    }
                    Err(err) => {
                        if !matches!(err, AdapterError::Cancelled { .. }) {
                            if let Some((github, profile)) = params.github {
                                sandbox_stage_status(
                                    params.config,
                                    github,
                                    profile,
                                    &params.base_request.head,
                                    &stage_key,
                                    "error",
                                )
                                .await;
                            }
                        }
                        wave_cancel.cancel();
                        while join_set.join_next().await.is_some() {}
                        return Err(err.into());
                    }
                }
            }
        }

        // 2. Run any non-parallel (`parallel_sandbox = false`) stages in this wave sequentially.
        for (stage_key, stage_spec) in serial_items {
            if params.cancel.is_cancelled() {
                return Err(AdapterError::Cancelled {
                    operation: "dag wave verification".into(),
                }
                .into());
            }
            let (stage_req, produced_meta) =
                build_stage_request(&stage_key, &stage_spec, &produced_artifacts)?;
            if let Some((github, profile)) = params.github {
                sandbox_stage_status(
                    params.config,
                    github,
                    profile,
                    &params.base_request.head,
                    &stage_key,
                    "pending",
                )
                .await;
            }
            let stage_limits = params
                .config
                .verifier_limits(&[(stage_key.clone(), stage_spec.clone())]);
            let stage_log = stage_log_path_for(params.log_path, &stage_key);
            let _permit = match semaphore.clone() {
                Some(sem) => Some(
                    sem.acquire_owned()
                        .await
                        .map_err(|_| anyhow!("verifier semaphore closed"))?,
                ),
                None => None,
            };
            let started = Instant::now();
            let outcome = run_stage_with_sandbox_backoff(
                params.verifier.as_ref(),
                &stage_req,
                &stage_log,
                stage_limits,
                &params.cancel,
            )
            .await;
            let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            match outcome {
                Ok(VerificationOutcome::Passed(ev)) => {
                    if let Some((github, profile)) = params.github {
                        sandbox_stage_status(
                            params.config,
                            github,
                            profile,
                            &params.base_request.head,
                            &stage_key,
                            "success",
                        )
                        .await;
                    }
                    let art_sha = ev.as_ref().and_then(|e| e.artifact_sha256.clone());
                    if let Some((art_name, art_key)) = produced_meta {
                        let Some(sha) = art_sha.clone() else {
                            bail!(
                                "Stage `{stage_key}` declared produces_artifact `{art_name}` but returned no artifact_sha256 in its receipt"
                            );
                        };
                        last_artifact_sha256 = Some(sha.clone());
                        produced_artifacts.insert(art_name, (art_key, sha));
                    }
                    merged_phase_durations.insert(stage_key.clone(), elapsed_ms);
                    if let Some(ref e) = ev {
                        for (k, v) in &e.phase_durations_ms {
                            merged_phase_durations.insert(format!("{stage_key}:{k}"), *v);
                        }
                        for (k, v) in &e.timings_ms {
                            *merged_timings.entry(k.clone()).or_insert(0) += *v;
                        }
                        if e.browser.is_some() {
                            merged_browser = e.browser.clone();
                        }
                        if e.browser_checkout.is_some() {
                            merged_browser_checkout = e.browser_checkout.clone();
                        }
                        if !e.browser_visual.is_empty() {
                            merged_browser_visual.extend(e.browser_visual.clone());
                        }
                    }
                    completed_stages.push(DagStageRecord {
                        stage_key,
                        elapsed_ms,
                        evidence: ev,
                        artifact_sha256: art_sha,
                    });
                }
                Ok(VerificationOutcome::StageFailed(ev)) => {
                    if let Some((github, profile)) = params.github {
                        sandbox_stage_status(
                            params.config,
                            github,
                            profile,
                            &params.base_request.head,
                            &stage_key,
                            "failure",
                        )
                        .await;
                    }
                    let failed_stage = ev.failed_stage.clone().unwrap_or(stage_key);
                    return Ok(DagWavesOutcome::StageFailed {
                        failed_stage,
                        evidence: ev,
                        completed_stages,
                    });
                }
                Err(err) => {
                    if !matches!(err, AdapterError::Cancelled { .. }) {
                        if let Some((github, profile)) = params.github {
                            sandbox_stage_status(
                                params.config,
                                github,
                                profile,
                                &params.base_request.head,
                                &stage_key,
                                "error",
                            )
                            .await;
                        }
                    }
                    return Err(err.into());
                }
            }
        }
    }

    // Enforce per-run visual artifact count and byte ceilings after merging waves,
    // prioritizing failure/final frames ahead of intermediate keyframes.
    if !merged_browser_visual.is_empty() {
        merged_browser_visual.sort_by_key(|item| match item.kind {
            order_up_core::visual_qa::VisualArtifactKind::Failure => 0u8,
            order_up_core::visual_qa::VisualArtifactKind::Final => 1u8,
            order_up_core::visual_qa::VisualArtifactKind::Keyframe => 2u8,
        });
        let mut kept = Vec::new();
        let mut total_bytes: usize = 0;
        for item in merged_browser_visual {
            if kept.len() >= order_up_core::visual_qa::MAX_VISUAL_ARTIFACTS_PER_RUN {
                break;
            }
            let sz = item.byte_len as usize;
            if total_bytes.saturating_add(sz) > order_up_core::visual_qa::MAX_VISUAL_TOTAL_BYTES {
                continue;
            }
            total_bytes += sz;
            kept.push(item);
        }
        merged_browser_visual = kept;
    }

    let merged_evidence = VerificationEvidence {
        head: params.base_request.head.clone(),
        phase: params.base_request.phase,
        passed: true,
        failed_stage: None,
        tail: String::new(),
        part: None,
        peak_bytes: None,
        staging_observed_at: None,
        browser_error: None,
        browser: merged_browser,
        browser_checkout: merged_browser_checkout,
        browser_visual: merged_browser_visual,
        browser_visual_refs: Vec::new(),
        skipped_stages: Vec::new(),
        phase_durations_ms: merged_phase_durations,
        skipped_phases: Vec::new(),
        regression_proof: None,
        bootstrap_verify: None,
        lint_proof: None,
        acceptance_tests: BTreeMap::new(),
        artifact_sha256: last_artifact_sha256,
        timings_ms: merged_timings,
    };

    Ok(DagWavesOutcome::Passed {
        stages: completed_stages,
        merged_evidence,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_adapters::command::TokioCommandRunner;
    use order_up_adapters::github::{
        BranchPrMatch, CheckRunSummary, CiFailureReason, CreateDraftPrRequest, FlakyTestMatch,
        LandingPrInfo, OpenOrderUpPr, OwnerReviewSummary, PrLifecycleReceipt, PrMergeMethod,
        PullRequestView, RequiredCiReport,
    };
    use order_up_adapters::verifier::VerifierPhase;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    struct RecordingGitHub {
        statuses: Mutex<Vec<(String, String, String)>>,
    }

    #[async_trait]
    impl GitHub for RecordingGitHub {
        async fn view_pr(&self, _: &str) -> AdapterResult<PullRequestView> {
            unreachable!()
        }
        async fn fetch_pr_lifecycle(
            &self,
            _: &str,
            _: u64,
            _: time::OffsetDateTime,
        ) -> AdapterResult<PrLifecycleReceipt> {
            unreachable!()
        }
        async fn find_branch_pr(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: &str,
        ) -> AdapterResult<Option<BranchPrMatch>> {
            Ok(None)
        }
        async fn list_open_order_up_prs(&self, _: &str) -> AdapterResult<Vec<OpenOrderUpPr>> {
            Ok(Vec::new())
        }
        async fn create_draft_pr(&self, _: &CreateDraftPrRequest) -> AdapterResult<String> {
            unreachable!()
        }
        async fn set_commit_status(
            &self,
            _: &str,
            _: &str,
            state: &str,
            context: &str,
            description: &str,
        ) -> AdapterResult<()> {
            self.statuses.lock().unwrap().push((
                context.to_owned(),
                state.to_owned(),
                description.to_owned(),
            ));
            Ok(())
        }
        async fn required_ci_checks(
            &self,
            _: &str,
            _: u64,
            _: &str,
        ) -> AdapterResult<RequiredCiReport> {
            unreachable!()
        }
        async fn diagnose_ci_failure(
            &self,
            _: &str,
            _: &str,
            _: &CheckRunSummary,
        ) -> AdapterResult<Option<CiFailureReason>> {
            Ok(None)
        }
        async fn owner_reviews(
            &self,
            _: &str,
            _: u64,
            _: &str,
            _: &str,
        ) -> AdapterResult<OwnerReviewSummary> {
            unreachable!()
        }
        async fn investigate_flaky_rerun(
            &self,
            _: &str,
            _: &str,
            _: &CheckRunSummary,
        ) -> AdapterResult<Vec<FlakyTestMatch>> {
            Ok(Vec::new())
        }
        async fn inspect_pr_for_landing(&self, _: &str, _: u64) -> AdapterResult<LandingPrInfo> {
            unreachable!()
        }
        async fn merge_pr(
            &self,
            _: &str,
            _: u64,
            _: &str,
            _: PrMergeMethod,
            _: Option<&str>,
        ) -> AdapterResult<()> {
            unreachable!()
        }
        async fn mark_pr_ready(&self, _: &str, _: u64, _: &str) -> AdapterResult<()> {
            Ok(())
        }
        async fn update_pr_body(&self, _: &str, _: u64, _: &str) -> AdapterResult<()> {
            Ok(())
        }
        async fn comment_pr(&self, _: &str, _: u64, _: &str) -> AdapterResult<()> {
            Ok(())
        }
    }

    struct DagMockVerifier {
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        requests: Mutex<Vec<VerifierRequest>>,
        artifact_sha: String,
    }

    #[async_trait]
    impl Verifier for DagMockVerifier {
        async fn probe(&self, _: &str) -> AdapterResult<Option<serde_json::Value>> {
            Ok(Some(json!({"protocol": 2, "stages": true})))
        }
        async fn run(
            &self,
            request: &VerifierRequest,
            _: &Path,
            _: VerifierLimits,
            _: CancellationToken,
        ) -> AdapterResult<VerificationOutcome> {
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(cur, Ordering::SeqCst);
            self.requests.lock().unwrap().push(request.clone());
            tokio::time::sleep(Duration::from_millis(30)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);

            let produced = request
                .payload
                .get("artifact_put_url")
                .is_some()
                .then(|| self.artifact_sha.clone());
            Ok(VerificationOutcome::Passed(Some(VerificationEvidence {
                head: request.head.clone(),
                phase: request.phase,
                passed: true,
                failed_stage: None,
                tail: String::new(),
                part: None,
                peak_bytes: None,
                staging_observed_at: None,
                browser_error: None,
                browser: None,
                browser_checkout: None,
                browser_visual: Vec::new(),
                browser_visual_refs: Vec::new(),
                skipped_stages: Vec::new(),
                phase_durations_ms: BTreeMap::new(),
                skipped_phases: Vec::new(),
                regression_proof: None,
                bootstrap_verify: None,
                lint_proof: None,
                acceptance_tests: BTreeMap::new(),
                artifact_sha256: produced,
                timings_ms: BTreeMap::from([("git_fetch_ms".to_owned(), 42)]),
            })))
        }
    }

    #[tokio::test]
    async fn run_dag_waves_bounds_concurrency_forwards_artifacts_and_posts_stage_statuses() {
        let dir = tempfile::tempdir().unwrap();
        let hmac_key_file = dir.path().join("artifact.hmac");
        std::fs::write(&hmac_key_file, "test-hmac-secret-key\n").unwrap();

        let toml = r#"version = 2
[stages.build]
name = "Build"
trigger = ["verification"]
argv = ["cargo", "nextest", "archive"]
sandbox_template = "ci-rust"
produces_artifact = "nextest-archive"

[stages.unit]
name = "Unit"
trigger = ["verification"]
argv = ["cargo", "nextest", "run", "-E", "not test(db)"]
sandbox_template = "ci-test-runner"
parallel_sandbox = true
depends_on = ["build"]
consumes_artifact = "nextest-archive"

[stages.db]
name = "DB"
trigger = ["verification"]
argv = ["cargo", "nextest", "run", "-E", "test(db)"]
sandbox_template = "ci-test-services"
parallel_sandbox = true
depends_on = ["build"]
consumes_artifact = "nextest-archive"

[stages.e2e]
name = "E2E"
trigger = ["verification"]
argv = ["cargo", "nextest", "run", "-E", "test(e2e)"]
sandbox_template = "ci-test-runner"
parallel_sandbox = true
depends_on = ["build"]
consumes_artifact = "nextest-archive"
"#;
        let policy = crate::stages::parse_manifest(
            Some(toml),
            None,
            Some(crate::stages::MANIFEST),
            None,
            None,
        )
        .unwrap();
        let verif_stages = policy.verification_stages().unwrap();

        let cfg: ControllerConfig = serde_json::from_value(json!({
            "state": dir.path(),
            "owner": "alice",
            "runtime": "remote",
            "remote_verifier": "sandbox",
            "remote_verifier_template": "ci-rust",
            "sandbox_templates": {
                "ci-rust": "sha256:1111",
                "ci-test-runner": "sha256:2222",
                "ci-test-services": "sha256:3333"
            },
            "max_concurrent_verifiers": 2,
            "artifact_proxy_url": "http://artifact-proxy.order-up-ci.svc:8080",
            "artifact_hmac_key_file": hmac_key_file,
            "github_write_enabled": true,
            "status_per_stage": true
        }))
        .unwrap();

        let profile: TargetProfile = toml::from_str(
            r#"
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Manual"
"#,
        )
        .unwrap();
        let github = RecordingGitHub {
            statuses: Mutex::new(Vec::new()),
        };
        let artifact_sha = "a".repeat(64);
        let verifier = Arc::new(DagMockVerifier {
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            artifact_sha: artifact_sha.clone(),
        });

        let base_req = VerifierRequest {
            head: "1".repeat(40),
            phase: VerifierPhase::Verification,
            target_id: Some("demo".into()),
            expected_stages: verif_stages.iter().map(|(k, _)| k.clone()).collect(),
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload: serde_json::Map::from_iter([
                ("repository".into(), json!("example/demo")),
                ("base".into(), json!("0".repeat(40))),
                ("stage_hash".into(), json!(policy.hash)),
                ("profile_hash".into(), json!(profile.digest())),
                ("run_id".into(), json!("run-dag-1")),
            ]),
        };

        let outcome = run_dag_waves(DagWavesParams {
            verifier: verifier.clone(),
            config: &cfg,
            github: Some((&github, &profile)),
            policy: &policy,
            stages: &verif_stages,
            base_request: &base_req,
            log_path: &dir.path().join("verify.log"),
            cancel: CancellationToken::new(),
            artifact_ttl_secs: 600,
        })
        .await
        .unwrap();

        let DagWavesOutcome::Passed {
            stages,
            merged_evidence,
        } = outcome
        else {
            panic!("expected DagWavesOutcome::Passed");
        };
        assert_eq!(stages.len(), 4);
        assert_eq!(
            merged_evidence.artifact_sha256.as_deref(),
            Some(artifact_sha.as_str())
        );
        assert_eq!(merged_evidence.timings_ms.get("git_fetch_ms"), Some(&168));
        // Concurrency across the 3 parallel wave-1 stages MUST be bounded by max_concurrent_verifiers = 2.
        assert_eq!(verifier.max_in_flight.load(Ordering::SeqCst), 2);

        let reqs = verifier.requests.lock().unwrap();
        assert_eq!(reqs.len(), 4);
        // Wave 0 must run `build` first with artifact_put_url and sandbox_template = ci-rust.
        assert_eq!(reqs[0].payload["stage"], "build");
        assert_eq!(reqs[0].payload["sandbox_template"], "ci-rust");
        assert!(reqs[0].payload["artifact_put_url"]
            .as_str()
            .unwrap()
            .contains("op=put"));
        // Wave 1 stages must all receive artifact_get_url + exact artifact_sha256 from build.
        for r in &reqs[1..] {
            assert_eq!(r.payload["artifact_get_sha256"], artifact_sha);
            assert!(r.payload["artifact_get_url"]
                .as_str()
                .unwrap()
                .contains("op=get"));
        }

        // Verify per-stage commit statuses posted (`order-up/<stage-id>`).
        let statuses = github.statuses.lock().unwrap();
        for stage in ["build", "unit", "db", "e2e"] {
            let ctx = format!("order-up/{stage}");
            assert!(statuses.iter().any(|(c, s, _)| c == &ctx && s == "pending"));
            assert!(statuses.iter().any(|(c, s, _)| c == &ctx && s == "success"));
        }
    }

    #[test]
    fn verifier_semaphore_zero_is_unlimited_otherwise_exact() {
        assert!(verifier_semaphore(0).is_none());
        assert_eq!(verifier_semaphore(1).unwrap().available_permits(), 1);
        assert_eq!(verifier_semaphore(64).unwrap().available_permits(), 64);
    }

    #[tokio::test]
    async fn run_dag_waves_unlimited_verifiers_runs_all_parallel_stages_concurrently() {
        let dir = tempfile::tempdir().unwrap();
        let mut toml = String::from("version = 2\n");
        let stage_names = ["s1", "s2", "s3", "s4", "s5", "s6"];
        for name in stage_names {
            toml.push_str(&format!(
                "[stages.{name}]\nname = \"{name}\"\ntrigger = [\"verification\"]\nargv = [\"true\"]\nparallel_sandbox = true\n\n"
            ));
        }
        let policy = crate::stages::parse_manifest(
            Some(&toml),
            None,
            Some(crate::stages::MANIFEST),
            None,
            None,
        )
        .unwrap();
        let verif_stages = policy.verification_stages().unwrap();
        assert_eq!(verif_stages.len(), stage_names.len());

        let cfg: ControllerConfig = serde_json::from_value(json!({
            "state": dir.path(),
            "owner": "alice",
            "runtime": "remote",
            "remote_verifier": "sandbox",
            "remote_verifier_template": "ci-rust",
            "max_concurrent_verifiers": 0
        }))
        .unwrap();
        cfg.validate_sandbox_ci_settings().unwrap();
        let verifier = Arc::new(DagMockVerifier {
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            artifact_sha: String::new(),
        });
        let base_req = VerifierRequest {
            head: "1".repeat(40),
            phase: VerifierPhase::Verification,
            target_id: Some("demo".into()),
            expected_stages: verif_stages.iter().map(|(k, _)| k.clone()).collect(),
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload: serde_json::Map::from_iter([
                ("repository".into(), json!("example/demo")),
                ("run_id".into(), json!("run-dag-unlimited")),
            ]),
        };

        let outcome = run_dag_waves(DagWavesParams {
            verifier: verifier.clone(),
            config: &cfg,
            github: None,
            policy: &policy,
            stages: &verif_stages,
            base_request: &base_req,
            log_path: &dir.path().join("verify.log"),
            cancel: CancellationToken::new(),
            artifact_ttl_secs: 600,
        })
        .await
        .unwrap();

        let DagWavesOutcome::Passed { stages, .. } = outcome else {
            panic!("expected DagWavesOutcome::Passed");
        };
        assert_eq!(stages.len(), stage_names.len());
        // `max_concurrent_verifiers = 0` imposes no slot ceiling: every parallel stage of the
        // wave is in flight at once.
        assert_eq!(
            verifier.max_in_flight.load(Ordering::SeqCst),
            stage_names.len()
        );
    }

    #[tokio::test]
    async fn push_verify_ref_to_mirror_pushes_local_commit_to_verify_ref() {
        let dir = tempfile::tempdir().unwrap();
        let mirror = dir.path().join("mirror.git");
        let work = dir.path().join("work");
        std::fs::create_dir_all(&work).unwrap();
        let git_exec = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.org",
                    "-c",
                    "commit.gpgsign=false",
                ])
                .args(args)
                .current_dir(cwd)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap().trim().to_owned()
        };
        git_exec(dir.path(), &["init", "--bare", mirror.to_str().unwrap()]);
        git_exec(&work, &["init", "-b", "main"]);
        std::fs::write(work.join("hello.txt"), "hi\n").unwrap();
        git_exec(&work, &["add", "."]);
        git_exec(&work, &["commit", "-m", "local rebased commit"]);
        let head = git_exec(&work, &["rev-parse", "HEAD"]);

        let cfg: ControllerConfig = serde_json::from_value(json!({
            "state": dir.path(),
            "owner": "alice",
            "mirror_push_url": mirror.to_str().unwrap()
        }))
        .unwrap();
        let profile: TargetProfile = toml::from_str(
            r#"
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Manual"
"#,
        )
        .unwrap();
        let runner = TokioCommandRunner::new();
        let pushed = push_verify_ref_to_mirror(&runner, &cfg, &profile, &work, &head)
            .await
            .unwrap();
        assert!(pushed);
        let mirror_ref = git_exec(
            &mirror,
            &["rev-parse", &format!("refs/order-up/verify/{head}")],
        );
        assert_eq!(mirror_ref, head);
    }
}
