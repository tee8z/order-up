//! Fleet-wide scheduled nightly (`scheduled` / `pre-release`) verification runner (LAB-167).
//!
//! Runs each enrolled target's `.order-up.toml` stages carrying the `scheduled`
//! trigger (e.g. `flake-check` / full suite) against `origin/<branch>` with
//! `tier = "full"` (exporting `ORDER_UP_TIER=full`), persists per-target cadence
//! and pass/fail state atomically in SQLite `settings["nightly_sweep_state"]`,
//! and records per-phase duration telemetry (`0014_compatible_phase_telemetry`).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use serde_json::json;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use order_up_adapters::command::CommandRunner;
use order_up_adapters::error::AdapterError;
use order_up_adapters::git::GitOps;
use order_up_adapters::verifier::{VerificationOutcome, Verifier, VerifierPhase, VerifierRequest};
use order_up_core::config::{ProjectRegistry, TargetProfile};
use order_up_core::format_utc_seconds;
use order_up_core::land_queue::PhaseTelemetrySource;
use order_up_core::nightly::{
    NightlyStatus, NightlySweepState, NightlyTargetRunUpdate, NIGHTLY_SWEEP_SETTING_KEY,
};
use order_up_core::test_health::extract_failing_tests_from_log;
use order_up_db::OrderUpWriteDb;

use crate::config::ControllerConfig;
use crate::scope::{
    build_phase_telemetry_requests, resolve_scope_for_scheduled_trigger, PhaseTelemetryContext,
};
use crate::stages::plan_from_repo_with_fallback;

/// Dependencies needed to execute scheduled / pre-release branch-head stages.
#[derive(Clone)]
pub struct NightlyRunnerDeps {
    pub config: Arc<ControllerConfig>,
    pub db: Arc<OrderUpWriteDb>,
    pub verifier: Arc<dyn Verifier>,
    pub git: GitOps,
    pub runner: Arc<dyn CommandRunner>,
    pub inputs_dir: Arc<Path>,
}

struct WorkDirGuard(PathBuf);

impl Drop for WorkDirGuard {
    fn drop(&mut self) {
        if self.0.exists() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

struct BundleFileGuard(PathBuf);

impl Drop for BundleFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Outcome of executing `scheduled` (or `pre-release`) stages for one enrolled target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NightlyTargetRunOutcome {
    NoScheduledStages {
        target_id: String,
    },
    Passed {
        target_id: String,
        head: String,
        stages: Vec<String>,
        duration_ms: u64,
        /// Optional autonomous UI fuzzing evidence (seed + shrunk reproducer, including shadow findings).
        ui_fuzz: Option<order_up_adapters::verifier::UiFuzzEvidence>,
    },
    Failed {
        target_id: String,
        head: String,
        stages: Vec<String>,
        failed_stage: String,
        summary: String,
        /// Exact failing test names extracted from the verifier log tail (may be empty).
        failed_tests: Vec<String>,
        duration_ms: u64,
        /// Optional autonomous UI fuzzing evidence (deterministic seed + shrunk reproducer).
        ui_fuzz: Option<order_up_adapters::verifier::UiFuzzEvidence>,
    },
    Error {
        target_id: String,
        summary: String,
        duration_ms: u64,
    },
    Cancelled {
        target_id: String,
    },
    /// Preempted by higher-priority `lab-gate` work; target stays due without failing.
    Deferred {
        target_id: String,
        reason: String,
        duration_ms: u64,
    },
}

/// Formats a concise, deterministic nightly summary line for autonomous UI fuzzing
/// evidence (preserving seed, violated properties, and minimized reproducer trace).
pub fn format_ui_fuzz_nightly_summary(uf: &order_up_adapters::verifier::UiFuzzEvidence) -> String {
    let spec = uf.spec.as_deref().unwrap_or("universal");
    if uf.passed {
        return format!(
            "UI fuzz passed (seed={}, steps={}, spec={spec})",
            uf.seed, uf.steps_executed
        );
    }
    let mode = if uf.shadow {
        "shadow violation"
    } else {
        "violation"
    };
    let props = if uf.violated_properties.is_empty() {
        "property_violation".to_owned()
    } else {
        uf.violated_properties.join(", ")
    };
    let shrink_note = if uf.shrunk {
        format!(
            ", shrunk={}->{} steps",
            uf.original_steps.unwrap_or(uf.steps_executed),
            uf.shrunk_steps.unwrap_or(uf.reproducer.len() as u64)
        )
    } else {
        format!(", steps={}", uf.steps_executed)
    };
    let trace_note = if uf.reproducer.is_empty() {
        String::new()
    } else {
        let preview: Vec<&str> = uf
            .reproducer
            .iter()
            .take(6)
            .map(|s| s.action.as_str())
            .collect();
        let suffix = if uf.reproducer.len() > 6 {
            format!(" (+{} more)", uf.reproducer.len() - 6)
        } else {
            String::new()
        };
        format!(": {}{suffix}", preview.join(" -> "))
    };
    format!(
        "UI fuzz {mode} (seed={}, spec={spec}, properties={props}{shrink_note}){trace_note}",
        uf.seed
    )
}

/// Returns whether `name` is an exact Rust test path (`a::b::c`) that a `regression-fix`
/// task accepts.
pub(crate) fn is_exact_rust_test_name(name: &str) -> bool {
    name.split("::").all(|seg| {
        !seg.is_empty()
            && seg
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
            && seg.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    })
}

/// Reduces an extracted log test name to the exact Rust test path. `cargo-nextest` lines
/// carry a leading `<binary-id> ` token, so the last whitespace-separated token is used.
/// Returns `None` when the result is not a valid exact name (pytest ids, odd formats).
pub fn exact_test_name(raw: &str) -> Option<&str> {
    let token = raw.split_whitespace().next_back()?;
    (token.len() <= 256 && is_exact_rust_test_name(token)).then_some(token)
}

/// Facts about one failing test needed to decide whether to queue a fix run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoFixFacts {
    /// Target opted in via `[targets.<id>.nightly] auto_regression_fix`.
    pub enabled: bool,
    /// Test health reports the test as `flaky`.
    pub flaky: bool,
    /// A run for (target, test, main SHA) exists, or a run for the test is still open.
    pub duplicate: bool,
    /// Fix runs already queued for this target in this sweep.
    pub queued_this_sweep: u32,
    /// Per-sweep cap for the target.
    pub cap: u32,
}

/// Per-failure decision for nightly regression-fix auto-queueing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutoFixDecision {
    /// Queue one `regression-fix` run.
    Queue,
    /// Known flaky: report, do not queue.
    SkipFlaky,
    /// Already queued for this SHA, or a run for the test is open.
    SkipDuplicate,
    /// Per-sweep cap reached.
    SkipCap,
    /// Target did not opt in.
    Disabled,
}

/// Pure decision, in precedence order: opt-in, flaky, duplicate, cap.
pub fn decide_auto_fix(facts: AutoFixFacts) -> AutoFixDecision {
    if !facts.enabled {
        AutoFixDecision::Disabled
    } else if facts.flaky {
        AutoFixDecision::SkipFlaky
    } else if facts.duplicate {
        AutoFixDecision::SkipDuplicate
    } else if facts.queued_this_sweep >= facts.cap {
        AutoFixDecision::SkipCap
    } else {
        AutoFixDecision::Queue
    }
}

pub async fn load_nightly_sweep_state(db: &OrderUpWriteDb) -> NightlySweepState {
    let stored = db
        .setting_value(NIGHTLY_SWEEP_SETTING_KEY)
        .await
        .ok()
        .flatten();
    NightlySweepState::from_setting(stored)
}

pub async fn persist_nightly_target_run(
    db: &OrderUpWriteDb,
    update: NightlyTargetRunUpdate,
) -> Result<NightlySweepState> {
    let update_arc = Arc::new(update);
    let updated = crate::retry_idempotent_write(|| {
        let u = Arc::clone(&update_arc);
        db.update_setting_atomic(NIGHTLY_SWEEP_SETTING_KEY.to_owned(), move |prev| {
            let mut state = NightlySweepState::from_setting(prev);
            state.record_run((*u).clone());
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

pub async fn persist_nightly_no_scheduled_stages(
    db: &OrderUpWriteDb,
    target_id: &str,
    now_unix: i64,
    interval_secs: i64,
) -> Result<NightlySweepState> {
    let tid = target_id.to_owned();
    let updated = crate::retry_idempotent_write(|| {
        let tid_inner = tid.clone();
        db.update_setting_atomic(NIGHTLY_SWEEP_SETTING_KEY.to_owned(), move |prev| {
            let mut state = NightlySweepState::from_setting(prev);
            state.record_no_scheduled_stages(&tid_inner, now_unix, interval_secs);
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

/// Persists pruning of unenrolled targets from `NightlySweepState.targets` and
/// `skipped_next_check_unix` so removed targets never stay red indefinitely.
pub async fn persist_nightly_prune_targets(
    db: &OrderUpWriteDb,
    registry: &ProjectRegistry,
) -> Result<NightlySweepState> {
    let enrolled: Arc<Vec<String>> = Arc::new(registry.targets.keys().cloned().collect());
    let updated = crate::retry_idempotent_write(|| {
        let enrolled_inner = Arc::clone(&enrolled);
        db.update_setting_atomic(NIGHTLY_SWEEP_SETTING_KEY.to_owned(), move |prev| {
            let mut state = NightlySweepState::from_setting(prev);
            state.retain_enrolled_targets(enrolled_inner.iter().map(String::as_str));
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

/// Persists bounded exponential backoff for a sweep-level nightly failure.
pub async fn persist_nightly_sweep_error(
    db: &OrderUpWriteDb,
    now_unix: i64,
    interval_secs: i64,
    summary: &str,
) -> Result<(NightlySweepState, i64)> {
    let summary_arc = Arc::new(summary.to_owned());
    let res = crate::retry_idempotent_write(|| {
        let s = Arc::clone(&summary_arc);
        db.update_setting_atomic(NIGHTLY_SWEEP_SETTING_KEY.to_owned(), move |prev| {
            let mut state = NightlySweepState::from_setting(prev);
            let until = state.record_sweep_error(now_unix, interval_secs, &s);
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, (state, until)))
        })
    })
    .await?;
    Ok(res)
}

/// Clears persisted sweep-level error backoff after a sweep completes cleanly.
pub async fn persist_nightly_clear_sweep_error(db: &OrderUpWriteDb) -> Result<NightlySweepState> {
    let updated = crate::retry_idempotent_write(|| {
        db.update_setting_atomic(NIGHTLY_SWEEP_SETTING_KEY.to_owned(), move |prev| {
            let mut state = NightlySweepState::from_setting(prev);
            state.clear_sweep_error();
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

/// Persists the fair-rotation cursor after a target is preempted by `lab-gate` without
/// modifying that target's pass/fail status or due timestamp.
pub async fn persist_nightly_deferred(
    db: &OrderUpWriteDb,
    target_id: &str,
) -> Result<NightlySweepState> {
    let tid = target_id.to_owned();
    let updated = crate::retry_idempotent_write(|| {
        let tid_inner = tid.clone();
        db.update_setting_atomic(NIGHTLY_SWEEP_SETTING_KEY.to_owned(), move |prev| {
            let mut state = NightlySweepState::from_setting(prev);
            state.record_deferred(&tid_inner);
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

/// Clears any persisted preemption rotation cursor once a sweep completes cleanly.
pub async fn persist_nightly_clear_resume_after(db: &OrderUpWriteDb) -> Result<NightlySweepState> {
    let updated = crate::retry_idempotent_write(|| {
        db.update_setting_atomic(NIGHTLY_SWEEP_SETTING_KEY.to_owned(), move |prev| {
            let mut state = NightlySweepState::from_setting(prev);
            state.clear_resume_after();
            let val = serde_json::to_value(&state)
                .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
            Ok((val, state))
        })
    })
    .await?;
    Ok(updated)
}

/// Runs all `.order-up.toml` stages carrying `trigger` (`"scheduled"` or `"pre-release"`)
/// for `target_id` against `origin/<profile.branch>` with `tier = "full"` (exporting
/// `ORDER_UP_TIER=full` inside the isolated verifier).
pub async fn run_target_trigger_stages(
    deps: &NightlyRunnerDeps,
    target_id: &str,
    profile: &TargetProfile,
    trigger: &str,
    cancel: CancellationToken,
) -> Result<NightlyTargetRunOutcome> {
    let phase = VerifierPhase::parse(trigger)
        .filter(|p| matches!(p, VerifierPhase::Scheduled | VerifierPhase::PreRelease))
        .ok_or_else(|| anyhow::anyhow!("unsupported scheduled runner trigger `{trigger}`"))?;
    if cancel.is_cancelled() {
        return Ok(NightlyTargetRunOutcome::Cancelled {
            target_id: target_id.to_owned(),
        });
    }

    let started = Instant::now();
    let run_uuid = Uuid::new_v4().hyphenated().to_string();
    let remote_url = deps.config.source_remote(target_id, profile);
    let work_dir = deps
        .config
        .state
        .join("nightly")
        .join(target_id)
        .join(format!("{trigger}-{}", &run_uuid[..8]));
    if work_dir.exists() {
        let _ = std::fs::remove_dir_all(&work_dir);
    }
    let _work_dir_guard = WorkDirGuard(work_dir.clone());

    if let Err(err) = deps
        .git
        .for_target(profile)
        .prepare_checkout(
            &deps.config.state,
            target_id,
            &profile.repository,
            &profile.branch,
            &remote_url,
            &work_dir,
        )
        .await
    {
        if cancel.is_cancelled() {
            return Ok(NightlyTargetRunOutcome::Cancelled {
                target_id: target_id.to_owned(),
            });
        }
        return Ok(NightlyTargetRunOutcome::Error {
            target_id: target_id.to_owned(),
            summary: format!("checkout failed: {err}"),
            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
        });
    }

    let head = match deps.git.rev_parse(&work_dir, "HEAD").await {
        Ok(h) => h,
        Err(err) => {
            return Ok(NightlyTargetRunOutcome::Error {
                target_id: target_id.to_owned(),
                summary: format!("rev-parse HEAD failed: {err}"),
                duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            });
        }
    };

    let fallback = deps.config.resolve_target_manifest(profile);
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let policy = match plan_from_repo_with_fallback(
        deps.runner.as_ref(),
        &work_dir,
        &head,
        deps.config.types_dir.as_deref(),
        fallback_ref,
    )
    .await
    {
        Ok(p) => p,
        Err(err) => {
            return Ok(NightlyTargetRunOutcome::Error {
                target_id: target_id.to_owned(),
                summary: format!("stage manifest load failed: {err}"),
                duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            });
        }
    };

    let stages = policy.runnable(trigger);
    let dead_dep_scheduled_enabled = trigger == "scheduled"
        && policy
            .scope
            .as_ref()
            .is_some_and(|c| c.effective_dead_dependency_items_scheduled().is_enabled());
    if stages.is_empty() && !dead_dep_scheduled_enabled {
        return Ok(NightlyTargetRunOutcome::NoScheduledStages {
            target_id: target_id.to_owned(),
        });
    }
    if cancel.is_cancelled() {
        return Ok(NightlyTargetRunOutcome::Cancelled {
            target_id: target_id.to_owned(),
        });
    }

    let stage_keys: Vec<String> = stages.iter().map(|(k, _)| k.clone()).collect();
    let scope = resolve_scope_for_scheduled_trigger(
        &policy,
        &stages,
        Some(&work_dir),
        Some(&[]),
        trigger,
        "full",
    );
    let bundle_name = format!("{run_uuid}-1-candidate.bundle");
    let bundle_path = match deps
        .git
        .create_bundle_atomic(&work_dir, &deps.inputs_dir, &bundle_name)
        .await
    {
        Ok(b) => b,
        Err(err) => {
            return Ok(NightlyTargetRunOutcome::Error {
                target_id: target_id.to_owned(),
                summary: format!("bundle creation failed: {err}"),
                duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            });
        }
    };
    let _bundle_guard = BundleFileGuard(bundle_path.clone());

    let log_dir = deps.config.state.join("logs");
    let _ = std::fs::create_dir_all(&log_dir);
    let log_path = log_dir.join(format!("nightly-{target_id}-{}.log", &run_uuid[..8]));

    let mut payload = match deps.config.verification_source(profile) {
        Ok(source) => source,
        Err(err) => {
            return Ok(NightlyTargetRunOutcome::Error {
                target_id: target_id.to_owned(),
                summary: err.to_string(),
                duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            })
        }
    };
    payload.insert("run_id".into(), json!(run_uuid));
    payload.insert("base".into(), json!(head));
    payload.insert("profile_hash".into(), json!(profile.digest()));
    payload.insert("stage_hash".into(), json!(policy.hash));
    payload.insert("bundle".into(), json!(bundle_path));
    payload.insert("tier".into(), json!("full"));
    if let Some(ref m) = policy.manifest {
        payload.insert("manifest".into(), json!(m));
    }

    let req = VerifierRequest {
        head: head.clone(),
        phase,
        target_id: Some(target_id.to_owned()),
        expected_stages: stage_keys.clone(),
        part: None,
        browser: None,
        attempt: Some(1),
        round: None,
        generation: None,
        result_format: None,
        payload,
    };

    let telemetry_ctx = PhaseTelemetryContext {
        target_id,
        repository: &profile.repository,
        source: PhaseTelemetrySource::Nightly,
        tier: "full",
        run_id: Some(&run_uuid),
        pr_number: None,
        head_sha: Some(&head),
    };

    let verifier_started = Instant::now();
    match deps
        .verifier
        .run(
            &req,
            &log_path,
            deps.config.verifier_limits(&stages),
            cancel.clone(),
        )
        .await
    {
        Ok(VerificationOutcome::Passed(maybe_ev)) => {
            if cancel.is_cancelled() {
                return Ok(NightlyTargetRunOutcome::Cancelled {
                    target_id: target_id.to_owned(),
                });
            }
            let verifier_ms = verifier_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            let entries = build_phase_telemetry_requests(
                &telemetry_ctx,
                Some(&scope),
                &stage_keys,
                maybe_ev.as_ref(),
                verifier_ms,
                true,
                None,
            );
            let _ = deps.db.record_phase_telemetry(entries).await;
            let ui_fuzz = maybe_ev.and_then(|ev| ev.ui_fuzz);
            Ok(NightlyTargetRunOutcome::Passed {
                target_id: target_id.to_owned(),
                head,
                stages: stage_keys,
                duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                ui_fuzz,
            })
        }
        Ok(VerificationOutcome::StageFailed(ev)) => {
            if cancel.is_cancelled() {
                return Ok(NightlyTargetRunOutcome::Cancelled {
                    target_id: target_id.to_owned(),
                });
            }
            let verifier_ms = verifier_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            let failed_stage = ev
                .failed_stage
                .clone()
                .unwrap_or_else(|| trigger.to_owned());
            let entries = build_phase_telemetry_requests(
                &telemetry_ctx,
                Some(&scope),
                &stage_keys,
                Some(&ev),
                verifier_ms,
                false,
                Some(&failed_stage),
            );
            let _ = deps.db.record_phase_telemetry(entries).await;
            let mut summary = ev
                .tail
                .lines()
                .find(|l| !l.trim().is_empty())
                .map(|l| l.trim().to_owned())
                .unwrap_or_else(|| format!("scheduled stage `{failed_stage}` failed"));
            if let Some(ref uf) = ev.ui_fuzz {
                summary = format_ui_fuzz_nightly_summary(uf);
            }
            let failed_tests = extract_failing_tests_from_log(&ev.tail);
            let ui_fuzz = ev.ui_fuzz;
            Ok(NightlyTargetRunOutcome::Failed {
                target_id: target_id.to_owned(),
                head,
                stages: stage_keys,
                failed_stage,
                summary,
                failed_tests,
                duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                ui_fuzz,
            })
        }
        Err(AdapterError::Cancelled { .. }) => Ok(NightlyTargetRunOutcome::Cancelled {
            target_id: target_id.to_owned(),
        }),
        Err(AdapterError::Preempted { reason }) => Ok(NightlyTargetRunOutcome::Deferred {
            target_id: target_id.to_owned(),
            reason,
            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
        }),
        Err(_) if cancel.is_cancelled() => Ok(NightlyTargetRunOutcome::Cancelled {
            target_id: target_id.to_owned(),
        }),
        Err(err) => Ok(NightlyTargetRunOutcome::Error {
            target_id: target_id.to_owned(),
            summary: format!("verifier execution error: {err}"),
            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
        }),
    }
}

/// Runs one fleet-wide scheduled nightly sweep across all due enrolled targets,
/// persisting pass/fail/error/no-stage outcomes into `settings["nightly_sweep_state"]`.
pub async fn run_nightly_sweep(
    deps: &NightlyRunnerDeps,
    registry: &ProjectRegistry,
    interval_secs: i64,
    cancel: CancellationToken,
) -> Result<(NightlySweepState, Vec<NightlyTargetRunOutcome>)> {
    let mut state = load_nightly_sweep_state(&deps.db).await;
    if state
        .targets
        .keys()
        .chain(state.skipped_next_check_unix.keys())
        .any(|tid| !registry.targets.contains_key(tid))
    {
        state = persist_nightly_prune_targets(&deps.db, registry).await?;
    }
    let mut outcomes = Vec::new();
    let interval = interval_secs.max(1);
    let ordered_targets: Vec<String> = state
        .ordered_target_ids(registry.targets.keys().map(String::as_str))
        .into_iter()
        .map(str::to_owned)
        .collect();
    let mut deferred_in_sweep = false;

    for target_id in &ordered_targets {
        if cancel.is_cancelled() {
            break;
        }
        let Some(profile) = registry.targets.get(target_id) else {
            continue;
        };
        let now = deps.db.now();
        let now_unix = now.unix_timestamp();
        if !state.is_target_due(target_id, now_unix, interval) {
            continue;
        }
        let outcome =
            run_target_trigger_stages(deps, target_id, profile, "scheduled", cancel.clone())
                .await?;
        let finish_now = deps.db.now();
        let finish_unix = finish_now.unix_timestamp();
        let finish_iso = format_utc_seconds(finish_now);

        match &outcome {
            NightlyTargetRunOutcome::NoScheduledStages { .. } => {
                state =
                    persist_nightly_no_scheduled_stages(&deps.db, target_id, finish_unix, interval)
                        .await?;
            }
            NightlyTargetRunOutcome::Passed {
                head,
                stages,
                duration_ms,
                ui_fuzz,
                ..
            } => {
                let ui_fuzz_summary = ui_fuzz.as_ref().map(format_ui_fuzz_nightly_summary);
                if let Some(ref uf) = ui_fuzz {
                    if !uf.passed {
                        tracing::warn!(
                            target_id = %target_id,
                            repository = %profile.repository,
                            head = %head,
                            seed = uf.seed,
                            properties = %uf.violated_properties.join(","),
                            shrunk = uf.shrunk,
                            "order-up nightly runner: autonomous UI fuzzing shadow violation"
                        );
                    }
                }
                state = persist_nightly_target_run(
                    &deps.db,
                    NightlyTargetRunUpdate {
                        target_id: target_id.clone(),
                        repository: profile.repository.clone(),
                        branch: profile.branch.clone(),
                        status: NightlyStatus::Passed,
                        head: Some(head.clone()),
                        stages: stages.clone(),
                        failed_stage: None,
                        summary: ui_fuzz_summary,
                        duration_ms: Some(*duration_ms),
                        log_path: None,
                        now_unix: finish_unix,
                        now_iso: finish_iso,
                        interval_secs: interval,
                    },
                )
                .await?;
            }
            NightlyTargetRunOutcome::Failed {
                head,
                stages,
                failed_stage,
                summary,
                duration_ms,
                ..
            } => {
                tracing::warn!(
                    target_id = %target_id,
                    repository = %profile.repository,
                    head = %head,
                    failed_stage = %failed_stage,
                    summary = %summary,
                    "order-up nightly runner: scheduled stage failed"
                );
                state = persist_nightly_target_run(
                    &deps.db,
                    NightlyTargetRunUpdate {
                        target_id: target_id.clone(),
                        repository: profile.repository.clone(),
                        branch: profile.branch.clone(),
                        status: NightlyStatus::Failed,
                        head: Some(head.clone()),
                        stages: stages.clone(),
                        failed_stage: Some(failed_stage.clone()),
                        summary: Some(summary.clone()),
                        duration_ms: Some(*duration_ms),
                        log_path: None,
                        now_unix: finish_unix,
                        now_iso: finish_iso,
                        interval_secs: interval,
                    },
                )
                .await?;
            }
            NightlyTargetRunOutcome::Error {
                summary,
                duration_ms,
                ..
            } => {
                tracing::warn!(
                    target_id = %target_id,
                    repository = %profile.repository,
                    summary = %summary,
                    "order-up nightly runner: scheduled sweep errored"
                );
                state = persist_nightly_target_run(
                    &deps.db,
                    NightlyTargetRunUpdate {
                        target_id: target_id.clone(),
                        repository: profile.repository.clone(),
                        branch: profile.branch.clone(),
                        status: NightlyStatus::Error,
                        head: None,
                        stages: Vec::new(),
                        failed_stage: None,
                        summary: Some(summary.clone()),
                        duration_ms: Some(*duration_ms),
                        log_path: None,
                        now_unix: finish_unix,
                        now_iso: finish_iso,
                        interval_secs: interval,
                    },
                )
                .await?;
            }
            NightlyTargetRunOutcome::Cancelled { .. } => {
                outcomes.push(outcome);
                break;
            }
            NightlyTargetRunOutcome::Deferred { reason, .. } => {
                tracing::info!(
                    target_id = %target_id,
                    repository = %profile.repository,
                    reason = %reason,
                    "order-up nightly runner: scheduled sweep deferred after lab-gate preemption"
                );
                state = persist_nightly_deferred(&deps.db, target_id).await?;
                deferred_in_sweep = true;
                outcomes.push(outcome);
                break;
            }
        }
        outcomes.push(outcome);
    }

    if !cancel.is_cancelled() && !deferred_in_sweep && state.resume_after_target.is_some() {
        state = persist_nightly_clear_resume_after(&deps.db).await?;
    }

    if !cancel.is_cancelled()
        && (state.sweep_consecutive_errors > 0
            || state.sweep_backoff_until_unix.is_some()
            || state.last_sweep_error.is_some())
    {
        state = persist_nightly_clear_sweep_error(&deps.db).await?;
    }

    Ok((state, outcomes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts() -> AutoFixFacts {
        AutoFixFacts {
            enabled: true,
            flaky: false,
            duplicate: false,
            queued_this_sweep: 0,
            cap: 2,
        }
    }

    #[test]
    fn auto_fix_decision_precedence_and_cap() {
        assert_eq!(decide_auto_fix(facts()), AutoFixDecision::Queue);
        let off = AutoFixFacts {
            enabled: false,
            flaky: true,
            duplicate: true,
            queued_this_sweep: 9,
            ..facts()
        };
        assert_eq!(decide_auto_fix(off), AutoFixDecision::Disabled);
        let flaky = AutoFixFacts {
            flaky: true,
            duplicate: true,
            ..facts()
        };
        assert_eq!(decide_auto_fix(flaky), AutoFixDecision::SkipFlaky);
        let dup = AutoFixFacts {
            duplicate: true,
            queued_this_sweep: 2,
            ..facts()
        };
        assert_eq!(decide_auto_fix(dup), AutoFixDecision::SkipDuplicate);
        let one_left = AutoFixFacts {
            queued_this_sweep: 1,
            ..facts()
        };
        assert_eq!(decide_auto_fix(one_left), AutoFixDecision::Queue);
        let capped = AutoFixFacts {
            queued_this_sweep: 2,
            ..facts()
        };
        assert_eq!(decide_auto_fix(capped), AutoFixDecision::SkipCap);
    }

    #[test]
    fn exact_test_name_accepts_rust_paths_and_strips_nextest_binary_id() {
        assert_eq!(
            exact_test_name("billing::test_rounding"),
            Some("billing::test_rounding")
        );
        assert_eq!(
            exact_test_name("order-up-controller nightly::tests::it_works"),
            Some("nightly::tests::it_works")
        );
        assert_eq!(exact_test_name("tests/test_x.py::test_y"), None);
        assert_eq!(exact_test_name(""), None);
    }
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use order_up_adapters::command::TokioCommandRunner;
    use order_up_adapters::error::AdapterResult;
    use order_up_adapters::verifier::{VerificationEvidence, VerifierLimits};
    use order_up_core::nightly::NIGHTLY_ERROR_BACKOFF_SECS;

    struct StubVerifier {
        mode: Mutex<StubMode>,
        requests: Mutex<Vec<VerifierRequest>>,
    }

    #[derive(Clone, Copy)]
    enum StubMode {
        Pass,
        Error,
        PreemptTarget(&'static str),
    }

    impl StubVerifier {
        fn new(mode: StubMode) -> Self {
            Self {
                mode: Mutex::new(mode),
                requests: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl Verifier for StubVerifier {
        async fn probe(&self, _phase: &str) -> AdapterResult<Option<serde_json::Value>> {
            Ok(Some(json!({ "ok": true })))
        }

        async fn run(
            &self,
            request: &VerifierRequest,
            _log_path: &Path,
            _limits: VerifierLimits,
            _cancel: CancellationToken,
        ) -> AdapterResult<VerificationOutcome> {
            self.requests.lock().unwrap().push(request.clone());
            match *self.mode.lock().unwrap() {
                StubMode::Pass => Ok(VerificationOutcome::Passed(Some(VerificationEvidence {
                    head: request.head.clone(),
                    phase: request.phase,
                    passed: true,
                    failed_stage: None,
                    tail: String::new(),
                    part: None,
                    peak_bytes: None,
                    staging_observed_at: None,
                    browser: None,
                    browser_error: None,
                    browser_checkout: None,
                    ui_fuzz: None,
                    skipped_stages: Vec::new(),
                    phase_durations_ms: BTreeMap::from([("nightly".to_owned(), 25)]),
                    skipped_phases: Vec::new(),
                    regression_proof: None,
                    bootstrap_verify: None,
                    lint_proof: None,
                    acceptance_tests: BTreeMap::new(),
                    artifact_sha256: None,
                    timings_ms: BTreeMap::new(),
                }))),
                StubMode::Error => Err(AdapterError::unavailable("verifier daemon restarting")),
                StubMode::PreemptTarget(target) if request.target_id.as_deref() == Some(target) => {
                    Err(AdapterError::Preempted {
                        reason: "yielded to deploy (example/deploy)".to_string(),
                    })
                }
                StubMode::PreemptTarget(_) => {
                    Ok(VerificationOutcome::Passed(Some(VerificationEvidence {
                        head: request.head.clone(),
                        phase: request.phase,
                        passed: true,
                        failed_stage: None,
                        tail: String::new(),
                        part: None,
                        peak_bytes: None,
                        staging_observed_at: None,
                        browser: None,
                        browser_error: None,
                        browser_checkout: None,
                        ui_fuzz: None,
                        skipped_stages: Vec::new(),
                        phase_durations_ms: BTreeMap::from([("nightly".to_owned(), 25)]),
                        skipped_phases: Vec::new(),
                        regression_proof: None,
                        bootstrap_verify: None,
                        lint_proof: None,
                        acceptance_tests: BTreeMap::new(),
                        artifact_sha256: None,
                        timings_ms: BTreeMap::new(),
                    })))
                }
            }
        }
    }

    fn seed_bare_repo(root: &Path, manifest: &str) -> PathBuf {
        let bare = root.join("demo.git");
        let work = root.join("seed");
        std::fs::create_dir_all(&work).unwrap();
        let run = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(cwd)
                .args(args)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        let out = std::process::Command::new("git")
            .args(["init", "--bare", "-q", "-b", "main"])
            .arg(&bare)
            .output()
            .unwrap();
        assert!(out.status.success());

        run(&work, &["init", "-q", "-b", "main"]);
        run(&work, &["config", "user.name", "Test"]);
        run(&work, &["config", "user.email", "test@example.com"]);
        std::fs::write(work.join(".order-up.toml"), manifest).unwrap();
        std::fs::write(work.join("README.md"), "hello\n").unwrap();
        run(&work, &["add", "-A"]);
        run(
            &work,
            &["commit", "-q", "--no-gpg-sign", "-m", "chore: init"],
        );
        run(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
        run(&work, &["push", "-q", "origin", "main"]);
        bare
    }

    #[tokio::test]
    async fn run_nightly_sweep_cleans_bundle_prunes_unenrolled_targets_and_persists_error_backoff()
    {
        let tmp = tempfile::tempdir().unwrap();
        let manifest = r#"version = 2

[stages.nightly]
name = "Nightly Phased"
trigger = ["verification", "scheduled"]
argv = ["true"]

[stages.nightly.phases.soak]
name = "Nightly soak"
argv = ["true"]
only_tiers = ["scheduled"]
"#;
        let bare = seed_bare_repo(tmp.path(), manifest);
        let state_dir = tmp.path().join("state");
        let inputs_dir = tmp.path().join("inputs");
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&inputs_dir).unwrap();

        let db_path = state_dir.join("runs.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let writer_cancel = CancellationToken::new();
        let writer_cancel_bg = writer_cancel.clone();
        let writer_handle = tokio::spawn(async move {
            let _ = writer.run(writer_cancel_bg).await;
        });

        // Pre-seed a stale failing unenrolled target, a stale skipped target, and a prior sweep error.
        persist_nightly_target_run(
            &db,
            NightlyTargetRunUpdate {
                target_id: "removed-red".into(),
                repository: "example/removed".into(),
                branch: "main".into(),
                status: NightlyStatus::Failed,
                head: None,
                stages: vec!["flake-check".into()],
                failed_stage: Some("flake-check".into()),
                summary: Some("old red".into()),
                duration_ms: Some(10),
                log_path: None,
                now_unix: 100,
                now_iso: "2026-12-10T00:00:00+00:00".into(),
                interval_secs: 86_400,
            },
        )
        .await
        .unwrap();
        persist_nightly_no_scheduled_stages(&db, "removed-skip", 100, 86_400)
            .await
            .unwrap();
        persist_nightly_sweep_error(&db, 100, 86_400, "previous transient sweep error")
            .await
            .unwrap();

        let mut cfg: ControllerConfig = serde_json::from_value(json!({
            "state": state_dir,
            "owner": "example"
        }))
        .unwrap();
        cfg.repositories
            .insert("demo".to_owned(), bare.to_string_lossy().into_owned());

        let verifier = Arc::new(StubVerifier::new(StubMode::Error));
        let deps = NightlyRunnerDeps {
            config: Arc::new(cfg),
            db: Arc::new(db),
            verifier: verifier.clone(),
            git: GitOps::new(Arc::new(TokioCommandRunner)),
            runner: Arc::new(TokioCommandRunner),
            inputs_dir: Arc::from(inputs_dir.as_path()),
        };
        let registry = ProjectRegistry::from_toml_str(
            r#"version = 2

[targets.demo]
name = "Demo"
project = "LAB"
repository = "example/demo"
branch = "main"
deployment = "Manual merge and rollout."
"#,
        )
        .unwrap();

        // 1. Verifier error run: bundle is cleaned up, stale targets are pruned, prior sweep error
        //    is cleared, and `demo` gets persisted 5m backoff (NOT 24h suppression!).
        let (st_err, outcomes_err) =
            run_nightly_sweep(&deps, &registry, 86_400, CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(outcomes_err.len(), 1);
        assert!(matches!(
            outcomes_err[0],
            NightlyTargetRunOutcome::Error { .. }
        ));
        assert!(
            !st_err.targets.contains_key("removed-red"),
            "unenrolled red target must be pruned"
        );
        assert!(
            !st_err.skipped_next_check_unix.contains_key("removed-skip"),
            "unenrolled skipped target must be pruned"
        );
        assert_eq!(st_err.sweep_consecutive_errors, 0);
        let demo_err = st_err.targets.get("demo").unwrap();
        assert_eq!(demo_err.status, NightlyStatus::Error);
        assert_eq!(demo_err.consecutive_errors, 1);
        assert_eq!(
            demo_err.next_run_unix - demo_err.last_run_unix,
            NIGHTLY_ERROR_BACKOFF_SECS[0],
            "first verifier error must persist 300s backoff rather than 24h"
        );
        let remaining_bundles: Vec<_> = std::fs::read_dir(&inputs_dir)
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert!(
            remaining_bundles.is_empty(),
            "candidate bundle must be cleaned up on error: {remaining_bundles:?}"
        );

        // 2. Flip verifier to Pass and force due by calling `run_target_trigger_stages`:
        //    bundle cleaned up, `only_tiers = ["scheduled"]` phase is NOT recorded as skipped!
        *verifier.mode.lock().unwrap() = StubMode::Pass;
        let pass_outcome = run_target_trigger_stages(
            &deps,
            "demo",
            registry.targets.get("demo").unwrap(),
            "scheduled",
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(matches!(
            pass_outcome,
            NightlyTargetRunOutcome::Passed { .. }
        ));
        let remaining_after_pass: Vec<_> = std::fs::read_dir(&inputs_dir)
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert!(
            remaining_after_pass.is_empty(),
            "candidate bundle must be cleaned up on pass: {remaining_after_pass:?}"
        );
        let telemetry = deps
            .db
            .read_handle()
            .list_phase_telemetry(Some("demo"), None, None, 20)
            .await
            .unwrap();
        assert!(
            !telemetry.iter().any(|r| r.phase_name == "soak"
                && r.outcome == order_up_core::land_queue::PhaseTelemetryOutcome::Skipped),
            "scheduled-only phase must NOT be skipped during scheduled nightly run: {telemetry:?}"
        );

        writer_cancel.cancel();
        let _ = writer_handle.await;
    }

    #[tokio::test]
    async fn run_nightly_sweep_defers_cleanly_on_preemption_without_failing_target_and_resumes() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = r#"version = 2

[stages.nightly]
name = "Nightly"
trigger = ["scheduled"]
argv = ["true"]
"#;
        let bare = seed_bare_repo(dir.path(), manifest);
        let state_dir = dir.path().join("state");
        let inputs_dir = dir.path().join("inputs");
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&inputs_dir).unwrap();

        let db_path = state_dir.join("order-up.sqlite");
        let (db, writer) = OrderUpWriteDb::open(&db_path, 32, None).await.unwrap();
        let writer_cancel = CancellationToken::new();
        let writer_cancel_bg = writer_cancel.clone();
        let writer_handle = tokio::spawn(async move {
            let _ = writer.run(writer_cancel_bg).await;
        });

        // Pre-seed `alpha` as previously healthy and now due again.
        let now_unix = db.now().unix_timestamp();
        persist_nightly_target_run(
            &db,
            NightlyTargetRunUpdate {
                target_id: "alpha".into(),
                repository: "example/alpha".into(),
                branch: "main".into(),
                status: NightlyStatus::Passed,
                head: Some("1111111111111111111111111111111111111111".into()),
                stages: vec!["nightly".into()],
                failed_stage: None,
                summary: None,
                duration_ms: Some(120),
                log_path: None,
                now_unix: now_unix - 100_000,
                now_iso: "2026-12-20T00:00:00+00:00".into(),
                interval_secs: 86_400,
            },
        )
        .await
        .unwrap();

        let mut cfg: ControllerConfig = serde_json::from_value(json!({
            "state": state_dir,
            "owner": "example"
        }))
        .unwrap();
        cfg.repositories
            .insert("alpha".to_owned(), bare.to_string_lossy().into_owned());
        cfg.repositories
            .insert("beta".to_owned(), bare.to_string_lossy().into_owned());

        let verifier = Arc::new(StubVerifier::new(StubMode::PreemptTarget("alpha")));
        let deps = NightlyRunnerDeps {
            config: Arc::new(cfg),
            db: Arc::new(db),
            verifier: verifier.clone(),
            git: GitOps::new(Arc::new(TokioCommandRunner)),
            runner: Arc::new(TokioCommandRunner),
            inputs_dir: Arc::from(inputs_dir.as_path()),
        };
        let registry = ProjectRegistry::from_toml_str(
            r#"version = 2

[targets.alpha]
name = "Alpha"
project = "LAB"
repository = "example/alpha"
branch = "main"
deployment = "Manual merge and rollout."

[targets.beta]
name = "Beta"
project = "LAB"
repository = "example/beta"
branch = "main"
deployment = "Manual merge and rollout."
"#,
        )
        .unwrap();

        // 1. First preemption on `alpha` defers cleanly: stops the sweep without running `beta`,
        //    persists `resume_after_target = "alpha"`, preserves `alpha`'s prior Passed status
        //    (not red/Error), and leaves both targets due.
        let (st_deferred, outcomes_deferred) =
            run_nightly_sweep(&deps, &registry, 86_400, CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(outcomes_deferred.len(), 1);
        assert!(matches!(
            &outcomes_deferred[0],
            NightlyTargetRunOutcome::Deferred { target_id, reason, .. }
                if target_id == "alpha" && reason.contains("deploy")
        ));
        assert_eq!(st_deferred.resume_after_target.as_deref(), Some("alpha"));
        assert_eq!(
            verifier.requests.lock().unwrap().len(),
            1,
            "sweep must yield host rather than starting remaining targets immediately"
        );
        let alpha_after = st_deferred.targets.get("alpha").unwrap();
        assert_eq!(alpha_after.status, NightlyStatus::Passed);
        assert_eq!(alpha_after.consecutive_failures, 0);
        assert_eq!(alpha_after.consecutive_errors, 0);
        assert_eq!(alpha_after.total_failures, 0);
        assert!(st_deferred.is_target_due("alpha", deps.db.now().unix_timestamp(), 86_400));
        assert!(st_deferred.is_target_due("beta", deps.db.now().unix_timestamp(), 86_400));
        assert!(st_deferred.failing_targets().is_empty());

        // 2. Repeated preemption on `alpha`: next sweep rotates past `alpha`, so `beta` runs
        //    first and completes (`Passed`) before `alpha` is attempted and deferred again.
        let (st_rotated, outcomes_rotated) =
            run_nightly_sweep(&deps, &registry, 86_400, CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(outcomes_rotated.len(), 2);
        assert!(matches!(
            &outcomes_rotated[0],
            NightlyTargetRunOutcome::Passed { target_id, .. } if target_id == "beta"
        ));
        assert!(matches!(
            &outcomes_rotated[1],
            NightlyTargetRunOutcome::Deferred { target_id, .. } if target_id == "alpha"
        ));
        assert_eq!(
            st_rotated.targets.get("beta").unwrap().status,
            NightlyStatus::Passed
        );
        assert!(!st_rotated.is_target_due("beta", deps.db.now().unix_timestamp(), 86_400));
        assert!(st_rotated.is_target_due("alpha", deps.db.now().unix_timestamp(), 86_400));
        assert_eq!(st_rotated.resume_after_target.as_deref(), Some("alpha"));
        assert!(st_rotated.failing_targets().is_empty());

        // 3. Once host stays idle for `alpha`, the next sweep runs only due `alpha`, passes,
        //    and clears the rotation cursor.
        *verifier.mode.lock().unwrap() = StubMode::Pass;
        let (st_resumed, outcomes_resumed) =
            run_nightly_sweep(&deps, &registry, 86_400, CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(outcomes_resumed.len(), 1);
        assert!(matches!(
            &outcomes_resumed[0],
            NightlyTargetRunOutcome::Passed { target_id, .. } if target_id == "alpha"
        ));
        assert_eq!(
            st_resumed.targets.get("alpha").unwrap().status,
            NightlyStatus::Passed
        );
        assert_eq!(st_resumed.resume_after_target, None);
        assert!(!st_resumed.is_target_due("alpha", deps.db.now().unix_timestamp(), 86_400));
        assert!(!st_resumed.is_target_due("beta", deps.db.now().unix_timestamp(), 86_400));

        writer_cancel.cancel();
        let _ = writer_handle.await;
    }

    #[test]
    fn nightly_summary_includes_ui_fuzz_seed_and_shrunk_reproducer() {
        let shadow_ev = order_up_adapters::verifier::UiFuzzEvidence {
            passed: false,
            shadow: true,
            seed: 4242,
            spec: Some(".order-up/fuzz/spec.ts".to_owned()),
            invariants: vec!["no_uncaught_exceptions".to_owned()],
            steps_executed: 19,
            original_steps: Some(19),
            shrunk_steps: Some(2),
            shrunk: true,
            violated_properties: vec!["noUncaughtExceptions".to_owned()],
            reproducer: vec![
                order_up_adapters::verifier::UiFuzzTraceStep {
                    step: 0,
                    action: "InitialLoad".to_owned(),
                    url: Some("http://127.0.0.1:9301/".to_owned()),
                    violation: None,
                },
                order_up_adapters::verifier::UiFuzzTraceStep {
                    step: 1,
                    action: "Click(<button>)".to_owned(),
                    url: Some("http://127.0.0.1:9301/".to_owned()),
                    violation: Some("noUncaughtExceptions".to_owned()),
                },
            ],
        };
        let summary = format_ui_fuzz_nightly_summary(&shadow_ev);
        assert!(summary.contains("shadow violation"), "summary: {summary}");
        assert!(summary.contains("seed=4242"), "summary: {summary}");
        assert!(summary.contains("shrunk=19->2 steps"), "summary: {summary}");
        assert!(
            summary.contains("InitialLoad -> Click(<button>)"),
            "summary: {summary}"
        );
    }
}
