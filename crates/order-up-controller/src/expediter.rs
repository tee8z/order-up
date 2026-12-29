//! Controller-side Shadow Workstream Expediter loop and auto-rotating Paseo
//! `"Order Up Expediter"` thread manager.
//!
//! Zero-LLM spine when healthy:
//! - Classifies every open/active workstream run into [`ThreadDriveState`] from
//!   local SQLite state (runs, Land Queue, pending questions, cached PR CI &
//!   owner review observations, auto-revise cap ledger, `execution_hold`).
//! - Persists counts, tracked workstreams, and cooldown-deduplicated shadow
//!   proposals atomically into `settings["workstream_expediter"]` via a
//!   validated non-`Clone` sole-writer token.
//! - Manages one dedicated Paseo `"Order Up Expediter"` thread labeled
//!   `order-up.role=workstream-expediter`:
//!   - Verifies exact inspected agent identity, `order-up.role=workstream-expediter`,
//!     and absence of worker-owned labels before sending or archiving.
//!   - Requires confirmed `idle` status with no pending permissions (strict
//!     allowlist); defers on unknown/busy statuses and non-404 inspection errors.
//!   - Rechecks the old thread immediately before archiving so an owner turn
//!     that started during replacement launch is never archived.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Result;
use order_up_adapters::error::AdapterError;
use order_up_adapters::paseo::{
    AgentInspection, LaunchExpediterThreadRequest, Paseo, LABEL_HEAD, LABEL_REVIEW, LABEL_ROLE,
    LABEL_RUN, LABEL_SESSION, LABEL_WATCHER_RUN,
};
use order_up_core::expediter::{
    build_thread_digest, build_thread_handoff, evaluate_expediter_sweep, ExpediterConfig,
    ExpediterMode, ExpediterProposal, ExpediterState, ExpediterThreadState, ThreadRotationReason,
    EXPEDITER_PASEO_ROLE,
};
use order_up_db::{
    ExpediterSweepOutcome, OrderUpWriteDb, RecordExpediterSweepInput, RecordExpediterSweepRequest,
    RecordExpediterThreadInput, RecordExpediterThreadRequest,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::builder_watcher::{select_watcher_actor, watcher_cwd, BuilderWatcherConfig};
use crate::config::ControllerConfig;

const EXPEDITER_THREAD_TITLE: &str = "Order Up Expediter";

/// Canonical and legacy worker/session labels that disqualify an agent from
/// ever being treated as the dedicated Expediter thread, even if it also
/// carries `order-up.role=workstream-expediter`.
const WORKER_OWNED_LABELS: &[&str] = &[
    LABEL_RUN,
    "kitchen.run",
    LABEL_WATCHER_RUN,
    LABEL_SESSION,
    "kitchen.session",
    LABEL_REVIEW,
    "kitchen.review",
    LABEL_HEAD,
    "kitchen.head",
    "kitchen.role",
    "order-up.workstream",
    "order-up.attempt",
    "kitchen_run",
    "kitchen_watcher_run",
    "order_up_run",
    "order_up_session",
];

/// Outcome of one controller Workstream Expediter pass.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ExpediterPassReport {
    pub proposals_recorded: usize,
    pub thread_posted: bool,
    pub thread_rotated: bool,
}

pub(crate) fn effective_expediter_config(config: &ControllerConfig) -> ExpediterConfig {
    config.expediter.clone().unwrap_or_default()
}

fn is_owned_expediter_agent(insp: &AgentInspection, expected_id: Uuid) -> bool {
    if insp.id.trim() != expected_id.to_string() {
        return false;
    }
    if insp.is_order_up_worker() {
        return false;
    }
    if insp.labels.get(LABEL_ROLE).map(String::as_str) != Some(EXPEDITER_PASEO_ROLE) {
        return false;
    }
    if WORKER_OWNED_LABELS
        .iter()
        .any(|k| insp.labels.contains_key(*k))
    {
        return false;
    }
    true
}

fn is_confirmed_idle(insp: &AgentInspection) -> bool {
    !insp.archived
        && !insp.pending_permissions
        && insp.effective_status().trim().eq_ignore_ascii_case("idle")
}

fn is_explicit_gone(insp: &AgentInspection) -> bool {
    insp.archived
        || (!insp.pending_permissions && insp.status.trim().eq_ignore_ascii_case("closed"))
}

/// Runs one deterministic Shadow Expediter sweep and (when enabled, unheld, and
/// either new proposals fired or rotation is due) updates or auto-rotates the
/// dedicated Paseo `"Order Up Expediter"` thread.
pub(crate) async fn run_expediter_sweep(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
    now: OffsetDateTime,
) -> Result<ExpediterPassReport> {
    let cfg = effective_expediter_config(config);
    if cfg.mode == ExpediterMode::Off {
        return Ok(ExpediterPassReport::default());
    }
    cfg.validate()?;

    let now_unix = now.unix_timestamp();
    if now_unix <= 0 {
        return Ok(ExpediterPassReport::default());
    }

    let registry = config.load_registry();
    let inputs = db.read_handle().collect_expediter_inputs(&registry).await?;

    // Strictly decode raw JSON text (rejecting duplicate keys recursively); fail
    // closed on corrupt stored state rather than resetting cooldowns.
    let prev_state = match ExpediterState::try_parse_str(
        inputs.existing_state_raw_text.as_deref(),
        Some(&cfg),
    ) {
        Ok(state) => state,
        Err(_) => {
            tracing::warn!(
                diagnostic = order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE,
                "order-up expediter: skipping sweep fail-closed"
            );
            return Ok(ExpediterPassReport::default());
        }
    };

    let plan = evaluate_expediter_sweep(
        &inputs.run_inputs,
        &prev_state.cooldowns,
        &cfg,
        inputs.hold_active,
        now_unix,
    );

    let sweep_req = RecordExpediterSweepRequest::try_new(RecordExpediterSweepInput {
        config: cfg.clone(),
        plan,
        terminal_runs_count: inputs.terminal_runs_count,
        now_unix,
    })?;

    let recorded = match db.record_expediter_sweep(sweep_req).await? {
        ExpediterSweepOutcome::Recorded(rec) => rec,
        ExpediterSweepOutcome::LedgerUnreadable(_) => {
            tracing::warn!(
                diagnostic = order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE,
                "order-up expediter: skipping write-tx sweep fail-closed"
            );
            return Ok(ExpediterPassReport::default());
        }
    };

    let mut report = ExpediterPassReport {
        proposals_recorded: recorded.new_proposals.len(),
        thread_posted: false,
        thread_rotated: false,
    };

    // Gate Paseo synchronization on the sole-writer transaction's authoritative
    // `hold_active` decision (not the pre-transaction snapshot).
    if cfg.paseo_thread_enabled && !recorded.hold_active {
        if let Err(err) = sync_expediter_paseo_thread(
            db,
            paseo,
            config,
            &cfg,
            &recorded.state,
            &recorded.new_proposals,
            now_unix,
            &mut report,
        )
        .await
        {
            let sanitized = order_up_core::land_queue::scrub_secrets(&err.to_string());
            tracing::warn!(
                error = %sanitized,
                "order-up expediter: failed to sync Paseo Expediter thread"
            );
        }
    }

    Ok(report)
}

#[allow(clippy::too_many_arguments)]
async fn sync_expediter_paseo_thread(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
    cfg: &ExpediterConfig,
    state: &ExpediterState,
    new_proposals: &[ExpediterProposal],
    now_unix: i64,
    report: &mut ExpediterPassReport,
) -> Result<()> {
    let existing = state.thread.as_ref();
    let rotation_due = existing.and_then(|th| th.needs_rotation(cfg, now_unix));

    // Zero Paseo calls / zero LLM tokens when nothing new fired and no rotation is due.
    if new_proposals.is_empty() && rotation_due.is_none() {
        return Ok(());
    }

    struct ThreadPostPlan {
        agent_uuid: Uuid,
        thread: ExpediterThreadState,
    }

    struct ThreadRotatePlan {
        archive_old: Option<Uuid>,
        prior_rotations: u32,
        reason: Option<ThreadRotationReason>,
    }

    enum ThreadAction {
        Defer,
        PostToLive(Box<ThreadPostPlan>),
        Rotate(ThreadRotatePlan),
    }

    let action = match existing {
        None => ThreadAction::Rotate(ThreadRotatePlan {
            archive_old: None,
            prior_rotations: 0,
            reason: None,
        }),
        Some(th) => match Uuid::parse_str(&th.agent_id) {
            Err(_) => {
                tracing::warn!(
                    "order-up expediter: stored thread agent_id is not a valid UUID; deferring fail-closed"
                );
                ThreadAction::Defer
            }
            Ok(agent_uuid) => match paseo.inspect_expediter_agent(agent_uuid).await {
                Ok(insp) => {
                    if !is_owned_expediter_agent(&insp, agent_uuid) {
                        tracing::warn!(
                            stored_id = %agent_uuid,
                            "order-up expediter: stored thread does not match owned Expediter role; refusing to message or archive"
                        );
                        ThreadAction::Defer
                    } else if is_explicit_gone(&insp) {
                        ThreadAction::Rotate(ThreadRotatePlan {
                            archive_old: None,
                            prior_rotations: th.rotations,
                            reason: rotation_due,
                        })
                    } else if !is_confirmed_idle(&insp) {
                        let status = order_up_core::land_queue::scrub_secrets(&insp.status);
                        tracing::debug!(
                            agent_id = %agent_uuid,
                            %status,
                            pending_permissions = insp.pending_permissions,
                            "order-up expediter: Expediter thread is not confirmed idle; deferring update/rotation"
                        );
                        ThreadAction::Defer
                    } else if let Some(reason) = rotation_due {
                        ThreadAction::Rotate(ThreadRotatePlan {
                            archive_old: Some(agent_uuid),
                            prior_rotations: th.rotations,
                            reason: Some(reason),
                        })
                    } else {
                        ThreadAction::PostToLive(Box::new(ThreadPostPlan {
                            agent_uuid,
                            thread: th.clone(),
                        }))
                    }
                }
                Err(AdapterError::Refused {
                    status: Some(404), ..
                }) => ThreadAction::Rotate(ThreadRotatePlan {
                    archive_old: None,
                    prior_rotations: th.rotations,
                    reason: rotation_due,
                }),
                Err(err) => {
                    let sanitized = order_up_core::land_queue::scrub_secrets(&err.to_string());
                    tracing::warn!(
                        agent_id = %agent_uuid,
                        error = %sanitized,
                        "order-up expediter: inspect_agent failed; deferring rotation/post fail-closed"
                    );
                    ThreadAction::Defer
                }
            },
        },
    };

    match action {
        ThreadAction::Defer => Ok(()),
        ThreadAction::PostToLive(mut post) => {
            if new_proposals.is_empty() {
                return Ok(());
            }
            let digest = build_thread_digest(state, new_proposals, now_unix);
            paseo.send_agent(post.agent_uuid, &digest).await?;
            post.thread.turn_count = post.thread.turn_count.saturating_add(1);
            post.thread.last_posted_at = now_unix;
            let req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                thread: post.thread,
            })?;
            let _ = db.record_expediter_thread(req).await?;
            report.thread_posted = true;
            Ok(())
        }
        ThreadAction::Rotate(plan) => {
            let (provider, model, mode, cwd) = resolve_expediter_actor(db, paseo, config).await?;
            let prompt = build_thread_handoff(state, plan.reason, new_proposals, now_unix);
            let new_agent_id = paseo
                .launch_expediter_thread(&LaunchExpediterThreadRequest {
                    provider,
                    model,
                    mode,
                    cwd,
                    title: EXPEDITER_THREAD_TITLE.to_owned(),
                    prompt,
                })
                .await?;
            // Recheck the old agent right before archiving so an owner turn
            // that started during provider resolution/launch is never archived.
            if let Some(old_id) = plan.archive_old {
                match paseo.inspect_expediter_agent(old_id).await {
                    Ok(recheck)
                        if is_owned_expediter_agent(&recheck, old_id)
                            && is_confirmed_idle(&recheck) =>
                    {
                        if let Err(err) = paseo.archive_agent(old_id).await {
                            let sanitized =
                                order_up_core::land_queue::scrub_secrets(&err.to_string());
                            tracing::warn!(
                                old_agent_id = %old_id,
                                error = %sanitized,
                                "order-up expediter: failed to archive rotated Expediter thread"
                            );
                        }
                    }
                    Ok(recheck) => {
                        let status = order_up_core::land_queue::scrub_secrets(&recheck.status);
                        tracing::warn!(
                            old_agent_id = %old_id,
                            %status,
                            pending_permissions = recheck.pending_permissions,
                            "order-up expediter: skipping archive because old thread is no longer confirmed idle owned Expediter"
                        );
                    }
                    Err(err) => {
                        let sanitized = order_up_core::land_queue::scrub_secrets(&err.to_string());
                        tracing::warn!(
                            old_agent_id = %old_id,
                            error = %sanitized,
                            "order-up expediter: skipping archive because pre-archive inspect failed"
                        );
                    }
                }
            }
            let rotated = existing.is_some();
            let thread = ExpediterThreadState {
                agent_id: new_agent_id.to_string(),
                created_at: now_unix,
                turn_count: 1,
                last_posted_at: now_unix,
                rotations: if rotated {
                    plan.prior_rotations.saturating_add(1)
                } else {
                    plan.prior_rotations
                },
                last_rotated_at: rotated.then_some(now_unix),
            };
            let req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                thread,
            })?;
            let _ = db.record_expediter_thread(req).await?;
            report.thread_posted = true;
            report.thread_rotated = rotated;
            Ok(())
        }
    }
}

async fn resolve_expediter_actor(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
) -> Result<(String, String, String, std::path::PathBuf)> {
    let policy = config.load_agent_policy();
    let stored_agents = db.setting_value("agents").await.ok().flatten();
    let prefs = policy.effective_preferences(stored_agents.as_ref());
    let live_providers = paseo.providers().await.unwrap_or_default();
    let watcher_cfg = BuilderWatcherConfig::default();
    let (provider, model, mode) = select_watcher_actor(
        &watcher_cfg,
        &policy,
        &prefs,
        &live_providers,
        &BTreeMap::new(),
    )?;
    let cwd = watcher_cwd(
        &config.state,
        &provider,
        Path::new(crate::advisor::DEFAULT_COOK_WORK_ROOT),
    )?;
    Ok((provider, model, mode, cwd))
}
