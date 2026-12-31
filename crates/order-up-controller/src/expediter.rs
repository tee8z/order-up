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
//!     and absence of worker-owned labels before sending or rotating.
//!   - Requires confirmed `idle` status with no pending permissions (strict
//!     allowlist); defers on unknown/busy statuses and non-404 inspection errors.
//!   - Retains the prior dedicated Expediter thread on rotation without calling
//!     unconditional `archive_agent` (avoiding the inspect-then-archive race on
//!     stock Paseo) and advances the durable thread ledger once via compare-and-swap
//!     after a successful replacement launch.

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
    ExpectedExpediterLedger, ExpediterSweepOutcome, OrderUpWriteDb, RecordExpediterSweepInput,
    RecordExpediterSweepRequest, RecordExpediterThreadInput, RecordExpediterThreadRequest,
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
    !insp.pending_permissions
        && (insp.archived || insp.status.trim().eq_ignore_ascii_case("closed"))
}

/// Runs one deterministic Shadow Expediter sweep and (when enabled, unheld, and
/// either new proposals fired or rotation is due) updates or auto-rotates the
/// dedicated Paseo `"Order Up Expediter"` thread.
pub(crate) async fn run_expediter_sweep(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    controller: &crate::controller::Controller,
    now: OffsetDateTime,
) -> Result<ExpediterPassReport> {
    let config = controller.config();
    let cfg = effective_expediter_config(config);
    if cfg.mode == ExpediterMode::Off {
        return Ok(ExpediterPassReport::default());
    }
    cfg.validate()?;

    let now_unix = now.unix_timestamp();
    if now_unix <= 0 {
        return Ok(ExpediterPassReport::default());
    }
    let now_nanos = now.unix_timestamp_nanos();

    let registry = config.load_registry();
    let pass_heads = controller.expediter_pass_heads().await?;
    let mut inputs = db.read_handle().collect_expediter_inputs(&registry).await?;
    for input in &mut inputs.run_inputs {
        input.include_pass(pass_heads.get(&input.run_id));
    }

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
        now,
    );

    let sweep_req = RecordExpediterSweepRequest::try_new_at_nanos(
        RecordExpediterSweepInput {
            config: cfg.clone(),
            plan,
            terminal_runs_count: inputs.terminal_runs_count,
            now_unix,
            target_policies: order_up_core::expediter::ExpediterTargetPolicy::map_from_registry(
                &registry,
            ),
        },
        now_nanos,
    )?;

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
        prior_thread: ExpediterThreadState,
    }

    struct ThreadRotatePlan {
        prior_thread: Option<ExpediterThreadState>,
        retained_prior: Option<Uuid>,
        reason: Option<ThreadRotationReason>,
    }

    enum ThreadAction {
        Defer,
        PostToLive(Box<ThreadPostPlan>),
        Rotate(Box<ThreadRotatePlan>),
    }

    let action = match existing {
        None => ThreadAction::Rotate(Box::new(ThreadRotatePlan {
            prior_thread: None,
            retained_prior: None,
            reason: None,
        })),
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
                            "order-up expediter: stored thread does not match owned Expediter role; refusing to message or rotate"
                        );
                        ThreadAction::Defer
                    } else if is_explicit_gone(&insp) {
                        ThreadAction::Rotate(Box::new(ThreadRotatePlan {
                            prior_thread: Some(th.clone()),
                            retained_prior: None,
                            reason: rotation_due,
                        }))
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
                        ThreadAction::Rotate(Box::new(ThreadRotatePlan {
                            prior_thread: Some(th.clone()),
                            retained_prior: Some(agent_uuid),
                            reason: Some(reason),
                        }))
                    } else {
                        ThreadAction::PostToLive(Box::new(ThreadPostPlan {
                            agent_uuid,
                            prior_thread: th.clone(),
                        }))
                    }
                }
                Err(AdapterError::Refused {
                    status: Some(404), ..
                }) => ThreadAction::Rotate(Box::new(ThreadRotatePlan {
                    prior_thread: Some(th.clone()),
                    retained_prior: None,
                    reason: rotation_due,
                })),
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
        ThreadAction::PostToLive(post) => {
            if new_proposals.is_empty() {
                return Ok(());
            }
            let next_turn = post.prior_thread.turn_count.checked_add(1).ok_or_else(|| {
                anyhow::anyhow!("expediter thread turn_count saturated; refusing in-place post")
            })?;
            let mut updated_thread = post.prior_thread.clone();
            updated_thread.turn_count = next_turn;
            updated_thread.last_posted_at = now_unix;
            // Validate transition invariants (monotonic timestamps, checked counter)
            // before sending a turn to Paseo.
            let req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(Some(post.prior_thread)),
                thread: updated_thread,
            })?;
            let digest = build_thread_digest(state, new_proposals, now_unix);
            paseo.send_agent(post.agent_uuid, &digest).await?;
            let _ = db.record_expediter_thread(req).await?;
            report.thread_posted = true;
            Ok(())
        }
        ThreadAction::Rotate(plan) => {
            // Validate rotation counter and monotonic timestamp BEFORE launching a
            // replacement agent in Paseo so an unrecordable transition never spawns a thread.
            let (rotated, rotations, last_rotated_at) = match &plan.prior_thread {
                Some(prior) => {
                    let next_rotations = prior.rotations.checked_add(1).ok_or_else(|| {
                        anyhow::anyhow!(
                            "expediter thread rotations counter saturated; refusing rotation"
                        )
                    })?;
                    if now_unix < prior.last_posted_at {
                        anyhow::bail!(
                            "expediter sweep clock predates prior thread last_posted_at; refusing rotation"
                        );
                    }
                    (true, next_rotations, Some(now_unix))
                }
                None => (false, 0, None),
            };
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
            if plan
                .prior_thread
                .as_ref()
                .and_then(|prior| Uuid::parse_str(&prior.agent_id).ok())
                == Some(new_agent_id)
            {
                anyhow::bail!(
                    "replacement Expediter thread returned the prior agent_id; refusing to advance ledger"
                );
            }
            // Retain the prior dedicated Expediter thread without calling unconditional
            // `paseo.archive_agent`: stock Paseo lacks an atomic conditional idle-archive
            // check, so inspect-then-archive can race with an intervening owner turn.
            if let Some(old_id) = plan.retained_prior {
                tracing::debug!(
                    old_agent_id = %old_id,
                    new_agent_id = %new_agent_id,
                    "order-up expediter: retaining prior Expediter thread after rotation"
                );
            }
            let thread = ExpediterThreadState {
                agent_id: new_agent_id.to_string(),
                created_at: now_unix,
                turn_count: 1,
                last_posted_at: now_unix,
                rotations,
                last_rotated_at,
            };
            let req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
                config: cfg.clone(),
                expected_ledger: ExpectedExpediterLedger::Existing(plan.prior_thread),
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
