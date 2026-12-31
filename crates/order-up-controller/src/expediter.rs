//! Controller-side Shadow Workstream Expediter loop and persistent Paseo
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
//!     and absence of worker-owned labels before sending.
//!   - Reuses the stored ID for idle or persistence-capable closed threads.
//!   - Requires a durable first-launch reservation. Ambiguity blocks replacement.
//!   - Requires permission-safe dispatch for follow-ups. Never archives.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Result;
use order_up_adapters::paseo::{
    AgentInspection, ExpediterDelivery, LaunchExpediterThreadRequest, Paseo, LABEL_HEAD,
    LABEL_REVIEW, LABEL_ROLE, LABEL_RUN, LABEL_SESSION, LABEL_WATCHER_RUN,
};
use order_up_core::expediter::{
    build_thread_digest, build_thread_handoff, evaluate_expediter_sweep, ExpediterConfig,
    ExpediterMode, ExpediterState, EXPEDITER_PASEO_ROLE,
};
use order_up_db::{
    ExpectedExpediterLedger, ExpediterDispatch, ExpediterSweepOutcome, ExpediterSweepRecorded,
    OrderUpWriteDb, RecordExpediterSweepInput, RecordExpediterSweepRequest,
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
}

pub(crate) fn effective_expediter_config(config: &ControllerConfig) -> ExpediterConfig {
    config.expediter.clone().unwrap_or_default()
}

fn is_owned_expediter_agent(insp: &AgentInspection, expected_id: Uuid) -> bool {
    if expected_id.is_nil() || insp.id != expected_id.to_string() {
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

/// Runs one deterministic Shadow sweep and posts only newly accepted proposals.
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
            observed_thread: prev_state.thread,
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
        ExpediterSweepOutcome::ThreadChanged => {
            tracing::warn!("order-up expediter: thread changed during sweep, deferring");
            return Ok(ExpediterPassReport::default());
        }
        ExpediterSweepOutcome::LedgerUnreadable(_) => {
            tracing::warn!(
                diagnostic = order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE,
                "order-up expediter: skipping write-tx sweep fail-closed"
            );
            return Ok(ExpediterPassReport::default());
        }
    };

    // Use the sole-writer transaction's hold decision and cooldown-filtered proposals.
    if cfg.paseo_thread_enabled && !recorded.hold_active && !recorded.new_proposals.is_empty() {
        if let Err(err) = sync_expediter_paseo_thread(db, paseo, config, &recorded, now_unix).await
        {
            let sanitized = order_up_core::land_queue::scrub_secrets(&err.to_string());
            tracing::warn!(
                error = %sanitized,
                "order-up expediter: failed to sync Paseo Expediter thread"
            );
        }
    }

    Ok(ExpediterPassReport {
        proposals_recorded: recorded.new_proposals.len(),
    })
}

async fn sync_expediter_paseo_thread(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
    recorded: &ExpediterSweepRecorded,
    now_unix: i64,
) -> Result<()> {
    let state = &recorded.state;
    let proposals = &recorded.new_proposals;
    // Legacy turn/age thresholds never authorize launching a second thread.
    let req = if let Some(prior) = &state.thread {
        let id = Uuid::parse_str(&prior.agent_id)?;
        // Check the monotonic transition before sending. Commit only after safe dispatch.
        let mut thread = prior.clone();
        thread.turn_count = prior.turn_count.checked_add(1).ok_or_else(|| {
            anyhow::anyhow!("expediter thread turn_count saturated; refusing in-place post")
        })?;
        thread.last_posted_at = now_unix;
        let req = RecordExpediterThreadRequest::try_new(RecordExpediterThreadInput {
            config: state.config.clone(),
            expected_ledger: ExpectedExpediterLedger::Existing(Some(prior.clone())),
            thread,
        })?;
        let digest = build_thread_digest(state, proposals, now_unix);
        let inspection = paseo.inspect_expediter_agent(id).await?;
        let agent = &inspection.agent;
        if !is_owned_expediter_agent(agent, id) || agent.archived || agent.pending_permissions {
            return Ok(());
        }
        let status = agent.status.trim();
        if !(status.eq_ignore_ascii_case("idle")
            || (status.eq_ignore_ascii_case("closed") && inspection.supports_session_persistence))
        {
            return Ok(());
        }

        // The last local transaction checks the inspected target against the current
        // durable binding, sweep and hold. The adapter must protect later permission and turn changes.
        if !matches!(db.prepare_expediter_dispatch(state.clone()).await?,
            ExpediterDispatch::Send(target) if target == id)
        {
            return Ok(());
        }
        match paseo.deliver_expediter_digest(id, &digest).await? {
            ExpediterDelivery::Dispatched(target) if target == id => {}
            ExpediterDelivery::Dispatched(_) => {
                anyhow::bail!("Expediter dispatch returned a different thread");
            }
            ExpediterDelivery::Deferred => {
                tracing::warn!("order-up expediter: automatic digest deferred, permission-safe dispatch unavailable");
                return Ok(());
            }
        }
        req
    } else {
        let (provider, model, mode, cwd) = resolve_expediter_actor(db, paseo, config).await?;
        let prompt = build_thread_handoff(state, None, proposals, now_unix);
        let ExpediterDispatch::Launch(reservation) =
            db.prepare_expediter_dispatch(state.clone()).await?
        else {
            return Ok(());
        };
        let id = paseo
            .launch_expediter_thread(&LaunchExpediterThreadRequest {
                attempt: reservation.attempt(),
                provider,
                model,
                mode,
                cwd,
                title: EXPEDITER_THREAD_TITLE.to_owned(),
                prompt,
            })
            .await?;
        reservation.confirm(id)?
    };
    db.record_expediter_thread(req).await?;
    Ok(())
}

async fn resolve_expediter_actor(
    db: &OrderUpWriteDb,
    paseo: &dyn Paseo,
    config: &ControllerConfig,
) -> Result<(String, String, String, std::path::PathBuf)> {
    let policy = config.load_agent_policy();
    let stored_agents = db.setting_value("agents").await?;
    let prefs = policy.effective_preferences(stored_agents.as_ref());
    let live_providers = paseo.providers().await?;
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
