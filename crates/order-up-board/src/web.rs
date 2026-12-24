//! The read-only HTTP surface: the page, its polled fragment, JSON for the Paseo row, and
//! two embedded assets. There is no route that changes anything.

use crate::board::{
    build, Board, Finished, GateItemState, Item, Layout, Live, Phase, PhaseState, RepeatFailure,
    RunningGateItem, SignalState, WaitingGateItem, WitnessAlert, WorkAgent, WorkUnit,
};
use crate::health::{self, HealthReport};
use crate::render;
use crate::source::{
    default_priority, read_cgroup_memory, read_events, read_events_days, read_ledger,
    read_paseo_agents, read_paseo_server_id, Host, Ledger,
};
use crate::units::Units;
use axum::extract::{Query, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use order_up_core::builder::{
    Activity, BuilderCapacity, BuilderWorker, Coverage, Origin, RemoteBuilder,
};
use order_up_core::capacity::{
    CapacityBackend, CapacityLimits, CapacityScope, CapacityUsage, CapacityVerdict, CapacityView,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch, Notify, Semaphore};
use tokio_stream::wrappers::ReceiverStream;

/// htmx 4.0.0, the file Demo vendors (`assets/htmx/README.md` gives its source and hash).
pub const HTMX: &[u8] = include_bytes!("../assets/htmx/htmx-4.0.0.min.js");
pub const LIVE_SSE_JS: &[u8] = include_bytes!("../assets/live-sse.js");
pub const CSS: &[u8] = include_bytes!("../assets/board.css");
const MAX_SSE_CLIENTS: usize = 32;
const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
/// Same-origin script, style and requests only; no inline code, no HTTP(S) frames (only `paseo:` launch), no forms.
pub const CSP: &str =
    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; \
    img-src 'self'; frame-src paseo:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

pub struct Config {
    pub home: PathBuf,
    pub policy: PathBuf,
    pub units: Units,
    /// A fixed host shape, for tests. Otherwise read from `/proc` on each request.
    pub host: Option<Host>,
    /// A fixed time, for tests.
    pub now: Option<f64>,
    /// Host names the board answers to besides loopback, such as its tunnel name.
    pub allowed_hosts: Vec<String>,
    /// Optional Paseo web base URL (e.g. `https://paseo.example.test`) for direct thread links.
    pub paseo_url: Option<String>,
    /// Optional cgroup v2 directory for `paseo.service` memory readings.
    pub paseo_cgroup: Option<PathBuf>,
}

#[derive(Clone)]
struct WebState {
    config: Arc<Config>,
    sse_permits: Arc<Semaphore>,
    sampler: Arc<BoardSampler>,
    shutdown: Option<watch::Receiver<()>>,
}

pub fn router(config: Arc<Config>) -> Router {
    build_router(config, None)
}

/// Stop live event producers when the corresponding watch sender is dropped.
pub fn router_with_shutdown(config: Arc<Config>, shutdown: watch::Receiver<()>) -> Router {
    build_router(config, Some(shutdown))
}

fn build_router(config: Arc<Config>, shutdown: Option<watch::Receiver<()>>) -> Router {
    let state = WebState {
        config: config.clone(),
        sse_permits: Arc::new(Semaphore::new(MAX_SSE_CLIENTS)),
        sampler: BoardSampler::new(config.clone(), shutdown.clone()),
        shutdown,
    };
    Router::new()
        .route("/", get(page))
        .route("/board", get(fragment))
        .route("/events", get(events))
        .route("/api/board.json", get(json))
        .route("/api/health.json", get(health_json))
        .route("/api/events", get(api_events))
        .route("/assets/board.css", get(css))
        .route("/assets/htmx-4.0.0.min.js", get(htmx))
        .route("/assets/live-sse.js", get(live_sse))
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        .layer(middleware::from_fn_with_state(config, known_host))
        .with_state(state)
}

fn spawn_until_shutdown(
    shutdown: Option<watch::Receiver<()>>,
    work: impl Future<Output = ()> + Send + 'static,
) {
    tokio::spawn(async move {
        if let Some(mut shutdown) = shutdown {
            let closed = async move { while shutdown.changed().await.is_ok() {} };
            tokio::select! {
                biased;
                _ = closed => {}
                _ = work => {}
            }
        } else {
            work.await;
        }
    });
}

/// Refuse a request for any other host name. A page that DNS rebinding points at the board
/// sends its own host name, so a browser on this machine cannot read the board for it.
async fn known_host(State(config): State<Arc<Config>>, request: Request, next: Next) -> Response {
    let known = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(host_name)
        .is_some_and(|name| {
            loopback_name(name)
                || config
                    .allowed_hosts
                    .iter()
                    .any(|allowed| allowed.eq_ignore_ascii_case(name))
        });
    if known {
        next.run(request).await
    } else {
        (StatusCode::MISDIRECTED_REQUEST, "unknown host name\n").into_response()
    }
}

/// The name part of a `Host` header: `[::1]:8740` gives `[::1]`, `localhost:8740` gives `localhost`.
pub fn host_name(value: &str) -> &str {
    let value = value.trim();
    if value.starts_with('[') {
        return value.split_inclusive(']').next().unwrap_or(value);
    }
    match value.rsplit_once(':') {
        Some((name, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => value,
    }
}

fn loopback_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("localhost")
        || name
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Read the ledger, the history, Paseo agents and live units, and arrange them.
pub async fn snapshot(config: &Config) -> Board {
    snapshot_with_capacity(config, None).await
}

/// Like [`snapshot`], but accepts an optional remote [`CapacityView`].
///
/// When a remote `CapacityView` is supplied (or `config.units` is [`Units::Remote`]),
/// `/proc` host probing (`Host::read`) is skipped so the board reflects only the
/// shared capacity view instead of the controller pod's local CPU/RAM.
pub async fn snapshot_with_capacity(config: &Config, capacity: Option<CapacityView>) -> Board {
    let now = config.now.unwrap_or_else(unix_now);
    let is_remote = capacity.is_some() || matches!(config.units, Units::Remote);
    let (home, policy, paseo_cgroup, agents_cgroup) = (
        config.home.clone(),
        config.policy.clone(),
        config.paseo_cgroup.clone(),
        config.units.agents_cgroup(),
    );
    let (ledger, events, priority, agents, paseo_server_id, paseo_memory, agents_memory) =
        tokio::task::spawn_blocking(move || {
            let priority = std::fs::read_to_string(&policy)
                .map(|text| default_priority(&text))
                .unwrap_or(0);
            let agents = read_paseo_agents(&home);
            let server_id = read_paseo_server_id(&home);
            let paseo_memory = paseo_cgroup.as_deref().and_then(read_cgroup_memory);
            let agents_memory = agents_cgroup.as_deref().and_then(read_cgroup_memory);
            (
                read_ledger(&home),
                read_events(&home, now),
                priority,
                agents,
                server_id,
                paseo_memory,
                agents_memory,
            )
        })
        .await
        .unwrap_or_else(|_| {
            (
                Ledger::default(),
                Vec::new(),
                0,
                Vec::new(),
                None,
                None,
                None,
            )
        });
    let owners: Vec<String> = ledger
        .claims
        .iter()
        .chain(&ledger.tickets)
        .filter_map(|entry| entry.record.owner.clone())
        .collect();
    let states = config.units.states(&owners).await;
    let mut memory_gb = HashMap::new();
    for owner in ledger
        .claims
        .iter()
        .filter_map(|entry| entry.record.owner.as_ref())
    {
        // Without systemd's answer the bound command unit is unknown, and the owner unit
        // alone (64 MiB at most) would show a busy gate as nearly idle. Show nothing then.
        let Some(state) = states.get(owner) else {
            continue;
        };
        let readings: Vec<u64> = std::iter::once(owner)
            .chain(&state.bound_by)
            .filter_map(|unit| config.units.memory_bytes(unit))
            .collect();
        if !readings.is_empty() {
            let bytes = readings
                .iter()
                .fold(0, |total: u64, reading| total.saturating_add(*reading));
            memory_gb.insert(owner.clone(), bytes as f64 / GIB);
        }
    }
    let host = if is_remote {
        config.host.unwrap_or(Host {
            cores: 0,
            mem_total_gb: 0,
        })
    } else {
        config.host.unwrap_or_else(Host::read)
    };
    let effective_capacity = if is_remote {
        Some(capacity.unwrap_or_else(|| {
            CapacityView::unknown(
                CapacityBackend::KubernetesClaims,
                "remote",
                CapacityScope::Verification,
                now as i64,
                "no cluster capacity view supplied",
            )
        }))
    } else {
        None
    };
    build(
        &ledger,
        &events,
        &Live {
            states,
            memory_gb,
            agents,
            paseo_url: config.paseo_url.clone(),
            paseo_server_id,
            paseo_memory,
            agents_memory,
            capacity: effective_capacity,
        },
        host,
        priority,
        now,
    )
}

fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64())
        .unwrap_or(0.0)
}

async fn page(State(state): State<WebState>) -> Response {
    guarded(render::page(&snapshot(&state.config).await).into_response())
}

async fn fragment(State(state): State<WebState>) -> Response {
    guarded(render::fragment(&snapshot(&state.config).await).into_response())
}

#[derive(Debug, Default, serde::Deserialize)]
pub struct HealthQuery {
    pub hours: Option<u32>,
}

/// Read multi-day gate history, active pool ledger, and Paseo agents for kitchen health diagnostics.
pub async fn health_snapshot(config: &Config, hours: Option<u32>) -> HealthReport {
    let window_hours = health::normalize_window_hours(hours);
    let days = health::history_days_for_window(window_hours);
    let now = config.now.unwrap_or_else(unix_now);
    let home = config.home.clone();
    let (ledger, events, agents, server_id) = tokio::task::spawn_blocking(move || {
        (
            read_ledger(&home),
            read_events_days(&home, now, days),
            read_paseo_agents(&home),
            read_paseo_server_id(&home),
        )
    })
    .await
    .unwrap_or_else(|_| (Ledger::default(), Vec::new(), Vec::new(), None));
    health::build(
        &events,
        &ledger,
        &agents,
        now,
        window_hours,
        config.paseo_url.as_deref(),
        server_id.as_deref(),
    )
}

async fn json(State(state): State<WebState>) -> Response {
    guarded(Json(snapshot(&state.config).await).into_response())
}

async fn health_json(State(state): State<WebState>, Query(query): Query<HealthQuery>) -> Response {
    guarded(Json(health_snapshot(&state.config, query.hours).await).into_response())
}

fn quantized_minutes(v: f64) -> f64 {
    v.floor()
}

fn quantized_gb(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

fn hash_u8(h: &mut Sha256, v: u8) {
    h.update([v]);
}

fn hash_bool(h: &mut Sha256, v: bool) {
    hash_u8(h, u8::from(v));
}

fn hash_u32(h: &mut Sha256, v: u32) {
    h.update(v.to_le_bytes());
}

fn hash_u64(h: &mut Sha256, v: u64) {
    h.update(v.to_le_bytes());
}

fn hash_i64(h: &mut Sha256, v: i64) {
    h.update(v.to_le_bytes());
}

fn hash_usize(h: &mut Sha256, v: usize) {
    hash_u64(h, v as u64);
}

fn hash_f64(h: &mut Sha256, v: f64) {
    let bits = if v == 0.0 {
        0.0_f64.to_bits()
    } else if v.is_nan() {
        f64::NAN.to_bits()
    } else {
        v.to_bits()
    };
    h.update(bits.to_le_bytes());
}

fn hash_str(h: &mut Sha256, s: &str) {
    hash_u64(h, s.len() as u64);
    h.update(s.as_bytes());
}

fn hash_opt<T>(h: &mut Sha256, opt: &Option<T>, f: impl FnOnce(&mut Sha256, &T)) {
    match opt {
        None => hash_u8(h, 0),
        Some(v) => {
            hash_u8(h, 1);
            f(h, v);
        }
    }
}

fn hash_opt_str(h: &mut Sha256, opt: &Option<String>) {
    hash_opt(h, opt, |h, s| hash_str(h, s));
}

fn hash_opt_f64(h: &mut Sha256, opt: Option<f64>) {
    match opt {
        None => hash_u8(h, 0),
        Some(v) => {
            hash_u8(h, 1);
            hash_f64(h, v);
        }
    }
}

fn hash_opt_minutes(h: &mut Sha256, opt: Option<f64>) {
    hash_opt_f64(h, opt.map(quantized_minutes));
}

fn hash_opt_gb(h: &mut Sha256, opt: Option<f64>) {
    hash_opt_f64(h, opt.map(quantized_gb));
}

fn hash_signal(h: &mut Sha256, sig: SignalState) {
    hash_u8(
        h,
        match sig {
            SignalState::Stopped => 0,
            SignalState::Decision => 1,
            SignalState::Moving => 2,
            SignalState::Waiting => 3,
            SignalState::Idle => 4,
        },
    );
}

fn hash_phase(h: &mut Sha256, phase: &Phase) {
    let Phase {
        title,
        state,
        queued_minutes,
        ran_minutes,
    } = phase;
    hash_str(h, title);
    hash_u8(
        h,
        match state {
            PhaseState::Done => 0,
            PhaseState::Failed => 1,
            PhaseState::Stopped => 2,
            PhaseState::Running => 3,
            PhaseState::Waiting => 4,
        },
    );
    hash_opt_minutes(h, *queued_minutes);
    hash_opt_minutes(h, *ran_minutes);
}

fn hash_work_agent(h: &mut Sha256, agent: &WorkAgent) {
    let WorkAgent {
        id,
        provider,
        model,
        role,
        status,
        requires_attention,
        attention_reason,
        kitchen_run,
        activity_minutes,
        paseo_url,
        paseo_app_url,
    } = agent;
    hash_str(h, id);
    hash_opt_str(h, provider);
    hash_opt_str(h, model);
    hash_opt_str(h, role);
    hash_str(h, status);
    hash_bool(h, *requires_attention);
    hash_opt_str(h, attention_reason);
    hash_opt_str(h, kitchen_run);
    hash_opt_minutes(h, *activity_minutes);
    hash_opt_str(h, paseo_url);
    hash_opt_str(h, paseo_app_url);
}

fn hash_work_unit(h: &mut Sha256, unit: &WorkUnit) {
    let WorkUnit {
        key,
        issue_ref,
        project,
        title,
        place,
        station,
        signal,
        attention_reason,
        kitchen_run,
        minutes,
        agents,
        gate_lane,
        queue_position,
        wait_reason,
        phases,
        paseo_url,
        paseo_app_url,
    } = unit;
    hash_str(h, key);
    hash_opt_str(h, issue_ref);
    hash_opt_str(h, project);
    hash_str(h, title);
    hash_opt_str(h, place);
    hash_str(h, station);
    hash_signal(h, *signal);
    hash_opt_str(h, attention_reason);
    hash_opt_str(h, kitchen_run);
    hash_opt_minutes(h, *minutes);
    hash_usize(h, agents.len());
    for agent in agents {
        hash_work_agent(h, agent);
    }
    hash_opt_str(h, gate_lane);
    hash_opt(h, queue_position, |h, v| hash_usize(h, *v));
    hash_opt_str(h, wait_reason);
    hash_usize(h, phases.len());
    for phase in phases {
        hash_phase(h, phase);
    }
    hash_opt_str(h, paseo_url);
    hash_opt_str(h, paseo_app_url);
}

fn hash_item(h: &mut Sha256, item: &Item) {
    let Item {
        project,
        lane,
        class,
        priority,
        budget_gb,
        jobs,
        title,
        command,
        place,
        caller,
        agent,
        agent_title,
        agent_provider,
        agent_model,
        issue_ref,
        paseo_url,
        paseo_app_url,
        signal,
        attention_reason,
        run,
        owner,
        state,
        stale,
        phases,
    } = item;
    hash_str(h, project);
    hash_str(h, lane);
    hash_opt_str(h, class);
    hash_i64(h, *priority);
    hash_opt_f64(h, *budget_gb);
    hash_opt(h, jobs, |h, v| hash_u64(h, *v));
    hash_str(h, title);
    hash_opt_str(h, command);
    hash_opt_str(h, place);
    hash_opt_str(h, caller);
    hash_opt_str(h, agent);
    hash_opt_str(h, agent_title);
    hash_opt_str(h, agent_provider);
    hash_opt_str(h, agent_model);
    hash_opt_str(h, issue_ref);
    hash_opt_str(h, paseo_url);
    hash_opt_str(h, paseo_app_url);
    hash_signal(h, *signal);
    hash_opt_str(h, attention_reason);
    hash_opt_str(h, run);
    hash_opt_str(h, owner);
    match state {
        GateItemState::Running(RunningGateItem {
            minutes,
            queued_minutes,
            memory_gb,
        }) => {
            hash_u8(h, 0);
            hash_opt_minutes(h, *minutes);
            hash_opt_minutes(h, *queued_minutes);
            hash_opt_gb(h, *memory_gb);
        }
        GateItemState::Waiting(WaitingGateItem {
            minutes,
            reason,
            queue_position,
            display_reason,
        }) => {
            hash_u8(h, 1);
            hash_opt_minutes(h, *minutes);
            hash_opt_str(h, reason);
            hash_opt(h, queue_position, |h, v| hash_usize(h, *v));
            hash_opt_str(h, display_reason);
        }
    }
    hash_bool(h, *stale);
    hash_usize(h, phases.len());
    for phase in phases {
        hash_phase(h, phase);
    }
}

fn hash_finished(h: &mut Sha256, fin: &Finished) {
    let Finished {
        project,
        title,
        outcome,
        ok,
        queued_minutes,
        ran_minutes,
        ago_minutes,
        lane,
        run,
        paseo_agent,
        paseo_url,
        paseo_app_url,
    } = fin;
    hash_str(h, project);
    hash_str(h, title);
    hash_str(h, outcome);
    hash_bool(h, *ok);
    hash_opt_minutes(h, *queued_minutes);
    hash_opt_minutes(h, *ran_minutes);
    hash_f64(h, quantized_minutes(*ago_minutes));
    hash_opt_str(h, lane);
    hash_opt_str(h, run);
    hash_opt_str(h, paseo_agent);
    hash_opt_str(h, paseo_url);
    hash_opt_str(h, paseo_app_url);
}

fn hash_witness_alert(h: &mut Sha256, alert: &WitnessAlert) {
    let WitnessAlert {
        kind,
        agent_id,
        title,
        project,
        model,
        fail_streak,
        minutes,
        summary,
        paseo_url,
        paseo_app_url,
    } = alert;
    hash_str(h, kind);
    hash_str(h, agent_id);
    hash_str(h, title);
    hash_opt_str(h, project);
    hash_opt_str(h, model);
    hash_usize(h, *fail_streak);
    hash_opt_minutes(h, *minutes);
    hash_str(h, summary);
    hash_opt_str(h, paseo_url);
    hash_opt_str(h, paseo_app_url);
}

fn hash_coverage(h: &mut Sha256, cov: Coverage) {
    hash_u8(
        h,
        match cov {
            Coverage::Missing => 0,
            Coverage::Stale => 1,
            Coverage::Fresh => 2,
            Coverage::Unavailable => 3,
        },
    );
}

fn hash_remote(h: &mut Sha256, remote: &RemoteBuilder) {
    let RemoteBuilder {
        activity,
        observed,
        coverage,
        observed_ms,
        capacity,
        total,
        omitted,
        offset,
        running,
        coding,
        provisioning,
        queued,
        degraded,
        workers,
    } = remote;
    hash_u8(
        h,
        match activity {
            Activity::Idle => 0,
            Activity::Observed => 1,
            Activity::Managed => 2,
        },
    );
    hash_usize(h, *observed);
    hash_coverage(h, *coverage);
    hash_opt(h, observed_ms, |h, v| hash_i64(h, *v));
    let BuilderCapacity {
        coverage: cap_cov,
        observed_ms: cap_obs,
        scope,
        quota_cpu_millis,
        used_cpu_millis,
        quota_mem_mib,
        used_mem_mib,
        slots_total,
        slots_used,
    } = capacity;
    hash_coverage(h, *cap_cov);
    hash_opt(h, cap_obs, |h, v| hash_i64(h, *v));
    hash_opt_str(h, scope);
    hash_opt(h, quota_cpu_millis, |h, v| hash_i64(h, *v));
    hash_opt(h, used_cpu_millis, |h, v| hash_i64(h, *v));
    hash_opt(h, quota_mem_mib, |h, v| hash_i64(h, *v));
    hash_opt(h, used_mem_mib, |h, v| hash_i64(h, *v));
    hash_opt(h, slots_total, |h, v| hash_i64(h, *v));
    hash_opt(h, slots_used, |h, v| hash_i64(h, *v));
    hash_usize(h, *total);
    hash_usize(h, *omitted);
    hash_usize(h, *offset);
    hash_usize(h, *running);
    hash_usize(h, *coding);
    hash_usize(h, *provisioning);
    hash_usize(h, *queued);
    hash_usize(h, *degraded);
    hash_usize(h, workers.len());
    for worker in workers {
        let BuilderWorker {
            id,
            origin,
            repo,
            pod,
            node_name,
            node_total,
            node_degraded,
            role,
            state,
            reason,
            observed_ms,
            stale,
        } = worker;
        hash_str(h, id);
        hash_u8(
            h,
            match origin {
                Origin::Managed => 0,
                Origin::Observed => 1,
            },
        );
        hash_str(h, repo);
        hash_opt_str(h, pod);
        hash_opt_str(h, node_name);
        hash_usize(h, *node_total);
        hash_usize(h, *node_degraded);
        hash_str(h, role);
        hash_str(h, state);
        hash_opt_str(h, reason);
        hash_i64(h, *observed_ms);
        hash_bool(h, *stale);
    }
}

fn hash_capacity_view(h: &mut Sha256, view: &CapacityView) {
    let CapacityView {
        backend,
        source,
        scope,
        observed_at,
        limits,
        usage,
        verdict,
        fresh_after_secs,
    } = view;
    hash_u8(
        h,
        match backend {
            CapacityBackend::LocalGate => 0,
            CapacityBackend::KubernetesClaims => 1,
            CapacityBackend::Fixed => 2,
        },
    );
    hash_str(h, source);
    hash_u8(
        h,
        match scope {
            CapacityScope::Coding => 0,
            CapacityScope::Verification => 1,
            CapacityScope::Provider => 2,
            CapacityScope::Landing => 3,
        },
    );
    hash_i64(h, *observed_at);
    let CapacityLimits {
        concurrent,
        cpu_millis,
        mem_mib,
        pods,
    } = limits;
    hash_opt(h, concurrent, |h, v| hash_u32(h, *v));
    hash_opt(h, cpu_millis, |h, v| hash_u64(h, *v));
    hash_opt(h, mem_mib, |h, v| hash_u64(h, *v));
    hash_opt(h, pods, |h, v| hash_u32(h, *v));
    let CapacityUsage {
        running,
        pending,
        reserved,
        cpu_millis,
        mem_mib,
        pods,
    } = usage;
    hash_u32(h, *running);
    hash_u32(h, *pending);
    hash_u32(h, *reserved);
    hash_u64(h, *cpu_millis);
    hash_u64(h, *mem_mib);
    hash_u32(h, *pods);
    match verdict {
        CapacityVerdict::Available => hash_u8(h, 0),
        CapacityVerdict::Saturated { dim } => {
            hash_u8(h, 1);
            hash_str(h, dim);
        }
        CapacityVerdict::QuotaExhausted { quota, dim } => {
            hash_u8(h, 2);
            hash_str(h, quota);
            hash_str(h, dim);
        }
        CapacityVerdict::Provisioning { oldest_age_secs } => {
            hash_u8(h, 3);
            hash_u64(h, *oldest_age_secs);
        }
        CapacityVerdict::ProviderLimited { provider, until } => {
            hash_u8(h, 4);
            hash_str(h, provider);
            hash_opt(h, until, |h, v| hash_i64(h, *v));
        }
        CapacityVerdict::LockHeld { key } => {
            hash_u8(h, 5);
            hash_str(h, key);
        }
        CapacityVerdict::DependencyBlocked { what } => {
            hash_u8(h, 6);
            hash_str(h, what);
        }
        CapacityVerdict::Zero => hash_u8(h, 7),
        CapacityVerdict::Unknown { reason } => {
            hash_u8(h, 8);
            hash_str(h, reason);
        }
        CapacityVerdict::Stale { age_secs } => {
            hash_u8(h, 9);
            hash_u64(h, *age_secs);
        }
    }
    hash_u64(h, *fresh_after_secs);
}

/// Stable semantic fingerprint of a `Board` snapshot for SSE diff-gating.
/// Directly stream-hashes quantized fields into SHA-256 without cloning `Board`
/// or serializing JSON, stripping wall-clock `now` and quantizing sub-minute
/// ages / sub-0.1 GiB memory jitter so idle streams stay quiet while real state
/// changes fire immediately.
pub fn board_fingerprint(board: &Board) -> [u8; 32] {
    let Board {
        now: _,
        cores,
        mem_total_gb,
        pool_gb,
        pool_jobs,
        running_count,
        waiting_count,
        coding_count,
        attention_count,
        error_count,
        coding_signal,
        gate_signal,
        gate_full,
        gate_blocked,
        next_wait_summary,
        queue_oldest_minutes,
        recent_median_wait_minutes,
        recent_median_run_minutes,
        paseo_url,
        paseo_server_id,
        paseo_memory_gb,
        paseo_memory_max_gb,
        agents_memory_gb,
        agents_memory_max_gb,
        coding,
        work_units,
        layout,
        remote,
        waiting,
        stale,
        recent,
        repeat_failures,
        witness_alerts,
        unreadable,
        capacity,
    } = board;

    let mut h = Sha256::new();
    hash_u64(&mut h, *cores);
    hash_u64(&mut h, *mem_total_gb);
    hash_u64(&mut h, *pool_gb);
    hash_u64(&mut h, *pool_jobs);
    hash_usize(&mut h, *running_count);
    hash_usize(&mut h, *waiting_count);
    hash_usize(&mut h, *coding_count);
    hash_usize(&mut h, *attention_count);
    hash_usize(&mut h, *error_count);
    hash_signal(&mut h, *coding_signal);
    hash_signal(&mut h, *gate_signal);
    hash_bool(&mut h, *gate_full);
    hash_bool(&mut h, *gate_blocked);
    hash_opt_str(&mut h, next_wait_summary);
    hash_opt_minutes(&mut h, *queue_oldest_minutes);
    hash_opt_minutes(&mut h, *recent_median_wait_minutes);
    hash_opt_minutes(&mut h, *recent_median_run_minutes);
    hash_opt_str(&mut h, paseo_url);
    hash_opt_str(&mut h, paseo_server_id);
    hash_opt_gb(&mut h, *paseo_memory_gb);
    hash_opt_f64(&mut h, *paseo_memory_max_gb);
    hash_opt_gb(&mut h, *agents_memory_gb);
    hash_opt_f64(&mut h, *agents_memory_max_gb);

    hash_usize(&mut h, coding.len());
    for unit in coding {
        hash_work_unit(&mut h, unit);
    }
    hash_usize(&mut h, work_units.len());
    for unit in work_units {
        hash_work_unit(&mut h, unit);
    }
    match layout {
        Layout::Exclusive { items } => {
            hash_u8(&mut h, 0);
            hash_usize(&mut h, items.len());
            for item in items {
                hash_item(&mut h, item);
            }
        }
        Layout::Shared {
            slots,
            used_gb,
            used_jobs,
            limit_gb,
            limit_jobs,
        } => {
            hash_u8(&mut h, 1);
            hash_f64(&mut h, *used_gb);
            hash_u64(&mut h, *used_jobs);
            hash_u64(&mut h, *limit_gb);
            hash_u64(&mut h, *limit_jobs);
            hash_usize(&mut h, slots.len());
            for slot in slots {
                hash_opt(&mut h, slot, hash_item);
            }
        }
    }
    hash_opt(&mut h, remote, hash_remote);
    hash_usize(&mut h, waiting.len());
    for item in waiting {
        hash_item(&mut h, item);
    }
    hash_usize(&mut h, stale.len());
    for item in stale {
        hash_item(&mut h, item);
    }
    hash_usize(&mut h, recent.len());
    for fin in recent {
        hash_finished(&mut h, fin);
    }
    hash_usize(&mut h, repeat_failures.len());
    for RepeatFailure { project, count } in repeat_failures {
        hash_str(&mut h, project);
        hash_usize(&mut h, *count);
    }
    hash_usize(&mut h, witness_alerts.len());
    for alert in witness_alerts {
        hash_witness_alert(&mut h, alert);
    }
    hash_usize(&mut h, *unreadable);
    hash_opt(&mut h, capacity, hash_capacity_view);
    h.finalize().into()
}

struct BoardSample {
    board: Arc<Board>,
    fingerprint: [u8; 32],
}

/// Shared background board sampler active ONLY while at least one SSE client
/// is subscribed. Publishes immutable `Arc<BoardSample>` snapshots over a
/// lock-free `watch` channel so N concurrent SSE clients share 1 snapshot/s.
struct BoardSampler {
    config: Arc<Config>,
    shutdown: Option<watch::Receiver<()>>,
    tx: watch::Sender<Option<Arc<BoardSample>>>,
    subscribers: AtomicUsize,
    running: AtomicBool,
    idle_notify: Notify,
    #[cfg(test)]
    samples_taken: AtomicUsize,
}

impl BoardSampler {
    fn new(config: Arc<Config>, shutdown: Option<watch::Receiver<()>>) -> Arc<Self> {
        let (tx, _) = watch::channel(None);
        Arc::new(Self {
            config,
            shutdown,
            tx,
            subscribers: AtomicUsize::new(0),
            running: AtomicBool::new(false),
            idle_notify: Notify::new(),
            #[cfg(test)]
            samples_taken: AtomicUsize::new(0),
        })
    }

    fn subscribe(self: &Arc<Self>) -> BoardSubscription {
        self.subscribers.fetch_add(1, Ordering::SeqCst);
        let rx = self.tx.subscribe();
        self.ensure_running();
        BoardSubscription {
            rx,
            sampler: Arc::clone(self),
        }
    }

    fn ensure_running(self: &Arc<Self>) {
        if self
            .running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            let this = Arc::clone(self);
            spawn_until_shutdown(self.shutdown.clone(), this.run_loop());
        }
    }

    async fn run_loop(self: Arc<Self>) {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Consume the immediate tick so the first snapshot runs right away and
        // subsequent ticks are spaced by 1s.
        interval.tick().await;
        loop {
            if self.subscribers.load(Ordering::SeqCst) == 0 {
                self.tx.send_replace(None);
                self.running.store(false, Ordering::SeqCst);
                if self.subscribers.load(Ordering::SeqCst) > 0
                    && self
                        .running
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    continue;
                }
                break;
            }
            let board = snapshot(&self.config).await;
            let fingerprint = board_fingerprint(&board);
            #[cfg(test)]
            self.samples_taken.fetch_add(1, Ordering::Relaxed);
            let sample = Arc::new(BoardSample {
                board: Arc::new(board),
                fingerprint,
            });
            self.tx.send_replace(Some(sample));
            loop {
                tokio::select! {
                    _ = interval.tick() => break,
                    _ = self.idle_notify.notified() => {
                        if self.subscribers.load(Ordering::SeqCst) == 0 {
                            break;
                        }
                    }
                }
            }
        }
    }
}

struct BoardSubscription {
    rx: watch::Receiver<Option<Arc<BoardSample>>>,
    sampler: Arc<BoardSampler>,
}

impl BoardSubscription {
    fn current(&mut self) -> Option<Arc<BoardSample>> {
        self.rx.borrow_and_update().clone()
    }

    async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.rx.changed().await
    }
}

impl Drop for BoardSubscription {
    fn drop(&mut self) {
        if self.sampler.subscribers.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.sampler.idle_notify.notify_one();
        }
    }
}

#[derive(Serialize)]
struct HtmlFrame<'a> {
    html: &'a str,
}

fn sse_response(rx: mpsc::Receiver<Result<SseEvent, Infallible>>) -> Response {
    let mut response = Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store, must-revalidate"),
    );
    headers.insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

/// Real-time Server-Sent Events stream for the builder board HTML (`/events`).
/// Shares one background 1s sampler across all connected clients and pushes HTML
/// fragments only when semantic state changes (plus a 15s clock refresh and
/// keep-alive comments).
async fn events(State(state): State<WebState>) -> Response {
    let Ok(permit) = state.sse_permits.clone().try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active live event streams\n",
        )
            .into_response();
    };
    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(4);
    let mut sub = state.sampler.subscribe();
    spawn_until_shutdown(state.shutdown, async move {
        let _permit = permit;
        let mut last_fp: Option<[u8; 32]> = None;
        let mut ticks_since_send: u32 = 0;

        if let Some(sample) = sub.current() {
            let html = render::fragment(&sample.board).into_string();
            if let Ok(payload) = serde_json::to_string(&HtmlFrame { html: &html }) {
                let event = SseEvent::default().event("fragment").data(payload);
                if tx.send(Ok(event)).await.is_err() {
                    return;
                }
                last_fp = Some(sample.fingerprint);
            }
        }

        loop {
            tokio::select! {
                res = sub.changed() => {
                    if res.is_err() {
                        break;
                    }
                }
                _ = tx.closed() => break,
            }
            let Some(sample) = sub.current() else {
                continue;
            };
            let changed = last_fp != Some(sample.fingerprint);
            ticks_since_send = ticks_since_send.saturating_add(1);
            if !changed && ticks_since_send < 15 {
                continue;
            }
            let html = render::fragment(&sample.board).into_string();
            let Ok(payload) = serde_json::to_string(&HtmlFrame { html: &html }) else {
                continue;
            };
            let event = SseEvent::default().event("fragment").data(payload);
            if tx.send(Ok(event)).await.is_err() {
                break;
            }
            last_fp = Some(sample.fingerprint);
            ticks_since_send = 0;
        }
    });
    sse_response(rx)
}

/// Real-time structured JSON Server-Sent Events stream for API/plugin consumers (`/api/events`).
/// Shares the background 1s sampler and pushes `event: board` with the full `Board` JSON
/// immediately on connect and whenever semantic board state changes (with 15s keep-alive comments).
async fn api_events(State(state): State<WebState>) -> Response {
    let Ok(permit) = state.sse_permits.clone().try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active live event streams\n",
        )
            .into_response();
    };
    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(4);
    let mut sub = state.sampler.subscribe();
    spawn_until_shutdown(state.shutdown, async move {
        let _permit = permit;
        let mut last_fp: Option<[u8; 32]> = None;

        if let Some(sample) = sub.current() {
            if let Ok(payload) = serde_json::to_string(sample.board.as_ref()) {
                let event = SseEvent::default().event("board").data(payload);
                if tx.send(Ok(event)).await.is_err() {
                    return;
                }
                last_fp = Some(sample.fingerprint);
            }
        }

        loop {
            tokio::select! {
                res = sub.changed() => {
                    if res.is_err() {
                        break;
                    }
                }
                _ = tx.closed() => break,
            }
            let Some(sample) = sub.current() else {
                continue;
            };
            if last_fp == Some(sample.fingerprint) {
                continue;
            }
            let Ok(payload) = serde_json::to_string(sample.board.as_ref()) else {
                continue;
            };
            let event = SseEvent::default().event("board").data(payload);
            if tx.send(Ok(event)).await.is_err() {
                break;
            }
            last_fp = Some(sample.fingerprint);
        }
    });
    sse_response(rx)
}

fn guarded(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn css() -> Response {
    asset("text/css; charset=utf-8", CSS)
}

async fn htmx() -> Response {
    asset("text/javascript; charset=utf-8", HTMX)
}

async fn live_sse() -> Response {
    asset("text/javascript; charset=utf-8", LIVE_SSE_JS)
}

fn asset(content_type: &'static str, bytes: &'static [u8]) -> Response {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "public, max-age=300"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        bytes,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::POOL_DIR;
    use crate::units::UnitInfo;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    const NOW: f64 = 1_796_745_600.0;

    fn fixture() -> (tempfile::TempDir, Arc<Config>) {
        let home = tempfile::tempdir().unwrap();
        let pool = home.path().join(POOL_DIR);
        std::fs::create_dir_all(&pool).unwrap();
        std::fs::write(
            pool.join("claim-1-a.json"),
            format!(
                r#"{{"lane":"exclusive","mem_gb":27,"jobs":24,"project":"example/demo","owner":"lab-gate-a.service","label":"tests","admitted_at":{}}}"#,
                NOW - 600.0
            ),
        )
        .unwrap();
        std::fs::write(
            pool.join("wait-00000000000000000002-b.json"),
            r#"{"lane":"ordinary","mem_gb":4,"jobs":2,"project":"example/order-up","owner":"lab-gate-b.service","order":2}"#,
        )
        .unwrap();
        let units = Units::Fixed {
            states: HashMap::from([(
                "lab-gate-a.service".to_string(),
                UnitInfo {
                    active: true,
                    bound_by: vec!["lab-gate-cmd.service".into()],
                },
            )]),
            memory: HashMap::from([
                ("lab-gate-a.service".to_string(), 64 * 1024 * 1024),
                ("lab-gate-cmd.service".to_string(), 21 * 1024 * 1024 * 1024),
            ]),
        };
        let config = Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units,
            host: Some(Host {
                cores: 24,
                mem_total_gb: 31,
            }),
            now: Some(NOW),
            allowed_hosts: vec!["order-up.lab.example".to_string()],
            paseo_url: None,
            paseo_cgroup: None,
        };
        (home, Arc::new(config))
    }

    async fn get(config: &Arc<Config>, uri: &str) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        get_as(config, uri, Some("127.0.0.1:8740")).await
    }

    async fn get_as(
        config: &Arc<Config>,
        uri: &str,
        host: Option<&str>,
    ) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        let mut request = Request::builder().method(Method::GET).uri(uri);
        if let Some(host) = host {
            request = request.header(header::HOST, host);
        }
        let request = request.body(Body::empty()).unwrap();
        let response = router(config.clone()).oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        (
            parts.status,
            parts.headers,
            body.collect().await.unwrap().to_bytes().to_vec(),
        )
    }

    #[tokio::test]
    async fn the_page_carries_the_board_and_strict_headers() {
        let (_home, config) = fixture();
        let (status, headers, body) = get(&config, "/").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_SECURITY_POLICY], CSP);
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
        let html = String::from_utf8(body).unwrap();
        assert!(
            html.contains("Whole builder") && html.contains("example/order-up"),
            "{html}"
        );
        assert!(
            html.contains("21.1 of 27 GiB"),
            "owner and bound unit memory add up: {html}"
        );
    }

    #[tokio::test]
    async fn json_counts_feed_the_paseo_row() {
        let (_home, config) = fixture();
        let (status, _, body) = get(&config, "/api/board.json").await;
        assert_eq!(status, StatusCode::OK);
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["running_count"], 1);
        assert_eq!(value["waiting_count"], 1);
        assert_eq!(value["layout"]["mode"], "exclusive");
        assert_eq!(value["waiting"][0]["lane"], "ordinary");
    }

    #[tokio::test]
    async fn the_fragment_is_the_polled_section_only() {
        let (_home, config) = fixture();
        let (_, _, body) = get(&config, "/board").await;
        let html = String::from_utf8(body).unwrap();
        assert!(html.starts_with(r#"<section id="board""#), "{html}");
        assert!(!html.contains("<html"));
    }

    #[tokio::test]
    async fn the_served_htmx_is_the_pinned_release() {
        let (_home, config) = fixture();
        let (status, headers, body) = get(&config, "/assets/htmx-4.0.0.min.js").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "text/javascript; charset=utf-8"
        );
        let digest: String = Sha256::digest(&body)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            digest,
            "e484d9171a9db30a39c8f16e3d709d4137f3211c659f8e6125816635033d593f"
        );
    }

    #[tokio::test]
    async fn nothing_can_be_changed_through_the_board() {
        let (home, config) = fixture();
        let before: Vec<_> = std::fs::read_dir(home.path().join(POOL_DIR))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        for uri in ["/", "/board", "/api/board.json"] {
            for method in [Method::POST, Method::PUT, Method::DELETE] {
                let request = Request::builder()
                    .method(method.clone())
                    .uri(uri)
                    .header(header::HOST, "127.0.0.1:8740")
                    .body(Body::empty())
                    .unwrap();
                let status = router(config.clone())
                    .oneshot(request)
                    .await
                    .unwrap()
                    .status();
                assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {uri}");
            }
        }
        let after: Vec<_> = std::fs::read_dir(home.path().join(POOL_DIR))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(before, after);
    }

    #[tokio::test]
    async fn only_loopback_and_configured_host_names_are_served() {
        let (_home, config) = fixture();
        for host in [
            "127.0.0.1:8740",
            "localhost:8740",
            "[::1]:8740",
            "order-up.lab.example",
            "ORDER-UP.lab.example:443",
        ] {
            assert_eq!(
                get_as(&config, "/api/board.json", Some(host)).await.0,
                StatusCode::OK,
                "{host}"
            );
        }
        for host in [
            Some("attacker.example:8740"),
            Some("127.0.0.1.attacker.example"),
            Some(""),
            None,
        ] {
            assert_eq!(
                get_as(&config, "/", host).await.0,
                StatusCode::MISDIRECTED_REQUEST,
                "{host:?}"
            );
        }
    }

    #[test]
    fn host_names_drop_only_a_numeric_port() {
        assert_eq!(host_name("[::1]:8740"), "[::1]");
        assert_eq!(host_name("localhost:8740"), "localhost");
        assert_eq!(host_name("example"), "example");
        assert_eq!(host_name("a:b"), "a:b");
    }

    #[tokio::test]
    async fn without_systemds_answer_no_memory_is_shown() {
        let (home, _) = fixture();
        let config = Arc::new(Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units: Units::Fixed {
                states: HashMap::new(),
                memory: HashMap::from([("lab-gate-a.service".to_string(), 64 * 1024 * 1024)]),
            },
            host: Some(Host {
                cores: 24,
                mem_total_gb: 31,
            }),
            now: Some(NOW),
            allowed_hosts: Vec::new(),
            paseo_url: None,
            paseo_cgroup: None,
        });
        let (_, _, body) = get(&config, "/api/board.json").await;
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            value["layout"]["items"][0]["memory_gb"],
            serde_json::Value::Null
        );
        assert_eq!(value["running_count"], 1);
    }

    #[tokio::test]
    async fn active_paseo_agents_and_service_memory_appear_with_thread_links() {
        let (home, _) = fixture();
        let agents_dir = home.path().join(".paseo/agents/ws");
        std::fs::create_dir_all(&agents_dir).unwrap();
        std::fs::write(home.path().join(".paseo/server-id"), "srv_test123\n").unwrap();
        std::fs::write(
            agents_dir.join("agent-1.json"),
            r#"{
                "id": "agent-1",
                "title": "Add work units to builder board",
                "provider": "antigravity",
                "runtimeInfo": { "model": "gemini-4-neon" },
                "cwd": "/home/operator/repos/investigation",
                "lastStatus": "running",
                "lastActivityAt": "2026-12-08T16:00:00Z",
                "requiresAttention": false,
                "internal": false
            }"#,
        )
        .unwrap();
        let paseo_cgroup = home.path().join("paseo-cg");
        std::fs::create_dir_all(&paseo_cgroup).unwrap();
        std::fs::write(paseo_cgroup.join("memory.current"), "5368709120\n").unwrap();
        std::fs::write(paseo_cgroup.join("memory.max"), "10737418240\n").unwrap();
        let config = Arc::new(Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units: Units::Fixed {
                states: HashMap::new(),
                memory: HashMap::new(),
            },
            host: Some(Host {
                cores: 24,
                mem_total_gb: 31,
            }),
            now: Some(NOW),
            allowed_hosts: Vec::new(),
            paseo_url: Some("https://paseo.lab.example".to_string()),
            paseo_cgroup: Some(paseo_cgroup),
        });
        let (status, _, body) = get(&config, "/api/board.json").await;
        assert_eq!(status, StatusCode::OK);
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["coding_count"], 1);
        assert_eq!(value["paseo_memory_gb"], 5.0);
        assert_eq!(value["paseo_memory_max_gb"], 10.0);
        assert_eq!(
            value["coding"][0]["paseo_url"],
            "https://paseo.lab.example/h/srv_test123/agent/agent-1"
        );
        assert_eq!(
            value["coding"][0]["paseo_app_url"],
            "paseo://h/srv_test123/agent/agent-1"
        );
        let (_, _, html_bytes) = get(&config, "/").await;
        let html = String::from_utf8(html_bytes).unwrap();
        assert!(html.contains("Add work units to builder board"));
        assert!(html.contains("paseo://h/srv_test123/agent/agent-1"));
        assert!(html.contains("https://paseo.lab.example/h/srv_test123/agent/agent-1"));
        assert!(html.contains("Paseo ↗"));
    }

    #[tokio::test]
    async fn api_events_streams_board_json_immediately_and_fingerprint_ignores_subminute_jitter() {
        let (home, _) = fixture();
        let config = Arc::new(Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units: Units::Fixed {
                states: HashMap::new(),
                memory: HashMap::new(),
            },
            host: Some(Host {
                cores: 24,
                mem_total_gb: 31,
            }),
            now: Some(NOW),
            allowed_hosts: Vec::new(),
            paseo_url: None,
            paseo_cgroup: None,
        });

        let mut b1 = snapshot(&config).await;
        let mut b2 = b1.clone();
        b2.now += 1.0;
        b1.paseo_memory_gb = Some(1.24);
        b2.paseo_memory_gb = Some(1.21);
        assert_eq!(board_fingerprint(&b1), board_fingerprint(&b2));
        // Sub-minute phase/median/queued timing jitter stays silent until a full minute crosses.
        b1.recent_median_wait_minutes = Some(2.1);
        b2.recent_median_wait_minutes = Some(2.9);
        b1.recent_median_run_minutes = Some(3.2);
        b2.recent_median_run_minutes = Some(3.8);
        assert_eq!(board_fingerprint(&b1), board_fingerprint(&b2));
        b2.recent_median_wait_minutes = Some(3.0);
        assert_ne!(board_fingerprint(&b1), board_fingerprint(&b2));
        b2.recent_median_wait_minutes = Some(2.9);
        b2.paseo_memory_gb = Some(1.4);
        assert_ne!(board_fingerprint(&b1), board_fingerprint(&b2));

        let app = router(config);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/events")
                    .header(header::HOST, "127.0.0.1:8740")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/event-stream"));
        assert_eq!(response.headers().get("x-accel-buffering").unwrap(), "no");

        let mut body = response.into_body();
        let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("first SSE JSON event should arrive immediately")
            .unwrap()
            .unwrap();
        let chunk = String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap();
        assert!(chunk.contains("event: board"), "chunk: {chunk}");
        let data_line = chunk
            .lines()
            .find_map(|l| l.strip_prefix("data:"))
            .expect("data line present")
            .trim();
        let parsed: serde_json::Value = serde_json::from_str(data_line).unwrap();
        assert_eq!(parsed["running_count"], 1);
    }

    #[tokio::test]
    async fn remote_snapshot_with_capacity_never_uses_proc_host_sizing() {
        use order_up_core::capacity::{CapacityLimits, CapacityUsage, CapacityVerdict};

        let home = tempfile::tempdir().unwrap();
        let config = Config {
            home: home.path().to_path_buf(),
            policy: home.path().join("missing-policy.toml"),
            units: Units::Remote,
            host: None,
            now: Some(NOW),
            allowed_hosts: Vec::new(),
            paseo_url: None,
            paseo_cgroup: None,
        };

        // Without a CapacityView in remote mode, fail closed (Unknown) with zeroed host fields
        // rather than reading /proc from the controller pod.
        let unknown_board = snapshot(&config).await;
        assert_eq!(unknown_board.cores, 0);
        assert_eq!(unknown_board.mem_total_gb, 0);
        assert!(unknown_board.gate_full);
        assert!(matches!(
            unknown_board.capacity.as_ref().map(|c| &c.verdict),
            Some(CapacityVerdict::Unknown { .. })
        ));

        // With an explicit CapacityView, the board renders its limits, usage, pending, verdict,
        // and observation timestamp.
        let view = CapacityView {
            backend: CapacityBackend::KubernetesClaims,
            source: "buzz-agent-staging".into(),
            scope: CapacityScope::Verification,
            observed_at: NOW as i64 - 5,
            limits: CapacityLimits {
                concurrent: Some(5),
                cpu_millis: Some(12_000),
                mem_mib: Some(48 * 1024),
                pods: Some(10),
            },
            usage: CapacityUsage {
                running: 3,
                pending: 2,
                reserved: 0,
                cpu_millis: 6_000,
                mem_mib: 24 * 1024,
                pods: 5,
            },
            verdict: CapacityVerdict::Available,
            fresh_after_secs: 120,
        };
        let board = snapshot_with_capacity(&config, Some(view)).await;
        assert_eq!(board.cores, 12);
        assert_eq!(board.mem_total_gb, 48);
        assert_eq!(board.pool_gb, 48);
        assert_eq!(board.pool_jobs, 5);
        assert_eq!(board.running_count, 3);
        assert_eq!(board.waiting_count, 2);
        assert!(!board.gate_full);
        assert_eq!(board.capacity.as_ref().unwrap().observed_at, NOW as i64 - 5);
    }

    #[tokio::test]
    async fn shared_sampler_runs_lazily_shares_samples_and_stops_when_idle() {
        let (_home, config) = fixture();
        let sampler = BoardSampler::new(config, None);
        assert!(!sampler.running.load(Ordering::Acquire));
        assert_eq!(sampler.samples_taken.load(Ordering::Acquire), 0);

        let mut sub1 = sampler.subscribe();
        let mut sub2 = sampler.subscribe();
        // Wait for the first shared sample.
        let sample1 = loop {
            if let Some(s) = sub1.current() {
                break s;
            }
            tokio::time::timeout(Duration::from_secs(2), sub1.changed())
                .await
                .expect("sampler publishes promptly")
                .unwrap();
        };
        let sample2 = loop {
            if let Some(s) = sub2.current() {
                break s;
            }
            tokio::time::timeout(Duration::from_secs(2), sub2.changed())
                .await
                .expect("second subscriber receives shared sample")
                .unwrap();
        };
        assert!(Arc::ptr_eq(&sample1, &sample2));
        assert_eq!(sample1.board.running_count, 1);
        assert_eq!(
            sampler.samples_taken.load(Ordering::Acquire),
            1,
            "multiple subscribers share one snapshot"
        );

        // Dropping the last subscriber stops the sampler promptly and releases the cached Board.
        drop(sub1);
        assert!(sampler.running.load(Ordering::Acquire));
        drop(sub2);
        for _ in 0..50 {
            if !sampler.running.load(Ordering::Acquire) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!sampler.running.load(Ordering::Acquire));
        assert!(sampler.tx.borrow().is_none());

        // Re-subscribing lazily restarts the sampler.
        let mut sub3 = sampler.subscribe();
        let sample3 = loop {
            if let Some(s) = sub3.current() {
                break s;
            }
            tokio::time::timeout(Duration::from_secs(2), sub3.changed())
                .await
                .expect("restarted sampler publishes promptly")
                .unwrap();
        };
        assert_eq!(sample3.fingerprint, sample1.fingerprint);
        drop(sub3);
    }
}
