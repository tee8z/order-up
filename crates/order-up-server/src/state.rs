//! Shared immutable application state for `order-up-server`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use order_up_board::board::{self, Board, Finished, Layout, SignalState};
use order_up_board::source::Host;
use order_up_board::units::Units;
use order_up_board::web::{snapshot as builder_snapshot, Config as BuilderConfig};
use order_up_controller::Controller;
use order_up_core::builder::{BuilderCapacity, Coverage, RemoteBuilder};
use order_up_core::config::{Limits, ProjectRegistry};
use order_up_db::{ForecastReadDb, OrderUpReadDb, OrderUpWriteDb};
use order_up_webkit::NavCounts;
use sole_writer::{WriteOutcome, WriterObserver};
use time::OffsetDateTime;
use tokio::sync::{broadcast, watch, OwnedSemaphorePermit, Semaphore};

const MAX_SSE_CLIENTS: usize = 32;

/// Lock-free atomic counters rendered on `/metrics`, also serving as `sole-writer`'s
/// [`WriterObserver`] so queue admission, outcomes, active writes, and durations are
/// tracked directly by the write kernel — and broadcasting instant live-SSE wakeups
/// on every committed write.
#[derive(Debug)]
pub struct ServerMetrics {
    pub requests_total: AtomicU64,
    pub rejected_host_total: AtomicU64,
    pub rejected_method_total: AtomicU64,
    pub rejected_csrf_total: AtomicU64,
    pub writes_total: AtomicU64,
    pub errors_total: AtomicU64,
    pub writer_active: AtomicI64,
    pub writer_admitted_total: AtomicU64,
    pub writer_committed_total: AtomicU64,
    pub writer_rolled_back_total: AtomicU64,
    pub writer_failed_total: AtomicU64,
    pub writer_rejected_total: AtomicU64,
    pub writer_reply_lost_total: AtomicU64,
    pub writer_duration_nanos_total: AtomicU64,
    pub writer_duration_count: AtomicU64,
    pub live_notify: broadcast::Sender<()>,
    pub sse_permits: Arc<Semaphore>,
    /// Latest Litestream replication confirmation; unconfigured by default.
    pub replication: crate::replication::ReplicationCell,
}

impl Default for ServerMetrics {
    fn default() -> Self {
        let (live_notify, _) = broadcast::channel(64);
        Self {
            requests_total: AtomicU64::new(0),
            rejected_host_total: AtomicU64::new(0),
            rejected_method_total: AtomicU64::new(0),
            rejected_csrf_total: AtomicU64::new(0),
            writes_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
            writer_active: AtomicI64::new(0),
            writer_admitted_total: AtomicU64::new(0),
            writer_committed_total: AtomicU64::new(0),
            writer_rolled_back_total: AtomicU64::new(0),
            writer_failed_total: AtomicU64::new(0),
            writer_rejected_total: AtomicU64::new(0),
            writer_reply_lost_total: AtomicU64::new(0),
            writer_duration_nanos_total: AtomicU64::new(0),
            writer_duration_count: AtomicU64::new(0),
            live_notify,
            sse_permits: Arc::new(Semaphore::new(MAX_SSE_CLIENTS)),
            replication: Default::default(),
        }
    }
}

impl ServerMetrics {
    pub fn inc_requests(&self) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rejected_host(&self) {
        self.rejected_host_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rejected_method(&self) {
        self.rejected_method_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rejected_csrf(&self) {
        self.rejected_csrf_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_writes(&self) {
        self.writes_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_errors(&self) {
        self.errors_total.fetch_add(1, Ordering::Relaxed);
    }
}

impl WriterObserver for ServerMetrics {
    fn on_admitted(&self) {
        self.writer_active.fetch_add(1, Ordering::Relaxed);
        self.writer_admitted_total.fetch_add(1, Ordering::Relaxed);
    }

    fn on_active_done(&self) {
        self.writer_active.fetch_sub(1, Ordering::Relaxed);
    }

    fn on_outcome(&self, outcome: WriteOutcome) {
        let counter = match outcome {
            WriteOutcome::Committed => &self.writer_committed_total,
            WriteOutcome::RolledBack => &self.writer_rolled_back_total,
            WriteOutcome::Failed => &self.writer_failed_total,
            WriteOutcome::Rejected => &self.writer_rejected_total,
            WriteOutcome::ReplyLost => &self.writer_reply_lost_total,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        if matches!(outcome, WriteOutcome::Committed) {
            let _ = self.live_notify.send(());
        }
    }

    fn on_duration(&self, elapsed: Duration) {
        let nanos = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        self.writer_duration_nanos_total
            .fetch_add(nanos, Ordering::Relaxed);
        self.writer_duration_count.fetch_add(1, Ordering::Relaxed);
    }
}

/// Shared immutable configuration and handles owned behind an `Arc` by [`AppState`].
#[derive(Clone)]
pub struct AppStateInner {
    pub db: OrderUpReadDb,
    /// Present only when `--read-write` is enabled; `None` enforces strict Phase 1 read-only mode.
    pub writer: Option<OrderUpWriteDb>,
    /// Present only when `--controller` is enabled alongside `--read-write`.
    pub controller: Option<Arc<Controller>>,
    /// Optional local runtime token required on `/api/v1/*` write requests alongside loopback + `X-Order-Up-Local: 1`.
    pub api_write_token: Option<String>,
    pub forecasts: Option<ForecastReadDb>,
    pub builder: Arc<BuilderConfig>,
    /// Optional directory holding per-run verification logs (`<run_id>.log`).
    pub logs_dir: Option<PathBuf>,
    pub projects_file: Option<PathBuf>,
    /// Keep the private copy of the packaged suite alive until the last handler exits.
    pub bundled_benchmarks: Option<Arc<tempfile::TempDir>>,
    pub fallback_registry: ProjectRegistry,
    pub limits: Limits,
    pub live_environments: Vec<String>,
    pub allowed_hosts: Vec<String>,
    pub paseo_url: Option<String>,
    /// Optional short host display alias (e.g. `"lab"`, `"work"`) surfaced to multi-host Paseo clients.
    pub host_alias: Option<String>,
    /// Optional public web base URL for this host's `order up` dashboard.
    pub public_url: Option<String>,
    /// Optional read-only `order-up-fleet` proxy configuration (`--fleet-url`).
    pub fleet: Option<crate::fleet::FleetProxyConfig>,
    pub fixed_now: Option<OffsetDateTime>,
    pub metrics: Arc<ServerMetrics>,
}

#[derive(Clone)]
struct SharedAppState {
    inner: AppStateInner,
    /// Lock-free published registry snapshot updated by `project_watch` in both RO and RW modes.
    /// `None` means no valid registry has loaded yet (e.g. missing/invalid file at startup).
    registry_watch: Option<watch::Receiver<Option<Arc<ProjectRegistry>>>>,
}

/// Shared state cloned across Axum handlers and SSE ticks via a single atomic refcount bump.
#[derive(Clone)]
pub struct AppState(Arc<SharedAppState>);

impl std::ops::Deref for AppState {
    type Target = AppStateInner;

    fn deref(&self) -> &Self::Target {
        &self.0.inner
    }
}

impl AppState {
    /// Wraps [`AppStateInner`] in a shared `Arc` without a background registry watcher
    /// (for tests and builders; `load_registry` still supports on-demand reads when
    /// `projects_file` is configured).
    pub fn new(inner: AppStateInner) -> Self {
        Self(Arc::new(SharedAppState {
            inner,
            registry_watch: None,
        }))
    }

    /// Wraps [`AppStateInner`] with a lock-free `watch::Receiver<Option<Arc<ProjectRegistry>>>`
    /// updated by the `project_watch` background task.
    pub fn with_registry_watch(
        inner: AppStateInner,
        registry_watch: watch::Receiver<Option<Arc<ProjectRegistry>>>,
    ) -> Self {
        Self(Arc::new(SharedAppState {
            inner,
            registry_watch: Some(registry_watch),
        }))
    }

    /// Returns mutable access to [`AppStateInner`] via copy-on-write (`Arc::make_mut`),
    /// intended for test fixtures adjusting configuration before mounting a router.
    pub fn make_mut(&mut self) -> &mut AppStateInner {
        &mut Arc::make_mut(&mut self.0).inner
    }

    /// Subscribes to instant live-SSE wakeups emitted on every committed SQLite write.
    pub fn subscribe_live(&self) -> broadcast::Receiver<()> {
        self.metrics.live_notify.subscribe()
    }

    /// Acquires a bounded SSE stream slot (refuses new streams cleanly if at capacity).
    pub fn try_acquire_sse_permit(&self) -> Option<OwnedSemaphorePermit> {
        self.metrics.sse_permits.clone().try_acquire_owned().ok()
    }

    /// Returns `true` while running in strict Phase 1 read-only mode (default).
    pub fn is_read_only(&self) -> bool {
        self.writer.is_none()
    }
    /// Returns the current UTC clock (test `fixed_now`, else sole-writer clock if writable,
    /// else system UTC).
    pub fn now(&self) -> OffsetDateTime {
        self.fixed_now.unwrap_or_else(|| {
            self.writer
                .as_ref()
                .map_or_else(OffsetDateTime::now_utc, OrderUpWriteDb::now)
        })
    }

    /// Returns the latest valid parsed [`ProjectRegistry`] when one has loaded (or when
    /// a non-empty `fallback_registry` is configured), and `None` while the configured
    /// registry file is missing or invalid with an empty fallback so callers can preserve
    /// persisted database state.
    pub fn loaded_registry(&self) -> Option<Arc<ProjectRegistry>> {
        if let Some(ref rx) = self.0.registry_watch {
            if let Some(reg) = rx.borrow().clone() {
                return Some(reg);
            }
            return (!self.fallback_registry.targets.is_empty())
                .then(|| Arc::new(self.fallback_registry.clone()));
        }
        if let Some(ref path) = self.projects_file {
            if let Some(reg) = std::fs::read_to_string(path)
                .ok()
                .and_then(|raw| ProjectRegistry::from_toml_str(&raw).ok())
            {
                return Some(Arc::new(reg));
            }
        }
        (!self.fallback_registry.targets.is_empty())
            .then(|| Arc::new(self.fallback_registry.clone()))
    }

    /// Returns the current parsed [`ProjectRegistry`] in O(1) lock-free when backed by
    /// `project_watch` (zero blocking filesystem I/O or TOML re-parsing on Tokio workers),
    /// falling back to `fallback_registry` when no valid registry has loaded yet.
    pub fn load_registry(&self) -> Arc<ProjectRegistry> {
        self.loaded_registry()
            .unwrap_or_else(|| Arc::new(self.fallback_registry.clone()))
    }

    /// Reads a live snapshot of `builder-board`.
    pub async fn order_up_board(&self) -> Board {
        self.builder_page(0).await
    }

    pub(crate) async fn builder_page(&self, offset: u32) -> Board {
        if !matches!(self.builder.units, Units::Remote) {
            return builder_snapshot(&self.builder).await;
        }
        let now = self.now().unix_timestamp_nanos() as i64;
        let (remote, completed) = order_up_db::builder::snapshot(self.db.readers(), now, offset)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "remote Builder projections unavailable");
                (
                    RemoteBuilder {
                        coverage: Coverage::Unavailable,
                        capacity: BuilderCapacity {
                            coverage: Coverage::Unavailable,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    Vec::new(),
                )
            });
        let mut board = board::build(
            &Default::default(),
            &[],
            &Default::default(),
            Host {
                cores: 0,
                mem_total_gb: 0,
            },
            0,
            now as f64 / 1e9,
        );
        board.pool_gb = 0;
        board.pool_jobs = 0;
        if let Layout::Shared { slots, .. } = &mut board.layout {
            slots.clear();
        }
        board.running_count = remote.running - remote.coding;
        board.coding_count = remote.coding;
        board.waiting_count = remote.queued;
        board.attention_count = remote.degraded;
        if board.coding_count > 0 {
            board.coding_signal = SignalState::Moving;
        }
        if board.running_count > 0 {
            board.gate_signal = SignalState::Moving;
        } else if board.waiting_count + remote.provisioning > 0 {
            board.gate_signal = SignalState::Waiting;
        }
        board.remote = Some(remote);
        board.recent = completed
            .into_iter()
            .map(|row| Finished {
                project: row.repo,
                title: row.title,
                ok: matches!(row.outcome.as_str(), "passed" | "success" | "succeeded"),
                outcome: row.outcome,
                queued_minutes: None,
                ran_minutes: Some(row.duration_ns.max(0) as f64 / 60e9),
                ago_minutes: now.saturating_sub(row.finished_at_ns).max(0) as f64 / 60e9,
                lane: None,
                run: row.run_id,
                paseo_agent: None,
                paseo_url: None,
                paseo_app_url: None,
            })
            .collect();
        board
    }

    /// Reads aggregated kitchen throughput, bottleneck, and stuck-agent health diagnostics.
    ///
    /// Remote kitchens have no lab-gate files or Paseo home, so they get an empty gate
    /// report without touching the filesystem; persisted metrics come from
    /// `health_view`.
    pub async fn order_up_health(
        &self,
        hours: Option<u32>,
    ) -> order_up_board::health::HealthReport {
        if matches!(self.builder.units, Units::Remote) {
            let now = self.now().unix_timestamp_nanos() as f64 / 1e9;
            let window = order_up_board::health::normalize_window_hours(hours);
            let mut report = order_up_board::health::build(
                &[],
                &Default::default(),
                &[],
                now,
                window,
                None,
                None,
            );
            // Lab-gate slot capacity does not exist remotely; never show fixed free slots.
            report.scheduling = Default::default();
            return report;
        }
        order_up_board::web::health_snapshot(&self.builder, hours).await
    }

    /// Resolves the host's Paseo home directory (`PASEO_HOME` or `<home>/.paseo`).
    pub fn paseo_home_dir(&self) -> PathBuf {
        if self.fixed_now.is_some() {
            return self.builder.home.join(".paseo");
        }
        std::env::var_os("PASEO_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| self.builder.home.join(".paseo"))
    }

    /// Reads the host's Paseo server ID (used for direct thread links and origin binding).
    pub fn paseo_server_id(&self) -> Option<String> {
        if self.fixed_now.is_none() {
            if let Ok(raw) = std::env::var("PASEO_SERVER_ID") {
                let trimmed = raw.trim();
                if !trimmed.is_empty() && trimmed.len() <= 64 {
                    return Some(trimmed.to_owned());
                }
            }
        }
        let home_file = self.paseo_home_dir().join("server-id");
        if let Ok(raw) = std::fs::read_to_string(home_file) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && trimmed.len() <= 64 {
                return Some(trimmed.to_owned());
            }
        }
        order_up_board::source::read_paseo_server_id(&self.builder.home)
    }

    /// Loads or atomically creates the shared HMAC key for Paseo origin proofs.
    pub fn paseo_origin_secret(&self) -> Option<String> {
        order_up_controller::paseo_origin::load_or_create_origin_secret(&self.paseo_home_dir()).ok()
    }

    /// Directories searched for pinned-SHA benchmark suites (`benchmarks/<slug>/suite.{yaml,toml}`).
    pub fn benchmark_search_dirs(&self) -> Vec<PathBuf> {
        let mut dirs = Vec::new();
        if let Some(env_dir) = std::env::var_os("ORDER_UP_BENCHMARKS_DIR").filter(|v| !v.is_empty())
        {
            dirs.push(PathBuf::from(env_dir));
        }
        if let Some(ref projects_file) = self.projects_file {
            if let Some(parent) = projects_file.parent() {
                dirs.push(parent.join("benchmarks"));
                if let Some(grand) = parent.parent() {
                    dirs.push(grand.join("benchmarks"));
                }
            }
        }
        dirs.push(PathBuf::from("benchmarks"));
        if let Some(root) = &self.bundled_benchmarks {
            dirs.push(root.path().to_owned());
        }
        dirs
    }

    /// Reads a bounded, ANSI-stripped tail of `<logs_dir>/<run_id>.log` when present.
    ///
    /// Strictly validates `run_id` as an ASCII identifier, refuses symlinks, and caps the
    /// read at 16 KiB so large logs never threaten server memory limits.
    pub fn read_run_log_tail(&self, run_id: &str, max_lines: usize) -> Option<String> {
        use std::io::{Read, Seek, SeekFrom};

        const MAX_TAIL_BYTES: u64 = 16 * 1024;
        if run_id.is_empty()
            || run_id.len() > 128
            || !run_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return None;
        }
        let path = self.logs_dir.as_ref()?.join(format!("{run_id}.log"));
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            const O_NOFOLLOW: i32 = 0o400000;
            opts.custom_flags(O_NOFOLLOW);
        }
        #[cfg(not(target_os = "linux"))]
        {
            let meta = std::fs::symlink_metadata(&path).ok()?;
            if !meta.file_type().is_file() {
                return None;
            }
        }
        let mut file = opts.open(&path).ok()?;
        let meta = file.metadata().ok()?;
        if !meta.file_type().is_file() || meta.len() == 0 {
            return None;
        }
        let len = meta.len();
        let seeked = len > MAX_TAIL_BYTES;
        if seeked {
            file.seek(SeekFrom::End(-(MAX_TAIL_BYTES as i64))).ok()?;
        }
        let mut buf = Vec::with_capacity(len.min(MAX_TAIL_BYTES) as usize);
        file.take(MAX_TAIL_BYTES).read_to_end(&mut buf).ok()?;
        let raw = String::from_utf8_lossy(&buf);
        let cleaned = strip_ansi_and_controls(&raw);
        let mut lines: Vec<&str> = cleaned.lines().collect();
        if seeked && lines.len() > 1 {
            lines.remove(0);
        }
        let keep = max_lines.max(1);
        let start = lines.len().saturating_sub(keep);
        let out = lines[start..].join("\n").trim().to_owned();
        if out.is_empty() {
            None
        } else {
            Some(out)
        }
    }

    /// Computes canonical live badge counts for the top navigation bar matching `/signals` and `/api/v1/summary`.
    pub async fn nav_counts(&self) -> NavCounts {
        self.nav_counts_inner(None).await
    }

    /// Computes canonical live badge counts reusing an already-fetched [`Board`]
    /// snapshot so `/builder/events` never polls `order_up_board()` twice per tick.
    pub(crate) async fn nav_counts_with_board(&self, board: &Board) -> NavCounts {
        self.nav_counts_inner(Some(board)).await
    }

    async fn nav_counts_inner(&self, existing_board: Option<&Board>) -> NavCounts {
        let now = self.now();
        let now_unix = now.unix_timestamp() as f64;
        let registry = self.load_registry();
        let (runs_res, flow_res, fetched_board, nightly_res) = tokio::join!(
            self.db.runs_overview(now_unix),
            self.db
                .flow_map(&registry, &self.limits, now, 7, &self.live_environments),
            async {
                match existing_board {
                    Some(_) => None,
                    None => Some(self.order_up_board().await),
                }
            },
            self.db.nightly_sweep_state(),
        );
        let board = existing_board
            .or(fetched_board.as_ref())
            .expect("board provided or fetched");
        let nightly_failures = nightly_res.ok().map_or(0, |n| n.failing_targets().len());
        let (needs_call_runs, active_runs) = match runs_res {
            Ok(overview) => (overview.needs_call_count, overview.active_count),
            Err(_) => (0, 0),
        };
        let (open_offers, hold_signal) = match flow_res {
            Ok(flow) => {
                let offers = flow
                    .targets
                    .iter()
                    .flat_map(|t| &t.stations)
                    .flat_map(|s| &s.tickets)
                    .filter(|t| t.offer.is_some())
                    .count();
                (offers, usize::from(flow.shared.hold.is_some()))
            }
            Err(_) => (0, 0),
        };
        let needs_call = needs_call_runs + open_offers;
        let signals = needs_call_runs
            + open_offers
            + board.error_count
            + board.attention_count
            + board.stale.len()
            + nightly_failures
            + hold_signal;
        NavCounts {
            needs_call,
            active_runs,
            signals,
            builder_running: board.running_count,
            builder_waiting: board.waiting_count,
            builder_blocked: board.gate_blocked,
            builder_errors: board.error_count,
        }
    }
}

fn strip_ansi_and_controls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            if matches!(chars.peek(), Some('[')) {
                chars.next();
                for c in chars.by_ref() {
                    if ('@'..='~').contains(&c) {
                        break;
                    }
                }
            }
            continue;
        }
        if ch == '\r' || ch == '\n' || ch == '\t' || !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[tokio::test]
    async fn app_state_clones_by_arc_and_reads_watched_registry_lock_free() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (writer, writer_task) =
            OrderUpWriteDb::open(&db_path, order_up_db::DEFAULT_WRITE_CAPACITY, None)
                .await
                .unwrap();
        let db = writer.read_handle();
        drop(writer);
        drop(writer_task);

        let initial = ProjectRegistry::from_toml_str(
            r#"
version = 2

[targets.alpha]
name = "Alpha"
project = "ALP"
repository = "acme/alpha"
branch = "main"
deployment = "Manual."
"#,
        )
        .unwrap();
        let (tx, rx) = watch::channel(None);
        let state = AppState::with_registry_watch(
            AppStateInner {
                db,
                writer: None,
                controller: None,
                api_write_token: None,
                forecasts: None,
                builder: Arc::new(BuilderConfig {
                    home: tmp.path().to_path_buf(),
                    policy: tmp.path().join("missing-policy.toml"),
                    units: Units::Fixed {
                        states: HashMap::new(),
                        memory: HashMap::new(),
                    },
                    host: Some(Host {
                        cores: 4,
                        mem_total_gb: 16,
                    }),
                    now: Some(1_700_000_000.0),
                    allowed_hosts: vec![],
                    paseo_url: None,
                    paseo_cgroup: None,
                }),
                logs_dir: None,
                projects_file: Some(tmp.path().join("nonexistent-projects.toml")),
                bundled_benchmarks: None,
                fallback_registry: ProjectRegistry::default(),
                limits: Limits::default(),
                live_environments: vec![],
                allowed_hosts: vec![],
                paseo_url: None,
                host_alias: None,
                public_url: None,
                fleet: None,
                fixed_now: None,
                metrics: Arc::new(ServerMetrics::default()),
            },
            rx,
        );

        let cloned = state.clone();
        assert!(Arc::ptr_eq(&state.0, &cloned.0));
        // Before a valid registry loads, loaded_registry() stays None while load_registry() falls back.
        assert!(state.loaded_registry().is_none());
        assert!(state.load_registry().targets.is_empty());

        tx.send_replace(Some(Arc::new(initial)));
        let reg1 = state.load_registry();
        let reg2 = cloned.load_registry();
        assert!(Arc::ptr_eq(&reg1, &reg2));
        assert!(reg1.targets.contains_key("alpha"));
        assert!(state.loaded_registry().is_some());

        let updated = ProjectRegistry::from_toml_str(
            r#"
version = 2

[targets.beta]
name = "Beta"
project = "BET"
repository = "acme/beta"
branch = "main"
deployment = "Manual."
"#,
        )
        .unwrap();
        tx.send_replace(Some(Arc::new(updated)));
        let reg3 = cloned.load_registry();
        assert!(!reg3.targets.contains_key("alpha"));
        assert!(reg3.targets.contains_key("beta"));
    }
}
