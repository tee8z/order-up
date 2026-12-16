//! Two-speed read engine inside `order-up-fleet`:
//! 1. **Live operational stream (~1-3s E2E):** watches LTX prefixes per developer,
//!    incrementally applies delta pages to a warm local `<kitchen_id>.work.db` ->
//!    atomic `<kitchen_id>.db` snapshot, extracts sanitized live state via
//!    [`sole_writer::ReadOnlyDatabase`] for authorized snapshots.
//! 2. **Analytical warehouse (debounced 5-10s):** projects sanitized rows into
//!    Hive-partitioned Parquet (`warehouse/<table>/dev=<dev_id>/data.parquet`)
//!    for DuckDB company-wide analytics.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use order_up_core::digest::{
    FleetAnalytics, FleetAnalyticsWindow, FleetReplicaHealth, FleetReplicaStatus, FleetSnapshot,
    FleetSnapshotRows,
};
use order_up_core::format_utc_seconds;
use time::OffsetDateTime;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use crate::auth::CallerIdentity;
use crate::config::{EngineConfig, SourceBinding};
use crate::ltx::{apply_ltx_to_warm_cache, decode_ltx, plan_ltx_catchup};
use crate::replica::{extract_replica, ReplicaExtract};
use crate::storage::LtxObjectStore;
use crate::timeline;
use crate::warehouse::{AnalyticsError, FleetWarehouse, SourceAccess};

/// Lock-free Prometheus telemetry for `GET /metrics`.
#[derive(Debug, Default)]
pub struct FleetMetrics {
    pub ltx_applied_total: AtomicU64,
    pub ltx_errors_total: AtomicU64,
    pub parquet_projections_total: AtomicU64,
    pub parquet_errors_total: AtomicU64,
    pub duckdb_queries_total: AtomicU64,
    pub duckdb_query_duration_ms_total: AtomicU64,
    pub sse_clients_connected: AtomicI64,
    pub auth_rejected_total: AtomicU64,
}

#[derive(Debug, Clone)]
struct DevReplicaState {
    dev_id: String,
    applied_txid: u64,
    last_synced_at: Option<OffsetDateTime>,
    last_error: Option<String>,
    repositories: BTreeSet<String>,
    extract: Arc<ReplicaExtract>,
    projected: bool,
    dirty_since: Option<Instant>,
}

impl DevReplicaState {
    fn access(&self, caller: &CallerIdentity) -> Option<SourceAccess> {
        if !caller.allowed_developers.contains(&self.dev_id)
            || !self
                .repositories
                .iter()
                .any(|repo| caller.allows_repo(repo))
        {
            return None;
        }
        Some(
            if self
                .repositories
                .iter()
                .all(|repo| caller.allows_repo(repo))
            {
                SourceAccess::Full
            } else {
                SourceAccess::Partial
            },
        )
    }

    fn status(
        &self,
        now: OffsetDateTime,
        lag_warn_secs: u64,
        stale_secs: u64,
    ) -> FleetReplicaStatus {
        let lag_secs = self
            .last_synced_at
            .map(|ts| (now - ts).whole_seconds().max(0) as u64);
        let health = if self.last_error.is_some() {
            FleetReplicaHealth::Error
        } else {
            match lag_secs {
                None => FleetReplicaHealth::Stale,
                Some(s) if s >= stale_secs => FleetReplicaHealth::Stale,
                Some(s) if s >= lag_warn_secs => FleetReplicaHealth::Lagging,
                Some(_) => FleetReplicaHealth::Healthy,
            }
        };
        FleetReplicaStatus {
            dev_id: self.dev_id.clone(),
            owner: Some(self.dev_id.clone()),
            host_alias: None,
            last_txid: (self.applied_txid > 0).then_some(self.applied_txid),
            last_synced_at: self.last_synced_at.map(format_utc_seconds),
            lag_secs,
            health,
            last_error: self.last_error.clone(),
            repositories: self.repositories.iter().cloned().collect(),
        }
    }
}

/// Shared two-speed fleet coordinator.
pub struct FleetEngine {
    store: Arc<dyn LtxObjectStore>,
    warehouse: FleetWarehouse,
    config: EngineConfig,
    replicas: RwLock<BTreeMap<String, DevReplicaState>>,
    pub metrics: Arc<FleetMetrics>,
    fixed_now: Option<OffsetDateTime>,
}

impl FleetEngine {
    pub fn new(store: Arc<dyn LtxObjectStore>, config: EngineConfig) -> Arc<Self> {
        let warehouse_dir = config.work_dir.join("warehouse");
        let warehouse = FleetWarehouse::new(warehouse_dir, config.developers.clone());
        Arc::new(Self {
            store,
            warehouse,
            config,
            replicas: RwLock::new(BTreeMap::new()),
            metrics: Arc::new(FleetMetrics::default()),
            fixed_now: None,
        })
    }

    pub fn with_fixed_now(
        store: Arc<dyn LtxObjectStore>,
        config: EngineConfig,
        fixed_now: OffsetDateTime,
    ) -> Arc<Self> {
        let warehouse_dir = config.work_dir.join("warehouse");
        let warehouse = FleetWarehouse::new(warehouse_dir, config.developers.clone());
        Arc::new(Self {
            store,
            warehouse,
            config,
            replicas: RwLock::new(BTreeMap::new()),
            metrics: Arc::new(FleetMetrics::default()),
            fixed_now: Some(fixed_now),
        })
    }

    pub fn now(&self) -> OffsetDateTime {
        self.fixed_now.unwrap_or_else(OffsetDateTime::now_utc)
    }

    pub fn warehouse(&self) -> &FleetWarehouse {
        &self.warehouse
    }

    fn work_db_path(&self, kitchen_id: &str) -> PathBuf {
        self.config
            .work_dir
            .join("warm")
            .join(format!("{kitchen_id}.work.db"))
    }

    fn snapshot_db_path(&self, kitchen_id: &str) -> PathBuf {
        self.config
            .work_dir
            .join("warm")
            .join(format!("{kitchen_id}.db"))
    }

    /// Runs one poll pass across all discovered developers: applies any new LTX
    /// deltas incrementally, refreshes live slices immediately, and flushes
    /// debounced Parquet projections. Returns how many developers updated.
    pub async fn sync_once(&self) -> Result<usize> {
        let devs = self.store.list_developers().await?;
        let mut updated_devs = 0usize;

        for prefix in devs {
            let Some(source) = self.config.sources.get(&prefix) else {
                continue;
            };
            match self.sync_developer(source).await {
                Ok(true) => updated_devs += 1,
                Ok(false) => {}
                Err(_) => {
                    self.metrics
                        .ltx_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                    if let Some(state) = self.replicas.write().await.get_mut(&source.dev_id) {
                        state.last_error = Some("replica sync failed".into());
                    }
                }
            }
        }

        self.flush_due_parquet(false).await;
        Ok(updated_devs)
    }

    async fn sync_developer(&self, source: &SourceBinding) -> Result<bool> {
        let dev_id = source.dev_id.as_str();
        let applied_txid = {
            let guard = self.replicas.read().await;
            guard.get(dev_id).map_or(0, |s| s.applied_txid)
        };
        let available = self.store.list_ltx_files(&source.prefix).await?;
        let plan = plan_ltx_catchup(applied_txid, &available);
        if plan.is_empty() {
            return Ok(false);
        }

        let work_path = self.work_db_path(&source.kitchen_id);
        let snap_path = self.snapshot_db_path(&source.kitchen_id);
        let mut latest_txid = applied_txid;

        for obj in plan {
            let raw = self.store.get_object(&obj.key).await?;
            let wp = work_path.clone();
            let sp = snap_path.clone();
            let header = tokio::task::spawn_blocking(move || -> Result<_> {
                let ltx = decode_ltx(&raw)?;
                apply_ltx_to_warm_cache(&ltx, &wp, &sp)?;
                Ok(ltx.header)
            })
            .await??;
            latest_txid = header.max_txid;
            self.metrics
                .ltx_applied_total
                .fetch_add(1, Ordering::Relaxed);
        }

        let extract = match extract_replica(source, &snap_path).await {
            Ok(extract) => Arc::new(extract),
            Err(error) => {
                // A replaced or unidentifiable source invalidates even prior Parquet.
                self.replicas.write().await.remove(dev_id);
                return Err(error);
            }
        };
        let mut guard = self.replicas.write().await;
        let previous = guard.get(dev_id);
        let projected = previous.is_some_and(|state| state.projected);
        let dirty_since = previous
            .and_then(|state| state.dirty_since)
            .or_else(|| Some(Instant::now()));
        guard.insert(
            dev_id.to_owned(),
            DevReplicaState {
                dev_id: dev_id.to_owned(),
                applied_txid: latest_txid,
                last_synced_at: Some(self.now()),
                last_error: None,
                repositories: source.target_repositories.values().cloned().collect(),
                extract,
                projected,
                dirty_since,
            },
        );
        Ok(true)
    }

    /// Flushes any pending developer extracts to Parquet whose debounce window
    /// elapsed (or all pending extracts when `force == true`).
    pub async fn flush_due_parquet(&self, force: bool) -> usize {
        let due: Vec<Arc<ReplicaExtract>> = {
            let mut guard = self.replicas.write().await;
            let mut out = Vec::new();
            let debounce = self.config.parquet_debounce;
            for state in guard.values_mut() {
                let ready = match state.dirty_since {
                    Some(since) => force || since.elapsed() >= debounce,
                    None => false,
                };
                if ready {
                    state.dirty_since = None;
                    out.push(state.extract.clone());
                }
            }
            out
        };

        let mut projected = 0usize;
        for extract in due {
            let wh = self.warehouse.clone();
            let pending = extract.clone();
            let res = tokio::task::spawn_blocking(move || wh.project_replica(&pending)).await;
            match res {
                Ok(Ok(())) => {
                    if let Some(state) = self.replicas.write().await.get_mut(&extract.dev_id) {
                        if Arc::ptr_eq(&extract, &state.extract) {
                            state.projected = true;
                        }
                    }
                    projected += 1;
                    self.metrics
                        .parquet_projections_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(Err(_)) | Err(_) => {
                    self.metrics
                        .parquet_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        projected
    }

    /// Background watcher loop running until `shutdown` is cancelled.
    pub async fn run_watcher(self: Arc<Self>, shutdown: CancellationToken) {
        let mut poll = tokio::time::interval(self.config.poll_interval);
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                _ = poll.tick() => {
                    let _ = self.sync_once().await;
                }
            }
        }
    }

    /// Builds a fail-closed filtered [`FleetSnapshot`] for the caller's `allowed_repos`.
    pub async fn snapshot_for(&self, caller: &CallerIdentity, window_hours: u32) -> FleetSnapshot {
        let now = self.now();
        let guard = self.replicas.read().await;
        let mut rows = FleetSnapshotRows::default();
        for state in guard.values() {
            if state.access(caller).is_none() {
                continue;
            }
            rows.replicas.push(state.status(
                now,
                self.config.replica_lag_warn_secs,
                self.config.replica_stale_secs,
            ));
            let extract = &state.extract;
            rows.digests
                .push(extract.build_digest(now, window_hours, &caller.allowed_repos));
            rows.land_queue.extend(extract.land_queue_items());
            rows.observations.extend(extract.test_observations());
            for (k, v) in &extract.open_flake_issues {
                rows.open_flakes
                    .entry(k.clone())
                    .or_insert_with(|| v.clone());
            }
        }
        drop(guard);
        rows.into_snapshot(
            now,
            window_hours,
            self.config.test_health_window_days,
            &caller.allowed_repos,
        )
    }

    /// Copy immutable, authorized snapshots under the lock. A restricted viewer
    /// must not be able to infer a source's health, even from a single boolean.
    pub(crate) async fn delivery_sources(
        &self,
        caller: &CallerIdentity,
        now: OffsetDateTime,
    ) -> (Vec<(Arc<ReplicaExtract>, Option<String>)>, bool) {
        let guard = self.replicas.read().await;
        let mut sources = Vec::new();
        let mut partial = false;
        for binding in self.config.sources.bindings() {
            if !caller.allowed_developers.contains(&binding.dev_id)
                || !binding
                    .target_repositories
                    .values()
                    .any(|repo| caller.allows_repo(repo))
            {
                continue;
            }
            let Some(state) = guard.get(&binding.dev_id) else {
                partial = true;
                continue;
            };
            partial |= state.access(caller) != Some(SourceAccess::Full)
                || state
                    .status(
                        now,
                        self.config.replica_lag_warn_secs,
                        self.config.replica_stale_secs,
                    )
                    .health
                    != FleetReplicaHealth::Healthy;
            let team = self
                .config
                .developers
                .lookup(&binding.dev_id)
                .and_then(|d| d.team.clone());
            sources.push((state.extract.clone(), team));
        }
        (sources, partial)
    }

    /// Only the fully authorized viewer can see the source-wide sync clock.
    pub(crate) async fn timeline_sources(
        &self,
        caller: &CallerIdentity,
        query: &timeline::Query,
        now: OffsetDateTime,
    ) -> timeline::Snapshots {
        let guard = self.replicas.read().await;
        let mut data = timeline::Snapshots::default();
        for binding in self.config.sources.bindings() {
            let repos = &binding.target_repositories;
            if !caller.allowed_developers.contains(&binding.dev_id)
                || !repos.values().any(|repo| query.accepts(caller, repo))
            {
                continue;
            }
            let Some(state) = guard.get(&binding.dev_id) else {
                if repos.values().all(|repo| caller.allows_repo(repo)) {
                    data.sources.push(timeline::Source {
                        name: binding.dev_id.clone(),
                        status: timeline::Status::Missing,
                        lag_ms: None,
                    });
                }
                continue;
            };
            let Some(access) = state.access(caller) else {
                continue;
            };
            if access == SourceAccess::Full {
                let status = state.status(
                    now,
                    self.config.replica_lag_warn_secs,
                    self.config.replica_stale_secs,
                );
                data.sources.push(timeline::Source {
                    name: state.dev_id.clone(),
                    status: query.status(caller, &state.extract.timeline, status.health),
                    lag_ms: state.last_synced_at.map(|at| {
                        (now - at).whole_milliseconds().clamp(0, i64::MAX as i128) as i64
                    }),
                });
            }
            data.extracts.push(state.extract.clone());
        }
        data
    }

    /// Runs DuckDB company-wide analytics filtered fail-closed by `allowed_repos`.
    pub async fn analytics_for(
        &self,
        caller: &CallerIdentity,
        window: FleetAnalyticsWindow,
        repo_filter: Option<String>,
        dev_filter: Option<String>,
    ) -> std::result::Result<FleetAnalytics, AnalyticsError> {
        // Flush any pending extracts before serving analytics if debounce is zero.
        if self.config.parquet_debounce.is_zero() {
            self.flush_due_parquet(true).await;
        }
        let dev_filter = dev_filter
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let mut sources = BTreeMap::new();
        let mut open_flakes = BTreeMap::new();
        {
            let guard = self.replicas.read().await;
            for state in guard.values() {
                let Some(access) = state.access(caller) else {
                    continue;
                };
                if dev_filter.as_ref().is_some_and(|dev| dev != &state.dev_id) {
                    continue;
                }
                if state.projected {
                    sources.insert(state.dev_id.clone(), access);
                    for (k, v) in &state.extract.open_flake_issues {
                        if caller.allows_repo(&k.0) {
                            open_flakes.entry(k.clone()).or_insert_with(|| v.clone());
                        }
                    }
                }
            }
            if dev_filter.is_some() && sources.is_empty() {
                return Err(AnalyticsError::ForbiddenDeveloper);
            }
        }

        let wh = self.warehouse.clone();
        let now = self.now();
        let allowed = caller.allowed_repos.clone();
        let test_days = self.config.test_health_window_days;
        let started = Instant::now();
        let result = tokio::task::spawn_blocking(move || {
            wh.query_analytics(
                now,
                window,
                &allowed,
                &sources,
                repo_filter.as_deref(),
                dev_filter.as_deref(),
                &open_flakes,
                test_days,
            )
        })
        .await
        .map_err(|e| AnalyticsError::Internal(e.into()))?;

        let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        self.metrics
            .duckdb_queries_total
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .duckdb_query_duration_ms_total
            .fetch_add(elapsed_ms, Ordering::Relaxed);
        result
    }

    /// Renders Prometheus text exposition metrics for `GET /metrics`.
    pub async fn render_metrics(&self) -> String {
        let now = self.now();
        let guard = self.replicas.read().await;
        let mut out = String::new();
        out.push_str("# TYPE order_up_fleet_ltx_applied_total counter\n");
        out.push_str(&format!(
            "order_up_fleet_ltx_applied_total {}\n",
            self.metrics.ltx_applied_total.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE order_up_fleet_ltx_errors_total counter\n");
        out.push_str(&format!(
            "order_up_fleet_ltx_errors_total {}\n",
            self.metrics.ltx_errors_total.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE order_up_fleet_parquet_projections_total counter\n");
        out.push_str(&format!(
            "order_up_fleet_parquet_projections_total {}\n",
            self.metrics
                .parquet_projections_total
                .load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE order_up_fleet_parquet_errors_total counter\n");
        out.push_str(&format!(
            "order_up_fleet_parquet_errors_total {}\n",
            self.metrics.parquet_errors_total.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE order_up_fleet_duckdb_queries_total counter\n");
        out.push_str(&format!(
            "order_up_fleet_duckdb_queries_total {}\n",
            self.metrics.duckdb_queries_total.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE order_up_fleet_duckdb_query_duration_ms_total counter\n");
        out.push_str(&format!(
            "order_up_fleet_duckdb_query_duration_ms_total {}\n",
            self.metrics
                .duckdb_query_duration_ms_total
                .load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE order_up_fleet_sse_clients_connected gauge\n");
        out.push_str(&format!(
            "order_up_fleet_sse_clients_connected {}\n",
            self.metrics.sse_clients_connected.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE order_up_fleet_auth_rejected_total counter\n");
        out.push_str(&format!(
            "order_up_fleet_auth_rejected_total {}\n",
            self.metrics.auth_rejected_total.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE order_up_fleet_replica_lag_seconds gauge\n");
        let mut dev_ids: Vec<&String> = guard.keys().collect();
        dev_ids.sort();
        for dev_id in dev_ids {
            let state = &guard[dev_id];
            if let Some(ts) = state.last_synced_at {
                let lag = (now - ts).whole_seconds().max(0);
                out.push_str(&format!(
                    "order_up_fleet_replica_lag_seconds{{dev=\"{dev_id}\"}} {lag}\n"
                ));
            }
        }
        out
    }
}
