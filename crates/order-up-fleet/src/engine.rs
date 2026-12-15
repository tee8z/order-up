//! Two-speed read engine inside `order-up-fleet`:
//! 1. **Live operational stream (~1-3s E2E):** watches LTX prefixes per developer,
//!    incrementally applies delta pages to a warm local `<dev_id>.work.db` ->
//!    atomic `<dev_id>.db` snapshot, extracts sanitized live state via
//!    [`sole_writer::ReadOnlyDatabase`], and broadcasts SSE wakeups over
//!    `tokio::sync::broadcast`.
//! 2. **Analytical warehouse (debounced 5-10s):** projects sanitized rows into
//!    Hive-partitioned Parquet (`warehouse/<table>/dev=<dev_id>/data.parquet`)
//!    for DuckDB company-wide analytics.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use order_up_core::digest::{
    filter_fleet_snapshot, merge_digests, ActivityDigest, FleetAnalytics, FleetAnalyticsWindow,
    FleetLandQueueItem, FleetReplicaHealth, FleetReplicaStatus, FleetSnapshot,
    FLEET_SCHEMA_VERSION,
};
use order_up_core::format_utc_seconds;
use order_up_core::test_health::{summarize_test_health, TestOutcomeObservation};
use time::OffsetDateTime;
use tokio::sync::{broadcast, RwLock};
use tokio_util::sync::CancellationToken;

use crate::config::EngineConfig;
use crate::ltx::{apply_ltx_to_warm_cache, decode_ltx, plan_ltx_catchup};
use crate::replica::{extract_replica, ReplicaExtract};
use crate::storage::LtxObjectStore;
use crate::warehouse::{AnalyticsError, FleetWarehouse};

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
    last_ltx_timestamp_ms: Option<i64>,
    last_synced_at: Option<OffsetDateTime>,
    last_error: Option<String>,
    owner: Option<String>,
    host_alias: Option<String>,
    repositories: Vec<String>,
    digest: Option<ActivityDigest>,
    land_queue: Vec<FleetLandQueueItem>,
    test_observations: Vec<TestOutcomeObservation>,
    open_flake_issues: BTreeMap<(String, String), String>,
    pending_extract: Option<ReplicaExtract>,
    dirty_since: Option<Instant>,
}

impl DevReplicaState {
    fn new(dev_id: String) -> Self {
        Self {
            dev_id,
            applied_txid: 0,
            last_ltx_timestamp_ms: None,
            last_synced_at: None,
            last_error: None,
            owner: None,
            host_alias: None,
            repositories: Vec::new(),
            digest: None,
            land_queue: Vec::new(),
            test_observations: Vec::new(),
            open_flake_issues: BTreeMap::new(),
            pending_extract: None,
            dirty_since: None,
        }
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
            owner: self.owner.clone(),
            host_alias: self.host_alias.clone(),
            last_txid: (self.applied_txid > 0).then_some(self.applied_txid),
            last_synced_at: self.last_synced_at.map(format_utc_seconds),
            lag_secs,
            health,
            last_error: self.last_error.clone(),
            repositories: self.repositories.clone(),
        }
    }
}

/// Shared two-speed fleet coordinator.
pub struct FleetEngine {
    store: Arc<dyn LtxObjectStore>,
    warehouse: FleetWarehouse,
    config: EngineConfig,
    replicas: RwLock<HashMap<String, DevReplicaState>>,
    live_tx: broadcast::Sender<()>,
    pub metrics: Arc<FleetMetrics>,
    fixed_now: Option<OffsetDateTime>,
}

impl FleetEngine {
    pub fn new(store: Arc<dyn LtxObjectStore>, config: EngineConfig) -> Arc<Self> {
        let warehouse_dir = config.work_dir.join("warehouse");
        let warehouse = FleetWarehouse::new(warehouse_dir, config.developers.clone());
        let (live_tx, _) = broadcast::channel(128);
        Arc::new(Self {
            store,
            warehouse,
            config,
            replicas: RwLock::new(HashMap::new()),
            live_tx,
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
        let (live_tx, _) = broadcast::channel(128);
        Arc::new(Self {
            store,
            warehouse,
            config,
            replicas: RwLock::new(HashMap::new()),
            live_tx,
            metrics: Arc::new(FleetMetrics::default()),
            fixed_now: Some(fixed_now),
        })
    }

    pub fn now(&self) -> OffsetDateTime {
        self.fixed_now.unwrap_or_else(OffsetDateTime::now_utc)
    }

    pub fn subscribe_live(&self) -> broadcast::Receiver<()> {
        self.live_tx.subscribe()
    }

    pub fn warehouse(&self) -> &FleetWarehouse {
        &self.warehouse
    }

    fn work_db_path(&self, dev_id: &str) -> PathBuf {
        self.config
            .work_dir
            .join("warm")
            .join(format!("{dev_id}.work.db"))
    }

    fn snapshot_db_path(&self, dev_id: &str) -> PathBuf {
        self.config
            .work_dir
            .join("warm")
            .join(format!("{dev_id}.db"))
    }

    /// Runs one poll pass across all discovered developers: applies any new LTX
    /// deltas incrementally, refreshes live slices immediately, and flushes
    /// debounced Parquet projections. Returns how many developers updated.
    pub async fn sync_once(&self) -> Result<usize> {
        let devs = self.store.list_developers().await?;
        let mut updated_devs = 0usize;

        for dev_id in devs {
            match self.sync_developer(&dev_id).await {
                Ok(true) => updated_devs += 1,
                Ok(false) => {}
                Err(err) => {
                    self.metrics
                        .ltx_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                    let mut guard = self.replicas.write().await;
                    let entry = guard
                        .entry(dev_id.clone())
                        .or_insert_with(|| DevReplicaState::new(dev_id.clone()));
                    entry.last_error = Some(err.to_string());
                }
            }
        }

        if updated_devs > 0 {
            let _ = self.live_tx.send(());
        }

        self.flush_due_parquet(false).await;
        Ok(updated_devs)
    }

    async fn sync_developer(&self, dev_id: &str) -> Result<bool> {
        let applied_txid = {
            let guard = self.replicas.read().await;
            guard.get(dev_id).map_or(0, |s| s.applied_txid)
        };
        let available = self.store.list_ltx_files(dev_id).await?;
        let plan = plan_ltx_catchup(applied_txid, &available);
        if plan.is_empty() {
            return Ok(false);
        }

        let work_path = self.work_db_path(dev_id);
        let snap_path = self.snapshot_db_path(dev_id);
        let mut latest_txid = applied_txid;
        let mut latest_ts_ms: Option<i64> = None;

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
            latest_ts_ms = Some(header.timestamp_ms);
            self.metrics
                .ltx_applied_total
                .fetch_add(1, Ordering::Relaxed);
        }

        let extract = extract_replica(dev_id, &snap_path).await?;
        let now = self.now();
        let digest = extract.build_digest(now, self.config.default_digest_hours);
        let land_queue = extract.land_queue_items();
        let test_observations = extract.test_observations();
        let repositories = extract.repositories();
        let open_flake_issues = extract.open_flake_issues.clone();

        {
            let mut guard = self.replicas.write().await;
            let state = guard
                .entry(dev_id.to_owned())
                .or_insert_with(|| DevReplicaState::new(dev_id.to_owned()));
            state.applied_txid = latest_txid;
            state.last_ltx_timestamp_ms = latest_ts_ms;
            state.last_synced_at = Some(now);
            state.last_error = None;
            state.owner = extract.meta.owner.clone();
            state.host_alias = extract.meta.host_alias.clone();
            state.repositories = repositories;
            state.digest = Some(digest);
            state.land_queue = land_queue;
            state.test_observations = test_observations;
            state.open_flake_issues = open_flake_issues;
            state.pending_extract = Some(extract);
            if state.dirty_since.is_none() {
                state.dirty_since = Some(Instant::now());
            }
        }
        Ok(true)
    }

    /// Flushes any pending developer extracts to Parquet whose debounce window
    /// elapsed (or all pending extracts when `force == true`).
    pub async fn flush_due_parquet(&self, force: bool) -> usize {
        let due: Vec<ReplicaExtract> = {
            let mut guard = self.replicas.write().await;
            let mut out = Vec::new();
            let debounce = self.config.parquet_debounce;
            for state in guard.values_mut() {
                let ready = match state.dirty_since {
                    Some(since) => force || since.elapsed() >= debounce,
                    None => false,
                };
                if ready {
                    if let Some(extract) = state.pending_extract.take() {
                        state.dirty_since = None;
                        out.push(extract);
                    }
                }
            }
            out
        };

        let mut projected = 0usize;
        for extract in due {
            let wh = self.warehouse.clone();
            let res = tokio::task::spawn_blocking(move || wh.project_replica(&extract)).await;
            match res {
                Ok(Ok(())) => {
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
    pub async fn snapshot_for(
        &self,
        allowed_repos: &BTreeSet<String>,
        window_hours: u32,
    ) -> FleetSnapshot {
        let now = self.now();
        let guard = self.replicas.read().await;
        let mut digests = Vec::new();
        let mut land_queue = Vec::new();
        let mut observations = Vec::new();
        let mut open_flakes = BTreeMap::new();
        let mut replicas = Vec::new();

        for state in guard.values() {
            replicas.push(state.status(
                now,
                self.config.replica_lag_warn_secs,
                self.config.replica_stale_secs,
            ));
            if let Some(ref d) = state.digest {
                digests.push(d.clone());
            }
            land_queue.extend(state.land_queue.iter().cloned());
            observations.extend(state.test_observations.iter().cloned());
            for (k, v) in &state.open_flake_issues {
                open_flakes.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
        drop(guard);

        replicas.sort_by(|a, b| a.dev_id.cmp(&b.dev_id));
        land_queue.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.repository.cmp(&b.repository))
                .then_with(|| a.pr_number.cmp(&b.pr_number))
        });

        let unfiltered_test_health = summarize_test_health(
            &observations,
            &open_flakes,
            None,
            None,
            None,
            self.config.test_health_window_days,
            200,
        );

        let full = FleetSnapshot {
            schema_version: FLEET_SCHEMA_VERSION,
            observed_at: format_utc_seconds(now),
            window_hours,
            digest: merge_digests(&digests, now, window_hours, None),
            land_queue,
            test_health: unfiltered_test_health,
            replicas,
        };

        filter_fleet_snapshot(&full, now, window_hours, Some(allowed_repos))
    }

    /// Runs DuckDB company-wide analytics filtered fail-closed by `allowed_repos`.
    pub async fn analytics_for(
        &self,
        allowed_repos: &BTreeSet<String>,
        window: FleetAnalyticsWindow,
        repo_filter: Option<String>,
        dev_filter: Option<String>,
    ) -> std::result::Result<FleetAnalytics, AnalyticsError> {
        // Flush any pending extracts before serving analytics if debounce is zero.
        if self.config.parquet_debounce.is_zero() {
            self.flush_due_parquet(true).await;
        }
        let open_flakes: BTreeMap<(String, String), String> = {
            let guard = self.replicas.read().await;
            let mut merged = BTreeMap::new();
            for state in guard.values() {
                for (k, v) in &state.open_flake_issues {
                    merged.entry(k.clone()).or_insert_with(|| v.clone());
                }
            }
            merged
        };

        let wh = self.warehouse.clone();
        let now = self.now();
        let allowed = allowed_repos.clone();
        let test_days = self.config.test_health_window_days;
        let started = Instant::now();
        let result = tokio::task::spawn_blocking(move || {
            wh.query_analytics(
                now,
                window,
                &allowed,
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
