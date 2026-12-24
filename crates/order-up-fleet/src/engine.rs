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

use anyhow::{ensure, Context, Result};
use order_up_core::digest::{
    FleetAnalytics, FleetAnalyticsWindow, FleetReplicaHealth, FleetReplicaStatus, FleetSnapshot,
    FleetSnapshotRows,
};
use order_up_core::format_utc_seconds;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use tokio::sync::{watch, Mutex};
use tokio_util::sync::CancellationToken;

use crate::auth::CallerIdentity;
use crate::config::{EngineConfig, SourceBinding};
use crate::ltx::{apply_ltx_to_work_db, decode_ltx, plan_ltx_catchup, LtxObjectRef};
use crate::replica::{extract_replica, LiveReplicaSlice, WarehousePayload};
use crate::storage::LtxObjectStore;
use crate::timeline;
use crate::warehouse::{AnalyticsError, FleetWarehouse, SourceAccess};

pub(crate) mod learning;
pub mod verification;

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

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
enum ObjectVersion {
    Listed(String),
    Content([u8; 32]),
}

impl ObjectVersion {
    fn from_object(obj: &LtxObjectRef, bytes: &[u8]) -> Self {
        match &obj.version {
            Some(version) => Self::Listed(version.clone()),
            None => Self::Content(Sha256::digest(bytes).into()),
        }
    }
}

type VerifiedChain = BTreeMap<String, ObjectVersion>;

/// The verified object list can change without replacing the live replica.
/// Cache its digest only for the lifetime of this immutable publication.
#[derive(Debug, Default)]
struct PublishedChain {
    objects: VerifiedChain,
    fingerprint: std::sync::OnceLock<[u8; 32]>,
}

impl From<VerifiedChain> for PublishedChain {
    fn from(objects: VerifiedChain) -> Self {
        Self {
            objects,
            fingerprint: Default::default(),
        }
    }
}

fn db_hash(path: &std::path::Path) -> Result<[u8; 32]> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 16384];
    loop {
        let len = file.read(&mut buffer)?;
        if len == 0 {
            return Ok(hash.finalize().into());
        }
        hash.update(&buffer[..len]);
    }
}

#[derive(Debug, Clone)]
struct DevReplicaState {
    dev_id: String,
    applied_txid: u64,
    chain: Arc<PublishedChain>,
    last_synced_at: Option<OffsetDateTime>,
    last_error: Option<String>,
    repositories: BTreeSet<String>,
    live: Arc<LiveReplicaSlice>,
    /// Historical Parquet-only tables awaiting debounced projection; cleared to
    /// `None` once projected so they are not retained permanently in RAM.
    pending_warehouse: Option<Arc<WarehousePayload>>,
    projected: bool,
    dirty_since: Option<Instant>,
}

impl DevReplicaState {
    fn mark_sync_failed(&mut self) {
        self.last_error = Some("replica sync failed".into());
    }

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

    fn health(
        &self,
        now: OffsetDateTime,
        lag_warn_secs: u64,
        stale_secs: u64,
    ) -> (Option<u64>, FleetReplicaHealth) {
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
        (lag_secs, health)
    }

    fn status(
        &self,
        now: OffsetDateTime,
        lag_warn_secs: u64,
        stale_secs: u64,
    ) -> FleetReplicaStatus {
        let (lag_secs, health) = self.health(now, lag_warn_secs, stale_secs);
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
    // Serialize writers to the warm cache. Keep the highest advertised txid
    // for this process even if identity validation removes the live extract.
    observed_tips: Mutex<BTreeMap<String, u64>>,
    // All app handles using this replica cache serialize cursor updates here.
    pub(crate) learning: Arc<Mutex<learning::Learning>>,
    /// Lock-free immutable snapshot map published via copy-on-write on rare sync updates.
    replicas: watch::Sender<Arc<BTreeMap<String, DevReplicaState>>>,
    pub metrics: Arc<FleetMetrics>,
    fixed_now: Option<OffsetDateTime>,
    #[cfg(test)]
    fixed_now_offset_secs: AtomicI64,
}

impl FleetEngine {
    pub fn new(store: Arc<dyn LtxObjectStore>, config: EngineConfig) -> Arc<Self> {
        let warehouse_dir = config.work_dir.join("warehouse");
        let warehouse = FleetWarehouse::new(warehouse_dir, config.developers.clone());
        let (replicas, _) = watch::channel(Arc::new(BTreeMap::new()));
        Arc::new(Self {
            store,
            warehouse,
            config,
            observed_tips: Mutex::default(),
            learning: Default::default(),
            replicas,
            metrics: Arc::new(FleetMetrics::default()),
            fixed_now: None,
            #[cfg(test)]
            fixed_now_offset_secs: AtomicI64::new(0),
        })
    }

    pub fn with_fixed_now(
        store: Arc<dyn LtxObjectStore>,
        config: EngineConfig,
        fixed_now: OffsetDateTime,
    ) -> Arc<Self> {
        let warehouse_dir = config.work_dir.join("warehouse");
        let warehouse = FleetWarehouse::new(warehouse_dir, config.developers.clone());
        let (replicas, _) = watch::channel(Arc::new(BTreeMap::new()));
        Arc::new(Self {
            store,
            warehouse,
            config,
            observed_tips: Mutex::default(),
            learning: Default::default(),
            replicas,
            metrics: Arc::new(FleetMetrics::default()),
            fixed_now: Some(fixed_now),
            #[cfg(test)]
            fixed_now_offset_secs: AtomicI64::new(0),
        })
    }

    fn replicas_snapshot(&self) -> Arc<BTreeMap<String, DevReplicaState>> {
        self.replicas.borrow().clone()
    }

    fn modify_replicas<R>(&self, f: impl FnOnce(&mut BTreeMap<String, DevReplicaState>) -> R) -> R {
        let mut out = None;
        self.replicas.send_modify(|arc_map| {
            let map = Arc::make_mut(arc_map);
            out = Some(f(map));
        });
        out.expect("send_modify always invokes closure")
    }

    pub fn now(&self) -> OffsetDateTime {
        let base = self.fixed_now.unwrap_or_else(OffsetDateTime::now_utc);
        #[cfg(test)]
        {
            base + time::Duration::seconds(self.fixed_now_offset_secs.load(Ordering::Acquire))
        }
        #[cfg(not(test))]
        {
            base
        }
    }

    #[cfg(test)]
    pub(crate) fn advance_test_clock(&self, secs: i64) {
        self.fixed_now_offset_secs.fetch_add(secs, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub(crate) fn seed_test_replica_synced_at(
        &self,
        dev_id: &str,
        repo: &str,
        synced_at: OffsetDateTime,
    ) {
        let live = Arc::new(LiveReplicaSlice {
            dev_id: dev_id.to_owned(),
            target_repositories: BTreeMap::from([("app".into(), repo.to_owned())]),
            imported_merges: Vec::new(),
            timeline: BTreeMap::new(),
            runs: Vec::new(),
            transitions: Vec::new(),
            test_outcomes: Vec::new(),
            land_queue: Vec::new(),
            rollouts: Vec::new(),
            open_flake_issues: BTreeMap::new(),
        });
        self.modify_replicas(|map| {
            map.insert(
                dev_id.to_owned(),
                DevReplicaState {
                    dev_id: dev_id.to_owned(),
                    applied_txid: 1,
                    chain: Arc::default(),
                    last_synced_at: Some(synced_at),
                    last_error: None,
                    repositories: BTreeSet::from([repo.to_owned()]),
                    live,
                    pending_warehouse: None,
                    projected: true,
                    dirty_since: None,
                },
            );
        });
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
        let mut tips = self.observed_tips.lock().await;
        let prefixes: BTreeSet<_> = match self.store.list_developers().await {
            Ok(prefixes) => prefixes.into_iter().collect(),
            Err(error) => {
                self.metrics
                    .ltx_errors_total
                    .fetch_add(1, Ordering::Relaxed);
                self.modify_replicas(|replicas| {
                    for state in replicas.values_mut() {
                        state.mark_sync_failed();
                    }
                });
                return Err(error);
            }
        };
        // Mark disappearances before waiting on any remaining source's I/O.
        self.modify_replicas(|replicas| {
            for source in self.config.sources.bindings() {
                if !prefixes.contains(&source.prefix) {
                    if let Some(state) = replicas.get_mut(&source.dev_id) {
                        self.metrics
                            .ltx_errors_total
                            .fetch_add(1, Ordering::Relaxed);
                        state.mark_sync_failed();
                    }
                }
            }
        });
        let mut updated_devs = 0usize;

        for prefix in prefixes {
            let Some(source) = self.config.sources.get(&prefix) else {
                continue;
            };
            let tip = tips.entry(source.dev_id.clone()).or_default();
            match self.sync_developer(source, tip).await {
                Ok(true) => updated_devs += 1,
                Ok(false) => {}
                Err(_) => {
                    self.metrics
                        .ltx_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                    self.modify_replicas(|replicas| {
                        if let Some(state) = replicas.get_mut(&source.dev_id) {
                            state.mark_sync_failed();
                        }
                    });
                }
            }
        }

        self.flush_due_parquet(false).await;
        Ok(updated_devs)
    }

    // A delta may omit the identity page, and unrelated kitchens can emit
    // identical deltas. Check the entire chain back to the verified snapshot.
    async fn chain_matches(&self, chain: &VerifiedChain, listing: &[LtxObjectRef]) -> Result<bool> {
        let mut matched = BTreeSet::new();
        for obj in listing {
            let Some(version) = chain.get(&obj.key) else {
                continue;
            };
            ensure!(matched.insert(&obj.key), "duplicate LTX key in listing");
            let same = match version {
                ObjectVersion::Listed(id) => obj.version.as_ref() == Some(id),
                ObjectVersion::Content(_) => {
                    let raw = self.store.get_listed_object(obj).await?;
                    ObjectVersion::from_object(obj, &raw) == *version
                }
            };
            if !same {
                return Ok(false);
            }
        }
        Ok(matched.len() == chain.len())
    }

    async fn sync_developer(&self, source: &SourceBinding, observed_tip: &mut u64) -> Result<bool> {
        let dev_id = source.dev_id.as_str();
        let available = self.store.list_ltx_files(&source.prefix).await?;
        let latest_txid = available
            .iter()
            .map(|obj| obj.max_txid)
            .max()
            .context("empty replica listing")?;
        // A shorter listing cannot resolve a previous gap or roll back a
        // rejected kitchen. Recovery must cover the highest tip we have seen.
        ensure!(latest_txid >= *observed_tip, "replica listing regressed");
        *observed_tip = latest_txid;
        let (applied_txid, prior) = {
            let replicas = self.replicas_snapshot();
            match replicas.get(dev_id) {
                Some(state) if state.last_error.is_some() => (state.applied_txid, None),
                Some(state) => (state.applied_txid, Some(state.chain.clone())),
                None => (0, None),
            }
        };
        // Only skip an idle poll after checking for silent source replacement.
        let (base, mut chain) = match prior {
            Some(chain) if self.chain_matches(&chain.objects, &available).await? => {
                if applied_txid == latest_txid {
                    return Ok(false);
                }
                (applied_txid, chain.objects.clone())
            }
            _ => (0, VerifiedChain::new()),
        };
        let plan = plan_ltx_catchup(base, &available);
        let first = plan.first().context("incomplete LTX chain")?;

        let work_path = self.work_db_path(&source.kitchen_id);
        let snap_path = self.snapshot_db_path(&source.kitchen_id);
        // A failed attempt may have left arbitrary pages in scratch space.
        // A snapshot truncates it, a delta starts from the committed image.
        if first.min_txid == 1 {
            chain.clear();
        } else {
            tokio::fs::copy(&snap_path, &work_path).await?;
        }

        let mut applied_count = 0;
        for obj in plan {
            let raw = self.store.get_listed_object(&obj).await?;
            if obj.max_txid > applied_txid {
                applied_count += 1;
            }
            chain.insert(obj.key.clone(), ObjectVersion::from_object(&obj, &raw));
            let wp = work_path.clone();
            tokio::task::spawn_blocking(move || {
                let ltx = decode_ltx(&raw)?;
                ensure!(
                    (ltx.header.min_txid, ltx.header.max_txid) == (obj.min_txid, obj.max_txid),
                    "LTX header disagrees with listed transaction range"
                );
                apply_ltx_to_work_db(&ltx, &wp)
            })
            .await??;
        }

        let extract = match extract_replica(source, &work_path).await {
            Ok(extract) => extract,
            Err(error) => {
                // A replaced or unidentifiable source invalidates even prior Parquet.
                self.modify_replicas(|replicas| {
                    replicas.remove(dev_id);
                });
                return Err(error);
            }
        };
        if applied_txid == latest_txid {
            // A successful replay confirms identity, but it is not a new write.
            // Keep the published bytes, sync age, metrics and projections intact.
            tokio::task::spawn_blocking(move || -> Result<()> {
                ensure!(
                    db_hash(&work_path)? == db_hash(&snap_path)?,
                    "replica changed at the same transaction"
                );
                std::fs::remove_file(work_path)?;
                Ok(())
            })
            .await??;
            self.modify_replicas(|replicas| {
                if let Some(state) = replicas.get_mut(dev_id) {
                    state.last_error = None;
                    state.chain = Arc::new(chain.into());
                }
            });
            return Ok(false);
        }
        tokio::fs::rename(&work_path, &snap_path).await?;
        let (live, warehouse) = extract.split();
        let live = Arc::new(live);
        let pending_warehouse = Some(Arc::new(warehouse));
        let synced_at = self.now();
        self.modify_replicas(|replicas| {
            let previous = replicas.get(dev_id);
            let projected = previous.is_some_and(|state| state.projected);
            let dirty_since = previous
                .and_then(|state| state.dirty_since)
                .or_else(|| Some(Instant::now()));
            replicas.insert(
                dev_id.to_owned(),
                DevReplicaState {
                    dev_id: dev_id.to_owned(),
                    applied_txid: latest_txid,
                    chain: Arc::new(chain.into()),
                    last_synced_at: Some(synced_at),
                    last_error: None,
                    repositories: source.target_repositories.values().cloned().collect(),
                    live,
                    pending_warehouse,
                    projected,
                    dirty_since,
                },
            );
        });
        self.metrics
            .ltx_applied_total
            .fetch_add(applied_count, Ordering::Relaxed);
        Ok(true)
    }

    /// Flushes any pending developer extracts to Parquet whose debounce window
    /// elapsed (or all pending extracts when `force == true`), then clears the
    /// transient Parquet-only warehouse payload from RAM.
    pub async fn flush_due_parquet(&self, force: bool) -> usize {
        let due: Vec<(Arc<LiveReplicaSlice>, Arc<WarehousePayload>)> =
            self.modify_replicas(|replicas| {
                let mut out = Vec::new();
                let debounce = self.config.parquet_debounce;
                for state in replicas.values_mut() {
                    let ready = match state.dirty_since {
                        Some(since) => force || since.elapsed() >= debounce,
                        None => false,
                    };
                    if ready {
                        state.dirty_since = None;
                        if let Some(payload) = state.pending_warehouse.clone() {
                            out.push((state.live.clone(), payload));
                        }
                    }
                }
                out
            });

        let mut projected = 0usize;
        for (live, payload) in due {
            let wh = self.warehouse.clone();
            let live_for_task = live.clone();
            let payload_for_task = payload.clone();
            let res = tokio::task::spawn_blocking(move || {
                wh.project_split(&live_for_task, &payload_for_task)
            })
            .await;
            match res {
                Ok(Ok(())) => {
                    self.modify_replicas(|replicas| {
                        if let Some(state) = replicas.get_mut(&live.dev_id) {
                            if Arc::ptr_eq(&live, &state.live) {
                                state.projected = true;
                                state.pending_warehouse = None;
                            }
                        }
                    });
                    projected += 1;
                    self.metrics
                        .parquet_projections_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(Err(_)) | Err(_) => {
                    // Re-arm dirty_since so transient Parquet errors retry rather than
                    // stranding the pending warehouse payload indefinitely.
                    self.modify_replicas(|replicas| {
                        if let Some(state) = replicas.get_mut(&live.dev_id) {
                            if state.dirty_since.is_none()
                                && state
                                    .pending_warehouse
                                    .as_ref()
                                    .is_some_and(|pending| Arc::ptr_eq(pending, &payload))
                            {
                                state.dirty_since = Some(Instant::now());
                            }
                        }
                    });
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
        self.run_watcher_with(shutdown, || std::future::ready(()))
            .await;
    }

    pub(crate) async fn run_watcher_with<F: std::future::Future<Output = ()>>(
        &self,
        shutdown: CancellationToken,
        after_sync: impl Fn() -> F,
    ) {
        let mut poll = tokio::time::interval(self.config.poll_interval);
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                _ = poll.tick() => {
                    let _ = self.sync_once().await;
                    after_sync().await;
                }
            }
        }
    }

    /// Builds a fail-closed filtered [`FleetSnapshot`] for the caller's `allowed_repos`.
    pub async fn snapshot_for(&self, caller: &CallerIdentity, window_hours: u32) -> FleetSnapshot {
        let now = self.now();
        let replicas = self.replicas_snapshot();
        let mut rows = FleetSnapshotRows::default();
        for state in replicas.values() {
            if state.access(caller).is_none() {
                continue;
            }
            rows.replicas.push(state.status(
                now,
                self.config.replica_lag_warn_secs,
                self.config.replica_stale_secs,
            ));
            let live = &state.live;
            rows.digests
                .push(live.build_digest(now, window_hours, &caller.allowed_repos));
            live.extend_land_queue_items_for(&caller.allowed_repos, &mut rows.land_queue);
            live.extend_test_observations_for(&caller.allowed_repos, &mut rows.observations);
            for (k, v) in &live.open_flake_issues {
                if caller.allows_repo(&k.0) {
                    rows.open_flakes
                        .entry(k.clone())
                        .or_insert_with(|| v.clone());
                }
            }
        }
        rows.into_snapshot(
            now,
            window_hours,
            self.config.test_health_window_days,
            &caller.allowed_repos,
        )
    }

    /// Snapshot immutable, authorized live slices lock-free. A restricted viewer
    /// must not be able to infer a source's health, even from a single boolean.
    pub(crate) async fn delivery_sources(
        &self,
        caller: &CallerIdentity,
        now: OffsetDateTime,
    ) -> (Vec<(Arc<LiveReplicaSlice>, Option<String>)>, bool) {
        let replicas = self.replicas_snapshot();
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
            let Some(state) = replicas.get(&binding.dev_id) else {
                partial = true;
                continue;
            };
            partial |= state.access(caller) != Some(SourceAccess::Full)
                || state
                    .health(
                        now,
                        self.config.replica_lag_warn_secs,
                        self.config.replica_stale_secs,
                    )
                    .1
                    != FleetReplicaHealth::Healthy;
            let team = self
                .config
                .developers
                .lookup(&binding.dev_id)
                .and_then(|d| d.team.clone());
            sources.push((state.live.clone(), team));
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
        let replicas = self.replicas_snapshot();
        let mut data = timeline::Snapshots::default();
        for binding in self.config.sources.bindings() {
            let repos = &binding.target_repositories;
            if !caller.allowed_developers.contains(&binding.dev_id)
                || !repos.values().any(|repo| query.accepts(caller, repo))
            {
                continue;
            }
            let Some(state) = replicas.get(&binding.dev_id) else {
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
                let (_, health) = state.health(
                    now,
                    self.config.replica_lag_warn_secs,
                    self.config.replica_stale_secs,
                );
                data.sources.push(timeline::Source {
                    name: state.dev_id.clone(),
                    status: query.status(caller, &state.live.timeline, health),
                    lag_ms: state.last_synced_at.map(|at| {
                        (now - at).whole_milliseconds().clamp(0, i64::MAX as i128) as i64
                    }),
                });
            }
            data.extracts.push(state.live.clone());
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
            let replicas = self.replicas_snapshot();
            for state in replicas.values() {
                let Some(access) = state.access(caller) else {
                    continue;
                };
                if dev_filter.as_ref().is_some_and(|dev| dev != &state.dev_id) {
                    continue;
                }
                if state.projected {
                    sources.insert(state.dev_id.clone(), access);
                    for (k, v) in &state.live.open_flake_issues {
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
        let replicas = self.replicas_snapshot();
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
        for (dev_id, state) in replicas.iter() {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SourceRegistry;
    use crate::storage::LocalLtxStore;
    use std::time::Duration;

    #[tokio::test]
    async fn pending_warehouse_is_cleared_after_flush_and_retries_after_error() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        let work_dir = dir.path().join("work");
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&work_dir).unwrap();
        let mut config = EngineConfig::new(work_dir.clone());
        config.parquet_debounce = Duration::from_secs(60);
        config.sources = SourceRegistry::new(&[SourceBinding {
            prefix: "alice".into(),
            kitchen_id: "00000000-0000-4000-8000-000000000001".into(),
            dev_id: "alice".into(),
            target_repositories: BTreeMap::from([("app".into(), "org/app".into())]),
        }])
        .unwrap();

        let now = time::macros::datetime!(2026-12-20 12:00:00 UTC);
        let engine =
            FleetEngine::with_fixed_now(Arc::new(LocalLtxStore::new(store_dir)), config, now);

        let live = Arc::new(LiveReplicaSlice {
            dev_id: "alice".into(),
            target_repositories: BTreeMap::from([("app".into(), "org/app".into())]),
            imported_merges: Vec::new(),
            timeline: BTreeMap::new(),
            runs: Vec::new(),
            transitions: Vec::new(),
            test_outcomes: Vec::new(),
            land_queue: Vec::new(),
            rollouts: Vec::new(),
            open_flake_issues: BTreeMap::new(),
        });
        let warehouse = Arc::new(WarehousePayload {
            coding_sessions: Vec::new(),
            verifier_events: Vec::new(),
            rounds: Vec::new(),
            eval_runs: Vec::new(),
            eval_trials: Vec::new(),
            work_lessons: Vec::new(),
            session_usage: Vec::new(),
            run_interventions: Vec::new(),
            sandbox_durations: Vec::new(),
            run_verifications: Vec::new(),
        });

        engine.modify_replicas(|map| {
            map.insert(
                "alice".into(),
                DevReplicaState {
                    dev_id: "alice".into(),
                    applied_txid: 1,
                    chain: Arc::default(),
                    last_synced_at: Some(now),
                    last_error: None,
                    repositories: BTreeSet::from(["org/app".into()]),
                    live,
                    pending_warehouse: Some(warehouse),
                    projected: false,
                    dirty_since: Some(Instant::now()),
                },
            );
        });
        assert!(engine.replicas_snapshot()["alice"]
            .pending_warehouse
            .is_some());

        // Block the warehouse root with a regular file to force a transient Parquet failure.
        let warehouse_root = work_dir.join("warehouse");
        std::fs::write(&warehouse_root, b"obstruction").unwrap();
        assert_eq!(engine.flush_due_parquet(true).await, 0);
        assert_eq!(
            engine.metrics.parquet_errors_total.load(Ordering::Relaxed),
            1
        );
        let after_err = engine.replicas_snapshot();
        assert!(!after_err["alice"].projected);
        assert!(after_err["alice"].pending_warehouse.is_some());
        assert!(
            after_err["alice"].dirty_since.is_some(),
            "failed Parquet flush must re-arm dirty_since for retry"
        );

        // Removing the obstruction allows the subsequent retry flush to succeed and free RAM.
        std::fs::remove_file(&warehouse_root).unwrap();
        assert_eq!(engine.flush_due_parquet(true).await, 1);
        let after = engine.replicas_snapshot();
        assert!(after["alice"].projected);
        assert!(after["alice"].pending_warehouse.is_none());
        assert!(after["alice"].dirty_since.is_none());

        // Second forced flush is a no-op with zero re-projections.
        assert_eq!(engine.flush_due_parquet(true).await, 0);
    }
}
