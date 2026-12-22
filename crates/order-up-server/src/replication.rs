//! Optional Litestream replication confirmation that stays healthy while idle.
//!
//! Every minute the server asks the Litestream sidecar, over its
//! private control socket, to copy pending WAL frames into local LTX files and
//! report the newest local transaction (`POST /sync` with neither `wait` nor
//! `timeout`, so the daemon runs it under its own context and never rolls back
//! its long-running read transaction). It then reads the highest transaction
//! the replica covers with `litestream ltx`. A flush whose position the replica
//! covers is a success at the flush's time. An idle database is covered at
//! once, so it never looks stale; a busy one ages until its uploads catch up.
//! The check adds no database writes and never waits for an upload.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::actor::Actor;
use crate::state::AppState;

/// One confirmation per minute, as the reference collector runs.
const CHECK_INTERVAL: Duration = Duration::from_secs(60);
/// The daemon holds its sync lock while it writes a snapshot.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(60);
const LISTING_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_CONTROL_RESPONSE: usize = 1 << 20;
/// Bound how much stdout the server reads. Litestream itself buffers the
/// entire listing before it writes to stdout, so keep the replica compact.
const MAX_LISTING_BYTES: u64 = 8 << 20;
/// Maximum supported stale window in seconds.
pub const MAX_STALE_SECS: u64 = 7 * 86_400;
/// Retain every flush within the longest stale window, including both
/// endpoints and an extra tick when the monitor resumes after a delay.
const PENDING_LIMIT: usize = (MAX_STALE_SECS / CHECK_INTERVAL.as_secs()) as usize + 2;

/// Where to flush and what to compare against.
#[derive(Debug, Clone)]
pub struct ReplicationConfig {
    socket: PathBuf,
    database: PathBuf,
    replica: String,
    stale_after: Duration,
    program: PathBuf,
}

impl ReplicationConfig {
    /// `database` must be the absolute path the sidecar replicates.
    pub fn new(
        socket: PathBuf,
        database: PathBuf,
        replica: String,
        stale_after: Duration,
    ) -> Result<Self, String> {
        if !database.is_absolute() {
            return Err("--litestream-socket requires an absolute --db path".into());
        }
        if replica.starts_with('-') || !replica.contains("://") || replica.trim() != replica {
            return Err("--litestream-replica requires a replica URL".into());
        }
        Ok(Self {
            socket,
            database,
            replica,
            stale_after,
            program: PathBuf::from("litestream"),
        })
    }

    /// Use a specific Litestream binary instead of the one on `PATH`.
    #[cfg(test)]
    fn with_program(mut self, program: PathBuf) -> Self {
        self.program = program;
        self
    }

    pub fn stale_after(&self) -> Duration {
        self.stale_after
    }
}

/// Overall verdict. `Pending` means no check has finished yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicationState {
    Pending,
    Healthy,
    Lagging,
    Failed,
}

/// Snapshot served on `/api/v1/replication` and `/metrics`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplicationStatus {
    pub state: ReplicationState,
    /// Unix seconds of the latest finished check.
    pub last_attempt_at: Option<i64>,
    /// Unix seconds of the newest flush whose position the replica covers.
    pub last_success_at: Option<i64>,
    /// How far the replica lags the database, in seconds.
    pub lag_seconds: Option<i64>,
    pub stale_after_seconds: u64,
    /// Local position after the latest flush (omitted after a failed check).
    pub observed_txid: Option<u64>,
    /// Highest position the replica covers (omitted after a failed check).
    pub replicated_txid: Option<u64>,
    pub pending_positions: usize,
    /// A fixed category, never provider output: URLs and errors can hold
    /// credentials or object keys.
    pub error: Option<&'static str>,
}

/// Idle-safe bookkeeping of flushed positions and their coverage.
#[derive(Debug, Default)]
struct Tracker {
    pending: VecDeque<(u64, i64)>,
    last_success_at: Option<i64>,
    last_attempt_at: Option<i64>,
    observed: Option<u64>,
    replicated: Option<u64>,
    error: Option<&'static str>,
}

impl Tracker {
    fn flushed(&mut self, txid: u64, at: i64) {
        match self.pending.back_mut() {
            // The same position flushed again: covering it covers the newer flush.
            Some(last) if last.0 == txid => last.1 = at,
            Some(last) if last.0 > txid => {}
            _ => self.pending.push_back((txid, at)),
        }
        while self.pending.len() > PENDING_LIMIT {
            self.pending.pop_front();
        }
        self.observed = Some(txid);
    }

    fn replicated(&mut self, txid: u64, at: i64) {
        while let Some(&(position, flushed_at)) = self.pending.front() {
            if position > txid {
                break;
            }
            self.pending.pop_front();
            self.last_success_at = Some(
                self.last_success_at
                    .map_or(flushed_at, |s| s.max(flushed_at)),
            );
        }
        self.replicated = Some(txid);
        self.last_attempt_at = Some(at);
        self.error = None;
    }

    fn failed(&mut self, at: i64, error: &'static str) {
        self.last_attempt_at = Some(at);
        self.observed = None;
        self.replicated = None;
        self.error = Some(error);
    }

    fn summary(&self, stale_after: Duration) -> ReplicationSummary {
        ReplicationSummary {
            stale_after_seconds: stale_after.as_secs(),
            last_attempt_at: self.last_attempt_at,
            last_success_at: self.last_success_at,
            observed_txid: self.observed,
            replicated_txid: self.replicated,
            pending_positions: self.pending.len(),
            error: self.error,
        }
    }

    #[cfg(test)]
    fn status(&self, now: i64, stale_after: Duration) -> ReplicationStatus {
        self.summary(stale_after).status(now)
    }

    /// Publish both positions together. During a slow listing, readers keep
    /// seeing the previous completed check, including any failure.
    async fn confirm(
        &mut self,
        cell: &ReplicationCell,
        stale_after: Duration,
        observed: u64,
        at: i64,
        listing: impl std::future::Future<Output = Result<u64, &'static str>>,
    ) {
        let result = listing.await;
        let finished = now_unix();
        self.flushed(observed, at);
        match result {
            Ok(replicated) => self.replicated(replicated, finished),
            Err(error) => self.failed(finished, error),
        }
        cell.publish(self.summary(stale_after));
    }
}

/// Compact `Copy` snapshot published by the single-owner monitor task so
/// [`ReplicationCell::snapshot`] computes `lag_seconds` and `state` lock-free
/// without touching `Tracker`'s pending queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReplicationSummary {
    stale_after_seconds: u64,
    last_attempt_at: Option<i64>,
    last_success_at: Option<i64>,
    observed_txid: Option<u64>,
    replicated_txid: Option<u64>,
    pending_positions: usize,
    error: Option<&'static str>,
}

impl ReplicationSummary {
    fn pending(stale_after: Duration) -> Self {
        Self {
            stale_after_seconds: stale_after.as_secs(),
            last_attempt_at: None,
            last_success_at: None,
            observed_txid: None,
            replicated_txid: None,
            pending_positions: 0,
            error: None,
        }
    }

    fn status(self, now: i64) -> ReplicationStatus {
        let lag_seconds = self.last_success_at.map(|at| now.saturating_sub(at).max(0));
        let state = if self.error.is_some() {
            ReplicationState::Failed
        } else if self.last_attempt_at.is_none() {
            ReplicationState::Pending
        } else {
            match lag_seconds {
                Some(lag) if lag.unsigned_abs() <= self.stale_after_seconds => {
                    ReplicationState::Healthy
                }
                _ => ReplicationState::Lagging,
            }
        };
        ReplicationStatus {
            state,
            last_attempt_at: self.last_attempt_at,
            last_success_at: self.last_success_at,
            lag_seconds,
            stale_after_seconds: self.stale_after_seconds,
            observed_txid: self.observed_txid,
            replicated_txid: self.replicated_txid,
            pending_positions: self.pending_positions,
            error: self.error,
        }
    }
}

/// Shared lock-free slot for the monitor's latest summary. Unconfigured until
/// [`ReplicationCell::configure`] runs, so servers without Litestream report
/// nothing.
#[derive(Debug)]
pub struct ReplicationCell {
    tx: watch::Sender<Option<ReplicationSummary>>,
    rx: watch::Receiver<Option<ReplicationSummary>>,
}

impl Default for ReplicationCell {
    fn default() -> Self {
        let (tx, rx) = watch::channel(None);
        Self { tx, rx }
    }
}

impl ReplicationCell {
    pub fn configure(&self, stale_after: Duration) {
        self.tx.send_if_modified(|slot| {
            if slot.is_none() {
                *slot = Some(ReplicationSummary::pending(stale_after));
                true
            } else {
                false
            }
        });
    }

    /// `None` when replication is not configured.
    pub fn snapshot(&self, now: i64) -> Option<ReplicationStatus> {
        let summary = *self.rx.borrow();
        summary.map(|s| s.status(now))
    }

    fn publish(&self, summary: ReplicationSummary) {
        self.tx.send_replace(Some(summary));
    }
}

/// Privately owned pending-flush tracker for the monitor task (and stateful
/// multi-step tests), keeping the 10k-entry `VecDeque` off the reader path.
#[derive(Debug, Default)]
pub struct ReplicationTracker {
    tracker: Tracker,
}

impl ReplicationTracker {
    /// One confirmation: flush, compare with the replica's position, and
    /// publish the compact summary into `cell`.
    pub async fn check_once(&mut self, config: &ReplicationConfig, cell: &ReplicationCell) {
        cell.configure(config.stale_after);
        // Every change committed before this moment is in the flushed position.
        let at = now_unix();
        let flushed = tokio::time::timeout(FLUSH_TIMEOUT, flush(&config.socket, &config.database))
            .await
            .unwrap_or(Err("Litestream flush timed out"));
        let observed = match flushed {
            Ok(txid) => txid,
            Err(error) => {
                self.tracker.failed(now_unix(), error);
                cell.publish(self.tracker.summary(config.stale_after));
                return;
            }
        };
        let listing = replica_position(&config.program, &config.replica);
        self.tracker
            .confirm(cell, config.stale_after, observed, at, listing)
            .await;
    }
}

fn now_unix() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

/// Runs [`ReplicationTracker::check_once`] every minute until `shutdown`,
/// keeping `Tracker` privately owned by this monitor task.
pub async fn monitor(
    config: ReplicationConfig,
    cell: &ReplicationCell,
    shutdown: CancellationToken,
) {
    cell.configure(config.stale_after);
    let mut tracker = ReplicationTracker::default();
    let mut interval = tokio::time::interval(CHECK_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            _ = interval.tick() => {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    () = tracker.check_once(&config, cell) => {}
                }
            }
        }
    }
}

/// One confirmation using a fresh tracker: flush, then compare with the replica's position.
pub async fn check_once(config: &ReplicationConfig, cell: &ReplicationCell) {
    let mut tracker = ReplicationTracker::default();
    tracker.check_once(config, cell).await;
}

/// Asks the daemon to copy pending WAL into local LTX files and returns the
/// newest local transaction. Never waits for an upload.
async fn flush(socket: &Path, database: &Path) -> Result<u64, &'static str> {
    let path = database.to_str().ok_or("database path is not UTF-8")?;
    let body = serde_json::json!({ "path": path }).to_string();
    let request = format!(
        "POST /sync HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let unavailable = |_| "Litestream control socket unavailable";
    let mut stream = tokio::net::UnixStream::connect(socket)
        .await
        .map_err(unavailable)?;
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(unavailable)?;
    let mut raw = Vec::new();
    (&mut stream)
        .take(MAX_CONTROL_RESPONSE as u64 + 1)
        .read_to_end(&mut raw)
        .await
        .map_err(unavailable)?;
    if raw.len() > MAX_CONTROL_RESPONSE {
        return Err("oversized Litestream response");
    }
    let (status, body) = parse_http_response(&raw).ok_or("invalid Litestream response")?;
    if status != 200 {
        return Err("Litestream refused the flush");
    }
    parse_flush(&body, path)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FlushAckStatus {
    SyncedLocal,
    NoChange,
}

#[derive(Debug, Deserialize)]
struct FlushAck {
    path: String,
    status: FlushAckStatus,
    txid: u64,
}

fn parse_flush(body: &[u8], path: &str) -> Result<u64, &'static str> {
    let ack: FlushAck =
        serde_json::from_slice(body).map_err(|_| "invalid Litestream acknowledgement")?;
    let _ = ack.status;
    if ack.path != path {
        return Err("Litestream did not confirm a WAL flush");
    }
    Ok(ack.txid)
}

/// Splits an HTTP/1.x response into status and (de-chunked) body.
fn parse_http_response(raw: &[u8]) -> Option<(u16, Vec<u8>)> {
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = std::str::from_utf8(&raw[..split]).ok()?;
    let body = &raw[split + 4..];
    let mut lines = head.split("\r\n");
    let status_line = lines.next()?;
    let mut parts = status_line.splitn(3, ' ');
    if !parts.next()?.starts_with("HTTP/1.") {
        return None;
    }
    let status = parts.next()?.parse().ok()?;
    let chunked = lines.any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.trim().eq_ignore_ascii_case("transfer-encoding")
                && value.trim().eq_ignore_ascii_case("chunked")
        })
    });
    if !chunked {
        return Some((status, body.to_vec()));
    }
    let mut out = Vec::new();
    let mut rest = body;
    loop {
        let end = rest.windows(2).position(|w| w == b"\r\n")?;
        let size_text = std::str::from_utf8(&rest[..end]).ok()?;
        let size = usize::from_str_radix(size_text.split(';').next()?.trim(), 16).ok()?;
        rest = &rest[end + 2..];
        if size == 0 {
            return Some((status, out));
        }
        out.extend_from_slice(rest.get(..size)?);
        rest = rest.get(size + 2..)?;
    }
}

/// The highest transaction any LTX file in the replica covers, at any level.
/// Litestream compacts only uploaded files, so no level runs ahead of uploads.
async fn replica_position(program: &Path, replica: &str) -> Result<u64, &'static str> {
    let failed = |_| "cannot list the replica";
    // Suppress provider output. URLs and errors can contain credentials.
    let mut child = tokio::process::Command::new(program)
        .args(["ltx", "-level", "all", "-json", replica])
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(failed)?;
    let mut stdout = child.stdout.take().ok_or("cannot list the replica")?;
    let listing = async {
        let mut output = Vec::new();
        (&mut stdout)
            .take(MAX_LISTING_BYTES + 1)
            .read_to_end(&mut output)
            .await
            .map_err(failed)?;
        // An oversized listing can block the child on a full pipe. Stop
        // reading and let kill_on_drop terminate it instead of waiting.
        if output.len() as u64 > MAX_LISTING_BYTES {
            return Err("replica listing is too large");
        }
        let status = child.wait().await.map_err(failed)?;
        Ok::<_, &'static str>((output, status))
    };
    let (output, status) = tokio::time::timeout(LISTING_TIMEOUT, listing)
        .await
        .map_err(|_| "replica listing timed out")??;
    if !status.success() {
        return Err("cannot list the replica");
    }
    parse_listing(&output)
}

/// Typed `max_txid` representation emitted by `litestream ltx -json` (hex string or integer).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum MaxTxid {
    Hex(String),
    Numeric(u64),
}

impl MaxTxid {
    pub fn parse(&self) -> Result<u64, &'static str> {
        match self {
            Self::Hex(hex) => u64::from_str_radix(hex, 16).map_err(|_| "invalid replica listing"),
            Self::Numeric(n) => Ok(*n),
        }
    }
}

/// One typed file entry emitted by `litestream ltx -level all -json`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct LtxListingEntry {
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub max_txid: Option<MaxTxid>,
}

fn parse_listing(output: &[u8]) -> Result<u64, &'static str> {
    let files: Vec<LtxListingEntry> =
        serde_json::from_slice(output).map_err(|_| "invalid replica listing")?;
    let mut highest: Option<u64> = None;
    for file in &files {
        if file.size == Some(0) {
            continue;
        }
        let txid = file
            .max_txid
            .as_ref()
            .ok_or("invalid replica listing")?
            .parse()?;
        highest = Some(highest.map_or(txid, |h| h.max(txid)));
    }
    highest.ok_or("replica has no LTX files")
}

/// Response body when Litestream replication is not configured on this server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct UnconfiguredReplicationResponse {
    pub configured: bool,
}

/// Response body when Litestream replication is configured on this server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfiguredReplicationResponse {
    pub configured: bool,
    #[serde(flatten)]
    pub status: ReplicationStatus,
}

/// Typed wire response for `GET /api/v1/replication`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum ReplicationStatusResponse {
    Unconfigured(UnconfiguredReplicationResponse),
    Configured(ConfiguredReplicationResponse),
}

impl ReplicationStatusResponse {
    pub fn from_snapshot(snapshot: Option<ReplicationStatus>) -> Self {
        match snapshot {
            None => Self::Unconfigured(UnconfiguredReplicationResponse { configured: false }),
            Some(status) => Self::Configured(ConfiguredReplicationResponse {
                configured: true,
                status,
            }),
        }
    }
}

/// `GET /api/v1/replication`: the latest confirmation, or
/// `{"configured": false}` when this server runs without Litestream.
pub async fn replication_status(_actor: Actor, State(state): State<AppState>) -> Response {
    let body = ReplicationStatusResponse::from_snapshot(
        state
            .metrics
            .replication
            .snapshot(state.now().unix_timestamp()),
    );
    ([(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

/// Prometheus lines for `/metrics`. Position gauges are omitted after a failed
/// check because the remote position is unknown.
pub fn prometheus(status: &ReplicationStatus) -> String {
    let mut out = format!(
        "# HELP order_up_litestream_failed Whether the latest replication check could not flush the WAL or read the replica.\n\
         # TYPE order_up_litestream_failed gauge\n\
         order_up_litestream_failed {}\n\
         # HELP order_up_litestream_pending_positions Flushed positions the replica does not cover yet.\n\
         # TYPE order_up_litestream_pending_positions gauge\n\
         order_up_litestream_pending_positions {}\n",
        u8::from(status.state == ReplicationState::Failed),
        status.pending_positions,
    );
    let gauges = [
        (
            "last_success_timestamp_seconds",
            "Time of the newest flush the replica covers, or zero until the first confirmation.",
            Some(status.last_success_at.unwrap_or(0).to_string()),
        ),
        (
            "last_attempt_timestamp_seconds",
            "Time of the latest finished replication check.",
            status.last_attempt_at.map(|v| v.to_string()),
        ),
        (
            "observed_txid",
            "Local position after the latest flush.",
            status.observed_txid.map(|v| v.to_string()),
        ),
        (
            "replicated_txid",
            "Highest position an LTX file in the replica covers.",
            status.replicated_txid.map(|v| v.to_string()),
        ),
    ];
    for (name, help, value) in gauges {
        if let Some(value) = value {
            out.push_str(&format!(
                "# HELP order_up_litestream_{name} {help}\n\
                 # TYPE order_up_litestream_{name} gauge\n\
                 order_up_litestream_{name} {value}\n"
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const STALE: Duration = Duration::from_secs(900);

    #[test]
    fn idle_database_stays_healthy_across_checks() {
        let mut tracker = Tracker::default();
        for at in [1_000, 2_000, 3_000, 10_000] {
            // Nothing new: the flush reports the same position the replica holds.
            tracker.flushed(42, at);
            tracker.replicated(42, at + 1);
            let status = tracker.status(at + 1, STALE);
            assert_eq!(status.state, ReplicationState::Healthy, "{status:?}");
            assert_eq!(status.last_success_at, Some(at));
            assert_eq!(status.pending_positions, 0);
        }
    }

    #[test]
    fn writer_ahead_of_replica_ages_into_lagging_then_recovers() {
        let mut tracker = Tracker::default();
        tracker.flushed(10, 100);
        tracker.replicated(10, 101);
        tracker.flushed(20, 200);
        tracker.replicated(12, 201);
        let status = tracker.status(201, STALE);
        assert_eq!(status.state, ReplicationState::Healthy);
        assert_eq!(status.last_success_at, Some(100));
        assert_eq!(status.pending_positions, 1);
        // Uploads stall past the stale threshold.
        tracker.flushed(30, 1_500);
        tracker.replicated(12, 1_501);
        let status = tracker.status(1_501, STALE);
        assert_eq!(status.state, ReplicationState::Lagging);
        assert_eq!(status.lag_seconds, Some(1_401));
        assert_eq!(
            (status.observed_txid, status.replicated_txid),
            (Some(30), Some(12))
        );
        // The replica catches up with the older flush only.
        tracker.flushed(31, 1_600);
        tracker.replicated(30, 1_601);
        let status = tracker.status(1_601, STALE);
        assert_eq!(status.last_success_at, Some(1_500));
        assert_eq!(status.state, ReplicationState::Healthy);
        assert_eq!(status.pending_positions, 1);
    }

    #[test]
    fn failure_keeps_last_success_and_hides_positions() {
        let mut tracker = Tracker::default();
        assert_eq!(tracker.status(0, STALE).state, ReplicationState::Pending);
        tracker.flushed(5, 10);
        tracker.replicated(5, 11);
        tracker.failed(70, "cannot list the replica");
        let status = tracker.status(70, STALE);
        assert_eq!(status.state, ReplicationState::Failed);
        assert_eq!(status.last_success_at, Some(10));
        assert_eq!((status.observed_txid, status.replicated_txid), (None, None));
        let metrics = prometheus(&status);
        assert!(
            metrics.contains("order_up_litestream_failed 1\n"),
            "{metrics}"
        );
        assert!(metrics.contains("order_up_litestream_last_success_timestamp_seconds 10\n"));
        assert!(!metrics.contains("replicated_txid"), "{metrics}");
    }

    #[tokio::test]
    async fn listing_publishes_both_positions_only_when_complete() {
        let cell = ReplicationCell::default();
        cell.configure(STALE);
        let mut tracker = Tracker::default();
        tracker
            .confirm(&cell, STALE, 7, 100, async {
                Err("cannot list the replica")
            })
            .await;
        let failed = cell.snapshot(200).unwrap();
        assert_eq!(failed.state, ReplicationState::Failed);
        assert_eq!(failed.pending_positions, 1);
        assert_eq!(failed.observed_txid, None);

        tracker
            .confirm(&cell, STALE, 8, 200, async {
                assert_eq!(cell.snapshot(200).unwrap(), failed);
                Ok(7)
            })
            .await;
        let status = cell.snapshot(200).unwrap();
        assert_eq!(status.observed_txid, Some(8));
        assert_eq!(status.replicated_txid, Some(7));
        assert_eq!(status.last_success_at, Some(100));
        assert_eq!(status.pending_positions, 1);

        // Lock-free snapshot computes lag and transitions Healthy -> Lagging dynamically as `now` advances.
        assert_eq!(
            cell.snapshot(1_000).unwrap().state,
            ReplicationState::Healthy
        );
        let aged = cell.snapshot(1_001).unwrap();
        assert_eq!(aged.state, ReplicationState::Lagging);
        assert_eq!(aged.lag_seconds, Some(901));
    }

    #[test]
    fn age_alert_has_a_timestamp_even_before_first_confirmation() {
        let mut tracker = Tracker::default();
        tracker.flushed(2, 100);
        tracker.replicated(1, 101);
        let lagging = tracker.status(101, STALE);
        tracker.failed(160, "cannot list the replica");
        let failed = tracker.status(160, STALE);
        assert_eq!(lagging.state, ReplicationState::Lagging);
        assert_eq!(failed.state, ReplicationState::Failed);
        for status in [lagging, failed] {
            assert_eq!(status.last_success_at, None);
            assert!(prometheus(&status)
                .contains("order_up_litestream_last_success_timestamp_seconds 0\n"));
        }
    }

    #[test]
    fn advancing_replica_at_longest_allowed_delay_stays_healthy() {
        let mut tracker = Tracker::default();
        let interval = CHECK_INTERVAL.as_secs();
        let delay = MAX_STALE_SECS / interval;
        for txid in 1..=delay + 3 {
            let at = (txid * interval) as i64;
            tracker.flushed(txid, at);
            tracker.replicated(txid.saturating_sub(delay).max(1), at);
        }
        let now = ((delay + 3) * interval) as i64;
        let status = tracker.status(now, Duration::from_secs(MAX_STALE_SECS));
        assert_eq!(status.last_success_at, Some((3 * interval) as i64));
        assert_eq!(status.lag_seconds, Some(MAX_STALE_SECS as i64));
        assert_eq!(status.state, ReplicationState::Healthy);
    }

    #[test]
    fn pending_positions_are_bounded() {
        let mut tracker = Tracker::default();
        for txid in 1..=(PENDING_LIMIT as u64 + 10) {
            tracker.flushed(txid, txid as i64);
        }
        assert_eq!(tracker.pending.len(), PENDING_LIMIT);
    }

    #[test]
    fn unconfigured_cell_reports_nothing() {
        let cell = ReplicationCell::default();
        assert_eq!(cell.snapshot(0), None);
        cell.configure(STALE);
        assert_eq!(cell.snapshot(0).unwrap().state, ReplicationState::Pending);
    }

    #[test]
    fn flush_acknowledgement_must_match_the_database() {
        let ok = br#"{"path":"/data/runs.sqlite3","status":"synced_local","txid":17}"#;
        assert_eq!(parse_flush(ok, "/data/runs.sqlite3"), Ok(17));
        let idle = br#"{"path":"/data/runs.sqlite3","status":"no_change","txid":17}"#;
        assert_eq!(parse_flush(idle, "/data/runs.sqlite3"), Ok(17));
        for bad in [
            &br#"{"path":"/data/other.sqlite3","status":"synced_local","txid":17}"#[..],
            br#"{"path":"/data/runs.sqlite3","status":"error","txid":17}"#,
            br#"{"path":"/data/runs.sqlite3","status":"synced_local","txid":-1}"#,
            br#"[]"#,
        ] {
            assert!(parse_flush(bad, "/data/runs.sqlite3").is_err());
        }
    }

    #[test]
    fn http_responses_parse_with_length_or_chunks() {
        let plain = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
        assert_eq!(parse_http_response(plain), Some((200, b"{}".to_vec())));
        let chunked =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n{\"a\r\n4\r\n\":1}\r\n0\r\n\r\n";
        assert_eq!(
            parse_http_response(chunked),
            Some((200, b"{\"a\":1}".to_vec()))
        );
        assert_eq!(parse_http_response(b"garbage"), None);
        let refused = b"HTTP/1.1 500 Internal Server Error\r\n\r\n";
        assert_eq!(parse_http_response(refused).map(|r| r.0), Some(500));
    }

    #[test]
    fn listing_reports_the_highest_covered_position() {
        let listing = br#"[
            {"level":0,"min_txid":"0000000000000005","max_txid":"0000000000000006","size":10},
            {"level":1,"min_txid":"0000000000000001","max_txid":"000000000000000a","size":99},
            {"level":0,"min_txid":"000000000000000b","max_txid":"000000000000000c","size":0}
        ]"#;
        assert_eq!(parse_listing(listing), Ok(10));
        // Numeric `max_txid` is also supported alongside hex strings.
        assert_eq!(parse_listing(br#"[{"max_txid":42,"size":10}]"#), Ok(42));
        assert!(parse_listing(b"[]").is_err());
        assert!(parse_listing(br#"[{"max_txid":"zz"}]"#).is_err());
        assert!(parse_listing(br#"[{"size":10}]"#).is_err());
        assert!(parse_listing(b"not json").is_err());

        // Typed ReplicationStatusResponse preserves exact wire JSON shape.
        assert_eq!(
            serde_json::to_value(ReplicationStatusResponse::from_snapshot(None)).unwrap(),
            serde_json::json!({ "configured": false })
        );
        let mut tracker = Tracker::default();
        tracker.flushed(9, 100);
        tracker.replicated(9, 101);
        let configured = serde_json::to_value(ReplicationStatusResponse::from_snapshot(Some(
            tracker.status(101, STALE),
        )))
        .unwrap();
        assert_eq!(configured["configured"], true);
        assert_eq!(configured["state"], "healthy");
        assert_eq!(configured["observed_txid"], 9);
        assert_eq!(configured["replicated_txid"], 9);
    }

    #[test]
    fn config_rejects_relative_database_and_bad_urls() {
        let socket = PathBuf::from("/run/litestream.sock");
        let ok = ReplicationConfig::new(
            socket.clone(),
            PathBuf::from("/data/runs.sqlite3"),
            "s3://bucket/order-up/dev-a/runs".into(),
            STALE,
        );
        assert!(ok.is_ok());
        assert!(ReplicationConfig::new(
            socket.clone(),
            "runs.sqlite3".into(),
            "s3://b/p".into(),
            STALE
        )
        .is_err());
        for bad in ["-config", "bucket/path", " s3://b/p"] {
            assert!(ReplicationConfig::new(
                socket.clone(),
                "/d/r.sqlite3".into(),
                bad.into(),
                STALE
            )
            .is_err());
        }
    }

    #[tokio::test]
    async fn check_once_reports_an_unreachable_socket_as_failed() {
        let dir = tempfile::tempdir().unwrap();
        let config = ReplicationConfig::new(
            dir.path().join("missing.sock"),
            dir.path().join("runs.sqlite3"),
            "file:///nowhere".into(),
            STALE,
        )
        .unwrap();
        let cell = ReplicationCell::default();
        check_once(&config, &cell).await;
        let status = cell.snapshot(now_unix()).unwrap();
        assert_eq!(status.state, ReplicationState::Failed);
        assert_eq!(status.error, Some("Litestream control socket unavailable"));
    }

    #[tokio::test]
    async fn check_once_flushes_over_the_socket_and_compares_the_replica() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let database = dir.path().join("runs.sqlite3");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let path = database.to_str().unwrap().to_owned();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = vec![0u8; 4096];
                let n = stream.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..n]).into_owned();
                assert!(request.starts_with("POST /sync HTTP/1.1\r\n"), "{request}");
                assert!(
                    !request.contains("wait"),
                    "never a blocking sync: {request}"
                );
                let body = format!(r#"{{"path":"{path}","status":"no_change","txid":9}}"#);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        // A fake `litestream ltx` that reports the replica at the same position.
        let shell = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join("sh"))
            .find(|sh| sh.is_absolute() && sh.is_file())
            .expect("tests require sh on PATH");
        let program = dir.path().join("litestream");
        std::fs::write(
            &program,
            format!(
                "#!{}\n[ \"$1\" = ltx ] || exit 70\necho '[{{\"level\":1,\"max_txid\":\"0000000000000009\",\"size\":5}}]'\n",
                shell.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config =
            ReplicationConfig::new(socket, database, "s3://b/order-up/dev-a".into(), STALE)
                .unwrap()
                .with_program(program);
        let cell = ReplicationCell::default();
        check_once(&config, &cell).await;
        check_once(&config, &cell).await;
        server.await.unwrap();
        let status = cell.snapshot(now_unix()).unwrap();
        assert_eq!(status.state, ReplicationState::Healthy, "{status:?}");
        assert_eq!(
            (status.observed_txid, status.replicated_txid),
            (Some(9), Some(9))
        );
        assert_eq!(status.pending_positions, 0);
    }
}
