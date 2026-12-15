//! Pure-Rust SQLite reservation/quiescence checks, systemd service control,
//! loopback HTTP health probes, and Paseo plugin checks.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use sole_writer::ReadOnlyDatabase;
use sqlx::Row;

// Matches order_up_db::controller_store::EXECUTING_STAGES + "claiming": stages where
// restarting order-up-server would interrupt active work. Parked runs ("needs_you")
// and terminal runs do not block a deploy.
const BUSY_STAGES: &[&str] = &[
    "claiming",
    "preparing",
    "coding",
    "packaging",
    "checking",
    "reviewing",
    "publishing",
];

// Active Land Queue states where order-up-server owns an in-flight rebase,
// local verification, or GitHub merge operation. Parked/waiting states
// ("queued", "blocked", "waiting_checks") and terminal states ("merged",
// "dequeued", "cancelled") are durable in SQLite and do not block a deploy.
const BUSY_LAND_QUEUE_STATES: &[&str] = &["rebasing", "verifying", "merging"];

// Active speculative verification lane state where a background lane task is
// currently running. "passed" lanes are persisted in SQLite waiting for
// promotion, and "failed"/"invalidated"/"promoted" are terminal.
const BUSY_SPECULATIVE_LANE_STATES: &[&str] = &["verifying"];

/// Ensure systemd `--user` calls have `XDG_RUNTIME_DIR` and `DBUS_SESSION_BUS_ADDRESS`.
pub fn user_systemd_env(base: &HashMap<String, String>) -> HashMap<String, String> {
    let mut env = base.clone();
    // SAFETY: geteuid() is always safe and side-effect free.
    let uid = unsafe { libc::geteuid() };
    let runtime_dir = env.get("XDG_RUNTIME_DIR").cloned().unwrap_or_else(|| {
        let candidate = format!("/run/user/{uid}");
        if Path::new(&candidate).is_dir() {
            env.insert("XDG_RUNTIME_DIR".to_string(), candidate.clone());
            candidate
        } else {
            String::new()
        }
    });
    if !runtime_dir.is_empty() && !env.contains_key("DBUS_SESSION_BUS_ADDRESS") {
        let bus = PathBuf::from(&runtime_dir).join("bus");
        if bus.exists() {
            env.insert(
                "DBUS_SESSION_BUS_ADDRESS".to_string(),
                format!("unix:path={}", bus.display()),
            );
        }
    }
    env
}

/// Resolve `runs.sqlite3` from `~/.config/{order-up,orderup,paseo-lific-kitchen}/config.json` (or default state dir).
pub fn resolve_runs_db_path(home: &Path) -> PathBuf {
    for rel in [
        ".config/order-up/config.json",
        ".config/orderup/config.json",
        ".config/paseo-lific-kitchen/config.json",
    ] {
        let cfg_path = home.join(rel);
        if let Ok(raw) = std::fs::read_to_string(&cfg_path)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(state) = val.get("state").and_then(|v| v.as_str())
        {
            let expanded = expand_tilde(state, home);
            return expanded.join("runs.sqlite3");
        }
    }
    home.join(".local/state/paseo-lific-kitchen/runs.sqlite3")
}

fn expand_tilde(raw: &str, home: &Path) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/") {
        home.join(rest)
    } else if raw == "~" {
        home.to_path_buf()
    } else {
        PathBuf::from(raw)
    }
}

async fn open_db_ro(db_path: &Path) -> Result<ReadOnlyDatabase> {
    ReadOnlyDatabase::open(db_path, 1)
        .await
        .with_context(|| format!("open read-only sqlite {}", db_path.display()))
}

/// Check the durable builder reservation in `runs.sqlite3` (`settings.execution_hold`).
/// Returns `Ok(None)` when released, `Ok(Some(reason))` when reserved, or `Err` if unreadable.
pub async fn check_builder_reservation(db_path: &Path) -> Result<Option<String>> {
    if !db_path.is_file() {
        bail!("runs database missing at {}", db_path.display());
    }
    let db = open_db_ro(db_path).await?;
    let row_res = sqlx::query("SELECT value FROM settings WHERE key = 'execution_hold'")
        .fetch_optional(db.readers())
        .await
        .context("query execution_hold");
    db.close().await;
    let Some(row) = row_res? else {
        bail!("builder reservation has not been explicitly configured");
    };
    let raw: String = row.try_get(0)?;
    let val: serde_json::Value = serde_json::from_str(&raw).context("parse execution_hold")?;
    let enabled = val
        .get("enabled")
        .and_then(|v| v.as_bool())
        .context("invalid execution_hold.enabled")?;
    if enabled {
        let reason = val
            .get("reason")
            .and_then(|v| v.as_str())
            .unwrap_or("Owner release is required.")
            .to_string();
        Ok(Some(reason))
    } else {
        Ok(None)
    }
}

async fn table_exists(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    table_name: &str,
) -> Result<bool> {
    let row = sqlx::query("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
        .bind(table_name)
        .fetch_optional(&mut **tx)
        .await
        .with_context(|| format!("check sqlite_master for {table_name}"))?;
    Ok(row.is_some())
}

/// Return active/busy run IDs, active Land Queue entries, and active speculative
/// verification lanes from `runs.sqlite3` (returns empty vec if DB does not exist yet).
pub async fn query_busy_runs(db_path: &Path) -> Result<Vec<String>> {
    if !db_path.is_file() {
        return Ok(Vec::new());
    }
    let db = open_db_ro(db_path).await?;
    let result = async {
        let mut tx = db.readers().begin().await.context("begin read snapshot")?;
        let inner = async {
            let mut busy = Vec::new();

            if table_exists(&mut tx, "runs").await? {
                let rows = sqlx::query("SELECT id, stage FROM runs")
                    .fetch_all(&mut *tx)
                    .await
                    .context("query runs stages")?;
                for row in rows {
                    let id: String = row.try_get(0)?;
                    let stage: String = row.try_get(1)?;
                    if BUSY_STAGES.contains(&stage.as_str()) {
                        busy.push(id);
                    }
                }
            }

            if table_exists(&mut tx, "land_queue").await? {
                let rows = sqlx::query(
                    "SELECT id, repository, pr_number, state \
                     FROM land_queue \
                     WHERE state IN ('rebasing', 'verifying', 'merging') \
                     ORDER BY id ASC",
                )
                .fetch_all(&mut *tx)
                .await
                .context("query active land_queue entries")?;
                for row in rows {
                    let id: i64 = row.try_get(0)?;
                    let repo: String = row.try_get(1)?;
                    let pr_number: i64 = row.try_get(2)?;
                    let state: String = row.try_get(3)?;
                    if BUSY_LAND_QUEUE_STATES.contains(&state.as_str()) {
                        busy.push(format!("land-queue:{id}({repo}#{pr_number}:{state})"));
                    }
                }
            }

            if table_exists(&mut tx, "land_speculative_lanes").await? {
                let rows = sqlx::query(
                    "SELECT id, repository, pr_number, lane_index, state \
                     FROM land_speculative_lanes \
                     WHERE state = 'verifying' \
                     ORDER BY id ASC",
                )
                .fetch_all(&mut *tx)
                .await
                .context("query active land_speculative_lanes")?;
                for row in rows {
                    let id: i64 = row.try_get(0)?;
                    let repo: String = row.try_get(1)?;
                    let pr_number: i64 = row.try_get(2)?;
                    let lane_index: i64 = row.try_get(3)?;
                    let state: String = row.try_get(4)?;
                    if BUSY_SPECULATIVE_LANE_STATES.contains(&state.as_str()) {
                        busy.push(format!(
                            "speculative-lane:{id}({repo}#{pr_number}:lane{lane_index}:{state})"
                        ));
                    }
                }
            }

            Ok(busy)
        }
        .await;
        let _ = tx.rollback().await;
        inner
    }
    .await;
    db.close().await;
    result
}

/// Probe a loopback HTTP/1.1 GET endpoint (`127.0.0.1:port` + `path`), returning `Ok(())` on 2xx.
pub fn probe_http_ok(port: u16, path: &str, timeout: Duration) -> Result<()> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse()?;
    let mut stream = TcpStream::connect_timeout(&addr, timeout)
        .with_context(|| format!("connect 127.0.0.1:{port}"))?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes())?;
    let mut buf = [0u8; 512];
    let n = stream.read(&mut buf)?;
    let head = String::from_utf8_lossy(&buf[..n]);
    let status_line = head.lines().next().unwrap_or("");
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if (200..300).contains(&code) {
        Ok(())
    } else {
        bail!("HTTP {code} from 127.0.0.1:{port}{path} ({status_line})")
    }
}

/// Check that a user systemd unit is `active` + `running` with a live MainPID.
pub fn check_unit_running(unit: &str, env: &HashMap<String, String>) -> Result<()> {
    let out = Command::new("systemctl")
        .args([
            "--user",
            "show",
            unit,
            "-p",
            "ActiveState",
            "-p",
            "SubState",
            "-p",
            "MainPID",
            "--value",
        ])
        .envs(env)
        .output()
        .with_context(|| format!("systemctl show {unit}"))?;
    if !out.status.success() {
        bail!(
            "systemctl show {unit} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let lines: Vec<&str> = std::str::from_utf8(&out.stdout)
        .unwrap_or("")
        .lines()
        .map(str::trim)
        .collect();
    let active = lines.first().copied().unwrap_or("");
    let sub = lines.get(1).copied().unwrap_or("");
    let pid: u32 = lines.get(2).and_then(|s| s.parse().ok()).unwrap_or(0);
    if active != "active" || sub != "running" || pid == 0 {
        bail!("{unit} is not running (ActiveState={active}, SubState={sub}, MainPID={pid})");
    }
    Ok(())
}

/// Restart a user systemd unit, clearing any prior start-limit counter first so
/// rapid deploy + rollback transitions never fail with `start-limit-hit`.
pub fn restart_unit(unit: &str, env: &HashMap<String, String>) -> Result<()> {
    let _ = Command::new("systemctl")
        .args(["--user", "reset-failed", unit])
        .envs(env)
        .output();
    let out = Command::new("systemctl")
        .args(["--user", "restart", unit])
        .envs(env)
        .output()
        .with_context(|| format!("systemctl restart {unit}"))?;
    if !out.status.success() {
        bail!(
            "systemctl --user restart {unit} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

/// Verify Paseo's `lific-inbox` plugin registration & optionally reload it.
pub fn check_paseo_plugin(
    paseo_bin: &str,
    plugin_dir: &Path,
    env: &HashMap<String, String>,
) -> Result<()> {
    let out = Command::new(paseo_bin)
        .args(["plugin", "ls", "--json"])
        .envs(env)
        .output();
    let Ok(out) = out else {
        return Ok(());
    };
    if !out.status.success() {
        return Ok(());
    }
    let Ok(items) = serde_json::from_slice::<serde_json::Value>(&out.stdout) else {
        return Ok(());
    };
    if let Some(arr) = items.as_array() {
        for item in arr {
            if item.get("id").and_then(|v| v.as_str()) == Some("lific-inbox") {
                if let Some(reg_path) = item.get("path").and_then(|v| v.as_str())
                    && let (Ok(a), Ok(b)) = (
                        std::fs::canonicalize(reg_path),
                        std::fs::canonicalize(plugin_dir),
                    )
                    && a != b
                {
                    bail!(
                        "lific-inbox is registered at {}, not {}",
                        reg_path,
                        plugin_dir.display()
                    );
                }
                if let Some(st) = item.get("status").and_then(|v| v.as_str())
                    && st == "error"
                {
                    bail!("lific-inbox plugin status is error");
                }
            }
        }
    }
    Ok(())
}

pub fn reload_paseo_plugin(paseo_bin: &str, env: &HashMap<String, String>) {
    let _ = Command::new(paseo_bin)
        .args(["plugin", "reload", "lific-inbox"])
        .envs(env)
        .output();
}

/// Poll `check_fn` until it succeeds or `timeout` elapses.
pub fn wait_until_healthy<F>(timeout: Duration, mut check_fn: F) -> Result<()>
where
    F: FnMut() -> Result<()>,
{
    let deadline = Instant::now() + timeout;
    let mut last_err = anyhow::anyhow!("health check timed out");
    loop {
        match check_fn() {
            Ok(()) => return Ok(()),
            Err(err) => {
                last_err = err;
                if Instant::now() >= deadline {
                    return Err(last_err);
                }
                std::thread::sleep(Duration::from_millis(300));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

    #[tokio::test]
    async fn reservation_and_busy_runs_reads_sqlite() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let opts = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new().connect_with(opts).await.unwrap();
        sqlx::query("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE runs (id TEXT PRIMARY KEY, stage TEXT NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('execution_hold', '{\"enabled\":false}')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO runs (id, stage) VALUES \
             ('r1', 'done'), ('r2', 'needs_you'), ('r3', 'cancelled'), \
             ('r4', 'coding'), ('r5', 'checking'), ('r6', 'claiming')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        assert_eq!(check_builder_reservation(&db_path).await.unwrap(), None);
        let mut busy = query_busy_runs(&db_path).await.unwrap();
        busy.sort();
        assert_eq!(busy, vec!["r4", "r5", "r6"]);

        // Verify ReadOnlyDatabase enforces PRAGMA query_only = ON and refuses writes.
        let ro = open_db_ro(&db_path).await.unwrap();
        assert!(ro.is_ready().await);
        let write_attempt = sqlx::query("DELETE FROM runs").execute(ro.readers()).await;
        assert!(write_attempt.is_err());
        ro.close().await;
    }

    async fn create_test_pool(db_path: &Path) -> sqlx::SqlitePool {
        let opts = SqliteConnectOptions::new()
            .filename(db_path)
            .create_if_missing(true);
        SqlitePoolOptions::new().connect_with(opts).await.unwrap()
    }

    async fn create_land_queue_table(pool: &sqlx::SqlitePool) {
        sqlx::query(
            "CREATE TABLE land_queue (
                id INTEGER PRIMARY KEY,
                repository TEXT NOT NULL,
                pr_number INTEGER NOT NULL,
                state TEXT NOT NULL
            )",
        )
        .execute(pool)
        .await
        .unwrap();
    }

    async fn create_speculative_lanes_table(pool: &sqlx::SqlitePool) {
        sqlx::query(
            "CREATE TABLE land_speculative_lanes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                repository TEXT NOT NULL,
                pr_number INTEGER NOT NULL,
                lane_index INTEGER NOT NULL,
                state TEXT NOT NULL
            )",
        )
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn busy_runs_blocks_on_active_land_queue_entries() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let pool = create_test_pool(&db_path).await;
        sqlx::query("CREATE TABLE runs (id TEXT PRIMARY KEY, stage TEXT NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        create_land_queue_table(&pool).await;
        sqlx::query(
            "INSERT INTO land_queue (id, repository, pr_number, state) VALUES \
             (1, 'example/order-up', 101, 'rebasing'), \
             (2, 'example/order-up', 102, 'verifying'), \
             (3, 'example/order-up', 103, 'merging'), \
             (4, 'example/order-up', 104, 'queued'), \
             (5, 'example/order-up', 105, 'blocked'), \
             (6, 'example/order-up', 106, 'waiting_checks'), \
             (7, 'example/order-up', 107, 'merged'), \
             (8, 'example/order-up', 108, 'dequeued'), \
             (9, 'example/order-up', 109, 'cancelled')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let busy = query_busy_runs(&db_path).await.unwrap();
        assert_eq!(
            busy,
            vec![
                "land-queue:1(example/order-up#101:rebasing)",
                "land-queue:2(example/order-up#102:verifying)",
                "land-queue:3(example/order-up#103:merging)",
            ]
        );
    }

    #[tokio::test]
    async fn busy_runs_ignores_non_blocking_land_queue_states() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let pool = create_test_pool(&db_path).await;
        sqlx::query("CREATE TABLE runs (id TEXT PRIMARY KEY, stage TEXT NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO runs (id, stage) VALUES ('r1', 'done'), ('r2', 'needs_you')")
            .execute(&pool)
            .await
            .unwrap();
        create_land_queue_table(&pool).await;
        sqlx::query(
            "INSERT INTO land_queue (id, repository, pr_number, state) VALUES \
             (1, 'example/order-up', 201, 'queued'), \
             (2, 'example/order-up', 202, 'blocked'), \
             (3, 'example/order-up', 203, 'waiting_checks'), \
             (4, 'example/order-up', 204, 'merged'), \
             (5, 'example/order-up', 205, 'dequeued'), \
             (6, 'example/order-up', 206, 'cancelled')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let busy = query_busy_runs(&db_path).await.unwrap();
        assert!(busy.is_empty(), "expected no busy entries, got {busy:?}");
    }

    #[tokio::test]
    async fn busy_runs_handles_missing_tables_and_missing_db() {
        let tmp = tempfile::tempdir().unwrap();

        // Missing DB file returns empty.
        let missing_db = tmp.path().join("does-not-exist.sqlite3");
        assert!(query_busy_runs(&missing_db).await.unwrap().is_empty());

        // Older schema: runs exists, land_queue and land_speculative_lanes do not.
        let older_db = tmp.path().join("older.sqlite3");
        let pool = create_test_pool(&older_db).await;
        sqlx::query("CREATE TABLE runs (id TEXT PRIMARY KEY, stage TEXT NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO runs (id, stage) VALUES ('r1', 'done')")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        assert!(query_busy_runs(&older_db).await.unwrap().is_empty());

        // land_queue exists without runs table: still checks land_queue independently.
        let lq_only_db = tmp.path().join("lq-only.sqlite3");
        let pool = create_test_pool(&lq_only_db).await;
        create_land_queue_table(&pool).await;
        sqlx::query(
            "INSERT INTO land_queue (id, repository, pr_number, state) VALUES \
             (11, 'example/order-up', 311, 'verifying')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
        assert_eq!(
            query_busy_runs(&lq_only_db).await.unwrap(),
            vec!["land-queue:11(example/order-up#311:verifying)"]
        );
    }

    #[tokio::test]
    async fn busy_runs_blocks_on_verifying_speculative_lanes_only() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("speculative.sqlite3");
        let pool = create_test_pool(&db_path).await;
        create_speculative_lanes_table(&pool).await;
        sqlx::query(
            "INSERT INTO land_speculative_lanes (id, repository, pr_number, lane_index, state) VALUES \
             (1, 'example/order-up', 401, 0, 'verifying'), \
             (2, 'example/order-up', 402, 1, 'passed'), \
             (3, 'example/order-up', 403, 2, 'failed'), \
             (4, 'example/order-up', 404, 3, 'invalidated'), \
             (5, 'example/order-up', 405, 4, 'promoted')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        assert_eq!(
            query_busy_runs(&db_path).await.unwrap(),
            vec!["speculative-lane:1(example/order-up#401:lane0:verifying)"]
        );

        // Once the verifying lane finishes (e.g. passed), deploy is no longer blocked.
        let pool = create_test_pool(&db_path).await;
        sqlx::query("UPDATE land_speculative_lanes SET state = 'passed' WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;

        assert!(query_busy_runs(&db_path).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn busy_runs_combines_runs_land_queue_and_speculative_lanes() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("combined.sqlite3");
        let pool = create_test_pool(&db_path).await;
        sqlx::query("CREATE TABLE runs (id TEXT PRIMARY KEY, stage TEXT NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        create_land_queue_table(&pool).await;
        create_speculative_lanes_table(&pool).await;

        sqlx::query("INSERT INTO runs (id, stage) VALUES ('run-9', 'coding'), ('run-10', 'done')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO land_queue (id, repository, pr_number, state) VALUES \
             (7, 'example/order-up', 501, 'merging')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO land_speculative_lanes (id, repository, pr_number, lane_index, state) VALUES \
             (3, 'example/order-up', 502, 1, 'verifying')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let busy = query_busy_runs(&db_path).await.unwrap();
        assert_eq!(
            busy,
            vec![
                "run-9",
                "land-queue:7(example/order-up#501:merging)",
                "speculative-lane:3(example/order-up#502:lane1:verifying)",
            ]
        );
    }
}
