//! Read the durable builder reservation before any new agent build work.
//!
//! Ports `factory/builder_slot.py` and `factory/paths.py`.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value;
use sole_writer::ReadOnlyDatabase;
use sqlx::Executor;

/// Standard order up config path relative to `$HOME`.
pub const DEFAULT_CONFIG: &str = ".config/order-up/config.json";
/// Legacy config path from before the rename (read-only fallback).
pub const FORMER_CONFIG: &str = ".config/paseo-lific-factory/config.json";

/// Parsed `execution_hold` setting from `runs.sqlite3`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reservation {
    pub enabled: bool,
    pub reason: String,
}

/// Resolve the operator's home directory from `$HOME`.
pub fn home_dir() -> Result<PathBuf> {
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        return Ok(PathBuf::from(home));
    }
    // Fall back to passwd entry for the real UID if $HOME is unset.
    // SAFETY: `getpwuid` returns a pointer to static passwd data or null.
    let uid = unsafe { libc::getuid() };
    let pw = unsafe { libc::getpwuid(uid) };
    if !pw.is_null() {
        let dir = unsafe { (*pw).pw_dir };
        if !dir.is_null() {
            let bytes = unsafe { std::ffi::CStr::from_ptr(dir) }.to_bytes();
            if !bytes.is_empty() {
                use std::os::unix::ffi::OsStrExt;
                return Ok(PathBuf::from(std::ffi::OsStr::from_bytes(bytes)));
            }
        }
    }
    bail!("Cannot determine home directory")
}

/// Resolve the order up configuration file path (`ORDER_UP_CONFIG` override, else
/// `~/.config/order-up/config.json`, falling back to the legacy path if only it exists).
pub fn config_file(home: Option<&Path>) -> Result<PathBuf> {
    if let Ok(override_path) = std::env::var("ORDER_UP_CONFIG")
        && !override_path.is_empty()
    {
        return Ok(PathBuf::from(override_path));
    }
    let home = match home {
        Some(path) => path.to_path_buf(),
        None => home_dir()?,
    };
    let current = home.join(DEFAULT_CONFIG);
    let former = home.join(FORMER_CONFIG);
    if !current.exists() && former.exists() {
        Ok(former)
    } else {
        Ok(current)
    }
}

/// Expand leading `~` or `~/` using `home`.
pub fn expand_user(raw: &str, home: &Path) -> PathBuf {
    if raw == "~" {
        home.to_path_buf()
    } else if let Some(rest) = raw.strip_prefix("~/") {
        home.join(rest)
    } else {
        PathBuf::from(raw)
    }
}

/// Read the `execution_hold` setting from `<state>/runs.sqlite3` read-only.
pub fn reservation(home: Option<&Path>) -> Result<Reservation> {
    let resolved_home = match home {
        Some(path) => path.to_path_buf(),
        None => home_dir()?,
    };
    let cfg_path = config_file(Some(&resolved_home))?;
    let raw = std::fs::read_to_string(&cfg_path)
        .with_context(|| format!("reading {}", cfg_path.display()))?;
    let config: Value =
        serde_json::from_str(&raw).with_context(|| format!("parsing {}", cfg_path.display()))?;
    let state = config
        .get("state")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing 'state' key in {}", cfg_path.display()))?;
    let database = expand_user(state, &resolved_home).join("runs.sqlite3");
    if !database.is_file() {
        bail!("Queue database is missing: {}", database.display());
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?;

    rt.block_on(read_execution_hold(&database))
}

async fn read_execution_hold(database: &Path) -> Result<Reservation> {
    let db = ReadOnlyDatabase::open(database, 1)
        .await
        .with_context(|| format!("opening {} read-only", database.display()))?;

    let result = async {
        let mut conn = db.readers().acquire().await?;
        conn.execute("PRAGMA trusted_schema = OFF").await?;
        let row: Option<(String,)> =
            sqlx::query_as("SELECT value FROM settings WHERE key = 'execution_hold'")
                .fetch_optional(&mut *conn)
                .await?;
        let Some((value,)) = row else {
            bail!("Builder reservation has not been explicitly configured");
        };
        let hold: Value = serde_json::from_str(&value).context("parsing execution_hold JSON")?;
        let enabled = match hold.get("enabled") {
            Some(Value::Bool(flag)) => *flag,
            _ => bail!("Invalid builder reservation"),
        };
        let reason = match hold.get("reason") {
            Some(Value::String(text)) => text.clone(),
            None => "Owner release is required.".to_string(),
            Some(_) => bail!("Invalid builder reservation"),
        };
        Ok(Reservation { enabled, reason })
    }
    .await;

    db.close().await;
    result
}

/// CLI entry point for `order-up-gate builder-slot` (and `builder-slot`).
///
/// Returns exit code `0` when explicitly released, `75` when reserved or on any error.
pub fn run_cli(_args: &[String]) -> i32 {
    match reservation(None) {
        Ok(hold) if hold.enabled => {
            println!("RESERVED: {}", hold.reason);
            75
        }
        Ok(_) => {
            println!("Reservation released. Acquire the shared build locks before starting work.");
            0
        }
        Err(error) => {
            eprintln!("Cannot verify the builder reservation; do not start build work: {error}");
            75
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqliteConnectOptions;
    use sqlx::{ConnectOptions, Connection};

    async fn make_db(dir: &Path, hold_json: Option<&str>) -> PathBuf {
        let state = dir.join("state");
        std::fs::create_dir_all(&state).unwrap();
        let db = state.join("runs.sqlite3");
        let mut conn = SqliteConnectOptions::new()
            .filename(&db)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            .await
            .unwrap();
        if let Some(json) = hold_json {
            sqlx::query("INSERT INTO settings (key, value) VALUES ('execution_hold', ?)")
                .bind(json)
                .execute(&mut conn)
                .await
                .unwrap();
        }
        conn.close().await.unwrap();
        state
    }

    fn write_config(home: &Path, rel: &str, state: &Path) {
        let cfg = home.join(rel);
        std::fs::create_dir_all(cfg.parent().unwrap()).unwrap();
        std::fs::write(
            &cfg,
            serde_json::json!({ "state": state.to_string_lossy() }).to_string(),
        )
        .unwrap();
    }

    #[test]
    fn reservation_reads_released_and_reserved_states() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let state = rt.block_on(make_db(tmp.path(), Some(r#"{"enabled":false}"#)));
        write_config(tmp.path(), DEFAULT_CONFIG, &state);

        // Temporarily ensure ORDER_UP_CONFIG does not hijack the test.
        let db_path = state.join("runs.sqlite3");
        let res = rt.block_on(read_execution_hold(&db_path)).unwrap();
        assert!(!res.enabled);

        let state2 = rt.block_on(make_db(
            &tmp.path().join("r2"),
            Some(r#"{"enabled":true,"reason":"Mutation campaign active"}"#),
        ));
        let res2 = rt
            .block_on(read_execution_hold(&state2.join("runs.sqlite3")))
            .unwrap();
        assert!(res2.enabled);
        assert_eq!(res2.reason, "Mutation campaign active");
    }

    #[test]
    fn missing_or_non_bool_hold_fails_closed() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let missing = rt.block_on(make_db(&tmp.path().join("m"), None));
        assert!(
            rt.block_on(read_execution_hold(&missing.join("runs.sqlite3")))
                .is_err()
        );

        let bad_type = rt.block_on(make_db(
            &tmp.path().join("b"),
            Some(r#"{"enabled":"false"}"#),
        ));
        assert!(
            rt.block_on(read_execution_hold(&bad_type.join("runs.sqlite3")))
                .is_err()
        );
    }

    #[test]
    fn expand_user_resolves_tilde() {
        let home = Path::new("/home/tester");
        assert_eq!(expand_user("~", home), PathBuf::from("/home/tester"));
        assert_eq!(
            expand_user("~/state/order-up", home),
            PathBuf::from("/home/tester/state/order-up")
        );
        assert_eq!(
            expand_user("/var/lib/order-up", home),
            PathBuf::from("/var/lib/order-up")
        );
    }
}
