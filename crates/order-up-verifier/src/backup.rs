//! Consistent SQLite queue snapshot backup (`VACUUM INTO` + `PRAGMA integrity_check`).
//! Ports `factory/backup.py`.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use anyhow::{ensure, Result};
use sole_writer::{ReadOnlyDatabase, DEFAULT_LOCK_WAIT};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, Executor, Row};

/// Takes an atomic, integrity-checked, mode-0600 snapshot of `source` into `destination`.
pub async fn snapshot(source: &Path, destination: &Path) -> Result<()> {
    // SAFETY: restrictive umask before creating snapshot files.
    unsafe {
        libc::umask(0o077);
    }
    ensure!(source.is_file(), "order up queue database is missing");
    if let Some(parent) = destination.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = destination.with_extension("tmp");
    let _ = std::fs::remove_file(&temporary);

    let res = async {
        // SQLite forbids `PRAGMA query_only = ON` on the source handle of `VACUUM INTO`,
        // so open the source `read_only(true)` with `trusted_schema = OFF` and `DEFAULT_LOCK_WAIT`.
        let mut orig = SqliteConnectOptions::new()
            .filename(source)
            .read_only(true)
            .busy_timeout(DEFAULT_LOCK_WAIT)
            .connect()
            .await?;
        orig.execute("PRAGMA trusted_schema = OFF").await?;
        sqlx::query("VACUUM INTO ?")
            .bind(temporary.to_string_lossy().as_ref())
            .execute(&mut orig)
            .await?;
        orig.close().await?;

        // Verify the snapshot through `sole_writer::ReadOnlyDatabase` (`read_only(true)` +
        // `PRAGMA query_only = ON`) with `PRAGMA trusted_schema = OFF`.
        let copy = ReadOnlyDatabase::open(&temporary, 1).await?;
        let check_res: std::result::Result<String, sqlx::Error> = async {
            let mut conn = copy.readers().acquire().await?;
            sqlx::query("PRAGMA trusted_schema = OFF")
                .execute(&mut *conn)
                .await?;
            let row = sqlx::query("PRAGMA integrity_check")
                .fetch_one(&mut *conn)
                .await?;
            Ok(row.get(0))
        }
        .await;
        copy.close().await;
        let check = check_res?;
        ensure!(
            check == "ok",
            "Queue snapshot failed SQLite integrity check"
        );

        std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o600))?;
        std::fs::rename(&temporary, destination)?;
        Ok(())
    }
    .await;

    if res.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqliteConnectOptions;

    #[tokio::test]
    async fn snapshot_produces_valid_mode_600_sqlite_copy() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("runs.sqlite3");
        let dst = dir.path().join("backups/runs.sqlite3");

        let mut conn = SqliteConnectOptions::new()
            .filename(&src)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'orderup');")
            .await
            .unwrap();
        conn.close().await.unwrap();

        snapshot(&src, &dst).await.unwrap();
        let mode = std::fs::metadata(&dst).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let mut copy = SqliteConnectOptions::new()
            .filename(&dst)
            .read_only(true)
            .connect()
            .await
            .unwrap();
        let name: String = sqlx::query_scalar("SELECT name FROM items WHERE id = 1")
            .fetch_one(&mut copy)
            .await
            .unwrap();
        assert_eq!(name, "orderup");
    }
}
