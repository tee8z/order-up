//! Optional startup recovery, under the controller lock and before SQLite opens.
use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use sqlx::{sqlite::SqliteConnectOptions, Connection, SqliteConnection};
use tokio::io::AsyncReadExt;

fn exists(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(true),
        Ok(_) => Err(format!(
            "expected a regular database file at {}",
            path.display()
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("cannot inspect {}: {error}", path.display())),
    }
}

fn refuse_sidecars(db: &Path) -> Result<(), String> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut path = db.as_os_str().to_os_string();
        path.push(suffix);
        if exists(Path::new(&path))? {
            return Err(format!(
                "refusing recovery with an orphaned SQLite {suffix} file"
            ));
        }
    }
    Ok(())
}

// A damaged replica can have transaction files but no usable restore plan.
// Litestream also returns success without an output file for that case.
async fn confirm_empty_replica(program: &Path, replica: &str) -> Result<(), String> {
    let error = |e| format!("cannot inspect Litestream replica: {e}");
    let mut child = tokio::process::Command::new(program)
        .args(["ltx", "-level", "all", "-json", replica])
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(error)?;
    // Only the empty array is useful. Bound the read even for a large replica.
    let mut output = Vec::new();
    child
        .stdout
        .take()
        .ok_or("missing Litestream replica listing")?
        .take(32)
        .read_to_end(&mut output)
        .await
        .map_err(error)?;
    if output.len() == 32
        || output.trim_ascii() != b"[]"
        || !child.wait().await.map_err(error)?.success()
    {
        return Err("Litestream restored no database and could not confirm an empty replica, refusing to start".into());
    }
    Ok(())
}

pub(super) async fn restore_if_missing(
    db: &Path,
    replica: &str,
    program: &Path,
) -> Result<(), String> {
    if exists(db)? {
        return Ok(());
    }
    if replica.starts_with('-') || !replica.contains("://") || replica.trim() != replica {
        return Err("--restore-from requires a replica URL".into());
    }
    refuse_sidecars(db)?;
    let parent = db
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let io_error = |e| format!("cannot stage database restore: {e}");
    fs::create_dir_all(parent).map_err(io_error)?;
    let dir = tempfile::Builder::new()
        .prefix(".order-up-restore-")
        .tempdir_in(parent)
        .map_err(io_error)?;
    let staged = dir.path().join("runs.sqlite3");
    // Suppress provider output. URLs and errors can contain credentials.
    let mut command = tokio::process::Command::new(program);
    command
        .args(["restore", "-if-replica-exists", "-o"])
        .arg(&staged)
        .arg(replica)
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1800);
    let status = tokio::time::timeout_at(deadline, command.status())
        .await
        .map_err(|_| "Litestream restore timed out".to_owned())?
        .map_err(|e| format!("cannot run Litestream restore: {e}"))?;
    if !status.success() {
        return Err(format!(
            "Litestream restore failed ({status}), refusing to start"
        ));
    }
    if !exists(&staged)? {
        return tokio::time::timeout_at(deadline, confirm_empty_replica(program, replica))
            .await
            .map_err(|_| "Litestream replica inspection timed out".to_owned())?;
    }
    refuse_sidecars(&staged)?;
    let options = SqliteConnectOptions::new()
        .filename(&staged)
        .read_only(true)
        .immutable(true);
    let mut conn = SqliteConnection::connect_with(&options)
        .await
        .map_err(|e| format!("cannot open restored database: {e}"))?;
    let result: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&mut conn)
        .await
        .map_err(|e| format!("cannot check restored database: {e}"))?;
    if result != "ok" {
        return Err("restored database failed integrity_check".into());
    }
    sqlx::query("SELECT id FROM runs LIMIT 1")
        .fetch_optional(&mut conn)
        .await
        .map_err(|_| "restored database has no readable Order Up runs table".to_owned())?;
    conn.close()
        .await
        .map_err(|e| format!("closing restored database: {e}"))?;
    fs::File::open(&staged)
        .and_then(|f| f.sync_all())
        .map_err(io_error)?;
    refuse_sidecars(db)?;
    // Link on the same filesystem so a concurrent creator is never overwritten.
    fs::hard_link(&staged, db).map_err(|e| format!("cannot install restored database: {e}"))?;
    fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(io_error)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    const REPLICA: &str = "s3://bucket/controller";

    fn mock(dir: &Path, action: &str, list: &str) -> PathBuf {
        let path = dir.join("litestream");
        // Nix provides a shell on PATH, but no /usr/bin/env for generated scripts.
        let shell = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join("sh"))
            .find(|sh| sh.is_absolute() && sh.is_file())
            .expect("restore tests require sh on PATH");
        let script = format!(
            r#"#!{shell}
set -eu
[ "$#" -eq 5 ] && [ "$5" = "{REPLICA}" ] || exit 70
if [ "$1" = ltx ] && [ "$2" = -level ] && [ "$3" = all ] && [ "$4" = -json ]; then
    {list}
    exit 0
fi
[ "$1" = restore ] && [ "$2" = -if-replica-exists ] && [ "$3" = -o ] || exit 70
{action}
"#,
            shell = shell.display()
        );
        fs::write(&path, script).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path
    }

    #[tokio::test]
    async fn restore_installs_replica_and_preserves_run_ids() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        let seed = dir.path().join("backup");
        let options = SqliteConnectOptions::new()
            .filename(&seed)
            .create_if_missing(true);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        sqlx::query("CREATE TABLE runs (id TEXT PRIMARY KEY)")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO runs VALUES ('known-run')")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        let program = mock(dir.path(), r#"cp "$(dirname "$0")/backup" "$4""#, "exit 70");
        restore_if_missing(&db, REPLICA, &program).await.unwrap();
        let mut restored =
            SqliteConnection::connect_with(&options.filename(&db).create_if_missing(false))
                .await
                .unwrap();
        let run_id: String = sqlx::query_scalar("SELECT id FROM runs")
            .fetch_one(&mut restored)
            .await
            .unwrap();
        assert_eq!(run_id, "known-run");
    }

    #[tokio::test]
    async fn restore_failure_and_invalid_output_leave_no_database() {
        for action in [
            r#"echo partial > "$4"; exit 1"#,
            r#"echo corrupt > "$4""#,
            r#"touch "$4""#,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("runs.sqlite3");
            let program = mock(dir.path(), action, "echo '[]'");
            assert!(restore_if_missing(&db, REPLICA, &program).await.is_err());
            assert!(!db.exists());
        }
    }

    #[tokio::test]
    async fn restore_absent_replica_allows_normal_start() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        restore_if_missing(&db, REPLICA, &mock(dir.path(), "exit 0", "echo '[]'"))
            .await
            .unwrap();
        assert!(!db.exists());
    }

    #[tokio::test]
    async fn restore_refuses_unrestorable_or_unconfirmed_replica() {
        for list in [
            r#"echo '[{"level":1,"min_txid":"0000000000000002"}]'"#,
            "echo '[]'; exit 1",
            "echo malformed",
            "exit 0",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("runs.sqlite3");
            let program = mock(dir.path(), "exit 0", list);
            let err = restore_if_missing(&db, REPLICA, &program)
                .await
                .unwrap_err();
            assert!(err.contains("could not confirm an empty replica"), "{err}");
            assert!(!db.exists());
        }
    }

    #[tokio::test]
    async fn restore_skips_existing_file_even_without_litestream() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        fs::write(&db, "existing").unwrap();
        restore_if_missing(&db, REPLICA, &dir.path().join("missing"))
            .await
            .unwrap();
        assert_eq!(fs::read_to_string(db).unwrap(), "existing");
    }

    #[tokio::test]
    async fn restore_refuses_orphaned_wal() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        fs::write(dir.path().join("runs.sqlite3-wal"), "pending").unwrap();
        assert!(
            restore_if_missing(&db, REPLICA, &mock(dir.path(), "exit 0", "echo '[]'"))
                .await
                .is_err()
        );
        assert!(!db.exists());
    }
}
