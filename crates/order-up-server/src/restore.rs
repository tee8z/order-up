//! Optional startup recovery, under the controller lock and before SQLite opens.
use std::fs;
use std::io::{Read, Write};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use order_up_controller::{ControllerConfig, ControllerLock};
use sqlx::{sqlite::SqliteConnectOptions, Connection, SqliteConnection};
use tokio::io::AsyncReadExt;

/// What a restore installed, verified before the file was linked into place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RestoredDatabase {
    /// `None` only for a replica written before kitchen identities existed.
    pub kitchen_id: Option<String>,
    pub runs: i64,
    /// The most recently inserted run.
    pub newest_run: Option<String>,
}

impl RestoredDatabase {
    pub(super) fn report(&self) {
        eprintln!(
            "order-up-server: restored the database from its replica (runs={}, newest_run={}, kitchen_id={})",
            self.runs,
            self.newest_run.as_deref().unwrap_or("none"),
            self.kitchen_id.as_deref().unwrap_or("none, predates kitchen identity"),
        );
    }
}

/// Init-container entry point. Exit before opening a writer or starting the server.
pub(super) async fn run_cli(args: &[std::ffi::OsString], program: &Path) -> Result<(), String> {
    let [config_flag, path, from_flag, url] = args else {
        return Err(super::USAGE.to_owned());
    };
    if config_flag != "--config" || from_flag != "--from" {
        return Err(super::USAGE.to_owned());
    }
    let replica = url.to_str().ok_or("--from requires a UTF-8 replica URL")?;
    let config = ControllerConfig::from_json_file(Path::new(path))
        .map_err(|e| format!("cannot load controller config: {e:#}"))?;
    let lock = ControllerLock::acquire(&config.state)
        .map_err(|e| format!("cannot acquire controller lock: {e:#}"))?;
    let db = config.state.join("runs.sqlite3");
    if let Some(restored) = restore_if_missing(&db, replica, program, &lock).await? {
        restored.report();
    }
    Ok(())
}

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

fn pin_path(db: &Path) -> std::path::PathBuf {
    let mut path = db.as_os_str().to_owned();
    path.push(".kitchen-id");
    path.into()
}

// Match the canonical UUIDv4 required by the Fleet source registry.
fn valid_identity(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok_and(|uuid| {
        uuid.get_version_num() == 4
            && uuid.get_variant() == uuid::Variant::RFC4122
            && uuid.to_string() == id
    })
}

fn read_pin(db: &Path) -> Result<Option<String>, String> {
    let path = pin_path(db);
    if !exists(&path)? {
        return Ok(None);
    }
    let mut id = String::new();
    fs::File::open(path)
        .and_then(|file| file.take(37).read_to_string(&mut id))
        .map_err(|e| format!("cannot read pinned kitchen identity: {e}"))?;
    if !valid_identity(&id) {
        return Err("invalid pinned kitchen identity, refusing to start".into());
    }
    Ok(Some(id))
}

/// Read after any restore attempt and before allowing SQLite to create a file.
/// An interrupted install may have committed the pin but not the database.
pub(super) fn expected_kitchen_id(db: &Path) -> Result<Option<String>, String> {
    let pin = read_pin(db)?;
    if pin.is_some() && !exists(db)? {
        return Err("missing database for pinned kitchen identity, retry the restore".into());
    }
    Ok(pin)
}

fn install_pin(parent: &Path, db: &Path, id: &str) -> Result<(), String> {
    let error = |e| format!("cannot persist restored kitchen identity: {e}");
    let mut staged = tempfile::NamedTempFile::new_in(parent).map_err(error)?;
    staged.write_all(id.as_bytes()).map_err(error)?;
    staged.as_file().sync_all().map_err(error)?;
    staged
        .persist_noclobber(pin_path(db))
        .map_err(|e| error(e.error))?;
    Ok(())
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

/// Restores `db` from `replica` only when no database file exists yet. The
/// controller lock must already be held, so a second controller can neither
/// race this restore nor write the database it installs.
pub(super) async fn restore_if_missing(
    db: &Path,
    replica: &str,
    program: &Path,
    _lock: &ControllerLock,
) -> Result<Option<RestoredDatabase>, String> {
    let pin = read_pin(db)?;
    if exists(db)? {
        if let Some(expected) = pin {
            // The init container must stop before replication starts if a
            // previous startup left the wrong database on this volume.
            let options = SqliteConnectOptions::new().filename(db).read_only(true);
            let mut conn = SqliteConnection::connect_with(&options)
                .await
                .map_err(|e| format!("cannot verify pinned kitchen identity: {e}"))?;
            if restored_kitchen_id(&mut conn).await?.as_ref() != Some(&expected) {
                return Err("existing database conflicts with pinned kitchen identity".into());
            }
        }
        return Ok(None);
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
        tokio::time::timeout_at(deadline, confirm_empty_replica(program, replica))
            .await
            .map_err(|_| "Litestream replica inspection timed out".to_owned())??;
        if pin.is_some() {
            return Err("empty replica cannot restore the pinned kitchen identity".into());
        }
        return Ok(None);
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
    let no_runs = |_| "restored database has no readable Order Up runs table".to_owned();
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runs")
        .fetch_one(&mut conn)
        .await
        .map_err(no_runs)?;
    let newest_run: Option<String> =
        sqlx::query_scalar("SELECT id FROM runs ORDER BY rowid DESC LIMIT 1")
            .fetch_optional(&mut conn)
            .await
            .map_err(no_runs)?;
    let kitchen_id = restored_kitchen_id(&mut conn).await?;
    conn.close()
        .await
        .map_err(|e| format!("closing restored database: {e}"))?;
    fs::File::open(&staged)
        .and_then(|f| f.sync_all())
        .map_err(io_error)?;
    refuse_sidecars(db)?;
    if pin.is_some() && pin != kitchen_id {
        return Err("replica conflicts with pinned kitchen identity".into());
    }
    if let Some(id) = &kitchen_id {
        if pin.is_none() {
            install_pin(parent, db, id)?;
        }
        // Also sync a matching pin left by an interrupted installation. The
        // database must never become durable before its expected identity.
        fs::File::open(parent)
            .and_then(|f| f.sync_all())
            .map_err(io_error)?;
    }
    // Link on the same filesystem so a concurrent creator is never overwritten.
    fs::hard_link(&staged, db).map_err(|e| format!("cannot install restored database: {e}"))?;
    fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(io_error)?;
    Ok(Some(RestoredDatabase {
        kitchen_id,
        runs,
        newest_run,
    }))
}

/// A replica that has the identity table must carry exactly its one identity.
/// An empty table would be reseeded on open and silently fork the kitchen.
async fn restored_kitchen_id(conn: &mut SqliteConnection) -> Result<Option<String>, String> {
    let (has_table, has_history): (bool, bool) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'kitchen_identity'),
                EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '_sqlx_migrations')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(|e| format!("cannot inspect restored database: {e}"))?;
    if !has_table {
        if has_history {
            let modern: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM _sqlx_migrations WHERE version >= 18)",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| format!("cannot inspect restored migration history: {e}"))?;
            if modern {
                return Err("restored database lost its kitchen identity table".into());
            }
        }
        return Ok(None);
    }
    let id: Option<String> = sqlx::query_scalar(
        "SELECT kitchen_id FROM kitchen_identity WHERE id = 1
         AND length(CAST(kitchen_id AS BLOB)) = 36 AND (SELECT COUNT(*) FROM kitchen_identity) = 1",
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(|_| "restored database has an unreadable kitchen identity".to_owned())?;
    match id {
        Some(id) if valid_identity(&id) => Ok(Some(id)),
        _ => Err("restored database has no valid kitchen identity, refusing to start".into()),
    }
}

#[cfg(all(test, unix))]
#[path = "restore_drill.rs"]
mod drill;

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
        // Write in a child so concurrent forks from the test runner cannot
        // inherit a writable script descriptor and race exec with ETXTBSY.
        let status = std::process::Command::new(&shell)
            .args(["-c", r#"printf '%s' "$1" > "$2""#, "write-mock"])
            .arg(script)
            .arg(&path)
            .status()
            .unwrap();
        assert!(status.success());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path
    }

    /// Each test owns its state directory, so the lock is always free.
    fn lock(dir: &Path) -> ControllerLock {
        ControllerLock::acquire(&dir.join("state")).unwrap()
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
        restore_if_missing(&db, REPLICA, &program, &lock(dir.path()))
            .await
            .unwrap();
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
            assert!(
                restore_if_missing(&db, REPLICA, &program, &lock(dir.path()))
                    .await
                    .is_err()
            );
            assert!(!db.exists());
        }
    }

    #[tokio::test]
    async fn restore_absent_replica_allows_normal_start() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        let program = mock(dir.path(), "exit 0", "echo '[]'");
        restore_if_missing(&db, REPLICA, &program, &lock(dir.path()))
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
            let err = restore_if_missing(&db, REPLICA, &program, &lock(dir.path()))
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
        let missing = dir.path().join("missing");
        let restored = restore_if_missing(&db, REPLICA, &missing, &lock(dir.path()))
            .await
            .unwrap();
        assert_eq!(restored, None);
        assert_eq!(fs::read_to_string(db).unwrap(), "existing");
    }

    #[tokio::test]
    async fn restore_refuses_orphaned_wal() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        fs::write(dir.path().join("runs.sqlite3-wal"), "pending").unwrap();
        let program = mock(dir.path(), "exit 0", "echo '[]'");
        let result = restore_if_missing(&db, REPLICA, &program, &lock(dir.path())).await;
        assert!(result.is_err());
        assert!(!db.exists());
    }

    async fn seed(path: &Path, statements: &[&'static str]) {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        for &statement in statements {
            sqlx::query(statement).execute(&mut conn).await.unwrap();
        }
        conn.close().await.unwrap();
    }

    const IDENTITY: &str = "CREATE TABLE kitchen_identity (id INTEGER PRIMARY KEY CHECK (id = 1), \
                            kitchen_id TEXT NOT NULL, created_at TEXT NOT NULL)";
    const KITCHEN: &str = "da9dcc68-191e-4245-b941-1c5ff7c82462";
    const SEED_IDENTITY: &str = "INSERT INTO kitchen_identity VALUES \
        (1, 'da9dcc68-191e-4245-b941-1c5ff7c82462', '2026-12-16T00:00:00Z')";
    const CHANGE_IDENTITY: &str = "UPDATE kitchen_identity \
        SET kitchen_id = '71f1af84-377b-42d7-85aa-13816030603d'";

    #[tokio::test]
    async fn init_restore_respects_controller_lock_and_never_overwrites_state() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("controller.json");
        let state = dir.path().join("state");
        let db = state.join("runs.sqlite3");
        let settings = serde_json::json!({"state": state, "owner": "test"});
        fs::write(&config, settings.to_string()).unwrap();
        let args = [
            "--config".into(),
            config.into_os_string(),
            "--from".into(),
            REPLICA.into(),
        ];
        seed(
            &dir.path().join("backup"),
            &[
                "CREATE TABLE runs (id TEXT PRIMARY KEY)",
                "CREATE TABLE _sqlx_migrations (version INTEGER)",
                "INSERT INTO _sqlx_migrations VALUES (17)",
            ],
        )
        .await;
        let program = mock(dir.path(), r#"cp "$(dirname "$0")/backup" "$4""#, "exit 70");
        let held = lock(dir.path());
        let err = run_cli(&args, &program).await.unwrap_err();
        assert!(err.contains("controller lock"), "{err}");
        assert!(!db.exists());
        drop(held);
        run_cli(&args, &program).await.unwrap();
        assert!(db.is_file());
        assert_eq!(expected_kitchen_id(&db).unwrap(), None);
        run_cli(&args, &dir.path().join("missing-program"))
            .await
            .unwrap();
        assert!(ControllerLock::acquire(&state).is_ok());
        assert!(run_cli(&args[..3], &program).await.is_err());
    }

    #[tokio::test]
    async fn restore_reports_kitchen_identity_and_newest_run() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        seed(
            &dir.path().join("backup"),
            &[
                "CREATE TABLE runs (id TEXT PRIMARY KEY)",
                "INSERT INTO runs VALUES ('run-b'), ('run-a'), ('run-c')",
                IDENTITY,
                SEED_IDENTITY,
            ],
        )
        .await;
        let program = mock(dir.path(), r#"cp "$(dirname "$0")/backup" "$4""#, "exit 70");
        let restored = restore_if_missing(&db, REPLICA, &program, &lock(dir.path()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            restored,
            RestoredDatabase {
                kitchen_id: Some(KITCHEN.to_owned()),
                runs: 3,
                newest_run: Some("run-c".to_owned()),
            }
        );
        assert!(db.exists());
        assert_eq!(expected_kitchen_id(&db).unwrap().as_deref(), Some(KITCHEN));
        // If migration changed the identity, the next init must still refuse
        // this existing file before the replication sidecar can start.
        seed(&db, &[CHANGE_IDENTITY]).await;
        let err = restore_if_missing(&db, REPLICA, &program, &lock(dir.path()))
            .await
            .unwrap_err();
        assert!(
            err.contains("conflicts with pinned kitchen identity"),
            "{err}"
        );
        assert_eq!(expected_kitchen_id(&db).unwrap().as_deref(), Some(KITCHEN));
    }

    #[tokio::test]
    async fn interrupted_install_can_only_resume_with_the_pinned_kitchen() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        let backup = dir.path().join("backup");
        let held = lock(dir.path());
        install_pin(dir.path(), &db, KITCHEN).unwrap();
        assert!(expected_kitchen_id(&db)
            .unwrap_err()
            .contains("missing database"));
        let empty = mock(dir.path(), "exit 0", "echo '[]'");
        let err = restore_if_missing(&db, REPLICA, &empty, &held)
            .await
            .unwrap_err();
        assert!(err.contains("empty replica"), "{err}");
        assert!(!db.exists());

        let program = mock(dir.path(), r#"cp "$(dirname "$0")/backup" "$4""#, "exit 70");
        for statements in [
            vec!["CREATE TABLE runs (id TEXT PRIMARY KEY)"],
            vec![IDENTITY, SEED_IDENTITY, CHANGE_IDENTITY],
        ] {
            seed(&backup, &statements).await;
            let err = restore_if_missing(&db, REPLICA, &program, &held)
                .await
                .unwrap_err();
            assert!(
                err.contains("conflicts with pinned kitchen identity"),
                "{err}"
            );
            assert!(!db.exists());
            assert_eq!(read_pin(&db).unwrap().as_deref(), Some(KITCHEN));
        }
        seed(&backup, &["DELETE FROM kitchen_identity", SEED_IDENTITY]).await;
        let restored = restore_if_missing(&db, REPLICA, &program, &held)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(restored.kitchen_id.as_deref(), Some(KITCHEN));
        assert_eq!(expected_kitchen_id(&db).unwrap(), restored.kitchen_id);
    }

    #[test]
    fn malformed_or_non_regular_pins_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("runs.sqlite3");
        assert_eq!(expected_kitchen_id(&db).unwrap(), None);
        fs::write(&db, "existing").unwrap();
        for bad in ["", "invalid", "da9dcc68-191e-1245-b941-1c5ff7c82462"] {
            fs::write(pin_path(&db), bad).unwrap();
            assert!(expected_kitchen_id(&db)
                .unwrap_err()
                .contains("invalid pinned"));
        }
        fs::write(pin_path(&db), format!("{KITCHEN}\n")).unwrap();
        assert!(expected_kitchen_id(&db).is_err());
        fs::remove_file(pin_path(&db)).unwrap();
        std::os::unix::fs::symlink(&db, pin_path(&db)).unwrap();
        assert!(expected_kitchen_id(&db).unwrap_err().contains("regular"));
    }

    #[tokio::test]
    async fn restore_refuses_a_replica_that_lost_its_kitchen_identity() {
        for identity in [
            vec![
                "CREATE TABLE _sqlx_migrations (version INTEGER)",
                "INSERT INTO _sqlx_migrations VALUES (18)",
            ],
            vec![IDENTITY],
            vec![
                IDENTITY,
                "INSERT INTO kitchen_identity VALUES (1, ' ', '2026-12-16T00:00:00Z')",
            ],
            vec![
                IDENTITY,
                SEED_IDENTITY,
                "UPDATE kitchen_identity SET kitchen_id = 'da9dcc68-191e-1245-b941-1c5ff7c82462'",
            ],
            vec![
                "CREATE TABLE kitchen_identity (id INTEGER, kitchen_id TEXT, created_at TEXT)",
                SEED_IDENTITY,
                SEED_IDENTITY,
            ],
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("runs.sqlite3");
            let mut statements = vec!["CREATE TABLE runs (id TEXT PRIMARY KEY)"];
            statements.extend(identity);
            seed(&dir.path().join("backup"), &statements).await;
            let program = mock(dir.path(), r#"cp "$(dirname "$0")/backup" "$4""#, "exit 70");
            let err = restore_if_missing(&db, REPLICA, &program, &lock(dir.path()))
                .await
                .unwrap_err();
            assert!(err.contains("kitchen identity"), "{err}");
            assert!(!db.exists(), "a forked identity must never be installed");
            assert!(!pin_path(&db).exists());
        }
    }

    #[test]
    fn a_held_controller_lock_refuses_a_second_writer() {
        // Recreate safety: while one controller holds the lock, a second one
        // (an overlapping pod on the same volume) cannot obtain the lock that
        // restore and the read-write open both require.
        let dir = tempfile::tempdir().unwrap();
        let held = lock(dir.path());
        assert!(ControllerLock::acquire(&dir.path().join("state")).is_err());
        drop(held);
        assert!(ControllerLock::acquire(&dir.path().join("state")).is_ok());
    }
}
