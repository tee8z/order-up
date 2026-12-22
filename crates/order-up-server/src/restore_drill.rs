//! Restore drill for two synthetic kitchens against a real `litestream`.
//!
//! Each source replicates through its own Litestream process to its own
//! per-developer prefix (`order-up/<developer>`) of a local `file://` object
//! store, the shape a Kubernetes sidecar uses against S3. The drill confirms
//! idle-safe replication health over the control socket, restores each prefix
//! into a scratch directory through `restore_if_missing`, and checks
//! integrity, newest run IDs and kitchen identity. A file store cannot express
//! IAM, so prefix isolation is shown with directory permissions: with source
//! B's prefix unreadable, source A still replicates and restores, B's prefix
//! cannot be restored, and B's objects are unchanged.
//!
//! The drill requires Litestream 0.5.17 or newer on PATH. It skips when the CLI is absent.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;

use order_up_server::replication::{
    ReplicationCell, ReplicationConfig, ReplicationState, ReplicationTracker,
};
use sqlx::sqlite::SqliteJournalMode;

use super::*;

const STALE: Duration = Duration::from_secs(900);

fn litestream() -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("litestream"))
        .find(|path| path.is_absolute() && path.is_file())
}

struct Source {
    name: &'static str,
    db: PathBuf,
    prefix: PathBuf,
    kitchen_id: String,
    conn: SqliteConnection,
    daemon: tokio::process::Child,
    config: ReplicationConfig,
    log: PathBuf,
}

impl Source {
    async fn start(root: &Path, name: &'static str, program: &Path) -> Self {
        let dir = root.join(name);
        fs::create_dir_all(&dir).unwrap();
        let db = dir.join("runs.sqlite3");
        let prefix = root.join("bucket").join("order-up").join(name);
        let options = SqliteConnectOptions::new()
            .filename(&db)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        let kitchen_id = uuid::Uuid::new_v4().to_string();
        for statement in [
            "CREATE TABLE runs (id TEXT PRIMARY KEY)",
            "CREATE TABLE kitchen_identity (id INTEGER PRIMARY KEY CHECK (id = 1), \
             kitchen_id TEXT NOT NULL, created_at TEXT NOT NULL)",
        ] {
            sqlx::query(statement).execute(&mut conn).await.unwrap();
        }
        sqlx::query("INSERT INTO kitchen_identity VALUES (1, ?, '2026-12-16T00:00:00Z')")
            .bind(&kitchen_id)
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO runs VALUES (?), (?), (?)")
            .bind(format!("{name}-run-1"))
            .bind(format!("{name}-run-2"))
            .bind(format!("{name}-run-3"))
            .execute(&mut conn)
            .await
            .unwrap();
        let socket = dir.join("control.sock");
        let config_path = dir.join("litestream.yml");
        // JSON is YAML. Mode 384 is 0600.
        let config = serde_json::json!({
            "socket": { "enabled": true, "path": socket, "permissions": 384 },
            "shutdown-sync-timeout": "10s",
            "dbs": [{
                "path": db,
                "replica": { "type": "file", "path": prefix, "sync-interval": "1s" },
            }],
        });
        fs::write(&config_path, config.to_string()).unwrap();
        let log = dir.join("litestream.log");
        let output = fs::File::create(&log).unwrap();
        let daemon = tokio::process::Command::new(program)
            .arg("replicate")
            .arg("-config")
            .arg(&config_path)
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !socket.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "{name}: control socket never appeared:\n{}",
                fs::read_to_string(&log).unwrap_or_default()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let url = format!("file://{}", prefix.display());
        let config = ReplicationConfig::new(socket, db.clone(), url, STALE).unwrap();
        Self {
            name,
            db,
            prefix,
            kitchen_id,
            conn,
            daemon,
            config,
            log,
        }
    }

    fn url(&self) -> String {
        format!("file://{}", self.prefix.display())
    }

    /// Polls until a flushed position is covered by the replica.
    async fn confirm(
        &self,
        tracker: &mut ReplicationTracker,
        cell: &ReplicationCell,
    ) -> (i64, u64) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            tracker.check_once(&self.config, cell).await;
            let status = cell
                .snapshot(time::OffsetDateTime::now_utc().unix_timestamp())
                .unwrap();
            if status.state == ReplicationState::Healthy
                && status.pending_positions == 0
                && status.observed_txid.is_some_and(|txid| txid > 0)
                && status.observed_txid <= status.replicated_txid
            {
                return (
                    status.last_success_at.unwrap(),
                    status.observed_txid.unwrap(),
                );
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{}: replica never covered the flushed position: {status:?}\n{}",
                self.name,
                fs::read_to_string(&self.log).unwrap_or_default()
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// The application stops first, then the sidecar's shutdown sync runs, as
    /// a Kubernetes native sidecar terminates after the main container.
    async fn stop(mut self) -> (String, PathBuf) {
        self.conn.close().await.unwrap();
        let pid = self.daemon.id().unwrap().to_string();
        // SIGTERM through the shell builtin; the dev shell has no kill(1).
        let killed = tokio::process::Command::new("sh")
            .args(["-c", "kill -TERM \"$1\"", "sh", &pid])
            .status()
            .await
            .unwrap();
        assert!(killed.success());
        let status = tokio::time::timeout(Duration::from_secs(30), self.daemon.wait())
            .await
            .expect("litestream shutdown sync must finish")
            .unwrap();
        assert!(
            status.success(),
            "{}: litestream exited with {status}:\n{}",
            self.name,
            fs::read_to_string(&self.log).unwrap_or_default()
        );
        (self.kitchen_id, self.db)
    }
}

fn objects(prefix: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut stack = vec![prefix.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                found.insert(path.clone(), fs::read(&path).unwrap());
            }
        }
    }
    found
}

#[tokio::test]
async fn drill_restores_two_sources_from_distinct_prefixes() {
    let Some(program) = litestream() else {
        eprintln!("skipping the Litestream drill: litestream is not on PATH");
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let mut a = Source::start(root.path(), "dev-a", &program).await;
    let mut b = Source::start(root.path(), "dev-b", &program).await;
    for source in [&mut a, &mut b] {
        let name = source.name;
        sqlx::query("INSERT INTO runs VALUES (?), (?)")
            .bind(format!("{name}-run-4"))
            .bind(format!("{name}-run-5"))
            .execute(&mut source.conn)
            .await
            .unwrap();
    }

    for source in [&a, &b] {
        let cell = ReplicationCell::default();
        let mut tracker = ReplicationTracker::default();
        let (first_success, txid) = source.confirm(&mut tracker, &cell).await;
        // Idle: nothing new to replicate, so the check stays healthy and its
        // success time advances instead of aging into "stale".
        tokio::time::sleep(Duration::from_millis(1100)).await;
        tracker.check_once(&source.config, &cell).await;
        let idle = cell
            .snapshot(time::OffsetDateTime::now_utc().unix_timestamp())
            .unwrap();
        assert_eq!(idle.state, ReplicationState::Healthy, "{idle:?}");
        assert_eq!(idle.observed_txid, Some(txid));
        assert_eq!(idle.pending_positions, 0);
        assert!(idle.last_success_at.unwrap() > first_success, "{idle:?}");
    }

    let (b_url, b_prefix) = (b.url(), b.prefix.clone());
    let (b_kitchen, b_db) = b.stop().await;
    fs::remove_dir_all(b_db.parent().unwrap()).unwrap();

    let b_before = objects(&b_prefix);
    assert!(!b_before.is_empty());
    // Stand-in for a prefix-scoped credential: B's prefix is unreadable.
    fs::set_permissions(&b_prefix, fs::Permissions::from_mode(0o000)).unwrap();
    let enforced = fs::read_dir(&b_prefix).is_err();

    // Keep a frozen view of A's files to simulate an upload stall without
    // racing the daemon's sync timer. The real prefix must still advance.
    let a_url = a.url();
    let cell = ReplicationCell::default();
    let mut tracker = ReplicationTracker::default();
    let (last_success, before) = a.confirm(&mut tracker, &cell).await;
    let frozen = root.path().join("frozen");
    for (path, bytes) in objects(&a.prefix) {
        let copy = frozen.join(path.strip_prefix(&a.prefix).unwrap());
        fs::create_dir_all(copy.parent().unwrap()).unwrap();
        fs::write(copy, bytes).unwrap();
    }
    let stalled = ReplicationConfig::new(
        a.db.with_file_name("control.sock"),
        a.db.clone(),
        format!("file://{}", frozen.display()),
        STALE,
    )
    .unwrap();
    sqlx::query("INSERT INTO runs VALUES (?)")
        .bind("dev-a-run-6")
        .execute(&mut a.conn)
        .await
        .unwrap();
    tracker.check_once(&stalled, &cell).await;
    let lag = cell.snapshot(last_success + 901).unwrap();
    assert_eq!(lag.state, ReplicationState::Lagging, "{lag:?}");
    assert_eq!(lag.last_success_at, Some(last_success));
    assert_eq!(lag.replicated_txid, Some(before));
    assert!(lag.observed_txid.is_some_and(|txid| txid > before));
    assert!(a.confirm(&mut tracker, &cell).await.1 > before);
    // A final write goes through the shutdown sync without another health check.
    sqlx::query("INSERT INTO runs VALUES (?)")
        .bind("dev-a-run-7")
        .execute(&mut a.conn)
        .await
        .unwrap();
    let (a_kitchen, a_db) = a.stop().await;
    assert_ne!(a_kitchen, b_kitchen);
    // Restores read only the replica: remove the sources entirely.
    fs::remove_dir_all(a_db.parent().unwrap()).unwrap();

    let scratch = root.path().join("scratch");
    let state = root.path().join("state");
    let lock = ControllerLock::acquire(&state).unwrap();
    let restored_a = scratch.join("a").join("runs.sqlite3");
    let a_restore = restore_if_missing(&restored_a, &a_url, &program, &lock)
        .await
        .unwrap()
        .expect("source A's prefix restores");
    assert_eq!(
        a_restore,
        RestoredDatabase {
            kitchen_id: Some(a_kitchen),
            runs: 7,
            newest_run: Some("dev-a-run-7".to_owned()),
        }
    );
    // An existing database is never overwritten.
    assert_eq!(
        restore_if_missing(&restored_a, &a_url, &program, &lock)
            .await
            .unwrap(),
        None
    );

    if enforced {
        let denied = scratch.join("denied").join("runs.sqlite3");
        assert!(restore_if_missing(&denied, &b_url, &program, &lock)
            .await
            .is_err());
        assert!(!denied.exists(), "a denied prefix must fail closed");
    } else {
        eprintln!("running as root: directory permissions cannot model prefix-scoped access");
    }
    fs::set_permissions(&b_prefix, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(objects(&b_prefix), b_before, "source B's objects changed");

    let restored_b = scratch.join("b").join("runs.sqlite3");
    let b_restore = restore_if_missing(&restored_b, &b_url, &program, &lock)
        .await
        .unwrap()
        .expect("source B's prefix restores");
    assert_eq!(
        b_restore,
        RestoredDatabase {
            kitchen_id: Some(b_kitchen),
            runs: 5,
            newest_run: Some("dev-b-run-5".to_owned()),
        }
    );
}
