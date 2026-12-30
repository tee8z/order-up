//! Embedded reversible schema migrations, live `runs.sqlite3` baseline adoption,
//! and offline database administration (`order-up migrate ...`).
//!
//! Modeled on Demo's `orch-db/src/migrations.rs` with an added `adopt-baseline`
//! command so an existing Python-created `runs.sqlite3` (which has all baseline
//! tables, indexes, and triggers without `_sqlx_migrations`) can transition to
//! versioned `sqlx::migrate!` ownership with zero data loss and an automatic
//! SQLite online backup (`VACUUM INTO`).
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, ensure, Context, Result};
use serde::Serialize;
use sole_writer::durable::ensure_rollback_safe;
use sqlx::{
    migrate::{Migrate, Migration, Migrator},
    sqlite::{SqliteConnectOptions, SqliteLockingMode},
    Connection, Row, SqliteConnection,
};

pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// The baseline migration version recorded by `adopt-baseline`.
pub const BASELINE_VERSION: i64 = 1;

/// First migration introducing `write_operation_receipts` for `sole-writer`'s
/// durable command journal. Rolling back past this version requires empty journals
/// (`ensure_rollback_safe`) and zero stored receipts.
const DURABLE_RECEIPTS_VERSION: i64 = 2;

/// Migration renaming the legacy baseline delivery tables to `order_up_*`.
const DELIVERY_RENAME_VERSION: i64 = 3;

const HELP: &str = "Usage:
  order-up migrate status --database PATH
  order-up migrate adopt-baseline --database PATH [--backup PATH]
  order-up migrate up --database PATH [--create] [--to VERSION]
  order-up migrate down --database PATH --to VERSION [--allow-data-loss]

Stop order-up-server and all other database clients before changing the schema.
adopt-baseline takes a SQLite online backup (VACUUM INTO), verifies every
expected baseline table, column, primary key, index, and trigger, ensures any
lazily-created baseline tables exist, and records 0001_baseline in
_sqlx_migrations atomically. Re-running adopt-baseline on an already-adopted
database is idempotent.
Up requires an existing database unless --create is supplied for a fresh install.
Down to version 0 removes all application tables and requires --allow-data-loss.";

/// The name mark of a migration an earlier release can run beside. Its files are
/// `NNNN_compatible_<what>.up.sql` and `.down.sql`, which SQLx records as the
/// description `"compatible <what>"`.
pub const COMPATIBLE: &str = "compatible ";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Status,
    AdoptBaseline,
    Up,
    Down,
}

#[derive(Debug, Clone)]
pub struct Command {
    pub action: Action,
    pub path: PathBuf,
    pub target: Option<i64>,
    pub create: bool,
    pub allow_data_loss: bool,
    pub backup: Option<PathBuf>,
}

fn parse(args: Vec<OsString>) -> Result<Option<Command>> {
    if args.len() == 1 && (args[0] == "--help" || args[0] == "-h") {
        return Ok(None);
    }
    let mut args = args.into_iter();
    ensure!(
        args.next().as_deref() == Some(OsStr::new("migrate")),
        "{HELP}"
    );
    let action = match args.next().as_deref().and_then(OsStr::to_str) {
        Some("status") => Action::Status,
        Some("adopt-baseline") => Action::AdoptBaseline,
        Some("up") => Action::Up,
        Some("down") => Action::Down,
        Some("--help" | "-h") if args.next().is_none() => return Ok(None),
        _ => bail!("{HELP}"),
    };
    let options = Options::parse(args)?;
    options.check(action)?;
    Ok(Some(Command {
        action,
        path: options.path.context("--database PATH is required")?,
        target: options.target,
        create: options.create,
        allow_data_loss: options.allow_data_loss,
        backup: options.backup,
    }))
}

#[derive(Default)]
struct Options {
    path: Option<PathBuf>,
    target: Option<i64>,
    allow_data_loss: bool,
    create: bool,
    backup: Option<PathBuf>,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self> {
        let mut options = Self::default();
        while let Some(arg) = args.next() {
            match arg.to_str() {
                Some("--database") if options.path.is_none() => {
                    options.path = Some(path_value(
                        args.next(),
                        "--database needs a path",
                        "database path cannot be empty",
                    )?);
                }
                Some("--to") if options.target.is_none() => {
                    options.target = Some(version(args.next().context("--to needs a version")?)?);
                }
                Some("--allow-data-loss") if !options.allow_data_loss => {
                    options.allow_data_loss = true;
                }
                Some("--create") if !options.create => options.create = true,
                Some("--backup") if options.backup.is_none() => {
                    options.backup = Some(path_value(
                        args.next(),
                        "--backup needs a path",
                        "backup path cannot be empty",
                    )?);
                }
                _ => bail!("unknown or repeated argument: {}", arg.to_string_lossy()),
            }
        }
        Ok(options)
    }

    fn check(&self, action: Action) -> Result<()> {
        ensure!(
            matches!(action, Action::Up | Action::Down) || self.target.is_none(),
            "--to only applies to up and down"
        );
        ensure!(
            action == Action::Down || !self.allow_data_loss,
            "--allow-data-loss only applies to down"
        );
        ensure!(
            action == Action::Up || !self.create,
            "--create only applies to up"
        );
        ensure!(
            action == Action::AdoptBaseline || self.backup.is_none(),
            "--backup only applies to adopt-baseline"
        );
        if action == Action::Down {
            ensure!(
                self.target.is_some(),
                "down requires an explicit --to version"
            );
            ensure!(
                self.target != Some(0) || self.allow_data_loss,
                "down to 0 deletes all application data; supply --allow-data-loss"
            );
        }
        if let Some(version) = self.target {
            ensure!(
                version == 0 || up_migration(version).is_some(),
                "unknown target migration {version}"
            );
        }
        Ok(())
    }
}

fn path_value(
    value: Option<OsString>,
    missing: &'static str,
    empty: &'static str,
) -> Result<PathBuf> {
    let value = value.context(missing)?;
    ensure!(!value.is_empty(), empty);
    Ok(PathBuf::from(value))
}

fn version(value: OsString) -> Result<i64> {
    let version: i64 = value
        .to_str()
        .context("invalid version")?
        .parse()
        .context("invalid version")?;
    ensure!(version >= 0, "version cannot be negative");
    Ok(version)
}

fn up_migration(version: i64) -> Option<&'static Migration> {
    MIGRATOR
        .iter()
        .find(|m| m.version == version && m.migration_type.is_up_migration())
}

fn reversible(version: i64) -> bool {
    MIGRATOR
        .iter()
        .any(|m| m.version == version && m.migration_type.is_down_migration())
}

#[derive(Debug, PartialEq, Eq)]
enum Later {
    None,
    Compatible(Vec<i64>),
    Breaking(i64, String),
}

impl Later {
    fn of(applied: &[Applied]) -> Self {
        let later: Vec<&Applied> = applied
            .iter()
            .filter(|migration| up_migration(migration.version).is_none())
            .collect();
        if let Some(breaking) = later
            .iter()
            .find(|migration| !migration.description.starts_with(COMPATIBLE))
        {
            return Self::Breaking(breaking.version, breaking.description.clone());
        }
        if later.is_empty() {
            return Self::None;
        }
        Self::Compatible(later.iter().map(|migration| migration.version).collect())
    }
}

/// The migrator that opens this database when a later release has applied
/// forward-compatible migrations (`NNNN_compatible_*`). Any other unknown
/// migration from a later release is refused.
pub async fn later_migrator(conn: &mut SqliteConnection) -> Result<Option<Migrator>> {
    match Later::of(&applied(conn).await?) {
        Later::None => Ok(None),
        Later::Compatible(versions) => {
            tracing::warn!(
                ?versions,
                "the database has compatible migrations from a later release; this release runs beside them"
            );
            let mut migrator = sqlx::migrate!("./migrations");
            migrator.set_ignore_missing(true);
            Ok(Some(migrator))
        }
        Later::Breaking(version, description) => bail!(
            "the database has migration {version} ({description}) from a later release, which this release cannot run beside; start that release, or restore the database copy taken before it"
        ),
    }
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct Applied {
    pub version: i64,
    pub description: String,
    pub success: bool,
    #[serde(serialize_with = "serialize_checksum")]
    pub checksum: Vec<u8>,
}

fn serialize_checksum<S: serde::Serializer>(
    bytes: &[u8],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&hex::encode(bytes))
}

async fn applied(conn: &mut SqliteConnection) -> Result<Vec<Applied>> {
    let present: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '_sqlx_migrations')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !present {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as(
        "SELECT version, description, success, checksum FROM _sqlx_migrations ORDER BY version",
    )
    .fetch_all(conn)
    .await?)
}

async fn has_table(conn: &mut SqliteConnection, name: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?)",
    )
    .bind(name)
    .fetch_one(&mut *conn)
    .await?)
}

/// Run a parsed migration command and return its JSON report.
pub async fn execute(command: Command) -> Result<serde_json::Value> {
    let changing = command.action != Action::Status;
    let mut conn = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&command.path)
            .create_if_missing(command.create)
            .read_only(!changing)
            .locking_mode(if changing {
                SqliteLockingMode::Exclusive
            } else {
                SqliteLockingMode::Normal
            })
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5)),
    )
    .await
    .with_context(|| {
        format!(
            "open database {}; restore a missing established database, or use up --create for a fresh installation",
            command.path.display()
        )
    })?;
    let result = execute_on(&command, &mut conn).await;
    let closed = conn.close().await;
    let result = result?;
    closed?;
    Ok(result)
}

async fn execute_on(command: &Command, conn: &mut SqliteConnection) -> Result<serde_json::Value> {
    if command.action != Action::Status {
        // Exclusive locking mode retains this lock after COMMIT until close.
        // In WAL mode it also rejects already-open application readers/writers.
        sqlx::raw_sql("BEGIN EXCLUSIVE; COMMIT;")
            .execute(&mut *conn)
            .await
            .context(
                "database is in use; stop order-up-server and all other database clients before schema maintenance",
            )?;
    }

    let history = applied(conn).await?;
    verify_history(&history, command.action == Action::Status)?;
    let current = history.last().map_or(0, |m| m.version);

    match command.action {
        Action::Status => {
            let runs_exists = has_table(conn, "runs").await?;
            let needs_baseline_adoption = history.is_empty() && runs_exists;
            Ok(serde_json::json!({
                "database": command.path,
                "applied": history,
                "available": available(),
                "needs_baseline_adoption": needs_baseline_adoption,
            }))
        }
        Action::AdoptBaseline => adopt_baseline(command, conn, &history).await,
        Action::Up => {
            if history.is_empty() && has_table(conn, "runs").await? {
                bail!(
                    "database {} already contains order up tables without _sqlx_migrations; run `order-up migrate adopt-baseline --database {}` first",
                    command.path.display(),
                    command.path.display()
                );
            }
            ensure!(
                command.target.is_none_or(|target| target >= current),
                "up cannot lower the schema version; use down"
            );
            MIGRATOR.run_direct(command.target, conn, false).await?;
            Ok(serde_json::json!({
                "database": command.path,
                "applied": applied(conn).await?,
                "available": available(),
            }))
        }
        Action::Down => {
            let target = command.target.context("down requires --to")?;
            if current >= DURABLE_RECEIPTS_VERSION && target < DURABLE_RECEIPTS_VERSION {
                ensure_rollback_safe(&command.path).await?;
            }
            ensure!(
                target <= current,
                "down cannot raise the schema version; use up"
            );
            MIGRATOR.undo(&mut *conn, target).await?;
            Ok(serde_json::json!({
                "database": command.path,
                "applied": applied(conn).await?,
                "available": available(),
            }))
        }
    }
}

async fn adopt_baseline(
    command: &Command,
    conn: &mut SqliteConnection,
    history: &[Applied],
) -> Result<serde_json::Value> {
    let baseline = up_migration(BASELINE_VERSION)
        .context("embedded baseline migration 0001_baseline is missing")?;

    // Idempotent re-run: if 0001_baseline is already recorded (and checksum
    // already passed `verify_history`), verify full baseline schema integrity
    // and return cleanly without mutating or taking a duplicate backup.
    if history.iter().any(|m| m.version == BASELINE_VERSION) {
        let renamed_delivery = history.iter().any(|m| m.version >= DELIVERY_RENAME_VERSION);
        verify_baseline_schema_with_renames(conn, true, renamed_delivery).await?;
        return Ok(serde_json::json!({
            "database": command.path,
            "already_adopted": true,
            "backup": serde_json::Value::Null,
            "created_lazy_tables": Vec::<String>::new(),
            "applied": applied(conn).await?,
            "available": available(),
        }));
    }

    ensure!(
        history.is_empty(),
        "database already has _sqlx_migrations rows {:?} without baseline version {BASELINE_VERSION}",
        history.iter().map(|m| m.version).collect::<Vec<_>>()
    );

    // 1. Validate the existing Python-created schema BEFORE taking any write action.
    verify_baseline_schema(conn, false).await?;

    // 2. Take a self-contained SQLite online backup (VACUUM INTO merges WAL cleanly).
    let backup_path = resolve_backup_path(&command.path, command.backup.as_deref())?;
    create_online_backup(conn, &backup_path).await?;

    // 3. Atomically create any absent lazily-created baseline tables, create
    //    _sqlx_migrations, and record 0001_baseline with sqlx's exact checksum.
    let mut created_lazy_tables = Vec::new();
    let mut tx = conn.begin().await?;
    for lazy in LAZY_TABLES {
        if !has_table(&mut tx, lazy.name).await? {
            sqlx::raw_sql(lazy.create_sql).execute(&mut *tx).await?;
            created_lazy_tables.push(lazy.name.to_owned());
        }
    }
    (*tx).ensure_migrations_table("_sqlx_migrations").await?;
    sqlx::query(
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
         VALUES (?, ?, TRUE, ?, 0)",
    )
    .bind(baseline.version)
    .bind(baseline.description.as_ref())
    .bind(baseline.checksum.as_ref())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    // 4. Re-verify the full 48-table schema and recorded history post-commit.
    verify_baseline_schema(conn, true).await?;
    let recorded = applied(conn).await?;
    verify_history(&recorded, false)?;

    Ok(serde_json::json!({
        "database": command.path,
        "already_adopted": false,
        "backup": backup_path,
        "created_lazy_tables": created_lazy_tables,
        "applied": recorded,
        "available": available(),
    }))
}

fn resolve_backup_path(database: &Path, explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(path) = explicit {
        ensure!(
            !path.exists(),
            "backup path {} already exists; remove it or choose another path",
            path.display()
        );
        return Ok(path.to_path_buf());
    }
    let file_name = database
        .file_name()
        .context("database path has no file name")?
        .to_string_lossy();
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    for suffix in 0..1000u32 {
        let candidate_name = if suffix == 0 {
            format!("{file_name}.pre-adopt-{stamp}.bak")
        } else {
            format!("{file_name}.pre-adopt-{stamp}-{suffix}.bak")
        };
        let candidate = database.with_file_name(candidate_name);
        if !candidate.exists() {
            return Ok(candidate);
        }
    }
    bail!(
        "could not allocate a unique backup filename beside {}",
        database.display()
    );
}

async fn create_online_backup(conn: &mut SqliteConnection, backup_path: &Path) -> Result<()> {
    if let Some(parent) = backup_path.parent() {
        if !parent.as_os_str().is_empty() {
            ensure!(
                parent.is_dir(),
                "backup parent directory {} does not exist",
                parent.display()
            );
        }
    }
    let backup_str = backup_path
        .to_str()
        .context("backup path must be valid UTF-8 for SQLite VACUUM INTO")?;
    sqlx::query("VACUUM INTO ?")
        .bind(backup_str)
        .execute(&mut *conn)
        .await
        .with_context(|| format!("create SQLite online backup at {}", backup_path.display()))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(backup_path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("restrict permissions on {}", backup_path.display()))?;
    }
    let file = std::fs::File::open(backup_path)
        .with_context(|| format!("open backup {} for sync", backup_path.display()))?;
    file.sync_all()
        .with_context(|| format!("fsync backup {}", backup_path.display()))?;
    if let Some(parent) = backup_path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
    }
    Ok(())
}

fn verify_history(history: &[Applied], beside_later: bool) -> Result<()> {
    let compatible_later = beside_later && matches!(Later::of(history), Later::Compatible(_));
    for record in history {
        ensure!(record.success, "migration {} is dirty", record.version);
        let Some(expected) = up_migration(record.version) else {
            ensure!(
                compatible_later,
                "unknown applied migration {}; use the matching release",
                record.version
            );
            continue;
        };
        ensure!(
            record.checksum.as_slice() == expected.checksum.as_ref(),
            "migration {} checksum differs; use the matching release or recreate the disposable development database",
            record.version
        );
    }
    Ok(())
}

fn available() -> Vec<serde_json::Value> {
    MIGRATOR
        .iter()
        .filter(|m| m.migration_type.is_up_migration())
        .map(|m| {
            serde_json::json!({
                "version": m.version,
                "description": m.description,
                "checksum": hex::encode(m.checksum.as_ref()),
                "reversible": reversible(m.version),
            })
        })
        .collect()
}

/// Run offline migration maintenance without starting servers or reading credentials.
pub async fn run_cli(args: Vec<OsString>) -> Result<()> {
    let Some(command) = parse(args)? else {
        println!("{HELP}");
        return Ok(());
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&execute(command).await?)?
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Baseline schema verification (45 core tables + 3 lazy tables + 12 indexes + 3 triggers)
// ---------------------------------------------------------------------------

struct ExpectedTable {
    name: &'static str,
    columns: &'static [&'static str],
    primary_key: &'static [&'static str],
}

struct LazyTable {
    spec: ExpectedTable,
    name: &'static str,
    create_sql: &'static str,
}

struct ExpectedIndex {
    name: &'static str,
    table: &'static str,
    unique: bool,
    required_where_fragments: &'static [&'static str],
}

struct ExpectedTrigger {
    name: &'static str,
    table: &'static str,
}

const CORE_TABLES: &[ExpectedTable] = &[
    ExpectedTable {
        name: "runs",
        columns: &[
            "id",
            "issue_id",
            "identifier",
            "title",
            "instructions",
            "fingerprint",
            "stage",
            "attempt",
            "created",
            "updated",
            "head",
            "tree",
            "agent_id",
            "summary",
            "pr_url",
            "cancel",
            "base",
            "target_id",
            "profile_hash",
            "stage_id",
            "stage_hash",
            "stage_spec",
            "task_spec",
            "feedback_parent",
            "published_head",
            "published_branch",
            "order_id",
        ],
        primary_key: &["id"],
    },
    ExpectedTable {
        name: "verifier_deferrals",
        columns: &["run_id", "attempt", "until"],
        primary_key: &["run_id"],
    },
    ExpectedTable {
        name: "first_quick_results",
        columns: &["run_id", "attempt", "finished"],
        primary_key: &["run_id", "attempt"],
    },
    ExpectedTable {
        name: "browser_review_replies",
        columns: &["session", "head", "request_id", "command", "reply"],
        primary_key: &["session", "head", "request_id"],
    },
    ExpectedTable {
        name: "browser_review_checks",
        columns: &["session", "head", "criterion", "step"],
        primary_key: &["session", "head", "criterion"],
    },
    ExpectedTable {
        name: "verifier_results",
        columns: &["run_id", "attempt", "generation", "result"],
        primary_key: &["run_id", "attempt", "generation"],
    },
    ExpectedTable {
        name: "fleet_runs",
        columns: &["run_id", "parent_id", "parent_hash", "project_type"],
        primary_key: &["run_id"],
    },
    ExpectedTable {
        name: "pr_repairs",
        columns: &[
            "child",
            "parent",
            "parent_attempt",
            "repository",
            "number",
            "url",
            "branch",
            "base_ref",
            "expected",
            "kind",
            "event",
            "body",
            "digest",
            "state",
            "applied_at",
        ],
        primary_key: &["child"],
    },
    ExpectedTable {
        name: "pr_repair_alerts",
        columns: &["parent", "head", "reason", "observed"],
        primary_key: &["parent", "head", "reason"],
    },
    ExpectedTable {
        name: "publication_claims",
        columns: &["run_id", "repository", "base_ref", "branch", "head"],
        primary_key: &["run_id"],
    },
    ExpectedTable {
        name: "pr_ci_observations",
        columns: &["run_id", "attempt", "head", "pr_url", "observed", "checks"],
        primary_key: &["run_id", "attempt"],
    },
    ExpectedTable {
        name: "pr_flake_checks",
        columns: &[
            "run_id",
            "attempt",
            "head",
            "check_id",
            "job_attempt",
            "retry_after",
        ],
        primary_key: &["run_id", "attempt", "head", "check_id", "job_attempt"],
    },
    ExpectedTable {
        name: "pr_flake_proposals",
        columns: &["source", "proposal", "issue", "retry_after"],
        primary_key: &["source"],
    },
    ExpectedTable {
        name: "pr_owner_feedback",
        columns: &[
            "run_id", "attempt", "head", "pr_url", "owner", "observed", "reviews",
        ],
        primary_key: &["run_id", "attempt"],
    },
    ExpectedTable {
        name: "published_pr_times",
        columns: &["run_id", "attempt", "created_at"],
        primary_key: &["run_id", "attempt"],
    },
    ExpectedTable {
        name: "abandoned_publications",
        columns: &[
            "run_id",
            "repository",
            "base_ref",
            "branch",
            "head",
            "recorded",
            "reason",
            "checked",
            "late_url",
        ],
        primary_key: &["run_id"],
    },
    ExpectedTable {
        name: "settings",
        columns: &["key", "value"],
        primary_key: &["key"],
    },
    ExpectedTable {
        name: "outbox",
        columns: &["id", "issue_id", "content", "sent"],
        primary_key: &["id"],
    },
    ExpectedTable {
        name: "pending_review_cleanup",
        columns: &["session", "run_id", "agent_id"],
        primary_key: &["session"],
    },
    ExpectedTable {
        name: "pending_coder_cleanup",
        columns: &[
            "session", "run_id", "attempt", "provider", "model", "agent_id", "manual",
        ],
        primary_key: &["session"],
    },
    ExpectedTable {
        name: "released_coder_slots",
        columns: &["session", "run_id", "released"],
        primary_key: &["session"],
    },
    ExpectedTable {
        name: "coding_sessions",
        columns: &[
            "run_id",
            "attempt",
            "session",
            "base",
            "bundle",
            "provider",
            "model",
            "preferences",
            "deadline",
            "agent_id",
            "coder_family",
        ],
        primary_key: &["run_id", "attempt"],
    },
    ExpectedTable {
        name: "assignment_models",
        columns: &["provider", "model"],
        primary_key: &["provider", "model"],
    },
    ExpectedTable {
        name: "rounds",
        columns: &[
            "id",
            "run_id",
            "attempt",
            "round",
            "kind",
            "head",
            "started",
            "finished",
            "outcome",
            "detail",
            "reviewer_provider",
        ],
        primary_key: &["id"],
    },
    ExpectedTable {
        name: "review_handles",
        columns: &["round_id", "session", "deadline", "agent_id", "reply"],
        primary_key: &["round_id"],
    },
    ExpectedTable {
        name: "run_transitions",
        columns: &["run_id", "attempt", "stage", "stamp"],
        primary_key: &["run_id", "attempt", "stage"],
    },
    ExpectedTable {
        name: "delivery_events",
        columns: &[
            "id", "run_id", "attempt", "stage", "stamp", "head", "pr_url",
        ],
        primary_key: &["id"],
    },
    ExpectedTable {
        name: "delivery_rollouts",
        columns: &[
            "source",
            "app",
            "target",
            "repository",
            "branch",
            "environment",
            "profile_hash",
            "revision",
            "sample_key",
            "started",
            "finished",
            "duration",
            "observed",
        ],
        primary_key: &["source", "app", "revision", "sample_key"],
    },
    ExpectedTable {
        name: "delivery_rollout_commits",
        columns: &[
            "repository",
            "revision",
            "branch",
            "first_seen",
            "next_lookup",
        ],
        primary_key: &["repository", "revision", "branch"],
    },
    ExpectedTable {
        name: "delivery_rollout_prs",
        columns: &["repository", "revision", "url"],
        primary_key: &["repository", "revision", "url"],
    },
    ExpectedTable {
        name: "delivery_deployments",
        columns: &[
            "run_id",
            "attempt",
            "target",
            "revision",
            "environment",
            "observed_at",
        ],
        primary_key: &[
            "run_id",
            "attempt",
            "target",
            "revision",
            "environment",
            "observed_at",
        ],
    },
    ExpectedTable {
        name: "verifier_executions",
        columns: &["run_id", "attempt", "generation", "identity", "inputs"],
        primary_key: &["run_id", "attempt", "generation"],
    },
    ExpectedTable {
        name: "task_seeds",
        columns: &[
            "run_id",
            "attempt",
            "base",
            "sha256",
            "quick",
            "failed",
            "diagnostic",
        ],
        primary_key: &["run_id", "attempt"],
    },
    ExpectedTable {
        name: "task_repetitions",
        columns: &["run_id", "attempt", "head", "receipt"],
        primary_key: &["run_id", "attempt", "head"],
    },
    ExpectedTable {
        name: "starts",
        columns: &["id", "run_id", "started"],
        primary_key: &["id"],
    },
    ExpectedTable {
        name: "kind_versions",
        columns: &["kind", "version", "definition", "sha256", "recorded"],
        primary_key: &["kind", "version"],
    },
    ExpectedTable {
        name: "orders",
        columns: &[
            "id",
            "kind",
            "kind_version",
            "kind_sha256",
            "inputs",
            "target_id",
            "title",
            "state",
            "route_rev",
            "split_from",
            "created",
            "updated",
        ],
        primary_key: &["id"],
    },
    ExpectedTable {
        name: "order_issues",
        columns: &["order_id", "issue_id", "identifier", "role"],
        primary_key: &["order_id", "issue_id"],
    },
    ExpectedTable {
        name: "order_routes",
        columns: &["order_id", "rev", "stations", "created"],
        primary_key: &["order_id", "rev"],
    },
    ExpectedTable {
        name: "order_amendments",
        columns: &[
            "id", "order_id", "action", "from_rev", "to_rev", "detail", "actor", "reason", "at",
        ],
        primary_key: &["id"],
    },
    ExpectedTable {
        name: "station_evidence",
        columns: &[
            "id",
            "order_id",
            "station_key",
            "entry",
            "payload",
            "actor",
            "reason",
            "at",
        ],
        primary_key: &["id"],
    },
    ExpectedTable {
        name: "order_splits",
        columns: &[
            "order_id",
            "rev",
            "identity",
            "status",
            "asks",
            "issue_id",
            "identifier",
            "child_id",
            "updated",
        ],
        primary_key: &["order_id", "rev"],
    },
    ExpectedTable {
        name: "route_offers",
        columns: &[
            "order_id",
            "kind",
            "from_version",
            "to_version",
            "proposed_rev",
            "state",
            "offered",
            "decided_by",
            "decided_at",
            "reason",
        ],
        // Enforces the LAB-53 -> post-LAB-53 rekeying (order_id, kind, to_version).
        primary_key: &["order_id", "kind", "to_version"],
    },
    ExpectedTable {
        name: "task_texts",
        columns: &["sha256", "name", "body", "recorded"],
        primary_key: &["sha256", "name"],
    },
    ExpectedTable {
        name: "run_tasks",
        columns: &["run_id", "kind", "definition", "prompt"],
        primary_key: &["run_id"],
    },
];

const LAZY_TABLES: &[LazyTable] = &[
    LazyTable {
        name: "yard_delivery_prs",
        spec: ExpectedTable {
            name: "yard_delivery_prs",
            columns: &[
                "issue_ref",
                "repository",
                "number",
                "opened_at",
                "merged_at",
                "closed_at",
                "url",
                "observed_at",
            ],
            primary_key: &["issue_ref", "repository", "number"],
        },
        create_sql: "CREATE TABLE IF NOT EXISTS yard_delivery_prs (
            issue_ref TEXT NOT NULL,
            repository TEXT NOT NULL,
            number INTEGER NOT NULL,
            opened_at TEXT NOT NULL,
            merged_at TEXT,
            closed_at TEXT,
            url TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            PRIMARY KEY(issue_ref, repository, number)
        )",
    },
    LazyTable {
        name: "yard_delivery_poll",
        spec: ExpectedTable {
            name: "yard_delivery_poll",
            columns: &["repository", "number", "attempted"],
            primary_key: &["repository", "number"],
        },
        create_sql: "CREATE TABLE IF NOT EXISTS yard_delivery_poll (
            repository TEXT,
            number INTEGER,
            attempted REAL,
            PRIMARY KEY(repository, number)
        )",
    },
    LazyTable {
        name: "delivery_phase_activity",
        spec: ExpectedTable {
            name: "delivery_phase_activity",
            columns: &[
                "run_id", "attempt", "target", "revision", "pid", "boot", "started",
            ],
            primary_key: &["run_id", "attempt", "target", "revision"],
        },
        create_sql: "CREATE TABLE IF NOT EXISTS delivery_phase_activity (
            run_id TEXT,
            attempt INTEGER,
            target TEXT,
            revision TEXT,
            pid INTEGER,
            boot TEXT,
            started TEXT,
            PRIMARY KEY(run_id, attempt, target, revision)
        )",
    },
];

const EXPECTED_INDEXES: &[ExpectedIndex] = &[
    ExpectedIndex {
        name: "delivery_event_attempt",
        table: "delivery_events",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "rollout_identity",
        table: "delivery_rollouts",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "rollout_candidate",
        table: "delivery_rollouts",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "rollout_pull",
        table: "delivery_rollout_prs",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "order_primary_issue",
        table: "order_issues",
        unique: true,
        required_where_fragments: &["role='primary'"],
    },
    ExpectedIndex {
        name: "order_issue",
        table: "order_issues",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "order_amendment",
        table: "order_amendments",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "station_evidence_order",
        table: "station_evidence",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "one_open_offer",
        table: "route_offers",
        unique: true,
        required_where_fragments: &["state='offered'"],
    },
    ExpectedIndex {
        name: "round_attempt",
        table: "rounds",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "run_order",
        table: "runs",
        unique: false,
        required_where_fragments: &[],
    },
    ExpectedIndex {
        name: "one_open_issue",
        table: "runs",
        unique: true,
        required_where_fragments: &[
            "feedback_parent IS NULL",
            "'failed'",
            "'needs_you'",
            "'interrupted'",
            "'cancelled'",
            "'done'",
            "'merged'",
            "'closed'",
        ],
    },
];

const EXPECTED_TRIGGERS: &[ExpectedTrigger] = &[
    ExpectedTrigger {
        name: "record_stage",
        table: "runs",
    },
    ExpectedTrigger {
        name: "delivery_start",
        table: "runs",
    },
    ExpectedTrigger {
        name: "delivery_transition",
        table: "runs",
    },
];

async fn verify_table_shape(
    conn: &mut SqliteConnection,
    spec: &ExpectedTable,
    problems: &mut Vec<String>,
) -> Result<()> {
    let rows = sqlx::query("SELECT name, pk FROM pragma_table_info(?)")
        .bind(spec.name)
        .fetch_all(&mut *conn)
        .await?;
    let mut actual_cols = BTreeSet::new();
    let mut pk_cols: Vec<(i64, String)> = Vec::new();
    for row in rows {
        let col_name: String = row.try_get("name")?;
        let pk: i64 = row.try_get("pk")?;
        actual_cols.insert(col_name.clone());
        if pk > 0 {
            pk_cols.push((pk, col_name));
        }
    }
    for &expected in spec.columns {
        if !actual_cols.contains(expected) {
            problems.push(format!("table {} is missing column {expected}", spec.name));
        }
    }
    pk_cols.sort_by_key(|(ord, _)| *ord);
    let actual_pk: Vec<&str> = pk_cols.iter().map(|(_, n)| n.as_str()).collect();
    if actual_pk != spec.primary_key {
        problems.push(format!(
            "table {} primary key mismatch: expected {:?}, found {:?}",
            spec.name, spec.primary_key, actual_pk
        ));
    }
    Ok(())
}

/// Verify that all expected baseline tables, columns, primary keys, indexes,
/// and triggers exist. When `require_lazy` is false (pre-adoption), the three
/// lazily-created Python tables are checked only if already present; when true
/// (post-adoption), all 48 baseline tables must be present.
pub async fn verify_baseline_schema(conn: &mut SqliteConnection, require_lazy: bool) -> Result<()> {
    verify_baseline_schema_with_renames(conn, require_lazy, false).await
}

async fn verify_baseline_schema_with_renames(
    conn: &mut SqliteConnection,
    require_lazy: bool,
    renamed_delivery: bool,
) -> Result<()> {
    let mut problems = Vec::new();

    let tables: BTreeSet<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_schema WHERE type = 'table'")
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .collect();

    for spec in CORE_TABLES {
        if !tables.contains(spec.name) {
            problems.push(format!("missing core table {}", spec.name));
            continue;
        }
        verify_table_shape(conn, spec, &mut problems).await?;
    }

    for lazy in LAZY_TABLES {
        let expected_name = if renamed_delivery {
            match lazy.name {
                "yard_delivery_prs" => "order_up_delivery_prs",
                "yard_delivery_poll" => "order_up_delivery_poll",
                other => other,
            }
        } else {
            lazy.name
        };
        if tables.contains(expected_name) {
            let expected_spec = ExpectedTable {
                name: expected_name,
                columns: lazy.spec.columns,
                primary_key: lazy.spec.primary_key,
            };
            verify_table_shape(conn, &expected_spec, &mut problems).await?;
        } else if require_lazy {
            problems.push(format!("missing lazy baseline table {expected_name}"));
        }
    }

    let index_rows = sqlx::query(
        "SELECT name, tbl_name, sql FROM sqlite_schema WHERE type = 'index' AND sql IS NOT NULL",
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut indexes: BTreeMap<String, (String, String)> = BTreeMap::new();
    for row in index_rows {
        let name: String = row.try_get("name")?;
        let tbl: String = row.try_get("tbl_name")?;
        let sql: String = row.try_get("sql")?;
        indexes.insert(name, (tbl, sql));
    }
    for expected in EXPECTED_INDEXES {
        match indexes.get(expected.name) {
            None => problems.push(format!(
                "missing index {} on {}",
                expected.name, expected.table
            )),
            Some((tbl, sql)) => {
                if tbl != expected.table {
                    problems.push(format!(
                        "index {} is on table {tbl}, expected {}",
                        expected.name, expected.table
                    ));
                }
                if expected.unique && !sql.to_ascii_uppercase().contains("CREATE UNIQUE INDEX") {
                    problems.push(format!("index {} is not UNIQUE", expected.name));
                }
                for fragment in expected.required_where_fragments {
                    if !sql.contains(fragment) {
                        problems.push(format!(
                            "index {} SQL is missing expected predicate fragment {fragment:?}",
                            expected.name
                        ));
                    }
                }
            }
        }
    }

    let trigger_rows =
        sqlx::query("SELECT name, tbl_name FROM sqlite_schema WHERE type = 'trigger'")
            .fetch_all(&mut *conn)
            .await?;
    let mut triggers: BTreeMap<String, String> = BTreeMap::new();
    for row in trigger_rows {
        let name: String = row.try_get("name")?;
        let tbl: String = row.try_get("tbl_name")?;
        triggers.insert(name, tbl);
    }
    for expected in EXPECTED_TRIGGERS {
        match triggers.get(expected.name) {
            None => problems.push(format!(
                "missing trigger {} on {}",
                expected.name, expected.table
            )),
            Some(tbl) if tbl != expected.table => problems.push(format!(
                "trigger {} is on table {tbl}, expected {}",
                expected.name, expected.table
            )),
            Some(_) => {}
        }
    }

    ensure!(
        problems.is_empty(),
        "database schema does not match 0001_baseline ({} issues):\n- {}",
        problems.len(),
        problems.join("\n- ")
    );
    Ok(())
}

/// Reverts a disposable test database down to migration `45` so tests can
/// assert intermediate version-45 state independently of re-applying `46`.
#[cfg(any(test, feature = "test-support"))]
pub async fn migrate_down_to_45_for_test(path: &Path) -> Result<()> {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false);
    let mut conn = SqliteConnection::connect_with(&opts).await?;
    MIGRATOR.undo(&mut conn, 45).await?;
    conn.close().await?;
    Ok(())
}

/// Applies all pending embedded migrations (e.g. `45 -> 46`) against a
/// disposable test database.
#[cfg(any(test, feature = "test-support"))]
pub async fn migrate_up_latest_for_test(path: &Path) -> Result<()> {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false);
    let mut conn = SqliteConnection::connect_with(&opts).await?;
    MIGRATOR.run(&mut conn).await?;
    conn.close().await?;
    Ok(())
}

/// Reads `(state, payload_json)` for one `provider_onboarding_sessions` row
/// directly from SQLite at any schema version >= 45 for migration tests.
#[cfg(any(test, feature = "test-support"))]
pub async fn read_onboarding_session_raw_for_test(
    path: &Path,
    session_id: &str,
) -> Result<Option<(String, String)>> {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false);
    let mut conn = SqliteConnection::connect_with(&opts).await?;
    let row = sqlx::query(
        "SELECT state, payload_json FROM provider_onboarding_sessions WHERE session_id = ?",
    )
    .bind(session_id)
    .fetch_optional(&mut conn)
    .await?;
    conn.close().await?;
    match row {
        Some(r) => Ok(Some((r.try_get("state")?, r.try_get("payload_json")?))),
        None => Ok(None),
    }
}

/// Inserts a raw `provider_onboarding_sessions` row at version 45 so migration
/// tests can verify `0046.up.sql` independently of `0046.down.sql`.
#[cfg(any(test, feature = "test-support"))]
pub async fn insert_onboarding_session_raw_for_test(
    path: &Path,
    session: &order_up_core::provider_onboarding::PersistedOnboardingSession,
) -> Result<()> {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false);
    let mut conn = SqliteConnection::connect_with(&opts).await?;
    let meta = session.meta();
    let payload_json = serde_json::to_string(session)?;
    sqlx::query(
        "INSERT INTO provider_onboarding_sessions \
         (session_id, operator, provider_id, owner, state, mechanism, payload_json, created_at, expires_at, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&meta.session_id)
    .bind(&meta.operator)
    .bind(meta.provider_id.canonical_id())
    .bind(meta.owner.as_str())
    .bind(session.state_name())
    .bind(meta.mechanism.as_str())
    .bind(payload_json)
    .bind(meta.created_at)
    .bind(meta.expires_at)
    .bind(meta.updated_at)
    .execute(&mut conn)
    .await?;
    conn.close().await?;
    Ok(())
}

/// Reads raw `verification_json` for one `provider_connections` row directly
/// from SQLite at any schema version >= 45 for migration tests.
#[cfg(any(test, feature = "test-support"))]
pub async fn read_provider_connection_verification_raw_for_test(
    path: &Path,
    provider_id: &str,
) -> Result<Option<String>> {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false);
    let mut conn = SqliteConnection::connect_with(&opts).await?;
    let raw: Option<String> = sqlx::query_scalar(
        "SELECT verification_json FROM provider_connections WHERE provider_id = ?",
    )
    .bind(provider_id)
    .fetch_optional(&mut conn)
    .await?;
    conn.close().await?;
    Ok(raw)
}

/// Inserts or replaces a raw `provider_connections` row at version 45 (before
/// the `revision` column exists) so migration tests can verify `0046.up.sql`
/// independently of `0046.down.sql`.
#[cfg(any(test, feature = "test-support"))]
pub async fn insert_provider_connection_v45_raw_for_test(
    path: &Path,
    conn_row: &crate::provider_onboarding::StoredProviderConnection,
) -> Result<()> {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false);
    let mut conn = SqliteConnection::connect_with(&opts).await?;
    sqlx::query(
        "INSERT INTO provider_connections \
         (provider_id, owner, install_json, auth_json, verification_json, usage_json, enrollment_json, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT(provider_id) DO UPDATE SET \
             owner = excluded.owner, \
             install_json = excluded.install_json, \
             auth_json = excluded.auth_json, \
             verification_json = excluded.verification_json, \
             usage_json = excluded.usage_json, \
             enrollment_json = excluded.enrollment_json, \
             updated_at = excluded.updated_at",
    )
    .bind(conn_row.provider_id.canonical_id())
    .bind(conn_row.owner.as_str())
    .bind(serde_json::to_string(&conn_row.install)?)
    .bind(serde_json::to_string(&conn_row.auth)?)
    .bind(serde_json::to_string(&conn_row.verification)?)
    .bind(serde_json::to_string(&conn_row.usage)?)
    .bind(serde_json::to_string(&conn_row.enrollment)?)
    .bind(&conn_row.updated_at)
    .execute(&mut conn)
    .await?;
    conn.close().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_status_adopt_up_down_and_rejects_bad_flags() {
        let cmd = parse(vec![
            "migrate".into(),
            "status".into(),
            "--database".into(),
            "/tmp/runs.sqlite3".into(),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(cmd.action, Action::Status);
        assert_eq!(cmd.path, PathBuf::from("/tmp/runs.sqlite3"));

        let cmd = parse(vec![
            "migrate".into(),
            "adopt-baseline".into(),
            "--database".into(),
            "/tmp/runs.sqlite3".into(),
            "--backup".into(),
            "/tmp/runs.bak".into(),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(cmd.action, Action::AdoptBaseline);
        assert_eq!(cmd.backup, Some(PathBuf::from("/tmp/runs.bak")));

        let cmd = parse(vec![
            "migrate".into(),
            "up".into(),
            "--database".into(),
            "/tmp/runs.sqlite3".into(),
            "--create".into(),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(cmd.action, Action::Up);
        assert!(cmd.create);

        // down --to 0 requires --allow-data-loss
        assert!(parse(vec![
            "migrate".into(),
            "down".into(),
            "--database".into(),
            "/tmp/runs.sqlite3".into(),
            "--to".into(),
            "0".into(),
        ])
        .is_err());

        // --backup is rejected on non-adopt-baseline actions
        assert!(parse(vec![
            "migrate".into(),
            "up".into(),
            "--database".into(),
            "/tmp/runs.sqlite3".into(),
            "--backup".into(),
            "/tmp/runs.bak".into(),
        ])
        .is_err());

        // --help prints help cleanly
        assert!(parse(vec!["migrate".into(), "--help".into()])
            .unwrap()
            .is_none());
    }

    #[test]
    fn every_embedded_migration_is_reversible() {
        let ups: Vec<i64> = MIGRATOR
            .iter()
            .filter(|m| m.migration_type.is_up_migration())
            .map(|m| m.version)
            .collect();
        assert_eq!(
            ups,
            vec![
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 24, 25,
                26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 43, 44, 45, 46
            ]
        );
        for v in ups {
            assert!(reversible(v), "migration {v} must have a .down.sql");
        }
    }
}
