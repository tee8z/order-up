//! Agent-written, read-only SQL over one target's authorized history.
//!
//! The live database is never exposed. Each call copies only the rows that
//! the fixed history tools may already return into a private in-memory
//! database. These are runs, verifier and controller events, work lessons, and
//! PR verification metadata for the current target and profile, with secrets
//! scrubbed. The call then locks that connection down before it runs one
//! agent-supplied statement:
//!
//! - an authorizer permits only `SELECT`, table reads, functions and recursive
//!   CTEs, so `ATTACH`, `PRAGMA`, writes and DDL fail. The one pragma
//!   exception is argument-free `PRAGMA data_version`, which FTS5 issues
//!   internally while answering `MATCH`. Table-valued pragma functions such as
//!   `pragma_table_info` re-enter the authorizer as pragmas and are denied.
//!   `randomblob`, `zeroblob`, `fts3_tokenizer` and `load_extension` are denied;
//! - the attached-database limit is zero, so no other file can be opened;
//! - the statement must be exactly one read-only statement;
//! - values are capped at 8 KiB, the largest possible snapshot cell;
//! - a progress handler enforces a 2-second deadline and a 32 MiB budget for
//!   temp-file writes. Large sorts and materializations spill to SQLite's
//!   unlinked temp files in TMPDIR, and each connection steps on its own
//!   worker thread, so the handler meters that thread's `wchar` in
//!   `/proc/thread-self/io` and stops the statement at the budget;
//! - rows, cell sizes and total output are capped;
//! - at most two calls run at once, and the live read transaction ends
//!   before agent SQL runs.
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::ptr::{null, null_mut};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;

use anyhow::{ensure, Context, Result};
use libsqlite3_sys as ffi;
use order_up_core::land_queue::scrub_secrets;
use serde_json::{json, Map, Value};
use sqlx::sqlite::{SqliteRow, SqliteValueRef};
use sqlx::{Connection, Decode, Row, Sqlite, SqliteConnection, TypeInfo, ValueRef};
use tokio_stream::StreamExt;

use super::{head_prefix, verification, Citation};

/// Upper bounds for the snapshot. They are generous because the snapshot
/// lives in memory for one call and holds metadata and short summaries only.
const MAX_RUNS: i64 = 5_000;
const MAX_EVENTS: i64 = 50_000;
const MAX_LESSONS: i64 = 20_000;
const MAX_VERIFICATIONS: usize = 10_000;

const MAX_SQL_BYTES: usize = 8_000;
const MAX_ROWS: usize = 200;
const MAX_CELL_CHARS: usize = 2_000;
const MAX_OUTPUT_BYTES: usize = 64 * 1024;
/// Snapshot cells hold at most 2048 characters, at most 8 KiB as UTF-8.
const MAX_VALUE_BYTES: c_int = 8 * 1024;
const DEADLINE: Duration = Duration::from_secs(2);
/// Temp-file bytes one statement may write before it is interrupted.
const MAX_TEMP_WRITE_BYTES: u64 = 32 << 20;
/// Callers beyond the permit limit give up instead of queueing forever.
const PERMIT_WAIT: Duration = Duration::from_secs(10);
/// Each call holds a full in-memory snapshot. Bound concurrent snapshots.
static PERMITS: Semaphore = Semaphore::const_new(2);
/// Functions that can leak process addresses, load code or allocate large
/// values without reading the snapshot.
const DENIED_FUNCTIONS: &[&[u8]] = &[
    b"fts3_tokenizer",
    b"load_extension",
    b"randomblob",
    b"zeroblob",
];

/// Tables and full-text indexes visible to `history_sql`. Shown in the tool
/// description and returned with every result so agents can plan queries.
pub const SCHEMA: &str = "\
runs(run_id, identifier, title, stage, attempt, created, updated, pr_url)
events(run_id, attempt, seq, ts, source, kind, status, summary, run_stage, head_prefix) -- verifier and controller events only
lessons(lesson_id, run_id, attempt, issue_ref, pr_url, source_kind, explicitness, scope, area, rule_ref, repeat_violation, file_path, summary, created_at, consolidated)
verifications(receipt_id, queue_id, repository, pr_number, source, ts, revision, outcome, queue_state, stages, summary) -- stages is a JSON array
events_fts(summary, kind, status), lessons_fts(summary, rule_ref, file_path, area), verifications_fts(summary, outcome, stages) -- FTS5, rowid joins the base table rowid";

const DDL: &str = "
CREATE TABLE runs(run_id TEXT PRIMARY KEY, identifier TEXT, title TEXT, stage TEXT,
    attempt INTEGER, created TEXT, updated TEXT, pr_url TEXT);
CREATE TABLE events(run_id TEXT, attempt INTEGER, seq INTEGER, ts TEXT, source TEXT,
    kind TEXT, status TEXT, summary TEXT, run_stage TEXT, head_prefix TEXT);
CREATE INDEX events_position ON events(run_id, attempt, seq);
CREATE TABLE lessons(lesson_id TEXT PRIMARY KEY, run_id TEXT, attempt INTEGER, issue_ref TEXT,
    pr_url TEXT, source_kind TEXT, explicitness TEXT, scope TEXT, area TEXT, rule_ref TEXT,
    repeat_violation INTEGER, file_path TEXT, summary TEXT, created_at TEXT, consolidated INTEGER);
CREATE TABLE verifications(receipt_id INTEGER, queue_id INTEGER, repository TEXT,
    pr_number INTEGER, source TEXT, ts TEXT, revision TEXT, outcome TEXT, queue_state TEXT,
    stages TEXT, summary TEXT);
CREATE VIRTUAL TABLE events_fts USING fts5(summary, kind, status, content='events');
CREATE VIRTUAL TABLE lessons_fts USING fts5(summary, rule_ref, file_path, area, content='lessons');
CREATE VIRTUAL TABLE verifications_fts USING fts5(summary, outcome, stages, content='verifications');
";

#[derive(sqlx::FromRow)]
struct EventRow {
    run_id: String,
    attempt: i64,
    seq: i64,
    ts: String,
    source: String,
    kind: String,
    status: String,
    summary: String,
    run_stage: String,
    source_event_id: String,
}

#[derive(Default)]
struct Counts {
    runs: usize,
    events: usize,
    lessons: usize,
    verifications: usize,
    truncated: bool,
}

/// `id, identifier, title, stage, attempt, created, updated, pr_url`.
type RunRow = (
    String,
    String,
    String,
    String,
    i64,
    String,
    String,
    Option<String>,
);

/// Copy the authorized slice of history out of the live database. Uses the
/// same scope rules as the fixed history tools.
async fn load(
    src: &mut SqliteConnection,
    dest: &mut SqliteConnection,
    target: &str,
    repo: &str,
    profile: &str,
) -> Result<Counts> {
    let mut counts = Counts::default();
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type='table'
         AND name IN ('runs','attempt_events','work_lessons','verification_receipts','land_queue')",
    )
    .fetch_all(&mut *src)
    .await?;
    let has = |name: &str| tables.iter().any(|t| t == name);

    if has("runs") {
        let runs: Vec<RunRow> = sqlx::query_as(
            "SELECT id, identifier, title, stage, attempt, created, updated, pr_url
                 FROM runs WHERE target_id=? AND profile_hash=? ORDER BY rowid DESC LIMIT ?",
        )
        .bind(target)
        .bind(profile)
        .bind(MAX_RUNS + 1)
        .fetch_all(&mut *src)
        .await?;
        counts.truncated |= runs.len() as i64 > MAX_RUNS;
        let rows: Vec<Value> = runs
            .into_iter()
            .take(MAX_RUNS as usize)
            .map(
                |(id, identifier, title, stage, attempt, created, updated, pr_url)| {
                    json!([
                        id,
                        scrub(&identifier, 128),
                        scrub(&title, 512),
                        stage,
                        attempt,
                        created,
                        updated,
                        pr_url.map(|u| scrub(&u, 512))
                    ])
                },
            )
            .collect();
        counts.runs = insert(dest, "runs", 8, &rows).await?;
    }

    if has("runs") && has("attempt_events") {
        // Select summary text only for trusted sources, never transcript rows.
        let events: Vec<EventRow> = sqlx::query_as(
            "SELECT e.run_id, e.attempt, e.seq, e.ts, e.source, e.kind,
                    coalesce(e.status,'') AS status, e.summary, e.source_event_id,
                    r.stage AS run_stage
             FROM attempt_events e JOIN runs r ON r.id=e.run_id
             WHERE r.target_id=? AND r.profile_hash=? AND e.source IN ('verifier','controller')
             ORDER BY e.rowid DESC LIMIT ?",
        )
        .bind(target)
        .bind(profile)
        .bind(MAX_EVENTS + 1)
        .fetch_all(&mut *src)
        .await?;
        counts.truncated |= events.len() as i64 > MAX_EVENTS;
        let rows: Vec<Value> = events
            .into_iter()
            .take(MAX_EVENTS as usize)
            .map(|e| {
                let status = scrub(&e.status, 256);
                let head = head_prefix(&e.source, &status, e.attempt, &e.source_event_id);
                json!([
                    e.run_id,
                    e.attempt,
                    e.seq,
                    e.ts,
                    e.source,
                    e.kind,
                    status,
                    scrub(&e.summary, crate::harness::MAX_EVENT_SUMMARY_CHARS),
                    e.run_stage,
                    head
                ])
            })
            .collect();
        counts.events = insert(dest, "events", 10, &rows).await?;
    }

    if has("runs") && has("work_lessons") {
        let lessons: Vec<SqliteRow> = sqlx::query(
            "SELECT l.id, l.run_id, l.attempt, l.issue_ref, l.pr_url, l.source_kind,
                    l.explicitness, l.scope, l.area, l.rule_ref, l.repeat_violation,
                    l.file_path, l.summary, l.created_at, l.consolidated_at IS NOT NULL AS consolidated
             FROM work_lessons l JOIN runs r ON r.id=l.run_id AND r.target_id=l.target_id
             WHERE l.target_id=? AND r.profile_hash=? ORDER BY l.rowid DESC LIMIT ?",
        )
        .bind(target)
        .bind(profile)
        .bind(MAX_LESSONS + 1)
        .fetch_all(&mut *src)
        .await?;
        counts.truncated |= lessons.len() as i64 > MAX_LESSONS;
        let mut rows = Vec::with_capacity(lessons.len());
        for l in lessons.iter().take(MAX_LESSONS as usize) {
            let text = |col: &str, max: usize| -> Result<Option<String>> {
                Ok(l.try_get::<Option<String>, _>(col)?.map(|s| scrub(&s, max)))
            };
            rows.push(json!([
                l.try_get::<String, _>("id")?,
                l.try_get::<Option<String>, _>("run_id")?,
                l.try_get::<Option<i64>, _>("attempt")?,
                text("issue_ref", 128)?,
                text("pr_url", 512)?,
                l.try_get::<String, _>("source_kind")?,
                l.try_get::<String, _>("explicitness")?,
                l.try_get::<String, _>("scope")?,
                text("area", 128)?,
                text("rule_ref", 256)?,
                l.try_get::<i64, _>("repeat_violation")?,
                text("file_path", 512)?,
                scrub(&l.try_get::<String, _>("summary")?, 2048),
                l.try_get::<String, _>("created_at")?,
                l.try_get::<bool, _>("consolidated")?,
            ]));
        }
        counts.lessons = insert(dest, "lessons", 15, &rows).await?;
    }

    if has("verification_receipts") || has("land_queue") {
        let mut rows = Vec::new();
        let mut through = (
            if has("verification_receipts") {
                i64::MAX
            } else {
                0
            },
            if has("land_queue") { i64::MAX } else { 0 },
        );
        while rows.len() < MAX_VERIFICATIONS && (through.0 > 0 || through.1 > 0) {
            let page = verification::page(src, target, repo, profile, None, through).await?;
            if page.is_empty() {
                break;
            }
            let (mut receipt, mut failure) = (None::<i64>, None::<i64>);
            for item in page {
                match item.citation {
                    Citation::Receipt { receipt_id } => {
                        receipt = Some(receipt.map_or(receipt_id, |r| r.min(receipt_id)))
                    }
                    Citation::Failure { queue_id } => {
                        failure = Some(failure.map_or(queue_id, |f| f.min(queue_id)))
                    }
                    _ => {}
                }
                let v = serde_json::to_value(&item)?;
                rows.push(json!([
                    v["receipt_id"],
                    v["queue_id"],
                    v["repository"],
                    v["pr_number"],
                    v["source"],
                    v["ts"],
                    v["revision"],
                    v["outcome"],
                    v["queue_state"],
                    v["stages"].to_string(),
                    v["summary"]
                ]));
            }
            // Each stream has its own descending cursor. Zero exhausts a stream.
            through = (receipt.map_or(0, |r| r - 1), failure.map_or(0, |f| f - 1));
        }
        counts.truncated |= rows.len() > MAX_VERIFICATIONS;
        rows.truncate(MAX_VERIFICATIONS);
        counts.verifications = insert(dest, "verifications", 11, &rows).await?;
    }
    Ok(counts)
}

fn scrub(s: &str, max: usize) -> String {
    scrub_secrets(s).chars().take(max).collect()
}

/// Bulk-insert JSON array rows with one statement per table.
async fn insert(
    dest: &mut SqliteConnection,
    table: &str,
    width: usize,
    rows: &[Value],
) -> Result<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let columns: Vec<String> = (0..width).map(|i| format!("value->>{i}")).collect();
    let sql = format!(
        "INSERT INTO {table} SELECT {} FROM json_each(?)",
        columns.join(",")
    );
    for chunk in rows.chunks(5_000) {
        sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
            .bind(serde_json::to_string(chunk)?)
            .execute(&mut *dest)
            .await?;
    }
    Ok(rows.len())
}

/// Permit only what a read-only query needs. Everything else, including
/// `ATTACH`, `PRAGMA`, transactions, writes and DDL, is denied while the
/// statement is prepared.
unsafe extern "C" fn authorize(
    _: *mut c_void,
    action: c_int,
    arg1: *const c_char,
    arg2: *const c_char,
    _: *const c_char,
    _: *const c_char,
) -> c_int {
    match action {
        ffi::SQLITE_SELECT | ffi::SQLITE_READ | ffi::SQLITE_RECURSIVE => ffi::SQLITE_OK,
        // SAFETY: for SQLITE_FUNCTION, arg2 is the NUL-terminated function name.
        ffi::SQLITE_FUNCTION => {
            let denied = !arg2.is_null() && {
                let name = unsafe { CStr::from_ptr(arg2) }.to_bytes();
                DENIED_FUNCTIONS
                    .iter()
                    .any(|d| d.eq_ignore_ascii_case(name))
            };
            if denied {
                ffi::SQLITE_DENY
            } else {
                ffi::SQLITE_OK
            }
        }
        // FTS5 reads `PRAGMA data_version` internally while answering MATCH.
        // It is read-only and takes no argument. Deny every other pragma.
        // SAFETY: SQLite passes NUL-terminated strings or null for both args.
        ffi::SQLITE_PRAGMA
            if arg2.is_null()
                && !arg1.is_null()
                && unsafe { CStr::from_ptr(arg1) }.to_bytes() == b"data_version" =>
        {
            ffi::SQLITE_OK
        }
        _ => ffi::SQLITE_DENY,
    }
}

/// Finalizes a prepared statement on every exit path.
struct Stmt(*mut ffi::sqlite3_stmt);

impl Drop for Stmt {
    fn drop(&mut self) {
        // SAFETY: the pointer came from sqlite3_prepare_v2 on a handle that is
        // still locked, and is finalized exactly once. Null is a no-op.
        unsafe { ffi::sqlite3_finalize(self.0) };
    }
}

/// Lock the snapshot connection down, then confirm the agent's SQL is exactly
/// one read-only statement. Returns a message for the agent on rejection.
async fn seal_and_check(conn: &mut SqliteConnection, sql: &str) -> Result<Option<String>> {
    let Ok(text) = CString::new(sql) else {
        return Ok(Some("SQL must not contain NUL bytes".into()));
    };
    let mut handle = conn.lock_handle().await?;
    let db = handle.as_raw_handle().as_ptr();
    // SAFETY: `db` is a live handle owned by `handle`, which guarantees the
    // sqlx worker makes no concurrent FFI calls. The authorizer is a plain
    // function with no user data, valid for the program's lifetime.
    unsafe {
        ffi::sqlite3_limit(db, ffi::SQLITE_LIMIT_ATTACHED, 0);
        ffi::sqlite3_limit(db, ffi::SQLITE_LIMIT_LENGTH, MAX_VALUE_BYTES);
        let rc = ffi::sqlite3_set_authorizer(db, Some(authorize), null_mut());
        ensure!(rc == ffi::SQLITE_OK, "failed to install SQL authorizer");
    }
    let message = |db: *mut ffi::sqlite3| -> String {
        // SAFETY: sqlite3_errmsg returns a NUL-terminated string owned by the
        // connection, valid until the next call on it. Copy it immediately.
        let msg = unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(db)) };
        msg.to_string_lossy().into_owned()
    };
    let mut first = null_mut();
    let mut tail: *const c_char = null();
    // SAFETY: `text` is NUL-terminated and outlives both prepares. `tail`
    // points into `text`. Statements are finalized by `Stmt`.
    let rc = unsafe { ffi::sqlite3_prepare_v2(db, text.as_ptr(), -1, &mut first, &mut tail) };
    let first = Stmt(first);
    if rc != ffi::SQLITE_OK {
        return Ok(Some(message(db)));
    }
    if first.0.is_null() {
        return Ok(Some("SQL is empty".into()));
    }
    // SAFETY: `first.0` is a valid, non-null prepared statement.
    if unsafe { ffi::sqlite3_stmt_readonly(first.0) } == 0 {
        return Ok(Some("only read-only SELECT statements are allowed".into()));
    }
    let mut rest = null_mut();
    let mut ignored: *const c_char = null();
    // SAFETY: as above. Preparing only whitespace and comments yields null.
    let rc = unsafe { ffi::sqlite3_prepare_v2(db, tail, -1, &mut rest, &mut ignored) };
    let rest = Stmt(rest);
    if rc != ffi::SQLITE_OK || !rest.0.is_null() {
        return Ok(Some("send exactly one statement per call".into()));
    }
    let mut budget = Budget::new();
    handle.set_progress_handler(1_000, move || budget.allows());
    Ok(None)
}

/// Deadline and temp-write budget checked from the progress handler, which
/// runs on the connection's dedicated worker thread.
struct Budget {
    start: Instant,
    calls: u32,
    written_at_start: Option<u64>,
}

impl Budget {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            calls: 0,
            written_at_start: None,
        }
    }

    fn allows(&mut self) -> bool {
        if self.start.elapsed() >= DEADLINE {
            return false;
        }
        self.calls = self.calls.wrapping_add(1);
        if self.calls % 16 != 1 {
            return true;
        }
        // Without procfs only the deadline applies.
        let Some(written) = thread_bytes_written() else {
            return true;
        };
        let base = *self.written_at_start.get_or_insert(written);
        written.saturating_sub(base) < MAX_TEMP_WRITE_BYTES
    }
}

/// Bytes the current thread has passed to `write` calls.
fn thread_bytes_written() -> Option<u64> {
    let io = std::fs::read_to_string("/proc/thread-self/io").ok()?;
    io.lines()
        .find_map(|line| line.strip_prefix("wchar:"))?
        .trim()
        .parse()
        .ok()
}

fn cell(value: SqliteValueRef<'_>) -> Result<Value> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    let kind = value.type_info().name().to_owned();
    Ok(match kind.as_str() {
        "INTEGER" | "BOOLEAN" => {
            json!(<i64 as Decode<Sqlite>>::decode(value).map_err(anyhow::Error::from_boxed)?)
        }
        "REAL" => json!(<f64 as Decode<Sqlite>>::decode(value).map_err(anyhow::Error::from_boxed)?),
        "BLOB" => {
            let bytes =
                <Vec<u8> as Decode<Sqlite>>::decode(value).map_err(anyhow::Error::from_boxed)?;
            json!(format!("<blob {} bytes>", bytes.len()))
        }
        _ => {
            let text =
                <String as Decode<Sqlite>>::decode(value).map_err(anyhow::Error::from_boxed)?;
            let mut text: String = text.chars().take(MAX_CELL_CHARS + 1).collect();
            if text.chars().count() > MAX_CELL_CHARS {
                text = text.chars().take(MAX_CELL_CHARS).collect::<String>() + "…";
            }
            json!(text)
        }
    })
}

/// Run one statement and collect bounded rows. SQLite errors, including an
/// interrupted deadline, are returned to the agent as a message.
async fn run(conn: &mut SqliteConnection, sql: &str) -> Result<std::result::Result<Value, String>> {
    // Agent SQL is expected here: the connection is a sealed, scoped snapshot.
    let mut stream = sqlx::query(sqlx::AssertSqlSafe(sql.to_owned())).fetch(&mut *conn);
    let mut columns: Vec<String> = Vec::new();
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    let mut truncated = false;
    while let Some(next) = stream.next().await {
        let row = match next {
            Ok(row) => row,
            Err(sqlx::Error::Database(err)) => {
                let msg = err.message().to_owned();
                return Ok(Err(if msg.contains("interrupted") {
                    format!(
                        "query exceeded the {}s time or {} MiB temp storage limit",
                        DEADLINE.as_secs(),
                        MAX_TEMP_WRITE_BYTES >> 20
                    )
                } else {
                    msg
                }));
            }
            Err(err) => return Err(err.into()),
        };
        if columns.is_empty() {
            columns = row
                .columns()
                .iter()
                .map(|c| sqlx::Column::name(c).to_owned())
                .collect();
        }
        if rows.len() == MAX_ROWS || bytes > MAX_OUTPUT_BYTES {
            truncated = true;
            break;
        }
        let mut values = Vec::with_capacity(columns.len());
        for i in 0..columns.len() {
            values.push(cell(row.try_get_raw(i)?)?);
        }
        let value = Value::Array(values);
        bytes += value.to_string().len();
        rows.push(value);
    }
    let mut out = Map::new();
    out.insert("columns".into(), json!(columns));
    out.insert("row_count".into(), json!(rows.len()));
    out.insert("truncated".into(), json!(truncated));
    out.insert("rows".into(), Value::Array(rows));
    Ok(Ok(Value::Object(out)))
}

/// Entry point used by [`crate::OrderUpReadDb::history`]. The live read
/// transaction ends once the snapshot is built, before any agent SQL runs.
pub(super) async fn query(
    readers: &sqlx::SqlitePool,
    target: &str,
    repo: &str,
    profile: &str,
    sql: &str,
) -> Result<Value> {
    let sql = sql.trim();
    if sql.is_empty() || sql.len() > MAX_SQL_BYTES {
        return Ok(
            json!({"error": format!("SQL must be 1 to {MAX_SQL_BYTES} bytes"), "schema": SCHEMA}),
        );
    }
    let Ok(permit) = tokio::time::timeout(PERMIT_WAIT, PERMITS.acquire()).await else {
        return Ok(json!({"error": "history_sql is busy, retry shortly", "schema": SCHEMA}));
    };
    let _permit = permit?;
    let mut snapshot = SqliteConnection::connect("sqlite::memory:")
        .await
        .context("open history snapshot")?;
    sqlx::raw_sql(DDL).execute(&mut snapshot).await?;
    let mut tx = readers.begin().await?;
    let counts = load(&mut tx, &mut snapshot, target, repo, profile).await?;
    tx.rollback().await?;
    sqlx::raw_sql(
        "INSERT INTO events_fts(events_fts) VALUES('rebuild');
         INSERT INTO lessons_fts(lessons_fts) VALUES('rebuild');
         INSERT INTO verifications_fts(verifications_fts) VALUES('rebuild');",
    )
    .execute(&mut snapshot)
    .await?;
    let snapshot_info = json!({
        "runs": counts.runs, "events": counts.events, "lessons": counts.lessons,
        "verifications": counts.verifications, "truncated": counts.truncated,
    });
    if let Some(rejected) = seal_and_check(&mut snapshot, sql).await? {
        return Ok(json!({"error": rejected, "schema": SCHEMA, "snapshot": snapshot_info}));
    }
    let outcome = run(&mut snapshot, sql).await?;
    drop(snapshot);
    Ok(match outcome {
        Ok(mut result) => {
            result["snapshot"] = snapshot_info;
            result
        }
        Err(message) => json!({"error": message, "schema": SCHEMA, "snapshot": snapshot_info}),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn sealed(sql: &str) -> (SqliteConnection, Option<String>) {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        sqlx::raw_sql(DDL).execute(&mut conn).await.unwrap();
        sqlx::query(
            "INSERT INTO events(run_id,attempt,seq,summary) VALUES('r',1,1,'clippy failed')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query("INSERT INTO events_fts(events_fts) VALUES('rebuild')")
            .execute(&mut conn)
            .await
            .unwrap();
        let rejected = seal_and_check(&mut conn, sql).await.unwrap();
        (conn, rejected)
    }

    #[tokio::test]
    async fn rejects_everything_but_one_select() {
        for sql in [
            "ATTACH DATABASE '/tmp/other.sqlite3' AS other",
            "PRAGMA query_only=OFF",
            "VACUUM INTO '/tmp/copy.sqlite3'",
            "DELETE FROM events",
            "INSERT INTO events(run_id) VALUES('x')",
            "CREATE TABLE t(x)",
            "BEGIN",
            "SELECT 1; DELETE FROM events",
            "SELECT 1; SELECT 2",
            "SELECT * FROM missing_table",
            "PRAGMA data_version=1",
            "PRAGMA table_info(events)",
            "SELECT length(randomblob(10))",
            "SELECT zeroblob(10)",
            "SELECT FTS3_TOKENIZER('simple')",
            "SELECT load_extension('x')",
            "",
            "-- only a comment",
        ] {
            let (_, rejected) = sealed(sql).await;
            assert!(rejected.is_some(), "accepted {sql:?}");
        }
    }

    #[tokio::test]
    async fn runs_selects_fts_and_recursive_ctes() {
        for sql in [
            "SELECT run_id, summary FROM events WHERE rowid IN (SELECT rowid FROM events_fts WHERE events_fts MATCH 'clippy')",
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<5) SELECT count(*) FROM n",
            "SELECT name FROM sqlite_schema -- trailing comment",
            "SELECT json_group_array(run_id) FROM events;",
            "SELECT e.run_id, bm25(events_fts) FROM events_fts JOIN events e ON e.rowid=events_fts.rowid WHERE events_fts MATCH 'clippy'",
        ] {
            let (mut conn, rejected) = sealed(sql).await;
            assert_eq!(rejected, None, "{sql}");
            let rows = run(&mut conn, sql)
                .await
                .unwrap()
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(rows["row_count"].as_u64().unwrap() >= 1, "{sql}: {rows}");
        }
    }

    #[tokio::test]
    async fn caps_rows_and_interrupts_runaway_queries() {
        let sql = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n) SELECT i FROM n";
        let (mut conn, rejected) = sealed(sql).await;
        assert_eq!(rejected, None);
        let rows = run(&mut conn, sql).await.unwrap().unwrap();
        assert_eq!(rows["row_count"], MAX_ROWS);
        assert_eq!(rows["truncated"], true);

        let sql =
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n) SELECT max(i) FROM n";
        let (mut conn, rejected) = sealed(sql).await;
        assert_eq!(rejected, None);
        let started = Instant::now();
        let err = run(&mut conn, sql).await.unwrap().unwrap_err();
        assert!(err.contains("limit"), "{err}");
        assert!(started.elapsed() < DEADLINE + Duration::from_secs(2));

        // Sorts and materializations that spill to temp files stop at the
        // write budget long before the deadline.
        for sql in [
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n) SELECT length(b) FROM (SELECT printf('%.*c', 8000, 'a') || i b FROM n ORDER BY random())",
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n) SELECT count(DISTINCT printf('%.*c', 8000, 'a') || i) FROM n",
        ] {
            let (mut conn, rejected) = sealed(sql).await;
            assert_eq!(rejected, None, "{sql}");
            let started = Instant::now();
            let err = run(&mut conn, sql).await.unwrap().unwrap_err();
            assert!(err.contains("temp storage limit"), "{err}");
            if std::path::Path::new("/proc/thread-self/io").exists() {
                assert!(started.elapsed() < DEADLINE, "{sql}");
            }
        }

        // Prepared fine, but too large or pragma-backed at step time.
        for sql in [
            "SELECT length(printf('%.*c', 100000, 'x'))",
            "SELECT name FROM pragma_table_info('events')",
            "SELECT name FROM pragma_database_list",
        ] {
            let (mut conn, rejected) = sealed(sql).await;
            if rejected.is_none() {
                assert!(run(&mut conn, sql).await.unwrap().is_err(), "{sql}");
            }
        }
    }
}
