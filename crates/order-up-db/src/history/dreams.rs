//! Rebuildable local search accelerator. Only citations cross from this file
//! into the live read path, never snippets, permissions, or verification state.
use std::path::{Path, PathBuf};

use anyhow::{ensure, Result};
use order_up_core::land_queue::scrub_secrets;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{sqlite::SqliteConnectOptions, ConnectOptions, Connection, SqliteConnection};
use tempfile::NamedTempFile;

use super::{verification, Citation};
use crate::OrderUpWriteDb;

// One file per database and target. Profile changes replace the previous
// generation. The scope inside the file must also match on every lookup.
async fn path(conn: &mut SqliteConnection, target: &str) -> Result<PathBuf> {
    let file: String =
        sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name='main'")
            .fetch_one(conn)
            .await?;
    ensure!(!file.is_empty(), "history requires a file database");
    let digest = Sha256::digest(format!("{file}\0{target}"));
    Ok(Path::new(&file).with_file_name(format!("dreams-{digest:x}.sqlite3")))
}

#[derive(Serialize)]
struct Document {
    citation: Citation,
    summary: String,
    kind: String,
    status: String,
}

async fn append(conn: &mut SqliteConnection, docs: &[Document]) -> Result<()> {
    sqlx::query(
        "INSERT INTO evidence(citation,summary,kind,status)
        SELECT value->'citation', value->>'summary', value->>'kind', value->>'status'
        FROM json_each(?)",
    )
    .bind(serde_json::to_string(docs)?)
    .execute(conn)
    .await?;
    Ok(())
}

impl OrderUpWriteDb {
    /// Build a new snapshot in private temporary storage and publish it in one
    /// rename. A cancelled or failed sweep leaves the prior generation intact.
    pub async fn rebuild_dream_history(
        &self,
        target: &str,
        repo: &str,
        profile: &str,
    ) -> Result<u64> {
        ensure!(
            !target.trim().is_empty() && !repo.trim().is_empty() && !profile.trim().is_empty(),
            "missing history scope"
        );
        let mut source = self.readers().begin().await?;
        let dest = path(&mut source, target).await?;
        let temp = NamedTempFile::new_in(dest.parent().expect("database directory"))?;
        let mut db = SqliteConnectOptions::new()
            .filename(temp.path())
            .connect()
            .await?;
        let mut tx = db.begin().await?;
        sqlx::query("CREATE TABLE scope(target TEXT,repo TEXT,profile TEXT)")
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO scope VALUES(?,?,?)")
            .bind(target)
            .bind(repo)
            .bind(profile)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "CREATE VIRTUAL TABLE evidence USING fts5(citation UNINDEXED,summary,kind,status)",
        )
        .execute(&mut *tx)
        .await?;
        let mut total = index_events(&mut source, &mut tx, target, profile).await?;
        total += index_lessons(&mut source, &mut tx, target, profile).await?;
        total += index_verifications(&mut source, &mut tx, target, repo, profile).await?;
        source.rollback().await?;
        tx.commit().await?;
        db.close().await?;
        temp.persist(dest)?;
        Ok(total)
    }
}

async fn index_events(
    source: &mut SqliteConnection,
    dest: &mut SqliteConnection,
    target: &str,
    profile: &str,
) -> Result<u64> {
    let mut total = 0;
    // Page by rowid inside one snapshot. No transcript, tool payload or
    // unrestricted reviewer text is selected from attempt_events.
    let mut cursor = 0;
    loop {
        let rows: Vec<(i64, String, i64, i64, String, String, String)> = sqlx::query_as(
            "SELECT e.rowid,e.run_id,e.attempt,e.seq,e.summary,e.kind,coalesce(e.status,'')
                 FROM attempt_events e CROSS JOIN runs r ON r.id=e.run_id
                 WHERE e.rowid>? AND e.source IN ('controller','verifier')
                 AND r.target_id=? AND r.profile_hash=? ORDER BY e.rowid LIMIT 256",
        )
        .bind(cursor)
        .bind(target)
        .bind(profile)
        .fetch_all(&mut *source)
        .await?;
        let Some(last) = rows.last() else { break };
        cursor = last.0;
        let docs: Vec<_> = rows
            .into_iter()
            .filter(|(_, id, _, _, _, _, _)| id.len() <= 128 && scrub_secrets(id) == *id)
            .map(|(_, run_id, attempt, seq, text, kind, status)| Document {
                citation: Citation::Event {
                    run_id,
                    attempt,
                    seq,
                },
                summary: scrub_secrets(&text),
                kind,
                status: scrub_secrets(&status),
            })
            .collect();
        append(dest, &docs).await?;
        total += docs.len() as u64;
    }
    Ok(total)
}

async fn index_lessons(
    source: &mut SqliteConnection,
    dest: &mut SqliteConnection,
    target: &str,
    profile: &str,
) -> Result<u64> {
    let mut total = 0;
    let mut cursor = 0;
    loop {
        let rows: Vec<(i64, String, String, String)> = sqlx::query_as(
            "SELECT l.rowid,l.id,l.summary,l.source_kind FROM work_lessons l
                 CROSS JOIN runs r ON r.id=l.run_id AND r.target_id=l.target_id
                 WHERE l.rowid>? AND l.target_id=? AND r.profile_hash=?
                 ORDER BY l.rowid LIMIT 256",
        )
        .bind(cursor)
        .bind(target)
        .bind(profile)
        .fetch_all(&mut *source)
        .await?;
        let Some(last) = rows.last() else { break };
        cursor = last.0;
        let docs: Vec<_> = rows
            .into_iter()
            .filter(|(_, id, _, _)| id.len() <= 512 && scrub_secrets(id) == *id)
            .map(|(_, lesson_id, text, kind)| Document {
                citation: Citation::Lesson { lesson_id },
                summary: scrub_secrets(&text).chars().take(2048).collect(),
                kind,
                status: "lesson".into(),
            })
            .collect();
        append(dest, &docs).await?;
        total += docs.len() as u64;
    }
    Ok(total)
}

async fn index_verifications(
    source: &mut SqliteConnection,
    dest: &mut SqliteConnection,
    target: &str,
    repo: &str,
    profile: &str,
) -> Result<u64> {
    let mut total = 0;
    let mut through = (i64::MAX, i64::MAX);
    loop {
        let rows = verification::page(source, target, repo, profile, None, through).await?;
        if rows.is_empty() {
            break;
        }
        let mut receipt = None;
        let mut failure = None;
        let mut docs = Vec::with_capacity(rows.len());
        for row in rows {
            let kind = match row.citation {
                Citation::Receipt { receipt_id } => {
                    receipt = Some(receipt.unwrap_or(i64::MAX).min(receipt_id));
                    "verification receipt"
                }
                Citation::Failure { queue_id } => {
                    failure = Some(failure.unwrap_or(i64::MAX).min(queue_id));
                    "verification failure"
                }
                _ => unreachable!("verification citation"),
            };
            docs.push(Document {
                citation: row.citation,
                summary: row.summary,
                kind: kind.into(),
                status: row.outcome.into(),
            });
        }
        through = (receipt.unwrap_or(1) - 1, failure.unwrap_or(1) - 1);
        append(dest, &docs).await?;
        total += docs.len() as u64;
    }
    Ok(total)
}

pub(super) async fn candidates(
    conn: &mut SqliteConnection,
    target: &str,
    repo: &str,
    profile: &str,
    terms: &str,
) -> Result<Vec<Citation>> {
    let file = path(conn, target).await?;
    if !file.try_exists()? {
        return Ok(Vec::new());
    }
    let mut db = SqliteConnectOptions::new()
        .filename(file)
        .read_only(true)
        .pragma("trusted_schema", "OFF")
        .connect()
        .await?;
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT citation FROM evidence WHERE evidence MATCH ?
         AND EXISTS(SELECT 1 FROM scope WHERE target=? AND repo=? AND profile=?)
         ORDER BY rank,rowid DESC LIMIT 32",
    )
    .bind(terms)
    .bind(target)
    .bind(repo)
    .bind(profile)
    .fetch_all(&mut db)
    .await?;
    Ok(rows
        .iter()
        .filter_map(|row| serde_json::from_str(row).ok())
        .collect())
}
