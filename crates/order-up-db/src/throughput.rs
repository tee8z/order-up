//! Bounded stage evidence for the periodic watcher. Never read question or review text.
use crate::OrderUpReadDb;

#[derive(sqlx::FromRow)]
pub struct AuditTransition {
    pub attempt: i64,
    pub stage: String,
    pub stamp: Option<String>,
    pub revision: bool,
}

impl OrderUpReadDb {
    /// Drop incomplete histories and runs with owner interaction. The trigger
    /// records only the first occurrence of each stage per attempt, so a
    /// resumed stage cannot reliably delimit a pause.
    pub async fn audit_transitions(
        &self,
        run: &str,
        updated: &str,
    ) -> Result<Vec<AuditTransition>, sqlx::Error> {
        let rows = sqlx::query_as(
            "SELECT t.attempt, t.stage, t.stamp,
                    EXISTS(SELECT 1 FROM rounds r WHERE r.run_id=t.run_id
                           AND r.attempt=t.attempt-1 AND r.kind='review_revision'
                           AND r.outcome='queued') AS revision
             FROM run_transitions t
             WHERE t.rowid IN (SELECT rowid FROM run_transitions WHERE run_id=? LIMIT 97) AND EXISTS (
                SELECT 1 FROM runs WHERE id=? AND updated=? AND cancel=0 AND stage IN ('merged','done'))
             AND NOT EXISTS (SELECT 1 FROM run_questions WHERE run_id=?)
             ORDER BY t.rowid"
        ).bind(run).bind(run).bind(updated).bind(run).fetch_all(self.readers()).await?;
        Ok(if rows.len() > 96 { Vec::new() } else { rows })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

    #[tokio::test]
    async fn only_successful_current_histories_without_owner_questions_are_visible() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.sqlite3");
        let pool = SqlitePoolOptions::new()
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        crate::migrations::MIGRATOR.run(&pool).await.unwrap();
        sqlx::raw_sql("
            INSERT INTO runs (id,issue_id,identifier,title,instructions,fingerprint,stage,attempt,
                created,updated,summary,cancel,target_id,profile_hash,stage_id,stage_hash)
            VALUES ('r',1,'TEST-1','title','','fp','merged',2,'t','t','',0,'target','ph','','');
            INSERT INTO rounds(run_id,attempt,round,kind,outcome) VALUES ('r',1,1,'review_revision','queued');
            INSERT INTO run_transitions VALUES ('r',1,'reviewing','a'), ('r',2,'coding','b');
        ").execute(&pool).await.unwrap();
        let db = OrderUpReadDb::open(&path).await.unwrap();
        let rows = db.audit_transitions("r", "t").await.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(!rows[0].revision);
        assert!(rows[1].revision);
        assert!(db.audit_transitions("r", "old").await.unwrap().is_empty());
        sqlx::query(
            "INSERT INTO run_questions(question_id,run_id,attempt,prompt,created,updated)
                     VALUES ('q','r',2,'private','t','t')",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(db.audit_transitions("r", "t").await.unwrap().is_empty());
    }
}
