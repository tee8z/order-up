//! Event-time counts for the whole local kitchen. A task and its requests can
//! fall in different weeks, including when the task has never finished.
use super::db_err;
use order_up_core::{autonomy::InterruptionWeek, Result};
use sqlx::SqliteConnection;
use time::OffsetDateTime;

#[derive(sqlx::FromRow)]
struct Counts {
    start: String,
    end_exclusive: String,
    completed: i64,
    interruptions: i64,
}

pub(super) async fn weeks(
    conn: &mut SqliteConnection,
    days: i64,
    now: OffsetDateTime,
) -> Result<Option<Vec<InterruptionWeek>>> {
    let rows = sqlx::query_as::<_, Counts>(include_str!("interruptions.sql"))
        .bind((now - time::Duration::days(days)).unix_timestamp())
        .bind(now.unix_timestamp() + 1)
        .fetch_all(conn)
        .await
        .map_err(db_err)?;
    if rows.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        rows.into_iter()
            .map(|row| InterruptionWeek {
                start: row.start,
                end_exclusive: row.end_exclusive,
                completed: row.completed as u64,
                interruptions: row.interruptions as u64,
                completed_per_interruption: (row.interruptions > 0)
                    .then(|| row.completed as f64 / row.interruptions as f64),
            })
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::autonomy::verified_autonomy_from_db;
    use sqlx::Connection;
    use time::macros::datetime;

    async fn database() -> SqliteConnection {
        let mut db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        crate::MIGRATOR.run(&mut db).await.unwrap();
        sqlx::query("UPDATE interruption_coverage SET started=unixepoch('2026-12-07')")
            .execute(&mut db)
            .await
            .unwrap();
        db
    }

    #[tokio::test]
    async fn first_verified_tasks_and_first_asks_keep_their_own_week_on_replay() {
        let mut db = database().await;
        let now = datetime!(2026-12-23 18:00 UTC);
        sqlx::raw_sql(r#"
            WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<16)
            INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,attempt,
                             created,updated,stage_id,feedback_parent)
            SELECT 'r'||n,n,'A-'||n,'','','','coding',2,'2026-12-06','2026-12-06',
                   CASE WHEN n=13 THEN 'child' ELSE '' END,
                   CASE WHEN n=14 THEN 'r1' END FROM ids;
            INSERT INTO rounds(run_id,attempt,round,kind,outcome)
                SELECT id,2,1,'full','pass' FROM runs WHERE issue_id<>15;
            INSERT INTO rounds(run_id,attempt,round,kind,outcome) VALUES ('r15',1,1,'full','pass');
            UPDATE runs SET stage='merged',updated='2026-12-10' WHERE issue_id<=15;
            UPDATE runs SET stage='done',updated='2026-12-14' WHERE issue_id=1;
            UPDATE runs SET stage='done',updated='2026-12-14' WHERE issue_id=16;
            INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,agent_id)
            VALUES ('open',17,'A-17','','','','needs_you','2026-12-08','2026-12-08','agent');
            INSERT INTO settings VALUES ('paseo_decision_chats',
              '[{"issueId":17,"waitId":1,"requestHash":"one","agentId":"agent","delivered":true}]');
            UPDATE delivered_decisions SET surfaced=unixepoch('2026-12-09');
            UPDATE runs SET stage='coding', agent_id='other',updated='2026-12-09' WHERE id='open';
            INSERT INTO run_questions(question_id,run_id,attempt,prompt,created,updated)
                VALUES ('q','open',1,'Choose a target','2026-12-10','2026-12-10');
            UPDATE runs SET stage='needs_you',updated='2026-12-10' WHERE id='open';
            INSERT INTO run_thread_events(run_id,seq,event_id,attempt,kind,stage,summary,payload_json,created)
              VALUES ('open',1,'share1',1,'share','coding','','{"item_id":"img"}','2026-12-10'),
                     ('open',2,'share2',1,'share','coding','','{"item_id":"img","question":"Review?"}','2026-12-11');
        "#).execute(&mut db).await.unwrap();
        let baseline = weeks(&mut db, 30, now).await.unwrap().unwrap();
        assert_eq!(baseline.len(), 3);
        let counts: Vec<_> = baseline
            .iter()
            .map(|w| (w.completed, w.interruptions, w.completed_per_interruption))
            .collect();
        assert_eq!(counts, [(0, 0, None), (1, 0, None), (12, 3, Some(4.0))]);
        assert_eq!(baseline[2].start, "2026-12-07T00:00:00Z");
        assert_eq!(baseline[2].end_exclusive, baseline[1].start);

        sqlx::raw_sql(r#"
            UPDATE run_questions SET status='answered', answered_at='2026-12-15' WHERE question_id='q';
            INSERT OR REPLACE INTO settings SELECT * FROM settings WHERE key='paseo_decision_chats';
            DELETE FROM settings WHERE key='paseo_decision_chats';
            INSERT INTO delivery_events(run_id,attempt,stage,stamp)
               SELECT run_id,attempt,stage,'2026-12-15' FROM delivery_events WHERE stage='merged';
            INSERT INTO run_thread_events(run_id,seq,event_id,attempt,kind,stage,summary,payload_json,created)
              VALUES ('open',3,'share3',1,'share','coding','','{"item_id":"img","question":"Review?"}','2026-12-15');
        "#).execute(&mut db).await.unwrap();
        let report = verified_autonomy_from_db(&mut db, &Default::default(), 30, None, now)
            .await
            .unwrap();
        assert_eq!(report.interruption_weeks.unwrap(), baseline);
        let recent = weeks(&mut db, 10, now).await.unwrap().unwrap();
        assert_eq!(recent.iter().map(|w| w.completed).sum::<u64>(), 1);
        assert_eq!(recent.iter().map(|w| w.interruptions).sum::<u64>(), 0);
    }

    #[tokio::test]
    async fn a_separate_decision_chat_and_retries_share_the_first_call_but_a_new_prompt_counts() {
        use crate::controller_store::{ControllerStore, RecordRunEventRequest};
        let mut db = database().await;
        let store = ControllerStore::default();
        let now = datetime!(2026-12-23 18:00 UTC);
        sqlx::query(
            "INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,agent_id)
             VALUES ('r',7,'A-7','','','','coding','2026-12-07','2026-12-07','worker')"
        ).execute(&mut db).await.unwrap();
        let ask = |prompt: &str, stamp: &str| RecordRunEventRequest {
            run_id: "r".into(),
            stage: "needs_you".into(),
            summary: prompt.into(),
            stamp: Some(stamp.into()),
            notice: None,
            emit_outbox: false,
        };
        store
            .record_run_event(&mut db, &ask("Ship?", "2026-12-08"), now)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO delivered_decisions VALUES (7,1,?,'discussion',unixepoch('2026-12-15'))",
        )
        .bind(order_up_core::workstreams::decision_text_hash("Ship?"))
        .execute(&mut db)
        .await
        .unwrap();
        sqlx::query("UPDATE runs SET stage='coding',attempt=2,updated='2026-12-15' WHERE id='r'")
            .execute(&mut db)
            .await
            .unwrap();
        store
            .record_run_event(&mut db, &ask(" Ship? ", "2026-12-16"), now)
            .await
            .unwrap();
        store
            .record_run_event(&mut db, &ask("Which target?", "2026-12-22"), now)
            .await
            .unwrap();

        let trend = weeks(&mut db, 30, now).await.unwrap().unwrap();
        assert_eq!(
            trend.iter().map(|w| w.interruptions).collect::<Vec<_>>(),
            [1, 0, 1]
        );
    }

    #[tokio::test]
    async fn upgrade_and_reconnect_do_not_reannounce_existing_decisions() {
        let mut db = database().await;
        crate::MIGRATOR.undo(&mut db, 33).await.unwrap();
        let links = r#"[{"issueId":1,"waitId":2,"requestHash":"old","agentId":"a","delivered":true},
                        {"issueId":1,"waitId":3,"requestHash":"new","agentId":"b","delivered":false}]"#;
        sqlx::query("INSERT INTO settings VALUES ('paseo_decision_chats',?)")
            .bind(links)
            .execute(&mut db)
            .await
            .unwrap();
        crate::MIGRATOR.run(&mut db).await.unwrap();
        for value in [
            links.to_owned(),
            links.replace("false", "true"),
            links.replace("false", "true"),
        ] {
            sqlx::query("INSERT OR REPLACE INTO settings VALUES ('paseo_decision_chats',?)")
                .bind(value)
                .execute(&mut db)
                .await
                .unwrap();
        }
        let observed: Vec<i64> = sqlx::query_scalar(
            "SELECT wait_id FROM delivered_decisions WHERE surfaced IS NOT NULL",
        )
        .fetch_all(&mut db)
        .await
        .unwrap();
        assert_eq!(observed, [3]);
    }

    #[tokio::test]
    async fn pending_approvals_count_without_terminal_runs_and_legacy_reports_omit_history() {
        let mut db = database().await;
        let now = datetime!(2026-12-23 18:00 UTC);
        sqlx::raw_sql("
            INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,head)
                VALUES ('open',1,'A-1','','','','ready','2026-12-22','2026-12-22','first');
            INSERT INTO delivery_events(run_id,attempt,stage,stamp,head) VALUES
                ('open',2,'ready','2026-12-23','first'), ('open',3,'ready','2026-12-23','second');
        ").execute(&mut db).await.unwrap();
        let report = verified_autonomy_from_db(&mut db, &Default::default(), 7, None, now)
            .await
            .unwrap();
        let latest = &report.interruption_weeks.unwrap()[0];
        assert_eq!(latest.interruptions, 2);
        assert_eq!(latest.completed_per_interruption, Some(0.0));
        crate::MIGRATOR.undo(&mut db, 33).await.unwrap();
        let legacy = verified_autonomy_from_db(&mut db, &Default::default(), 7, None, now)
            .await
            .unwrap();
        assert!(legacy.interruption_weeks.is_none());
    }
}
