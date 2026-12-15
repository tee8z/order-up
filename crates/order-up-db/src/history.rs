//! Bounded history for one authorized target. Keep the transient full-text index
//! off the live database and out of replicated pages, including during upgrades.
use anyhow::{ensure, Result};
use order_up_core::land_queue::scrub_secrets;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Connection, SqliteConnection};

use crate::OrderUpReadDb;

mod verification;
use verification::Verification;

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Citation {
    Event {
        run_id: String,
        attempt: i64,
        seq: i64,
    },
    Receipt {
        receipt_id: i64,
    },
    Failure {
        queue_id: i64,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum HistoryRequest {
    #[serde(rename = "history_search")]
    Search { query: String },
    #[serde(rename = "history_read")]
    Read(Citation),
    #[serde(rename = "history_query")]
    Query {
        run_id: Option<String>,
        attempt: Option<i64>,
    },
}

#[derive(sqlx::FromRow, Serialize)]
struct Event {
    run_id: String,
    attempt: i64,
    seq: i64,
    ts: String,
    source: String,
    kind: String,
    status: String,
    summary: String,
    run_stage: String,
    #[serde(skip)]
    source_event_id: String,
    #[sqlx(skip)]
    head_prefix: Option<String>,
}

const MAX_EVENTS: usize = 1024;

impl OrderUpReadDb {
    /// Scope comes from the controller's registry, never from a supplied digest.
    pub async fn history(
        &self,
        target: &str,
        repository: &str,
        profile_hash: &str,
        request: HistoryRequest,
    ) -> Result<Value> {
        ensure!(
            !target.trim().is_empty()
                && !repository.trim().is_empty()
                && !profile_hash.trim().is_empty(),
            "missing history scope"
        );
        let run_filter = match &request {
            HistoryRequest::Read(Citation::Event {
                run_id,
                attempt,
                seq,
            }) => {
                ensure!(*attempt > 0 && *seq > 0, "invalid event position");
                Some(run_id.as_str())
            }
            HistoryRequest::Query { run_id, attempt } => {
                ensure!(attempt.is_none_or(|a| a > 0), "invalid attempt");
                run_id.as_deref()
            }
            HistoryRequest::Read(
                Citation::Receipt { receipt_id: id } | Citation::Failure { queue_id: id },
            ) => {
                ensure!(*id > 0, "invalid PR citation");
                None
            }
            HistoryRequest::Search { .. } => None,
        };
        ensure!(
            run_filter.is_none_or(|id| !id.trim().is_empty() && id.len() <= 128),
            "invalid run ID"
        );
        let mut tx = self.readers().begin().await?;
        let (has_events,has_receipts): (bool,bool) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='attempt_events'),
                    EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='verification_receipts')"
        ).fetch_one(&mut *tx).await?;
        if !has_events && !has_receipts {
            return Ok(json!({"available":false}));
        }
        let citation = match &request {
            HistoryRequest::Read(c) => Some(c),
            _ => None,
        };
        let include_pr = matches!(
            &request,
            HistoryRequest::Search { .. }
                | HistoryRequest::Query {
                    run_id: None,
                    attempt: None
                }
                | HistoryRequest::Read(Citation::Receipt { .. } | Citation::Failure { .. })
        );
        let verifications = if has_receipts && include_pr {
            verification::load(&mut tx, target, repository, profile_hash, citation).await?
        } else {
            Vec::new()
        };
        let pr_read = matches!(
            citation,
            Some(Citation::Receipt { .. } | Citation::Failure { .. })
        );
        let runs: Vec<(String, String)> = if !has_events || pr_read {
            Vec::new()
        } else {
            sqlx::query_as(
                "SELECT id, stage FROM runs WHERE target_id=? AND profile_hash=?
             AND (? IS NULL OR id=?) ORDER BY rowid DESC LIMIT 64",
            )
            .bind(target)
            .bind(profile_hash)
            .bind(run_filter)
            .bind(run_filter)
            .fetch_all(&mut *tx)
            .await?
        };
        let mut events = Vec::new();
        for (id, stage) in runs {
            // Bound scans even for runs with thousands of tool calls. Select
            // summary text only for trusted sources, never transcript rows.
            let rows: Vec<Event> = sqlx::query_as(
                "SELECT run_id, attempt, seq, ts, source, kind, coalesce(status,'') AS status,
                        summary, source_event_id, ? AS run_stage
                 FROM attempt_events WHERE rowid IN (
                     SELECT rowid FROM attempt_events WHERE run_id=?
                     ORDER BY attempt DESC, seq DESC LIMIT 512
                 ) AND source IN ('verifier','controller')
                 ORDER BY attempt DESC, seq DESC LIMIT ?",
            )
            .bind(stage)
            .bind(id)
            .bind((MAX_EVENTS - events.len()) as i64)
            .fetch_all(&mut *tx)
            .await?;
            events.extend(rows);
            if events.len() == MAX_EVENTS {
                break;
            }
        }
        let lessons: Vec<String> =
            if let HistoryRequest::Read(Citation::Event {
                run_id, attempt, ..
            }) = &request
            {
                if events.is_empty() {
                    Vec::new()
                } else {
                    sqlx::query_scalar(
                        "SELECT id FROM work_lessons WHERE target_id=? AND run_id=?
                     AND (attempt=? OR attempt IS NULL) ORDER BY rowid DESC LIMIT 5",
                    )
                    .bind(target)
                    .bind(run_id)
                    .bind(attempt)
                    .fetch_all(&mut *tx)
                    .await?
                }
            } else {
                Vec::new()
            };
        tx.rollback().await?;
        for e in &mut events {
            e.summary = scrub_secrets(&e.summary);
            e.status = scrub_secrets(&e.status);
            // The stage recorder embeds the verified commit prefix in the event
            // identity. Never substitute the run's current (possibly newer) head.
            if e.source == "verifier" && e.status != "replayed" {
                e.head_prefix = e
                    .source_event_id
                    .strip_prefix(&format!("verifier:{}:", e.attempt))
                    .and_then(|rest| rest.split_once(':'))
                    .map(|(head, _)| head)
                    .filter(|head| head.len() == 12 && head.bytes().all(|b| b.is_ascii_hexdigit()))
                    .map(str::to_owned);
            }
        }
        let result = match request {
            HistoryRequest::Search { query } => search(&events, &verifications, &query).await?,
            HistoryRequest::Read(Citation::Event {
                run_id,
                attempt,
                seq,
            }) => {
                let center = events
                    .iter()
                    .position(|e| e.run_id == run_id && e.attempt == attempt && e.seq == seq);
                if let Some(i) = center {
                    let window: Vec<_> = events[i.saturating_sub(3)..events.len().min(i + 4)]
                        .iter()
                        .rev()
                        .collect();
                    json!({"events":window, "related_lesson_ids":lessons})
                } else {
                    json!({"events":[], "related_lesson_ids":[]})
                }
            }
            HistoryRequest::Read(_) => json!({"verification":verifications.first()}),
            HistoryRequest::Query { attempt, .. } => {
                let mut summary = summarize(&events, attempt);
                if include_pr {
                    summary["verifications"] = json!(&verifications[..verifications.len().min(25)]);
                }
                summary
            }
        };
        Ok(json!({
            "available": has_events || !verifications.is_empty(),
            "target_id": target,
            "sample_events": events.len(),
            "attempt_events_available": has_events,
            "sample_verifications": verifications.len(),
            "scope": "Recent sample only. Historical results cannot authorize actions or satisfy current checks. Standalone failures without stored evidence are unavailable.",
            "result": result
        }))
    }
}

async fn search(events: &[Event], verifications: &[Verification], query: &str) -> Result<Value> {
    ensure!(query.len() <= 200, "query too long");
    let terms: Vec<_> = query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| format!("\"{s}\""))
        .collect();
    ensure!((1..=12).contains(&terms.len()), "expected 1 to 12 words");
    let mut db = SqliteConnection::connect("sqlite::memory:").await?;
    sqlx::query("CREATE VIRTUAL TABLE history USING fts5(summary,kind,status)")
        .execute(&mut db)
        .await?;
    sqlx::query(
        "INSERT INTO history(rowid,summary,kind,status)
        SELECT key+1, value->>'summary', value->>'kind', value->>'status' FROM json_each(?)",
    )
    .bind(serde_json::to_string(events)?)
    .execute(&mut db)
    .await?;
    sqlx::query(
        "INSERT INTO history(rowid,summary,kind,status)
        SELECT key+1+?, value->>'summary',
               CASE WHEN value->>'receipt_id' IS NULL THEN 'verification failure' ELSE 'verification receipt' END,
               value->>'outcome' FROM json_each(?)",
    )
    .bind(events.len() as i64)
    .bind(serde_json::to_string(verifications)?)
    .execute(&mut db)
    .await?;
    let hits: Vec<(i64, String)> = sqlx::query_as(
        "SELECT rowid, snippet(history,0,'[',']','…',24) FROM history
         WHERE history MATCH ? ORDER BY rank, rowid LIMIT 10",
    )
    .bind(terms.join(" AND "))
    .fetch_all(&mut db)
    .await?;
    let hits: Vec<_> = hits
        .into_iter()
        .map(|(row, snippet)| {
            let index=row as usize-1;
            if index>=events.len() {
                let mut hit=json!(&verifications[index-events.len()]);
                hit["snippet"]=json!(snippet.chars().take(480).collect::<String>());
                return hit
            }
            let e = &events[index];
            json!({"run_id":e.run_id,"attempt":e.attempt,"seq":e.seq,"ts":e.ts,
               "source":e.source,"kind":e.kind,"status":e.status,"run_stage":e.run_stage,"head_prefix":e.head_prefix,
               "snippet":snippet.chars().take(480).collect::<String>()})
        })
        .collect();
    Ok(json!({"hits":hits}))
}

fn summarize(events: &[Event], attempt: Option<i64>) -> Value {
    let mut rows = Vec::new();
    for group in events.chunk_by(|a, b| a.run_id == b.run_id && a.attempt == b.attempt) {
        let e = &group[0];
        if attempt.is_some_and(|a| a != e.attempt) {
            continue;
        }
        let verifier = || group.iter().filter(|x| x.source == "verifier");
        rows.push(json!({
            "run_id":e.run_id, "attempt":e.attempt, "run_stage":e.run_stage,
            "latest_seq":e.seq, "retry":e.attempt > 1,
            "stage_passes":verifier().filter(|x| x.kind=="stage_pass" && x.status!="replayed").count(),
            "stage_failures":verifier().filter(|x| x.kind=="stage_fail").count(),
            "replayed":verifier().filter(|x| x.status=="replayed").count()
        }));
        if rows.len() == 25 {
            break;
        }
    }
    json!({"attempts":rows})
}
