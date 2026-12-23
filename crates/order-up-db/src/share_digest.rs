//! Optional inbox state is scoped to a publication, never a run question or chat cursor.
use crate::run_shares::RunShare;
use order_up_core::{OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sqlx::SqliteConnection;
use time::OffsetDateTime;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkShare {
    pub event_id: String,
    pub expected: Option<Marker>,
    pub mark: Mark,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mark {
    Read,
    Snooze,
    Archive,
    Restore,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct Marker {
    pub read: bool,
    pub archived: bool,
    pub until: Option<i64>,
}

#[derive(Serialize)]
pub struct DigestPage {
    pub items: Vec<DigestItem>,
    pub next: Option<(String, String)>,
}

// Keep even maximally escaped feedback and options well below the bridge limit.
const PAGE_SIZE: usize = 32;

#[derive(Serialize)]
pub struct DigestItem {
    pub parent_unavailable: bool,
    pub event_id: String,
    pub share: RunShare,
    pub marker: Option<Marker>,
}

// The reply carries the full publication. Keep the original publication key so
// an answer doesn't make a previously read or archived revision reappear.
pub(crate) async fn load(
    conn: &mut SqliteConnection,
    owner: &str,
    server: &str,
    event: Option<&str>,
    before: Option<&(String, String)>,
) -> Result<DigestPage> {
    let mut rows: Vec<(String, Option<String>, bool, String, String)> = sqlx::query_as(
        "WITH latest AS (
           SELECT e.run_id, b.parent_unavailable, MAX(e.seq) AS seq
           FROM run_thread_events e
           JOIN run_paseo_bindings b ON b.run_id=e.run_id
           JOIN runs r ON r.id=e.run_id AND r.attempt=e.attempt
           WHERE e.kind IN ('share','share_reply') AND b.owner=? AND b.owner<>'' AND b.paseo_server_id=?
             AND NOT EXISTS (SELECT 1 FROM run_thread_events retired
               WHERE retired.run_id=e.run_id AND retired.attempt=e.attempt AND retired.kind='superseded')
             AND (?3 IS NULL OR e.run_id=(SELECT run_id FROM run_thread_events WHERE event_id=?3))
             AND json_extract(e.payload_json,'$.run_id')=e.run_id
             AND json_extract(e.payload_json,'$.attempt')=e.attempt
             AND json_extract(e.payload_json,'$.recipient')=b.owner
             AND json_extract(e.payload_json,'$.conversation_agent_id')=b.conversation_agent_id
           GROUP BY e.run_id,json_extract(e.payload_json,'$.item_id')
         )
         SELECT e.payload_json,s.value,l.parent_unavailable,e.created,e.event_id FROM latest l
         JOIN run_thread_events e ON e.run_id=l.run_id AND e.seq=l.seq
         LEFT JOIN settings s ON s.key='share_marker:' || e.run_id || ':share:' ||
           json_extract(e.payload_json,'$.item_id') || ':' || json_extract(e.payload_json,'$.revision')
         WHERE (?4 IS NULL OR (e.created,e.event_id)<(?4,?5))
           AND (?3 IS NULL OR ?3=e.run_id || ':share:' ||
             json_extract(e.payload_json,'$.item_id') || ':' || json_extract(e.payload_json,'$.revision'))
         ORDER BY e.created DESC,e.event_id DESC LIMIT ?6",
    )
    .bind(owner)
    .bind(server)
    .bind(event)
    .bind(before.map(|key| &key.0))
    .bind(before.map(|key| &key.1))
    .bind((PAGE_SIZE + 1) as i64)
    .fetch_all(conn)
    .await
    .map_err(|err| OrderUpError::Database(err.to_string()))?;
    // Page after choosing the latest revision, otherwise an older page could
    // resurrect a replaced preview. Event ID breaks ties within a second.
    let next = (rows.len() > PAGE_SIZE).then(|| {
        let row = &rows[PAGE_SIZE - 1];
        (row.3.clone(), row.4.clone())
    });
    rows.truncate(PAGE_SIZE);
    let items = rows
        .into_iter()
        .map(|(raw, state, parent_unavailable, _, _)| {
            let invalid = |e: serde_json::Error| OrderUpError::InvalidData(e.to_string());
            let share: RunShare = serde_json::from_str(&raw).map_err(invalid)?;
            let post = &share.post;
            Ok(DigestItem {
                parent_unavailable,
                event_id: format!("{}:share:{}:{}", post.run_id, post.item_id, post.revision),
                share,
                marker: state
                    .map(|s| serde_json::from_str(&s))
                    .transpose()
                    .map_err(invalid)?,
            })
        })
        .collect::<Result<_>>()?;
    Ok(DigestPage { items, next })
}

pub(crate) async fn mark(
    store: &crate::controller_store::ControllerStore,
    conn: &mut SqliteConnection,
    owner: &str,
    server: &str,
    request: MarkShare,
    now: OffsetDateTime,
) -> Result<()> {
    let stale = || OrderUpError::Conflict("Share changed. Refresh the inbox.".into());
    let item = load(conn, owner, server, Some(&request.event_id), None)
        .await?
        .items
        .into_iter()
        .find(|item| item.event_id == request.event_id && item.marker == request.expected)
        .ok_or_else(stale)?;
    let mut marker = item.marker.unwrap_or_default();
    match request.mark {
        Mark::Read => marker.read = true,
        Mark::Archive => {
            marker.archived = true;
            marker.until = None;
        }
        Mark::Snooze => {
            marker.archived = false;
            marker.until = Some(now.unix_timestamp() + 86400);
        }
        Mark::Restore => {
            marker.archived = false;
            marker.until = None;
        }
    }
    store
        .set_setting(
            conn,
            &format!("share_marker:{}", item.event_id),
            &serde_json::json!(marker),
        )
        .await
}
