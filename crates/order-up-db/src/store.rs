//! Pure read-only SQLite queries for order up (`runs.sqlite3`).
//!
//! Zero `sole-writer` plumbing here: every query accepts `&mut SqliteConnection`
//! so callers can run multi-table reads inside a single consistent SQLite snapshot
//! transaction.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde_json::Value;
use sqlx::{Row, SqliteConnection};

use order_up_core::assumptions::{parse_assumptions, ReviewedAssumptions, RunAssumptions};
use order_up_core::delivery::{
    canonical_pr_url, DeliveryDeploymentRow, ImportedPrRow, PublishedPrTime, RolloutAttemptRef,
    ScopedRollout,
};
use order_up_core::flow_map::{CheckingRun, LatestEvent};
use order_up_core::forge::{ForgeAuthority, ForgeRepo, PrRef, PrRoute, RepoPath};
use order_up_core::kinds::{KindChoice, KindDefinition, KindVersionRecord, RouteEntry};
pub use order_up_core::lessons::{
    build_consolidation_brief, ConsolidationBrief, LessonExplicitness, LessonScope,
    LessonSourceKind, RepeatRuleStat, WorkLesson, WorkLessonSummary,
};
use order_up_core::model::{
    AmendmentRow, DeliveryEventRow, EvidenceRow, ObservedDeployment, OfferRow, OrderIssue,
    OrderRecord, OrderState, OrderSummary, RunRow, RunTransitionRow, SplitReceiptRow,
    VerifierVerdict, WorkingAgent, SPLIT_WAITING,
};
use order_up_core::test_health::TestOutcome;
use order_up_core::usage::EfficiencyRating;
use order_up_core::workstreams::TransitionStep;
use order_up_core::{OrderUpError, Result};

macro_rules! run_columns {
    () => {
        "id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, \
         created, updated, head, tree, agent_id, summary, pr_url, cancel, base, \
         target_id, profile_hash, stage_id, stage_hash, stage_spec, task_spec, \
         feedback_parent, published_head, published_branch, order_id"
    };
}

fn db_err(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

fn data_err(context: &str, e: impl std::fmt::Display) -> OrderUpError {
    OrderUpError::InvalidData(format!("{context}: {e}"))
}

// Carry-forward stores the previous JSON as an escaped string. Bound both
// the outer record (in SQL) and the number of nested reviews we will decode.
fn original_review(raw: &str, head: &str) -> Option<(String, Value)> {
    let mut detail: Value = serde_json::from_str(raw).ok()?;
    let mut reviewed_head = head.to_owned();
    for _ in 0..8 {
        if detail["verdict"].is_object() {
            return Some((reviewed_head, detail));
        }
        reviewed_head = detail["carried_review_from_head"].as_str()?.to_owned();
        detail = serde_json::from_str(detail["prior_review_detail"].as_str()?).ok()?;
    }
    None
}

/// Pure SQL read queries against `runs.sqlite3`.
#[derive(Debug, Clone, Default)]
pub struct OrderUpReadStore;

// Use the same candidate set before ordering, limiting and counting. Historical
// reads skip the freshness join. Filter both lessons and superseding instructions
// by area before applying the limit. Unfiltered reads support pre-area replicas.
macro_rules! lesson_query {
    ($at:expr, $area:expr, $query:literal) => {
        match ($at, $area) {
            (Some(at), Some(area)) => lesson_query!(@fresh "SELECT * FROM work_lessons WHERE area = ?", $query)
                .bind(at).bind(area),
            (Some(at), None) => lesson_query!(@fresh "SELECT * FROM work_lessons", $query).bind(at),
            (None, _) => sqlx::query(concat!(
                "WITH lesson_source AS (SELECT * FROM work_lessons) ",
                $query
            )),
        }
    };
    (@fresh $pool:literal, $query:literal) => {
            sqlx::query(concat!(
                "WITH lesson_clock(ts) AS (VALUES (?)),
                 lesson_pool AS NOT MATERIALIZED (", $pool, "),
                 lesson_source AS (
                    SELECT l.* FROM lesson_pool l
                    LEFT JOIN (
                        SELECT target_id, scope, trim(rule_ref) AS rule_key,
                               MAX(unixepoch(created_at)) AS decision_at
                        FROM lesson_pool
                        WHERE explicitness = 'instructed' AND trim(rule_ref) <> ''
                          AND unixepoch(created_at) <= (SELECT ts FROM lesson_clock)
                        GROUP BY target_id, scope, trim(rule_ref)
                    ) d ON d.target_id = l.target_id AND d.scope = l.scope
                         AND d.rule_key = trim(l.rule_ref)
                    WHERE unixepoch(l.created_at) <= (SELECT ts FROM lesson_clock)
                      AND (l.explicitness IN ('instructed', 'stated')
                           OR unixepoch(l.created_at) >= (SELECT ts FROM lesson_clock) - 86400 *
                              CASE l.explicitness WHEN 'observed' THEN 90 ELSE 30 END)
                      AND (d.decision_at IS NULL OR unixepoch(l.created_at) >= d.decision_at)
                 ) ",
                $query
            ))
    };
}

impl OrderUpReadStore {
    pub async fn existing_tables(&self, conn: &mut SqliteConnection) -> Result<HashSet<String>> {
        let rows = sqlx::query("SELECT name FROM sqlite_master WHERE type = 'table'")
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .filter_map(|r| r.try_get::<String, _>(0).ok())
            .collect())
    }

    pub async fn setting_raw(
        &self,
        conn: &mut SqliteConnection,
        key: &str,
    ) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT value FROM settings WHERE key = ?")
            .bind(key)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)
    }

    pub async fn setting_json(
        &self,
        conn: &mut SqliteConnection,
        key: &str,
    ) -> Result<Option<Value>> {
        let Some(raw) = self.setting_raw(conn, key).await? else {
            return Ok(None);
        };
        let val =
            serde_json::from_str(&raw).map_err(|e| data_err(&format!("settings[{key}]"), e))?;
        Ok(Some(val))
    }

    pub async fn setting_typed<T: serde::de::DeserializeOwned>(
        &self,
        conn: &mut SqliteConnection,
        key: &order_up_core::settings::SettingKey<T>,
    ) -> Result<Option<T>> {
        let Some(raw) = self.setting_raw(conn, key.as_str()).await? else {
            return Ok(None);
        };
        let val = serde_json::from_str(&raw)
            .map_err(|e| data_err(&format!("settings[{}]", key.as_str()), e))?;
        Ok(Some(val))
    }

    // --- Work orders ---

    pub async fn list_orders(
        &self,
        conn: &mut SqliteConnection,
        state: Option<OrderState>,
    ) -> Result<Vec<OrderSummary>> {
        let rows = match state {
            Some(st) => sqlx::query(
                "SELECT id, kind, kind_version, target_id, title, state, route_rev, \
                     split_from, created, updated FROM orders WHERE state = ? \
                     ORDER BY updated DESC, id",
            )
            .bind(st.as_str())
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?,
            None => sqlx::query(
                "SELECT id, kind, kind_version, target_id, title, state, route_rev, \
                     split_from, created, updated FROM orders ORDER BY updated DESC, id",
            )
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?,
        };

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let id: String = row.try_get("id").map_err(db_err)?;
            let state_raw: String = row.try_get("state").map_err(db_err)?;
            let state = OrderState::parse(&state_raw)
                .ok_or_else(|| data_err("orders.state", format!("unknown state `{state_raw}`")))?;
            let issues = self.order_issues(conn, &id).await?;
            out.push(OrderSummary {
                id,
                kind: row.try_get("kind").map_err(db_err)?,
                kind_version: row.try_get("kind_version").map_err(db_err)?,
                target_id: row.try_get("target_id").map_err(db_err)?,
                title: row.try_get("title").map_err(db_err)?,
                state,
                route_rev: row.try_get("route_rev").map_err(db_err)?,
                split_from: row.try_get("split_from").map_err(db_err)?,
                created: row.try_get("created").map_err(db_err)?,
                updated: row.try_get("updated").map_err(db_err)?,
                issues,
            });
        }
        Ok(out)
    }

    pub async fn order(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<Option<OrderRecord>> {
        let row = sqlx::query(
            "SELECT id, kind, kind_version, kind_sha256, inputs, target_id, title, state, \
             route_rev, split_from, created, updated FROM orders WHERE id = ?",
        )
        .bind(order_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Ok(None);
        };
        let inputs_raw: String = row.try_get("inputs").map_err(db_err)?;
        let inputs: Vec<String> =
            serde_json::from_str(&inputs_raw).map_err(|e| data_err("orders.inputs", e))?;
        let state_raw: String = row.try_get("state").map_err(db_err)?;
        let state = OrderState::parse(&state_raw)
            .ok_or_else(|| data_err("orders.state", format!("unknown state `{state_raw}`")))?;
        let issues = self.order_issues(conn, order_id).await?;

        Ok(Some(OrderRecord {
            id: row.try_get("id").map_err(db_err)?,
            kind: row.try_get("kind").map_err(db_err)?,
            kind_version: row.try_get("kind_version").map_err(db_err)?,
            kind_sha256: row.try_get("kind_sha256").map_err(db_err)?,
            inputs,
            target_id: row.try_get("target_id").map_err(db_err)?,
            title: row.try_get("title").map_err(db_err)?,
            state,
            route_rev: row.try_get("route_rev").map_err(db_err)?,
            split_from: row.try_get("split_from").map_err(db_err)?,
            created: row.try_get("created").map_err(db_err)?,
            updated: row.try_get("updated").map_err(db_err)?,
            issues,
        }))
    }

    pub async fn order_id_of_run(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
    ) -> Result<Option<String>> {
        let row: Option<(Option<String>,)> =
            sqlx::query_as("SELECT order_id FROM runs WHERE id = ?")
                .bind(run_id)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        Ok(row.and_then(|(oid,)| oid).filter(|s| !s.is_empty()))
    }

    pub async fn open_order_ids(&self, conn: &mut SqliteConnection) -> Result<HashSet<String>> {
        let rows: Vec<(String,)> = sqlx::query_as("SELECT id FROM orders WHERE state = 'open'")
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    pub async fn order_issues(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<Vec<OrderIssue>> {
        let rows = sqlx::query(
            "SELECT issue_id, identifier, role FROM order_issues WHERE order_id = ? \
             ORDER BY role != 'primary', issue_id",
        )
        .bind(order_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(OrderIssue {
                    issue_id: r.try_get("issue_id").map_err(db_err)?,
                    identifier: r.try_get("identifier").map_err(db_err)?,
                    role: r.try_get("role").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn order_route(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        rev: i64,
    ) -> Result<Option<Vec<RouteEntry>>> {
        let raw: Option<String> =
            sqlx::query_scalar("SELECT stations FROM order_routes WHERE order_id = ? AND rev = ?")
                .bind(order_id)
                .bind(rev)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        match raw {
            None => Ok(None),
            Some(s) => {
                let entries: Vec<RouteEntry> =
                    serde_json::from_str(&s).map_err(|e| data_err("order_routes.stations", e))?;
                Ok(Some(entries))
            }
        }
    }

    pub async fn order_evidence(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<Vec<EvidenceRow>> {
        let rows = sqlx::query(
            "SELECT id, station_key, entry, payload, actor, reason, at \
             FROM station_evidence WHERE order_id = ? ORDER BY at, rowid",
        )
        .bind(order_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                let payload_raw: String = r.try_get("payload").map_err(db_err)?;
                let payload: Value = serde_json::from_str(&payload_raw)
                    .map_err(|e| data_err("station_evidence.payload", e))?;
                Ok(EvidenceRow {
                    id: r.try_get("id").map_err(db_err)?,
                    station_key: r.try_get("station_key").map_err(db_err)?,
                    entry: r.try_get("entry").map_err(db_err)?,
                    payload,
                    actor: r.try_get("actor").map_err(db_err)?,
                    reason: r.try_get("reason").map_err(db_err)?,
                    at: r.try_get("at").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn order_amendments(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<Vec<AmendmentRow>> {
        let rows = sqlx::query(
            "SELECT id, action, from_rev, to_rev, detail, actor, reason, at \
             FROM order_amendments WHERE order_id = ? ORDER BY from_rev, at, rowid",
        )
        .bind(order_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                let detail_raw: String = r.try_get("detail").map_err(db_err)?;
                let detail: Value = serde_json::from_str(&detail_raw)
                    .map_err(|e| data_err("order_amendments.detail", e))?;
                Ok(AmendmentRow {
                    id: r.try_get("id").map_err(db_err)?,
                    action: r.try_get("action").map_err(db_err)?,
                    from_rev: r.try_get("from_rev").map_err(db_err)?,
                    to_rev: r.try_get("to_rev").map_err(db_err)?,
                    detail,
                    actor: r.try_get("actor").map_err(db_err)?,
                    reason: r.try_get("reason").map_err(db_err)?,
                    at: r.try_get("at").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn order_offers(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<Vec<OfferRow>> {
        let rows = sqlx::query(
            "SELECT kind, from_version, to_version, proposed_rev, state, offered, \
             decided_by, decided_at, reason FROM route_offers WHERE order_id = ? \
             ORDER BY offered, rowid",
        )
        .bind(order_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(OfferRow {
                    kind: r.try_get("kind").map_err(db_err)?,
                    from_version: r.try_get("from_version").map_err(db_err)?,
                    to_version: r.try_get("to_version").map_err(db_err)?,
                    proposed_rev: r.try_get("proposed_rev").map_err(db_err)?,
                    state: r.try_get("state").map_err(db_err)?,
                    offered: r.try_get("offered").map_err(db_err)?,
                    decided_by: r.try_get("decided_by").map_err(db_err)?,
                    decided_at: r.try_get("decided_at").map_err(db_err)?,
                    reason: r.try_get("reason").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn order_open_offer(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<Option<OfferRow>> {
        let row = sqlx::query(
            "SELECT kind, from_version, to_version, proposed_rev, state, offered \
             FROM route_offers WHERE order_id = ? AND state = 'offered'",
        )
        .bind(order_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        row.map(|r| {
            Ok(OfferRow {
                kind: r.try_get("kind").map_err(db_err)?,
                from_version: r.try_get("from_version").map_err(db_err)?,
                to_version: r.try_get("to_version").map_err(db_err)?,
                proposed_rev: r.try_get("proposed_rev").map_err(db_err)?,
                state: r.try_get("state").map_err(db_err)?,
                offered: r.try_get("offered").map_err(db_err)?,
                decided_by: None,
                decided_at: None,
                reason: None,
            })
        })
        .transpose()
    }

    pub async fn keys_used(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<HashMap<String, Option<String>>> {
        let mut used: HashMap<String, Option<String>> = HashMap::new();
        let route_rows: Vec<(String,)> =
            sqlx::query_as("SELECT stations FROM order_routes WHERE order_id = ? ORDER BY rev")
                .bind(order_id)
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?;
        for (raw,) in route_rows {
            let entries: Vec<RouteEntry> =
                serde_json::from_str(&raw).map_err(|e| data_err("order_routes.stations", e))?;
            for entry in entries {
                used.entry(entry.key)
                    .or_insert_with(|| Some(entry.station.kind));
            }
        }
        let ev_keys: Vec<(String,)> =
            sqlx::query_as("SELECT DISTINCT station_key FROM station_evidence WHERE order_id = ?")
                .bind(order_id)
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?;
        for (key,) in ev_keys {
            used.entry(key).or_insert(None);
        }
        Ok(used)
    }

    pub async fn station_names(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<HashMap<String, String>> {
        let mut names = HashMap::new();
        let route_rows: Vec<(String,)> =
            sqlx::query_as("SELECT stations FROM order_routes WHERE order_id = ? ORDER BY rev")
                .bind(order_id)
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?;
        for (raw,) in route_rows {
            let entries: Vec<RouteEntry> =
                serde_json::from_str(&raw).map_err(|e| data_err("order_routes.stations", e))?;
            for entry in entries {
                names.insert(entry.key, entry.station.name);
            }
        }
        Ok(names)
    }

    pub async fn order_splits(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<Vec<SplitReceiptRow>> {
        let rows = sqlx::query(
            "SELECT order_id, rev, identity, status, asks, issue_id, identifier, child_id, updated \
             FROM order_splits WHERE order_id = ? ORDER BY rev",
        )
        .bind(order_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                let id_raw: String = r.try_get("identity").map_err(db_err)?;
                let identity: Value = serde_json::from_str(&id_raw)
                    .map_err(|e| data_err("order_splits.identity", e))?;
                Ok(SplitReceiptRow {
                    order_id: r.try_get("order_id").map_err(db_err)?,
                    rev: r.try_get("rev").map_err(db_err)?,
                    identity,
                    status: r.try_get("status").map_err(db_err)?,
                    asks: r.try_get("asks").map_err(db_err)?,
                    issue_id: r.try_get("issue_id").map_err(db_err)?,
                    identifier: r.try_get("identifier").map_err(db_err)?,
                    child_id: r.try_get("child_id").map_err(db_err)?,
                    updated: r.try_get("updated").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub fn waiting_split_from(receipts: &[SplitReceiptRow]) -> Option<SplitReceiptRow> {
        receipts
            .iter()
            .rev()
            .find(|r| SPLIT_WAITING.contains(&r.status.as_str()))
            .cloned()
    }

    // --- Kind versions ---

    pub async fn kind_version(
        &self,
        conn: &mut SqliteConnection,
        kind: &str,
        version: i64,
    ) -> Result<Option<KindVersionRecord>> {
        let row = sqlx::query(
            "SELECT sha256, definition FROM kind_versions WHERE kind = ? AND version = ?",
        )
        .bind(kind)
        .bind(version)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        match row {
            None => Ok(None),
            Some(r) => {
                let raw: String = r.try_get("definition").map_err(db_err)?;
                let definition: KindDefinition = serde_json::from_str(&raw)
                    .map_err(|e| data_err("kind_versions.definition", e))?;
                Ok(Some(KindVersionRecord {
                    kind: kind.to_owned(),
                    version,
                    sha256: r.try_get("sha256").map_err(db_err)?,
                    definition,
                }))
            }
        }
    }

    pub async fn has_kind(&self, conn: &mut SqliteConnection, kind: &str) -> Result<bool> {
        let found: Option<i64> =
            sqlx::query_scalar("SELECT 1 FROM kind_versions WHERE kind = ? LIMIT 1")
                .bind(kind)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        Ok(found.is_some())
    }

    pub async fn newest_kind_choices(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Vec<KindChoice>> {
        let rows = sqlx::query(
            "SELECT kv.kind, kv.version, kv.definition \
             FROM kind_versions kv \
             INNER JOIN ( \
                 SELECT kind, MAX(version) AS max_version \
                 FROM kind_versions \
                 GROUP BY kind \
             ) latest ON latest.kind = kv.kind AND latest.max_version = kv.version \
             ORDER BY kv.kind",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let kind: String = r.try_get("kind").map_err(db_err)?;
            let version: i64 = r.try_get("version").map_err(db_err)?;
            let raw: &str = r.try_get("definition").map_err(db_err)?;
            let parsed: Value =
                serde_json::from_str(raw).map_err(|e| data_err("kind_versions.definition", e))?;
            let name = parsed
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(&kind)
                .to_owned();
            out.push(KindChoice {
                kind,
                name,
                version,
            });
        }
        Ok(out)
    }

    pub async fn all_newest_kinds(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<HashMap<String, KindDefinition>> {
        let rows = sqlx::query(
            "SELECT kv.kind, kv.version, kv.definition \
             FROM kind_versions kv \
             INNER JOIN ( \
                 SELECT kind, MAX(version) AS max_version \
                 FROM kind_versions \
                 GROUP BY kind \
             ) latest ON latest.kind = kv.kind AND latest.max_version = kv.version",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut out = HashMap::with_capacity(rows.len());
        for r in rows {
            let kind: String = r.try_get("kind").map_err(db_err)?;
            let version: i64 = r.try_get("version").map_err(db_err)?;
            let raw: &str = r.try_get("definition").map_err(db_err)?;
            let mut def: KindDefinition =
                serde_json::from_str(raw).map_err(|e| data_err("kind_versions.definition", e))?;
            def.version = version;
            out.insert(kind, def);
        }
        Ok(out)
    }

    // --- Runs and evidence ---

    fn try_optional_column<'r, T>(r: &'r sqlx::sqlite::SqliteRow, col: &str) -> Result<Option<T>>
    where
        Option<T>: sqlx::Decode<'r, sqlx::Sqlite> + sqlx::Type<sqlx::Sqlite>,
    {
        match r.try_get::<Option<T>, _>(col) {
            Ok(val) => Ok(val),
            Err(sqlx::Error::ColumnNotFound(_)) => Ok(None),
            Err(err) => Err(db_err(err)),
        }
    }

    fn decode_run_row(r: &sqlx::sqlite::SqliteRow) -> Result<RunRow> {
        Ok(RunRow {
            id: r.try_get("id").map_err(db_err)?,
            issue_id: r.try_get("issue_id").map_err(db_err)?,
            identifier: r.try_get("identifier").map_err(db_err)?,
            title: r.try_get("title").map_err(db_err)?,
            instructions: r.try_get("instructions").unwrap_or_default(),
            fingerprint: r.try_get("fingerprint").unwrap_or_default(),
            stage: r.try_get("stage").map_err(db_err)?,
            attempt: r.try_get("attempt").map_err(db_err)?,
            created: r.try_get("created").map_err(db_err)?,
            updated: r.try_get("updated").map_err(db_err)?,
            head: r.try_get("head").map_err(db_err)?,
            tree: r.try_get("tree").unwrap_or(None),
            agent_id: r.try_get("agent_id").unwrap_or(None),
            summary: r.try_get("summary").map_err(db_err)?,
            pr_url: r.try_get("pr_url").map_err(db_err)?,
            cancel: r.try_get("cancel").map_err(db_err)?,
            base: r.try_get("base").unwrap_or(None),
            target_id: r.try_get("target_id").map_err(db_err)?,
            profile_hash: r.try_get("profile_hash").map_err(db_err)?,
            stage_id: r.try_get("stage_id").map_err(db_err)?,
            stage_hash: r.try_get("stage_hash").unwrap_or(None),
            stage_spec: r.try_get("stage_spec").unwrap_or(None),
            task_spec: r.try_get("task_spec").unwrap_or(None),
            feedback_parent: r.try_get("feedback_parent").map_err(db_err)?,
            published_head: Self::try_optional_column(r, "published_head")?,
            published_branch: Self::try_optional_column(r, "published_branch")?,
            order_id: r.try_get("order_id").map_err(db_err)?,
        })
    }

    pub async fn run_by_id(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
    ) -> Result<Option<RunRow>> {
        let row = sqlx::query(concat!(
            "SELECT ",
            run_columns!(),
            " FROM runs WHERE id = ?"
        ))
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        row.as_ref().map(Self::decode_run_row).transpose()
    }

    /// Read the latest completed review for this exact candidate. Use the live
    /// run stage and PR, which are usually unknown when the review is recorded.
    pub(crate) async fn run_assumptions(
        &self,
        conn: &mut SqliteConnection,
        target_id: &str,
        run_id: &str,
    ) -> Result<Option<RunAssumptions>> {
        if target_id.trim().is_empty() || run_id.trim().is_empty() {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT r.attempt, r.head, r.stage, r.pr_url, q.outcome,
                    CASE WHEN length(CAST(q.detail AS BLOB)) <= 262144 THEN q.detail END AS detail
             FROM runs r JOIN rounds q ON q.run_id = r.id AND q.attempt = r.attempt AND q.head = r.head
             WHERE r.id = ? AND r.target_id = ? AND q.kind = 'review' AND q.finished IS NOT NULL
               AND r.head <> '' AND (r.published_head IS NULL OR r.published_head = r.head)
             ORDER BY q.id DESC LIMIT 1",
        )
        .bind(run_id)
        .bind(target_id)
        .fetch_optional(conn)
        .await
        .map_err(db_err)?;
        let Some(row) = row else { return Ok(None) };
        let detail: Option<String> = row.try_get("detail").map_err(db_err)?;
        let outcome: Option<String> = row.try_get("outcome").map_err(db_err)?;
        let Some(outcome) =
            outcome.filter(|v| matches!(v.as_str(), "pass" | "changes" | "escalate"))
        else {
            return Ok(None);
        };
        let head: String = row.try_get("head").map_err(db_err)?;
        let Some((reviewed_head, record)) =
            detail.as_deref().and_then(|d| original_review(d, &head))
        else {
            return Ok(None);
        };
        let assumptions = parse_assumptions(&record["verdict"]["assumptions"]);
        let coder_disclosures = parse_assumptions(&record["coder"]["assumptions"]);
        if assumptions.is_empty() && coder_disclosures.is_empty() {
            return Ok(None);
        }
        let pr_url: Option<String> = row.try_get("pr_url").map_err(db_err)?;
        Ok(Some(RunAssumptions {
            review: ReviewedAssumptions {
                attempt: row.try_get("attempt").map_err(db_err)?,
                head,
                reviewed_head,
                stage: row.try_get("stage").map_err(db_err)?,
                outcome,
                // Discovery accepts one trailing slash on a GitHub PR URL.
                pr_url: pr_url
                    .as_deref()
                    .and_then(|url| canonical_pr_url(url.strip_suffix('/').unwrap_or(url))),
                assumptions,
            },
            coder_disclosures,
        }))
    }

    pub async fn all_runs(&self, conn: &mut SqliteConnection) -> Result<Vec<RunRow>> {
        let rows = sqlx::query(concat!("SELECT ", run_columns!(), " FROM runs"))
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
        rows.iter().map(Self::decode_run_row).collect()
    }

    /// Return non-cancelled runs currently in any of `stages`.
    pub async fn active_runs_in_stages(
        &self,
        conn: &mut SqliteConnection,
        stages: &[&str],
    ) -> Result<Vec<RunRow>> {
        if stages.is_empty() {
            return Ok(Vec::new());
        }
        let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new(concat!(
            "SELECT ",
            run_columns!(),
            " FROM runs WHERE cancel = 0 AND stage IN ("
        ));
        {
            let mut separated = qb.separated(", ");
            for stage in stages {
                separated.push_bind(*stage);
            }
        }
        qb.push(")");
        let rows = qb.build().fetch_all(&mut *conn).await.map_err(db_err)?;
        rows.iter().map(Self::decode_run_row).collect()
    }

    /// Return all runs belonging to `issue_id`, ordered newest-first.
    pub async fn runs_for_issue(
        &self,
        conn: &mut SqliteConnection,
        issue_id: i64,
    ) -> Result<Vec<RunRow>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            run_columns!(),
            " FROM runs WHERE issue_id = ? ORDER BY created DESC, rowid DESC"
        ))
        .bind(issue_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.iter().map(Self::decode_run_row).collect()
    }

    /// Return all runs linked to the canonical GitHub PR `(repository, pr_number)`,
    /// ordered newest-first (`created DESC, rowid DESC`).
    ///
    /// Matches repository case-insensitively and tolerates a single trailing slash
    /// on stored `pr_url` values so enqueue, supersession, and competing-run checks
    /// share one canonical PR identity.
    pub async fn runs_for_canonical_pr(
        &self,
        conn: &mut SqliteConnection,
        repository: &str,
        pr_number: u64,
    ) -> Result<Vec<RunRow>> {
        let Some(path) = RepoPath::parse(repository) else {
            return Ok(Vec::new());
        };
        let repo = ForgeRepo::new(ForgeAuthority::github_dotcom(), path);
        let Some(expected) = PrRef::new(repo, pr_number, PrRoute::Pull) else {
            return Ok(Vec::new());
        };
        let rows = sqlx::query(concat!(
            "SELECT ",
            run_columns!(),
            " FROM runs \
             WHERE lower(rtrim(pr_url, '/')) = ? AND pr_url IS NOT NULL \
             ORDER BY created DESC, rowid DESC"
        ))
        .bind(expected.canonical_url())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut matched = Vec::new();
        for row in &rows {
            let decoded = Self::decode_run_row(row)?;
            // The index folds the entire URL and strips all trailing slashes.
            // Recheck the original spelling, allowing just one slash and retaining dot segments.
            let stored = decoded.pr_url.as_deref().and_then(|url| {
                PrRef::parse_github_canonical(url.strip_suffix('/').unwrap_or(url))
            });
            if stored.as_ref() == Some(&expected) {
                matched.push(decoded);
            }
        }
        Ok(matched)
    }

    pub async fn latest_run_per_issue(&self, conn: &mut SqliteConnection) -> Result<Vec<RunRow>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            run_columns!(),
            " FROM ( \
                SELECT *, ROW_NUMBER() OVER (PARTITION BY issue_id ORDER BY created DESC, rowid DESC) AS n \
                FROM runs \
             ) WHERE n = 1 ORDER BY identifier"
        ))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.iter().map(Self::decode_run_row).collect()
    }

    pub async fn order_implementation_runs(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
    ) -> Result<Vec<RunRow>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            run_columns!(),
            " FROM runs WHERE order_id = ? AND COALESCE(stage_id, '') = '' \
             AND feedback_parent IS NULL ORDER BY created, rowid"
        ))
        .bind(order_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.iter().map(Self::decode_run_row).collect()
    }

    pub async fn runs_for_issue_ref(
        &self,
        conn: &mut SqliteConnection,
        issue_ref: &str,
    ) -> Result<Vec<RunRow>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            run_columns!(),
            " FROM runs WHERE identifier = ? ORDER BY created"
        ))
        .bind(issue_ref)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.iter().map(Self::decode_run_row).collect()
    }

    pub async fn delivery_events_for_attempt(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
    ) -> Result<Vec<DeliveryEventRow>> {
        let rows = sqlx::query(
            "SELECT id, run_id, attempt, stage, stamp, head, pr_url \
             FROM delivery_events WHERE run_id = ? AND attempt = ? ORDER BY id",
        )
        .bind(run_id)
        .bind(attempt)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(DeliveryEventRow {
                    id: r.try_get("id").map_err(db_err)?,
                    run_id: r.try_get("run_id").map_err(db_err)?,
                    attempt: r.try_get("attempt").map_err(db_err)?,
                    stage: r.try_get("stage").map_err(db_err)?,
                    stamp: r.try_get("stamp").map_err(db_err)?,
                    head: r.try_get("head").map_err(db_err)?,
                    pr_url: r.try_get("pr_url").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn delivery_events_for_runs(
        &self,
        conn: &mut SqliteConnection,
        run_ids: &[String],
    ) -> Result<Vec<DeliveryEventRow>> {
        if run_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids_json = serde_json::to_string(run_ids).unwrap();
        let rows = sqlx::query(
            "SELECT id, run_id, attempt, stage, stamp, head, pr_url \
             FROM delivery_events WHERE run_id IN (SELECT value FROM json_each(?)) ORDER BY id",
        )
        .bind(ids_json)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(DeliveryEventRow {
                    id: r.try_get("id").map_err(db_err)?,
                    run_id: r.try_get("run_id").map_err(db_err)?,
                    attempt: r.try_get("attempt").map_err(db_err)?,
                    stage: r.try_get("stage").map_err(db_err)?,
                    stamp: r.try_get("stamp").map_err(db_err)?,
                    head: r.try_get("head").map_err(db_err)?,
                    pr_url: r.try_get("pr_url").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn transition_stages_for_attempt(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
    ) -> Result<Vec<String>> {
        let rows: Vec<(String,)> =
            sqlx::query_as("SELECT stage FROM run_transitions WHERE run_id = ? AND attempt = ?")
                .bind(run_id)
                .bind(attempt)
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?;
        Ok(rows.into_iter().map(|(s,)| s).collect())
    }

    pub async fn transitions_for_runs(
        &self,
        conn: &mut SqliteConnection,
        run_ids: &[String],
    ) -> Result<Vec<RunTransitionRow>> {
        if run_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids_json = serde_json::to_string(run_ids).unwrap();
        let rows = sqlx::query(
            "SELECT run_id, attempt, stage, stamp FROM run_transitions \
             WHERE run_id IN (SELECT value FROM json_each(?)) \
             ORDER BY COALESCE(stamp, ''), rowid",
        )
        .bind(ids_json)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(RunTransitionRow {
                    run_id: r.try_get("run_id").map_err(db_err)?,
                    attempt: r.try_get("attempt").map_err(db_err)?,
                    stage: r.try_get("stage").map_err(db_err)?,
                    stamp: r.try_get("stamp").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn recorded_steps_for_runs(
        &self,
        conn: &mut SqliteConnection,
        runs: &[RunRow],
    ) -> Result<HashMap<String, Vec<TransitionStep>>> {
        let mut steps: HashMap<String, Vec<TransitionStep>> = HashMap::new();
        if runs.is_empty() {
            return Ok(steps);
        }
        let current: HashMap<&str, i64> = runs
            .iter()
            .map(|r| (r.id.as_str(), r.effective_attempt()))
            .collect();
        let ids: Vec<String> = current.keys().map(|s| (*s).to_owned()).collect();
        let transitions = self.transitions_for_runs(conn, &ids).await?;
        for tr in transitions {
            if current.get(tr.run_id.as_str()) == Some(&tr.attempt) {
                steps.entry(tr.run_id).or_default().push(TransitionStep {
                    stage: tr.stage,
                    at: tr.stamp,
                });
            }
        }
        Ok(steps)
    }

    pub async fn latest_events_all(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<HashMap<(String, i64), LatestEvent>> {
        let rows = sqlx::query(
            "SELECT de.run_id, de.attempt, de.stage, de.stamp \
             FROM delivery_events de \
             INNER JOIN ( \
                 SELECT run_id, attempt, MAX(id) AS max_id \
                 FROM delivery_events \
                 GROUP BY run_id, attempt \
             ) latest ON latest.max_id = de.id",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut out = HashMap::with_capacity(rows.len());
        for r in rows {
            let run_id: String = r.try_get("run_id").map_err(db_err)?;
            let attempt: i64 = r.try_get("attempt").map_err(db_err)?;
            let stage: String = r.try_get("stage").map_err(db_err)?;
            let at: String = r.try_get("stamp").map_err(db_err)?;
            out.insert((run_id, attempt), LatestEvent { stage, at });
        }
        Ok(out)
    }

    pub async fn round_passes(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
        head: Option<&str>,
    ) -> Result<HashSet<String>> {
        let Some(head) = head.filter(|h| !h.is_empty()) else {
            return Ok(HashSet::new());
        };
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT DISTINCT kind FROM rounds \
             WHERE run_id = ? AND attempt = ? AND head IS ? AND outcome = 'pass'",
        )
        .bind(run_id)
        .bind(attempt)
        .bind(head)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(|(k,)| k).collect())
    }

    pub async fn published_pr_exists(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
    ) -> Result<bool> {
        let found: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM published_pr_times WHERE run_id = ? AND attempt = ?")
                .bind(run_id)
                .bind(attempt)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        Ok(found.is_some())
    }

    pub async fn verification_verdict(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        attempt: i64,
    ) -> Result<Option<VerifierVerdict>> {
        let rows = sqlx::query(
            "SELECT result FROM verifier_results \
             WHERE run_id = ? AND attempt = ? \
               AND json_valid(result) \
               AND json_extract(result, '$.phase') = 'verification' \
             ORDER BY generation DESC",
        )
        .bind(run_id)
        .bind(attempt)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let raw: &str = row.try_get(0).map_err(db_err)?;
            if let Ok(parsed) = serde_json::from_str::<VerifierVerdict>(raw) {
                return Ok(Some(parsed));
            }
        }
        Ok(None)
    }

    pub async fn all_verifier_verdicts(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<(
        HashMap<(String, i64), VerifierVerdict>,
        HashMap<(String, i64), VerifierVerdict>,
    )> {
        let rows = sqlx::query(
            "SELECT run_id, attempt, result, json_extract(result, '$.phase') AS phase \
             FROM verifier_results \
             WHERE json_valid(result) \
               AND json_extract(result, '$.phase') IN ('verification', 'extended') \
             ORDER BY run_id, attempt, generation DESC",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut latest = HashMap::new();
        let mut extended = HashMap::new();
        let mut seen_verif: HashSet<(&str, i64)> = HashSet::new();
        let mut seen_ext: HashSet<(&str, i64)> = HashSet::new();
        for r in &rows {
            let run_id: &str = r.try_get("run_id").map_err(db_err)?;
            let attempt: i64 = r.try_get("attempt").map_err(db_err)?;
            let phase: &str = r.try_get("phase").map_err(db_err)?;
            // Skip older generations once the newest valid verdict for this phase
            // has already been parsed, while still falling back if a newer row fails
            // deserialization.
            if (phase == "verification" && seen_verif.contains(&(run_id, attempt)))
                || (phase == "extended" && seen_ext.contains(&(run_id, attempt)))
            {
                continue;
            }
            let raw: &str = r.try_get("result").map_err(db_err)?;
            if let Ok(parsed) = serde_json::from_str::<VerifierVerdict>(raw) {
                if parsed.phase == "extended" && seen_ext.insert((run_id, attempt)) {
                    extended.insert((run_id.to_owned(), attempt), parsed);
                } else if parsed.phase == "verification" && seen_verif.insert((run_id, attempt)) {
                    latest.insert((run_id.to_owned(), attempt), parsed);
                }
            }
        }
        Ok((latest, extended))
    }

    pub async fn deployments_for_run_facts(
        &self,
        conn: &mut SqliteConnection,
        run: &RunRow,
        reached_merged: bool,
    ) -> Result<Vec<ObservedDeployment>> {
        let mut out = Vec::new();
        if let Some(ref pr_url) = run.pr_url.as_ref().filter(|u| !u.is_empty()) {
            let rows = sqlx::query(
                "SELECT COALESCE(o.finished, o.observed) AS at, o.environment \
                 FROM delivery_rollout_prs p \
                 JOIN delivery_rollouts o USING(repository, revision) \
                 WHERE p.url = ?",
            )
            .bind(pr_url)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for r in rows {
                out.push(ObservedDeployment {
                    observed_at: r.try_get("at").map_err(db_err)?,
                    environment: r.try_get("environment").map_err(db_err)?,
                });
            }
        }
        if reached_merged {
            let rows = sqlx::query(
                "SELECT observed_at, environment FROM delivery_deployments \
                 WHERE run_id = ? AND attempt = ?",
            )
            .bind(&run.id)
            .bind(run.attempt)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for r in rows {
                out.push(ObservedDeployment {
                    observed_at: r.try_get("observed_at").map_err(db_err)?,
                    environment: r.try_get("environment").map_err(db_err)?,
                });
            }
        }
        Ok(out)
    }

    pub async fn all_deployments_by_pr(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<HashMap<String, Vec<String>>> {
        let rows = sqlx::query(
            "SELECT DISTINCT p.url, o.environment \
             FROM delivery_rollout_prs p \
             JOIN delivery_rollouts o USING(repository, revision) \
             ORDER BY o.environment",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut reached: HashMap<String, Vec<String>> = HashMap::new();
        for r in rows {
            let url: String = r.try_get("url").map_err(db_err)?;
            let env: String = r.try_get("environment").map_err(db_err)?;
            reached.entry(url).or_default().push(env);
        }
        Ok(reached)
    }

    pub async fn shipped_environments_for_issue(
        &self,
        conn: &mut SqliteConnection,
        issue_ref: &str,
    ) -> Result<Vec<String>> {
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT DISTINCT o.environment FROM runs r \
             JOIN delivery_rollout_prs p ON p.url = r.pr_url \
             JOIN delivery_rollouts o USING(repository, revision) \
             WHERE r.identifier = ?",
        )
        .bind(issue_ref)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(|(e,)| e).collect())
    }

    pub async fn agent_threads_for_issue(
        &self,
        conn: &mut SqliteConnection,
        issue_ref: &str,
    ) -> Result<HashMap<(String, i64), Vec<String>>> {
        let rows = sqlx::query(
            "SELECT c.run_id, c.attempt, c.agent_id \
             FROM coding_sessions c JOIN runs r ON r.id = c.run_id \
             WHERE r.identifier = ? AND c.agent_id IS NOT NULL \
             UNION \
             SELECT q.run_id, q.attempt, h.agent_id \
             FROM review_handles h JOIN rounds q ON q.id = h.round_id JOIN runs r ON r.id = q.run_id \
             WHERE r.identifier = ? AND h.agent_id IS NOT NULL",
        )
        .bind(issue_ref)
        .bind(issue_ref)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut out: HashMap<(String, i64), Vec<String>> = HashMap::new();
        for r in rows {
            let run_id: String = r.try_get("run_id").map_err(db_err)?;
            let attempt: i64 = r.try_get("attempt").map_err(db_err)?;
            let agent_id: String = r.try_get("agent_id").map_err(db_err)?;
            out.entry((run_id, attempt)).or_default().push(agent_id);
        }
        Ok(out)
    }

    pub async fn working_agents(
        &self,
        conn: &mut SqliteConnection,
        now_unix: f64,
    ) -> Result<HashMap<String, Option<WorkingAgent>>> {
        let tables = self.existing_tables(conn).await?;
        let mut sessions: Vec<(String, String, String, String)> = Vec::new();
        if tables.contains("coding_sessions") {
            let rows = sqlx::query(
                "SELECT r.id, s.agent_id, s.session \
                 FROM runs r JOIN coding_sessions s ON s.run_id = r.id AND s.attempt = r.attempt \
                 WHERE r.stage = 'coding' AND r.cancel = 0 AND s.agent_id IS NOT NULL AND s.deadline > ?",
            )
            .bind(now_unix)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for r in rows {
                sessions.push((
                    r.try_get(0).map_err(db_err)?,
                    r.try_get(1).map_err(db_err)?,
                    r.try_get(2).map_err(db_err)?,
                    "implement".to_owned(),
                ));
            }
        }
        if tables.contains("rounds") && tables.contains("review_handles") {
            let rows = sqlx::query(
                "SELECT r.id, h.agent_id, h.session, json_extract(q.detail, '$.role') \
                 FROM runs r \
                 JOIN rounds q ON q.run_id = r.id AND q.attempt = r.attempt AND q.head = r.head \
                 JOIN review_handles h ON h.round_id = q.id \
                 WHERE r.stage = 'reviewing' AND r.cancel = 0 AND q.kind = 'review' \
                   AND q.outcome IS NULL AND h.agent_id IS NOT NULL AND h.reply IS NULL AND h.deadline > ?",
            )
            .bind(now_unix)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for r in rows {
                let role: Option<String> = r.try_get(3).map_err(db_err)?;
                if let Some(role) = role {
                    sessions.push((
                        r.try_get(0).map_err(db_err)?,
                        r.try_get(1).map_err(db_err)?,
                        r.try_get(2).map_err(db_err)?,
                        role,
                    ));
                }
            }
        }
        let mut workers: HashMap<String, Option<WorkingAgent>> = HashMap::new();
        for (run_id, agent_id, session, role) in sessions {
            if matches!(
                role.as_str(),
                "implement" | "review" | "second-review" | "tie-breaker"
            ) {
                if workers.contains_key(&run_id) {
                    workers.insert(run_id, None);
                } else {
                    workers.insert(
                        run_id.clone(),
                        Some(WorkingAgent {
                            run_id,
                            agent_id,
                            session,
                            role,
                        }),
                    );
                }
            }
        }
        Ok(workers)
    }

    // --- Shared capacity counts (`flow_map.py::shared`) ---

    pub async fn count_runs_in_stage(
        &self,
        conn: &mut SqliteConnection,
        stage: &str,
    ) -> Result<u64> {
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM runs WHERE stage = ?")
            .bind(stage)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(count.max(0) as u64)
    }

    pub async fn count_pending_coder_cleanup(&self, conn: &mut SqliteConnection) -> Result<u64> {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pending_coder_cleanup p \
             WHERE NOT EXISTS (SELECT 1 FROM released_coder_slots r WHERE r.session = p.session)",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(count.max(0) as u64)
    }

    pub async fn checking_runs(&self, conn: &mut SqliteConnection) -> Result<Vec<CheckingRun>> {
        let rows = sqlx::query(
            "SELECT id, identifier, target_id, stage_id FROM runs \
             WHERE stage = 'checking' ORDER BY updated",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(CheckingRun {
                    run_id: r.try_get("id").map_err(db_err)?,
                    issue_ref: r.try_get("identifier").map_err(db_err)?,
                    target: r.try_get("target_id").map_err(db_err)?,
                    stage_id: r.try_get("stage_id").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn count_open_prs(&self, conn: &mut SqliteConnection) -> Result<u64> {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM runs WHERE stage IN \
             ('publishing', 'publication_retry', 'publication_attention', 'pr_open')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(count.max(0) as u64)
    }

    pub async fn count_starts_on_day(
        &self,
        conn: &mut SqliteConnection,
        day_iso: &str,
    ) -> Result<u64> {
        let pattern = format!("{day_iso}%");
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM starts WHERE started LIKE ?")
            .bind(pattern)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
        Ok(count.max(0) as u64)
    }

    // --- Delivery ledger (`delivery_times.py::read_ledger` & `rollout_receipts.py::scoped`) ---

    pub async fn runs_for_issue_refs(
        &self,
        conn: &mut SqliteConnection,
        refs: &[String],
    ) -> Result<Vec<RunRow>> {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let refs_json = serde_json::to_string(refs).unwrap();
        let rows = sqlx::query(concat!(
            "SELECT ",
            run_columns!(),
            " FROM runs WHERE identifier IN (SELECT value FROM json_each(?)) ORDER BY rowid"
        ))
        .bind(refs_json)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.iter().map(Self::decode_run_row).collect()
    }

    pub async fn published_pr_times_for_runs(
        &self,
        conn: &mut SqliteConnection,
        run_ids: &[String],
    ) -> Result<Vec<PublishedPrTime>> {
        if run_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids_json = serde_json::to_string(run_ids).unwrap();
        let rows = sqlx::query(
            "SELECT run_id, attempt, created_at FROM published_pr_times \
             WHERE run_id IN (SELECT value FROM json_each(?)) ORDER BY rowid",
        )
        .bind(ids_json)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(PublishedPrTime {
                    run_id: r.try_get("run_id").map_err(db_err)?,
                    attempt: r.try_get("attempt").map_err(db_err)?,
                    created_at: r.try_get("created_at").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn delivery_deployments_for_runs(
        &self,
        conn: &mut SqliteConnection,
        run_ids: &[String],
    ) -> Result<Vec<DeliveryDeploymentRow>> {
        if run_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids_json = serde_json::to_string(run_ids).unwrap();
        let rows = sqlx::query(
            "SELECT run_id, attempt, target, revision, environment, observed_at \
             FROM delivery_deployments \
             WHERE run_id IN (SELECT value FROM json_each(?)) ORDER BY rowid",
        )
        .bind(ids_json)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(DeliveryDeploymentRow {
                    run_id: r.try_get("run_id").map_err(db_err)?,
                    attempt: r.try_get("attempt").map_err(db_err)?,
                    target: r.try_get("target").map_err(db_err)?,
                    revision: r.try_get("revision").map_err(db_err)?,
                    environment: r.try_get("environment").map_err(db_err)?,
                    observed_at: r.try_get("observed_at").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn imported_prs_for_refs(
        &self,
        conn: &mut SqliteConnection,
        refs: &[String],
    ) -> Result<Vec<ImportedPrRow>> {
        let tables = self.existing_tables(conn).await?;
        if refs.is_empty() || !tables.contains("order_up_delivery_prs") {
            return Ok(Vec::new());
        }
        let refs_json = serde_json::to_string(refs).unwrap();
        let rows = sqlx::query(
            "SELECT issue_ref, repository, number, opened_at, merged_at, closed_at, url, observed_at \
             FROM order_up_delivery_prs WHERE issue_ref IN (SELECT value FROM json_each(?)) ORDER BY rowid",
        )
        .bind(refs_json)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                Ok(ImportedPrRow {
                    issue_ref: r.try_get("issue_ref").map_err(db_err)?,
                    repository: r.try_get("repository").map_err(db_err)?,
                    number: r.try_get("number").map_err(db_err)?,
                    opened_at: r.try_get("opened_at").map_err(db_err)?,
                    merged_at: r.try_get("merged_at").map_err(db_err)?,
                    closed_at: r.try_get("closed_at").map_err(db_err)?,
                    url: r.try_get("url").map_err(db_err)?,
                    observed_at: r.try_get("observed_at").map_err(db_err)?,
                })
            })
            .collect()
    }

    pub async fn scoped_rollouts(
        &self,
        conn: &mut SqliteConnection,
        runs: &[RunRow],
        events: &[DeliveryEventRow],
        urls: &BTreeSet<String>,
    ) -> Result<Vec<ScopedRollout>> {
        let tables = self.existing_tables(conn).await?;
        if !tables.contains("delivery_rollouts") || !tables.contains("delivery_rollout_prs") {
            return Ok(Vec::new());
        }

        type RolloutKey = (String, String, String, String, String, String, i64);
        struct Accum {
            environment: String,
            app: String,
            revision: String,
            repository: String,
            source: String,
            observed: f64,
            started: Option<f64>,
            finished: Option<f64>,
            duration: Option<f64>,
            links: BTreeSet<String>,
            attempts: BTreeSet<RolloutAttemptRef>,
        }
        let mut matches: BTreeMap<RolloutKey, Accum> = BTreeMap::new();

        let record_row = |r: &sqlx::sqlite::SqliteRow,
                          matches: &mut BTreeMap<RolloutKey, Accum>|
         -> Result<RolloutKey> {
            let source: String = r.try_get("source").map_err(db_err)?;
            let app: String = r.try_get("app").map_err(db_err)?;
            let target: String = r.try_get("target").map_err(db_err)?;
            let repository: String = r.try_get("repository").map_err(db_err)?;
            let environment: String = r.try_get("environment").map_err(db_err)?;
            let revision: String = r.try_get("revision").map_err(db_err)?;
            let sample_key: f64 = r.try_get("sample_key").map_err(db_err)?;
            let key = (
                source.clone(),
                app.clone(),
                target,
                repository.clone(),
                environment.clone(),
                revision.clone(),
                sample_key.to_bits() as i64,
            );
            if !matches.contains_key(&key) {
                matches.insert(
                    key.clone(),
                    Accum {
                        environment,
                        app,
                        revision,
                        repository,
                        source,
                        observed: r.try_get("observed").map_err(db_err)?,
                        started: r.try_get("started").map_err(db_err)?,
                        finished: r.try_get("finished").map_err(db_err)?,
                        duration: r.try_get("duration").map_err(db_err)?,
                        links: BTreeSet::new(),
                        attempts: BTreeSet::new(),
                    },
                );
            }
            Ok(key)
        };

        for url in urls {
            let rows = sqlx::query(
                "SELECT r.source, r.app, r.target, r.repository, r.environment, r.revision, \
                        r.sample_key, r.started, r.finished, r.duration, r.observed \
                 FROM delivery_rollouts r \
                 JOIN delivery_rollout_prs p USING(repository, revision) \
                 WHERE p.url = ?",
            )
            .bind(url)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
            for r in rows {
                let key = record_row(&r, &mut matches)?;
                matches.get_mut(&key).unwrap().links.insert(url.clone());
            }
        }

        let by_id: HashMap<&str, &RunRow> = runs.iter().map(|r| (r.id.as_str(), r)).collect();
        let mut identities: BTreeSet<(String, i64, String)> = BTreeSet::new();
        for r in runs {
            if let Some(ref head) = r.head {
                if is_hex_sha40(head) {
                    identities.insert((r.id.clone(), r.attempt, head.clone()));
                }
            }
        }
        for e in events {
            if let Some(ref head) = e.head {
                if is_hex_sha40(head) {
                    identities.insert((e.run_id.clone(), e.attempt, head.clone()));
                }
            }
        }
        for (rid, attempt, head) in identities {
            if let Some(run) = by_id.get(rid.as_str()) {
                if !run.profile_hash.is_empty() {
                    let rows = sqlx::query(
                        "SELECT source, app, target, repository, environment, revision, \
                                sample_key, started, finished, duration, observed \
                         FROM delivery_rollouts \
                         WHERE target = ? AND profile_hash = ? AND revision = ?",
                    )
                    .bind(&run.target_id)
                    .bind(&run.profile_hash)
                    .bind(&head)
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(db_err)?;
                    for r in rows {
                        let key = record_row(&r, &mut matches)?;
                        matches
                            .get_mut(&key)
                            .unwrap()
                            .attempts
                            .insert(RolloutAttemptRef {
                                run: rid.clone(),
                                attempt,
                            });
                    }
                }
            }
        }

        let measured: HashSet<(String, String, String, String, String, String)> = matches
            .iter()
            .filter(|(_, acc)| acc.started.is_some())
            .map(|(k, _)| {
                (
                    k.0.clone(),
                    k.1.clone(),
                    k.2.clone(),
                    k.3.clone(),
                    k.4.clone(),
                    k.5.clone(),
                )
            })
            .collect();

        let out = matches
            .into_iter()
            .filter(|(k, acc)| {
                acc.started.is_some()
                    || !measured.contains(&(
                        k.0.clone(),
                        k.1.clone(),
                        k.2.clone(),
                        k.3.clone(),
                        k.4.clone(),
                        k.5.clone(),
                    ))
            })
            .map(|(_, acc)| ScopedRollout {
                environment: acc.environment,
                app: acc.app,
                revision: acc.revision,
                repository: acc.repository,
                source: acc.source,
                observed: acc.observed,
                started: acc.started,
                completed: acc.finished,
                seconds: acc.duration,
                links: acc.links.into_iter().collect(),
                attempts: acc.attempts.into_iter().collect(),
            })
            .collect();
        Ok(out)
    }

    /// Reads all tables required for the Prometheus textfile metrics exporter inside
    /// a single caller-managed read snapshot (`BEGIN` / `ROLLBACK`).
    pub async fn metrics_snapshot_data(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<MetricsSnapshotData> {
        let assignment_models = sqlx::query("SELECT provider, model FROM assignment_models")
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
            .into_iter()
            .map(|r| Ok((r.try_get("provider")?, r.try_get("model")?)))
            .collect::<std::result::Result<Vec<(String, String)>, sqlx::Error>>()
            .map_err(db_err)?;

        let runs = sqlx::query("SELECT id, target_id, stage_id, stage, cancel FROM runs")
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
            .into_iter()
            .map(|r| {
                Ok(MetricsRunRow {
                    id: r.try_get("id")?,
                    target_id: r.try_get("target_id")?,
                    stage_id: r.try_get("stage_id")?,
                    stage: r.try_get("stage")?,
                    cancel: r.try_get("cancel")?,
                })
            })
            .collect::<std::result::Result<Vec<_>, sqlx::Error>>()
            .map_err(db_err)?;

        let transitions = sqlx::query("SELECT run_id, attempt, stage, stamp FROM run_transitions")
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
            .into_iter()
            .map(|r| {
                Ok(MetricsTransitionRow {
                    run_id: r.try_get("run_id")?,
                    attempt: r.try_get("attempt")?,
                    stage: r.try_get("stage")?,
                    stamp: r.try_get("stamp")?,
                })
            })
            .collect::<std::result::Result<Vec<_>, sqlx::Error>>()
            .map_err(db_err)?;

        let published_pr_times =
            sqlx::query("SELECT run_id, attempt, created_at FROM published_pr_times")
                .fetch_all(&mut *conn)
                .await
                .map_err(db_err)?
                .into_iter()
                .map(|r| {
                    Ok(MetricsPublishedPrRow {
                        run_id: r.try_get("run_id")?,
                        attempt: r.try_get("attempt")?,
                        created_at: r.try_get("created_at")?,
                    })
                })
                .collect::<std::result::Result<Vec<_>, sqlx::Error>>()
                .map_err(db_err)?;

        // A read-only dashboard can precede the controller's review migration.
        // Preserve historical verdicts even when attribution is unavailable.
        let has_publications: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='view' AND name='review_publications')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        let rounds = sqlx::query(if has_publications {
            "SELECT r.run_id, r.attempt, r.round, r.kind, r.outcome, r.reviewer_provider, r.detail,
                p.review_id IS NOT NULL AS published,
                (SELECT group_concat(signal) FROM review_escapes e WHERE e.review_id=r.id) signals
             FROM rounds r LEFT JOIN review_publications p ON p.review_id=r.id"
        } else {
            "SELECT run_id, attempt, round, kind, outcome, reviewer_provider, detail,
                    0 AS published, NULL AS signals FROM rounds"
        })
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?
        .into_iter()
        .map(|r| {
            Ok(MetricsRoundRow {
                published: r.try_get("published")?,
                signals: r.try_get("signals")?,
                run_id: r.try_get("run_id")?,
                attempt: r.try_get("attempt")?,
                round: r.try_get("round")?,
                kind: r.try_get("kind")?,
                outcome: r.try_get("outcome")?,
                reviewer_provider: r.try_get("reviewer_provider")?,
                detail: r.try_get("detail")?,
            })
        })
        .collect::<std::result::Result<Vec<_>, sqlx::Error>>()
        .map_err(db_err)?;

        let first_quick_seconds = sqlx::query(
            "SELECT r.target_id, (julianday(v.finished) - julianday(t.stamp)) * 86400.0 AS secs
             FROM first_quick_results v
             JOIN runs r ON r.id = v.run_id
             JOIN run_transitions t ON t.run_id = v.run_id AND t.attempt = v.attempt AND t.stage = 'preparing'",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?
        .into_iter()
        .filter_map(|r| {
            let target: String = r.try_get("target_id").ok()?;
            let secs: Option<f64> = r.try_get("secs").ok()?;
            secs.filter(|v| v.is_finite() && *v >= 0.0)
                .map(|s| (target, s))
        })
        .collect();

        let execution_hold = self
            .setting_raw(conn, order_up_core::settings::EXECUTION_HOLD.as_str())
            .await?
            .and_then(|raw| {
                serde_json::from_str::<order_up_core::settings::ExecutionHoldSetting>(&raw).ok()
            });
        let paseo_release = self
            .setting_raw(conn, order_up_core::settings::PASEO_RELEASE.as_str())
            .await?
            .and_then(|raw| {
                serde_json::from_str::<order_up_core::settings::PaseoReleaseSetting>(&raw).ok()
            });
        let worktree_hygiene = self
            .setting_raw(conn, "worktree_hygiene_state")
            .await?
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
        let nightly_sweep = self
            .setting_raw(conn, order_up_core::nightly::NIGHTLY_SWEEP_SETTING_KEY)
            .await?
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
        let work_lessons = self.metrics_work_lessons(conn).await?;
        let session_usage = self.metrics_session_usage(conn).await?;
        let efficiency_ratings = self.metrics_efficiency_ratings(conn).await?;
        let phase_telemetry = self.metrics_phase_telemetry(conn).await?;

        Ok(MetricsSnapshotData {
            assignment_models,
            runs,
            transitions,
            published_pr_times,
            rounds,
            first_quick_seconds,
            execution_hold,
            paseo_release,
            worktree_hygiene,
            nightly_sweep,
            work_lessons,
            session_usage,
            efficiency_ratings,
            phase_telemetry,
        })
    }

    /// Reads one committed durable operation receipt from `write_operation_receipts`
    /// if the table exists (returns `None` on pre-0002 databases or unknown IDs).
    pub async fn durable_receipt(
        &self,
        conn: &mut SqliteConnection,
        operation_id: &str,
        queue: &str,
    ) -> Result<Option<(String, Option<String>)>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'write_operation_receipts')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(None);
        }
        let row = sqlx::query(
            "SELECT state, error_code FROM write_operation_receipts WHERE operation_id = ? AND queue = ?",
        )
        .bind(operation_id)
        .bind(queue)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        row.map(|r| {
            Ok((
                r.try_get("state").map_err(db_err)?,
                r.try_get("error_code").map_err(db_err)?,
            ))
        })
        .transpose()
    }

    /// Reads recent rows from `test_outcomes` (returns empty on pre-0004 databases).
    pub async fn recent_test_outcomes(
        &self,
        conn: &mut SqliteConnection,
        repo: Option<&str>,
        since_iso: &str,
        limit: i64,
    ) -> Result<Vec<order_up_core::test_health::TestOutcomeObservation>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'test_outcomes')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(Vec::new());
        }
        let rows = if let Some(repo_filter) = repo.map(str::trim).filter(|s| !s.is_empty()) {
            sqlx::query(
                "SELECT repository, test_name, source, outcome, head, branch, run_id, detail_url, observed_at
                 FROM test_outcomes
                 WHERE lower(repository) = lower(?) AND observed_at >= ?
                 ORDER BY observed_at DESC
                 LIMIT ?",
            )
            .bind(repo_filter)
            .bind(since_iso)
            .bind(limit.clamp(1, 5000))
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query(
                "SELECT repository, test_name, source, outcome, head, branch, run_id, detail_url, observed_at
                 FROM test_outcomes
                 WHERE observed_at >= ?
                 ORDER BY observed_at DESC
                 LIMIT ?",
            )
            .bind(since_iso)
            .bind(limit.clamp(1, 5000))
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
        };
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let outcome_raw: String = r.try_get("outcome").map_err(db_err)?;
            let outcome = TestOutcome::parse(&outcome_raw).ok_or_else(|| {
                OrderUpError::InvalidData(format!("Unknown stored test outcome: {outcome_raw}"))
            })?;
            out.push(order_up_core::test_health::TestOutcomeObservation {
                repository: r.try_get("repository").map_err(db_err)?,
                test_name: r.try_get("test_name").map_err(db_err)?,
                source: r.try_get("source").map_err(db_err)?,
                outcome,
                head: r.try_get("head").map_err(db_err)?,
                branch: r.try_get("branch").map_err(db_err)?,
                run_id: r.try_get("run_id").map_err(db_err)?,
                detail_url: r.try_get("detail_url").map_err(db_err)?,
                observed_at: r.try_get("observed_at").map_err(db_err)?,
            });
        }
        Ok(out)
    }

    /// Reads recorded flaky-test proposals (`pr_flake_proposals`) keyed by `(repo_lower, test_name) -> issue_ref`.
    pub async fn open_flake_proposals(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<std::collections::BTreeMap<(String, String), String>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'pr_flake_proposals')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(std::collections::BTreeMap::new());
        }
        let rows = sqlx::query(
            "SELECT source, proposal, issue FROM pr_flake_proposals WHERE issue IS NOT NULL AND issue != ''",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut map = std::collections::BTreeMap::new();
        for r in rows {
            let proposal_raw: String = r.try_get("proposal").map_err(db_err)?;
            let issue: String = r.try_get("issue").map_err(db_err)?;
            if let Ok(val) = serde_json::from_str::<Value>(&proposal_raw) {
                if let (Some(repo), Some(test)) = (
                    val.get("repository").and_then(Value::as_str),
                    val.get("test").and_then(Value::as_str),
                ) {
                    map.insert((repo.to_ascii_lowercase(), test.to_owned()), issue);
                }
            }
        }
        Ok(map)
    }

    /// Reads entries from `land_queue` with optional filters (returns empty on pre-0005 databases).
    pub async fn list_land_queue(
        &self,
        conn: &mut SqliteConnection,
        repo: Option<&str>,
        pr_number: Option<u64>,
        branch: Option<&str>,
        active_only: bool,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::LandQueueEntry>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'land_queue')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(Vec::new());
        }
        let repo_f = repo.map(str::trim).filter(|s| !s.is_empty());
        let branch_f = branch.map(str::trim).filter(|s| !s.is_empty());
        let active_flag = if active_only { 1i64 } else { 0i64 };
        let rows = sqlx::query(
            "SELECT id, repository, target_id, pr_number, pr_url, branch, base_branch,
                    queued_head, rebased_head, patch_id, run_id, state, reason,
                    failing_checks, failure_card, batch_id, queued_by, queued_at, updated_at,
                    depends_on_pr, stack_base
             FROM land_queue
             WHERE (? IS NULL OR lower(repository) = lower(?))
               AND (? IS NULL OR pr_number = ?)
               AND (? IS NULL OR branch = ?)
               AND (? = 0 OR state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked'))
             ORDER BY
               CASE WHEN state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked') THEN 0 ELSE 1 END ASC,
               id DESC
             LIMIT ?",
        )
        .bind(repo_f)
        .bind(repo_f)
        .bind(pr_number.map(|n| n as i64))
        .bind(pr_number.map(|n| n as i64))
        .bind(branch_f)
        .bind(branch_f)
        .bind(active_flag)
        .bind(limit.clamp(1, 500))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(rows
            .iter()
            .map(crate::controller_store::land_queue_from_row)
            .collect())
    }

    /// Returns `true` if `run_id` ever entered `needs_you` or its `order_id` has
    /// any human `order_amendments` row.
    pub async fn run_had_human_intervention(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        order_id: Option<&str>,
    ) -> Result<bool> {
        let had_needs_you: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM run_transitions WHERE run_id = ? AND stage = 'needs_you')",
        )
        .bind(run_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if had_needs_you {
            return Ok(true);
        }
        if let Some(oid) = order_id.map(str::trim).filter(|s| !s.is_empty()) {
            let has_amendments_table: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'order_amendments')",
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
            if has_amendments_table {
                let had_amendment: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM order_amendments WHERE order_id = ?)",
                )
                .bind(oid)
                .fetch_one(&mut *conn)
                .await
                .map_err(db_err)?;
                if had_amendment {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Counts `land_queue` rows for `repository` that reached `state = 'merged'` at or after `since`.
    pub async fn count_recent_land_merges(
        &self,
        conn: &mut SqliteConnection,
        repository: &str,
        since: time::OffsetDateTime,
    ) -> Result<usize> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'land_queue')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(0);
        }
        let stamps: Vec<String> = sqlx::query_scalar(
            "SELECT updated_at FROM land_queue
             WHERE lower(repository) = lower(?) AND state = 'merged'",
        )
        .bind(repository)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let count = stamps
            .iter()
            .filter(|raw| {
                time::OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339)
                    .is_ok_and(|ts| ts >= since)
            })
            .count();
        Ok(count)
    }

    /// Reads speculative lane rows from `land_speculative_lanes` with optional filters
    /// (returns empty on pre-0006 databases).
    pub async fn list_speculative_lanes(
        &self,
        conn: &mut SqliteConnection,
        repo: Option<&str>,
        train_id: Option<&str>,
        active_only: bool,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::SpeculativeLaneRecord>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'land_speculative_lanes')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(Vec::new());
        }
        let repo_f = repo.map(str::trim).filter(|s| !s.is_empty());
        let train_f = train_id.map(str::trim).filter(|s| !s.is_empty());
        let active_flag = if active_only { 1i64 } else { 0i64 };
        let rows = sqlx::query(
            "SELECT id, train_id, entry_id, repository, pr_number, lane_index, base_sha,
                    queued_head, speculative_head, speculative_tree, policy_hash,
                    predecessor_entry_ids, state, detail, created_at, updated_at
             FROM land_speculative_lanes
             WHERE (? IS NULL OR lower(repository) = lower(?))
               AND (? IS NULL OR train_id = ?)
               AND (? = 0 OR state IN ('verifying', 'passed'))
             ORDER BY
               CASE WHEN state IN ('verifying', 'passed') THEN 0 ELSE 1 END ASC,
               id DESC
             LIMIT ?",
        )
        .bind(repo_f)
        .bind(repo_f)
        .bind(train_f)
        .bind(train_f)
        .bind(active_flag)
        .bind(limit.clamp(1, 200))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(rows
            .iter()
            .map(crate::controller_store::speculative_lane_from_row)
            .collect())
    }

    /// Reads trusted verification receipts from `verification_receipts` with optional filters
    /// (returns empty on pre-0011 databases).
    pub async fn list_verification_receipts(
        &self,
        conn: &mut SqliteConnection,
        repo: Option<&str>,
        tree_sha: Option<&str>,
        pr_number: Option<u64>,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::VerificationReceipt>> {
        let has_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'verification_receipts')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if !has_table {
            return Ok(Vec::new());
        }
        let repo_f = repo.map(str::trim).filter(|s| !s.is_empty());
        let tree_f = tree_sha.map(str::trim).filter(|s| !s.is_empty());
        let pr_f = pr_number.map(|n| n as i64);
        let rows = sqlx::query(
            "SELECT id, target_id, repository, base_sha, commit_sha, tree_sha, policy_hash,
                    profile_hash, tier, source, patch_id, changed_paths_json, passed_stages_json,
                    scope_json, run_id, pr_number, verified_at
             FROM verification_receipts
             WHERE (? IS NULL OR lower(repository) = lower(?))
               AND (? IS NULL OR tree_sha = ?)
               AND (? IS NULL OR pr_number = ?)
             ORDER BY id DESC
             LIMIT ?",
        )
        .bind(repo_f)
        .bind(repo_f)
        .bind(tree_f)
        .bind(tree_f)
        .bind(pr_f)
        .bind(pr_f)
        .bind(limit.clamp(1, 200))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        rows.iter()
            .map(crate::controller_store::verification_receipt_from_row)
            .collect()
    }

    /// Reads the persisted fleet-wide scheduled nightly sweep state from `settings`
    /// (returns an empty default when absent).
    pub async fn nightly_sweep_state(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<order_up_core::nightly::NightlySweepState> {
        let raw = self
            .setting_raw(conn, order_up_core::nightly::NIGHTLY_SWEEP_SETTING_KEY)
            .await?
            .and_then(|s| serde_json::from_str::<Value>(&s).ok());
        Ok(order_up_core::nightly::NightlySweepState::from_setting(raw))
    }

    /// Reads the persisted fleet-wide scheduled dreams sweep state from `settings`
    /// (returns an empty default when absent).
    pub async fn dreams_sweep_state(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<order_up_core::dreams::DreamsSweepState> {
        let raw = self
            .setting_raw(conn, order_up_core::dreams::DREAMS_SWEEP_SETTING_KEY)
            .await?
            .and_then(|s| serde_json::from_str::<Value>(&s).ok());
        Ok(order_up_core::dreams::DreamsSweepState::from_setting(raw))
    }

    async fn has_phase_telemetry_table(&self, conn: &mut SqliteConnection) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'verification_phase_telemetry')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)
    }

    /// Reads per-phase verification durations and skipped-phase rows
    /// (`0014_compatible_phase_telemetry`; returns empty on pre-0014 databases).
    pub async fn list_phase_telemetry(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
        run_id: Option<&str>,
        pr_number: Option<u64>,
        limit: i64,
    ) -> Result<Vec<order_up_core::land_queue::PhaseTelemetryRecord>> {
        if !self.has_phase_telemetry_table(conn).await? {
            return Ok(Vec::new());
        }
        let target_f = target_id.map(str::trim).filter(|s| !s.is_empty());
        let run_f = run_id.map(str::trim).filter(|s| !s.is_empty());
        let pr_f = pr_number.map(|n| n as i64);
        let rows = sqlx::query(
            "SELECT id, target_id, repository, source, tier, stage_key, phase_name,
                    outcome, duration_ms, skip_reason, run_id, pr_number, head_sha, recorded_at
             FROM verification_phase_telemetry
             WHERE (? IS NULL OR target_id = ?)
               AND (? IS NULL OR run_id = ?)
               AND (? IS NULL OR pr_number = ?)
             ORDER BY id DESC
             LIMIT ?",
        )
        .bind(target_f)
        .bind(target_f)
        .bind(run_f)
        .bind(run_f)
        .bind(pr_f)
        .bind(pr_f)
        .bind(limit.clamp(1, 500))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        rows.iter()
            .map(|r| {
                let source_raw: String = r.try_get("source").map_err(db_err)?;
                let source = order_up_core::land_queue::PhaseTelemetrySource::parse(&source_raw)
                    .ok_or_else(|| {
                        OrderUpError::InvalidData(format!(
                            "unknown verification_phase_telemetry.source `{source_raw}`"
                        ))
                    })?;
                let outcome_raw: String = r.try_get("outcome").map_err(db_err)?;
                let outcome = order_up_core::land_queue::PhaseTelemetryOutcome::parse(&outcome_raw)
                    .ok_or_else(|| {
                        OrderUpError::InvalidData(format!(
                            "unknown verification_phase_telemetry.outcome `{outcome_raw}`"
                        ))
                    })?;
                let duration_raw: i64 = r.try_get("duration_ms").map_err(db_err)?;
                let pr_num: Option<i64> = r.try_get("pr_number").map_err(db_err)?;
                Ok(order_up_core::land_queue::PhaseTelemetryRecord {
                    id: r.try_get("id").map_err(db_err)?,
                    target_id: r.try_get("target_id").map_err(db_err)?,
                    repository: r.try_get("repository").map_err(db_err)?,
                    source,
                    tier: r.try_get("tier").map_err(db_err)?,
                    stage_key: r.try_get("stage_key").map_err(db_err)?,
                    phase_name: r.try_get("phase_name").map_err(db_err)?,
                    outcome,
                    duration_ms: duration_raw.max(0) as u64,
                    skip_reason: r.try_get("skip_reason").map_err(db_err)?,
                    run_id: r.try_get("run_id").map_err(db_err)?,
                    pr_number: pr_num.and_then(|n| (n > 0).then_some(n as u64)),
                    head_sha: r.try_get("head_sha").map_err(db_err)?,
                    recorded_at: r.try_get("recorded_at").map_err(db_err)?,
                })
            })
            .collect()
    }

    /// Aggregates phase telemetry counts and durations (`0014_compatible_phase_telemetry`;
    /// returns zeroed default on pre-0014 databases).
    pub async fn summarize_phase_telemetry(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
    ) -> Result<order_up_core::land_queue::PhaseTelemetrySummary> {
        if !self.has_phase_telemetry_table(conn).await? {
            return Ok(order_up_core::land_queue::PhaseTelemetrySummary::default());
        }
        let target_f = target_id.map(str::trim).filter(|s| !s.is_empty());
        let row = sqlx::query(
            "SELECT
                COUNT(*) AS recorded_phases,
                COALESCE(SUM(CASE WHEN outcome = 'passed' THEN 1 ELSE 0 END), 0) AS passed_phases,
                COALESCE(SUM(CASE WHEN outcome = 'failed' THEN 1 ELSE 0 END), 0) AS failed_phases,
                COALESCE(SUM(CASE WHEN outcome = 'skipped' THEN 1 ELSE 0 END), 0) AS skipped_phases,
                COALESCE(SUM(CASE WHEN outcome IN ('passed', 'failed') THEN duration_ms ELSE 0 END), 0) AS total_duration_ms
             FROM verification_phase_telemetry
             WHERE (? IS NULL OR target_id = ?)",
        )
        .bind(target_f)
        .bind(target_f)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;

        Ok(order_up_core::land_queue::PhaseTelemetrySummary {
            recorded_phases: row
                .try_get::<i64, _>("recorded_phases")
                .map_err(db_err)?
                .max(0) as u64,
            passed_phases: row
                .try_get::<i64, _>("passed_phases")
                .map_err(db_err)?
                .max(0) as u64,
            failed_phases: row
                .try_get::<i64, _>("failed_phases")
                .map_err(db_err)?
                .max(0) as u64,
            skipped_phases: row
                .try_get::<i64, _>("skipped_phases")
                .map_err(db_err)?
                .max(0) as u64,
            total_duration_ms: row
                .try_get::<i64, _>("total_duration_ms")
                .map_err(db_err)?
                .max(0) as u64,
        })
    }

    async fn metrics_phase_telemetry(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Vec<MetricsPhaseTelemetryRow>> {
        if !self.has_phase_telemetry_table(conn).await? {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT
                target_id,
                stage_key,
                phase_name,
                COALESCE(SUM(CASE WHEN outcome IN ('passed', 'failed') THEN duration_ms ELSE 0 END), 0) AS duration_ms_sum,
                COALESCE(SUM(CASE WHEN outcome IN ('passed', 'failed') THEN 1 ELSE 0 END), 0) AS executed_count,
                COALESCE(SUM(CASE WHEN outcome = 'skipped' THEN 1 ELSE 0 END), 0) AS skipped_count
             FROM verification_phase_telemetry
             GROUP BY target_id, stage_key, phase_name
             ORDER BY target_id, stage_key, phase_name
             LIMIT 2000",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        rows.into_iter()
            .map(|r| {
                Ok(MetricsPhaseTelemetryRow {
                    target_id: r.try_get("target_id").map_err(db_err)?,
                    stage_key: r.try_get("stage_key").map_err(db_err)?,
                    phase_name: r.try_get("phase_name").map_err(db_err)?,
                    duration_ms_sum: r
                        .try_get::<i64, _>("duration_ms_sum")
                        .map_err(db_err)?
                        .max(0) as u64,
                    executed_count: r
                        .try_get::<i64, _>("executed_count")
                        .map_err(db_err)?
                        .max(0) as u64,
                    skipped_count: r.try_get::<i64, _>("skipped_count").map_err(db_err)?.max(0)
                        as u64,
                })
            })
            .collect()
    }

    async fn has_work_lessons_table(&self, conn: &mut SqliteConnection) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'work_lessons')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)
    }

    /// Reads structured work lessons from `work_lessons` with optional target and
    /// unconsolidated filters (returns empty on pre-0007 databases).
    pub async fn list_work_lessons(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
        unconsolidated_only: bool,
        limit: i64,
    ) -> Result<Vec<WorkLesson>> {
        if !self.has_work_lessons_table(conn).await? {
            return Ok(Vec::new());
        }
        let target_f = target_id.map(str::trim).filter(|s| !s.is_empty());
        let unconsolidated_flag = if unconsolidated_only { 1i64 } else { 0i64 };
        let rows = sqlx::query(
            "SELECT *
             FROM work_lessons
             WHERE (? IS NULL OR target_id = ?)
               AND (? = 0 OR consolidated_at IS NULL)
             ORDER BY created_at DESC, id DESC
             LIMIT ?",
        )
        .bind(target_f)
        .bind(target_f)
        .bind(unconsolidated_flag)
        .bind(limit.clamp(1, 500))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(work_lesson_from_row(&r)?);
        }
        Ok(out)
    }

    /// Reads unconsolidated work lessons ordered by explicitness priority
    /// (`instructed` > `stated` > `observed` > `inferred`) and recency
    /// (`created_at DESC, id DESC`) so older explicit owner instructions are
    /// never evicted by SQL `LIMIT`.
    pub async fn list_work_lessons_for_consolidation(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<WorkLesson>> {
        self.reusable_work_lessons(
            conn,
            target_id,
            limit,
            time::OffsetDateTime::now_utc(),
            true,
            None,
        )
        .await
    }

    pub(crate) async fn reusable_work_lessons(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
        limit: i64,
        now: time::OffsetDateTime,
        consolidate: bool,
        area: Option<&str>,
    ) -> Result<Vec<WorkLesson>> {
        if !self.has_work_lessons_table(conn).await? {
            return Ok(Vec::new());
        }
        let target_f = target_id.map(str::trim).filter(|s| !s.is_empty());
        let as_of = Some(now.unix_timestamp());
        let rows = lesson_query!(
            as_of,
            area,
            "SELECT *
             FROM lesson_source
             WHERE (? IS NULL OR target_id = ?)
               AND (? = 0 OR consolidated_at IS NULL)
             ORDER BY
               CASE WHEN ? THEN CASE explicitness
                 WHEN 'instructed' THEN 0
                 WHEN 'stated' THEN 1
                 WHEN 'observed' THEN 2
                 WHEN 'inferred' THEN 3
                 ELSE 4
               END ELSE 0 END ASC,
               created_at DESC,
               id DESC
             LIMIT ?"
        )
        .bind(target_f)
        .bind(target_f)
        .bind(consolidate)
        .bind(consolidate)
        .bind(limit.clamp(1, 500))
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(work_lesson_from_row(&r)?);
        }
        Ok(out)
    }

    /// Builds a bounded consolidation brief from unconsolidated work lessons
    /// using explicitness-first SQL ordering so `instructed`/`stated` guidance
    /// is prioritized before `LIMIT`.
    pub async fn build_consolidation_brief(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
        limit: i64,
    ) -> Result<ConsolidationBrief> {
        self.consolidation_brief_at(
            conn,
            target_id,
            limit,
            time::OffsetDateTime::now_utc(),
            None,
        )
        .await
    }

    pub(crate) async fn consolidation_brief_at(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
        limit: i64,
        now: time::OffsetDateTime,
        area: Option<&str>,
    ) -> Result<ConsolidationBrief> {
        let clamped = limit.clamp(1, 500);
        if area.is_some() {
            let has_area: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_lessons') WHERE name = 'area')",
            ).fetch_one(&mut *conn).await.map_err(db_err)?;
            if !has_area {
                return Ok(build_consolidation_brief(
                    target_id,
                    &WorkLessonSummary::default(),
                    &[],
                    clamped as usize,
                ));
            }
        }
        let summary = self
            .lesson_summary(conn, target_id, true, Some(now), area)
            .await?;
        let lessons = self
            .reusable_work_lessons(conn, target_id, clamped, now, true, area)
            .await?;
        Ok(build_consolidation_brief(
            target_id,
            &summary,
            &lessons,
            clamped as usize,
        ))
    }

    /// Aggregates repeat-violation counts, repeat rates, deterministic-check candidate
    /// counts, source-kind breakdowns, and top repeated rules from `work_lessons`
    /// (returns zeroed summary on pre-0007 databases).
    pub async fn summarize_work_lessons(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
        unconsolidated_only: bool,
    ) -> Result<WorkLessonSummary> {
        self.lesson_summary(conn, target_id, unconsolidated_only, None, None)
            .await
    }

    async fn lesson_summary(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
        unconsolidated_only: bool,
        at: Option<time::OffsetDateTime>,
        area: Option<&str>,
    ) -> Result<WorkLessonSummary> {
        let as_of = at.map(time::OffsetDateTime::unix_timestamp);
        if !self.has_work_lessons_table(conn).await? {
            return Ok(WorkLessonSummary::default());
        }
        let target_f = target_id.map(str::trim).filter(|s| !s.is_empty());
        let unconsolidated_flag = if unconsolidated_only { 1i64 } else { 0i64 };

        let row = lesson_query!(as_of, area, "SELECT
                COUNT(*) AS total_lessons,
                COALESCE(SUM(CASE WHEN consolidated_at IS NULL THEN 1 ELSE 0 END), 0) AS unconsolidated_lessons,
                COALESCE(SUM(CASE WHEN source_kind = 'review_finding' AND id NOT LIKE 'review-efficiency:%' THEN 1 ELSE 0 END), 0) AS review_findings,
                COALESCE(SUM(CASE WHEN repeat_violation != 0 THEN 1 ELSE 0 END), 0) AS repeat_violations,
                COALESCE(SUM(CASE WHEN source_kind = 'review_finding' AND id NOT LIKE 'review-efficiency:%' AND repeat_violation != 0 THEN 1 ELSE 0 END), 0) AS review_repeat_violations,
                COALESCE(SUM(CASE WHEN deterministic_check_candidate != 0 THEN 1 ELSE 0 END), 0) AS deterministic_check_candidates
             FROM lesson_source
             WHERE (? IS NULL OR target_id = ?)
               AND (? = 0 OR consolidated_at IS NULL)")
        .bind(target_f)
        .bind(target_f)
        .bind(unconsolidated_flag)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;

        let total_lessons = row
            .try_get::<i64, _>("total_lessons")
            .map_err(db_err)?
            .max(0) as u64;
        let unconsolidated_lessons = row
            .try_get::<i64, _>("unconsolidated_lessons")
            .map_err(db_err)?
            .max(0) as u64;
        let review_findings = row
            .try_get::<i64, _>("review_findings")
            .map_err(db_err)?
            .max(0) as u64;
        let repeat_violations = row
            .try_get::<i64, _>("repeat_violations")
            .map_err(db_err)?
            .max(0) as u64;
        let review_repeat_violations = row
            .try_get::<i64, _>("review_repeat_violations")
            .map_err(db_err)?
            .max(0) as u64;
        let deterministic_check_candidates = row
            .try_get::<i64, _>("deterministic_check_candidates")
            .map_err(db_err)?
            .max(0) as u64;

        let by_kind_rows = lesson_query!(
            as_of,
            area,
            "SELECT CASE
                        WHEN source_kind = 'review_finding' AND id LIKE 'review-efficiency:%'
                        THEN 'efficiency_review'
                        ELSE source_kind
                    END AS effective_source_kind,
                    COUNT(*) AS cnt
             FROM lesson_source
             WHERE (? IS NULL OR target_id = ?)
               AND (? = 0 OR consolidated_at IS NULL)
             GROUP BY effective_source_kind
             ORDER BY effective_source_kind ASC"
        )
        .bind(target_f)
        .bind(target_f)
        .bind(unconsolidated_flag)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut by_source_kind = BTreeMap::new();
        for r in by_kind_rows {
            let kind: String = r.try_get("effective_source_kind").map_err(db_err)?;
            let cnt = r.try_get::<i64, _>("cnt").map_err(db_err)?.max(0) as u64;
            by_source_kind.insert(kind, cnt);
        }

        let unconsolidated_target_rows = lesson_query!(
            as_of,
            area,
            "SELECT target_id, COUNT(*) AS cnt
             FROM lesson_source
             WHERE consolidated_at IS NULL
               AND target_id IS NOT NULL
               AND target_id != ''
               AND (? IS NULL OR target_id = ?)
             GROUP BY target_id
             ORDER BY cnt DESC, target_id ASC"
        )
        .bind(target_f)
        .bind(target_f)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut unconsolidated_by_target = BTreeMap::new();
        for r in unconsolidated_target_rows {
            let tid: String = r.try_get("target_id").map_err(db_err)?;
            let cnt = r.try_get::<i64, _>("cnt").map_err(db_err)?.max(0) as u64;
            if cnt > 0 {
                unconsolidated_by_target.insert(tid, cnt);
            }
        }

        let top_rule_rows = lesson_query!(
            as_of,
            area,
            "SELECT rule_ref, COUNT(*) AS cnt
             FROM lesson_source
             WHERE repeat_violation = 1
               AND rule_ref IS NOT NULL
               AND rule_ref != ''
               AND (? IS NULL OR target_id = ?)
               AND (? = 0 OR consolidated_at IS NULL)
             GROUP BY rule_ref
             ORDER BY cnt DESC, rule_ref ASC
             LIMIT 20"
        )
        .bind(target_f)
        .bind(target_f)
        .bind(unconsolidated_flag)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut top_repeated_rules = Vec::with_capacity(top_rule_rows.len());
        for r in top_rule_rows {
            top_repeated_rules.push(RepeatRuleStat {
                rule_ref: r.try_get("rule_ref").map_err(db_err)?,
                count: r.try_get::<i64, _>("cnt").map_err(db_err)?.max(0) as u64,
            });
        }

        let repeat_rate = if total_lessons == 0 {
            0.0
        } else {
            repeat_violations as f64 / total_lessons as f64
        };
        let review_repeat_rate = if review_findings == 0 {
            0.0
        } else {
            review_repeat_violations as f64 / review_findings as f64
        };

        Ok(WorkLessonSummary {
            total_lessons,
            unconsolidated_lessons,
            review_findings,
            repeat_violations,
            repeat_rate,
            review_repeat_violations,
            review_repeat_rate,
            deterministic_check_candidates,
            by_source_kind,
            unconsolidated_by_target,
            top_repeated_rules,
        })
    }

    async fn metrics_work_lessons(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Vec<MetricsWorkLessonRow>> {
        if !self.has_work_lessons_table(conn).await? {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT target_id,
                    CASE
                        WHEN source_kind = 'review_finding' AND id LIKE 'review-efficiency:%'
                        THEN 'efficiency_review'
                        ELSE source_kind
                    END AS effective_source_kind,
                    COUNT(*) AS total,
                    COALESCE(SUM(CASE WHEN repeat_violation != 0 THEN 1 ELSE 0 END), 0) AS repeat_violations,
                    COALESCE(SUM(CASE WHEN deterministic_check_candidate != 0 THEN 1 ELSE 0 END), 0) AS deterministic_check_candidates
             FROM work_lessons
             GROUP BY target_id, effective_source_kind
             ORDER BY target_id ASC, effective_source_kind ASC",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(MetricsWorkLessonRow {
                target_id: r.try_get("target_id").map_err(db_err)?,
                source_kind: r.try_get("effective_source_kind").map_err(db_err)?,
                total: r.try_get::<i64, _>("total").map_err(db_err)?.max(0) as u64,
                repeat_violations: r
                    .try_get::<i64, _>("repeat_violations")
                    .map_err(db_err)?
                    .max(0) as u64,
                deterministic_check_candidates: r
                    .try_get::<i64, _>("deterministic_check_candidates")
                    .map_err(db_err)?
                    .max(0) as u64,
            });
        }
        Ok(out)
    }

    async fn has_session_usage_table(&self, conn: &mut SqliteConnection) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'session_usage')",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)
    }

    /// Read the original session independently of the recent usage page.
    /// Only a successful lookup can establish that the row is absent.
    pub async fn session_usage_by_id(
        &self,
        conn: &mut SqliteConnection,
        id: &str,
    ) -> Result<Option<order_up_core::usage::SessionUsageRecord>> {
        let row = sqlx::query("SELECT * FROM session_usage WHERE id = ?")
            .bind(id)
            .fetch_optional(conn)
            .await
            .map_err(db_err)?;
        row.as_ref().map(session_usage_from_row).transpose()
    }

    /// Reads per-session usage rows from `session_usage` (empty on pre-0012 databases).
    pub async fn list_session_usage(
        &self,
        conn: &mut SqliteConnection,
        run_id: Option<&str>,
        attempt: Option<i64>,
        target_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<order_up_core::usage::SessionUsageRecord>> {
        if !self.has_session_usage_table(conn).await? {
            return Ok(Vec::new());
        }
        let clamped = limit.clamp(1, 500);
        let run_filter = run_id.map(str::trim).filter(|s| !s.is_empty());
        let target_filter = target_id.map(str::trim).filter(|s| !s.is_empty());
        let rows = sqlx::query(
            "SELECT id, target_id, run_id, attempt, role, provider, model,
                    input_tokens, output_tokens, cached_tokens, cache_write_tokens, total_tokens,
                    cost_usd, duration_secs, tool_calls, tool_errors, repeated_file_reads,
                    files_changed, insertions, deletions, efficiency_rating, efficiency_suggestions, created_at
             FROM session_usage
             WHERE (? IS NULL OR run_id = ?)
               AND (? IS NULL OR attempt = ?)
               AND (? IS NULL OR target_id = ?)
             ORDER BY created_at DESC, id DESC
             LIMIT ?",
        )
        .bind(run_filter)
        .bind(run_filter)
        .bind(attempt)
        .bind(attempt)
        .bind(target_filter)
        .bind(target_filter)
        .bind(clamped)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(session_usage_from_row(&r)?);
        }
        Ok(out)
    }

    /// Aggregates token usage, USD cost, and advisory efficiency ratings from `session_usage`.
    pub async fn summarize_session_usage(
        &self,
        conn: &mut SqliteConnection,
        target_id: Option<&str>,
    ) -> Result<order_up_core::usage::SessionUsageSummary> {
        if !self.has_session_usage_table(conn).await? {
            return Ok(order_up_core::usage::SessionUsageSummary::default());
        }
        let target_filter = target_id.map(str::trim).filter(|s| !s.is_empty());
        let row = sqlx::query(
            "SELECT COUNT(*) AS total_sessions,
                    COALESCE(SUM(input_tokens), 0) AS input_tokens,
                    COALESCE(SUM(output_tokens), 0) AS output_tokens,
                    COALESCE(SUM(cached_tokens), 0) AS cached_tokens,
                    COALESCE(SUM(cache_write_tokens), 0) AS cache_write_tokens,
                    COALESCE(SUM(total_tokens), 0) AS total_tokens,
                    COALESCE(SUM(cost_usd), 0.0) AS cost_usd,
                    COALESCE(SUM(efficiency_suggestions), 0) AS efficiency_suggestions
             FROM session_usage
             WHERE (? IS NULL OR target_id = ?)",
        )
        .bind(target_filter)
        .bind(target_filter)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;

        let rating_rows = sqlx::query(
            "SELECT efficiency_rating, COUNT(*) AS cnt
             FROM session_usage
             WHERE efficiency_rating IS NOT NULL
               AND (? IS NULL OR target_id = ?)
             GROUP BY efficiency_rating
             ORDER BY efficiency_rating ASC",
        )
        .bind(target_filter)
        .bind(target_filter)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let mut by_rating = BTreeMap::new();
        for r in rating_rows {
            let rating_raw: String = r.try_get("efficiency_rating").map_err(db_err)?;
            let rating = EfficiencyRating::parse(&rating_raw).ok_or_else(|| {
                data_err(
                    "session_usage.efficiency_rating",
                    format!("unknown efficiency_rating `{rating_raw}`"),
                )
            })?;
            let cnt: i64 = r.try_get("cnt").map_err(db_err)?;
            by_rating.insert(rating, cnt.max(0) as u64);
        }

        let cost_raw: f64 = row.try_get("cost_usd").map_err(db_err)?;
        Ok(order_up_core::usage::SessionUsageSummary {
            total_sessions: row
                .try_get::<i64, _>("total_sessions")
                .map_err(db_err)?
                .max(0) as u64,
            input_tokens: row
                .try_get::<i64, _>("input_tokens")
                .map_err(db_err)?
                .max(0) as u64,
            output_tokens: row
                .try_get::<i64, _>("output_tokens")
                .map_err(db_err)?
                .max(0) as u64,
            cached_tokens: row
                .try_get::<i64, _>("cached_tokens")
                .map_err(db_err)?
                .max(0) as u64,
            cache_write_tokens: row
                .try_get::<i64, _>("cache_write_tokens")
                .map_err(db_err)?
                .max(0) as u64,
            total_tokens: row
                .try_get::<i64, _>("total_tokens")
                .map_err(db_err)?
                .max(0) as u64,
            cost_usd: if cost_raw.is_finite() && cost_raw >= 0.0 {
                cost_raw
            } else {
                0.0
            },
            efficiency_suggestions: row
                .try_get::<i64, _>("efficiency_suggestions")
                .map_err(db_err)?
                .max(0) as u64,
            by_rating,
        })
    }

    async fn metrics_session_usage(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Vec<MetricsSessionUsageRow>> {
        if !self.has_session_usage_table(conn).await? {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT target_id, role, provider,
                    COUNT(*) AS sessions,
                    COALESCE(SUM(input_tokens), 0) AS input_tokens,
                    COALESCE(SUM(output_tokens), 0) AS output_tokens,
                    COALESCE(SUM(cached_tokens), 0) AS cached_tokens,
                    COALESCE(SUM(cache_write_tokens), 0) AS cache_write_tokens,
                    COALESCE(SUM(cost_usd), 0.0) AS cost_usd,
                    COALESCE(SUM(efficiency_suggestions), 0) AS efficiency_suggestions
             FROM session_usage
             GROUP BY target_id, role, provider
             ORDER BY target_id ASC, role ASC, provider ASC",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let cost_raw: f64 = r.try_get("cost_usd").map_err(db_err)?;
            out.push(MetricsSessionUsageRow {
                target_id: r.try_get("target_id").map_err(db_err)?,
                role: r.try_get("role").map_err(db_err)?,
                provider: r.try_get("provider").map_err(db_err)?,
                sessions: r.try_get::<i64, _>("sessions").map_err(db_err)?.max(0) as u64,
                input_tokens: r.try_get::<i64, _>("input_tokens").map_err(db_err)?.max(0) as u64,
                output_tokens: r.try_get::<i64, _>("output_tokens").map_err(db_err)?.max(0) as u64,
                cached_tokens: r.try_get::<i64, _>("cached_tokens").map_err(db_err)?.max(0) as u64,
                cache_write_tokens: r
                    .try_get::<i64, _>("cache_write_tokens")
                    .map_err(db_err)?
                    .max(0) as u64,
                cost_usd: if cost_raw.is_finite() && cost_raw >= 0.0 {
                    cost_raw
                } else {
                    0.0
                },
                efficiency_suggestions: r
                    .try_get::<i64, _>("efficiency_suggestions")
                    .map_err(db_err)?
                    .max(0) as u64,
            });
        }
        Ok(out)
    }

    async fn metrics_efficiency_ratings(
        &self,
        conn: &mut SqliteConnection,
    ) -> Result<Vec<MetricsEfficiencyRatingRow>> {
        if !self.has_session_usage_table(conn).await? {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT target_id, efficiency_rating, COUNT(*) AS count
             FROM session_usage
             WHERE efficiency_rating IS NOT NULL
             GROUP BY target_id, efficiency_rating
             ORDER BY target_id ASC, efficiency_rating ASC",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(MetricsEfficiencyRatingRow {
                target_id: r.try_get("target_id").map_err(db_err)?,
                rating: r.try_get("efficiency_rating").map_err(db_err)?,
                count: r.try_get::<i64, _>("count").map_err(db_err)?.max(0) as u64,
            });
        }
        Ok(out)
    }
}

fn session_usage_from_row(
    r: &sqlx::sqlite::SqliteRow,
) -> Result<order_up_core::usage::SessionUsageRecord> {
    let cost_raw: f64 = r.try_get("cost_usd").map_err(db_err)?;
    let duration: Option<i64> = r.try_get("duration_secs").map_err(db_err)?;
    let efficiency_rating = match r
        .try_get::<Option<String>, _>("efficiency_rating")
        .map_err(db_err)?
    {
        Some(raw) => Some(EfficiencyRating::parse(&raw).ok_or_else(|| {
            data_err(
                "session_usage.efficiency_rating",
                format!("unknown efficiency_rating `{raw}`"),
            )
        })?),
        None => None,
    };
    Ok(order_up_core::usage::SessionUsageRecord {
        id: r.try_get("id").map_err(db_err)?,
        target_id: r.try_get("target_id").map_err(db_err)?,
        run_id: r.try_get("run_id").map_err(db_err)?,
        attempt: r.try_get("attempt").map_err(db_err)?,
        role: r.try_get("role").map_err(db_err)?,
        provider: r.try_get("provider").map_err(db_err)?,
        model: r.try_get("model").map_err(db_err)?,
        input_tokens: r.try_get::<i64, _>("input_tokens").map_err(db_err)?.max(0) as u64,
        output_tokens: r.try_get::<i64, _>("output_tokens").map_err(db_err)?.max(0) as u64,
        cached_tokens: r.try_get::<i64, _>("cached_tokens").map_err(db_err)?.max(0) as u64,
        cache_write_tokens: r
            .try_get::<i64, _>("cache_write_tokens")
            .map_err(db_err)?
            .max(0) as u64,
        total_tokens: r.try_get::<i64, _>("total_tokens").map_err(db_err)?.max(0) as u64,
        cost_usd: if cost_raw.is_finite() && cost_raw >= 0.0 {
            cost_raw
        } else {
            0.0
        },
        duration_secs: duration.map(|d| d.max(0) as u64),
        tool_calls: r.try_get::<i64, _>("tool_calls").map_err(db_err)?.max(0) as u64,
        tool_errors: r.try_get::<i64, _>("tool_errors").map_err(db_err)?.max(0) as u64,
        repeated_file_reads: r
            .try_get::<i64, _>("repeated_file_reads")
            .map_err(db_err)?
            .max(0) as u64,
        files_changed: r.try_get::<i64, _>("files_changed").map_err(db_err)?.max(0) as u64,
        insertions: r.try_get::<i64, _>("insertions").map_err(db_err)?.max(0) as u64,
        deletions: r.try_get::<i64, _>("deletions").map_err(db_err)?.max(0) as u64,
        efficiency_rating,
        efficiency_suggestions: r
            .try_get::<i64, _>("efficiency_suggestions")
            .map_err(db_err)?
            .max(0) as u64,
        created_at: r.try_get("created_at").map_err(db_err)?,
    })
}

fn work_lesson_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<WorkLesson> {
    let repeat_raw: i64 = r.try_get("repeat_violation").map_err(db_err)?;
    let det_raw: i64 = r.try_get("deterministic_check_candidate").map_err(db_err)?;
    let source_kind_raw: String = r.try_get("source_kind").map_err(db_err)?;
    let source_kind = LessonSourceKind::parse(&source_kind_raw).ok_or_else(|| {
        data_err(
            "work_lessons.source_kind",
            format!("unknown source_kind `{source_kind_raw}`"),
        )
    })?;
    let explicitness_raw: String = r.try_get("explicitness").map_err(db_err)?;
    let explicitness = LessonExplicitness::parse(&explicitness_raw).ok_or_else(|| {
        data_err(
            "work_lessons.explicitness",
            format!("unknown explicitness `{explicitness_raw}`"),
        )
    })?;
    let scope_raw: String = r.try_get("scope").map_err(db_err)?;
    let scope = LessonScope::parse(&scope_raw)
        .ok_or_else(|| data_err("work_lessons.scope", format!("unknown scope `{scope_raw}`")))?;
    Ok(WorkLesson {
        id: r.try_get("id").map_err(db_err)?,
        target_id: r.try_get("target_id").map_err(db_err)?,
        run_id: r.try_get("run_id").map_err(db_err)?,
        attempt: r.try_get("attempt").map_err(db_err)?,
        issue_ref: r.try_get("issue_ref").map_err(db_err)?,
        pr_url: r.try_get("pr_url").map_err(db_err)?,
        source_kind,
        explicitness,
        scope,
        rule_ref: r.try_get("rule_ref").map_err(db_err)?,
        repeat_violation: repeat_raw != 0,
        deterministic_check_candidate: det_raw != 0,
        summary: r.try_get("summary").map_err(db_err)?,
        file_path: r.try_get("file_path").map_err(db_err)?,
        // A read-only replica may still have the pre-area schema.
        area: match r.try_get("area") {
            Err(sqlx::Error::ColumnNotFound(_)) => None,
            value => value.map_err(db_err)?,
        },
        created_at: r.try_get("created_at").map_err(db_err)?,
        consolidated_at: r.try_get("consolidated_at").map_err(db_err)?,
    })
}

/// Per-(target, source_kind) rollup read from `work_lessons` for Prometheus export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsWorkLessonRow {
    pub target_id: String,
    pub source_kind: String,
    pub total: u64,
    pub repeat_violations: u64,
    pub deterministic_check_candidates: u64,
}

/// Per-(target, role, provider) token/cost rollup read from `session_usage` for Prometheus export.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricsSessionUsageRow {
    pub target_id: String,
    pub role: String,
    pub provider: String,
    pub sessions: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_tokens: u64,
    pub cache_write_tokens: u64,
    pub cost_usd: f64,
    pub efficiency_suggestions: u64,
}

/// Per-(target, rating) advisory efficiency rating count read from `session_usage`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsEfficiencyRatingRow {
    pub target_id: String,
    pub rating: String,
    pub count: u64,
}

/// Per-(target, stage, phase) aggregated duration and skip counts read from
/// `verification_phase_telemetry` (`0014_compatible_phase_telemetry`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsPhaseTelemetryRow {
    pub target_id: String,
    pub stage_key: String,
    pub phase_name: String,
    pub duration_ms_sum: u64,
    pub executed_count: u64,
    pub skipped_count: u64,
}

/// Consistent multi-table snapshot read from `runs.sqlite3` for Prometheus textfile export.
#[derive(Debug, Clone, Default)]
pub struct MetricsSnapshotData {
    pub assignment_models: Vec<(String, String)>,
    pub runs: Vec<MetricsRunRow>,
    pub transitions: Vec<MetricsTransitionRow>,
    pub published_pr_times: Vec<MetricsPublishedPrRow>,
    pub rounds: Vec<MetricsRoundRow>,
    pub first_quick_seconds: Vec<(String, f64)>,
    pub execution_hold: Option<order_up_core::settings::ExecutionHoldSetting>,
    pub paseo_release: Option<order_up_core::settings::PaseoReleaseSetting>,
    pub worktree_hygiene: Option<Value>,
    pub nightly_sweep: Option<Value>,
    pub work_lessons: Vec<MetricsWorkLessonRow>,
    pub session_usage: Vec<MetricsSessionUsageRow>,
    pub efficiency_ratings: Vec<MetricsEfficiencyRatingRow>,
    pub phase_telemetry: Vec<MetricsPhaseTelemetryRow>,
}

#[derive(Debug, Clone)]
pub struct MetricsRunRow {
    pub id: String,
    pub target_id: String,
    pub stage_id: String,
    pub stage: String,
    pub cancel: i64,
}

#[derive(Debug, Clone)]
pub struct MetricsTransitionRow {
    pub run_id: String,
    pub attempt: i64,
    pub stage: String,
    pub stamp: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MetricsPublishedPrRow {
    pub run_id: String,
    pub attempt: i64,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct MetricsRoundRow {
    pub published: bool,
    pub signals: Option<String>,
    pub run_id: String,
    pub attempt: i64,
    pub round: i64,
    pub kind: String,
    pub outcome: Option<String>,
    pub reviewer_provider: Option<String>,
    pub detail: Option<String>,
}

fn is_hex_sha40(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
