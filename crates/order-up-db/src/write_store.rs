//! Pure SQLite write operations for order up's Order Desk and Route Engine.
//!
//! Zero `sole-writer` plumbing lives here: every method takes `&mut SqliteConnection`
//! and `now: OffsetDateTime`, reusing [`OrderUpReadStore`] on the same connection
//! so state validation, optimistic `expected_rev` checks, soft-rule settlement, and
//! mutations execute atomically inside one SQLite transaction.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;
use uuid::Uuid;

use order_up_core::actor::{Actor, CONTROLLER_ACTOR};
use order_up_core::amendments::{
    canonical_json, check_current_rev, plan_accept_version, plan_add, plan_change_kind,
    plan_reorder, plan_skip, validate_kind_name, validate_reason, validate_record_station,
    validate_split_fields, RecordEntry,
};
use order_up_core::format_utc_seconds;
use order_up_core::kinds::{KindDefinition, RouteEntry, StationDef};
use order_up_core::model::{OrderState, SplitReceiptRow, SPLIT_OPEN};
use order_up_core::offers::propose_version;
use order_up_core::stations::{soft_rows, OrderStatus, StationStatus};
use order_up_core::{OrderUpError, Result};

use crate::db::{derive_status_with, held_inputs_with};
use crate::store::OrderUpReadStore;

const BACKFILLED_KEY: &str = "orders_backfilled";
const DEFAULT_KIND: &str = "refit";
const UPKEEP_KIND: &str = "upkeep";
const REPAIR_KIND: &str = "repair";
const MAINTENANCE_TASKS: &[&str] = &[
    "dependency-update",
    "flaky-test",
    "skill-consolidate",
    "bootstrap-verification",
];

fn db_err(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

/// Request to record a new kind version in `kind_versions`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeepKindVersionRequest {
    pub definition: KindDefinition,
    pub sha256: String,
}

/// Request to create a new open work order from a recorded kind version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateOrderRequest {
    pub kind: String,
    pub version: i64,
    pub issue_id: i64,
    pub identifier: String,
    pub target_id: String,
    pub title: String,
    pub split_from: Option<String>,
    /// Optional explicit order ID (deterministic IDs help idempotent split replays).
    pub order_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateOrderOutcome {
    pub order_id: String,
    pub route_rev: i64,
}

/// Request to record evidence or a note on a `record` or `decision` station.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordStationRequest {
    pub order_id: String,
    pub station_key: String,
    pub entry: RecordEntry,
    pub actor: Actor,
    pub reason: String,
    pub payload: Value,
    pub expected_rev: Option<i64>,
    pub live_environments: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordStationOutcome {
    pub message: String,
    pub order: OrderStatus,
}

/// Route amendment payload (`amendments.py::ACTIONS`, excluding split creation which
/// runs through the durable split lifecycle).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "amendment", rename_all = "snake_case")]
pub enum AmendmentAction {
    Add {
        after: String,
        station: Box<StationDef>,
    },
    Skip {
        stations: Vec<String>,
    },
    Reorder {
        stations: Vec<String>,
    },
    ChangeKind {
        kind: String,
    },
    AcceptVersion {
        version: i64,
    },
    DeclineVersion {
        version: i64,
    },
    AbandonSplit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AmendRouteRequest {
    pub order_id: String,
    pub actor: Actor,
    pub reason: String,
    pub expected_rev: i64,
    pub action: AmendmentAction,
    pub live_environments: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AmendRouteOutcome {
    pub message: String,
    pub amendment_id: String,
    pub action: String,
    pub from_rev: i64,
    pub to_rev: Option<i64>,
    pub order: OrderStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OfferDecision {
    Accept,
    Decline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecideOfferRequest {
    pub order_id: String,
    pub version: i64,
    pub decision: OfferDecision,
    pub actor: Actor,
    pub reason: String,
    pub expected_rev: i64,
    pub live_environments: Vec<String>,
}

/// Request to claim/begin a durable order split at `(order_id, expected_rev)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeginSplitRequest {
    pub order_id: String,
    pub expected_rev: i64,
    pub kind: String,
    pub title: String,
    pub description: Option<String>,
    pub project_id: i64,
    pub parent_identifier: String,
    pub reason: String,
    pub actor: Actor,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeginSplitOutcome {
    pub receipt: SplitReceiptRow,
    pub claimed_now: bool,
    pub already_done: bool,
}

/// Request to record the tracker issue created for a pending split.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordSplitIssueRequest {
    pub order_id: String,
    pub expected_rev: i64,
    pub issue_id: i64,
    pub identifier: String,
    pub linked: bool,
}

/// Request to complete a split once its tracker issue is created/linked:
/// creates the child order, records the parent's `split` amendment & route revision,
/// and marks `order_splits.status = 'done'` atomically.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinishSplitRequest {
    pub order_id: String,
    pub expected_rev: i64,
    pub issue_id: i64,
    pub identifier: String,
    pub actor: Actor,
    pub reason: String,
    pub live_environments: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinishSplitOutcome {
    pub message: String,
    pub amendment_id: String,
    pub child_order_id: String,
    pub child_kind: String,
    pub child_issue: String,
    pub already_finished: bool,
    pub order: OrderStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackfillRunsOutcome {
    pub ran: bool,
    pub orders_created: usize,
    pub runs_linked: usize,
}

/// Pure SQLite write store for order up's Order Desk and Route Engine.
#[derive(Debug, Clone, Default)]
pub struct OrderUpWriteStore {
    read: OrderUpReadStore,
}

impl OrderUpWriteStore {
    pub fn new(read: OrderUpReadStore) -> Self {
        Self { read }
    }

    /// Records a kind version once (`kinds.py::keep`). Rejects conflicting content at the same version.
    pub async fn keep_kind_version(
        &self,
        conn: &mut SqliteConnection,
        req: &KeepKindVersionRequest,
        now: OffsetDateTime,
    ) -> Result<bool> {
        validate_kind_name(&req.definition.kind)?;
        if req.definition.version < 1 {
            return Err(OrderUpError::InvalidInput(
                "kind version must be >= 1".to_owned(),
            ));
        }
        let existing: Option<String> =
            sqlx::query_scalar("SELECT sha256 FROM kind_versions WHERE kind = ? AND version = ?")
                .bind(&req.definition.kind)
                .bind(req.definition.version)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        if let Some(sha) = existing {
            if sha != req.sha256 {
                return Err(OrderUpError::Conflict(format!(
                    "Kind {} version {} is already recorded with different content",
                    req.definition.kind, req.definition.version
                )));
            }
            return Ok(false);
        }
        let def_val = serde_json::to_value(&req.definition)
            .map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        let canonical = canonical_json(&def_val);
        let stamp = format_utc_seconds(now);
        sqlx::query(
            "INSERT INTO kind_versions (kind, version, definition, sha256, recorded)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&req.definition.kind)
        .bind(req.definition.version)
        .bind(&canonical)
        .bind(&req.sha256)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        Ok(true)
    }

    /// Creates a new open order from a recorded kind version (`orders.py::create`).
    pub async fn create_order(
        &self,
        conn: &mut SqliteConnection,
        req: &CreateOrderRequest,
        now: OffsetDateTime,
    ) -> Result<CreateOrderOutcome> {
        validate_kind_name(&req.kind)?;
        if req.title.trim().is_empty() {
            return Err(OrderUpError::InvalidInput(
                "Order title cannot be empty".to_owned(),
            ));
        }
        let kind_rec = self
            .read
            .kind_version(conn, &req.kind, req.version)
            .await?
            .ok_or_else(|| {
                OrderUpError::NotFound(format!(
                    "Kind {} version {} is not recorded",
                    req.kind, req.version
                ))
            })?;
        let order_id = req
            .order_id
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let stamp = format_utc_seconds(now);
        let route_entries: Vec<RouteEntry> = kind_rec
            .definition
            .stations
            .iter()
            .map(|st| RouteEntry {
                key: st.id.clone(),
                origin: "kind".to_owned(),
                version: None,
                amendment: None,
                station: st.clone(),
            })
            .collect();
        let inputs_json = canonical_json(&json!(kind_rec.definition.inputs));
        let stations_val = serde_json::to_value(&route_entries)
            .map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        let stations_json = canonical_json(&stations_val);

        sqlx::query(
            "INSERT INTO orders (id, kind, kind_version, kind_sha256, inputs, target_id, title,
                                 state, route_rev, split_from, created, updated)
             VALUES (?, ?, ?, ?, ?, ?, ?, 'open', 1, ?, ?, ?)",
        )
        .bind(&order_id)
        .bind(&req.kind)
        .bind(req.version)
        .bind(&kind_rec.sha256)
        .bind(&inputs_json)
        .bind(&req.target_id)
        .bind(req.title.trim())
        .bind(&req.split_from)
        .bind(&stamp)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "INSERT INTO order_issues (order_id, issue_id, identifier, role)
             VALUES (?, ?, ?, 'primary')",
        )
        .bind(&order_id)
        .bind(req.issue_id)
        .bind(&req.identifier)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "INSERT INTO order_routes (order_id, rev, stations, created)
             VALUES (?, 1, ?, ?)",
        )
        .bind(&order_id)
        .bind(&stations_json)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        Ok(CreateOrderOutcome {
            order_id,
            route_rev: 1,
        })
    }

    /// Offers a newer recorded kind version to an open order (`offers.py::make`).
    pub async fn create_offer(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        to_version: i64,
        now: OffsetDateTime,
    ) -> Result<bool> {
        let Some(order) = self.read.order(conn, order_id).await? else {
            return Err(OrderUpError::NotFound("Order not found".to_owned()));
        };
        if order.state != OrderState::Open || to_version <= order.kind_version {
            return Ok(false);
        }
        let kind_rec = self
            .read
            .kind_version(conn, &order.kind, to_version)
            .await?;
        if kind_rec.is_none() {
            return Err(OrderUpError::NotFound(format!(
                "Kind {} version {to_version} is not recorded",
                order.kind
            )));
        }
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM route_offers WHERE order_id = ? AND kind = ? AND to_version = ?)",
        )
        .bind(order_id)
        .bind(&order.kind)
        .bind(to_version)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        if exists {
            return Ok(false);
        }

        let stamp = format_utc_seconds(now);
        sqlx::query(
            "UPDATE route_offers
             SET state = 'superseded', decided_by = ?, decided_at = ?, reason = ?
             WHERE order_id = ? AND state = 'offered'",
        )
        .bind(CONTROLLER_ACTOR)
        .bind(&stamp)
        .bind(format!("Version {to_version} superseded this offer."))
        .bind(order_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "INSERT INTO route_offers (order_id, kind, from_version, to_version, proposed_rev, state, offered)
             VALUES (?, ?, ?, ?, ?, 'offered', ?)",
        )
        .bind(order_id)
        .bind(&order.kind)
        .bind(order.kind_version)
        .bind(to_version)
        .bind(order.route_rev + 1)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        Ok(true)
    }

    /// Records evidence or a note on a station (`stations.py::record`), enforcing
    /// `Actor::permits`, `expected_rev` (`RouteMoved`), and settling soft rules atomically.
    pub async fn record_station(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordStationRequest,
        now: OffsetDateTime,
    ) -> Result<RecordStationOutcome> {
        let (status, _order, _route) =
            derive_status_with(&self.read, conn, &req.order_id, &req.live_environments).await?;
        let validated = validate_record_station(
            &status,
            &req.station_key,
            req.entry,
            &req.actor,
            &req.reason,
            &req.payload,
            req.expected_rev,
        )?;

        let stamp = format_utc_seconds(now);
        let evidence_id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO station_evidence (id, order_id, station_key, entry, payload, actor, reason, at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&evidence_id)
        .bind(&req.order_id)
        .bind(&req.station_key)
        .bind(validated.entry.as_str())
        .bind(&validated.canonical_payload)
        .bind(req.actor.to_string())
        .bind(&validated.reason)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        let settled = self
            .settle_order(conn, &req.order_id, &req.live_environments, now)
            .await?;

        let done = settled
            .stations
            .iter()
            .find(|s| s.key == req.station_key)
            .is_some_and(|s| s.status == StationStatus::Done);
        let mut message = match validated.entry {
            RecordEntry::Produced => format!("Evidence recorded for {}.", validated.station_name),
            RecordEntry::Note => format!("Note recorded on {}.", validated.station_name),
        };
        if settled.order.state == OrderState::Done {
            message.push_str(" Every station is done or skipped, so the order is complete.");
        } else if validated.entry == RecordEntry::Produced && !done {
            message.push_str(" The station is not done yet.");
        }

        Ok(RecordStationOutcome {
            message,
            order: settled,
        })
    }

    /// Amends an order's route atomically (`amendments.py::amend` / `decline_version` / `abandon_split`).
    pub async fn amend_route(
        &self,
        conn: &mut SqliteConnection,
        req: &AmendRouteRequest,
        now: OffsetDateTime,
    ) -> Result<AmendRouteOutcome> {
        let clean_reason = validate_reason(&req.reason)?;
        let stamp = format_utc_seconds(now);

        match &req.action {
            AmendmentAction::DeclineVersion { version } => {
                return self
                    .decline_version_on_conn(
                        conn,
                        &req.order_id,
                        *version,
                        &req.actor,
                        &clean_reason,
                        req.expected_rev,
                        &req.live_environments,
                        &stamp,
                    )
                    .await;
            }
            AmendmentAction::AbandonSplit => {
                return self
                    .abandon_split_on_conn(
                        conn,
                        &req.order_id,
                        &req.actor,
                        &clean_reason,
                        req.expected_rev,
                        &req.live_environments,
                        &stamp,
                    )
                    .await;
            }
            _ => {}
        }

        let (status, order, route) =
            derive_status_with(&self.read, conn, &req.order_id, &req.live_environments).await?;
        check_current_rev(&order, req.expected_rev)?;

        let splits = self.read.order_splits(conn, &req.order_id).await?;
        if let Some(waiting) = OrderUpReadStore::waiting_split_from(&splits) {
            return Err(OrderUpError::Conflict(format!(
                "A split at revision {} is waiting for its tracker issue. \
                 Retry that split, or abandon it (abandon_split), before another amendment.",
                waiting.rev
            )));
        }

        let keys_used = self.read.keys_used(conn, &req.order_id).await?;
        let evidence = self.read.order_evidence(conn, &req.order_id).await?;
        let amendment_id = Uuid::new_v4().to_string();

        // Precompute held inputs across current route and any target kind stations.
        let mut combined_routes = route.clone();
        let target_kind_rec = match &req.action {
            AmendmentAction::ChangeKind { kind } => {
                validate_kind_name(kind)?;
                let rec = self.newest_kind_version(conn, kind).await?.ok_or_else(|| {
                    OrderUpError::NotFound(format!("No usable kind is named {kind}."))
                })?;
                for st in &rec.definition.stations {
                    combined_routes.push(RouteEntry {
                        key: st.id.clone(),
                        origin: "kind".to_owned(),
                        version: None,
                        amendment: None,
                        station: st.clone(),
                    });
                }
                Some(rec)
            }
            AmendmentAction::AcceptVersion { version } => {
                let rec = self.verify_open_offer(conn, &order, *version).await?;
                for st in &rec.definition.stations {
                    combined_routes.push(RouteEntry {
                        key: st.id.clone(),
                        origin: "kind".to_owned(),
                        version: None,
                        amendment: None,
                        station: st.clone(),
                    });
                }
                Some(rec)
            }
            AmendmentAction::Add { station, .. } => {
                combined_routes.push(RouteEntry {
                    key: station.id.clone(),
                    origin: "added".to_owned(),
                    version: None,
                    amendment: None,
                    station: (**station).clone(),
                });
                None
            }
            _ => None,
        };

        let held = held_inputs_with(
            &self.read,
            conn,
            &req.order_id,
            &combined_routes,
            &req.live_environments,
        )
        .await?;

        let plan = match &req.action {
            AmendmentAction::Add { after, station } => plan_add(
                &order,
                &route,
                &status,
                &keys_used,
                &held,
                after,
                (**station).clone(),
                &amendment_id,
            )?,
            AmendmentAction::Skip { stations } => {
                plan_skip(&order, &route, &status, &held, stations, &amendment_id)?
            }
            AmendmentAction::Reorder { stations } => {
                plan_reorder(&order, &route, &status, &held, stations)?
            }
            AmendmentAction::ChangeKind { .. } => {
                let target = target_kind_rec.as_ref().expect("loaded above");
                plan_change_kind(
                    &order,
                    &route,
                    &status,
                    &keys_used,
                    &held,
                    target,
                    &amendment_id,
                )?
            }
            AmendmentAction::AcceptVersion { .. } => {
                let target = target_kind_rec.as_ref().expect("loaded above");
                plan_accept_version(
                    &order,
                    &route,
                    &status,
                    &evidence,
                    &keys_used,
                    &held,
                    target,
                    &amendment_id,
                )?
            }
            AmendmentAction::DeclineVersion { .. } | AmendmentAction::AbandonSplit => {
                unreachable!("handled above")
            }
        };

        let next_rev = req.expected_rev + 1;
        let actor_str = req.actor.to_string();

        // Atomic optimistic-concurrency UPDATE on orders (route_rev = expected_rev AND state = 'open').
        let affected = if let Some(ref ku) = plan.kind_update {
            let inputs_json = canonical_json(&json!(ku.inputs));
            sqlx::query(
                "UPDATE orders
                 SET route_rev = ?, updated = ?, kind = ?, kind_version = ?, kind_sha256 = ?, inputs = ?
                 WHERE id = ? AND route_rev = ? AND state = 'open'",
            )
            .bind(next_rev)
            .bind(&stamp)
            .bind(&ku.kind)
            .bind(ku.version)
            .bind(&ku.sha256)
            .bind(&inputs_json)
            .bind(&req.order_id)
            .bind(req.expected_rev)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected()
        } else {
            sqlx::query(
                "UPDATE orders
                 SET route_rev = ?, updated = ?
                 WHERE id = ? AND route_rev = ? AND state = 'open'",
            )
            .bind(next_rev)
            .bind(&stamp)
            .bind(&req.order_id)
            .bind(req.expected_rev)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected()
        };
        if affected != 1 {
            return Err(OrderUpError::RouteMoved(format!(
                "The order's route is no longer at revision {}. Refresh the order and amend it again.",
                req.expected_rev
            )));
        }

        let route_val = serde_json::to_value(&plan.route)
            .map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        let route_json = canonical_json(&route_val);
        let detail_json = canonical_json(&plan.detail);

        sqlx::query(
            "INSERT INTO order_routes (order_id, rev, stations, created) VALUES (?, ?, ?, ?)",
        )
        .bind(&req.order_id)
        .bind(next_rev)
        .bind(&route_json)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "INSERT INTO order_amendments (id, order_id, action, from_rev, to_rev, detail, actor, reason, at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&amendment_id)
        .bind(&req.order_id)
        .bind(plan.action)
        .bind(req.expected_rev)
        .bind(next_rev)
        .bind(&detail_json)
        .bind(&actor_str)
        .bind(&clean_reason)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        if let Some(offer_ver) = plan.offer_accepted {
            let offer_rows = sqlx::query(
                "UPDATE route_offers
                 SET state = 'accepted', decided_by = ?, decided_at = ?, reason = ?, proposed_rev = ?
                 WHERE order_id = ? AND kind = ? AND to_version = ? AND state = 'offered'",
            )
            .bind(&actor_str)
            .bind(&stamp)
            .bind(&clean_reason)
            .bind(next_rev)
            .bind(&req.order_id)
            .bind(&order.kind)
            .bind(offer_ver)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected();
            if offer_rows != 1 {
                return Err(OrderUpError::RouteMoved(
                    "This offer was answered at the same time. Refresh the order.".to_owned(),
                ));
            }
        }

        if plan.action == "change_kind" {
            if let Some(ref ku) = plan.kind_update {
                sqlx::query(
                    "UPDATE route_offers
                     SET state = 'withdrawn', decided_by = ?, decided_at = ?, reason = ?
                     WHERE order_id = ? AND state = 'offered'",
                )
                .bind(CONTROLLER_ACTOR)
                .bind(&stamp)
                .bind(format!("The order changed kind to {}.", ku.kind))
                .bind(&req.order_id)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
            }
        }

        for skip in &plan.skips {
            let skip_id = Uuid::new_v4().to_string();
            let payload_json = canonical_json(&skip.payload);
            let why = skip.reason.as_deref().unwrap_or(&clean_reason);
            sqlx::query(
                "INSERT INTO station_evidence (id, order_id, station_key, entry, payload, actor, reason, at)
                 VALUES (?, ?, ?, 'skipped', ?, ?, ?, ?)",
            )
            .bind(&skip_id)
            .bind(&req.order_id)
            .bind(&skip.station_key)
            .bind(&payload_json)
            .bind(&actor_str)
            .bind(why)
            .bind(&stamp)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }

        let settled = self
            .settle_order(conn, &req.order_id, &req.live_environments, now)
            .await?;

        let mut message = format!("{} The route is at revision {next_rev}.", plan.message);
        if settled.order.state == OrderState::Done {
            message.push_str(" Every station is done or skipped, so the order is complete.");
        }

        Ok(AmendRouteOutcome {
            message,
            amendment_id,
            action: plan.action.to_owned(),
            from_rev: req.expected_rev,
            to_rev: Some(next_rev),
            order: settled,
        })
    }

    /// Accepts or declines an open version offer (`DecideOffer`).
    pub async fn decide_offer(
        &self,
        conn: &mut SqliteConnection,
        req: &DecideOfferRequest,
        now: OffsetDateTime,
    ) -> Result<AmendRouteOutcome> {
        let action = match req.decision {
            OfferDecision::Accept => AmendmentAction::AcceptVersion {
                version: req.version,
            },
            OfferDecision::Decline => AmendmentAction::DeclineVersion {
                version: req.version,
            },
        };
        self.amend_route(
            conn,
            &AmendRouteRequest {
                order_id: req.order_id.clone(),
                actor: req.actor.clone(),
                reason: req.reason.clone(),
                expected_rev: req.expected_rev,
                action,
                live_environments: req.live_environments.clone(),
            },
            now,
        )
        .await
    }

    /// Claims an `order_splits` receipt at `(order_id, expected_rev)` atomically
    /// (`amendments.py::split` phase 1). Idempotent if replayed with identical identity.
    pub async fn begin_split(
        &self,
        conn: &mut SqliteConnection,
        req: &BeginSplitRequest,
        now: OffsetDateTime,
    ) -> Result<BeginSplitOutcome> {
        validate_kind_name(&req.kind)?;
        let clean_reason = validate_reason(&req.reason)?;
        let (title, description) = validate_split_fields(&req.title, req.description.as_deref())?;

        let source = format!("order-split:{}/{}", req.order_id, req.expected_rev);
        let marker = format!("<!-- {source} -->");
        let order = self
            .read
            .order(conn, &req.order_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound("Order not found".to_owned()))?;
        let text = match description {
            Some(d) => format!("{d}\n\n{marker}"),
            None => format!(
                "Split from {} ({}).\n\n{clean_reason}\n\n{marker}",
                req.parent_identifier, order.title
            ),
        };
        let identity = json!({
            "kind": req.kind,
            "title": title,
            "description": text,
            "project_id": req.project_id,
            "source": source,
        });
        let identity_json = canonical_json(&identity);

        let existing = self
            .split_receipt(conn, &req.order_id, req.expected_rev)
            .await?;

        if let Some(receipt) = existing {
            let same_identity = canonical_json(&receipt.identity) == identity_json;
            if receipt.status == "done" && same_identity {
                return Ok(BeginSplitOutcome {
                    receipt,
                    claimed_now: false,
                    already_done: true,
                });
            }
            check_current_rev(&order, req.expected_rev)?;
            if !same_identity {
                return Err(OrderUpError::Conflict(format!(
                    "Another split of revision {} is recorded with other details. \
                     Retry it as it was, or refresh the order.",
                    req.expected_rev
                )));
            }
            return Ok(BeginSplitOutcome {
                receipt,
                claimed_now: false,
                already_done: false,
            });
        }

        check_current_rev(&order, req.expected_rev)?;
        if self.newest_kind_version(conn, &req.kind).await?.is_none() {
            return Err(OrderUpError::NotFound(format!(
                "No usable kind is named {}.",
                req.kind
            )));
        }

        let stamp = format_utc_seconds(now);
        let inserted = sqlx::query(
            "INSERT OR IGNORE INTO order_splits (order_id, rev, identity, status, asks, updated)
             VALUES (?, ?, ?, 'creating', 1, ?)",
        )
        .bind(&req.order_id)
        .bind(req.expected_rev)
        .bind(&identity_json)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
        .rows_affected();

        let receipt = self
            .split_receipt(conn, &req.order_id, req.expected_rev)
            .await?
            .ok_or_else(|| OrderUpError::Database("split receipt vanished after insert".into()))?;

        Ok(BeginSplitOutcome {
            receipt,
            claimed_now: inserted == 1,
            already_done: false,
        })
    }

    /// Records the tracker issue created for a pending split (`orders.py::record_split_issue` + `link_split`).
    pub async fn record_split_issue(
        &self,
        conn: &mut SqliteConnection,
        req: &RecordSplitIssueRequest,
        now: OffsetDateTime,
    ) -> Result<SplitReceiptRow> {
        let stamp = format_utc_seconds(now);
        let target_status = if req.linked { "linked" } else { "created" };

        sqlx::query(
            "UPDATE order_splits
             SET status = ?, issue_id = ?, identifier = ?, updated = ?
             WHERE order_id = ? AND rev = ? AND identifier IS NULL AND status = 'creating'",
        )
        .bind(target_status)
        .bind(req.issue_id)
        .bind(&req.identifier)
        .bind(&stamp)
        .bind(&req.order_id)
        .bind(req.expected_rev)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        if req.linked {
            sqlx::query(
                "UPDATE order_splits
                 SET status = 'linked', updated = ?
                 WHERE order_id = ? AND rev = ? AND identifier = ? AND status = 'created'",
            )
            .bind(&stamp)
            .bind(&req.order_id)
            .bind(req.expected_rev)
            .bind(&req.identifier)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
        }

        let receipt = self
            .split_receipt(conn, &req.order_id, req.expected_rev)
            .await?
            .ok_or_else(|| {
                OrderUpError::NotFound(format!(
                    "No split receipt for order {} revision {}",
                    req.order_id, req.expected_rev
                ))
            })?;
        if receipt.status == "abandoned" {
            return Err(OrderUpError::Conflict(format!(
                "This split was abandoned. Issue {} belongs to no order; close it in the tracker if it is not wanted.",
                req.identifier
            )));
        }
        if receipt.identifier.as_deref() != Some(req.identifier.as_str()) {
            return Err(OrderUpError::Conflict(format!(
                "The split already has issue {:?}; {} is not part of it.",
                receipt.identifier, req.identifier
            )));
        }
        Ok(receipt)
    }

    /// Completes a split atomically and idempotently (`amendments.py::split` final phase).
    /// Safe to replay after a crash: if `order_splits.status == 'done'`, returns the
    /// already-created child order without duplicating rows.
    pub async fn finish_split(
        &self,
        conn: &mut SqliteConnection,
        req: &FinishSplitRequest,
        now: OffsetDateTime,
    ) -> Result<FinishSplitOutcome> {
        let clean_reason = validate_reason(&req.reason)?;
        let receipt = self
            .split_receipt(conn, &req.order_id, req.expected_rev)
            .await?
            .ok_or_else(|| {
                OrderUpError::NotFound(format!(
                    "No split receipt found for revision {}",
                    req.expected_rev
                ))
            })?;

        if receipt.status == "abandoned" {
            return Err(OrderUpError::Conflict(format!(
                "Split at revision {} was abandoned.",
                req.expected_rev
            )));
        }

        if receipt.status == "done" {
            let child_id = receipt.child_id.clone().ok_or_else(|| {
                OrderUpError::InvalidData("done split receipt missing child_id".to_owned())
            })?;
            let child_kind = receipt
                .identity
                .get("kind")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let child_issue = receipt
                .identifier
                .clone()
                .unwrap_or_else(|| req.identifier.clone());
            let (status, _, _) =
                derive_status_with(&self.read, conn, &req.order_id, &req.live_environments).await?;
            let amendment_id = self
                .read
                .order_amendments(conn, &req.order_id)
                .await?
                .into_iter()
                .find(|a| a.action == "split" && a.from_rev == req.expected_rev)
                .map(|a| a.id)
                .unwrap_or_default();
            return Ok(FinishSplitOutcome {
                message: format!(
                    "This split was already made. Split into a {child_kind} order with issue {child_issue}."
                ),
                amendment_id,
                child_order_id: child_id,
                child_kind,
                child_issue,
                already_finished: true,
                order: status,
            });
        }

        // Validate order, route revision, identity, and target kind BEFORE
        // performing any SQL mutations so invalid/stale requests never partially
        // mutate `order_splits` or insert child rows before rejecting.
        let order = self
            .read
            .order(conn, &req.order_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound("Order not found".to_owned()))?;
        check_current_rev(&order, req.expected_rev)?;

        let child_kind = receipt
            .identity
            .get("kind")
            .and_then(Value::as_str)
            .ok_or_else(|| OrderUpError::InvalidData("split identity missing kind".to_owned()))?
            .to_owned();
        let child_title = receipt
            .identity
            .get("title")
            .and_then(Value::as_str)
            .ok_or_else(|| OrderUpError::InvalidData("split identity missing title".to_owned()))?
            .to_owned();

        let kind_rec = self
            .newest_kind_version(conn, &child_kind)
            .await?
            .ok_or_else(|| {
                OrderUpError::NotFound(format!("No usable kind is named {child_kind}."))
            })?;

        // Ensure tracker issue is recorded & linked on the receipt before finalizing.
        let _ = self
            .record_split_issue(
                conn,
                &RecordSplitIssueRequest {
                    order_id: req.order_id.clone(),
                    expected_rev: req.expected_rev,
                    issue_id: req.issue_id,
                    identifier: req.identifier.clone(),
                    linked: true,
                },
                now,
            )
            .await?;

        // Deterministic child order ID from (parent_order_id, expected_rev) ensures zero duplicates.
        let child_uuid = Uuid::new_v5(
            &order_up_core::stations::SOFT_RULE_NAMESPACE,
            format!("split-child/{}/{}", req.order_id, req.expected_rev).as_bytes(),
        )
        .to_string();

        let created = self
            .create_order(
                conn,
                &CreateOrderRequest {
                    kind: child_kind.clone(),
                    version: kind_rec.version,
                    issue_id: req.issue_id,
                    identifier: req.identifier.clone(),
                    target_id: order.target_id.clone(),
                    title: child_title,
                    split_from: Some(req.order_id.clone()),
                    order_id: Some(child_uuid),
                },
                now,
            )
            .await?;

        let stamp = format_utc_seconds(now);
        let next_rev = req.expected_rev + 1;
        let current_route = self
            .read
            .order_route(conn, &req.order_id, req.expected_rev)
            .await?
            .unwrap_or_default();
        let route_val = serde_json::to_value(&current_route)
            .map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        let route_json = canonical_json(&route_val);

        let affected = sqlx::query(
            "UPDATE orders SET route_rev = ?, updated = ?
             WHERE id = ? AND route_rev = ? AND state = 'open'",
        )
        .bind(next_rev)
        .bind(&stamp)
        .bind(&req.order_id)
        .bind(req.expected_rev)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
        .rows_affected();
        if affected != 1 {
            return Err(OrderUpError::RouteMoved(format!(
                "The order's route is no longer at revision {}. Refresh the order and amend it again.",
                req.expected_rev
            )));
        }

        let amendment_id = Uuid::new_v5(
            &order_up_core::stations::SOFT_RULE_NAMESPACE,
            format!("split-amendment/{}/{}", req.order_id, req.expected_rev).as_bytes(),
        )
        .to_string();
        let detail = json!({
            "order": created.order_id,
            "kind": child_kind,
            "version": kind_rec.version,
            "issue": req.identifier,
            "issue_id": req.issue_id,
        });
        let detail_json = canonical_json(&detail);

        sqlx::query(
            "INSERT INTO order_routes (order_id, rev, stations, created) VALUES (?, ?, ?, ?)",
        )
        .bind(&req.order_id)
        .bind(next_rev)
        .bind(&route_json)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "INSERT INTO order_amendments (id, order_id, action, from_rev, to_rev, detail, actor, reason, at)
             VALUES (?, ?, 'split', ?, ?, ?, ?, ?, ?)",
        )
        .bind(&amendment_id)
        .bind(&req.order_id)
        .bind(req.expected_rev)
        .bind(next_rev)
        .bind(&detail_json)
        .bind(req.actor.to_string())
        .bind(&clean_reason)
        .bind(&stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "UPDATE order_splits
             SET status = 'done', child_id = ?, updated = ?
             WHERE order_id = ? AND rev = ? AND status = 'linked'",
        )
        .bind(&created.order_id)
        .bind(&stamp)
        .bind(&req.order_id)
        .bind(req.expected_rev)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        let (status, _, _) =
            derive_status_with(&self.read, conn, &req.order_id, &req.live_environments).await?;

        Ok(FinishSplitOutcome {
            message: format!(
                "Split into a {child_kind} order with issue {}. The route is at revision {next_rev}.",
                req.identifier
            ),
            amendment_id,
            child_order_id: created.order_id,
            child_kind,
            child_issue: req.identifier.clone(),
            already_finished: false,
            order: status,
        })
    }

    /// One-time atomic backfill of runs created before work orders (`orders.py::backfill`).
    pub async fn backfill_runs(
        &self,
        conn: &mut SqliteConnection,
        force: bool,
        now: OffsetDateTime,
    ) -> Result<BackfillRunsOutcome> {
        if !force && self.read.setting_raw(conn, BACKFILLED_KEY).await?.is_some() {
            return Ok(BackfillRunsOutcome {
                ran: false,
                orders_created: 0,
                runs_linked: 0,
            });
        }

        let rows = sqlx::query(
            "SELECT id, issue_id, identifier, target_id, title, stage_id, feedback_parent,
                    task_spec, order_id, created
             FROM runs ORDER BY created, rowid",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        struct BackfillRun {
            id: String,
            issue_id: i64,
            identifier: String,
            target_id: String,
            title: String,
            stage_id: String,
            feedback_parent: Option<String>,
            task_spec: Option<String>,
            order_id: Option<String>,
            created: String,
        }

        let mut runs: Vec<BackfillRun> = Vec::with_capacity(rows.len());
        for row in rows {
            runs.push(BackfillRun {
                id: row.try_get("id").map_err(db_err)?,
                issue_id: row.try_get("issue_id").map_err(db_err)?,
                identifier: row.try_get("identifier").map_err(db_err)?,
                target_id: row.try_get("target_id").map_err(db_err)?,
                title: row.try_get("title").map_err(db_err)?,
                stage_id: row.try_get("stage_id").map_err(db_err)?,
                feedback_parent: row.try_get("feedback_parent").map_err(db_err)?,
                task_spec: row.try_get("task_spec").map_err(db_err)?,
                order_id: row.try_get("order_id").map_err(db_err)?,
                created: row.try_get("created").map_err(db_err)?,
            });
        }

        let mut groups: BTreeMap<(String, String), Vec<usize>> = BTreeMap::new();
        for (idx, run) in runs.iter().enumerate() {
            if run.stage_id.is_empty() && run.feedback_parent.is_none() {
                groups
                    .entry((run.identifier.clone(), run.target_id.clone()))
                    .or_default()
                    .push(idx);
            }
        }

        let mut orders_created = 0usize;
        let mut runs_linked = 0usize;

        for ((identifier, target_id), indices) in groups {
            if indices.iter().all(|&i| runs[i].order_id.is_some()) {
                continue;
            }
            let existing_order_id =
                indices
                    .iter()
                    .find_map(|&i| runs[i].order_id.clone())
                    .or(sqlx::query_scalar::<_, String>(
                        "SELECT o.id FROM orders o
                         JOIN order_issues i ON i.order_id = o.id AND i.role = 'primary'
                         WHERE i.identifier = ? AND o.target_id = ?
                         ORDER BY o.created, o.id LIMIT 1",
                    )
                    .bind(&identifier)
                    .bind(&target_id)
                    .fetch_optional(&mut *conn)
                    .await
                    .map_err(db_err)?);

            let order_id = match existing_order_id {
                Some(id) => id,
                None => {
                    let first = &runs[indices[0]];
                    let kind = match task_kind(first.task_spec.as_deref()) {
                        Some(tk) if MAINTENANCE_TASKS.contains(&tk.as_str()) => UPKEEP_KIND,
                        Some(tk) if tk == "regression-fix" => REPAIR_KIND,
                        _ => DEFAULT_KIND,
                    };
                    let created_dt = time::OffsetDateTime::parse(
                        &first.created,
                        &time::format_description::well_known::Rfc3339,
                    )
                    .unwrap_or(now);
                    let outcome = self
                        .create_order(
                            conn,
                            &CreateOrderRequest {
                                kind: kind.to_owned(),
                                version: 1,
                                issue_id: first.issue_id,
                                identifier: identifier.clone(),
                                target_id: target_id.clone(),
                                title: first.title.clone(),
                                split_from: None,
                                order_id: None,
                            },
                            created_dt,
                        )
                        .await?;
                    orders_created += 1;
                    outcome.order_id
                }
            };

            for &i in &indices {
                if runs[i].order_id.is_none() {
                    let linked = sqlx::query(
                        "UPDATE runs SET order_id = ? WHERE id = ? AND order_id IS NULL",
                    )
                    .bind(&order_id)
                    .bind(&runs[i].id)
                    .execute(&mut *conn)
                    .await
                    .map_err(db_err)?
                    .rows_affected();
                    runs[i].order_id = Some(order_id.clone());
                    runs_linked += linked as usize;
                }
            }
        }

        // Link feedback follow-up runs to their ancestor's order.
        let index_by_id: HashMap<String, usize> = runs
            .iter()
            .enumerate()
            .map(|(i, r)| (r.id.clone(), i))
            .collect();
        for i in 0..runs.len() {
            if !runs[i].stage_id.is_empty()
                || runs[i].feedback_parent.is_none()
                || runs[i].order_id.is_some()
            {
                continue;
            }
            let mut seen = HashSet::new();
            seen.insert(runs[i].id.clone());
            let mut cur_parent = runs[i].feedback_parent.clone();
            let mut found_order = None;
            while let Some(pid) = cur_parent {
                if !seen.insert(pid.clone()) {
                    break;
                }
                let Some(&pidx) = index_by_id.get(&pid) else {
                    break;
                };
                if let Some(ref oid) = runs[pidx].order_id {
                    found_order = Some(oid.clone());
                    break;
                }
                cur_parent = runs[pidx].feedback_parent.clone();
            }
            if let Some(oid) = found_order {
                let linked =
                    sqlx::query("UPDATE runs SET order_id = ? WHERE id = ? AND order_id IS NULL")
                        .bind(&oid)
                        .bind(&runs[i].id)
                        .execute(&mut *conn)
                        .await
                        .map_err(db_err)?
                        .rows_affected();
                runs[i].order_id = Some(oid);
                runs_linked += linked as usize;
            }
        }

        let stamp = json!(format_utc_seconds(now)).to_string();
        sqlx::query("INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)")
            .bind(BACKFILLED_KEY)
            .bind(&stamp)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;

        Ok(BackfillRunsOutcome {
            ran: true,
            orders_created,
            runs_linked,
        })
    }

    /// Writes any missing soft-rule evidence rows and completes the order when all
    /// stations are done or skipped (`stations.py::settle`).
    pub async fn settle_order(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        live_environments: &[String],
        now: OffsetDateTime,
    ) -> Result<OrderStatus> {
        let stamp = format_utc_seconds(now);
        let (mut status, _, _) =
            derive_status_with(&self.read, conn, order_id, live_environments).await?;
        let mut wrote_any = false;
        for row in soft_rows(order_id, &status) {
            let payload_json = canonical_json(&row.payload);
            let inserted = sqlx::query(
                "INSERT OR IGNORE INTO station_evidence
                 (id, order_id, station_key, entry, payload, actor, reason, at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&row.id)
            .bind(order_id)
            .bind(&row.station_key)
            .bind(&row.entry)
            .bind(&payload_json)
            .bind(CONTROLLER_ACTOR)
            .bind(&row.reason)
            .bind(&stamp)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected();
            if inserted == 1 {
                wrote_any = true;
            }
        }
        if status.complete && status.order.state == OrderState::Open {
            let completed = sqlx::query(
                "UPDATE orders SET state = 'done', updated = ? WHERE id = ? AND state = 'open'",
            )
            .bind(&stamp)
            .bind(order_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?
            .rows_affected();
            if completed == 1 {
                wrote_any = true;
            }
        }
        if wrote_any {
            (status, _, _) =
                derive_status_with(&self.read, conn, order_id, live_environments).await?;
        }
        Ok(status)
    }

    // --- internal helpers ---

    async fn newest_kind_version(
        &self,
        conn: &mut SqliteConnection,
        kind: &str,
    ) -> Result<Option<order_up_core::kinds::KindVersionRecord>> {
        let version: Option<i64> = sqlx::query_scalar(
            "SELECT version FROM kind_versions WHERE kind = ? ORDER BY version DESC LIMIT 1",
        )
        .bind(kind)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        match version {
            Some(v) => self.read.kind_version(conn, kind, v).await,
            None => Ok(None),
        }
    }

    async fn verify_open_offer(
        &self,
        conn: &mut SqliteConnection,
        order: &order_up_core::model::OrderRecord,
        version: i64,
    ) -> Result<order_up_core::kinds::KindVersionRecord> {
        if version < 1 {
            return Err(OrderUpError::InvalidInput(
                "Name the offered version you answer (version)".to_owned(),
            ));
        }
        let open = self.read.order_open_offer(conn, &order.id).await?;
        let matches_open = open
            .as_ref()
            .is_some_and(|o| o.to_version == version && o.kind == order.kind);
        if !matches_open {
            let history = self.read.order_offers(conn, &order.id).await?;
            if let Some(earlier) = history
                .iter()
                .find(|r| r.to_version == version && r.kind == order.kind)
            {
                return Err(OrderUpError::Conflict(format!(
                    "The offer of {} version {version} was already {}. Refresh the order.",
                    order.kind, earlier.state
                )));
            }
            if let Some(o) = open.filter(|o| o.kind == order.kind) {
                return Err(OrderUpError::Conflict(format!(
                    "The open offer is version {}, not {version}. Refresh the order.",
                    o.to_version
                )));
            }
            return Err(OrderUpError::NotFound(format!(
                "This order has no open offer of {} version {version}.",
                order.kind
            )));
        }
        self.read
            .kind_version(conn, &order.kind, version)
            .await?
            .ok_or_else(|| {
                OrderUpError::NotFound(format!(
                    "Kind {} version {version} is not recorded",
                    order.kind
                ))
            })
    }

    #[allow(clippy::too_many_arguments)]
    async fn decline_version_on_conn(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        version: i64,
        actor: &Actor,
        reason: &str,
        expected_rev: i64,
        live_environments: &[String],
        stamp: &str,
    ) -> Result<AmendRouteOutcome> {
        let (status, order, route) =
            derive_status_with(&self.read, conn, order_id, live_environments).await?;
        check_current_rev(&order, expected_rev)?;
        let target = self.verify_open_offer(conn, &order, version).await?;
        let evidence = self.read.order_evidence(conn, order_id).await?;
        let keys_used = self.read.keys_used(conn, order_id).await?;
        let proposal = propose_version(&order, &route, &status, &target, &evidence, &keys_used);
        let detail = json!({
            "kind": order.kind,
            "from": order.kind_version,
            "to": version,
            "would": {
                "changed": proposal.detail.changed,
                "added": proposal.detail.added,
                "skipped": proposal.detail.skipped,
                "dropped": proposal.detail.dropped,
            },
        });
        let detail_json = canonical_json(&detail);
        let actor_str = actor.to_string();
        let amendment_id = Uuid::new_v4().to_string();

        let affected = sqlx::query(
            "UPDATE orders SET updated = ? WHERE id = ? AND route_rev = ? AND state = 'open'",
        )
        .bind(stamp)
        .bind(order_id)
        .bind(expected_rev)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
        .rows_affected();
        if affected != 1 {
            return Err(OrderUpError::RouteMoved(format!(
                "The order's route is no longer at revision {expected_rev}. Refresh the order and try again."
            )));
        }

        sqlx::query(
            "INSERT INTO order_amendments (id, order_id, action, from_rev, to_rev, detail, actor, reason, at)
             VALUES (?, ?, 'decline_version', ?, NULL, ?, ?, ?, ?)",
        )
        .bind(&amendment_id)
        .bind(order_id)
        .bind(expected_rev)
        .bind(&detail_json)
        .bind(&actor_str)
        .bind(reason)
        .bind(stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        let closed = sqlx::query(
            "UPDATE route_offers
             SET state = 'declined', decided_by = ?, decided_at = ?, reason = ?
             WHERE order_id = ? AND kind = ? AND to_version = ? AND state = 'offered'",
        )
        .bind(&actor_str)
        .bind(stamp)
        .bind(reason)
        .bind(order_id)
        .bind(&order.kind)
        .bind(version)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
        .rows_affected();
        if closed != 1 {
            return Err(OrderUpError::RouteMoved(
                "This offer was answered at the same time. Refresh the order.".to_owned(),
            ));
        }

        let message = format!(
            "Declined {} version {version}. The order stays on version {}, and its route stays at revision {expected_rev}.",
            order.kind, order.kind_version
        );
        Ok(AmendRouteOutcome {
            message,
            amendment_id,
            action: "decline_version".to_owned(),
            from_rev: expected_rev,
            to_rev: None,
            order: status,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn abandon_split_on_conn(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        actor: &Actor,
        reason: &str,
        expected_rev: i64,
        live_environments: &[String],
        stamp: &str,
    ) -> Result<AmendRouteOutcome> {
        let order = self
            .read
            .order(conn, order_id)
            .await?
            .ok_or_else(|| OrderUpError::NotFound("Order not found".to_owned()))?;
        check_current_rev(&order, expected_rev)?;
        let route = self
            .read
            .order_route(conn, order_id, order.route_rev)
            .await?
            .unwrap_or_default();

        let receipt = self.split_receipt(conn, order_id, expected_rev).await?;
        let Some(receipt) = receipt.filter(|r| SPLIT_OPEN.contains(&r.status.as_str())) else {
            return Err(OrderUpError::NotFound(format!(
                "No split of revision {expected_rev} is waiting for its tracker issue or was refused."
            )));
        };

        let next_rev = expected_rev + 1;
        let amendment_id = Uuid::new_v4().to_string();
        let detail = json!({
            "rev": expected_rev,
            "status": receipt.status,
            "asks": receipt.asks,
            "issue": receipt.identifier,
            "title": receipt.identity.get("title").and_then(Value::as_str),
        });
        let detail_json = canonical_json(&detail);
        let route_val =
            serde_json::to_value(&route).map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
        let route_json = canonical_json(&route_val);

        let affected = sqlx::query(
            "UPDATE orders SET route_rev = ?, updated = ? WHERE id = ? AND route_rev = ? AND state = 'open'",
        )
        .bind(next_rev)
        .bind(stamp)
        .bind(order_id)
        .bind(expected_rev)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?
        .rows_affected();
        if affected != 1 {
            return Err(OrderUpError::RouteMoved(format!(
                "The order's route is no longer at revision {expected_rev}. Refresh the order and amend it again."
            )));
        }

        sqlx::query(
            "INSERT INTO order_routes (order_id, rev, stations, created) VALUES (?, ?, ?, ?)",
        )
        .bind(order_id)
        .bind(next_rev)
        .bind(&route_json)
        .bind(stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "INSERT INTO order_amendments (id, order_id, action, from_rev, to_rev, detail, actor, reason, at)
             VALUES (?, ?, 'abandon_split', ?, ?, ?, ?, ?, ?)",
        )
        .bind(&amendment_id)
        .bind(order_id)
        .bind(expected_rev)
        .bind(next_rev)
        .bind(&detail_json)
        .bind(actor.to_string())
        .bind(reason)
        .bind(stamp)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "UPDATE order_splits SET status = 'abandoned', updated = ?
             WHERE order_id = ? AND rev = ? AND status IN ('creating', 'created', 'linked', 'rejected')",
        )
        .bind(stamp)
        .bind(order_id)
        .bind(expected_rev)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

        let (fresh_status, _, _) =
            derive_status_with(&self.read, conn, order_id, live_environments).await?;
        let base_msg = if receipt.status == "rejected" {
            "Split abandoned. The tracker had refused it, so no issue was made.".to_owned()
        } else if let Some(ref issue) = receipt.identifier {
            format!(
                "Split abandoned. Issue {issue} stays in the tracker and belongs to no order; close it there if it is not wanted."
            )
        } else {
            let title = receipt
                .identity
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("split");
            format!(
                "Split abandoned. If the tracker made an issue titled \"{title}\", it belongs to no order; close it there if it is not wanted."
            )
        };

        Ok(AmendRouteOutcome {
            message: format!("{base_msg} The route is at revision {next_rev}."),
            amendment_id,
            action: "abandon_split".to_owned(),
            from_rev: expected_rev,
            to_rev: Some(next_rev),
            order: fresh_status,
        })
    }

    async fn split_receipt(
        &self,
        conn: &mut SqliteConnection,
        order_id: &str,
        rev: i64,
    ) -> Result<Option<SplitReceiptRow>> {
        let row = sqlx::query(
            "SELECT order_id, rev, identity, status, asks, issue_id, identifier, child_id, updated \
             FROM order_splits WHERE order_id = ? AND rev = ?",
        )
        .bind(order_id)
        .bind(rev)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        row.map(|r| {
            let id_raw: &str = r.try_get("identity").map_err(db_err)?;
            let identity: Value = serde_json::from_str(id_raw)
                .map_err(|e| OrderUpError::InvalidData(format!("order_splits.identity: {e}")))?;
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
        .transpose()
    }
}

fn task_kind(task_spec: Option<&str>) -> Option<String> {
    let raw = task_spec?;
    let val: Value = serde_json::from_str(raw).ok()?;
    val.get("inputs")?.get("kind")?.as_str().map(str::to_owned)
}
