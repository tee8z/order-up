//! Pure order-desk detail view builder.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::actor::CONTROLLER_ACTOR;
use crate::kinds::{is_core_type, is_stageful_type, KindChoice, RouteEntry};
use crate::model::{
    AmendmentRow, OfferRow, OrderIssue, OrderRecord, OrderState, SplitReceiptRow, SPLIT_OPEN,
};
use crate::offers::DescribedOffer;
use crate::stations::{is_stopped_stage, DerivedStation, OrderRunRef, OrderStatus, PASSED_REASON};

const KIND_MOVES: &[&str] = &["change_kind", "accept_version"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderDetailHeader {
    pub id: String,
    pub kind: String,
    #[serde(rename = "kindVersion")]
    pub kind_version: i64,
    #[serde(rename = "kindName")]
    pub kind_name: String,
    pub state: OrderState,
    pub title: String,
    #[serde(rename = "routeRev")]
    pub route_rev: i64,
    pub issues: Vec<OrderIssue>,
    pub target: String,
    pub created: String,
    pub updated: String,
    #[serde(rename = "splitFrom")]
    pub split_from: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedStation {
    pub key: String,
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedRoute {
    pub kind: String,
    pub name: String,
    pub version: i64,
    pub stations: Vec<PlannedStation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionAllowance {
    pub allowed: bool,
    pub why: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeskStation {
    #[serde(flatten)]
    pub derived: DerivedStation,
    pub pipeline: bool,
    pub planned: bool,
    pub record: Option<ActionAllowance>,
    pub skip: Option<ActionAllowance>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedActualRow {
    pub planned: Option<PlannedStation>,
    pub actual: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeskAmendment {
    pub id: String,
    pub action: String,
    #[serde(rename = "fromRev")]
    pub from_rev: i64,
    #[serde(rename = "toRev")]
    pub to_rev: Option<i64>,
    pub actor: String,
    pub reason: String,
    pub at: String,
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SoftRuleRecord {
    pub key: String,
    pub name: String,
    pub entry: String,
    pub reason: String,
    pub at: Option<String>,
    pub recorded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfferHistoryItem {
    pub kind: String,
    #[serde(rename = "fromVersion")]
    pub from_version: i64,
    #[serde(rename = "toVersion")]
    pub to_version: i64,
    pub state: String,
    pub offered: String,
    #[serde(rename = "decidedBy")]
    pub decided_by: Option<String>,
    #[serde(rename = "decidedAt")]
    pub decided_at: Option<String>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeskSplit {
    pub rev: i64,
    pub status: String,
    pub title: Option<String>,
    pub kind: Option<String>,
    #[serde(rename = "kindName")]
    pub kind_name: Option<String>,
    pub issue: Option<String>,
    pub child: Option<String>,
    pub updated: String,
    pub waiting: bool,
    pub retry: bool,
    pub abandon: bool,
    pub advice: Option<String>,
}

/// Complete read-only work-order detail view matching `order_desk.py::detail`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderDetail {
    pub order: OrderDetailHeader,
    pub run: Option<OrderRunRef>,
    #[serde(rename = "runStopped")]
    pub run_stopped: bool,
    pub current: Option<String>,
    pub complete: bool,
    pub planned: PlannedRoute,
    pub stations: Vec<DeskStation>,
    pub rows: Vec<PlannedActualRow>,
    pub amendments: Vec<DeskAmendment>,
    #[serde(rename = "softRules")]
    pub soft_rules: Vec<SoftRuleRecord>,
    pub offer: Option<DescribedOffer>,
    pub offers: Vec<OfferHistoryItem>,
    pub splits: Vec<DeskSplit>,
    pub held: Option<String>,
    pub kinds: Vec<KindChoice>,
}

/// Human-readable one-line summary of an amendment (`order_desk.py::summary`).
pub fn amendment_summary(
    row: &AmendmentRow,
    station_names: &HashMap<String, String>,
    kind_names: &HashMap<String, String>,
) -> String {
    amendment_summary_with(row, station_names, |val| {
        kind_names.get(val).map(String::as_str)
    })
}

fn amendment_summary_with<'a>(
    row: &AmendmentRow,
    station_names: &HashMap<String, String>,
    kind_lookup: impl Fn(&str) -> Option<&'a str>,
) -> String {
    let detail = &row.detail;
    let name = |key: &str| -> String {
        station_names
            .get(key)
            .cloned()
            .unwrap_or_else(|| key.to_owned())
    };
    let kind = |val: &str| -> String { kind_lookup(val).unwrap_or(val).to_owned() };
    match row.action.as_str() {
        "add" => {
            let st_name = detail
                .get("station")
                .and_then(|s| s.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let after = detail.get("after").and_then(Value::as_str).unwrap_or("");
            format!("Added {st_name} after {}", name(after))
        }
        "skip" => {
            let stations: Vec<String> = detail
                .get("stations")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).map(name).collect())
                .unwrap_or_default();
            format!("Skipped {}", stations.join(", "))
        }
        "reorder" => {
            let to: Vec<String> = detail
                .get("to")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).map(name).collect())
                .unwrap_or_default();
            format!("Reordered the pending stations: {}", to.join(" → "))
        }
        "change_kind" => {
            let mut moved = Vec::new();
            for (part, word) in [
                ("added", "new ahead"),
                ("skipped", "skipped as passed"),
                ("dropped", "dropped"),
            ] {
                if let Some(arr) = detail.get(part).and_then(Value::as_array) {
                    if !arr.is_empty() {
                        moved.push(format!("{} {word}", arr.len()));
                    }
                }
            }
            let from_kind = detail
                .get("from")
                .and_then(|f| f.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let from_ver = detail
                .get("from")
                .and_then(|f| f.get("version"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let to_kind = detail
                .get("to")
                .and_then(|t| t.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let to_ver = detail
                .get("to")
                .and_then(|t| t.get("version"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let suffix = if moved.is_empty() {
                String::new()
            } else {
                format!(" ({})", moved.join(", "))
            };
            format!(
                "Changed kind from {} v{from_ver} to {} v{to_ver}{suffix}",
                kind(from_kind),
                kind(to_kind)
            )
        }
        "accept_version" => {
            let to_kind = detail
                .get("to")
                .and_then(|t| t.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let to_ver = detail
                .get("to")
                .and_then(|t| t.get("version"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            format!("Accepted {} version {to_ver}", kind(to_kind))
        }
        "decline_version" => {
            let k = detail.get("kind").and_then(Value::as_str).unwrap_or("");
            let to_ver = detail.get("to").and_then(Value::as_i64).unwrap_or(0);
            let from_ver = detail.get("from").and_then(Value::as_i64).unwrap_or(0);
            format!(
                "Declined {} version {to_ver}; the order stays on version {from_ver}",
                kind(k)
            )
        }
        "split" => {
            let k = detail.get("kind").and_then(Value::as_str).unwrap_or("");
            let issue = detail.get("issue").and_then(Value::as_str).unwrap_or("");
            format!("Split off a {} order with issue {issue}", kind(k))
        }
        "abandon_split" => {
            let rev = detail.get("rev").and_then(Value::as_i64).unwrap_or(0);
            let suffix = detail
                .get("issue")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(|issue| format!(" (issue {issue} belongs to no order)"))
                .unwrap_or_default();
            format!("Abandoned the split asked at revision {rev}{suffix}")
        }
        other => {
            let replaced = other.replace('_', " ");
            let mut chars = replaced.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        }
    }
}

/// Pair planned and actual stations (`order_desk.py::rows`).
pub fn planned_actual_rows(
    planned: &[PlannedStation],
    actual: &[DerivedStation],
) -> Vec<PlannedActualRow> {
    let by_key: HashMap<&str, &PlannedStation> =
        planned.iter().map(|s| (s.key.as_str(), s)).collect();
    let mut table: Vec<PlannedActualRow> = actual
        .iter()
        .map(|item| PlannedActualRow {
            planned: by_key.get(item.key.as_str()).copied().cloned(),
            actual: Some(item.key.clone()),
        })
        .collect();
    let present: HashSet<&str> = actual.iter().map(|item| item.key.as_str()).collect();
    for (index, station) in planned.iter().enumerate() {
        if present.contains(station.key.as_str()) {
            continue;
        }
        let mut position = 0;
        for earlier in planned[..index].iter().rev() {
            if let Some(found) = table
                .iter()
                .position(|row| row.planned.as_ref().is_some_and(|p| p.key == earlier.key))
            {
                position = found + 1;
                break;
            }
        }
        table.insert(
            position,
            PlannedActualRow {
                planned: Some(station.clone()),
                actual: None,
            },
        );
    }
    table
}

fn soft_rule_records(status: &OrderStatus) -> Vec<SoftRuleRecord> {
    let mut found = Vec::new();
    for item in &status.stations {
        let rows_here: Vec<_> = item
            .evidence
            .iter()
            .filter(|row| row.actor == CONTROLLER_ACTOR)
            .collect();
        for row in &rows_here {
            found.push(SoftRuleRecord {
                key: item.key.clone(),
                name: item.name.clone(),
                entry: row.entry.clone(),
                reason: row.reason.clone(),
                at: Some(row.at.clone()),
                recorded: true,
            });
        }
        if item.derived && !rows_here.iter().any(|r| r.entry == "skipped") {
            found.push(SoftRuleRecord {
                key: item.key.clone(),
                name: item.name.clone(),
                entry: "skipped".to_owned(),
                reason: PASSED_REASON.to_owned(),
                at: None,
                recorded: false,
            });
        }
    }
    found
}

fn split_advice(row: &SplitReceiptRow) -> String {
    let title = row
        .identity
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("");
    if row.status == "rejected" {
        return "The tracker refused this issue. Retry asks again with the same details. Abandon frees this \
                revision for a different split."
            .to_owned();
    }
    if let Some(ref issue) = row.identifier {
        if !issue.is_empty() {
            return format!("Issue {issue} exists. Retry links it and makes the new order.");
        }
    }
    format!(
        "The tracker has not confirmed the issue “{title}”. Retry looks for it first and links it if it is \
         there. If Retry says it was not found, look for it in the tracker project: if it is not there, \
         Abandon here and split again, or confirm its absence with the controller’s rpc command on the \
         builder (confirmed_absent) to ask again with the same details."
    )
}

/// Inputs required to assemble an [`OrderDetail`] purely in memory.
pub struct OrderDetailInput {
    pub order: OrderRecord,
    pub status: OrderStatus,
    pub first_route: Vec<RouteEntry>,
    pub amendments: Vec<AmendmentRow>,
    pub offer: Option<DescribedOffer>,
    pub offer_history: Vec<OfferRow>,
    pub station_names: HashMap<String, String>,
    pub kinds_now: Vec<KindChoice>,
    pub receipts: Vec<SplitReceiptRow>,
    pub waiting_split: Option<SplitReceiptRow>,
}

/// Exact port of `order_desk.py::detail`.
pub fn build_order_detail(input: OrderDetailInput) -> OrderDetail {
    let OrderDetailInput {
        order,
        status,
        first_route,
        amendments,
        offer,
        offer_history,
        station_names,
        kinds_now,
        receipts,
        waiting_split,
    } = input;

    let kind_names: HashMap<&str, &str> = kinds_now
        .iter()
        .map(|k| (k.kind.as_str(), k.name.as_str()))
        .collect();

    let stopped = status
        .run
        .as_ref()
        .is_some_and(|r| is_stopped_stage(&r.stage));
    let is_open = order.state == OrderState::Open;

    let first_move = amendments
        .iter()
        .find(|row| KIND_MOVES.contains(&row.action.as_str()));
    let (planned_kind, planned_version) = if let Some(row) = first_move {
        let k = row
            .detail
            .get("from")
            .and_then(|f| f.get("kind"))
            .and_then(Value::as_str)
            .unwrap_or(&order.kind)
            .to_owned();
        let v = row
            .detail
            .get("from")
            .and_then(|f| f.get("version"))
            .and_then(Value::as_i64)
            .unwrap_or(order.kind_version);
        (k, v)
    } else {
        (order.kind.clone(), order.kind_version)
    };
    let planned_stations: Vec<PlannedStation> = first_route
        .into_iter()
        .map(|entry| PlannedStation {
            key: entry.key,
            name: entry.station.name,
            kind: entry.station.kind,
        })
        .collect();
    let planned_name = kind_names
        .get(planned_kind.as_str())
        .copied()
        .unwrap_or(planned_kind.as_str())
        .to_owned();
    let planned = PlannedRoute {
        name: planned_name,
        kind: planned_kind,
        version: planned_version,
        stations: planned_stations,
    };

    let rows = planned_actual_rows(&planned.stations, &status.stations);
    let soft_rules = soft_rule_records(&status);

    let planned_keys: HashSet<&str> = planned.stations.iter().map(|s| s.key.as_str()).collect();
    let mut shown = Vec::with_capacity(status.stations.len());
    let mut first_unsettled_stageful_name: Option<String> = None;
    for item in status.stations {
        let pipeline = is_stageful_type(&item.kind);
        let settled = item.status.is_settled();
        let record = if is_core_type(&item.kind) && !settled && is_open {
            Some(
                if let Some(ref behind_name) = first_unsettled_stageful_name {
                    ActionAllowance {
                        allowed: false,
                        why: Some(format!("Record it after the run passes {behind_name}.")),
                    }
                } else {
                    ActionAllowance {
                        allowed: true,
                        why: None,
                    }
                },
            )
        } else {
            None
        };
        let skip = if !settled && is_open {
            Some(if pipeline && !stopped {
                ActionAllowance {
                    allowed: false,
                    why: Some(
                        "The pipeline runs this station. Skip it only after the order’s run stopped."
                            .to_owned(),
                    ),
                }
            } else {
                ActionAllowance {
                    allowed: true,
                    why: None,
                }
            })
        } else {
            None
        };
        if first_unsettled_stageful_name.is_none() && pipeline && !settled {
            first_unsettled_stageful_name = Some(item.name.clone());
        }
        let is_planned = planned_keys.contains(item.key.as_str());
        shown.push(DeskStation {
            derived: item,
            pipeline,
            planned: is_planned,
            record,
            skip,
        });
    }

    let held = waiting_split.as_ref().map(|w| {
        format!(
            "A split asked at revision {} is waiting for its tracker issue. Retry it or abandon \
             it before another change.",
            w.rev
        )
    });

    let splits: Vec<DeskSplit> = receipts
        .into_iter()
        .map(|row| {
            let title = row
                .identity
                .get("title")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let kind = row
                .identity
                .get("kind")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let kind_name = kind
                .as_deref()
                .map(|k| kind_names.get(k).copied().unwrap_or(k).to_owned());
            let current =
                is_open && row.rev == order.route_rev && SPLIT_OPEN.contains(&row.status.as_str());
            let advice = current.then(|| split_advice(&row));
            let waiting = waiting_split.as_ref().is_some_and(|w| w.rev == row.rev);
            DeskSplit {
                rev: row.rev,
                status: row.status,
                title,
                kind,
                kind_name,
                issue: row.identifier,
                child: row.child_id,
                updated: row.updated,
                waiting,
                retry: current,
                abandon: current,
                advice,
            }
        })
        .collect();

    let desk_amendments = amendments
        .into_iter()
        .map(|row| {
            let summary =
                amendment_summary_with(&row, &station_names, |k| kind_names.get(k).copied());
            DeskAmendment {
                id: row.id,
                action: row.action,
                from_rev: row.from_rev,
                to_rev: row.to_rev,
                actor: row.actor,
                reason: row.reason,
                at: row.at,
                summary,
            }
        })
        .collect();
    let order_kind_name = kind_names
        .get(order.kind.as_str())
        .copied()
        .unwrap_or(order.kind.as_str())
        .to_owned();
    let offers = offer_history
        .into_iter()
        .map(|row| OfferHistoryItem {
            kind: row.kind,
            from_version: row.from_version,
            to_version: row.to_version,
            state: row.state,
            offered: row.offered,
            decided_by: row.decided_by,
            decided_at: row.decided_at,
            reason: row.reason,
        })
        .collect();
    let other_kinds = kinds_now
        .into_iter()
        .filter(|k| k.kind != order.kind)
        .collect();

    OrderDetail {
        order: OrderDetailHeader {
            id: status.order.id,
            kind: status.order.kind,
            kind_version: status.order.kind_version,
            kind_name: order_kind_name,
            state: status.order.state,
            title: status.order.title,
            route_rev: status.order.route_rev,
            issues: status.order.issues,
            target: status.order.target,
            created: order.created,
            updated: order.updated,
            split_from: order.split_from,
        },
        run: status.run,
        run_stopped: stopped,
        current: status.current,
        complete: status.complete,
        planned,
        stations: shown,
        rows,
        amendments: desk_amendments,
        soft_rules,
        offer,
        offers,
        splits,
        held,
        kinds: other_kinds,
    }
}
