//! Pure route-amendment planners, station evidence validation, and canonical
//! JSON serialization.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::actor::{Actor, Decider};
use crate::kinds::{
    is_core_type, is_stageful_type, station_type, KindVersionRecord, RouteEntry, StationDef,
};
use crate::model::{EvidenceRow, OrderRecord, OrderState};
use crate::offers::{check_flow, fresh_key, proposal_summary, propose_version};
use crate::stations::{is_stopped_stage, OrderStatus, StationStatus};
use crate::{OrderUpError, Result};

pub const MAX_REASON_CHARS: usize = 2_000;
pub const MAX_PAYLOAD_BYTES: usize = 16 * 1024;
pub const MAX_SPLIT_TITLE_CHARS: usize = 200;
/// Kept comfortably below `sole_writer::durable::MAX_PAYLOAD` (8,192 bytes) so
/// valid `BeginSplit` commands always fit in the durable WAL journal alongside
/// title, reason, and metadata.
pub const MAX_SPLIT_DESCRIPTION_CHARS: usize = 4_000;

pub const KIND_CHANGED_REASON: &str = "kind changed after this point";

/// Canonical JSON serializer matching Python's
/// `json.dumps(val, sort_keys=True, separators=(',', ':'), ensure_ascii=False)`.
pub fn canonical_json(value: &Value) -> String {
    serde_json::to_string(&CanonicalValue(value)).expect("Value serialization never fails")
}

struct CanonicalValue<'a>(&'a Value);

impl Serialize for CanonicalValue<'_> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self.0 {
            Value::Null => serializer.serialize_unit(),
            Value::Bool(b) => serializer.serialize_bool(*b),
            Value::Number(n) => n.serialize(serializer),
            Value::String(s) => serializer.serialize_str(s),
            Value::Array(items) => {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(&CanonicalValue(item))?;
                }
                seq.end()
            }
            Value::Object(map) => {
                use serde::ser::SerializeMap;
                let mut entries: Vec<(&str, &Value)> =
                    map.iter().map(|(k, v)| (k.as_str(), v)).collect();
                entries.sort_unstable_by_key(|(a, _)| *a);
                let mut m = serializer.serialize_map(Some(entries.len()))?;
                for (k, v) in entries {
                    m.serialize_entry(k, &CanonicalValue(v))?;
                }
                m.end()
            }
        }
    }
}

/// Validates a kind/station/input identifier matching `kinds.py::NAME` (`[a-z][a-z0-9-]{0,31}`).
pub fn is_valid_name(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

pub fn validate_kind_name(raw: &str) -> Result<()> {
    if !is_valid_name(raw) {
        return Err(OrderUpError::InvalidInput(
            "Choose a kind of work by its name, such as refit".to_owned(),
        ));
    }
    Ok(())
}

pub fn validate_reason(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || raw.chars().count() > MAX_REASON_CHARS {
        return Err(OrderUpError::InvalidInput(
            "Give a reason of at most 2,000 characters".to_owned(),
        ));
    }
    Ok(trimmed.to_owned())
}

pub fn validate_payload(payload: &Value) -> Result<String> {
    if !payload.is_object() {
        return Err(OrderUpError::InvalidInput(
            "The evidence must be a JSON object of at most 16 KiB".to_owned(),
        ));
    }
    let canonical = canonical_json(payload);
    if canonical.len() > MAX_PAYLOAD_BYTES {
        return Err(OrderUpError::InvalidInput(
            "The evidence must be a JSON object of at most 16 KiB".to_owned(),
        ));
    }
    Ok(canonical)
}

pub fn validate_split_fields(
    title: &str,
    description: Option<&str>,
) -> Result<(String, Option<String>)> {
    let trimmed = title.trim();
    if trimmed.is_empty() || title.chars().count() > MAX_SPLIT_TITLE_CHARS {
        return Err(OrderUpError::InvalidInput(
            "Give the split order a title of at most 200 characters".to_owned(),
        ));
    }
    let desc = match description {
        Some(raw) => {
            if raw.chars().count() > MAX_SPLIT_DESCRIPTION_CHARS {
                return Err(OrderUpError::InvalidInput(
                    "The split order's description must be text of at most 4,000 characters"
                        .to_owned(),
                ));
            }
            let t = raw.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_owned())
            }
        }
        None => None,
    };
    Ok((trimmed.to_owned(), desc))
}

/// Validates a station definition added via `amend(add)` (`kinds.py::parse_station`).
pub fn validate_added_station(station: &StationDef) -> Result<()> {
    if !is_valid_name(&station.id) {
        return Err(OrderUpError::InvalidInput(
            "The added station: id must be a lower-case name such as \"repair\"".to_owned(),
        ));
    }
    if station.name.trim().is_empty() {
        return Err(OrderUpError::InvalidInput(format!(
            "The added station ({}): name must be text",
            station.id
        )));
    }
    if station_type(&station.kind).is_none() {
        return Err(OrderUpError::InvalidInput(format!(
            "The added station ({}): unknown station type {:?}",
            station.id, station.kind
        )));
    }
    if is_stageful_type(&station.kind) {
        return Err(OrderUpError::InvalidInput(format!(
            "{} is a pipeline station, and the pipeline runs its own. \
             Add a record, decision or software.deploy station.",
            station.kind
        )));
    }
    Decider::parse(&station.decider)?;
    for (field, names) in [
        ("needs", &station.needs),
        ("expects", &station.expects),
        ("produces", &station.produces),
    ] {
        let mut seen = HashSet::new();
        for name in names {
            if !is_valid_name(name) {
                return Err(OrderUpError::InvalidInput(format!(
                    "The added station ({}): {field} must be a list of lower-case names",
                    station.id
                )));
            }
            if !seen.insert(name.as_str()) {
                return Err(OrderUpError::InvalidInput(format!(
                    "The added station ({}): {field} lists {name} twice",
                    station.id
                )));
            }
        }
    }
    if station.task.is_some() {
        return Err(OrderUpError::InvalidInput(format!(
            "The added station ({}): only a software.build station names a task",
            station.id
        )));
    }
    Ok(())
}

/// Evidence entry kind accepted by `record_station`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RecordEntry {
    Produced,
    Note,
}

impl RecordEntry {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Produced => "produced",
            Self::Note => "note",
        }
    }
}

/// Validated inputs for recording evidence or a note on a station.
pub struct ValidatedRecord {
    pub station_name: String,
    pub entry: RecordEntry,
    pub reason: String,
    pub canonical_payload: String,
}

/// Exact port of `stations.py::record` validation checks (pure, before DB insert).
pub fn validate_record_station(
    status: &OrderStatus,
    station_key: &str,
    entry: RecordEntry,
    actor: &Actor,
    reason: &str,
    payload: &Value,
    expected_rev: Option<i64>,
) -> Result<ValidatedRecord> {
    if let Some(exp) = expected_rev {
        if exp < 1 {
            return Err(OrderUpError::InvalidInput(
                "Give the route revision the evidence is based on (expected_rev)".to_owned(),
            ));
        }
    }
    let clean_reason = validate_reason(reason)?;
    let canonical_payload = validate_payload(payload)?;

    if status.order.state != OrderState::Open {
        return Err(OrderUpError::InvalidInput(
            "This order is finished; its evidence no longer changes".to_owned(),
        ));
    }
    if let Some(exp) = expected_rev {
        if status.order.route_rev != exp {
            return Err(OrderUpError::RouteMoved(format!(
                "The order's route is at revision {}, not {exp}. Refresh the order and record the evidence again.",
                status.order.route_rev
            )));
        }
    }

    let Some(index) = status.stations.iter().position(|s| s.key == station_key) else {
        return Err(OrderUpError::InvalidInput(format!(
            "This order's route has no station {station_key}"
        )));
    };
    let item = &status.stations[index];
    if !is_core_type(&item.kind) {
        return Err(OrderUpError::InvalidInput(format!(
            "{} is shown from the run's own evidence; only record and decision stations take evidence here",
            item.name
        )));
    }

    if entry == RecordEntry::Produced {
        if !actor.permits(&item.decider) {
            return Err(OrderUpError::Forbidden(format!(
                "{} is decided by {}; record a note instead",
                item.name, item.decider
            )));
        }
        if item.kind == "decision" {
            let options = payload.get("options").and_then(Value::as_array);
            let choice = payload.get("choice").and_then(Value::as_str);
            let valid_options = options.is_some_and(|arr| {
                !arr.is_empty()
                    && arr
                        .iter()
                        .all(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
            });
            let choice_in_options = match (options, choice) {
                (Some(arr), Some(c)) => arr.iter().any(|v| v.as_str() == Some(c)),
                _ => false,
            };
            if !valid_options || !choice_in_options {
                return Err(OrderUpError::InvalidInput(
                    "A decision records its choice and the options it was chosen from".to_owned(),
                ));
            }
        }
        if let Some(behind) = status.stations[..index].iter().find(|earlier| {
            is_stageful_type(&earlier.kind)
                && !matches!(earlier.status, StationStatus::Done | StationStatus::Skipped)
        }) {
            return Err(OrderUpError::InvalidInput(format!(
                "The order's run has not finished {}. Record {} after the run passes it.",
                behind.name, item.name
            )));
        }
    }

    Ok(ValidatedRecord {
        station_name: item.name.clone(),
        entry,
        reason: clean_reason,
        canonical_payload,
    })
}

/// Kind metadata updated on `orders` by `change_kind` or `accept_version`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KindUpdate {
    pub kind: String,
    pub version: i64,
    pub sha256: String,
    pub inputs: Vec<String>,
}

/// One skip evidence row generated by an amendment plan.
#[derive(Debug, Clone)]
pub struct PlannedSkip {
    pub station_key: String,
    pub payload: Value,
    pub reason: Option<String>,
}

/// What one route-changing amendment writes atomically.
#[derive(Debug, Clone)]
pub struct AmendmentPlan {
    pub action: &'static str,
    pub route: Vec<RouteEntry>,
    pub detail: Value,
    pub changes: HashMap<String, StationStatus>,
    pub skips: Vec<PlannedSkip>,
    pub kind_update: Option<KindUpdate>,
    pub offer_accepted: Option<i64>,
    pub message: String,
}

fn same_station(old: &StationDef, new: &StationDef) -> bool {
    old.kind == new.kind && (!is_core_type(&new.kind) || old.id == new.id)
}

/// Checks that `order` is open and at `expected_rev` (`amendments.py::_current`).
pub fn check_current_rev(order: &OrderRecord, expected_rev: i64) -> Result<()> {
    if expected_rev < 1 {
        return Err(OrderUpError::InvalidInput(
            "Give the route revision the amendment is based on (expected_rev)".to_owned(),
        ));
    }
    if order.state != OrderState::Open {
        return Err(OrderUpError::InvalidInput(
            "This order is finished; its route no longer changes".to_owned(),
        ));
    }
    if order.route_rev != expected_rev {
        return Err(OrderUpError::RouteMoved(format!(
            "The order's route is at revision {}, not {expected_rev}. Refresh the order and amend it again.",
            order.route_rev
        )));
    }
    Ok(())
}

/// Exact port of `amendments.py::_add` + `check_flow`.
#[allow(clippy::too_many_arguments)]
pub fn plan_add(
    order: &OrderRecord,
    route: &[RouteEntry],
    status: &OrderStatus,
    keys_used: &HashMap<String, Option<String>>,
    held: &HashSet<String>,
    after: &str,
    station: StationDef,
    amendment_id: &str,
) -> Result<AmendmentPlan> {
    validate_added_station(&station)?;
    let Some(pos) = route.iter().position(|e| e.key == after) else {
        return Err(OrderUpError::InvalidInput(format!(
            "This order's route has no station {after}"
        )));
    };
    let previous_name = status
        .stations
        .iter()
        .find(|s| s.key == after)
        .map(|s| s.name.as_str())
        .unwrap_or(after);
    let taken: HashSet<String> = route.iter().map(|e| e.key.clone()).collect();
    let key = fresh_key(&station.id, keys_used, &taken, None);
    let entry = RouteEntry {
        key: key.clone(),
        origin: "added".to_owned(),
        version: None,
        amendment: Some(amendment_id.to_owned()),
        station: station.clone(),
    };
    let mut new_route = Vec::with_capacity(route.len() + 1);
    new_route.extend_from_slice(&route[..=pos]);
    new_route.push(entry);
    new_route.extend_from_slice(&route[pos + 1..]);

    let before_status = status_map(status);
    let mut after_status = before_status.clone();
    after_status.insert(key.clone(), StationStatus::Pending);
    check_flow(
        route,
        &new_route,
        &before_status,
        &after_status,
        &order.inputs,
        &order.inputs,
        held,
    )?;

    let mut changes = HashMap::new();
    changes.insert(key.clone(), StationStatus::Pending);
    Ok(AmendmentPlan {
        action: "add",
        route: new_route,
        detail: json!({
            "key": key,
            "after": after,
            "station": station,
        }),
        changes,
        skips: Vec::new(),
        kind_update: None,
        offer_accepted: None,
        message: format!("Added {} after {previous_name}.", station.name),
    })
}

/// Exact port of `amendments.py::_skip` + `check_flow`.
pub fn plan_skip(
    order: &OrderRecord,
    route: &[RouteEntry],
    status: &OrderStatus,
    held: &HashSet<String>,
    station_keys: &[String],
    amendment_id: &str,
) -> Result<AmendmentPlan> {
    if station_keys.is_empty() {
        return Err(OrderUpError::InvalidInput(
            "List the stations to skip, each once".to_owned(),
        ));
    }
    let unique: HashSet<&str> = station_keys.iter().map(String::as_str).collect();
    if unique.len() != station_keys.len() {
        return Err(OrderUpError::InvalidInput(
            "List the stations to skip, each once".to_owned(),
        ));
    }

    let stopped = status
        .run
        .as_ref()
        .is_some_and(|r| is_stopped_stage(&r.stage));
    let mut skips = Vec::with_capacity(station_keys.len());
    let mut changes = HashMap::new();
    let mut names = Vec::with_capacity(station_keys.len());
    let mut has_run_skip = false;

    for key in station_keys {
        let Some(item) = status.stations.iter().find(|s| &s.key == key) else {
            return Err(OrderUpError::InvalidInput(format!(
                "This order's route has no station {key}"
            )));
        };
        if item.status == StationStatus::Done {
            return Err(OrderUpError::InvalidInput(format!(
                "{} is done; its evidence stands",
                item.name
            )));
        }
        if item.status == StationStatus::Skipped {
            return Err(OrderUpError::InvalidInput(format!(
                "{} is already skipped",
                item.name
            )));
        }
        let entry = route
            .iter()
            .find(|e| &e.key == key)
            .ok_or_else(|| OrderUpError::InvalidInput(format!("missing route station {key}")))?;
        if is_stageful_type(&entry.station.kind) {
            if !stopped {
                let state_msg = match &status.run {
                    None => "The order has no run yet.".to_owned(),
                    Some(r) => format!("The order's run is {}.", r.stage.replace('_', " ")),
                };
                return Err(OrderUpError::InvalidInput(format!(
                    "{} is a pipeline station. It can be skipped only after the order's run stopped. {state_msg}",
                    item.name
                )));
            }
            let run = status.run.as_ref().expect("stopped implies run exists");
            has_run_skip = true;
            skips.push(PlannedSkip {
                station_key: key.clone(),
                payload: json!({
                    "amendment": amendment_id,
                    "run": run.id,
                    "attempt": run.attempt,
                }),
                reason: None,
            });
        } else {
            skips.push(PlannedSkip {
                station_key: key.clone(),
                payload: json!({ "amendment": amendment_id }),
                reason: None,
            });
        }
        changes.insert(key.clone(), StationStatus::Skipped);
        names.push(item.name.clone());
    }

    let before_status = status_map(status);
    let mut after_status = before_status.clone();
    for (k, v) in &changes {
        after_status.insert(k.clone(), *v);
    }
    check_flow(
        route,
        route,
        &before_status,
        &after_status,
        &order.inputs,
        &order.inputs,
        held,
    )?;

    let mut detail = Map::new();
    detail.insert("stations".to_owned(), json!(station_keys));
    if has_run_skip {
        if let Some(ref run) = status.run {
            detail.insert("run".to_owned(), json!(run.id));
            detail.insert("attempt".to_owned(), json!(run.attempt));
        }
    }

    Ok(AmendmentPlan {
        action: "skip",
        route: route.to_vec(),
        detail: Value::Object(detail),
        changes,
        skips,
        kind_update: None,
        offer_accepted: None,
        message: format!("Skipped {}.", names.join(", ")),
    })
}

/// Exact port of `amendments.py::_reorder` + `check_flow`.
pub fn plan_reorder(
    order: &OrderRecord,
    route: &[RouteEntry],
    status: &OrderStatus,
    held: &HashSet<String>,
    new_pending_order: &[String],
) -> Result<AmendmentPlan> {
    let pending: Vec<String> = status
        .stations
        .iter()
        .filter(|s| s.status == StationStatus::Pending)
        .map(|s| s.key.clone())
        .collect();
    let pending_set: HashSet<&str> = pending.iter().map(String::as_str).collect();
    let provided_set: HashSet<&str> = new_pending_order.iter().map(String::as_str).collect();
    if new_pending_order.len() != pending.len() || provided_set != pending_set {
        let listed = if pending.is_empty() {
            "none".to_owned()
        } else {
            pending.join(", ")
        };
        return Err(OrderUpError::InvalidInput(format!(
            "List each pending station once, in the new order: {listed}"
        )));
    }
    if new_pending_order == pending {
        return Err(OrderUpError::InvalidInput(
            "The pending stations are already in this order".to_owned(),
        ));
    }

    let entries: HashMap<&str, &RouteEntry> = route.iter().map(|e| (e.key.as_str(), e)).collect();
    let slots: Vec<usize> = route
        .iter()
        .enumerate()
        .filter(|(_, e)| pending_set.contains(e.key.as_str()))
        .map(|(idx, _)| idx)
        .collect();

    let mut new_route = route.to_vec();
    for (&slot, key) in slots.iter().zip(new_pending_order.iter()) {
        if new_route[slot].key != *key {
            let incoming = entries[key.as_str()];
            let existing = &new_route[slot];
            for candidate in [incoming, existing] {
                if is_stageful_type(&candidate.station.kind) {
                    return Err(OrderUpError::InvalidInput(format!(
                        "{} is a pipeline station, and the pipeline keeps its own order. \
                         Reorder record, decision and software.deploy stations only.",
                        candidate.station.name
                    )));
                }
            }
        }
        new_route[slot] = entries[key.as_str()].clone();
    }

    let before_status = status_map(status);
    check_flow(
        route,
        &new_route,
        &before_status,
        &before_status,
        &order.inputs,
        &order.inputs,
        held,
    )?;

    Ok(AmendmentPlan {
        action: "reorder",
        route: new_route,
        detail: json!({
            "from": pending,
            "to": new_pending_order,
        }),
        changes: HashMap::new(),
        skips: Vec::new(),
        kind_update: None,
        offer_accepted: None,
        message: "Reordered the pending stations.".to_owned(),
    })
}

/// Exact port of `amendments.py::_change_kind` + `check_flow`.
pub fn plan_change_kind(
    order: &OrderRecord,
    route: &[RouteEntry],
    status: &OrderStatus,
    keys_used: &HashMap<String, Option<String>>,
    held: &HashSet<String>,
    target: &KindVersionRecord,
    amendment_id: &str,
) -> Result<AmendmentPlan> {
    validate_kind_name(&target.kind)?;
    if target.kind == order.kind {
        return Err(OrderUpError::InvalidInput(format!(
            "The order is already a {} order. A newer version of its kind is offered separately.",
            target.kind
        )));
    }
    let items: HashMap<&str, &crate::stations::DerivedStation> = status
        .stations
        .iter()
        .map(|s| (s.key.as_str(), s))
        .collect();
    let new_stations = &target.definition.stations;

    let mut kept: Vec<&RouteEntry> = Vec::new();
    let mut passed: Vec<bool> = Vec::new();
    for entry in route {
        let Some(item) = items.get(entry.key.as_str()) else {
            continue;
        };
        if matches!(item.status, StationStatus::Done | StationStatus::Skipped) {
            kept.push(entry);
            passed.push(item.status == StationStatus::Done || item.derived);
        } else if matches!(item.status, StationStatus::Active | StationStatus::Stopped)
            && new_stations
                .iter()
                .any(|st| same_station(&entry.station, st))
        {
            kept.push(entry);
            passed.push(true);
        }
    }

    let mut matched: HashMap<usize, usize> = HashMap::new();
    for (idx, entry) in kept.iter().enumerate() {
        if let Some(pos) = new_stations
            .iter()
            .enumerate()
            .position(|(j, st)| !matched.contains_key(&j) && same_station(&entry.station, st))
        {
            matched.insert(pos, idx);
        }
    }
    let reached: isize = matched
        .iter()
        .filter_map(|(&j, &idx)| passed[idx].then_some(j as isize))
        .max()
        .unwrap_or(-1);

    let mut taken: HashSet<String> = kept.iter().map(|e| e.key.clone()).collect();
    let mut new_route = Vec::new();
    let mut flushed = 0usize;
    let mut changes = HashMap::new();
    let mut skips = Vec::new();
    let mut added = Vec::new();
    let mut skipped = Vec::new();

    for (j, station) in new_stations.iter().enumerate() {
        if let Some(&idx) = matched.get(&j) {
            while flushed <= idx {
                new_route.push(kept[flushed].clone());
                flushed += 1;
            }
            continue;
        }
        let key = fresh_key(&station.id, keys_used, &taken, Some(&station.kind));
        taken.insert(key.clone());
        new_route.push(RouteEntry {
            key: key.clone(),
            origin: "kind-change".to_owned(),
            version: None,
            amendment: Some(amendment_id.to_owned()),
            station: station.clone(),
        });
        if (j as isize) < reached {
            changes.insert(key.clone(), StationStatus::Skipped);
            skips.push(PlannedSkip {
                station_key: key.clone(),
                payload: json!({ "amendment": amendment_id }),
                reason: Some(KIND_CHANGED_REASON.to_owned()),
            });
            skipped.push(key);
        } else {
            changes.insert(key.clone(), StationStatus::Pending);
            added.push(key);
        }
    }
    while flushed < kept.len() {
        new_route.push(kept[flushed].clone());
        flushed += 1;
    }

    let mut inputs = order.inputs.clone();
    for inp in &target.definition.inputs {
        if !inputs.contains(inp) {
            inputs.push(inp.clone());
        }
    }

    let before_status = status_map(status);
    let mut after_status = before_status.clone();
    for (k, v) in &changes {
        after_status.insert(k.clone(), *v);
    }
    check_flow(
        route,
        &new_route,
        &before_status,
        &after_status,
        &order.inputs,
        &inputs,
        held,
    )?;

    let kept_keys: Vec<String> = kept.iter().map(|e| e.key.clone()).collect();
    let dropped_keys: Vec<String> = route
        .iter()
        .filter(|e| !taken.contains(&e.key))
        .map(|e| e.key.clone())
        .collect();
    let detail = json!({
        "from": { "kind": order.kind, "version": order.kind_version, "sha256": order.kind_sha256 },
        "to": { "kind": target.kind, "version": target.version, "sha256": target.sha256 },
        "kept": kept_keys,
        "skipped": skipped,
        "added": added,
        "dropped": dropped_keys,
    });
    let kept_s = if kept.len() == 1 { "" } else { "s" };
    let added_s = if added.len() == 1 { "" } else { "s" };
    let message = format!(
        "The order is now a {} order (version {}). It kept {} station{kept_s}, skipped {} it had passed, and has {} new station{added_s} ahead.",
        target.definition.name,
        target.version,
        kept.len(),
        skipped.len(),
        added.len(),
    );

    Ok(AmendmentPlan {
        action: "change_kind",
        route: new_route,
        detail,
        changes,
        skips,
        kind_update: Some(KindUpdate {
            kind: target.kind.clone(),
            version: target.version,
            sha256: target.sha256.clone(),
            inputs,
        }),
        offer_accepted: None,
        message,
    })
}

/// Exact port of `amendments.py::_accept_version` + `check_flow`.
#[allow(clippy::too_many_arguments)]
pub fn plan_accept_version(
    order: &OrderRecord,
    route: &[RouteEntry],
    status: &OrderStatus,
    evidence: &[EvidenceRow],
    keys_used: &HashMap<String, Option<String>>,
    held: &HashSet<String>,
    target: &KindVersionRecord,
    amendment_id: &str,
) -> Result<AmendmentPlan> {
    let mut proposal = propose_version(order, route, status, target, evidence, keys_used);
    // Stamp amendment_id onto version-changed/added route entries just like amendments.py::propose.
    for entry in &mut proposal.route {
        if entry.origin == "version" {
            entry.amendment = Some(amendment_id.to_owned());
        }
    }

    let before_status = status_map(status);
    let mut after_status = before_status.clone();
    for (k, v) in &proposal.changes {
        after_status.insert(k.clone(), *v);
    }
    check_flow(
        route,
        &proposal.route,
        &before_status,
        &after_status,
        &order.inputs,
        &proposal.inputs,
        held,
    )?;

    let skips: Vec<PlannedSkip> = proposal
        .detail
        .skipped
        .iter()
        .map(|key| PlannedSkip {
            station_key: key.clone(),
            payload: json!({
                "amendment": amendment_id,
                "version": target.version,
            }),
            reason: Some(format!(
                "version {} added this station after the order passed this point",
                target.version
            )),
        })
        .collect();

    let detail = json!({
        "from": { "kind": order.kind, "version": order.kind_version, "sha256": order.kind_sha256 },
        "to": { "kind": target.kind, "version": target.version, "sha256": target.sha256 },
        "kept": proposal.detail.kept,
        "changed": proposal.detail.changed,
        "unchanged": proposal.detail.unchanged,
        "added": proposal.detail.added,
        "skipped": proposal.detail.skipped,
        "dropped": proposal.detail.dropped,
    });
    let message = format!(
        "The order now follows {} version {}. {} Done and skipped stations are unchanged.",
        target.definition.name,
        target.version,
        proposal_summary(&proposal.detail),
    );

    Ok(AmendmentPlan {
        action: "accept_version",
        route: proposal.route,
        detail,
        changes: proposal.changes,
        skips,
        kind_update: Some(KindUpdate {
            kind: order.kind.clone(),
            version: target.version,
            sha256: target.sha256.clone(),
            inputs: proposal.inputs,
        }),
        offer_accepted: Some(target.version),
        message,
    })
}

fn status_map(status: &OrderStatus) -> HashMap<String, StationStatus> {
    status
        .stations
        .iter()
        .map(|s| (s.key.clone(), s.status))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_json_sorts_nested_keys_without_whitespace() {
        let val = json!({"z": 1, "a": {"d": true, "b": [2, 1]}});
        assert_eq!(canonical_json(&val), r#"{"a":{"b":[2,1],"d":true},"z":1}"#);
        let complex = json!({
            "u": "quote\"slash\\line\n🦀",
            "n": null,
            "arr": [{"b": 2, "a": 1}, [], {}],
            "f": -42,
        });
        assert_eq!(
            canonical_json(&complex),
            r#"{"arr":[{"a":1,"b":2},[],{}],"f":-42,"n":null,"u":"quote\"slash\\line\n🦀"}"#
        );
    }

    #[test]
    fn validate_added_station_rejects_pipeline_types() {
        let st = StationDef {
            id: "build".to_owned(),
            name: "Build".to_owned(),
            kind: "software.build".to_owned(),
            needs: vec![],
            expects: vec![],
            produces: vec![],
            decider: "agent".to_owned(),
            task: None,
            segment: None,
            segment_version: None,
            fanout: None,
        };
        assert!(validate_added_station(&st).is_err());

        let ok = StationDef {
            id: "signoff".to_owned(),
            name: "Sign off".to_owned(),
            kind: "decision".to_owned(),
            needs: vec!["candidate".to_owned()],
            expects: vec![],
            produces: vec!["approval".to_owned()],
            decider: "owner".to_owned(),
            task: None,
            segment: None,
            segment_version: None,
            fanout: None,
        };
        assert!(validate_added_station(&ok).is_ok());
    }
}
