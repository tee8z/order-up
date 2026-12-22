//! Pure version-offer proposal and input-flow check.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::kinds::{is_core_type, KindVersionRecord, RouteEntry, StationDef};
use crate::model::{EvidenceRow, OfferRow, OrderRecord, OrderState};
use crate::stations::{OrderStatus, StationStatus};
use crate::{OrderUpError, Result};

/// Described changes for an open version offer (`offers.py::describe`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfferChanges {
    pub kept: Vec<String>,
    pub changed: Vec<String>,
    pub unchanged: Vec<String>,
    pub added: Vec<String>,
    pub skipped: Vec<String>,
    pub dropped: Vec<String>,
}

impl OfferChanges {
    pub fn is_no_change(&self) -> bool {
        self.changed.is_empty()
            && self.added.is_empty()
            && self.skipped.is_empty()
            && self.dropped.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfferStationPreview {
    pub key: String,
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub origin: String,
    pub status: StationStatus,
}

/// An open version offer described against the order's current route (`offers.py::describe`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribedOffer {
    pub kind: String,
    #[serde(rename = "fromVersion")]
    pub from_version: i64,
    #[serde(rename = "toVersion")]
    pub to_version: i64,
    pub offered: String,
    #[serde(rename = "basedOnRev")]
    pub based_on_rev: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changes: Option<OfferChanges>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stations: Option<Vec<OfferStationPreview>>,
    pub blocked: Option<String>,
}

/// Output of `amendments.py::propose`.
#[derive(Debug, Clone)]
pub struct VersionProposal {
    pub route: Vec<RouteEntry>,
    pub changes: HashMap<String, StationStatus>,
    pub detail: OfferChanges,
    pub inputs: Vec<String>,
}

fn same_station(old: &StationDef, new: &StationDef) -> bool {
    old.kind == new.kind && (!is_core_type(&new.kind) || old.id == new.id)
}

/// Exact port of `amendments.py::_fresh`.
pub fn fresh_key(
    base: &str,
    used: &HashMap<String, Option<String>>,
    taken: &HashSet<String>,
    reuse: Option<&str>,
) -> String {
    let base_ok = !taken.contains(base)
        && (!used.contains_key(base)
            || reuse.is_some_and(|r| used.get(base).and_then(|v| v.as_deref()) == Some(r)));
    if base_ok {
        return base.to_owned();
    }
    let mut number = 2u64;
    loop {
        let candidate = format!("{base}-{number}");
        if !used.contains_key(&candidate) && !taken.contains(&candidate) {
            return candidate;
        }
        number += 1;
    }
}

/// Exact port of `amendments.py::summary`.
pub fn proposal_summary(detail: &OfferChanges) -> String {
    let mut parts = Vec::new();
    for (list, word) in [
        (&detail.changed, "changed"),
        (&detail.added, "added"),
        (&detail.skipped, "added as skipped"),
        (&detail.dropped, "removed"),
    ] {
        if !list.is_empty() {
            parts.push(format!("{} {word}", list.len()));
        }
    }
    if parts.is_empty() {
        "No pending station changes.".to_owned()
    } else {
        format!("Pending stations: {}.", parts.join(", "))
    }
}

/// Exact port of `amendments.py::propose` (pure, read-only).
pub fn propose_version(
    order: &OrderRecord,
    route: &[RouteEntry],
    status: &OrderStatus,
    target: &KindVersionRecord,
    evidence: &[EvidenceRow],
    keys_used: &HashMap<String, Option<String>>,
) -> VersionProposal {
    let items: HashMap<&str, &crate::stations::DerivedStation> = status
        .stations
        .iter()
        .map(|s| (s.key.as_str(), s))
        .collect();
    let evidenced: HashSet<&str> = evidence.iter().map(|r| r.station_key.as_str()).collect();
    let version = target.version;
    let new = &target.definition.stations;

    let keep: Vec<bool> = route
        .iter()
        .map(|entry| {
            items
                .get(entry.key.as_str())
                .is_some_and(|s| s.status != StationStatus::Pending)
                || evidenced.contains(entry.key.as_str())
                || entry.origin == "added"
        })
        .collect();

    let mut matched_by_new: HashMap<usize, usize> = HashMap::new();
    let mut matched_new: HashSet<usize> = HashSet::new();
    for (i, entry) in route.iter().enumerate() {
        if entry.origin == "added" {
            continue;
        }
        if let Some(j) = new
            .iter()
            .enumerate()
            .position(|(j, st)| !matched_new.contains(&j) && same_station(&entry.station, st))
        {
            matched_by_new.insert(j, i);
            matched_new.insert(j);
        }
    }

    let mut taken: HashSet<String> = route
        .iter()
        .zip(keep.iter())
        .filter(|&(_, &kept)| kept)
        .map(|(entry, _)| entry.key.clone())
        .collect();
    for &i in matched_by_new.values() {
        taken.insert(route[i].key.clone());
    }

    let mut out: Vec<RouteEntry> = Vec::new();
    let mut emitted: HashSet<usize> = HashSet::new();
    let mut positions: HashMap<usize, usize> = HashMap::new();

    let flush = |upto_inclusive: Option<usize>,
                 out: &mut Vec<RouteEntry>,
                 emitted: &mut HashSet<usize>,
                 positions: &mut HashMap<usize, usize>| {
        let Some(upto) = upto_inclusive else {
            return;
        };
        for (i, entry) in route.iter().enumerate().take(upto + 1) {
            if keep[i] && emitted.insert(i) {
                positions.insert(out.len(), i);
                out.push(entry.clone());
            }
        }
    };

    let mut changed = Vec::new();
    let mut unchanged = Vec::new();
    let mut fresh = Vec::new();

    for (j, station) in new.iter().enumerate() {
        if let Some(&i) = matched_by_new.get(&j) {
            if keep[i] {
                flush(Some(i), &mut out, &mut emitted, &mut positions);
                continue;
            }
            flush(i.checked_sub(1), &mut out, &mut emitted, &mut positions);
            let entry = &route[i];
            if &entry.station == station {
                out.push(entry.clone());
                unchanged.push(entry.key.clone());
            } else {
                out.push(RouteEntry {
                    key: entry.key.clone(),
                    origin: "version".to_owned(),
                    version: Some(version),
                    amendment: None,
                    station: station.clone(),
                });
                changed.push(entry.key.clone());
            }
            continue;
        }
        let key = fresh_key(&station.id, keys_used, &taken, Some(&station.kind));
        taken.insert(key.clone());
        fresh.push((out.len(), key.clone()));
        out.push(RouteEntry {
            key,
            origin: "version".to_owned(),
            version: Some(version),
            amendment: None,
            station: station.clone(),
        });
    }
    flush(
        route.len().checked_sub(1),
        &mut out,
        &mut emitted,
        &mut positions,
    );

    let reached: isize = positions
        .iter()
        .filter_map(|(&index, &i)| {
            let st = items.get(route[i].key.as_str())?;
            if matches!(
                st.status,
                StationStatus::Done | StationStatus::Active | StationStatus::Stopped
            ) || st.derived
            {
                Some(index as isize)
            } else {
                None
            }
        })
        .max()
        .unwrap_or(-1);

    let mut changes = HashMap::new();
    let mut added = Vec::new();
    let mut skipped = Vec::new();
    for (index, key) in fresh {
        if (index as isize) < reached {
            changes.insert(key.clone(), StationStatus::Skipped);
            skipped.push(key);
        } else {
            changes.insert(key.clone(), StationStatus::Pending);
            added.push(key);
        }
    }

    let mut emitted_sorted: Vec<usize> = emitted.into_iter().collect();
    emitted_sorted.sort_unstable();
    let kept = emitted_sorted
        .into_iter()
        .map(|i| route[i].key.clone())
        .collect();
    let matched_old: HashSet<usize> = matched_by_new.values().copied().collect();
    let dropped = route
        .iter()
        .enumerate()
        .filter(|(i, _)| !keep[*i] && !matched_old.contains(i))
        .map(|(_, entry)| entry.key.clone())
        .collect();

    let mut inputs = order.inputs.clone();
    for inp in &target.definition.inputs {
        if !inputs.contains(inp) {
            inputs.push(inp.clone());
        }
    }

    VersionProposal {
        route: out,
        changes,
        detail: OfferChanges {
            kept,
            changed,
            unchanged,
            added,
            skipped,
            dropped,
        },
        inputs,
    }
}

fn gaps<'a>(
    route: &'a [RouteEntry],
    status: &HashMap<String, StationStatus>,
    initial_available: &HashSet<&'a str>,
) -> Vec<(&'a str, &'a str, &'a str)> {
    let mut available: HashSet<&'a str> = initial_available.clone();
    let mut out = Vec::new();
    for entry in route {
        let state = status
            .get(&entry.key)
            .copied()
            .unwrap_or(StationStatus::Pending);
        match state {
            StationStatus::Done => {
                for p in &entry.station.produces {
                    available.insert(p.as_str());
                }
            }
            StationStatus::Skipped => {}
            StationStatus::Pending | StationStatus::Active | StationStatus::Stopped => {
                for need in &entry.station.needs {
                    if !available.contains(need.as_str()) {
                        out.push((
                            entry.key.as_str(),
                            entry.station.name.as_str(),
                            need.as_str(),
                        ));
                    }
                }
                for p in &entry.station.produces {
                    available.insert(p.as_str());
                }
            }
        }
    }
    out
}

/// Exact port of `amendments.py::check_flow`.
pub fn check_flow(
    before: &[RouteEntry],
    after: &[RouteEntry],
    before_status: &HashMap<String, StationStatus>,
    after_status: &HashMap<String, StationStatus>,
    before_inputs: &[String],
    after_inputs: &[String],
    held: &HashSet<String>,
) -> Result<()> {
    let mut avail_before: HashSet<&str> = held.iter().map(String::as_str).collect();
    avail_before.extend(before_inputs.iter().map(String::as_str));
    let known: HashSet<(&str, &str)> = gaps(before, before_status, &avail_before)
        .into_iter()
        .map(|(k, _, need)| (k, need))
        .collect();

    let mut avail_after: HashSet<&str> = held.iter().map(String::as_str).collect();
    avail_after.extend(after_inputs.iter().map(String::as_str));
    for (key, name, need) in gaps(after, after_status, &avail_after) {
        if !known.contains(&(key, need)) {
            return Err(OrderUpError::InvalidInput(format!(
                "{name} needs {need}, which no station before it would produce after this change. \
                 Nothing was changed."
            )));
        }
    }
    Ok(())
}

/// Borrowed inputs for [`describe_open_offer`].
pub struct DescribeOfferInput<'a> {
    pub order: &'a OrderRecord,
    pub route: &'a [RouteEntry],
    pub status: &'a OrderStatus,
    pub open_offer: Option<&'a OfferRow>,
    pub target_kind_version: Option<&'a KindVersionRecord>,
    pub evidence: &'a [EvidenceRow],
    pub keys_used: &'a HashMap<String, Option<String>>,
    pub earlier_facts: &'a [crate::stations::RunFacts],
}

/// Exact port of `offers.py::describe`.
pub fn describe_open_offer(input: DescribeOfferInput<'_>) -> Option<DescribedOffer> {
    let DescribeOfferInput {
        order,
        route,
        status,
        open_offer,
        target_kind_version,
        evidence,
        keys_used,
        earlier_facts,
    } = input;
    let offer = open_offer?;
    if order.state != OrderState::Open || offer.kind != order.kind {
        return None;
    }
    let Some(target) = target_kind_version else {
        return Some(DescribedOffer {
            kind: offer.kind.clone(),
            from_version: offer.from_version,
            to_version: offer.to_version,
            offered: offer.offered.clone(),
            based_on_rev: order.route_rev,
            summary: None,
            changes: None,
            stations: None,
            blocked: Some(format!(
                "Kind {} version {} is not recorded",
                order.kind, offer.to_version
            )),
        });
    };

    let plan = propose_version(order, route, status, target, evidence, keys_used);
    let before: HashMap<String, StationStatus> = status
        .stations
        .iter()
        .map(|s| (s.key.clone(), s.status))
        .collect();
    let mut after = before.clone();
    for (k, v) in &plan.changes {
        after.insert(k.clone(), *v);
    }

    let held = crate::stations::held_outputs_iter(earlier_facts, route.iter().chain(&plan.route));
    let blocked = check_flow(
        route,
        &plan.route,
        &before,
        &after,
        &order.inputs,
        &plan.inputs,
        &held,
    )
    .err()
    .map(|e| e.to_string());

    let summary = proposal_summary(&plan.detail);
    let stations = plan
        .route
        .iter()
        .map(|entry| OfferStationPreview {
            key: entry.key.clone(),
            name: entry.station.name.clone(),
            kind: entry.station.kind.clone(),
            origin: entry.origin.clone(),
            status: after
                .get(&entry.key)
                .copied()
                .unwrap_or(StationStatus::Pending),
        })
        .collect();

    Some(DescribedOffer {
        kind: offer.kind.clone(),
        from_version: offer.from_version,
        to_version: offer.to_version,
        offered: offer.offered.clone(),
        based_on_rev: order.route_rev,
        summary: Some(summary),
        changes: Some(plan.detail),
        stations: Some(stations),
        blocked,
    })
}
