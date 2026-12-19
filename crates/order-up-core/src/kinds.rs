//! Station types, kind definitions, TOML loaders, and route entries.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::actor::Decider;
use crate::amendments::{canonical_json, is_valid_name};
use crate::{OrderUpError, Result};

/// One entry in the single registry of station types (`kinds.py::STATION_TYPES`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StationTypeInfo {
    pub id: &'static str,
    pub finished: &'static str,
    pub waiting: &'static [&'static str],
    pub at: &'static [&'static str],
}

impl StationTypeInfo {
    pub fn is_stageful(&self) -> bool {
        !self.waiting.is_empty() || !self.at.is_empty()
    }

    pub fn is_core(&self) -> bool {
        matches!(self.id, "record" | "decision")
    }

    pub fn owns_stage(&self, stage: &str) -> bool {
        self.waiting.contains(&stage) || self.at.contains(&stage)
    }

    pub fn is_at_stage(&self, stage: &str) -> bool {
        self.at.contains(&stage)
    }
}

/// Ordered registry of station types, matching `kinds.py::STATION_TYPES`.
pub const STATION_TYPES: &[StationTypeInfo] = &[
    StationTypeInfo {
        id: "record",
        finished: "Its decider records the produced evidence",
        waiting: &[],
        at: &[],
    },
    StationTypeInfo {
        id: "decision",
        finished: "Its decider records a choice, with the options kept",
        waiting: &[],
        at: &[],
    },
    StationTypeInfo {
        id: "software.queue",
        finished: "The run starts preparing",
        waiting: &["claiming", "queued"],
        at: &["preparing"],
    },
    StationTypeInfo {
        id: "software.build",
        finished: "A signed candidate exists",
        waiting: &[],
        at: &["coding", "packaging"],
    },
    StationTypeInfo {
        id: "software.verify",
        finished: "A passing verification round exists for the head",
        waiting: &["verification_queued"],
        at: &["checking"],
    },
    StationTypeInfo {
        id: "software.review",
        finished: "The independent verdict passes",
        waiting: &["review_queued"],
        at: &["reviewing"],
    },
    StationTypeInfo {
        id: "software.decision",
        finished: "The owner asks for the draft pull request",
        waiting: &[],
        at: &["ready"],
    },
    StationTypeInfo {
        id: "software.publish",
        finished: "The pull request is open",
        waiting: &["publish_queued"],
        at: &[
            "publishing",
            "publication_retry",
            "publication_attention",
            "pr_open",
        ],
    },
    StationTypeInfo {
        id: "software.merge",
        finished: "GitHub reports the merge",
        waiting: &[],
        at: &["merged", "done"],
    },
    StationTypeInfo {
        id: "software.deploy",
        finished: "A rollout receipt matches the merged revision",
        waiting: &[],
        at: &[],
    },
];

pub fn station_type(id: &str) -> Option<&'static StationTypeInfo> {
    STATION_TYPES.iter().find(|t| t.id == id)
}

/// Returns the station type ID owning `stage` (`kinds.py::TYPE_OF_STAGE`).
pub fn type_of_stage(stage: &str) -> Option<&'static str> {
    STATION_TYPES
        .iter()
        .find(|t| t.owns_stage(stage))
        .map(|t| t.id)
}

pub fn is_core_type(station_type_id: &str) -> bool {
    matches!(station_type_id, "record" | "decision")
}

/// Whether `station_type_id` owns pipeline run stages (`stations.py::stageful`).
pub fn is_stageful_type(station_type_id: &str) -> bool {
    station_type(station_type_id).is_some_and(StationTypeInfo::is_stageful)
}

/// Whether the pipeline runs stations of this type (`flow_map.py::_owns_stages`).
/// Unknown types are treated as owning stages so they never claim owner-wait status.
pub fn owns_stages_lenient(station_type_id: &str) -> bool {
    match station_type(station_type_id) {
        Some(info) => info.is_stageful(),
        None => true,
    }
}

/// Declarative parallel fan-out specification attached to a [`StationDef`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum FanoutSpec {
    /// Fan out concurrently across named specialist or reviewer roles.
    Roles {
        #[serde(default)]
        roles: Vec<String>,
    },
    /// Fan out concurrently across homogeneous input shards under one persona.
    Shards { persona: String },
}

/// Canonical definition of one station inside a kind version or an order route entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StationDef {
    pub id: String,
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub needs: Vec<String>,
    #[serde(default)]
    pub expects: Vec<String>,
    #[serde(default)]
    pub produces: Vec<String>,
    pub decider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fanout: Option<FanoutSpec>,
}

/// One entry in `order_routes.stations` JSON array.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteEntry {
    pub key: String,
    #[serde(default = "default_origin")]
    pub origin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amendment: Option<String>,
    pub station: StationDef,
}

fn default_origin() -> String {
    "kind".to_owned()
}

/// Canonical definition stored in `kind_versions.definition`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KindDefinition {
    pub kind: String,
    pub version: i64,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub suggest_for: Vec<String>,
    #[serde(default)]
    pub inputs: Vec<String>,
    pub stations: Vec<StationDef>,
}

/// One row from `kind_versions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KindVersionRecord {
    pub kind: String,
    pub version: i64,
    pub sha256: String,
    pub definition: KindDefinition,
}

/// Summary of a recorded kind's newest version (`order_desk.py::_kinds`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KindChoice {
    pub kind: String,
    pub name: String,
    pub version: i64,
}

/// Reusable station sequence stored under `kitchen/kinds/segments/<name>.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentDefinition {
    pub segment: String,
    pub version: i64,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub stations: Vec<StationDef>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSegmentFile {
    version: i64,
    segment: String,
    name: String,
    #[serde(default)]
    description: String,
    stations: Vec<RawDirectStation>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDirectStation {
    id: String,
    name: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    needs: Vec<String>,
    #[serde(default)]
    expects: Vec<String>,
    #[serde(default)]
    produces: Vec<String>,
    decider: String,
    #[serde(default)]
    task: Option<String>,
    #[serde(default)]
    fanout: Option<FanoutSpec>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawKindFile {
    version: i64,
    kind: String,
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    suggest_for: Vec<String>,
    #[serde(default)]
    inputs: Vec<String>,
    stations: Vec<RawKindStationEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawKindStationEntry {
    #[serde(default)]
    segment: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(rename = "type", default)]
    kind: Option<String>,
    #[serde(default)]
    needs: Vec<String>,
    #[serde(default)]
    expects: Vec<String>,
    #[serde(default)]
    produces: Vec<String>,
    #[serde(default)]
    decider: Option<String>,
    #[serde(default)]
    task: Option<String>,
    #[serde(default)]
    fanout: Option<FanoutSpec>,
}

fn validate_fanout_spec(station_id: &str, spec: &FanoutSpec) -> Result<()> {
    match spec {
        FanoutSpec::Roles { roles } => {
            let mut seen = HashSet::new();
            for role in roles {
                let trimmed = role.trim();
                if trimmed.is_empty() || trimmed != role {
                    return Err(OrderUpError::InvalidInput(format!(
                        "Station {station_id}: fanout role name must be non-empty without surrounding whitespace"
                    )));
                }
                if !seen.insert(trimmed) {
                    return Err(OrderUpError::InvalidInput(format!(
                        "Station {station_id}: fanout roles lists {trimmed:?} twice"
                    )));
                }
            }
            Ok(())
        }
        FanoutSpec::Shards { persona } => {
            if !is_valid_name(persona) {
                return Err(OrderUpError::InvalidInput(format!(
                    "Station {station_id}: fanout shards persona {persona:?} must be a lower-case name such as \"researcher\""
                )));
            }
            Ok(())
        }
    }
}

fn validate_station_def(station: &StationDef) -> Result<()> {
    if !is_valid_name(&station.id) {
        return Err(OrderUpError::InvalidInput(format!(
            "Station id {:?} must be a lower-case name such as \"investigate\"",
            station.id
        )));
    }
    if station.name.trim().is_empty() {
        return Err(OrderUpError::InvalidInput(format!(
            "Station {}: name must be non-empty text",
            station.id
        )));
    }
    if station_type(&station.kind).is_none() {
        return Err(OrderUpError::InvalidInput(format!(
            "Station {}: unknown station type {:?}",
            station.id, station.kind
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
                    "Station {}: {field} contains invalid artifact name {:?}",
                    station.id, name
                )));
            }
            if !seen.insert(name.as_str()) {
                return Err(OrderUpError::InvalidInput(format!(
                    "Station {}: {field} lists {name:?} twice",
                    station.id
                )));
            }
        }
    }
    if let Some(ref task) = station.task {
        if !is_valid_name(task) {
            return Err(OrderUpError::InvalidInput(format!(
                "Station {}: task {:?} must be a lower-case name",
                station.id, task
            )));
        }
        if !matches!(station.kind.as_str(), "software.build" | "record") {
            return Err(OrderUpError::InvalidInput(format!(
                "Station {}: only software.build and record stations may name a task (got type {:?})",
                station.id, station.kind
            )));
        }
    }
    if let Some(ref fanout) = station.fanout {
        validate_fanout_spec(&station.id, fanout)?;
    }
    Ok(())
}

/// Validates a canonical [`KindDefinition`], including station schemas, `fanout`
/// metadata, unique station IDs, and artifact dataflow across stations.
pub fn validate_kind_definition(def: &KindDefinition) -> Result<()> {
    if def.version < 1 {
        return Err(OrderUpError::InvalidInput(format!(
            "Kind {}: version must be >= 1",
            def.kind
        )));
    }
    if !is_valid_name(&def.kind) {
        return Err(OrderUpError::InvalidInput(format!(
            "Kind {:?} must be a lower-case name such as \"research\"",
            def.kind
        )));
    }
    if def.name.trim().is_empty() {
        return Err(OrderUpError::InvalidInput(format!(
            "Kind {}: name must be non-empty text",
            def.kind
        )));
    }
    let mut seen_suggest = HashSet::new();
    for tag in &def.suggest_for {
        if !is_valid_name(tag) {
            return Err(OrderUpError::InvalidInput(format!(
                "Kind {}: suggest_for contains invalid name {:?}",
                def.kind, tag
            )));
        }
        if !seen_suggest.insert(tag.as_str()) {
            return Err(OrderUpError::InvalidInput(format!(
                "Kind {}: suggest_for lists {tag:?} twice",
                def.kind
            )));
        }
    }
    let mut available: HashSet<&str> = HashSet::new();
    for inp in &def.inputs {
        if !is_valid_name(inp) {
            return Err(OrderUpError::InvalidInput(format!(
                "Kind {}: inputs contains invalid name {:?}",
                def.kind, inp
            )));
        }
        if !available.insert(inp.as_str()) {
            return Err(OrderUpError::InvalidInput(format!(
                "Kind {}: inputs lists {inp:?} twice",
                def.kind
            )));
        }
    }
    if def.stations.is_empty() {
        return Err(OrderUpError::InvalidInput(format!(
            "Kind {}: must define at least one station",
            def.kind
        )));
    }

    let mut seen_ids = HashSet::new();
    for station in &def.stations {
        validate_station_def(station)?;
        if !seen_ids.insert(station.id.as_str()) {
            return Err(OrderUpError::InvalidInput(format!(
                "Kind {}: duplicate station id {:?}",
                def.kind, station.id
            )));
        }
        for need in &station.needs {
            if !available.contains(need.as_str()) {
                return Err(OrderUpError::InvalidInput(format!(
                    "Kind {}: station {} needs {:?}, which is neither in inputs nor produced by an earlier station",
                    def.kind, station.id, need
                )));
            }
        }
        for produced in &station.produces {
            available.insert(produced.as_str());
        }
    }
    Ok(())
}

/// Parses and validates a segment definition TOML file (`kitchen/kinds/segments/*.toml`).
pub fn parse_segment_toml(raw: &str) -> Result<SegmentDefinition> {
    let parsed: RawSegmentFile = toml::from_str(raw)
        .map_err(|err| OrderUpError::InvalidInput(format!("Invalid segment TOML: {err}")))?;
    if parsed.version < 1 {
        return Err(OrderUpError::InvalidInput(format!(
            "Segment {}: version must be >= 1",
            parsed.segment
        )));
    }
    if !is_valid_name(&parsed.segment) {
        return Err(OrderUpError::InvalidInput(format!(
            "Segment {:?} must be a lower-case name",
            parsed.segment
        )));
    }
    if parsed.name.trim().is_empty() {
        return Err(OrderUpError::InvalidInput(format!(
            "Segment {}: name must be non-empty text",
            parsed.segment
        )));
    }
    if parsed.stations.is_empty() {
        return Err(OrderUpError::InvalidInput(format!(
            "Segment {}: must define at least one station",
            parsed.segment
        )));
    }
    let mut stations = Vec::with_capacity(parsed.stations.len());
    let mut seen_ids = HashSet::new();
    for raw_station in parsed.stations {
        let station = StationDef {
            id: raw_station.id,
            name: raw_station.name,
            kind: raw_station.kind,
            needs: raw_station.needs,
            expects: raw_station.expects,
            produces: raw_station.produces,
            decider: raw_station.decider,
            task: raw_station.task,
            segment: None,
            segment_version: None,
            fanout: raw_station.fanout,
        };
        validate_station_def(&station)?;
        if !seen_ids.insert(station.id.clone()) {
            return Err(OrderUpError::InvalidInput(format!(
                "Segment {}: duplicate station id {:?}",
                parsed.segment, station.id
            )));
        }
        stations.push(station);
    }
    Ok(SegmentDefinition {
        segment: parsed.segment,
        version: parsed.version,
        name: parsed.name,
        description: parsed.description,
        stations,
    })
}

/// Parses and validates a kind definition TOML file (`kitchen/kinds/*.toml`),
/// expanding any `segment = "..."` station references against `segments`.
pub fn parse_kind_toml(
    raw: &str,
    segments: &BTreeMap<String, SegmentDefinition>,
) -> Result<KindDefinition> {
    let parsed: RawKindFile = toml::from_str(raw)
        .map_err(|err| OrderUpError::InvalidInput(format!("Invalid kind TOML: {err}")))?;

    let mut stations = Vec::new();
    for entry in parsed.stations {
        if let Some(seg_name) = entry.segment {
            if entry.id.is_some()
                || entry.name.is_some()
                || entry.kind.is_some()
                || entry.decider.is_some()
                || !entry.needs.is_empty()
                || !entry.produces.is_empty()
                || entry.fanout.is_some()
            {
                return Err(OrderUpError::InvalidInput(format!(
                    "Kind {}: segment reference {seg_name:?} may only set segment, task, and expects",
                    parsed.kind
                )));
            }
            let segment = segments.get(&seg_name).ok_or_else(|| {
                OrderUpError::InvalidInput(format!(
                    "Kind {}: unknown segment {:?}",
                    parsed.kind, seg_name
                ))
            })?;
            if segment.stations.is_empty() {
                return Err(OrderUpError::InvalidInput(format!(
                    "Kind {}: segment {:?} defines no stations",
                    parsed.kind, seg_name
                )));
            }
            let mut expanded: Vec<StationDef> = segment
                .stations
                .iter()
                .cloned()
                .map(|mut st| {
                    st.segment = Some(segment.segment.clone());
                    st.segment_version = Some(segment.version);
                    st
                })
                .collect();
            if entry.task.is_some() || !entry.expects.is_empty() {
                let target_idx = expanded
                    .iter()
                    .position(|st| st.kind == "software.build")
                    .unwrap_or(0);
                if let Some(task) = entry.task {
                    expanded[target_idx].task = Some(task);
                }
                let mut seen_expects = HashSet::new();
                for exp in entry.expects {
                    if !seen_expects.insert(exp.clone()) {
                        return Err(OrderUpError::InvalidInput(format!(
                            "Kind {}: segment reference {seg_name:?} expects lists {exp:?} twice",
                            parsed.kind
                        )));
                    }
                    if expanded[target_idx].expects.contains(&exp) {
                        return Err(OrderUpError::InvalidInput(format!(
                            "Kind {}: segment reference {seg_name:?} expects duplicates segment expectation {exp:?}",
                            parsed.kind
                        )));
                    }
                    expanded[target_idx].expects.push(exp);
                }
            }
            stations.extend(expanded);
        } else {
            let id = entry.id.ok_or_else(|| {
                OrderUpError::InvalidInput(format!(
                    "Kind {}: direct station entry is missing id",
                    parsed.kind
                ))
            })?;
            let name = entry.name.ok_or_else(|| {
                OrderUpError::InvalidInput(format!(
                    "Kind {}: station {id} is missing name",
                    parsed.kind
                ))
            })?;
            let kind = entry.kind.ok_or_else(|| {
                OrderUpError::InvalidInput(format!(
                    "Kind {}: station {id} is missing type",
                    parsed.kind
                ))
            })?;
            let decider = entry.decider.ok_or_else(|| {
                OrderUpError::InvalidInput(format!(
                    "Kind {}: station {id} is missing decider",
                    parsed.kind
                ))
            })?;
            stations.push(StationDef {
                id,
                name,
                kind,
                needs: entry.needs,
                expects: entry.expects,
                produces: entry.produces,
                decider,
                task: entry.task,
                segment: None,
                segment_version: None,
                fanout: entry.fanout,
            });
        }
    }

    let def = KindDefinition {
        kind: parsed.kind,
        version: parsed.version,
        name: parsed.name,
        description: parsed.description,
        suggest_for: parsed.suggest_for,
        inputs: parsed.inputs,
        stations,
    };
    validate_kind_definition(&def)?;
    Ok(def)
}

/// Computes the canonical JSON SHA-256 digest stored in `kind_versions.sha256`.
pub fn kind_definition_sha256(def: &KindDefinition) -> Result<String> {
    let val =
        serde_json::to_value(def).map_err(|err| OrderUpError::InvalidData(err.to_string()))?;
    let canonical = canonical_json(&val);
    let digest = Sha256::digest(canonical.as_bytes());
    Ok(hex::encode(digest))
}

fn sorted_toml_paths(dir: &Path) -> Result<Vec<std::path::PathBuf>> {
    let mut paths = Vec::new();
    let entries = std::fs::read_dir(dir).map_err(|err| {
        OrderUpError::InvalidInput(format!("Failed to read directory {}: {err}", dir.display()))
    })?;
    for entry in entries {
        let entry = entry.map_err(|err| {
            OrderUpError::InvalidInput(format!(
                "Failed to read directory entry in {}: {err}",
                dir.display()
            ))
        })?;
        let path = entry.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("toml") {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

/// Loads and validates every kind TOML in `kinds_dir` (expanding segments from
/// `kinds_dir/segments/*.toml` when present), returning records sorted by kind name.
pub fn load_kinds_dir(kinds_dir: &Path) -> Result<Vec<KindVersionRecord>> {
    let mut segments = BTreeMap::new();
    let segments_dir = kinds_dir.join("segments");
    if segments_dir.is_dir() {
        for path in sorted_toml_paths(&segments_dir)? {
            let raw = std::fs::read_to_string(&path).map_err(|err| {
                OrderUpError::InvalidInput(format!("Failed to read {}: {err}", path.display()))
            })?;
            let seg = parse_segment_toml(&raw)?;
            let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
            if stem != seg.segment {
                return Err(OrderUpError::InvalidInput(format!(
                    "Segment file {} declares segment {:?}, expected {:?}",
                    path.display(),
                    seg.segment,
                    stem
                )));
            }
            segments.insert(seg.segment.clone(), seg);
        }
    }

    let mut records = Vec::new();
    for path in sorted_toml_paths(kinds_dir)? {
        let raw = std::fs::read_to_string(&path).map_err(|err| {
            OrderUpError::InvalidInput(format!("Failed to read {}: {err}", path.display()))
        })?;
        let definition = parse_kind_toml(&raw, &segments)?;
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if stem != definition.kind {
            return Err(OrderUpError::InvalidInput(format!(
                "Kind file {} declares kind {:?}, expected {:?}",
                path.display(),
                definition.kind,
                stem
            )));
        }
        let sha256 = kind_definition_sha256(&definition)?;
        records.push(KindVersionRecord {
            kind: definition.kind.clone(),
            version: definition.version,
            sha256,
            definition,
        });
    }
    records.sort_by(|a, b| a.kind.cmp(&b.kind));
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn legacy_station_def_json_round_trips_byte_identically_without_fanout() {
        let legacy_json = r#"{"id":"review","name":"Review","type":"software.review","needs":["verification"],"expects":[],"produces":["verdict"],"decider":"agent","task":"review","segment":"software-delivery","segment_version":1}"#;

        let parsed: StationDef = serde_json::from_str(legacy_json).expect("parse legacy json");
        assert_eq!(parsed.fanout, None);

        let reserialized = serde_json::to_string(&parsed).expect("serialize legacy json");
        assert_eq!(reserialized, legacy_json);
    }

    #[test]
    fn legacy_station_def_toml_without_fanout_omits_fanout_on_reserialize() {
        let legacy_toml = r#"
id = "drawing-board"
name = "Drawing board"
type = "record"
needs = ["idea"]
produces = ["approaches"]
decider = "agent"
"#;

        let parsed: StationDef = toml::from_str(legacy_toml).expect("parse legacy toml");
        assert_eq!(parsed.fanout, None);

        let reserialized = toml::to_string(&parsed).expect("serialize legacy toml");
        assert!(!reserialized.contains("fanout"));
        let reparsed: StationDef = toml::from_str(&reserialized).expect("reparse legacy toml");
        assert_eq!(reparsed, parsed);
    }

    #[test]
    fn fanout_spec_roles_round_trips_in_json_and_toml() {
        let station = StationDef {
            id: "review".to_owned(),
            name: "Review".to_owned(),
            kind: "software.review".to_owned(),
            needs: vec!["verification".to_owned()],
            expects: vec![],
            produces: vec!["verdict".to_owned()],
            decider: "agent".to_owned(),
            task: Some("review".to_owned()),
            segment: None,
            segment_version: None,
            fanout: Some(FanoutSpec::Roles {
                roles: vec![
                    "primary".to_owned(),
                    "second".to_owned(),
                    "security".to_owned(),
                ],
            }),
        };

        let json = serde_json::to_string(&station).expect("serialize roles json");
        assert!(
            json.contains(r#""fanout":{"mode":"roles","roles":["primary","second","security"]}"#)
        );
        let from_json: StationDef = serde_json::from_str(&json).expect("deserialize roles json");
        assert_eq!(from_json, station);

        let toml_str = toml::to_string(&station).expect("serialize roles toml");
        let from_toml: StationDef = toml::from_str(&toml_str).expect("deserialize roles toml");
        assert_eq!(from_toml, station);

        // Omitting `roles` defaults cleanly to an empty Vec.
        let defaulted: FanoutSpec =
            serde_json::from_str(r#"{"mode":"roles"}"#).expect("deserialize default roles json");
        assert_eq!(defaulted, FanoutSpec::Roles { roles: vec![] });

        let defaulted_toml: FanoutSpec =
            toml::from_str("mode = \"roles\"\n").expect("deserialize default roles toml");
        assert_eq!(defaulted_toml, FanoutSpec::Roles { roles: vec![] });
    }

    #[test]
    fn fanout_spec_shards_round_trips_in_json_and_toml() {
        let raw_toml = r#"
id = "investigate"
name = "Investigate"
type = "record"
needs = ["question", "shards"]
produces = ["findings"]
decider = "agent"
task = "research"
fanout = { mode = "shards", persona = "researcher" }
"#;

        let parsed: StationDef = toml::from_str(raw_toml).expect("parse shards inline toml");
        assert_eq!(
            parsed.fanout,
            Some(FanoutSpec::Shards {
                persona: "researcher".to_owned()
            })
        );

        let json = serde_json::to_string(&parsed).expect("serialize shards json");
        assert!(json.contains(r#""fanout":{"mode":"shards","persona":"researcher"}"#));
        let from_json: StationDef = serde_json::from_str(&json).expect("deserialize shards json");
        assert_eq!(from_json, parsed);

        let toml_out = toml::to_string(&parsed).expect("serialize shards toml");
        let from_toml: StationDef = toml::from_str(&toml_out).expect("deserialize shards toml");
        assert_eq!(from_toml, parsed);
    }

    #[test]
    fn repository_kitchen_kinds_load_and_preserve_legacy_kinds_byte_identically() {
        let kinds_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../kitchen/kinds");
        let records = load_kinds_dir(&kinds_dir).expect("load kitchen/kinds");
        let names: Vec<&str> = records.iter().map(|r| r.kind.as_str()).collect();
        assert_eq!(
            names,
            vec!["new-build", "refit", "repair", "research", "upkeep"]
        );

        // Existing software kinds must not emit any `fanout` key in canonical JSON,
        // preserving `kind_versions.sha256` byte-identically.
        for legacy_kind in ["new-build", "refit", "repair", "upkeep"] {
            let rec = records
                .iter()
                .find(|r| r.kind == legacy_kind)
                .unwrap_or_else(|| panic!("missing kind {legacy_kind}"));
            assert_eq!(rec.version, 1);
            assert_eq!(rec.sha256.len(), 64);
            assert!(
                rec.definition.stations.iter().all(|st| st.fanout.is_none()),
                "legacy kind {legacy_kind} unexpectedly gained fanout metadata"
            );
            let canonical = canonical_json(
                &serde_json::to_value(&rec.definition).expect("serialize legacy kind"),
            );
            assert!(
                !canonical.contains("\"fanout\""),
                "legacy kind {legacy_kind} canonical JSON must omit fanout: {canonical}"
            );
            // Round-trip canonical JSON and verify exact SHA-256 stability.
            let reparsed: KindDefinition =
                serde_json::from_str(&canonical).expect("reparse legacy kind canonical json");
            assert_eq!(reparsed, rec.definition);
            assert_eq!(kind_definition_sha256(&reparsed).unwrap(), rec.sha256);
        }

        // Verify segment expansion details on repair & new-build & upkeep.
        let repair = records.iter().find(|r| r.kind == "repair").unwrap();
        let coding = repair
            .definition
            .stations
            .iter()
            .find(|s| s.id == "coding")
            .unwrap();
        assert_eq!(coding.task.as_deref(), Some("implement"));
        assert_eq!(coding.expects, vec!["reproduction"]);
        assert_eq!(coding.segment.as_deref(), Some("software-delivery"));
        assert_eq!(coding.segment_version, Some(1));

        let upkeep = records.iter().find(|r| r.kind == "upkeep").unwrap();
        let upkeep_coding = upkeep
            .definition
            .stations
            .iter()
            .find(|s| s.id == "coding")
            .unwrap();
        assert_eq!(upkeep_coding.task, None);

        // Verify first-class `research` kind definition.
        let research = records.iter().find(|r| r.kind == "research").unwrap();
        assert_eq!(research.version, 1);
        assert_eq!(research.definition.name, "Research");
        assert_eq!(research.definition.inputs, vec!["question", "shards"]);
        assert_eq!(research.definition.stations.len(), 3);

        let investigate = &research.definition.stations[0];
        assert_eq!(investigate.id, "investigate");
        assert_eq!(investigate.kind, "record");
        assert_eq!(investigate.needs, vec!["question", "shards"]);
        assert_eq!(investigate.produces, vec!["findings"]);
        assert_eq!(investigate.decider, "agent");
        assert_eq!(investigate.task.as_deref(), Some("research"));
        assert_eq!(
            investigate.fanout,
            Some(FanoutSpec::Shards {
                persona: "researcher".to_owned()
            })
        );

        let synthesize = &research.definition.stations[1];
        assert_eq!(synthesize.id, "synthesize");
        assert_eq!(synthesize.kind, "record");
        assert_eq!(synthesize.needs, vec!["findings"]);
        assert_eq!(synthesize.produces, vec!["brief"]);
        assert_eq!(synthesize.decider, "agent");
        assert_eq!(synthesize.fanout, None);

        let decision = &research.definition.stations[2];
        assert_eq!(decision.id, "decision");
        assert_eq!(decision.kind, "decision");
        assert_eq!(decision.needs, vec!["brief"]);
        assert_eq!(decision.produces, vec!["next-step"]);
        assert_eq!(decision.decider, "owner");
        assert_eq!(decision.fanout, None);

        // Route amendments (`amend(add)`) must be able to depend on `next-step`.
        let followup = StationDef {
            id: "follow-up".to_owned(),
            name: "Follow up".to_owned(),
            kind: "record".to_owned(),
            needs: vec!["next-step".to_owned()],
            expects: vec![],
            produces: vec!["action-items".to_owned()],
            decider: "agent".to_owned(),
            task: None,
            segment: None,
            segment_version: None,
            fanout: None,
        };
        crate::amendments::validate_added_station(&followup)
            .expect("amendment station depending on next-step must validate");
    }

    #[test]
    fn parse_kind_toml_supports_roles_and_shards_fanout_and_rejects_invalid_specs() {
        let roles_toml = r#"
version = 1
kind = "audit"
name = "Audit"
inputs = ["artifact"]

[[stations]]
id = "inspect"
name = "Inspect"
type = "record"
needs = ["artifact"]
produces = ["report"]
decider = "agent"
fanout = { mode = "roles", roles = ["security", "concurrency"] }

[[stations]]
id = "approve"
name = "Approve"
type = "decision"
needs = ["report"]
produces = ["signoff"]
decider = "owner"
"#;
        let parsed = parse_kind_toml(roles_toml, &BTreeMap::new()).expect("parse roles kind");
        assert_eq!(
            parsed.stations[0].fanout,
            Some(FanoutSpec::Roles {
                roles: vec!["security".to_owned(), "concurrency".to_owned()]
            })
        );

        // Invalid shards personas (whitespace, uppercase, colon, underscore) fail validation.
        for bad_persona in [
            "   ",
            "Researcher",
            "research:shard",
            "research_agent",
            "-bad",
        ] {
            let raw = format!(
                r#"
version = 1
kind = "research"
name = "Research"
inputs = ["question", "shards"]

[[stations]]
id = "investigate"
name = "Investigate"
type = "record"
needs = ["question", "shards"]
produces = ["findings"]
decider = "agent"
fanout = {{ mode = "shards", persona = "{bad_persona}" }}
"#
            );
            assert!(
                parse_kind_toml(&raw, &BTreeMap::new()).is_err(),
                "expected invalid persona {bad_persona:?} to fail"
            );
        }

        // Duplicate roles fail validation.
        let dup_roles = r#"
version = 1
kind = "audit"
name = "Audit"
inputs = ["artifact"]

[[stations]]
id = "inspect"
name = "Inspect"
type = "record"
needs = ["artifact"]
produces = ["report"]
decider = "agent"
fanout = { mode = "roles", roles = ["security", "security"] }
"#;
        assert!(parse_kind_toml(dup_roles, &BTreeMap::new()).is_err());

        // Missing input flow gap fails validation.
        let missing_input = r#"
version = 1
kind = "research"
name = "Research"
inputs = ["question"]

[[stations]]
id = "investigate"
name = "Investigate"
type = "record"
needs = ["question", "shards"]
produces = ["findings"]
decider = "agent"
"#;
        assert!(parse_kind_toml(missing_input, &BTreeMap::new()).is_err());

        // Snake-case artifact names are rejected to stay consistent with `is_valid_name`.
        let snake_case_artifact = r#"
version = 1
kind = "research"
name = "Research"
inputs = ["question"]

[[stations]]
id = "decision"
name = "Choose"
type = "decision"
needs = ["question"]
produces = ["next_step"]
decider = "owner"
"#;
        assert!(parse_kind_toml(snake_case_artifact, &BTreeMap::new()).is_err());
    }

    #[test]
    fn parse_kind_toml_rejects_structural_and_segment_errors() {
        // Unknown station type.
        let unknown_type = r#"
version = 1
kind = "research"
name = "Research"
inputs = ["question"]

[[stations]]
id = "investigate"
name = "Investigate"
type = "software.unknown"
needs = ["question"]
produces = ["findings"]
decider = "agent"
"#;
        let err = parse_kind_toml(unknown_type, &BTreeMap::new())
            .expect_err("unknown station type must fail");
        assert!(err.to_string().contains("unknown station type"));

        // Duplicate station ID.
        let dup_station_id = r#"
version = 1
kind = "research"
name = "Research"
inputs = ["question"]

[[stations]]
id = "investigate"
name = "Investigate"
type = "record"
needs = ["question"]
produces = ["findings"]
decider = "agent"

[[stations]]
id = "investigate"
name = "Investigate Again"
type = "record"
needs = ["findings"]
produces = ["brief"]
decider = "agent"
"#;
        let err = parse_kind_toml(dup_station_id, &BTreeMap::new())
            .expect_err("duplicate station id must fail");
        assert!(err.to_string().contains("duplicate station id"));

        // Unknown segment reference.
        let unknown_segment = r#"
version = 1
kind = "refit"
name = "Refit"

[[stations]]
segment = "does-not-exist"
"#;
        let err = parse_kind_toml(unknown_segment, &BTreeMap::new())
            .expect_err("unknown segment must fail");
        assert!(err.to_string().contains("unknown segment"));

        // Self-loop dependency (station needs an artifact only produced by itself).
        let self_loop = r#"
version = 1
kind = "looped"
name = "Looped"

[[stations]]
id = "self-cycle"
name = "Self Cycle"
type = "record"
needs = ["loop-artifact"]
produces = ["loop-artifact"]
decider = "agent"
"#;
        assert!(parse_kind_toml(self_loop, &BTreeMap::new()).is_err());

        // Two-station dependency cycle (A needs b -> produces a; B needs a -> produces b).
        let two_station_cycle = r#"
version = 1
kind = "cyclic"
name = "Cyclic"

[[stations]]
id = "alpha"
name = "Alpha"
type = "record"
needs = ["from-beta"]
produces = ["from-alpha"]
decider = "agent"

[[stations]]
id = "beta"
name = "Beta"
type = "record"
needs = ["from-alpha"]
produces = ["from-beta"]
decider = "agent"
"#;
        assert!(parse_kind_toml(two_station_cycle, &BTreeMap::new()).is_err());

        // Caller-built empty SegmentDefinition with task/expects must error cleanly instead of panicking.
        let mut empty_segments = BTreeMap::new();
        empty_segments.insert(
            "empty-seg".to_owned(),
            SegmentDefinition {
                segment: "empty-seg".to_owned(),
                version: 1,
                name: "Empty".to_owned(),
                description: String::new(),
                stations: vec![],
            },
        );
        let refs_empty_segment = r#"
version = 1
kind = "refit"
name = "Refit"

[[stations]]
segment = "empty-seg"
task = "implement"
expects = ["reproduction"]
"#;
        let err = parse_kind_toml(refs_empty_segment, &empty_segments)
            .expect_err("empty segment must fail cleanly");
        assert!(err.to_string().contains("defines no stations"));

        // Duplicate entry.expects on a segment reference must be rejected.
        let mut valid_segments = BTreeMap::new();
        valid_segments.insert(
            "build-seg".to_owned(),
            SegmentDefinition {
                segment: "build-seg".to_owned(),
                version: 1,
                name: "Build".to_owned(),
                description: String::new(),
                stations: vec![StationDef {
                    id: "coding".to_owned(),
                    name: "Coding".to_owned(),
                    kind: "software.build".to_owned(),
                    needs: vec![],
                    expects: vec!["existing-note".to_owned()],
                    produces: vec!["candidate".to_owned()],
                    decider: "agent".to_owned(),
                    task: None,
                    segment: None,
                    segment_version: None,
                    fanout: None,
                }],
            },
        );
        let dup_entry_expects = r#"
version = 1
kind = "refit"
name = "Refit"

[[stations]]
segment = "build-seg"
expects = ["reproduction", "reproduction"]
"#;
        let err = parse_kind_toml(dup_entry_expects, &valid_segments)
            .expect_err("duplicate entry.expects must fail");
        assert!(err.to_string().contains("expects lists"));

        let dup_segment_expects = r#"
version = 1
kind = "refit"
name = "Refit"

[[stations]]
segment = "build-seg"
expects = ["existing-note"]
"#;
        let err = parse_kind_toml(dup_segment_expects, &valid_segments)
            .expect_err("entry.expects duplicating segment expectation must fail");
        assert!(err.to_string().contains("duplicates segment expectation"));
    }
}
