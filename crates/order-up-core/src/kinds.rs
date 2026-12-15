//! Station types, kind definitions, and route entries matching `factory/kinds.py`.

use serde::{Deserialize, Serialize};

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
