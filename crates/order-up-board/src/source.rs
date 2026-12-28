//! Reads builder's admission state from disk.
//!
//! Read only: this module takes no lock and never deletes or writes a file. A record that
//! disappears while it is read is skipped; the next refresh shows the new state.

use serde::de::{self, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read};
use std::path::Path;

/// The ledger directory, relative to the home directory (`slots.POOL_DIR`).
pub const POOL_DIR: &str = ".local/state/lab-build/pool";
/// The event history directory, relative to the home directory (`gate_history.HISTORY_DIR`).
pub const HISTORY_DIR: &str = ".local/state/lab-build/history";
/// Paseo's agent metadata directory, relative to the home directory.
pub const PASEO_AGENTS_DIR: &str = ".paseo/agents";
/// Paseo's host identifier file, relative to the home directory (used for deep links).
pub const PASEO_SERVER_ID: &str = ".paseo/server-id";
/// Default cgroup directory of the Paseo daemon service on builder.
pub const PASEO_CGROUP_DEFAULT: &str = "/sys/fs/cgroup/system.slice/paseo.service";
/// Memory held back from the claimable pool (`slots.RESERVE_GB`).
pub const RESERVE_GB: u64 = 4;
const MAX_AGENT_FILE_BYTES: u64 = 256 * 1024;
const MAX_HISTORY_FILE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_HISTORY_DAYS: usize = 8;
const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

/// One claim (running gate) or wait ticket (queued gate).
///
/// Every field is optional: records written before a field existed do not carry it, and
/// the order up controller writes fewer fields than `lab-gate`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
    pub project: Option<String>,
    pub lane: Option<String>,
    pub mem_gb: Option<f64>,
    pub jobs: Option<u64>,
    pub class: Option<String>,
    pub priority: Option<i64>,
    pub owner: Option<String>,
    pub label: Option<String>,
    pub command: Option<String>,
    pub cwd: Option<String>,
    pub branch: Option<String>,
    pub caller: Option<String>,
    pub paseo_agent: Option<String>,
    pub order_up_run: Option<Value>,
    pub typical_secs: Option<u64>,
    pub admitted_at: Option<f64>,
    pub queued_at: Option<f64>,
    pub order: Option<Value>,
}

fn text(object: &Map<String, Value>, key: &str) -> Option<String> {
    object.get(key).and_then(Value::as_str).map(str::to_string)
}

fn number(object: &Map<String, Value>, key: &str) -> Option<f64> {
    object.get(key).and_then(Value::as_f64)
}

fn whole(object: &Map<String, Value>, key: &str) -> Option<u64> {
    let value = object.get(key)?;
    value.as_u64().or_else(|| {
        value
            .as_f64()
            .filter(|number| number.fract().abs() < f64::EPSILON && *number >= 0.0)
            .map(|number| number as u64)
    })
}

impl Record {
    /// Read each field on its own, so a field of an unexpected type loses only that field.
    /// A document that is not a JSON object is not a record.
    pub fn from_value(value: &Value) -> Option<Record> {
        let object = value.as_object()?;
        Some(Record {
            project: text(object, "project"),
            lane: text(object, "lane"),
            mem_gb: number(object, "mem_gb"),
            jobs: whole(object, "jobs"),
            class: text(object, "class"),
            priority: object.get("priority").and_then(Value::as_i64),
            owner: text(object, "owner"),
            label: text(object, "label"),
            command: text(object, "command"),
            cwd: text(object, "cwd"),
            branch: text(object, "branch"),
            caller: text(object, "caller"),
            paseo_agent: text(object, "paseo_agent"),
            order_up_run: object
                .get("order_up_run")
                .filter(|run| !run.is_null())
                .cloned(),
            typical_secs: whole(object, "typical_secs"),
            admitted_at: number(object, "admitted_at"),
            queued_at: number(object, "queued_at"),
            order: object.get("order").cloned(),
        })
    }
}

/// A record and the name of the file it came from.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub file: String,
    pub record: Record,
}

impl Entry {
    /// Arrival order within a priority, as `slots.turn` computes it: the ticket's integer
    /// `order`, else the number in its file name (`wait-<order>-<id>.json`).
    pub fn order(&self) -> u128 {
        if let Some(order) = self.record.order.as_ref().and_then(Value::as_u64) {
            return u128::from(order);
        }
        self.file
            .split('-')
            .nth(1)
            .and_then(|part| part.parse().ok())
            .unwrap_or(u128::MAX)
    }
}

/// Every claim and wait ticket in the ledger, sorted by file name.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Ledger {
    pub claims: Vec<Entry>,
    pub tickets: Vec<Entry>,
    /// Files that exist but do not hold a record, for example after a partial write.
    pub unreadable: Vec<String>,
}

pub fn read_ledger(home: &Path) -> Ledger {
    let directory = home.join(POOL_DIR);
    let mut ledger = Ledger::default();
    let Ok(listing) = fs::read_dir(&directory) else {
        return ledger;
    };
    let mut names: Vec<String> = listing
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| name.ends_with(".json"))
        .collect();
    names.sort();
    for name in names {
        let claim = name.starts_with("claim-");
        if !claim && !name.starts_with("wait-") {
            continue;
        }
        let text = match fs::read_to_string(directory.join(&name)) {
            Ok(text) => text,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => {
                ledger.unreadable.push(name);
                continue;
            }
        };
        // lab-gate creates a claim file before it writes the record. Skip that moment.
        if text.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<Value>(&text)
            .ok()
            .as_ref()
            .and_then(Record::from_value)
        {
            Some(record) => {
                let entry = Entry { file: name, record };
                if claim {
                    ledger.claims.push(entry);
                } else {
                    ledger.tickets.push(entry);
                }
            }
            None => ledger.unreadable.push(name),
        }
    }
    ledger
}

/// One line of the event history (`gate_history.record`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Event {
    pub class: Option<String>,
    pub mem_gb: Option<f64>,
    pub memory_peak_bytes: Option<u64>,
    pub memory_advice: Option<String>,
    pub oom_killed: bool,
    pub late_secs: Option<u64>,
    pub typical_secs: Option<u64>,
    pub window_secs: Option<u64>,
    pub backfilled: bool,
    pub event: String,
    pub at: f64,
    pub owner: Option<String>,
    pub project: Option<String>,
    pub label: Option<String>,
    pub command: Option<String>,
    pub caller: Option<String>,
    pub cwd: Option<String>,
    pub branch: Option<String>,
    pub lane: Option<String>,
    pub order_up_run: Option<String>,
    pub paseo_agent: Option<String>,
    pub reason: Option<String>,
    pub exit: Option<i64>,
    pub during: Option<String>,
    pub error: Option<String>,
    pub failed_tests: Vec<String>,
    pub hung_tests: Vec<String>,
}

fn string_list(object: &Map<String, Value>, key: &str) -> Vec<String> {
    object
        .get(key)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .take(64)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn drain_seq<'de, A: SeqAccess<'de>>(mut seq: A) -> Result<(), A::Error> {
    while seq.next_element::<IgnoredAny>()?.is_some() {}
    Ok(())
}

fn drain_map<'de, A: MapAccess<'de>>(mut map: A) -> Result<(), A::Error> {
    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
    Ok(())
}

struct LenientOptStringVisitor;

impl<'de> Visitor<'de> for LenientOptStringVisitor {
    type Value = Option<String>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an optional string (other JSON types ignored)")
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Some(v.to_owned()))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
        Ok(Some(v))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        drain_seq(seq)?;
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        drain_map(map)?;
        Ok(None)
    }
}

struct LenientOptString(Option<String>);

impl<'de> Deserialize<'de> for LenientOptString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_any(LenientOptStringVisitor)
            .map(Self)
    }
}

fn de_opt_string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    deserializer.deserialize_any(LenientOptStringVisitor)
}

fn de_opt_f64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<f64>, D::Error> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = Option<f64>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an optional float (other JSON types ignored)")
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            Ok(v.is_finite().then_some(v))
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v as f64))
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v as f64))
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(seq)?;
            Ok(None)
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            drain_map(map)?;
            Ok(None)
        }
    }
    deserializer.deserialize_any(V)
}

fn de_opt_whole<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = Option<u64>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an optional non-negative whole number (other JSON types ignored)")
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(u64::try_from(v).ok())
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            Ok((v.is_finite()
                && v >= 0.0
                && v.fract().abs() < f64::EPSILON
                && v <= u64::MAX as f64)
                .then_some(v as u64))
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(seq)?;
            Ok(None)
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            drain_map(map)?;
            Ok(None)
        }
    }
    deserializer.deserialize_any(V)
}

fn de_opt_i64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<i64>, D::Error> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = Option<i64>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an optional integer (other JSON types ignored)")
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(i64::try_from(v).ok())
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(seq)?;
            Ok(None)
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            drain_map(map)?;
            Ok(None)
        }
    }
    deserializer.deserialize_any(V)
}

fn de_bool_lenient<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = bool;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a boolean (other JSON types default to false)")
        }
        fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
            Ok(v)
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok(false)
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok(false)
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok(false)
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(false)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(false)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(seq)?;
            Ok(false)
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            drain_map(map)?;
            Ok(false)
        }
    }
    deserializer.deserialize_any(V)
}

fn de_opt_run_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = Option<String>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a non-empty string or number run ID")
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            let trimmed = v.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_owned()))
        }
        fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
            let trimmed = v.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else if trimmed.len() == v.len() {
                Ok(Some(v))
            } else {
                Ok(Some(trimmed.to_owned()))
            }
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            Ok(serde_json::Number::from_f64(v).map(|n| n.to_string()))
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(seq)?;
            Ok(None)
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            drain_map(map)?;
            Ok(None)
        }
    }
    deserializer.deserialize_any(V)
}

fn de_string_list_lenient<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = Vec<String>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a list of strings (non-strings ignored, capped at 64)")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while out.len() < 64 {
                let Some(item) = seq.next_element::<LenientOptString>()? else {
                    return Ok(out);
                };
                if let Some(s) = item.0 {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        if trimmed.len() == s.len() {
                            out.push(s);
                        } else {
                            out.push(trimmed.to_owned());
                        }
                    }
                }
            }
            drain_seq(seq)?;
            Ok(out)
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            drain_map(map)?;
            Ok(Vec::new())
        }
    }
    deserializer.deserialize_any(V)
}

#[derive(Deserialize)]
struct RawEvent {
    #[serde(default, deserialize_with = "de_opt_string")]
    class: Option<String>,
    #[serde(default, deserialize_with = "de_opt_f64")]
    mem_gb: Option<f64>,
    #[serde(default, deserialize_with = "de_opt_whole")]
    memory_peak_bytes: Option<u64>,
    #[serde(default, deserialize_with = "de_opt_string")]
    memory_advice: Option<String>,
    #[serde(default, deserialize_with = "de_bool_lenient")]
    oom_killed: bool,
    #[serde(default, deserialize_with = "de_opt_whole")]
    late_secs: Option<u64>,
    #[serde(default, deserialize_with = "de_opt_whole")]
    typical_secs: Option<u64>,
    #[serde(default, deserialize_with = "de_opt_whole")]
    window_secs: Option<u64>,
    #[serde(default, deserialize_with = "de_bool_lenient")]
    backfilled: bool,
    #[serde(default, deserialize_with = "de_opt_string")]
    event: Option<String>,
    #[serde(default, deserialize_with = "de_opt_f64")]
    at: Option<f64>,
    #[serde(default, deserialize_with = "de_opt_string")]
    owner: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    project: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    label: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    command: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    caller: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    cwd: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    branch: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    lane: Option<String>,
    #[serde(default, deserialize_with = "de_opt_run_id")]
    order_up_run: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    paseo_agent: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    reason: Option<String>,
    #[serde(default, deserialize_with = "de_opt_i64")]
    exit: Option<i64>,
    #[serde(default, deserialize_with = "de_opt_string")]
    during: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string")]
    error: Option<String>,
    #[serde(default, deserialize_with = "de_string_list_lenient")]
    failed_tests: Vec<String>,
    #[serde(default, deserialize_with = "de_string_list_lenient")]
    hung_tests: Vec<String>,
}

impl Event {
    /// Directly deserializes one JSON object line into an [`Event`] without
    /// allocating an intermediate `serde_json::Value` DOM, falling back to
    /// [`Event::from_value`] when duplicate JSON fields occur so last-value
    /// semantics are preserved.
    fn from_json_str(line: &str) -> Option<Event> {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            return None;
        }
        match serde_json::from_str::<RawEvent>(trimmed) {
            Ok(raw) => Some(Event {
                class: raw.class,
                mem_gb: raw.mem_gb,
                memory_peak_bytes: raw.memory_peak_bytes,
                memory_advice: raw.memory_advice,
                oom_killed: raw.oom_killed,
                late_secs: raw.late_secs,
                typical_secs: raw.typical_secs,
                window_secs: raw.window_secs,
                backfilled: raw.backfilled,
                event: raw.event?,
                at: raw.at?,
                owner: raw.owner,
                project: raw.project,
                label: raw.label,
                command: raw.command,
                caller: raw.caller,
                cwd: raw.cwd,
                branch: raw.branch,
                lane: raw.lane,
                order_up_run: raw.order_up_run,
                paseo_agent: raw.paseo_agent,
                reason: raw.reason,
                exit: raw.exit,
                during: raw.during,
                error: raw.error,
                failed_tests: raw.failed_tests,
                hung_tests: raw.hung_tests,
            }),
            Err(_) => serde_json::from_str::<Value>(trimmed)
                .ok()
                .and_then(|value| Event::from_value(&value)),
        }
    }

    /// An event needs its kind and time; every other field is read on its own.
    pub fn from_value(value: &Value) -> Option<Event> {
        let object = value.as_object()?;
        Some(Event {
            class: text(object, "class"),
            mem_gb: number(object, "mem_gb"),
            memory_peak_bytes: whole(object, "memory_peak_bytes"),
            memory_advice: text(object, "memory_advice"),
            oom_killed: object
                .get("oom_killed")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            late_secs: whole(object, "late_secs"),
            typical_secs: whole(object, "typical_secs"),
            window_secs: whole(object, "window_secs"),
            backfilled: object
                .get("backfilled")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            event: text(object, "event")?,
            at: number(object, "at")?,
            owner: text(object, "owner"),
            project: text(object, "project"),
            label: text(object, "label"),
            command: text(object, "command"),
            caller: text(object, "caller"),
            cwd: text(object, "cwd"),
            branch: text(object, "branch"),
            lane: text(object, "lane"),
            order_up_run: object.get("order_up_run").and_then(|v| match v {
                Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            }),
            paseo_agent: text(object, "paseo_agent"),
            reason: text(object, "reason"),
            exit: object.get("exit").and_then(Value::as_i64),
            during: text(object, "during"),
            error: text(object, "error"),
            failed_tests: string_list(object, "failed_tests"),
            hung_tests: string_list(object, "hung_tests"),
        })
    }
}

/// Opens `path` without following symlinks or blocking on FIFOs, then verifies
/// on the opened file descriptor that it is a regular file within `max_bytes`.
fn open_bounded_regular_file(path: &Path, max_bytes: u64) -> Option<(File, u64)> {
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(not(unix))]
    {
        let meta = fs::symlink_metadata(path).ok()?;
        if !meta.file_type().is_file() || meta.len() > max_bytes {
            return None;
        }
    }
    let file = opts.open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.file_type().is_file() || meta.len() > max_bytes {
        return None;
    }
    Some((file, meta.len()))
}

/// Streams a bounded regular JSONL history file line-by-line into `events`,
/// reusing `line` so large history files never allocate a full-file buffer or
/// `serde_json::Value` DOM. Skips symlinks, non-regular files, oversized files,
/// invalid UTF-8, and damaged JSON lines.
fn stream_events_file(path: &Path, line: &mut String, events: &mut Vec<Event>) {
    let Some((file, _)) = open_bounded_regular_file(path, MAX_HISTORY_FILE_BYTES) else {
        return;
    };
    let mut reader = BufReader::new(file.take(MAX_HISTORY_FILE_BYTES + 1));
    let start_len = events.len();
    let mut total_bytes: u64 = 0;
    loop {
        line.clear();
        match reader.read_line(line) {
            Ok(0) => break,
            Ok(n) => {
                total_bytes = total_bytes.saturating_add(n as u64);
                if total_bytes > MAX_HISTORY_FILE_BYTES {
                    events.truncate(start_len);
                    return;
                }
                if let Some(ev) = Event::from_json_str(line) {
                    events.push(ev);
                }
            }
            Err(_) => {
                events.truncate(start_len);
                return;
            }
        }
    }
}

/// Events from the last `days` UTC day files (clamped to `1..=8`), oldest first.
/// Skips symlinks, oversized files, and damaged JSON lines.
pub fn read_events_days(home: &Path, now: f64, days: usize) -> Vec<Event> {
    let directory = home.join(HISTORY_DIR);
    let count = days.clamp(1, MAX_HISTORY_DAYS);
    let mut events = Vec::new();
    let mut line = String::new();
    for back in (0..count).rev() {
        let day = utc_date(now - (back as f64) * 86_400.0);
        let path = directory.join(format!("{day}.jsonl"));
        stream_events_file(&path, &mut line, &mut events);
    }
    events
}

/// Events from the UTC day files of yesterday and today, oldest first. Damaged lines are skipped.
pub fn read_events(home: &Path, now: f64) -> Vec<Event> {
    read_events_days(home, now, 2)
}

/// The UTC calendar date of a Unix time, as `YYYY-MM-DD`.
pub fn utc_date(unix: f64) -> String {
    let (year, month, day) = civil_from_days((unix / 86_400.0).floor() as i64);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Days since 1970-01-01 to a proleptic Gregorian date (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = (if z >= 0 { z } else { z - 146_096 }) / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * shifted_month + 2) / 5 + 1) as u32;
    let month = (if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    }) as u32;
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// The default class's priority, as `slots.load_policy` would give it for this policy text.
///
/// It orders records that carry no priority, such as the controller's own. A policy that
/// `slots.validate_policy` rejects falls back to `slots.DEFAULT_POLICY`, whose priority is 0;
/// so does an unparsable or missing one.
pub fn default_priority(policy: &str) -> i64 {
    toml::from_str::<toml::Table>(policy)
        .ok()
        .and_then(|raw| validated_default_priority(&raw))
        .unwrap_or(0)
}

fn strings(value: Option<&toml::Value>) -> Option<Vec<String>> {
    match value {
        None => Some(Vec::new()),
        Some(value) => value
            .as_array()?
            .iter()
            .map(|item| item.as_str().map(str::to_string))
            .collect(),
    }
}

/// `slots.validate_policy`, rule for rule. `None` means slots would reject the policy.
fn validated_default_priority(raw: &toml::Table) -> Option<i64> {
    struct Class {
        priority: i64,
        bumpable: bool,
        bumps: Vec<String>,
        units: Vec<String>,
    }
    let tables = raw.get("classes")?.as_table()?;
    if tables.is_empty() {
        return None;
    }
    let mut classes = HashMap::new();
    for (name, entry) in tables {
        let entry = entry.as_table()?;
        if entry
            .keys()
            .any(|key| !matches!(key.as_str(), "priority" | "bumpable" | "bumps" | "units"))
        {
            return None;
        }
        let priority = entry.get("priority")?.as_integer()?;
        let bumpable = match entry.get("bumpable") {
            None => false,
            Some(value) => value.as_bool()?,
        };
        let bumps = strings(entry.get("bumps"))?;
        let units = strings(entry.get("units"))?;
        if units.iter().any(String::is_empty) {
            return None;
        }
        classes.insert(
            name.clone(),
            Class {
                priority,
                bumpable,
                bumps,
                units,
            },
        );
    }
    for class in classes.values() {
        for target in &class.bumps {
            let target = classes.get(target)?;
            if !target.bumpable || target.priority >= class.priority {
                return None;
            }
        }
    }
    let default_name = match raw.get("default_class") {
        None => "normal",
        Some(value) => value.as_str()?,
    };
    let default = classes.get(default_name)?;
    if !default.units.is_empty() {
        return None;
    }
    if let Some(rules) = raw.get("match") {
        for rule in rules.as_array()? {
            let rule = rule.as_table()?;
            let known = rule
                .get("class")
                .and_then(toml::Value::as_str)
                .is_some_and(|class| classes.contains_key(class));
            let allowed = rule
                .keys()
                .all(|key| matches!(key.as_str(), "class" | "project" | "command" | "unit"));
            let selects = rule
                .keys()
                .any(|key| matches!(key.as_str(), "project" | "command" | "unit"));
            if !known || !allowed || !selects || !rule.values().all(toml::Value::is_str) {
                return None;
            }
        }
    }
    Some(default.priority)
}

/// The host's shape, as `slots.host_resources` measures it.
#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
pub struct Host {
    pub cores: u64,
    pub mem_total_gb: u64,
}

impl Host {
    pub fn from_proc(meminfo: &str, cpuinfo: &str) -> Host {
        let kib = meminfo
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|number| number.parse::<u64>().ok())
            .unwrap_or(0);
        let cores = cpuinfo
            .lines()
            .filter(|line| line.starts_with("processor"))
            .count() as u64;
        Host {
            cores: cores.max(1),
            mem_total_gb: kib / (1024 * 1024),
        }
    }

    pub fn read() -> Host {
        Host::from_proc(
            &fs::read_to_string("/proc/meminfo").unwrap_or_default(),
            &fs::read_to_string("/proc/cpuinfo").unwrap_or_default(),
        )
    }

    /// The claimable pool (`slots.pool_budget`): memory less the reserve, and every core.
    pub fn pool(&self) -> (u64, u64) {
        (
            self.mem_total_gb.saturating_sub(RESERVE_GB).max(1),
            self.cores.max(1),
        )
    }
}

/// Safe metadata for one Paseo agent, read from `~/.paseo/agents/*/*.json`.
///
/// Never reads chat transcripts, credentials, or persistence blobs.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PaseoAgent {
    pub id: String,
    pub title: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub cwd: Option<String>,
    pub status: String,
    pub requires_attention: bool,
    pub attention_reason: Option<String>,
    pub created_at: Option<f64>,
    pub last_activity_at: Option<f64>,
    pub archived: bool,
    pub internal: bool,
    pub workstream: Option<String>,
    pub order_up_project: Option<String>,
    pub order_up_title: Option<String>,
    pub order_up_role: Option<String>,
    pub kitchen_run: Option<String>,
}

impl PaseoAgent {
    pub fn from_value(value: &Value) -> Option<PaseoAgent> {
        let object = value.as_object()?;
        let id = text(object, "id").filter(|id| !id.is_empty())?;
        let status = text(object, "lastStatus").unwrap_or_else(|| "idle".to_string());
        let labels = object.get("labels").and_then(Value::as_object);
        let label = |key: &str| {
            labels
                .and_then(|map| map.get(key))
                .and_then(Value::as_str)
                .map(decode_percent)
                .map(|decoded| decoded.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let metadata_workstream = object
            .get("metadata")
            .and_then(Value::as_object)
            .and_then(|meta| meta.get("order-up"))
            .and_then(Value::as_object)
            .and_then(|order_up| order_up.get("workstream"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let model = object
            .get("runtimeInfo")
            .and_then(Value::as_object)
            .and_then(|info| text(info, "model"))
            .or_else(|| {
                object
                    .get("config")
                    .and_then(Value::as_object)
                    .and_then(|cfg| text(cfg, "model"))
            })
            .filter(|value| !value.is_empty());
        let last_activity_at = text(object, "lastActivityAt")
            .as_deref()
            .and_then(parse_rfc3339)
            .or_else(|| text(object, "updatedAt").as_deref().and_then(parse_rfc3339));
        let requires_attention = object
            .get("requiresAttention")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let attention_reason = requires_attention
            .then(|| text(object, "attentionReason").filter(|reason| !reason.trim().is_empty()))
            .flatten();
        Some(PaseoAgent {
            id,
            title: text(object, "title").filter(|title| !title.trim().is_empty()),
            provider: text(object, "provider").filter(|provider| !provider.is_empty()),
            model,
            cwd: text(object, "cwd").filter(|cwd| !cwd.is_empty()),
            status,
            requires_attention,
            attention_reason,
            created_at: text(object, "createdAt").as_deref().and_then(parse_rfc3339),
            last_activity_at,
            archived: object
                .get("archivedAt")
                .is_some_and(|value| !value.is_null()),
            internal: object
                .get("internal")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            workstream: label("order-up.workstream").or(metadata_workstream),
            order_up_project: label("order-up.project"),
            order_up_title: label("order-up.title"),
            order_up_role: label("order-up.role").or_else(|| label("kitchen.role")),
            kitchen_run: label("order-up.run").or_else(|| label("kitchen.run")),
        })
    }
}

/// Read up to `max_bytes` from a regular (non-symlink) file, returning `None` if larger or unreadable.
fn read_bounded_regular_file(path: &Path, max_bytes: u64) -> Option<String> {
    let (file, len) = open_bounded_regular_file(path, max_bytes)?;
    let mut buf = Vec::with_capacity(len.min(max_bytes) as usize);
    file.take(max_bytes + 1).read_to_end(&mut buf).ok()?;
    if buf.len() as u64 > max_bytes {
        return None;
    }
    String::from_utf8(buf).ok()
}

/// Read all non-internal Paseo agent metadata files under `~/.paseo/agents/*/*.json`.
///
/// Read only: skips symlinks, files over 256 KiB, and damaged JSON. Deduplicates by agent ID
/// deterministically, keeping the most recently active entry.
pub fn read_paseo_agents(home: &Path) -> Vec<PaseoAgent> {
    let root = home.join(PASEO_AGENTS_DIR);
    let Ok(workspaces) = fs::read_dir(&root) else {
        return Vec::new();
    };
    let mut workspace_paths: Vec<_> = workspaces
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|ft| ft.is_dir()))
        .map(|entry| entry.path())
        .collect();
    workspace_paths.sort();

    let mut by_id: HashMap<String, PaseoAgent> = HashMap::new();
    for workspace_path in workspace_paths {
        let Ok(entries) = fs::read_dir(&workspace_path) else {
            continue;
        };
        let mut files: Vec<_> = entries
            .filter_map(Result::ok)
            .filter(|entry| {
                entry.file_type().is_ok_and(|ft| ft.is_file())
                    && entry
                        .file_name()
                        .to_str()
                        .is_some_and(|name| name.ends_with(".json"))
            })
            .map(|entry| entry.path())
            .collect();
        files.sort();
        for path in files {
            let Some(text) = read_bounded_regular_file(&path, MAX_AGENT_FILE_BYTES) else {
                continue;
            };
            let Some(agent) = serde_json::from_str::<Value>(&text)
                .ok()
                .as_ref()
                .and_then(PaseoAgent::from_value)
            else {
                continue;
            };
            if agent.internal {
                continue;
            }
            let stamp =
                |item: &PaseoAgent| item.last_activity_at.or(item.created_at).unwrap_or(0.0);
            let replace = by_id
                .get(&agent.id)
                .is_none_or(|existing| stamp(&agent) >= stamp(existing));
            if replace {
                by_id.insert(agent.id.clone(), agent);
            }
        }
    }
    let mut agents: Vec<PaseoAgent> = by_id.into_values().collect();
    agents.sort_by(|a, b| a.id.cmp(&b.id));
    agents
}

/// True when `value` is safe as a single URL path segment (no dot-segments or separators).
pub fn is_safe_path_segment(value: &str, max_len: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_len
        && value != "."
        && !value.contains("..")
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

/// Read Paseo's server ID from `~/.paseo/server-id` when present and safe for a URL path segment.
pub fn read_paseo_server_id(home: &Path) -> Option<String> {
    let raw = read_bounded_regular_file(&home.join(PASEO_SERVER_ID), 128)?;
    let trimmed = raw.trim();
    if !is_safe_path_segment(trimmed, 64) {
        return None;
    }
    Some(trimmed.to_string())
}

/// Validate a configured Paseo web base URL (http or https, required host, no credentials,
/// query, fragment, backslash, percent, or whitespace/control chars).
pub fn paseo_base_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))?;
    if rest.is_empty()
        || rest.starts_with('/')
        || !rest.is_ascii()
        || rest.bytes().any(|byte| {
            byte.is_ascii_control()
                || byte.is_ascii_whitespace()
                || matches!(byte, b'@' | b'?' | b'#' | b'\\' | b'%')
        })
    {
        return None;
    }
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, Some(path)),
        None => (rest, None),
    };
    if !valid_authority(authority) {
        return None;
    }
    if let Some(path) = path {
        if !path.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'~' | b'-' | b'/')
        }) {
            return None;
        }
    }
    Some(trimmed.to_string())
}

fn valid_authority(authority: &str) -> bool {
    if authority.is_empty() {
        return false;
    }
    if let Some(after_open) = authority.strip_prefix('[') {
        let Some((addr, rest)) = after_open.split_once(']') else {
            return false;
        };
        if addr.is_empty()
            || !addr
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b':')
        {
            return false;
        }
        return match rest {
            "" => true,
            _ => rest
                .strip_prefix(':')
                .is_some_and(|port| !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())),
        };
    }
    let (host, port) = match authority.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    if host.is_empty()
        || !host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return false;
    }
    match port {
        None => true,
        Some(port) => !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()),
    }
}

/// Live cgroup memory use and optional hard limit of a service (such as `paseo.service`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ServiceMemory {
    pub used_gb: f64,
    pub max_gb: Option<f64>,
}

/// Read `memory.current` and `memory.max` from a cgroup v2 directory.
pub fn read_cgroup_memory(dir: &Path) -> Option<ServiceMemory> {
    let used: u64 = fs::read_to_string(dir.join("memory.current"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let max_gb = fs::read_to_string(dir.join("memory.max"))
        .ok()
        .and_then(|text| text.trim().parse::<u64>().ok())
        .map(|bytes| bytes as f64 / GIB);
    Some(ServiceMemory {
        used_gb: used as f64 / GIB,
        max_gb,
    })
}

/// Parse an RFC 3339 UTC or offset timestamp (`YYYY-MM-DDTHH:MM:SS(.fff)?(Z|±HH:MM)`).
pub fn parse_rfc3339(input: &str) -> Option<f64> {
    let s = input.trim();
    if !s.is_ascii() || s.len() < 20 {
        return None;
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't' | b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let digits = |span: &str| span.bytes().all(|byte| byte.is_ascii_digit());
    if !digits(&s[0..4])
        || !digits(&s[5..7])
        || !digits(&s[8..10])
        || !digits(&s[11..13])
        || !digits(&s[14..16])
        || !digits(&s[17..19])
    {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    let hour: u32 = s[11..13].parse().ok()?;
    let minute: u32 = s[14..16].parse().ok()?;
    let second: u32 = s[17..19].parse().ok()?;
    if !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let mut rest = &s[19..];
    let mut frac = 0.0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len == 0 {
            return None;
        }
        let frac_str = &after_dot[..digits_len.min(9)];
        let numerator: f64 = frac_str.parse().ok()?;
        frac = numerator / 10_f64.powi(frac_str.len() as i32);
        rest = &after_dot[digits_len..];
    }
    let offset_seconds: i64 = if rest.eq_ignore_ascii_case("z") {
        0
    } else if rest.len() == 6
        && matches!(rest.as_bytes()[0], b'+' | b'-')
        && rest.as_bytes()[3] == b':'
        && digits(&rest[1..3])
        && digits(&rest[4..6])
    {
        let sign: i64 = if rest.as_bytes()[0] == b'+' { 1 } else { -1 };
        let oh: u32 = rest[1..3].parse().ok()?;
        let om: u32 = rest[4..6].parse().ok()?;
        if oh > 23 || om > 59 {
            return None;
        }
        sign * (i64::from(oh) * 3_600 + i64::from(om) * 60)
    } else {
        return None;
    };
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + i64::from(hour) * 3_600 + i64::from(minute) * 60 + i64::from(second)
        - offset_seconds;
    Some(secs as f64 + frac)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => 0,
    }
}

/// Proleptic Gregorian date to days since 1970-01-01 (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = (if y >= 0 { y } else { y - 399 }) / 400;
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Decode `%XX` sequences in Paseo labels (such as `order-up.title`). Invalid escapes pass through.
fn decode_percent(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| input.to_string())
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, text: &str) {
        fs::create_dir_all(dir).unwrap();
        fs::write(dir.join(name), text).unwrap();
    }

    #[test]
    fn ledger_reads_old_and_new_records_and_skips_partial_ones() {
        let home = tempfile::tempdir().unwrap();
        let pool = home.path().join(POOL_DIR);
        write(
            &pool,
            "claim-1-a.json",
            r#"{"lane":"exclusive","mem_gb":27,"jobs":24,"locks":[],"project":"example/demo","owner":"lab-gate-a.service"}"#,
        );
        write(&pool, "claim-2-b.json", "");
        write(
            &pool,
            "wait-00000000000000000007-c.json",
            r#"{"project":"example/order-up","label":"tests","branch":"feat/x","queued_at":1.5,"order":7,"bumps":[]}"#,
        );
        write(&pool, "wait-00000000000000000009-d.json", "{\"project\": ");
        write(&pool, "pool.lock", "");
        write(&pool, "bump-lab-gate-a.service.json", "{}");
        let before: Vec<_> = fs::read_dir(&pool)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();

        let ledger = read_ledger(home.path());

        assert_eq!(ledger.claims.len(), 1);
        assert_eq!(ledger.claims[0].record.mem_gb, Some(27.0));
        assert_eq!(ledger.claims[0].record.label, None);
        assert_eq!(ledger.tickets.len(), 1);
        assert_eq!(ledger.tickets[0].record.branch.as_deref(), Some("feat/x"));
        assert_eq!(ledger.tickets[0].order(), 7);
        assert_eq!(
            ledger.unreadable,
            vec!["wait-00000000000000000009-d.json".to_string()]
        );
        let after: Vec<_> = fs::read_dir(&pool)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(before.len(), after.len(), "the board never removes a file");
    }

    #[test]
    fn a_missing_ledger_is_an_empty_builder() {
        let home = tempfile::tempdir().unwrap();
        assert_eq!(read_ledger(home.path()), Ledger::default());
    }

    #[test]
    fn is_safe_path_segment_rejects_embedded_double_dots() {
        assert!(!is_safe_path_segment(".", 64));
        assert!(!is_safe_path_segment("..", 64));
        assert!(!is_safe_path_segment("....", 64));
        assert!(!is_safe_path_segment("a..b", 64));
        assert!(is_safe_path_segment("srv_01-a.b", 64));
    }

    #[test]
    fn order_falls_back_to_the_file_name_like_slots_turn() {
        let entry = |file: &str, order: Option<Value>| Entry {
            file: file.to_string(),
            record: Record {
                order,
                ..Record::default()
            },
        };
        assert_eq!(
            entry("wait-00000415989413927157-x.json", None).order(),
            415_989_413_927_157
        );
        assert_eq!(
            entry("wait-00000000000000000005-x.json", Some(Value::from(3))).order(),
            3
        );
        assert_eq!(
            entry("wait-00000000000000000005-x.json", Some(Value::from("3"))).order(),
            5
        );
        assert_eq!(entry("wait-broken.json", None).order(), u128::MAX);
    }

    #[test]
    fn utc_dates_match_the_calendar() {
        assert_eq!(utc_date(0.0), "1970-01-01");
        assert_eq!(utc_date(951_782_400.0), "2000-02-29");
        assert_eq!(utc_date(1_796_688_000.0), "2026-12-08");
        assert_eq!(utc_date(1_796_774_399.9), "2026-12-08");
        assert_eq!(utc_date(4_102_444_800.0), "2100-01-01");
    }

    #[test]
    fn events_come_from_yesterday_and_today_and_damaged_lines_are_skipped() {
        let home = tempfile::tempdir().unwrap();
        let history = home.path().join(HISTORY_DIR);
        write(
            &history,
            "2026-12-07.jsonl",
            "{\"event\":\"queued\",\"at\":1}\n",
        );
        write(
            &history,
            "2026-12-08.jsonl",
            "{\"event\":\"waiting\",\"at\":2,\"owner\":\"a\",\"reason\":\"busy\"}\n",
        );
        write(&history, "2026-12-09.jsonl", "{\"event\":\"queued\",\"at\":3}\n{\"event\": \n[1]\n{\"event\":\"finished\",\"at\":4,\"exit\":0}\n");

        let events = read_events(home.path(), 1_796_774_400.0 + 60.0);

        let kinds: Vec<_> = events.iter().map(|e| (e.event.as_str(), e.at)).collect();
        assert_eq!(
            kinds,
            vec![("waiting", 2.0), ("queued", 3.0), ("finished", 4.0)]
        );
        assert_eq!(events[0].reason.as_deref(), Some("busy"));
    }

    #[test]
    fn default_priority_follows_slots_load_policy() {
        let live = "default_class = \"normal\" # comment\n\n[classes.campaign]\nbumpable = true\npriority = 40\n\n\
                    [classes.release]\nbumps = [\"campaign\"]\npriority = 100\nunits = [\"release@*.service\"]\n\n\
                    [classes.normal]\npriority = 50\n\n[[match]]\nclass = \"campaign\"\ncommand = \"*/mutation/*\"\n";
        assert_eq!(default_priority(live), 50);
        // slots uses "normal" when default_class is absent, and TOML literal strings are plain strings.
        assert_eq!(default_priority("[classes.normal]\npriority = 50\n"), 50);
        assert_eq!(
            default_priority("default_class = 'fast'\n[classes.fast]\npriority = 70\n"),
            70
        );
        // slots.validate_policy rejects each policy below, so slots uses priority 0.
        for rejected in [
            "",
            "not toml = = =",
            "default_class = \"missing\"\n[classes.normal]\npriority = 7\n",
            "[classes.normal]\npriority = \"50\"\n",
            "[classes.normal]\npriority = 50\ncolour = \"red\"\n",
            "[classes.normal]\npriority = 50\nunits = [\"only@*.service\"]\n",
            "[classes.normal]\npriority = 50\nbumps = [\"campaign\"]\n[classes.campaign]\npriority = 40\n",
            "[classes.normal]\npriority = 50\nbumps = [\"campaign\"]\n[classes.campaign]\npriority = 60\nbumpable = true\n",
            "[classes.normal]\npriority = 50\n[[match]]\nclass = \"normal\"\n",
            "[classes.normal]\npriority = 50\n[[match]]\nclass = \"other\"\nproject = \"x\"\n",
        ] {
            assert_eq!(default_priority(rejected), 0, "{rejected}");
        }
    }

    #[test]
    fn a_field_of_an_unexpected_type_loses_only_that_field() {
        let value: Value = serde_json::from_str(
            r#"{"project":"p","jobs":2.0,"mem_gb":4,"priority":"50","label":7,"owner":"lab-gate-a.service"}"#,
        )
        .unwrap();
        let record = Record::from_value(&value).unwrap();
        assert_eq!(
            (record.jobs, record.mem_gb, record.priority, record.label),
            (Some(2), Some(4.0), None, None)
        );
        assert_eq!(record.owner.as_deref(), Some("lab-gate-a.service"));
        assert_eq!(Record::from_value(&Value::from(3)), None);
        let event: Value =
            serde_json::from_str(r#"{"event":"finished","at":5,"exit":"0","cwd":"/w"}"#).unwrap();
        let event = Event::from_value(&event).unwrap();
        assert_eq!((event.exit, event.cwd.as_deref()), (None, Some("/w")));
        assert_eq!(
            Event::from_value(&serde_json::from_str(r#"{"at":5}"#).unwrap()),
            None
        );
    }

    #[test]
    fn host_shape_and_pool_follow_slots() {
        let host = Host::from_proc(
            "MemTotal:       32768000 kB\n",
            "processor\t: 0\nmodel\nprocessor\t: 1\n",
        );
        assert_eq!(
            host,
            Host {
                cores: 2,
                mem_total_gb: 31
            }
        );
        assert_eq!(host.pool(), (27, 2));
        assert_eq!(Host::from_proc("", "").pool(), (1, 1));
    }

    #[test]
    fn paseo_agents_read_safe_metadata_decode_labels_and_skip_internal_and_damaged() {
        let home = tempfile::tempdir().unwrap();
        let ws = home.path().join(PASEO_AGENTS_DIR).join("ws-a");
        write(
            &ws,
            "a1.json",
            r#"{
                "id": "2390c5b3-cd6b-4af2-8bb0-5c376370f602",
                "provider": "antigravity",
                "cwd": "/home/operator/repos/investigation",
                "createdAt": "2026-12-09T01:54:50.990Z",
                "lastActivityAt": "2026-12-09T03:19:40.258Z",
                "title": "Build board work units",
                "lastStatus": "running",
                "requiresAttention": false,
                "internal": false,
                "runtimeInfo": { "model": "gemini-4-neon" },
                "labels": {
                    "order-up.workstream": "LAB-84",
                    "order-up.project": "example/order-up",
                    "order-up.title": "Work%20units%20on%20board",
                    "order-up.role": "implement"
                }
            }"#,
        );
        write(
            &ws,
            "internal.json",
            r#"{"id":"int-1","lastStatus":"running","internal":true}"#,
        );
        write(&ws, "damaged.json", "{not json");
        write(
            &ws,
            "oversized.json",
            &format!(
                r#"{{"id":"huge","lastStatus":"running","pad":"{}"}}"#,
                "x".repeat(MAX_AGENT_FILE_BYTES as usize + 16)
            ),
        );
        #[cfg(unix)]
        std::os::unix::fs::symlink(ws.join("a1.json"), ws.join("link.json")).unwrap();
        write(
            &ws,
            "stale-reason.json",
            r#"{"id":"a2","lastStatus":"running","requiresAttention":false,"attentionReason":"old","labels":{"order-up.title":"%20%20"}}"#,
        );
        let agents = read_paseo_agents(home.path());
        assert_eq!(agents.len(), 2);
        let agent = agents
            .iter()
            .find(|a| a.id.starts_with("2390c5b3"))
            .unwrap();
        assert_eq!(agent.model.as_deref(), Some("gemini-4-neon"));
        assert_eq!(agent.workstream.as_deref(), Some("LAB-84"));
        assert_eq!(agent.order_up_project.as_deref(), Some("example/order-up"));
        assert_eq!(agent.order_up_title.as_deref(), Some("Work units on board"));
        assert_eq!(agent.order_up_role.as_deref(), Some("implement"));
        assert!(agent.last_activity_at.is_some());

        let stale_reason = agents.iter().find(|a| a.id == "a2").unwrap();
        assert_eq!(stale_reason.attention_reason, None);
        assert_eq!(stale_reason.order_up_title, None);
    }

    #[test]
    fn paseo_server_id_and_base_url_reject_unsafe_values() {
        let home = tempfile::tempdir().unwrap();
        write(
            &home.path().join(".paseo"),
            "server-id",
            "srv_DemoBuilder1\n",
        );
        assert_eq!(
            read_paseo_server_id(home.path()).as_deref(),
            Some("srv_DemoBuilder1")
        );
        for bad_id in ["../evil\n", ".\n", "..\n", "a/b\n", "   \n"] {
            write(&home.path().join(".paseo"), "server-id", bad_id);
            assert_eq!(read_paseo_server_id(home.path()), None, "{bad_id:?}");
        }

        assert_eq!(
            paseo_base_url("https://paseo.example.test/").as_deref(),
            Some("https://paseo.example.test")
        );
        assert_eq!(
            paseo_base_url("http://127.0.0.1:6767/sub").as_deref(),
            Some("http://127.0.0.1:6767/sub")
        );
        for bad in [
            "javascript:alert(1)",
            "https://user:pass@paseo.example.test",
            "https://paseo.example.test/foo bar",
            "https://",
            "https:///",
            "https:///evil.com",
            "https://paseo.example.test?x=1",
            "https://paseo.example.test#frag",
            "https://paseo.example.test\\evil",
            "https://paseo.example.test/%2e%2e",
        ] {
            assert_eq!(paseo_base_url(bad), None, "{bad}");
        }
    }

    #[test]
    fn rfc3339_parses_utc_and_offset_timestamps_and_rejects_malformed_or_non_ascii() {
        assert_eq!(parse_rfc3339("1970-01-01T00:00:00Z"), Some(0.0));
        assert_eq!(parse_rfc3339("2026-12-09T03:00:00Z"), Some(1_796_785_200.0));
        assert_eq!(
            parse_rfc3339("2026-12-08T22:00:00-05:00"),
            Some(1_796_785_200.0)
        );
        assert!(parse_rfc3339("2024-02-29T00:00:00Z").is_some());
        for bad in [
            "not-a-timestamp",
            "2026-12-09T03:00:0éZ",
            "2026-02-29T00:00:00Z",
            "2026-02-30T00:00:00Z",
            "2026-12-09T03:00:00+-1:00",
            "2026-12-09T03:00:00+01:-5",
            "+026-12-09T03:00:00Z",
        ] {
            assert_eq!(parse_rfc3339(bad), None, "{bad}");
        }
    }

    #[test]
    fn cgroup_memory_reads_used_and_optional_max_in_gib() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "memory.current", "6979321856\n");
        write(dir.path(), "memory.max", "10737418240\n");
        let mem = read_cgroup_memory(dir.path()).unwrap();
        assert!((mem.used_gb - 6.5).abs() < 0.01, "{mem:?}");
        assert_eq!(mem.max_gb, Some(10.0));

        write(dir.path(), "memory.max", "max\n");
        let mem = read_cgroup_memory(dir.path()).unwrap();
        assert_eq!(mem.max_gb, None);
    }

    #[test]
    fn streaming_jsonl_matches_lenient_event_parsing_and_skips_symlinks() {
        let home = tempfile::tempdir().unwrap();
        let history = home.path().join(HISTORY_DIR);
        let many_tests: Vec<String> = (0..70).map(|i| format!("  t_{i}  ")).collect();
        let valid_line = serde_json::json!({
            "event": "finished",
            "at": 100.5,
            "owner": "lab-gate-1.service",
            "project": "org/repo",
            "mem_gb": 8,
            "memory_peak_bytes": 1024.0,
            "late_secs": 3.5,
            "typical_secs": 42,
            "window_secs": -5,
            "backfilled": true,
            "order_up_run": 99,
            "exit": "bad",
            "failed_tests": many_tests,
            "hung_tests": [1, " ", "hang_a"],
            "extra_nested": {"ignored": [1, 2, {"deep": true}]}
        })
        .to_string();
        let str_run_line = r#"{"event":"queued","at":101,"order_up_run":"  run-abc  ","backfilled":1,"failed_tests":"not-a-list"}"#;
        let dup_and_float_line =
            r#"{"event":"queued","at":102,"label":"first","label":"second","order_up_run":1.0}"#;
        let fake_array = r#"[null,null,null,null,null,null,null,false,"queued",102]"#;
        write(
            &history,
            "2026-12-09.jsonl",
            &format!(
                "{valid_line}\n{str_run_line}\n{dup_and_float_line}\n{fake_array}\nnot json\n"
            ),
        );
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            history.join("2026-12-09.jsonl"),
            history.join("2026-12-08.jsonl"),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::ffi::CString;
            use std::os::unix::ffi::OsStrExt;
            let fifo_path = history.join("2026-12-07.jsonl");
            let c_path = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        }

        let events = read_events_days(home.path(), 1_796_774_400.0 + 60.0, 3);
        // Symlinked 2026-12-08.jsonl and FIFO 2026-12-07.jsonl must be skipped without blocking;
        // only the 3 valid objects from 2026-12-09 remain.
        assert_eq!(events.len(), 3);
        let expected0 = Event::from_value(&serde_json::from_str(&valid_line).unwrap()).unwrap();
        let expected1 = Event::from_value(&serde_json::from_str(str_run_line).unwrap()).unwrap();
        let expected2 =
            Event::from_value(&serde_json::from_str(dup_and_float_line).unwrap()).unwrap();
        assert_eq!(events[0], expected0);
        assert_eq!(events[1], expected1);
        assert_eq!(events[2], expected2);
        assert_eq!(events[0].failed_tests.len(), 64);
        assert_eq!(events[0].failed_tests[0], "t_0");
        assert_eq!(events[0].hung_tests, vec!["hang_a"]);
        assert_eq!(events[0].order_up_run.as_deref(), Some("99"));
        assert_eq!(events[0].late_secs, None);
        assert_eq!(events[0].memory_peak_bytes, Some(1024));
        assert_eq!(events[0].exit, None);
        assert_eq!(events[1].order_up_run.as_deref(), Some("run-abc"));
        assert!(!events[1].backfilled);
        assert_eq!(events[2].label.as_deref(), Some("second"));
        assert_eq!(events[2].order_up_run.as_deref(), Some("1.0"));
        // Also exercise the direct RawEvent f64 path without duplicate keys.
        let float_only =
            Event::from_json_str(r#"{"event":"queued","at":103,"order_up_run":1.0}"#).unwrap();
        assert_eq!(float_only.order_up_run.as_deref(), Some("1.0"));
    }
}
