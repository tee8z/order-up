//! Per-target open-PR advancement policy (`[targets.<id>.pr_advance]`) and durable
//! auto-revise ledger persisted under `settings["pr_auto_revise_state"]`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// SQLite `settings` key storing serialized [`AutoReviseLedger`].
pub const PR_AUTO_REVISE_SETTING_KEY: &str = "pr_auto_revise_state";

/// Deterministic SHA-256 batch key identifying one exact owner `CHANGES_REQUESTED`
/// review set on one exact PR head commit (keyed by normalized PR URL rather than
/// target ID so re-enrolling a repository preserves deduplication).
pub fn review_batch_key(normalized_pr_url: &str, tracked_head: &str, review_ids: &[u64]) -> String {
    let unique: BTreeSet<u64> = review_ids.iter().copied().collect();
    let mut h = Sha256::new();
    h.update(b"order-up:auto-revise:v1\0");
    h.update(normalized_pr_url.as_bytes());
    h.update(b"\0");
    h.update(tracked_head.to_ascii_lowercase().as_bytes());
    h.update(b"\0");
    for id in unique {
        h.update(id.to_string().as_bytes());
        h.update(b",");
    }
    hex::encode(h.finalize())
}

/// Default maximum automatic `pr-revise` runs queued per pull request.
const DEFAULT_MAX_AUTO_REVISIONS_PER_PR: u32 = 2;

/// Upper bound accepted for `max_auto_revisions_per_pr`.
const MAX_AUTO_REVISIONS_PER_PR: u32 = 5;

/// Default minimum seconds between automatic `pr-revise` enqueues for the same PR.
const DEFAULT_AUTO_REVISE_COOLDOWN_SECS: u64 = 300;

/// Lower and upper bounds accepted for `auto_revise_cooldown_secs`.
const MIN_AUTO_REVISE_COOLDOWN_SECS: u64 = 60;
const MAX_AUTO_REVISE_COOLDOWN_SECS: u64 = 86_400;

/// Bounded retention limits for closed-PR records in [`AutoReviseLedger`].
/// Records for still-open PRs are never evicted while open.
const MAX_LEDGER_ENTRIES: usize = 200;
const MAX_HANDLED_BATCHES_PER_PR: usize = 16;

const fn default_auto_revise_on_owner_changes() -> bool {
    true
}

const fn default_max_auto_revisions_per_pr() -> u32 {
    DEFAULT_MAX_AUTO_REVISIONS_PER_PR
}

const fn default_auto_revise_cooldown_secs() -> u64 {
    DEFAULT_AUTO_REVISE_COOLDOWN_SECS
}

/// Per-target open-PR advancement policy in `projects.toml` (`[targets.<id>.pr_advance]`).
///
/// `auto_revise_on_owner_changes` defaults to `true`: when `watch_open_prs` observes a
/// `CHANGES_REQUESTED` review from the configured owner on an open controller-owned
/// (`order-up/*`) PR, the controller queues a bounded `pr-revise` run up to
/// `max_auto_revisions_per_pr` times per PR with `auto_revise_cooldown_secs` spacing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetPrAdvanceConfig {
    #[serde(default = "default_auto_revise_on_owner_changes")]
    pub auto_revise_on_owner_changes: bool,
    #[serde(default = "default_max_auto_revisions_per_pr")]
    pub max_auto_revisions_per_pr: u32,
    #[serde(default = "default_auto_revise_cooldown_secs")]
    pub auto_revise_cooldown_secs: u64,
}

impl Default for TargetPrAdvanceConfig {
    fn default() -> Self {
        Self {
            auto_revise_on_owner_changes: default_auto_revise_on_owner_changes(),
            max_auto_revisions_per_pr: DEFAULT_MAX_AUTO_REVISIONS_PER_PR,
            auto_revise_cooldown_secs: DEFAULT_AUTO_REVISE_COOLDOWN_SECS,
        }
    }
}

impl TargetPrAdvanceConfig {
    /// Validates the per-PR revision cap and cooldown window.
    pub fn validate(&self) -> crate::Result<()> {
        if !(1..=MAX_AUTO_REVISIONS_PER_PR).contains(&self.max_auto_revisions_per_pr) {
            return Err(crate::OrderUpError::Config(format!(
                "pr_advance.max_auto_revisions_per_pr must be between 1 and {MAX_AUTO_REVISIONS_PER_PR}"
            )));
        }
        if !(MIN_AUTO_REVISE_COOLDOWN_SECS..=MAX_AUTO_REVISE_COOLDOWN_SECS)
            .contains(&self.auto_revise_cooldown_secs)
        {
            return Err(crate::OrderUpError::Config(format!(
                "pr_advance.auto_revise_cooldown_secs must be between {MIN_AUTO_REVISE_COOLDOWN_SECS} and {MAX_AUTO_REVISE_COOLDOWN_SECS}"
            )));
        }
        Ok(())
    }
}

/// Durable per-PR auto-revise history for one normalized PR URL.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrAutoReviseRecord {
    pub revisions_queued: u32,
    pub last_queued_at: i64,
    pub last_touched_at: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handled_batches: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cap_notified_batches: Vec<String>,
}

/// Bounded persistent ledger stored in `settings["pr_auto_revise_state"]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoReviseLedger {
    pub entries: BTreeMap<String, PrAutoReviseRecord>,
}

impl AutoReviseLedger {
    /// Strictly parse `settings["pr_auto_revise_state"]` from raw SQLite JSON
    /// text, rejecting duplicate JSON object keys recursively before validating
    /// schema fields (fail-closed on any corrupt or shadowed budget entry).
    pub fn try_parse_str(raw_text: Option<&str>) -> crate::Result<Self> {
        let Some(text) = raw_text else {
            return Ok(Self::default());
        };
        let value = crate::expediter::parse_json_no_duplicate_keys(text).map_err(|_| {
            crate::OrderUpError::InvalidData(format!(
                "settings[{PR_AUTO_REVISE_SETTING_KEY}] decode: duplicate or malformed JSON"
            ))
        })?;
        Self::try_parse(Some(&value))
    }

    /// Strictly parse a stored settings JSON value.
    ///
    /// An absent setting (`None`) returns an empty ledger; a present but malformed
    /// payload returns an error so admission fails closed instead of resetting caps.
    pub fn try_parse(value: Option<&Value>) -> crate::Result<Self> {
        let Some(raw) = value else {
            return Ok(Self::default());
        };
        let Some(root) = raw.as_object() else {
            return Err(crate::OrderUpError::InvalidData(format!(
                "settings[{PR_AUTO_REVISE_SETTING_KEY}] decode: expected JSON object"
            )));
        };
        let Some(entries) = root.get("entries").and_then(Value::as_object) else {
            return Err(crate::OrderUpError::InvalidData(format!(
                "settings[{PR_AUTO_REVISE_SETTING_KEY}] decode: expected object `entries`"
            )));
        };
        for (pr_url, rec) in entries {
            if !rec.is_object() {
                return Err(crate::OrderUpError::InvalidData(format!(
                    "settings[{PR_AUTO_REVISE_SETTING_KEY}] decode: entry `{pr_url}` must be a JSON object"
                )));
            }
        }
        serde_json::from_value::<Self>(raw.clone()).map_err(|e| {
            crate::OrderUpError::InvalidData(format!(
                "settings[{PR_AUTO_REVISE_SETTING_KEY}] decode: {e}"
            ))
        })
    }

    pub fn get(&self, normalized_pr_url: &str) -> Option<&PrAutoReviseRecord> {
        self.entries.get(normalized_pr_url)
    }

    /// Record a newly queued auto-revise batch for `normalized_pr_url` and prune only
    /// closed PR entries when exceeding retention bounds.
    pub fn record_queued(
        &mut self,
        normalized_pr_url: String,
        batch_key: String,
        run_id: String,
        now_unix: i64,
        open_pr_urls: &BTreeSet<String>,
    ) {
        let entry = self.entries.entry(normalized_pr_url).or_default();
        if !entry.handled_batches.iter().any(|k| k == &batch_key) {
            entry.handled_batches.push(batch_key);
            if entry.handled_batches.len() > MAX_HANDLED_BATCHES_PER_PR {
                let overflow = entry.handled_batches.len() - MAX_HANDLED_BATCHES_PER_PR;
                entry.handled_batches.drain(0..overflow);
            }
            entry.revisions_queued = entry.revisions_queued.saturating_add(1);
        }
        entry.last_queued_at = now_unix;
        entry.last_touched_at = now_unix;
        entry.last_run_id = Some(run_id);
        self.prune_preserving(open_pr_urls);
    }

    /// Record that the owner was notified of `CapReached` for `batch_key`.
    /// Returns `true` if this is the first notification for this exact batch.
    pub fn record_cap_notified(
        &mut self,
        normalized_pr_url: String,
        batch_key: String,
        now_unix: i64,
        open_pr_urls: &BTreeSet<String>,
    ) -> bool {
        let entry = self.entries.entry(normalized_pr_url).or_default();
        if entry.cap_notified_batches.iter().any(|k| k == &batch_key) {
            return false;
        }
        entry.cap_notified_batches.push(batch_key);
        if entry.cap_notified_batches.len() > MAX_HANDLED_BATCHES_PER_PR {
            let overflow = entry.cap_notified_batches.len() - MAX_HANDLED_BATCHES_PER_PR;
            entry.cap_notified_batches.drain(0..overflow);
        }
        entry.last_touched_at = now_unix;
        self.prune_preserving(open_pr_urls);
        true
    }

    fn prune_preserving(&mut self, open_pr_urls: &BTreeSet<String>) {
        if self.entries.len() <= MAX_LEDGER_ENTRIES {
            return;
        }
        let mut evictable: Vec<(i64, String)> = self
            .entries
            .iter()
            .filter(|(k, _)| !open_pr_urls.contains(*k))
            .map(|(k, v)| (v.last_touched_at.max(v.last_queued_at), k.clone()))
            .collect();
        evictable.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let drop_count = self.entries.len().saturating_sub(MAX_LEDGER_ENTRIES);
        for (_, key) in evictable.into_iter().take(drop_count) {
            self.entries.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn target_pr_advance_config_defaults_on_and_validates_bounds() {
        let cfg = TargetPrAdvanceConfig::default();
        assert!(cfg.auto_revise_on_owner_changes);
        assert_eq!(cfg.max_auto_revisions_per_pr, 2);
        assert_eq!(cfg.auto_revise_cooldown_secs, 300);
        assert!(cfg.validate().is_ok());

        for bad in [
            TargetPrAdvanceConfig {
                max_auto_revisions_per_pr: 0,
                ..TargetPrAdvanceConfig::default()
            },
            TargetPrAdvanceConfig {
                max_auto_revisions_per_pr: MAX_AUTO_REVISIONS_PER_PR + 1,
                ..TargetPrAdvanceConfig::default()
            },
            TargetPrAdvanceConfig {
                auto_revise_cooldown_secs: MIN_AUTO_REVISE_COOLDOWN_SECS - 1,
                ..TargetPrAdvanceConfig::default()
            },
            TargetPrAdvanceConfig {
                auto_revise_cooldown_secs: MAX_AUTO_REVISE_COOLDOWN_SECS + 1,
                ..TargetPrAdvanceConfig::default()
            },
        ] {
            assert!(bad.validate().is_err());
        }
    }

    #[test]
    fn try_parse_distinguishes_absent_from_malformed_ledger() {
        assert_eq!(
            AutoReviseLedger::try_parse(None).unwrap(),
            AutoReviseLedger::default()
        );
        assert!(AutoReviseLedger::try_parse(Some(&json!({}))).is_err());
        assert!(AutoReviseLedger::try_parse(Some(&json!({"entries": "corrupt"}))).is_err());
        assert!(AutoReviseLedger::try_parse(Some(&json!({"unknown_field": 1}))).is_err());
        assert!(AutoReviseLedger::try_parse(Some(&json!({
            "entries": {
                "https://github.com/acme/demo/pull/1": { "revisions_queue": 2 }
            }
        })))
        .is_err());
        assert!(AutoReviseLedger::try_parse(Some(&json!({
            "entries": {
                "https://github.com/acme/demo/pull/1": { "revisions_queued": 2 }
            }
        })))
        .is_err());
        assert!(AutoReviseLedger::try_parse(Some(&json!(42))).is_err());
        // Reject positional JSON arrays that derived Serde struct deserializers accept.
        assert!(AutoReviseLedger::try_parse(Some(&json!([{}]))).is_err());
        assert!(AutoReviseLedger::try_parse(Some(&json!({"entries": []}))).is_err());
        assert!(AutoReviseLedger::try_parse(Some(&json!({
            "entries": {
                "https://github.com/acme/demo/pull/1": [0, 0, 0]
            }
        })))
        .is_err());
    }

    #[test]
    fn auto_revise_ledger_is_idempotent_and_never_evicts_open_prs() {
        let mut ledger = AutoReviseLedger::default();
        let open_pr = "https://github.com/acme/demo/pull/1".to_owned();
        let closed_pr = "https://github.com/acme/demo/pull/2".to_owned();
        let open_set = BTreeSet::from([open_pr.clone()]);

        ledger.record_queued(
            open_pr.clone(),
            "batch-1".into(),
            "run-1".into(),
            1_000,
            &open_set,
        );
        // Repeating the same batch key must not double-count revisions_queued.
        ledger.record_queued(
            open_pr.clone(),
            "batch-1".into(),
            "run-1".into(),
            1_050,
            &open_set,
        );
        ledger.record_queued(
            closed_pr.clone(),
            "batch-c".into(),
            "run-c".into(),
            1_060,
            &open_set,
        );
        let rec = ledger.get(&open_pr).unwrap();
        assert_eq!(rec.revisions_queued, 1);
        assert_eq!(rec.handled_batches, vec!["batch-1"]);

        assert!(ledger.record_cap_notified(open_pr.clone(), "batch-a".into(), 1_100, &open_set));
        assert!(!ledger.record_cap_notified(open_pr.clone(), "batch-a".into(), 1_120, &open_set));
        // A -> B -> A must not re-notify batch A after batch B was notified.
        assert!(ledger.record_cap_notified(open_pr.clone(), "batch-b".into(), 1_140, &open_set));
        assert!(!ledger.record_cap_notified(open_pr.clone(), "batch-a".into(), 1_160, &open_set));
        assert!(!ledger.record_cap_notified(open_pr.clone(), "batch-b".into(), 1_180, &open_set));

        for idx in 0..(MAX_LEDGER_ENTRIES + 5) {
            ledger.record_queued(
                format!("https://github.com/acme/demo/pull/{}", idx + 10),
                format!("b-{idx}"),
                format!("r-{idx}"),
                2_000 + idx as i64,
                &open_set,
            );
        }
        // Closed older PR is evicted, while the still-open PR's cap accounting survives.
        assert!(ledger.get(&closed_pr).is_none());
        assert!(ledger.get(&open_pr).is_some());
        assert_eq!(ledger.get(&open_pr).unwrap().revisions_queued, 1);
    }
}
