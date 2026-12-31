//! Strongly-typed `settings` table keys and JSON value schemas.
//!
//! Preserves exact SQLite JSON wire compatibility for `execution_hold`,
//! `paseo_release`, `provider_cooldown:<provider>`, and `agents`, while
//! tolerating legacy/malformed optional fields and retaining unknown extension
//! fields via `#[serde(flatten)]` for forward compatibility across rolling upgrades.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::marker::PhantomData;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

/// Typed handle to a row in the `settings(key, value)` SQLite table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingKey<T> {
    name: Cow<'static, str>,
    _marker: PhantomData<fn() -> T>,
}

impl<T> SettingKey<T> {
    /// Declares a compile-time constant setting key.
    pub const fn static_key(name: &'static str) -> Self {
        Self {
            name: Cow::Borrowed(name),
            _marker: PhantomData,
        }
    }

    /// Constructs a dynamically-keyed setting handle (e.g. `provider_cooldown:<provider>`).
    pub fn dynamic_key(name: String) -> Self {
        Self {
            name: Cow::Owned(name),
            _marker: PhantomData,
        }
    }

    /// Underlying SQLite `settings.key` string.
    pub fn as_str(&self) -> &str {
        self.name.as_ref()
    }
}

fn deserialize_lossy_opt_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    Ok(val.as_str().map(str::to_owned))
}

fn deserialize_lossy_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    Ok(val.as_str().unwrap_or_default().to_owned())
}

fn deserialize_lossy_bool<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    Ok(val.as_bool().unwrap_or(false))
}

fn deserialize_lossy_vec_value<'de, D>(deserializer: D) -> Result<Vec<Value>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    Ok(match val {
        Value::Array(items) => items,
        _ => Vec::new(),
    })
}

/// Default human-readable hold reason when `execution_hold.enabled == true`
/// without an explicit non-empty `reason`.
pub const DEFAULT_EXECUTION_HOLD_REASON: &str = "The builder is reserved.";

/// Typed payload stored under `settings.key = "execution_hold"`.
///
/// `enabled` is required so corrupt or non-boolean hold rows fail closed on
/// execution admission, while a missing, `null`, or non-string `reason` falls
/// back to [`DEFAULT_EXECUTION_HOLD_REASON`] so an active hold is never dropped
/// from metrics or capacity snapshots.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionHoldSetting {
    pub enabled: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_lossy_opt_string"
    )]
    pub reason: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl ExecutionHoldSetting {
    /// Returns the operator-visible hold reason when the hold is active.
    pub fn active_reason(&self) -> Option<&str> {
        if !self.enabled {
            return None;
        }
        Some(
            self.reason
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_EXECUTION_HOLD_REASON),
        )
    }
}

/// Strict fail-closed classification of `settings["execution_hold"]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionHoldState {
    Clear,
    Active,
    Unreadable,
}

impl ExecutionHoldState {
    /// Returns `true` whenever the hold is active OR unreadable (fail-closed).
    pub const fn is_held(self) -> bool {
        !matches!(self, Self::Clear)
    }
}

/// Strictly decodes raw `settings["execution_hold"]` JSON text, rejecting
/// duplicate object keys recursively (including flattened `extra` fields) and
/// missing/non-boolean `enabled` so active or corrupt holds fail closed across
/// planning, sweep persistence, and admission writers.
pub fn parse_execution_hold_str(raw: Option<&str>) -> ExecutionHoldState {
    let Some(text) = raw else {
        return ExecutionHoldState::Clear;
    };
    let decoded = crate::expediter::parse_json_no_duplicate_keys(text)
        .ok()
        .and_then(|val| serde_json::from_value::<ExecutionHoldSetting>(val).ok());
    match decoded {
        Some(hold) if hold.enabled => ExecutionHoldState::Active,
        Some(_) => ExecutionHoldState::Clear,
        None => ExecutionHoldState::Unreadable,
    }
}

/// Typed payload stored under `settings.key = "paseo_release"`.
///
/// Field-level resilient decoding ensures a `null` or malformed `refused_clients`
/// (or other optional field) never discards valid `running`/`verified` labels.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaseoReleaseSetting {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_lossy_opt_string"
    )]
    pub running: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_lossy_opt_string"
    )]
    pub verified: Option<String>,
    #[serde(default, deserialize_with = "deserialize_lossy_bool")]
    pub verified_match: bool,
    #[serde(default, deserialize_with = "deserialize_lossy_vec_value")]
    pub refused_clients: Vec<Value>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl PaseoReleaseSetting {
    /// The display decoder intentionally tolerates malformed fields. Authorize
    /// writes only from the original, unambiguous persisted record.
    pub fn permits_pr_mutation(raw: Option<&str>) -> bool {
        #[derive(Deserialize)]
        struct Peer {
            running: String,
            verified: String,
            verified_match: bool,
            refused_clients: Vec<Value>,
        }
        let Some(peer) = raw
            .and_then(|text| crate::expediter::parse_json_no_duplicate_keys(text).ok())
            .filter(Value::is_object)
            .and_then(|value| serde_json::from_value::<Peer>(value).ok())
        else {
            return false;
        };
        let known =
            |value: &str| !value.trim().is_empty() && !value.trim().eq_ignore_ascii_case("unknown");
        known(&peer.running)
            && known(&peer.verified)
            && peer.verified_match
            && peer.refused_clients.is_empty()
    }

    /// Running Paseo release label, defaulting to `"unknown"`.
    pub fn running_or_unknown(&self) -> &str {
        self.running.as_deref().unwrap_or("unknown")
    }

    /// Verified Paseo release label, defaulting to `"0.17.4"`.
    pub fn verified_or_default(&self) -> &str {
        self.verified.as_deref().unwrap_or("0.17.4")
    }
}

/// Typed payload stored under `settings.key = "provider_cooldown:<provider>"`.
///
/// Cooldown scheduling depends only on a valid future `until` timestamp: a
/// missing or `null` `reason` decodes as empty string instead of discarding the
/// cooldown deadline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderCooldownSetting {
    #[serde(default, deserialize_with = "deserialize_lossy_string")]
    pub reason: String,
    pub until: f64,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl ProviderCooldownSetting {
    /// Creates a provider cooldown setting active until `until_unix`.
    pub fn new(reason: impl Into<String>, until_unix: f64) -> Self {
        Self {
            reason: reason.into(),
            until: until_unix,
            extra: BTreeMap::new(),
        }
    }

    /// Returns true when the cooldown is still in effect at `now_unix`.
    pub fn is_active_at(&self, now_unix: f64) -> bool {
        self.until.is_finite() && self.until > now_unix
    }
}

/// Typed payload stored under `settings.key = "agents"`.
///
/// Resilient per-field decoding tolerates legacy or partially malformed rows
/// (e.g. `{"order": null}`) by falling back to each field's default while
/// preserving unknown extension keys in `extra`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct StoredAgentPreferences {
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub coder: Option<String>,
    #[serde(default)]
    pub reviewer: Option<String>,
    #[serde(default)]
    pub advisor: Option<String>,
    #[serde(default)]
    pub recon: Option<String>,
    #[serde(default)]
    pub order: Vec<String>,
    #[serde(default)]
    pub disabled: Vec<String>,
    #[serde(default)]
    pub models: BTreeMap<String, String>,
    #[serde(default)]
    pub review_models: BTreeMap<String, String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl<'de> Deserialize<'de> for StoredAgentPreferences {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let Value::Object(map) = Value::deserialize(deserializer)? else {
            return Ok(Self::default());
        };
        let mut out = Self::default();
        for (k, v) in map {
            match k.as_str() {
                "revision" => {
                    out.revision = v.as_u64().unwrap_or(0);
                }
                "coder" => {
                    out.coder = v.as_str().map(str::to_owned);
                }
                "reviewer" => {
                    out.reviewer = v.as_str().map(str::to_owned);
                }
                "advisor" => {
                    out.advisor = v.as_str().map(str::to_owned);
                }
                "recon" => {
                    out.recon = v.as_str().map(str::to_owned);
                }
                "order" => {
                    if let Value::Array(items) = v {
                        out.order = items
                            .into_iter()
                            .filter_map(|item| item.as_str().map(str::to_owned))
                            .collect();
                    }
                }
                "disabled" => {
                    if let Value::Array(items) = v {
                        out.disabled = items
                            .into_iter()
                            .filter_map(|item| item.as_str().map(str::to_owned))
                            .collect();
                    }
                }
                "models" => {
                    if let Value::Object(entries) = v {
                        out.models = entries
                            .into_iter()
                            .filter_map(|(mk, mv)| mv.as_str().map(|s| (mk, s.to_owned())))
                            .collect();
                    }
                }
                "review_models" => {
                    if let Value::Object(entries) = v {
                        out.review_models = entries
                            .into_iter()
                            .filter_map(|(mk, mv)| mv.as_str().map(|s| (mk, s.to_owned())))
                            .collect();
                    }
                }
                _ => {
                    out.extra.insert(k, v);
                }
            }
        }
        Ok(out)
    }
}

/// Typed key for `"execution_hold"`.
pub const EXECUTION_HOLD: SettingKey<ExecutionHoldSetting> =
    SettingKey::static_key("execution_hold");

/// Typed key for `"paseo_release"`.
pub const PASEO_RELEASE: SettingKey<PaseoReleaseSetting> = SettingKey::static_key("paseo_release");

/// Typed key for `"agents"`.
pub const AGENTS: SettingKey<StoredAgentPreferences> = SettingKey::static_key("agents");

/// Typed key for `"provider_cooldown:<provider>"`.
pub fn provider_cooldown_key(provider: &str) -> SettingKey<ProviderCooldownSetting> {
    SettingKey::dynamic_key(format!("provider_cooldown:{provider}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn execution_hold_round_trips_defaults_malformed_reason_and_rejects_missing_enabled() {
        let legacy: ExecutionHoldSetting =
            serde_json::from_value(json!({"enabled": true, "updated_by": "ops"})).unwrap();
        assert!(legacy.enabled);
        assert_eq!(legacy.active_reason(), Some(DEFAULT_EXECUTION_HOLD_REASON));
        assert_eq!(legacy.extra.get("updated_by"), Some(&json!("ops")));

        // Malformed / non-string reason still keeps active hold with default reason.
        for bad_reason in [json!(null), json!(42), json!(["oops"]), json!({"a": 1})] {
            let hold: ExecutionHoldSetting =
                serde_json::from_value(json!({"enabled": true, "reason": bad_reason})).unwrap();
            assert!(hold.enabled);
            assert_eq!(hold.active_reason(), Some(DEFAULT_EXECUTION_HOLD_REASON));
        }

        let custom: ExecutionHoldSetting =
            serde_json::from_value(json!({"enabled": true, "reason": "maintenance"})).unwrap();
        assert_eq!(custom.active_reason(), Some("maintenance"));

        let off: ExecutionHoldSetting = serde_json::from_value(json!({"enabled": false})).unwrap();
        assert_eq!(off.active_reason(), None);

        // Missing or non-boolean `enabled` fails closed.
        assert!(serde_json::from_value::<ExecutionHoldSetting>(json!({})).is_err());
        assert!(serde_json::from_value::<ExecutionHoldSetting>(json!({"enabled": "yes"})).is_err());
        assert_eq!(EXECUTION_HOLD.as_str(), "execution_hold");
    }

    #[test]
    fn parse_execution_hold_str_rejects_duplicate_keys_and_malformed_rows_fail_closed() {
        assert_eq!(parse_execution_hold_str(None), ExecutionHoldState::Clear);
        assert!(!parse_execution_hold_str(None).is_held());
        assert_eq!(
            parse_execution_hold_str(Some(r#"{"enabled":false}"#)),
            ExecutionHoldState::Clear
        );
        assert_eq!(
            parse_execution_hold_str(Some(r#"{"enabled":true,"reason":"ops"}"#)),
            ExecutionHoldState::Active
        );
        assert!(parse_execution_hold_str(Some(r#"{"enabled":true}"#)).is_held());

        for bad in [
            "",
            "{not json",
            "null",
            "[]",
            r#"{}"#,
            r#"{"enabled":"false"}"#,
            r#"{"enabled":true,"enabled":false}"#,
            r#"{"enabled":false,"extra":{"a":1,"a":2}}"#,
        ] {
            let state = parse_execution_hold_str(Some(bad));
            assert_eq!(
                state,
                ExecutionHoldState::Unreadable,
                "expected Unreadable for {bad:?}"
            );
            assert!(state.is_held());
        }
    }

    #[test]
    fn paseo_release_tolerates_null_or_malformed_refused_clients_without_dropping_labels() {
        let empty: PaseoReleaseSetting = serde_json::from_value(json!({})).unwrap();
        assert_eq!(empty.running_or_unknown(), "unknown");
        assert_eq!(empty.verified_or_default(), "0.17.4");
        assert!(!empty.verified_match);
        assert!(empty.refused_clients.is_empty());

        for bad_clients in [json!(null), json!("bad"), json!(123), json!({"k": "v"})] {
            let decoded: PaseoReleaseSetting = serde_json::from_value(json!({
                "running": "0.21.1",
                "verified": "0.21.0",
                "verified_match": true,
                "refused_clients": bad_clients
            }))
            .unwrap();
            assert_eq!(decoded.running_or_unknown(), "0.21.1");
            assert_eq!(decoded.verified_or_default(), "0.21.0");
            assert!(decoded.verified_match);
            assert!(decoded.refused_clients.is_empty());
        }
        assert_eq!(PASEO_RELEASE.as_str(), "paseo_release");
    }

    #[test]
    fn provider_cooldown_enforces_future_until_even_when_reason_is_missing_or_null() {
        let key = provider_cooldown_key("kitchen-codex");
        assert_eq!(key.as_str(), "provider_cooldown:kitchen-codex");
        let cd = ProviderCooldownSetting::new("quota", 2000.5);
        let serialized = serde_json::to_value(&cd).unwrap();
        assert_eq!(serialized, json!({"reason": "quota", "until": 2000.5}));
        let decoded: ProviderCooldownSetting = serde_json::from_value(serialized).unwrap();
        assert!(decoded.is_active_at(2000.0));
        assert!(!decoded.is_active_at(2000.5));

        let missing_reason: ProviderCooldownSetting =
            serde_json::from_value(json!({"until": 9999.0})).unwrap();
        assert!(missing_reason.is_active_at(1000.0));
        assert!(missing_reason.reason.is_empty());

        let null_reason: ProviderCooldownSetting =
            serde_json::from_value(json!({"reason": null, "until": 9999.0})).unwrap();
        assert!(null_reason.is_active_at(1000.0));
        assert!(null_reason.reason.is_empty());
    }

    #[test]
    fn stored_agent_preferences_tolerates_legacy_null_fields_and_preserves_extra() {
        let legacy: StoredAgentPreferences = serde_json::from_value(json!({
            "revision": 3,
            "coder": "kitchen-codex",
            "order": null,
            "disabled": null,
            "models": null,
            "review_models": "bad",
            "extra_future_field": {"nested": true}
        }))
        .unwrap();
        assert_eq!(legacy.revision, 3);
        assert_eq!(legacy.coder.as_deref(), Some("kitchen-codex"));
        assert!(legacy.order.is_empty());
        assert!(legacy.disabled.is_empty());
        assert!(legacy.models.is_empty());
        assert!(legacy.review_models.is_empty());
        assert_eq!(
            legacy.extra.get("extra_future_field"),
            Some(&json!({"nested": true}))
        );

        let non_object: StoredAgentPreferences = serde_json::from_value(json!(null)).unwrap();
        assert_eq!(non_object, StoredAgentPreferences::default());
        assert_eq!(AGENTS.as_str(), "agents");
    }
}
