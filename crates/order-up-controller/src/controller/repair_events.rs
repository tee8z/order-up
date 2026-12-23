//! Only trusted local configuration can select the target and exact test.
//! Event text never becomes instructions. Serialize against nightly auto-repair.
use super::Controller;
use anyhow::{ensure, Result};
use order_up_core::{config::TargetProfile, repair_events::FailedCheck};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetRules {
    pub repository: String,
    pub github_app_id: Option<u64>,
    #[serde(default)]
    pub checks: BTreeMap<String, String>,
    #[serde(default)]
    pub alerts: BTreeMap<String, String>,
    pub max_per_hour: u8,
}

pub type Rules = BTreeMap<String, TargetRules>;

pub fn validate(rules: &Rules) -> Result<()> {
    let mut repos = std::collections::BTreeSet::new();
    for rule in rules.values() {
        ensure!(
            !rule.repository.is_empty() && repos.insert(&rule.repository),
            "missing or duplicate repair repository"
        );
        ensure!(
            (1..=20).contains(&rule.max_per_hour),
            "max_per_hour must be 1..20"
        );
        ensure!(
            rule.checks.is_empty() || rule.github_app_id.is_some_and(|id| id > 0),
            "checks require github_app_id"
        );
        for (name, test) in rule.checks.iter().chain(&rule.alerts) {
            ensure!(
                !name.trim().is_empty()
                    && crate::nightly::exact_test_name(test) == Some(test.as_str()),
                "expected a source name and exact Rust test"
            );
        }
    }
    Ok(())
}

pub enum Event {
    Github(FailedCheck),
    Firing {
        target: String,
        name: String,
        fingerprint: String,
        started: i64,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Queued,
    Ignored,
    Unmapped,
    Stale,
    Duplicate,
    Limited,
    Skipped,
}

pub(super) enum Origin<'a> {
    Nightly(&'a str),
    Github,
    Alertmanager,
}

impl Origin<'_> {
    pub(super) fn label(&self) -> &'static str {
        match self {
            Self::Nightly(_) => "nightly",
            Self::Github => "GitHub check",
            Self::Alertmanager => "Alertmanager",
        }
    }
    pub(super) fn cap(&self, profile: &TargetProfile) -> u32 {
        match self {
            Self::Nightly(_) => profile.nightly.auto_regression_fix_max_per_sweep,
            _ => 1,
        }
    }
    pub(super) fn report(&self, branch: &str, sha: &str) -> String {
        match self {
            Self::Nightly(stage) => {
                format!("Nightly sweep stage `{stage}` failed on `{branch}` at {sha}.")
            }
            Self::Github => format!("A mapped GitHub check failed on `{branch}` at {sha}."),
            Self::Alertmanager => {
                format!("A mapped alert is firing. Verify the mapped test on `{branch}` at {sha}.")
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    key: String,
    delivery: Option<String>,
    at: i64,
    head: String,
    complete: bool,
}

impl Controller {
    pub async fn accept_repair_event(&self, rules: &Rules, event: Event) -> Result<Outcome> {
        let now = self.deps.db.now().unix_timestamp();
        let (target, rule, test, origin, key, delivery) = match &event {
            Event::Github(check) => {
                let Some((target, rule)) =
                    rules.iter().find(|(_, r)| r.repository == check.repository)
                else {
                    return Ok(Outcome::Ignored);
                };
                if rule.github_app_id != Some(check.app_id) {
                    return Ok(Outcome::Ignored);
                }
                if !check.valid(now) {
                    return Ok(Outcome::Stale);
                }
                (
                    target,
                    rule,
                    rule.checks.get(&check.check),
                    Origin::Github,
                    format!("github:{}", check.run_id),
                    Some(check.delivery.clone()),
                )
            }
            Event::Firing {
                target,
                name,
                fingerprint,
                started,
            } => {
                let Some(rule) = rules.get(target) else {
                    return Ok(Outcome::Ignored);
                };
                if fingerprint.len() != 16
                    || !fingerprint.bytes().all(|b| b.is_ascii_hexdigit())
                    || !(now - 3600..=now + 60).contains(started)
                {
                    return Ok(Outcome::Stale);
                }
                (
                    target,
                    rule,
                    rule.alerts.get(name),
                    Origin::Alertmanager,
                    format!("alert:{fingerprint}:{started}"),
                    None,
                )
            }
        };
        let Some(test) = test else {
            return Ok(Outcome::Unmapped);
        };
        let _guard = self.regression_locks.lock(target.clone()).await;
        let registry = self.deps.config.try_load_registry()?;
        let Some(profile) = registry.targets.get(target) else {
            return Ok(Outcome::Ignored);
        };
        if rule.repository != profile.repository
            || matches!(&event, Event::Github(c) if profile.branch != c.branch || profile.trusted_forge_authority().as_deref()!=Some("github.com"))
        {
            return Ok(Outcome::Ignored);
        }
        // Bound the replay journal by the admission cap and retain it past the
        // maximum event age (including allowed clock skew).
        let setting = format!("repair_event_receipts:{target}");
        let mut receipts: Vec<Receipt> = self
            .deps
            .db
            .setting_value(&setting)
            .await?
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        receipts.retain(|r| r.at >= now - 3660);
        let pending = receipts.iter().position(|r| r.key == key);
        if pending.is_some_and(|index| receipts[index].complete)
            || receipts
                .iter()
                .any(|r| delivery.is_some() && r.delivery == delivery && r.key != key)
        {
            return Ok(Outcome::Duplicate);
        }
        if pending.is_none()
            && receipts.iter().filter(|r| r.at > now - 3600).count()
                >= usize::from(rule.max_per_hour)
        {
            return Ok(Outcome::Limited);
        }
        let remote = self.deps.config.source_remote(target, profile);
        let Some(head) = self
            .deps
            .git
            .for_target(profile)
            .default_revision(&self.deps.config.state, &remote, &profile.branch)
            .await?
        else {
            return Ok(Outcome::Stale);
        };
        if matches!(&event,Event::Github(c) if c.sha!=head) {
            return Ok(Outcome::Stale);
        }
        // Reserve capacity before enqueue. On an interrupted write a retry can
        // finish the same admission, but never apply it to a newer revision.
        let index = if let Some(index) = pending {
            if receipts[index].head != head {
                return Ok(Outcome::Stale);
            }
            index
        } else {
            receipts.push(Receipt {
                key,
                delivery,
                at: now,
                head: head.clone(),
                complete: false,
            });
            self.deps
                .db
                .set_setting(setting.clone(), serde_json::to_value(&receipts)?)
                .await?;
            receipts.len() - 1
        };
        let queued = self
            .queue_target_regression_fixes(
                target,
                profile,
                &head,
                origin,
                std::slice::from_ref(test),
            )
            .await?;
        // Even if a process stops before journaling, the shared deterministic
        // run ID makes retrying the same test and revision idempotent.
        receipts[index].complete = true;
        self.deps
            .db
            .set_setting(setting, serde_json::to_value(receipts)?)
            .await?;
        Ok(if queued > 0 {
            Outcome::Queued
        } else {
            Outcome::Skipped
        })
    }
}
