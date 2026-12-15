//! Deployment-owned Git landing policy and durable branch queue state.
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{OrderUpError, Result};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MergeMode {
    #[default]
    Manual,
    Review,
    Approval,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LandStrategy {
    #[default]
    Forge,
    FastForward,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MergePolicy {
    pub mode: MergeMode,
    pub land: LandStrategy,
    pub worker: Option<std::path::PathBuf>,
    pub approvers: Vec<String>,
    pub remote: Option<String>,
    pub max_rebuilds: u32,
}

impl Default for MergePolicy {
    fn default() -> Self {
        Self {
            mode: MergeMode::Manual,
            land: LandStrategy::Forge,
            worker: None,
            approvers: Vec::new(),
            remote: None,
            max_rebuilds: 3,
        }
    }
}

impl MergePolicy {
    /// Normalize the deployment's flat target fields for both registry readers.
    pub fn take_from_target(target: &mut toml::Table) -> Result<Self> {
        let mut settings = toml::Table::new();
        for key in ["land", "approvers", "remote", "max_rebuilds", "worker"] {
            if let Some(value) = target.remove(key) {
                settings.insert(key.into(), value);
            }
        }
        if let Some(mode) = target.remove("merge") {
            settings.insert("mode".into(), mode);
        }
        let policy: Self = toml::Value::Table(settings)
            .try_into()
            .map_err(|e| OrderUpError::Config(format!("Invalid landing policy: {e}")))?;
        policy.validate()?;
        Ok(policy)
    }

    pub fn validate(&self) -> Result<()> {
        if self.land == LandStrategy::Forge && (self.remote.is_some() || self.worker.is_some()) {
            return Err(OrderUpError::Config(
                "remote and worker require fast-forward landing".into(),
            ));
        }
        if self.worker.as_ref().is_some_and(|path| !path.is_absolute()) {
            return Err(OrderUpError::Config(
                "The worker executable must be an absolute path".into(),
            ));
        }
        if (self.mode == MergeMode::Approval) == self.approvers.is_empty()
            || self.approvers.iter().any(|p| !matches!(p.split_once(':'), Some(("person" | "agent", name)) if crate::actor::is_valid_actor_name(name))) {
            return Err(OrderUpError::Config("Only approval mode requires a nonempty list of person:name or agent:name approvers".into()));
        }
        if let Some(url) = &self.remote {
            let valid = url.starts_with('/')
                || url.starts_with("file:///")
                || url.starts_with("git@") && url.contains(':')
                || url.strip_prefix("ssh://").is_some_and(|s| {
                    !s.split('@')
                        .next()
                        .is_some_and(|u| s.contains('@') && u.contains(':'))
                })
                || url
                    .strip_prefix("https://")
                    .is_some_and(|s| !s.contains('@'));
            if !valid || url.contains(['?', '#']) || url.contains(char::is_control) {
                return Err(OrderUpError::Config(
                    "Use a credential-free Git remote (absolute path, file, SSH or HTTPS)".into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GitEnqueue {
    pub target: String,
    pub target_ref: String,
    pub source_ref: String,
    pub source_head: String,
    pub enqueued_by: String,
    pub review_receipt: String,
    pub approval: Option<String>,
}

impl GitEnqueue {
    /// Recheck trusted enrollment and recorded proof immediately before each effect.
    /// RPC callers supply neither the proof nor the principal.
    pub fn permits(&self, profile: &crate::config::TargetProfile) -> bool {
        let Ok(review) = serde_json::from_str::<Value>(&self.review_receipt) else {
            return false;
        };
        if self.target_ref != profile.branch
            || self.source_ref == self.target_ref
            || review["head"] != self.source_head
            || review["profile_hash"] != profile.digest()
            || review["run_id"].as_str().is_none_or(str::is_empty)
            || review["attempt"].as_u64().is_none_or(|n| n == 0)
        {
            return false;
        }
        match profile.merge.mode {
            MergeMode::Manual => self.enqueued_by.starts_with("person:"),
            MergeMode::Review => true,
            MergeMode::Approval => {
                profile.merge.approvers.contains(&self.enqueued_by)
                    && self
                        .approval
                        .as_deref()
                        .and_then(|text| serde_json::from_str::<Value>(text).ok())
                        .is_some_and(|proof| {
                            proof["head"] == self.source_head
                                && proof["approver"] == self.enqueued_by
                                && proof["decision"] == "approve"
                        })
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitQueueState {
    Queued,
    Building,
    Verifying,
    Landing,
    Merged,
    Stale,
    NeedsYou,
    Failed,
    Cancelled,
}

impl GitQueueState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Building => "building",
            Self::Verifying => "verifying",
            Self::Landing => "landing",
            Self::Merged => "merged",
            Self::Stale => "stale",
            Self::NeedsYou => "needs_you",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
    pub fn is_active(self) -> bool {
        matches!(
            self,
            Self::Queued | Self::Building | Self::Verifying | Self::Landing
        )
    }
    pub fn allows(self, next: Self) -> bool {
        use GitQueueState::*;
        match next {
            NeedsYou | Stale => self.is_active(),
            Cancelled => matches!(self, Queued | Building | Verifying),
            Building => matches!(self, Queued | Landing | Verifying),
            Verifying => self == Building,
            Landing | Failed => self == Verifying,
            Merged => self == Landing,
            Queued => false,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GitQueueEntry {
    pub id: i64,
    #[serde(flatten)]
    pub request: GitEnqueue,
    pub state: GitQueueState,
    pub candidate: Option<String>,
    pub base: Option<String>,
    pub message: Option<String>,
    pub receipt: Option<String>,
    pub rebuilds: u32,
    pub enqueued_at: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn landing_requires_verification_and_terminal_states_never_reopen(steps in prop::collection::vec(0usize..9, 1..100)) {
            use GitQueueState::*;
            let mut state = Queued;
            for step in steps {
                let next = [Queued, Building, Verifying, Landing, Merged, Stale, NeedsYou, Failed, Cancelled][step];
                if state.allows(next) {
                    prop_assert!(state.is_active());
                    if next == Merged { prop_assert_eq!(state, Landing); }
                    if next == Landing { prop_assert_eq!(state, Verifying); }
                    state = next;
                }
            }
        }
    }
}
