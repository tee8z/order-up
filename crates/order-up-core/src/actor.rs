//! Actor identities and station-decider authorization matching `factory/stations.py`
//! and `factory/kinds.py`.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{OrderUpError, Result};

/// Reserved actor name written only by the controller's background station tick.
pub const CONTROLLER_ACTOR: &str = "controller";

/// A caller identity that can record station evidence or amend a work order route.
///
/// Mirrors `stations.py`: `owner`, `agent`, `agent:<name>`, or `person:<name>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum Actor {
    Owner,
    Agent(Option<String>),
    Person(String),
}

impl Actor {
    pub fn parse(raw: &str) -> Result<Self> {
        if raw == "owner" {
            return Ok(Self::Owner);
        }
        if raw == "agent" {
            return Ok(Self::Agent(None));
        }
        if let Some(name) = raw.strip_prefix("agent:") {
            if is_valid_actor_name(name) {
                return Ok(Self::Agent(Some(name.to_owned())));
            }
        }
        if let Some(name) = raw.strip_prefix("person:") {
            if is_valid_actor_name(name) {
                return Ok(Self::Person(name.to_owned()));
            }
        }
        Err(OrderUpError::InvalidInput(
            "Say who acts: owner, agent, agent:<name> or person:<name>".to_owned(),
        ))
    }

    pub fn as_str(&self) -> String {
        self.to_string()
    }

    /// Whether this actor may mark a station with `decider` as finished.
    pub fn permits(&self, decider: &str) -> bool {
        permits(decider, &self.to_string())
    }
}

impl fmt::Display for Actor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Owner => f.write_str("owner"),
            Self::Agent(None) => f.write_str("agent"),
            Self::Agent(Some(name)) => write!(f, "agent:{name}"),
            Self::Person(name) => write!(f, "person:{name}"),
        }
    }
}

impl From<Actor> for String {
    fn from(actor: Actor) -> Self {
        actor.to_string()
    }
}

impl TryFrom<String> for Actor {
    type Error = OrderUpError;

    fn try_from(value: String) -> Result<Self> {
        Self::parse(&value)
    }
}

/// Who decides a station is finished (`kinds.py::_decider`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum Decider {
    Controller,
    Agent,
    Owner,
    Person(String),
}

impl Decider {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw {
            "controller" => Ok(Self::Controller),
            "agent" => Ok(Self::Agent),
            "owner" => Ok(Self::Owner),
            _ => {
                if let Some(name) = raw.strip_prefix("person:") {
                    if is_valid_actor_name(name) {
                        return Ok(Self::Person(name.to_owned()));
                    }
                }
                Err(OrderUpError::InvalidInput(
                    "decider must be controller, agent, owner or person:<name>".to_owned(),
                ))
            }
        }
    }
}

impl fmt::Display for Decider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Controller => f.write_str("controller"),
            Self::Agent => f.write_str("agent"),
            Self::Owner => f.write_str("owner"),
            Self::Person(name) => write!(f, "person:{name}"),
        }
    }
}

impl From<Decider> for String {
    fn from(decider: Decider) -> Self {
        decider.to_string()
    }
}

impl TryFrom<String> for Decider {
    type Error = OrderUpError;

    fn try_from(value: String) -> Result<Self> {
        Self::parse(&value)
    }
}

/// Exact port of `stations.py::permits(decider, actor)`:
/// The owner may always decide; otherwise the actor must match `decider`, or be
/// `agent:<name>` when `decider == "agent"`.
pub fn permits(decider: &str, actor: &str) -> bool {
    if actor == "owner" || actor == decider {
        return true;
    }
    decider == "agent" && actor.starts_with("agent:")
}

/// Matches `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`.
pub fn is_valid_actor_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    if !bytes[0].is_ascii_alphanumeric() {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn actor_parsing_matches_python_regex() {
        assert_eq!(Actor::parse("owner").unwrap(), Actor::Owner);
        assert_eq!(Actor::parse("agent").unwrap(), Actor::Agent(None));
        assert_eq!(
            Actor::parse("agent:claude-1.0_a").unwrap(),
            Actor::Agent(Some("claude-1.0_a".to_owned()))
        );
        assert_eq!(
            Actor::parse("person:alice").unwrap(),
            Actor::Person("alice".to_owned())
        );

        for invalid in [
            "",
            "controller",
            "agent:",
            "agent:-bad",
            "person:",
            "person:.bad",
            "person:with space",
            "unknown",
        ] {
            assert!(Actor::parse(invalid).is_err(), "accepted {invalid:?}");
        }
    }

    #[test]
    fn permits_matches_stations_py() {
        assert!(permits("controller", "owner"));
        assert!(permits("agent", "owner"));
        assert!(permits("person:bob", "owner"));
        assert!(permits("agent", "agent"));
        assert!(permits("agent", "agent:claude"));
        assert!(!permits("owner", "agent:claude"));
        assert!(!permits("person:bob", "person:alice"));
        assert!(permits("person:bob", "person:bob"));
    }

    #[test]
    fn actor_methods_conversions_and_name_length_boundaries() {
        let owner = Actor::Owner;
        let agent = Actor::Agent(Some("claude".to_owned()));
        let bob = Actor::Person("bob".to_owned());

        assert_eq!(owner.as_str(), "owner");
        assert_eq!(agent.as_str(), "agent:claude");
        assert_eq!(String::from(owner.clone()), "owner");
        assert_eq!(String::from(bob.clone()), "person:bob");
        assert_eq!(
            String::from(Decider::Person("alice".to_owned())),
            "person:alice"
        );
        assert_eq!(String::from(Decider::Controller), "controller");

        assert!(owner.permits("person:bob"));
        assert!(agent.permits("agent"));
        assert!(!agent.permits("owner"));
        assert!(bob.permits("person:bob"));
        assert!(!bob.permits("person:alice"));

        // Exact 64-byte actor name boundary (<= 64 valid, 65 and >65 rejected).
        assert!(is_valid_actor_name(&"a".repeat(64)));
        assert!(!is_valid_actor_name(&"a".repeat(65)));
        assert!(!is_valid_actor_name(&"a".repeat(80)));
    }
}
