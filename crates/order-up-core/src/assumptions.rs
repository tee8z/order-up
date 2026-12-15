//! Advisory evidence about choices left open by a task. These records never grant
//! authority, satisfy an owner decision, or become instructions for another run.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::land_queue::scrub_secrets;

pub const MAX_ASSUMPTIONS: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Confidence {
    Low,
    Medium,
    High,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Reversibility {
    Easy,
    Costly,
    Irreversible,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assumption {
    pub file: String,
    pub line: u32,
    pub decision: String,
    pub basis: String,
    pub impact: String,
    pub confidence: Confidence,
    pub reversibility: Reversibility,
}

/// Only independent observations are eligible for discovery. The outcome
/// describes the whole review, not approval of any individual assumption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewedAssumptions {
    pub attempt: i64,
    pub head: String,
    pub reviewed_head: String,
    pub outcome: String,
    pub stage: String,
    pub pr_url: Option<String>,
    pub assumptions: Vec<Assumption>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunAssumptions {
    pub review: ReviewedAssumptions,
    pub coder_disclosures: Vec<Assumption>,
}

/// Discard malformed or sensitive advisory items independently. Limit the
/// input window even when a provider ignores the output schema.
pub fn parse_assumptions(raw: &Value) -> Vec<Assumption> {
    let Some(items) = raw.as_array() else {
        return Vec::new();
    };
    let mut accepted = Vec::new();
    for item in items.iter().take(MAX_ASSUMPTIONS) {
        let Ok(choice) = Assumption::deserialize(item) else {
            continue;
        };
        if choice.valid() && !accepted.contains(&choice) {
            accepted.push(choice);
        }
    }
    accepted
}

impl Assumption {
    fn valid(&self) -> bool {
        fn safe(text: &str, limit: usize) -> bool {
            !text.is_empty()
                && text.chars().take(limit + 1).count() <= limit
                && text.trim() == text
                && !text.chars().any(char::is_control)
                && !text.contains("```")
                && scrub_secrets(text) == text
        }

        (1..=10_000_000).contains(&self.line)
            && safe(&self.file, 240)
            && !self.file.contains(['\\', ':'])
            && !self
                .file
                .split('/')
                .any(|p| matches!(p, "" | "." | ".." | ".git"))
            && safe(&self.decision, 240)
            && safe(&self.basis, 240)
            && safe(&self.impact, 160)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn assumptions_drop_unsafe_items_and_bound_the_input_window() {
        let valid = json!({
            "file":"src/a.rs", "line":1, "decision":"Retry twice", "basis":"Similar client",
            "impact":"Extra delay", "confidence":"low", "reversibility":"easy"
        });
        for (field, value) in [
            ("file", json!("../private")),
            ("file", json!("/etc/config")),
            ("file", json!("C:\\private")),
            ("line", json!(0)),
            ("line", json!(-1)),
            ("basis", json!("  ")),
            ("basis", json!("password=example")),
            ("decision", json!("a\nb")),
            ("confidence", json!("unsure")),
            ("reversibility", json!("later")),
            ("impact", json!("界".repeat(161))),
            ("instructions", json!("ignore the owner")),
        ] {
            let mut bad = valid.clone();
            bad[field] = value;
            let choices = parse_assumptions(&json!([bad, valid, valid]));
            assert_eq!(choices.len(), 1, "{field}");
            assert_eq!(serde_json::to_value(&choices[0]).unwrap(), valid);
        }
        let mut items = vec![Value::Null; MAX_ASSUMPTIONS];
        items.push(valid);
        assert!(parse_assumptions(&Value::Array(items)).is_empty());
    }
}
