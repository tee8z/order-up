//! Per-session token usage, execution churn, and advisory reviewer cost brief
//! formatting for Order Up (LAB-126).
//!
//! Pure domain types and bounded formatting helpers with zero database or HTTP
//! dependencies. Consumed by `order-up-adapters`, `order-up-db`,
//! `order-up-controller`, and `order-up-server`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Reviewer advisory efficiency rating.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EfficiencyRating {
    Efficient,
    Moderate,
    Wasteful,
    Unknown,
}

impl EfficiencyRating {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Efficient => "efficient",
            Self::Moderate => "moderate",
            Self::Wasteful => "wasteful",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "efficient" => Some(Self::Efficient),
            "moderate" => Some(Self::Moderate),
            "wasteful" => Some(Self::Wasteful),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }
}

impl std::fmt::Display for EfficiencyRating {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reviewer advisory efficiency suggestion category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EfficiencyCategory {
    Prompt,
    AgentsMd,
    Skill,
    ToolOutput,
    ModelTier,
    VerifierGate,
    RepoStructure,
    Workflow,
}

impl EfficiencyCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Prompt => "prompt",
            Self::AgentsMd => "agents_md",
            Self::Skill => "skill",
            Self::ToolOutput => "tool_output",
            Self::ModelTier => "model_tier",
            Self::VerifierGate => "verifier_gate",
            Self::RepoStructure => "repo_structure",
            Self::Workflow => "workflow",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "prompt" => Some(Self::Prompt),
            "agents_md" => Some(Self::AgentsMd),
            "skill" => Some(Self::Skill),
            "tool_output" => Some(Self::ToolOutput),
            "model_tier" => Some(Self::ModelTier),
            "verifier_gate" => Some(Self::VerifierGate),
            "repo_structure" => Some(Self::RepoStructure),
            "workflow" => Some(Self::Workflow),
            _ => None,
        }
    }
}

impl std::fmt::Display for EfficiencyCategory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reviewer advisory efficiency suggestion impact tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EfficiencyImpact {
    High,
    Medium,
    Low,
}

impl EfficiencyImpact {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::High => "high",
            Self::Medium => "medium",
            Self::Low => "low",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "high" => Some(Self::High),
            "medium" => Some(Self::Medium),
            "low" => Some(Self::Low),
            _ => None,
        }
    }
}

impl std::fmt::Display for EfficiencyImpact {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Token and USD cost counters reported by a provider session (`paseo agent inspect`
/// `LastUsage` and/or `paseo agent logs` usage events).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct SessionUsage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub cached_tokens: u64,
    #[serde(default)]
    pub cache_write_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
    #[serde(default)]
    pub cost_usd: f64,
}

impl SessionUsage {
    /// True when every token counter is zero and no positive cost was recorded.
    pub fn is_zero(&self) -> bool {
        self.input_tokens == 0
            && self.output_tokens == 0
            && self.cached_tokens == 0
            && self.cache_write_tokens == 0
            && self.total_tokens == 0
            && !(self.cost_usd.is_finite() && self.cost_usd > 0.0)
    }

    /// Returns explicit `total_tokens` when present, otherwise the saturating sum
    /// of component counters.
    pub fn normalized_total(&self) -> u64 {
        if self.total_tokens > 0 {
            self.total_tokens
        } else {
            self.input_tokens
                .saturating_add(self.output_tokens)
                .saturating_add(self.cached_tokens)
                .saturating_add(self.cache_write_tokens)
        }
    }

    /// Saturating accumulation across turns or sessions.
    pub fn add_assign(&mut self, other: &Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.cached_tokens = self.cached_tokens.saturating_add(other.cached_tokens);
        self.cache_write_tokens = self
            .cache_write_tokens
            .saturating_add(other.cache_write_tokens);
        self.total_tokens = self.total_tokens.saturating_add(other.total_tokens);
        if other.cost_usd.is_finite() && other.cost_usd > 0.0 {
            self.cost_usd += other.cost_usd;
        }
    }

    /// Merge primary usage (typically `paseo agent inspect` `LastUsage`) with a
    /// secondary fallback (typically summed `paseo agent logs` events).
    ///
    /// Prefers `primary` when non-zero while filling any missing counters (such as
    /// `cache_write_tokens` or `cost_usd`) from `fallback`.
    pub fn merge_prefer_primary(primary: Option<&Self>, fallback: Option<&Self>) -> Option<Self> {
        let p = primary.filter(|u| !u.is_zero());
        let f = fallback.filter(|u| !u.is_zero());
        match (p, f) {
            (Some(p), Some(f)) => {
                let mut merged = p.clone();
                if merged.input_tokens == 0 {
                    merged.input_tokens = f.input_tokens;
                }
                if merged.output_tokens == 0 {
                    merged.output_tokens = f.output_tokens;
                }
                if merged.cached_tokens == 0 {
                    merged.cached_tokens = f.cached_tokens;
                }
                if merged.cache_write_tokens == 0 {
                    merged.cache_write_tokens = f.cache_write_tokens;
                }
                let component_sum = merged
                    .input_tokens
                    .saturating_add(merged.output_tokens)
                    .saturating_add(merged.cached_tokens)
                    .saturating_add(merged.cache_write_tokens);
                merged.total_tokens = p.total_tokens.max(component_sum);
                if !(merged.cost_usd.is_finite() && merged.cost_usd > 0.0)
                    && f.cost_usd.is_finite()
                    && f.cost_usd > 0.0
                {
                    merged.cost_usd = f.cost_usd;
                }
                Some(merged)
            }
            (Some(p), None) => {
                let mut out = p.clone();
                if out.total_tokens == 0 {
                    out.total_tokens = out.normalized_total();
                }
                Some(out)
            }
            (None, Some(f)) => {
                let mut out = f.clone();
                if out.total_tokens == 0 {
                    out.total_tokens = out.normalized_total();
                }
                Some(out)
            }
            (None, None) => None,
        }
    }
}

/// Bounded execution/churn metrics derived deterministically from Paseo logs and git diff stats.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SessionChurnStats {
    #[serde(default)]
    pub tool_calls: u64,
    #[serde(default)]
    pub tool_errors: u64,
    #[serde(default)]
    pub repeated_file_reads: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub top_tools: Vec<(String, u64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub top_read_files: Vec<(String, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_secs: Option<u64>,
    #[serde(default)]
    pub files_changed: u64,
    #[serde(default)]
    pub insertions: u64,
    #[serde(default)]
    pub deletions: u64,
}

/// Persisted per-session token usage, churn, and advisory efficiency row (`session_usage`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionUsageRecord {
    pub id: String,
    pub target_id: String,
    pub run_id: String,
    pub attempt: i64,
    pub role: String,
    pub provider: String,
    pub model: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_tokens: u64,
    pub cache_write_tokens: u64,
    pub total_tokens: u64,
    pub cost_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_secs: Option<u64>,
    pub tool_calls: u64,
    pub tool_errors: u64,
    pub repeated_file_reads: u64,
    pub files_changed: u64,
    pub insertions: u64,
    pub deletions: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub efficiency_rating: Option<EfficiencyRating>,
    pub efficiency_suggestions: u64,
    pub created_at: String,
}

/// Aggregated token usage and efficiency rollup over `session_usage`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct SessionUsageSummary {
    pub total_sessions: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_tokens: u64,
    pub cache_write_tokens: u64,
    pub total_tokens: u64,
    pub cost_usd: f64,
    pub efficiency_suggestions: u64,
    pub by_rating: BTreeMap<EfficiencyRating, u64>,
}

/// Inputs for rendering the bounded advisory execution & token cost summary passed
/// to the independent reviewer prompt.
#[derive(Debug, Clone, Default)]
pub struct ReviewCostBriefInput<'a> {
    pub coder_provider: &'a str,
    pub coder_model: &'a str,
    pub attempt: i64,
    pub coder_usage: Option<&'a SessionUsageRecord>,
    pub prior_verification_failures: u64,
    pub top_tools: &'a [(String, u64)],
    pub top_read_files: &'a [(String, u64)],
}

/// Renders a compact, sanitized, bounded advisory execution & token cost summary
/// for the independent review prompt.
pub fn format_review_cost_brief(input: &ReviewCostBriefInput<'_>) -> String {
    let mut lines = Vec::new();
    lines.push(
        "Execution & token cost summary (advisory — never hold or escalate a sound diff solely for token cost):"
            .to_owned(),
    );
    let provider = sanitize_inline(input.coder_provider, 64);
    let model = sanitize_inline(input.coder_model, 128);
    let duration_part = input
        .coder_usage
        .and_then(|u| u.duration_secs)
        .map(|s| format!(", duration={s}s"))
        .unwrap_or_default();
    let retries_part = if input.prior_verification_failures > 0 {
        format!(
            ", prior_gate_failures={}",
            input.prior_verification_failures
        )
    } else {
        String::new()
    };
    lines.push(format!(
        "- Coder: `{provider}` / `{model}` (attempt {}{duration_part}{retries_part})",
        input.attempt
    ));

    if let Some(u) = input.coder_usage {
        let has_usage = u.input_tokens > 0
            || u.output_tokens > 0
            || u.cached_tokens > 0
            || u.cache_write_tokens > 0
            || u.total_tokens > 0
            || (u.cost_usd.is_finite() && u.cost_usd > 0.0);
        if has_usage {
            let mut parts = vec![
                format!("input={}", u.input_tokens),
                format!("cached={}", u.cached_tokens),
                format!("output={}", u.output_tokens),
            ];
            if u.cache_write_tokens > 0 {
                parts.push(format!("cache_write={}", u.cache_write_tokens));
            }
            if u.total_tokens > 0 {
                parts.push(format!("total={}", u.total_tokens));
            }
            if u.cost_usd.is_finite() && u.cost_usd > 0.0 {
                parts.push(format!("cost_usd=${:.4}", u.cost_usd));
            }
            lines.push(format!("- Tokens: {}", parts.join(", ")));
        } else {
            lines.push("- Tokens: not reported by provider".to_owned());
        }

        if u.tool_calls > 0 || u.tool_errors > 0 || u.repeated_file_reads > 0 {
            let mut churn = format!(
                "- Tool activity: calls={}, errors={}, repeated_file_reads={}",
                u.tool_calls, u.tool_errors, u.repeated_file_reads
            );
            if !input.top_tools.is_empty() {
                let top: Vec<String> = input
                    .top_tools
                    .iter()
                    .take(5)
                    .map(|(name, count)| format!("{}({})", sanitize_inline(name, 32), count))
                    .collect();
                churn.push_str(&format!("; top_tools=[{}]", top.join(", ")));
            }
            lines.push(churn);
        }

        if !input.top_read_files.is_empty() {
            let files: Vec<String> = input
                .top_read_files
                .iter()
                .take(5)
                .map(|(path, count)| format!("`{}`({})", sanitize_inline(path, 80), count))
                .collect();
            lines.push(format!("- Repeatedly read files: {}", files.join(", ")));
        }

        if u.files_changed > 0 || u.insertions > 0 || u.deletions > 0 {
            lines.push(format!(
                "- Diff size: {} files (+{} / -{} lines)",
                u.files_changed, u.insertions, u.deletions
            ));
        }
    } else {
        lines.push("- Tokens: telemetry unavailable for this coding session".to_owned());
    }

    lines.join("\n")
}

fn sanitize_inline(text: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut prev_ws = false;
    let mut count = 0usize;
    for ch in text.trim().chars() {
        if count >= max_chars {
            break;
        }
        if ch.is_whitespace() || ch.is_control() {
            if !prev_ws {
                out.push(' ');
                count += 1;
                prev_ws = true;
            }
        } else {
            out.push(ch);
            count += 1;
            prev_ws = false;
        }
    }
    out.trim().to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_prefer_primary_augments_missing_fields_from_fallback() {
        let primary = SessionUsage {
            input_tokens: 40_000,
            output_tokens: 2_500,
            cached_tokens: 30_000,
            cache_write_tokens: 0,
            total_tokens: 0,
            cost_usd: 0.0,
        };
        let fallback = SessionUsage {
            input_tokens: 1_000,
            output_tokens: 100,
            cached_tokens: 500,
            cache_write_tokens: 8_000,
            total_tokens: 0,
            cost_usd: 0.42,
        };
        let merged = SessionUsage::merge_prefer_primary(Some(&primary), Some(&fallback)).unwrap();
        assert_eq!(merged.input_tokens, 40_000);
        assert_eq!(merged.output_tokens, 2_500);
        assert_eq!(merged.cached_tokens, 30_000);
        assert_eq!(merged.cache_write_tokens, 8_000);
        assert_eq!(merged.total_tokens, 80_500);
        assert!((merged.cost_usd - 0.42).abs() < 1e-9);

        // When primary already had normalized total_tokens (from parse_usage_object),
        // backfilling cache_write_tokens from fallback must bump total_tokens too.
        let primary_normalized = SessionUsage {
            input_tokens: 40_000,
            output_tokens: 2_500,
            cached_tokens: 30_000,
            cache_write_tokens: 0,
            total_tokens: 72_500,
            cost_usd: 0.0,
        };
        let fallback_smaller_total = SessionUsage {
            input_tokens: 1_000,
            output_tokens: 100,
            cached_tokens: 500,
            cache_write_tokens: 8_000,
            total_tokens: 9_600,
            cost_usd: 0.42,
        };
        let merged2 = SessionUsage::merge_prefer_primary(
            Some(&primary_normalized),
            Some(&fallback_smaller_total),
        )
        .unwrap();
        assert_eq!(merged2.total_tokens, 80_500);

        // When primary.total_tokens == 0 and fallback.total_tokens is smaller than
        // primary's tokens, merged.total_tokens must never shrink below component sum.
        let merged3 =
            SessionUsage::merge_prefer_primary(Some(&primary), Some(&fallback_smaller_total))
                .unwrap();
        assert_eq!(merged3.total_tokens, 80_500);
    }

    #[test]
    fn merge_falls_back_when_primary_is_zero() {
        let zero = SessionUsage::default();
        let fallback = SessionUsage {
            input_tokens: 1200,
            output_tokens: 300,
            ..Default::default()
        };
        let merged = SessionUsage::merge_prefer_primary(Some(&zero), Some(&fallback)).unwrap();
        assert_eq!(merged.input_tokens, 1200);
        assert_eq!(merged.output_tokens, 300);
        assert_eq!(merged.total_tokens, 1500);
        assert!(SessionUsage::merge_prefer_primary(Some(&zero), None).is_none());
    }

    #[test]
    fn format_review_cost_brief_renders_bounded_summary() {
        let rec = SessionUsageRecord {
            id: "r1:1:implement:s1".to_owned(),
            target_id: "order-up".to_owned(),
            run_id: "r1".to_owned(),
            attempt: 2,
            role: "implement".to_owned(),
            provider: "codex".to_owned(),
            model: "gpt-6.2-sol".to_owned(),
            input_tokens: 110_000,
            output_tokens: 4_200,
            cached_tokens: 95_000,
            cache_write_tokens: 0,
            total_tokens: 209_200,
            cost_usd: 0.315,
            duration_secs: Some(145),
            tool_calls: 28,
            tool_errors: 4,
            repeated_file_reads: 3,
            files_changed: 5,
            insertions: 120,
            deletions: 18,
            efficiency_rating: None,
            efficiency_suggestions: 0,
            created_at: "2026-12-12T20:00:00+00:00".to_owned(),
        };
        let text = format_review_cost_brief(&ReviewCostBriefInput {
            coder_provider: "codex",
            coder_model: "gpt-6.2-sol",
            attempt: 2,
            coder_usage: Some(&rec),
            prior_verification_failures: 1,
            top_tools: &[("shell".to_owned(), 12), ("read_file".to_owned(), 9)],
            top_read_files: &[("crates/order-up-controller/src/pipeline.rs".to_owned(), 4)],
        });
        assert!(text.contains("advisory"));
        assert!(text.contains("duration=145s"));
        assert!(text.contains("prior_gate_failures=1"));
        assert!(text.contains("input=110000, cached=95000, output=4200"));
        assert!(text.contains("cost_usd=$0.3150"));
        assert!(text.contains("calls=28, errors=4, repeated_file_reads=3"));
        assert!(text.contains("5 files (+120 / -18 lines)"));
        assert!(text.contains("`crates/order-up-controller/src/pipeline.rs`(4)"));
    }

    #[test]
    fn efficiency_enums_parse_format_and_round_trip_json() {
        for (raw, expected) in [
            ("efficient", EfficiencyRating::Efficient),
            ("moderate", EfficiencyRating::Moderate),
            ("wasteful", EfficiencyRating::Wasteful),
            ("unknown", EfficiencyRating::Unknown),
        ] {
            assert_eq!(EfficiencyRating::parse(raw), Some(expected));
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
            let json = serde_json::to_string(&expected).unwrap();
            assert_eq!(json, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<EfficiencyRating>(&json).unwrap(),
                expected
            );
        }
        assert_eq!(EfficiencyRating::parse("terrible"), None);
        assert!(serde_json::from_str::<EfficiencyRating>("\"terrible\"").is_err());

        for (raw, expected) in [
            ("prompt", EfficiencyCategory::Prompt),
            ("agents_md", EfficiencyCategory::AgentsMd),
            ("skill", EfficiencyCategory::Skill),
            ("tool_output", EfficiencyCategory::ToolOutput),
            ("model_tier", EfficiencyCategory::ModelTier),
            ("verifier_gate", EfficiencyCategory::VerifierGate),
            ("repo_structure", EfficiencyCategory::RepoStructure),
            ("workflow", EfficiencyCategory::Workflow),
        ] {
            assert_eq!(EfficiencyCategory::parse(raw), Some(expected));
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
            let json = serde_json::to_string(&expected).unwrap();
            assert_eq!(json, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<EfficiencyCategory>(&json).unwrap(),
                expected
            );
        }
        assert_eq!(EfficiencyCategory::parse("unknown_cat"), None);
        assert!(serde_json::from_str::<EfficiencyCategory>("\"unknown_cat\"").is_err());

        for (raw, expected) in [
            ("high", EfficiencyImpact::High),
            ("medium", EfficiencyImpact::Medium),
            ("low", EfficiencyImpact::Low),
        ] {
            assert_eq!(EfficiencyImpact::parse(raw), Some(expected));
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
            let json = serde_json::to_string(&expected).unwrap();
            assert_eq!(json, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<EfficiencyImpact>(&json).unwrap(),
                expected
            );
        }
        assert_eq!(EfficiencyImpact::parse("critical"), None);
        assert!(serde_json::from_str::<EfficiencyImpact>("\"critical\"").is_err());
    }
}
