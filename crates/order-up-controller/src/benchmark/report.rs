//! Benchmark trial records, per-profile aggregate metrics, and Markdown/JSON report rendering.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::spec::{AdvisorCheckpoint, ModelTier, RoutingProfile};

/// Token usage counters recovered from Paseo session logs (when reported by the provider).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub total_tokens: u64,
}

impl TokenUsage {
    pub fn is_zero(&self) -> bool {
        self.input_tokens == 0
            && self.output_tokens == 0
            && self.cache_read_tokens == 0
            && self.cache_write_tokens == 0
            && self.total_tokens == 0
    }

    pub fn add_assign(&mut self, other: &Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.cache_read_tokens = self
            .cache_read_tokens
            .saturating_add(other.cache_read_tokens);
        self.cache_write_tokens = self
            .cache_write_tokens
            .saturating_add(other.cache_write_tokens);
        self.total_tokens = self.total_tokens.saturating_add(other.total_tokens);
    }

    pub fn normalized_total(&self) -> u64 {
        if self.total_tokens > 0 {
            self.total_tokens
        } else {
            self.input_tokens
                .saturating_add(self.output_tokens)
                .saturating_add(self.cache_read_tokens)
                .saturating_add(self.cache_write_tokens)
        }
    }
}

/// Telemetry for one pre-coding recon tier run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconRecord {
    pub provider: String,
    pub model: String,
    pub elapsed_ms: u128,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<TokenUsage>,
    pub succeeded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Telemetry for one bounded advisor consultation during a trial.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdvisorCallRecord {
    pub checkpoint: AdvisorCheckpoint,
    pub attempt: u8,
    pub provider: String,
    pub model: String,
    pub elapsed_ms: u128,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<TokenUsage>,
    pub succeeded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Telemetry for one coder + verification attempt inside a trial.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptRecord {
    pub attempt: u8,
    pub coding_elapsed_ms: u128,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coder_tokens: Option<TokenUsage>,
    pub verification_elapsed_ms: u128,
    pub outcome: AttemptOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_stages: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub advisor_intervened_before: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptOutcome {
    Verified,
    VerificationFailed,
    NeedsOwner,
    NoChanges,
    IntegrityViolation,
    CoderError,
    VerifierError,
}

/// Structured independent review summary for a verified candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewSummary {
    pub provider: String,
    pub model: String,
    pub independence: String,
    pub decision: String,
    pub verdict: String,
    pub findings_count: usize,
    pub repeat_violations_count: usize,
    pub deterministic_check_candidates_count: usize,
    pub elapsed_ms: u128,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<TokenUsage>,
}

/// Terminal status of one `(task, profile, repeat)` benchmark trial.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrialStatus {
    Passed,
    VerifiedReviewHeld,
    FailedVerification,
    NeedsOwner,
    NoChanges,
    IntegrityViolation,
    Error,
}

impl TrialStatus {
    pub fn is_overall_pass(self) -> bool {
        matches!(self, Self::Passed)
    }

    pub fn is_verified(self) -> bool {
        matches!(self, Self::Passed | Self::VerifiedReviewHeld)
    }
}

/// Complete record for one `(task, profile, repeat)` replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrialRecord {
    pub task: String,
    pub profile: String,
    pub topology: String,
    pub repeat: usize,
    pub base_sha: String,
    pub status: TrialStatus,
    pub attempts: Vec<AttemptRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recon: Option<ReconRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub advisor_calls: Vec<AdvisorCallRecord>,
    pub advisor_unstuck_retry: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<ReviewSummary>,
    pub total_elapsed_ms: u128,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cleanup_errors: Vec<String>,
}

/// Aggregated comparison metrics for one routing profile across all suite trials.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProfileSummary {
    pub profile_id: String,
    pub topology: String,
    pub coder: ModelTier,
    pub prompt_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advisor: Option<ModelTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recon: Option<ModelTier>,
    pub trials_total: usize,
    pub overall_passes: usize,
    pub verified_passes: usize,
    pub review_passes: usize,
    pub pass_rate: f64,
    pub verification_pass_rate: f64,
    pub needs_owner_count: usize,
    pub no_changes_count: usize,
    pub integrity_violations_count: usize,
    pub errors_count: usize,
    pub total_attempts: usize,
    pub mean_attempts: f64,
    pub mean_coding_ms: u128,
    pub mean_verification_ms: u128,
    pub p50_verification_ms: u128,
    pub mean_review_ms: u128,
    pub mean_total_ms: u128,
    pub coder_tokens: TokenUsage,
    pub recon_calls: usize,
    pub recon_elapsed_ms: u128,
    pub recon_tokens: TokenUsage,
    pub advisor_calls: usize,
    pub advisor_elapsed_ms: u128,
    pub advisor_tokens: TokenUsage,
    pub advisor_retry_interventions: usize,
    pub advisor_unstuck_retries: usize,
    pub review_verdicts: BTreeMap<String, usize>,
    pub review_findings_total: usize,
    pub review_repeat_violations: usize,
    pub review_deterministic_candidates: usize,
    pub review_tokens: TokenUsage,
}

/// Top-level JSON report emitted by `order-up benchmark run`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchmarkReport {
    pub report_version: u32,
    pub suite_slug: String,
    pub suite_name: String,
    pub verifier_phase: String,
    pub run_review: bool,
    pub max_attempts: u8,
    pub repeats: usize,
    pub summaries: Vec<ProfileSummary>,
    pub trials: Vec<TrialRecord>,
}

impl BenchmarkReport {
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        suite_slug: String,
        suite_name: String,
        verifier_phase: String,
        run_review: bool,
        max_attempts: u8,
        repeats: usize,
        profiles: &[RoutingProfile],
        trials: Vec<TrialRecord>,
    ) -> Self {
        let summaries = profiles
            .iter()
            .map(|profile| summarize_profile(profile, &trials))
            .collect();
        Self {
            report_version: 1,
            suite_slug,
            suite_name,
            verifier_phase,
            run_review,
            max_attempts,
            repeats,
            summaries,
            trials,
        }
    }

    /// Render a concise Markdown comparison table across routing profiles.
    pub fn render_markdown(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "# Benchmark Report: {} (`{}`)\n\n",
            self.suite_name, self.suite_slug
        ));
        out.push_str(&format!(
            "- Verifier phase: `{}` | Review: `{}` | Max attempts: `{}` | Repeats: `{}`\n\n",
            self.verifier_phase, self.run_review, self.max_attempts, self.repeats
        ));
        out.push_str(
            "| Profile | Topology | Coder | Prompt | Pass | Verified | Mean Att | Verif p50 (ms) | Advisor Calls (Unstuck) | Total Tokens | Review Verdicts |\n",
        );
        out.push_str("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n");
        for s in &self.summaries {
            let total_tokens = s.coder_tokens.normalized_total()
                + s.recon_tokens.normalized_total()
                + s.advisor_tokens.normalized_total()
                + s.review_tokens.normalized_total();
            let verdicts = if s.review_verdicts.is_empty() {
                "—".to_owned()
            } else {
                s.review_verdicts
                    .iter()
                    .map(|(k, v)| format!("{k}:{v}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            out.push_str(&format!(
                "| `{}` | `{}` | `{}/{}` | `{}` | {}/{} ({:.0}%) | {}/{} ({:.0}%) | {:.2} | {} | {} ({}) | {} | {} |\n",
                s.profile_id,
                s.topology,
                s.coder.provider,
                s.coder.model,
                s.prompt_version,
                s.overall_passes,
                s.trials_total,
                s.pass_rate * 100.0,
                s.verified_passes,
                s.trials_total,
                s.verification_pass_rate * 100.0,
                s.mean_attempts,
                s.p50_verification_ms,
                s.advisor_calls,
                s.advisor_unstuck_retries,
                total_tokens,
                verdicts,
            ));
        }
        out
    }
}

fn summarize_profile(profile: &RoutingProfile, all_trials: &[TrialRecord]) -> ProfileSummary {
    let trials: Vec<&TrialRecord> = all_trials
        .iter()
        .filter(|t| t.profile == profile.id)
        .collect();
    let trials_total = trials.len();

    let mut overall_passes = 0usize;
    let mut verified_passes = 0usize;
    let mut review_passes = 0usize;
    let mut needs_owner_count = 0usize;
    let mut no_changes_count = 0usize;
    let mut integrity_violations_count = 0usize;
    let mut errors_count = 0usize;
    let mut total_attempts = 0usize;

    let mut total_coding_ms = 0u128;
    let mut verification_samples: Vec<u128> = Vec::new();
    let mut total_review_ms = 0u128;
    let mut review_count = 0usize;
    let mut total_elapsed_ms = 0u128;

    let mut coder_tokens = TokenUsage::default();
    let mut recon_calls = 0usize;
    let mut recon_elapsed_ms = 0u128;
    let mut recon_tokens = TokenUsage::default();
    let mut advisor_calls = 0usize;
    let mut advisor_elapsed_ms = 0u128;
    let mut advisor_tokens = TokenUsage::default();
    let mut advisor_retry_interventions = 0usize;
    let mut advisor_unstuck_retries = 0usize;

    let mut review_verdicts: BTreeMap<String, usize> = BTreeMap::new();
    let mut review_findings_total = 0usize;
    let mut review_repeat_violations = 0usize;
    let mut review_deterministic_candidates = 0usize;
    let mut review_tokens = TokenUsage::default();

    for trial in &trials {
        if trial.status.is_overall_pass() {
            overall_passes += 1;
        }
        if trial.status.is_verified() {
            verified_passes += 1;
        }
        match trial.status {
            TrialStatus::NeedsOwner => needs_owner_count += 1,
            TrialStatus::NoChanges => no_changes_count += 1,
            TrialStatus::IntegrityViolation => integrity_violations_count += 1,
            TrialStatus::Error => errors_count += 1,
            TrialStatus::Passed
            | TrialStatus::VerifiedReviewHeld
            | TrialStatus::FailedVerification => {}
        }

        total_attempts += trial.attempts.len();
        total_elapsed_ms += trial.total_elapsed_ms;

        for att in &trial.attempts {
            total_coding_ms += att.coding_elapsed_ms;
            if att.verification_elapsed_ms > 0
                || matches!(
                    att.outcome,
                    AttemptOutcome::Verified | AttemptOutcome::VerificationFailed
                )
            {
                verification_samples.push(att.verification_elapsed_ms);
            }
            if let Some(ref tok) = att.coder_tokens {
                coder_tokens.add_assign(tok);
            }
            if att.advisor_intervened_before {
                advisor_retry_interventions += 1;
            }
        }

        if let Some(ref recon) = trial.recon {
            recon_calls += 1;
            recon_elapsed_ms += recon.elapsed_ms;
            if let Some(ref tok) = recon.tokens {
                recon_tokens.add_assign(tok);
            }
        }

        for call in &trial.advisor_calls {
            advisor_calls += 1;
            advisor_elapsed_ms += call.elapsed_ms;
            if let Some(ref tok) = call.tokens {
                advisor_tokens.add_assign(tok);
            }
        }
        if trial.advisor_unstuck_retry {
            advisor_unstuck_retries += 1;
        }

        if let Some(ref review) = trial.review {
            review_count += 1;
            total_review_ms += review.elapsed_ms;
            *review_verdicts.entry(review.decision.clone()).or_insert(0) += 1;
            if review.decision == "pass" {
                review_passes += 1;
            }
            review_findings_total += review.findings_count;
            review_repeat_violations += review.repeat_violations_count;
            review_deterministic_candidates += review.deterministic_check_candidates_count;
            if let Some(ref tok) = review.tokens {
                review_tokens.add_assign(tok);
            }
        }
    }

    let mean_verification_ms = if verification_samples.is_empty() {
        0
    } else {
        verification_samples.iter().sum::<u128>() / verification_samples.len() as u128
    };
    let p50_verification_ms = median_u128(&mut verification_samples);

    let pass_rate = if trials_total == 0 {
        0.0
    } else {
        overall_passes as f64 / trials_total as f64
    };
    let verification_pass_rate = if trials_total == 0 {
        0.0
    } else {
        verified_passes as f64 / trials_total as f64
    };
    let mean_attempts = if trials_total == 0 {
        0.0
    } else {
        total_attempts as f64 / trials_total as f64
    };

    ProfileSummary {
        profile_id: profile.id.clone(),
        topology: profile.topology_label().to_owned(),
        coder: profile.coder.clone(),
        prompt_version: profile.prompt_version.clone(),
        advisor: profile.advisor.clone(),
        recon: profile.recon.clone(),
        trials_total,
        overall_passes,
        verified_passes,
        review_passes,
        pass_rate,
        verification_pass_rate,
        needs_owner_count,
        no_changes_count,
        integrity_violations_count,
        errors_count,
        total_attempts,
        mean_attempts,
        mean_coding_ms: if trials_total == 0 {
            0
        } else {
            total_coding_ms / trials_total as u128
        },
        mean_verification_ms,
        p50_verification_ms,
        mean_review_ms: if review_count == 0 {
            0
        } else {
            total_review_ms / review_count as u128
        },
        mean_total_ms: if trials_total == 0 {
            0
        } else {
            total_elapsed_ms / trials_total as u128
        },
        coder_tokens,
        recon_calls,
        recon_elapsed_ms,
        recon_tokens,
        advisor_calls,
        advisor_elapsed_ms,
        advisor_tokens,
        advisor_retry_interventions,
        advisor_unstuck_retries,
        review_verdicts,
        review_findings_total,
        review_repeat_violations,
        review_deterministic_candidates,
        review_tokens,
    }
}

fn median_u128(samples: &mut [u128]) -> u128 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let mid = samples.len() / 2;
    if samples.len() % 2 == 1 {
        samples[mid]
    } else {
        (samples[mid - 1] + samples[mid]) / 2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarizes_profile_metrics_and_renders_markdown() {
        let profile = RoutingProfile {
            id: "sonnet-codex-advisor".into(),
            description: None,
            coder: ModelTier {
                provider: "factory-claude".into(),
                model: "claude-sonnet-5".into(),
                mode: None,
            },
            prompt_version: "implement-v2".into(),
            advisor: Some(ModelTier {
                provider: "factory-codex".into(),
                model: "gpt-6.2-astra".into(),
                mode: None,
            }),
            advisor_policy: None,
            recon: None,
            reviewer: None,
        };
        let trial = TrialRecord {
            task: "t1".into(),
            profile: "sonnet-codex-advisor".into(),
            topology: "coder+advisor".into(),
            repeat: 1,
            base_sha: "a".repeat(40),
            status: TrialStatus::Passed,
            attempts: vec![
                AttemptRecord {
                    attempt: 1,
                    coding_elapsed_ms: 1000,
                    coder_tokens: Some(TokenUsage {
                        input_tokens: 1000,
                        output_tokens: 200,
                        total_tokens: 1200,
                        ..Default::default()
                    }),
                    verification_elapsed_ms: 400,
                    outcome: AttemptOutcome::VerificationFailed,
                    head_sha: Some("b".repeat(40)),
                    failed_stage: Some("test".into()),
                    skipped_stages: vec![],
                    detail: Some("test failed".into()),
                    advisor_intervened_before: false,
                },
                AttemptRecord {
                    attempt: 2,
                    coding_elapsed_ms: 800,
                    coder_tokens: Some(TokenUsage {
                        input_tokens: 900,
                        output_tokens: 150,
                        total_tokens: 1050,
                        ..Default::default()
                    }),
                    verification_elapsed_ms: 600,
                    outcome: AttemptOutcome::Verified,
                    head_sha: Some("c".repeat(40)),
                    failed_stage: None,
                    skipped_stages: vec![],
                    detail: None,
                    advisor_intervened_before: true,
                },
            ],
            recon: None,
            advisor_calls: vec![AdvisorCallRecord {
                checkpoint: AdvisorCheckpoint::RepeatedError,
                attempt: 1,
                provider: "factory-codex".into(),
                model: "gpt-6.2-astra".into(),
                elapsed_ms: 500,
                tokens: Some(TokenUsage {
                    input_tokens: 400,
                    output_tokens: 100,
                    total_tokens: 500,
                    ..Default::default()
                }),
                succeeded: true,
                summary: Some("Use explicit env clearing".into()),
                error: None,
            }],
            advisor_unstuck_retry: true,
            review: Some(ReviewSummary {
                provider: "factory-gemini".into(),
                model: "gemini-4-carbon".into(),
                independence: "other-provider".into(),
                decision: "pass".into(),
                verdict: "pass".into(),
                findings_count: 0,
                repeat_violations_count: 0,
                deterministic_check_candidates_count: 0,
                elapsed_ms: 700,
                tokens: None,
            }),
            total_elapsed_ms: 4000,
            error: None,
            cleanup_errors: vec![],
        };

        let report = BenchmarkReport::build(
            "order-up-core".into(),
            "Order Up Core".into(),
            "verification".into(),
            true,
            2,
            1,
            &[profile],
            vec![trial],
        );
        assert_eq!(report.summaries.len(), 1);
        let s = &report.summaries[0];
        assert_eq!(s.overall_passes, 1);
        assert_eq!(s.advisor_calls, 1);
        assert_eq!(s.advisor_unstuck_retries, 1);
        assert_eq!(s.p50_verification_ms, 500);
        assert_eq!(s.coder_tokens.total_tokens, 2250);
        let md = report.render_markdown();
        assert!(md.contains("sonnet-codex-advisor"));
        assert!(md.contains("1/1 (100%)"));
        assert!(md.contains("1 (1)"));
    }
}
