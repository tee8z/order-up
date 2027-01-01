//! Deterministic intra-attempt coder loop/thrash detector and circuit breaker (`LAB-175`).
//!
//! Operates strictly on persisted `attempt_events` (zero LLM calls, zero schema
//! migrations) to stop a live coding session before it burns its full coding
//! deadline and token budget repeating failing commands, identical tool calls,
//! or edit-fail oscillations.

use std::collections::BTreeMap;

use order_up_db::AttemptEventRow;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::advisor::normalize_volatile_tokens;

/// Minimum and maximum clamped sliding-window lengths for loop inspection.
pub const MIN_LOOP_GUARD_WINDOW: usize = 4;
pub const MAX_LOOP_GUARD_WINDOW: usize = 200;

fn default_loop_guard_window() -> usize {
    24
}

fn default_max_repeated_tool_errors() -> usize {
    4
}

fn default_max_identical_tool_calls() -> usize {
    6
}

fn default_max_edit_fail_cycles() -> usize {
    4
}

/// Enforcement mode for live intra-attempt coder loop detection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoopGuardMode {
    /// Disable intra-attempt loop detection completely.
    Off,
    /// Record deduplicated `loop_guard` events and telemetry without interrupting the coder.
    Observe,
    /// Stop the thrashing coder, capture a checkpoint, and trigger bounded auto-recovery
    /// (or escalate to `needs_you` with the loop diagnostic if recovery budget is exhausted).
    #[default]
    Recover,
}

impl LoopGuardMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Observe => "observe",
            Self::Recover => "recover",
        }
    }
}

/// Configuration for live intra-attempt coder loop detection (`config.json` key `loop_guard`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoopGuardPolicy {
    #[serde(default)]
    pub mode: LoopGuardMode,
    /// Trailing `attempt_events` window inspected per poll (clamped to `4..=200`, default `24`).
    #[serde(default = "default_loop_guard_window")]
    pub window_events: usize,
    /// Failed tool/error events sharing one normalized failure signature before triggering
    /// `repeated_tool_error` (`0` disables; default `4`).
    #[serde(default = "default_max_repeated_tool_errors")]
    pub max_repeated_tool_errors: usize,
    /// Identical `(tool_name, target, digest)` invocations without intervening mutating progress
    /// before triggering `identical_tool_loop` (`0` disables; default `6`).
    #[serde(default = "default_max_identical_tool_calls")]
    pub max_identical_tool_calls: usize,
    /// Alternating edit + failure cycles on the same target path before triggering
    /// `edit_fail_oscillation` (`0` disables; default `4`).
    #[serde(default = "default_max_edit_fail_cycles")]
    pub max_edit_fail_cycles: usize,
}

impl Default for LoopGuardPolicy {
    fn default() -> Self {
        Self {
            mode: LoopGuardMode::default(),
            window_events: default_loop_guard_window(),
            max_repeated_tool_errors: default_max_repeated_tool_errors(),
            max_identical_tool_calls: default_max_identical_tool_calls(),
            max_edit_fail_cycles: default_max_edit_fail_cycles(),
        }
    }
}

impl LoopGuardPolicy {
    pub fn effective_window(&self) -> usize {
        self.window_events
            .clamp(MIN_LOOP_GUARD_WINDOW, MAX_LOOP_GUARD_WINDOW)
    }
}

/// Class of intra-attempt loop/thrash pattern detected from `attempt_events`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoopKind {
    RepeatedToolError,
    IdenticalToolLoop,
    EditFailOscillation,
}

impl LoopKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RepeatedToolError => "repeated_tool_error",
            Self::IdenticalToolLoop => "identical_tool_loop",
            Self::EditFailOscillation => "edit_fail_oscillation",
        }
    }
}

/// Deterministic loop detection verdict returned by [`detect_coder_loop`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoopDetection {
    pub kind: LoopKind,
    pub count: usize,
    pub signature: String,
    pub tool_name: Option<String>,
    pub target: Option<String>,
    pub sample_summary: String,
}

impl LoopDetection {
    /// Deduplicated `source_event_id` for persisting this detection in `attempt_events`.
    pub fn source_event_id(&self, attempt: i64) -> String {
        format!(
            "loop_guard:{attempt}:{}:{}",
            self.kind.as_str(),
            self.signature
        )
    }

    /// Bounded human-readable diagnostic summary for `attempt_events`, logs, and `needs_you`.
    pub fn diagnostic_summary(&self) -> String {
        let subject = match (&self.tool_name, &self.target) {
            (Some(tool), Some(target)) => format!("`{tool}` on `{target}`"),
            (Some(tool), None) => format!("`{tool}`"),
            (None, Some(target)) => format!("`{target}`"),
            (None, None) => "coder tool stream".to_owned(),
        };
        let detail = match self.kind {
            LoopKind::RepeatedToolError => format!(
                "Loop guard detected `{}`: {} failed {} times with the same error signature `{}` (sample: {}).",
                self.kind.as_str(),
                subject,
                self.count,
                self.signature,
                clip_chars(&self.sample_summary, 280),
            ),
            LoopKind::IdenticalToolLoop => format!(
                "Loop guard detected `{}`: {} was invoked identically {} times without intervening progress (signature `{}`; sample: {}).",
                self.kind.as_str(),
                subject,
                self.count,
                self.signature,
                clip_chars(&self.sample_summary, 280),
            ),
            LoopKind::EditFailOscillation => format!(
                "Loop guard detected `{}`: {} alternated edit and failure {} times without converging (signature `{}`; sample: {}).",
                self.kind.as_str(),
                subject,
                self.count,
                self.signature,
                clip_chars(&self.sample_summary, 280),
            ),
        };
        clip_chars(&detail, 900)
    }

    /// Structured failure note persisted into `CheckpointProgress.last_error` so the next
    /// attempt's Recovery Brief instructs the coder to change strategy instead of looping.
    pub fn recovery_error_note(&self) -> String {
        let pivot = match self.kind {
            LoopKind::RepeatedToolError => {
                "Do NOT repeat the same failing command/tool call unchanged; inspect the root cause, check assumptions, or finish with NEEDS_OWNER: if blocked."
            }
            LoopKind::IdenticalToolLoop => {
                "Do NOT keep re-running the same identical read/tool call without making a concrete edit or plan change; synthesize what you already observed and move forward."
            }
            LoopKind::EditFailOscillation => {
                "Do NOT keep toggling edits on the same file against the same failure; step back, inspect the surrounding types/tests, and pick a different design or finish with NEEDS_OWNER:."
            }
        };
        format!("{} Pivot guidance: {pivot}", self.diagnostic_summary())
    }
}

/// Returns `true` if `events` already records a `loop_guard` event with the same `signature`.
pub fn already_recorded_loop_signature(events: &[AttemptEventRow], signature: &str) -> bool {
    events.iter().any(|ev| {
        ev.source == "controller"
            && ev.tool_name.as_deref() == Some("loop_guard")
            && ev.digest.as_deref() == Some(signature)
    })
}

/// Inspects chronological `attempt_events` for a live coding attempt and returns the
/// highest-priority loop detection (if any) under `policy`.
///
/// Priority order:
/// 1. [`LoopKind::RepeatedToolError`]
/// 2. [`LoopKind::EditFailOscillation`]
/// 3. [`LoopKind::IdenticalToolLoop`]
pub fn detect_coder_loop(
    events: &[AttemptEventRow],
    policy: &LoopGuardPolicy,
) -> Option<LoopDetection> {
    if policy.mode == LoopGuardMode::Off || events.is_empty() {
        return None;
    }

    // Filter out controller bookkeeping notes (`loop_guard`, `auto_recovery`, terminal coder error).
    let coder_events: Vec<&AttemptEventRow> = events
        .iter()
        .filter(|ev| !is_controller_bookkeeping(ev))
        .collect();
    if coder_events.is_empty() {
        return None;
    }

    let window_len = policy.effective_window();
    let start = coder_events.len().saturating_sub(window_len);
    let window = &coder_events[start..];

    // Any verified `stage_pass` acts as a hard progress boundary for all detectors.
    let post_stage_pass = match window.iter().rposition(|ev| ev.kind == "stage_pass") {
        Some(idx) => &window[idx + 1..],
        None => window,
    };

    if policy.max_repeated_tool_errors > 0 {
        if let Some(det) = detect_repeated_tool_error(post_stage_pass, policy) {
            return Some(det);
        }
    }

    // Explicit coder checkpoints reset oscillation and identical-call streaks.
    let post_checkpoint = match post_stage_pass
        .iter()
        .rposition(|ev| ev.kind == "checkpoint")
    {
        Some(idx) => &post_stage_pass[idx + 1..],
        None => post_stage_pass,
    };

    if policy.max_edit_fail_cycles > 0 {
        if let Some(det) = detect_edit_fail_oscillation(post_checkpoint, policy) {
            return Some(det);
        }
    }

    if policy.max_identical_tool_calls > 0 {
        if let Some(det) = detect_identical_tool_loop(post_checkpoint, policy) {
            return Some(det);
        }
    }

    None
}

fn detect_repeated_tool_error(
    events: &[&AttemptEventRow],
    policy: &LoopGuardPolicy,
) -> Option<LoopDetection> {
    struct Bucket {
        count: usize,
        tool_key: String,
        tool_name: Option<String>,
        target: Option<String>,
        sample_summary: String,
        last_seq: i64,
    }

    let mut counts: BTreeMap<String, Bucket> = BTreeMap::new();
    for ev in events {
        let tool_key = ev
            .tool_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(ev.kind.as_str())
            .to_ascii_lowercase();

        if !is_failure_event(ev) {
            // If the same tool subsequently succeeds, the coder broke out of the error loop.
            if is_success_event(ev) {
                counts.retain(|_, b| b.tool_key != tool_key);
            }
            continue;
        }
        let norm_target = ev
            .target
            .as_deref()
            .map(normalize_loop_text)
            .unwrap_or_default();
        let norm_summary = normalize_loop_text(&ev.summary);
        let sig_hash = sha256_prefix_16(&[
            "repeated_tool_error",
            &tool_key,
            &norm_target,
            &norm_summary,
        ]);
        let signature = format!("err:{tool_key}:{sig_hash}");
        let entry = counts.entry(signature.clone()).or_insert_with(|| Bucket {
            count: 0,
            tool_key: tool_key.clone(),
            tool_name: ev.tool_name.clone(),
            target: ev.target.clone(),
            sample_summary: ev.summary.clone(),
            last_seq: ev.seq,
        });
        entry.count += 1;
        entry.sample_summary = ev.summary.clone();
        entry.last_seq = ev.seq;
    }

    counts
        .into_iter()
        .filter(|(_, b)| b.count >= policy.max_repeated_tool_errors)
        .max_by_key(|(_, b)| (b.count, b.last_seq))
        .map(|(signature, b)| LoopDetection {
            kind: LoopKind::RepeatedToolError,
            count: b.count,
            signature,
            tool_name: b.tool_name,
            target: b.target,
            sample_summary: b.sample_summary,
        })
}

fn detect_edit_fail_oscillation(
    events: &[&AttemptEventRow],
    policy: &LoopGuardPolicy,
) -> Option<LoopDetection> {
    struct TargetState {
        awaiting_outcome: bool,
        cycles: usize,
        last_tool: Option<String>,
        last_summary: String,
        last_seq: i64,
    }

    let mut states: BTreeMap<String, TargetState> = BTreeMap::new();
    let mut last_edited_target: Option<String> = None;

    for ev in events {
        let tool = ev
            .tool_name
            .as_deref()
            .map(str::trim)
            .unwrap_or_default()
            .to_ascii_lowercase();

        if is_mutating_tool(&tool) {
            if let Some(target) = normalized_file_target(ev.target.as_deref()) {
                let state = states.entry(target.clone()).or_insert_with(|| TargetState {
                    awaiting_outcome: false,
                    cycles: 0,
                    last_tool: ev.tool_name.clone(),
                    last_summary: ev.summary.clone(),
                    last_seq: ev.seq,
                });
                state.last_tool = ev.tool_name.clone();
                state.last_summary = ev.summary.clone();
                state.last_seq = ev.seq;
                if is_failure_event(ev) {
                    // The edit itself failed immediately (e.g. patch/replace mismatch).
                    state.awaiting_outcome = false;
                    state.cycles += 1;
                } else {
                    state.awaiting_outcome = true;
                }
                last_edited_target = Some(target);
            }
            continue;
        }

        if is_failure_event(ev) {
            // Attribute the failure either to the explicit target or to the most recently
            // edited target awaiting an outcome (e.g. edit(foo.rs) -> bash(cargo test) fail).
            let matched_target = normalized_file_target(ev.target.as_deref())
                .filter(|t| states.contains_key(t))
                .or_else(|| {
                    last_edited_target.clone().filter(|t| {
                        states.get(t).is_some_and(|s| s.awaiting_outcome)
                            && (is_command_tool(&tool)
                                || ev.kind == "error"
                                || ev.kind == "stage_fail"
                                || ev.summary.contains(t.as_str()))
                    })
                });
            if let Some(target) = matched_target {
                if let Some(state) = states.get_mut(&target) {
                    state.awaiting_outcome = false;
                    state.cycles += 1;
                    state.last_summary = ev.summary.clone();
                    state.last_seq = ev.seq;
                }
            }
        } else if is_command_tool(&tool) && is_success_event(ev) {
            // A passing build/test command clears pending edit-fail oscillation streaks.
            states.clear();
            last_edited_target = None;
        }
    }

    states
        .into_iter()
        .filter(|(_, s)| s.cycles >= policy.max_edit_fail_cycles)
        .max_by_key(|(_, s)| (s.cycles, s.last_seq))
        .map(|(target, s)| LoopDetection {
            kind: LoopKind::EditFailOscillation,
            count: s.cycles,
            signature: format!(
                "osc:{}",
                sha256_prefix_16(&["edit_fail_oscillation", &target])
            ),
            tool_name: s.last_tool,
            target: Some(target),
            sample_summary: s.last_summary,
        })
}

fn is_mcp_tool_label(target: &str) -> bool {
    let Some((server, tool)) = target
        .trim()
        .strip_prefix("mcp.")
        .and_then(|s| s.split_once('.'))
    else {
        return false;
    };
    let identifier = |name: &str| {
        !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    };
    identifier(server) && identifier(tool)
}

fn detect_identical_tool_loop(
    events: &[&AttemptEventRow],
    policy: &LoopGuardPolicy,
) -> Option<LoopDetection> {
    struct CallBucket {
        count: usize,
        tool_name: Option<String>,
        target: Option<String>,
        sample_summary: String,
        last_seq: i64,
    }

    let mut counts: BTreeMap<String, CallBucket> = BTreeMap::new();

    for ev in events {
        if !matches!(ev.kind.as_str(), "tool_call" | "tool_result") {
            continue;
        }
        let tool = ev
            .tool_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("unknown")
            .to_ascii_lowercase();
        let norm_target = ev
            .target
            .as_deref()
            .map(normalize_loop_text)
            .unwrap_or_default();
        // The Paseo adapter hashes the name, target, status, error and the
        // request arguments (result fields excluded). A read that exposes
        // only a path hashes its call id instead, because its range is
        // unknown. Without a target, unrelated successful calls can still
        // collapse to one digest, so they are skipped. Errors are checked above.
        if ev.source == "paseo_tool" && norm_target.is_empty() {
            continue;
        }
        // Hosted MCP may expose only a tool name in detail.command. Paseo
        // hashes that same label and status for every successful invocation,
        // so the digest cannot establish that the arguments repeated.
        if tool == "execute" && ev.target.as_deref().is_some_and(is_mcp_tool_label) {
            continue;
        }
        let payload_key = ev
            .digest
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| normalize_loop_text(&ev.summary));

        let sig_hash =
            sha256_prefix_16(&["identical_tool_loop", &tool, &norm_target, &payload_key]);
        let signature = format!("dup:{tool}:{sig_hash}");

        // A successful mutating tool call clears identical-call streaks for *other* signatures
        // so normal iterative cycles (`edit(a) -> cargo test -> edit(b) -> cargo test`) never
        // false-positive as an identical read/command loop.
        if is_mutating_tool(&tool) && !is_failure_event(ev) {
            counts.retain(|k, _| k == &signature);
        }

        let entry = counts
            .entry(signature.clone())
            .or_insert_with(|| CallBucket {
                count: 0,
                tool_name: ev.tool_name.clone(),
                target: ev.target.clone(),
                sample_summary: ev.summary.clone(),
                last_seq: ev.seq,
            });
        entry.count += 1;
        entry.sample_summary = ev.summary.clone();
        entry.last_seq = ev.seq;
    }

    counts
        .into_iter()
        .filter(|(_, b)| b.count >= policy.max_identical_tool_calls)
        .max_by_key(|(_, b)| (b.count, b.last_seq))
        .map(|(signature, b)| LoopDetection {
            kind: LoopKind::IdenticalToolLoop,
            count: b.count,
            signature,
            tool_name: b.tool_name,
            target: b.target,
            sample_summary: b.sample_summary,
        })
}

fn is_controller_bookkeeping(ev: &AttemptEventRow) -> bool {
    ev.source == "controller"
        && matches!(
            ev.tool_name.as_deref(),
            Some("loop_guard")
                | Some("auto_recovery")
                | Some("coder")
                | Some(order_up_core::expediter::EXPEDITER_STALL_INSPECT_TOOL_NAME)
        )
}

fn is_failure_event(ev: &AttemptEventRow) -> bool {
    if matches!(ev.kind.as_str(), "error" | "stage_fail") {
        return true;
    }
    ev.status.as_deref().is_some_and(|st| {
        st.eq_ignore_ascii_case("fail")
            || st.eq_ignore_ascii_case("failed")
            || st.eq_ignore_ascii_case("error")
    })
}

fn is_success_event(ev: &AttemptEventRow) -> bool {
    ev.status.as_deref().is_some_and(|st| {
        st.eq_ignore_ascii_case("ok")
            || st.eq_ignore_ascii_case("pass")
            || st.eq_ignore_ascii_case("passed")
            || st.eq_ignore_ascii_case("completed")
            || st.eq_ignore_ascii_case("success")
            || st.eq_ignore_ascii_case("succeeded")
    })
}

fn is_mutating_tool(tool_lower: &str) -> bool {
    matches!(
        tool_lower,
        "edit"
            | "edit_file"
            | "write"
            | "write_file"
            | "patch"
            | "apply_patch"
            | "str_replace"
            | "str_replace_editor"
            | "multi_edit"
            | "replace_file_content"
            | "multi_replace_file_content"
            | "notebook_edit"
    )
}

fn is_command_tool(tool_lower: &str) -> bool {
    matches!(
        tool_lower,
        "bash" | "shell" | "run_command" | "exec" | "exec_command" | "terminal" | "cmd"
    )
}

fn normalized_file_target(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.to_owned())
}

/// Normalizes volatile tokens (hex SHAs/UUIDs, digits, temp paths) for stable loop hashing.
fn normalize_loop_text(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    // Collapse hex SHAs and UUIDs *before* digit collapsing so multi-digit runs
    // inside hex hashes (e.g. `ff00ee112233`) do not shrink below the length check.
    let pre_hex: Vec<&str> = lower
        .split_whitespace()
        .map(|tok| {
            if is_hex_or_uuid_like(tok) {
                "<hex>"
            } else {
                tok
            }
        })
        .collect();
    normalize_volatile_tokens(&pre_hex.join(" "))
}

fn is_hex_or_uuid_like(tok: &str) -> bool {
    let trimmed = tok.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '-');
    if trimmed.len() < 8 {
        return false;
    }
    let has_digit = trimmed.bytes().any(|b| b.is_ascii_digit());
    let has_hex_letter = trimmed.bytes().any(|b| matches!(b, b'a'..=b'f'));
    has_digit && has_hex_letter && trimmed.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
}

fn sha256_prefix_16(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update(b"\0");
    }
    let full = hex::encode(hasher.finalize());
    full[..16].to_owned()
}

fn clip_chars(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    trimmed.chars().take(max_chars).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[allow(clippy::too_many_arguments)]
    fn ev(
        seq: i64,
        source: &str,
        kind: &str,
        tool_name: Option<&str>,
        target: Option<&str>,
        status: Option<&str>,
        summary: &str,
        digest: Option<&str>,
    ) -> AttemptEventRow {
        AttemptEventRow {
            run_id: "run-1".to_owned(),
            attempt: 1,
            seq,
            ts: format!("2026-12-14T18:00:{seq:02}Z"),
            source: source.to_owned(),
            kind: kind.to_owned(),
            tool_name: tool_name.map(ToOwned::to_owned),
            target: target.map(ToOwned::to_owned),
            status: status.map(ToOwned::to_owned),
            summary: summary.to_owned(),
            digest: digest.map(ToOwned::to_owned),
            source_event_id: format!("ev:{seq}"),
        }
    }

    #[test]
    fn repeated_tool_error_normalizes_volatile_tokens_and_triggers_at_threshold() {
        let policy = LoopGuardPolicy::default();
        let events = vec![
            ev(
                1,
                "paseo_tool",
                "tool_call",
                Some("bash"),
                Some("cargo test"),
                Some("fail"),
                "bash(cargo test) -> fail: /tmp/work-1234 failed at 2026-12-14T18:00:01Z sha deadbeef1234",
                Some("d1"),
            ),
            ev(
                2,
                "paseo_tool",
                "tool_call",
                Some("bash"),
                Some("cargo test"),
                Some("fail"),
                "bash(cargo test) -> fail: /tmp/work-5678 failed at 2026-12-14T18:00:09Z sha cafebabe9999",
                Some("d2"),
            ),
            ev(
                3,
                "paseo_tool",
                "tool_call",
                Some("bash"),
                Some("cargo test"),
                Some("fail"),
                "bash(cargo test) -> fail: /tmp/work-9012 failed at 2026-12-14T18:00:17Z sha 0123abcd4567",
                Some("d3"),
            ),
        ];
        assert!(detect_coder_loop(&events, &policy).is_none());

        let mut events4 = events;
        events4.push(ev(
            4,
            "paseo_tool",
            "tool_call",
            Some("bash"),
            Some("cargo test"),
            Some("fail"),
            "bash(cargo test) -> fail: /tmp/work-9999 failed at 2026-12-14T18:00:25Z sha ff00ee112233",
            Some("d4"),
        ));
        let det = detect_coder_loop(&events4, &policy).expect("expected loop detection");
        assert_eq!(det.kind, LoopKind::RepeatedToolError);
        assert_eq!(det.count, 4);
        assert_eq!(det.tool_name.as_deref(), Some("bash"));
        assert!(det.signature.starts_with("err:bash:"));
        assert!(det.recovery_error_note().contains("Pivot guidance:"));
    }

    #[test]
    fn paseo_status_without_arguments_cannot_prove_identical_calls() {
        let policy = LoopGuardPolicy::default();
        let calls = |tool: &str, target: Option<&str>, status: &str| {
            (1..=9)
                .map(|seq| {
                    ev(
                        seq,
                        "paseo_tool",
                        "tool_call",
                        Some(tool),
                        target,
                        Some(status),
                        &format!("{tool} -> {status}"),
                        Some("status-only"),
                    )
                })
                .collect::<Vec<_>>()
        };
        for tool in ["other", "unknown", "execute"] {
            assert!(detect_coder_loop(&calls(tool, None, "ok"), &policy).is_none());
            assert!(detect_coder_loop(&calls(tool, Some("  "), "running"), &policy).is_none());
            assert_eq!(
                detect_coder_loop(&calls(tool, None, "fail"), &policy)
                    .unwrap()
                    .kind,
                LoopKind::RepeatedToolError
            );
        }
        assert_eq!(
            detect_coder_loop(&calls("other", Some("cargo test"), "ok"), &policy)
                .unwrap()
                .kind,
            LoopKind::IdenticalToolLoop
        );
    }

    #[test]
    fn hosted_shell_tool_labels_do_not_prove_identical_commands() {
        let policy = LoopGuardPolicy::default();
        let calls = |target: &str, status: &str| {
            (1..=10)
                .map(|seq| {
                    ev(
                        seq,
                        "paseo_tool",
                        "tool_call",
                        Some("execute"),
                        Some(target),
                        Some(status),
                        &format!("execute({target}) -> {status}"),
                        Some("same-digest"),
                    )
                })
                .collect::<Vec<_>>()
        };
        let opaque = "mcp.buzz-dev-mcp.shell";
        assert!(detect_coder_loop(&calls(opaque, "ok"), &policy).is_none());
        assert!(detect_coder_loop(&calls(opaque, "running"), &policy).is_none());
        for command in ["cargo test", "mcp.buzz-dev-mcp.shell --help"] {
            let detected = detect_coder_loop(&calls(command, "ok"), &policy).unwrap();
            assert_eq!(detected.kind, LoopKind::IdenticalToolLoop);
        }
        let failures = detect_coder_loop(&calls(opaque, "fail"), &policy).unwrap();
        assert_eq!(failures.kind, LoopKind::RepeatedToolError);
    }

    #[test]
    fn identical_tool_loop_catches_stuck_reads_but_ignores_normal_iterative_edits() {
        let policy = LoopGuardPolicy::default();

        // Normal iterative dev: edit different files and re-run `cargo check` 6 times -> NO false positive.
        let mut healthy = Vec::new();
        let mut seq = 1;
        for i in 0..6 {
            healthy.push(ev(
                seq,
                "paseo_tool",
                "tool_call",
                Some("edit_file"),
                Some(&format!("src/mod_{i}.rs")),
                Some("ok"),
                &format!("edit_file(src/mod_{i}.rs) -> ok"),
                Some(&format!("edit-{i}")),
            ));
            seq += 1;
            healthy.push(ev(
                seq,
                "paseo_tool",
                "tool_call",
                Some("bash"),
                Some("cargo check"),
                Some("ok"),
                "bash(cargo check) -> ok",
                Some("same-check-digest"),
            ));
            seq += 1;
        }
        assert!(detect_coder_loop(&healthy, &policy).is_none());

        // Stuck read loop: identical read_file 6 times with no intervening edits -> DETECTED.
        let stuck: Vec<AttemptEventRow> = (1..=6)
            .map(|s| {
                ev(
                    s,
                    "paseo_tool",
                    "tool_call",
                    Some("read_file"),
                    Some("src/lib.rs"),
                    Some("ok"),
                    "read_file(src/lib.rs) -> ok",
                    Some("same-read-digest"),
                )
            })
            .collect();
        let det = detect_coder_loop(&stuck, &policy).expect("expected identical tool loop");
        assert_eq!(det.kind, LoopKind::IdenticalToolLoop);
        assert_eq!(det.count, 6);
        assert_eq!(det.tool_name.as_deref(), Some("read_file"));
        assert_eq!(det.target.as_deref(), Some("src/lib.rs"));
    }

    #[test]
    fn edit_fail_oscillation_detects_thrashing_single_file_and_resets_on_passing_check() {
        let policy = LoopGuardPolicy {
            max_repeated_tool_errors: 0, // isolate edit_fail_oscillation
            ..LoopGuardPolicy::default()
        };

        let mut events = Vec::new();
        let mut seq = 1;
        for i in 1..=4 {
            events.push(ev(
                seq,
                "paseo_tool",
                "tool_call",
                Some("edit_file"),
                Some("src/router.rs"),
                Some("ok"),
                &format!("edit_file(src/router.rs) -> ok attempt {i}"),
                Some(&format!("e{i}")),
            ));
            seq += 1;
            events.push(ev(
                seq,
                "paseo_tool",
                "tool_call",
                Some("bash"),
                Some("cargo test"),
                Some("fail"),
                &format!("bash(cargo test) -> fail: distinct error variant {i}"),
                Some(&format!("f{i}")),
            ));
            seq += 1;
        }
        let det = detect_coder_loop(&events, &policy).expect("expected oscillation detection");
        assert_eq!(det.kind, LoopKind::EditFailOscillation);
        assert_eq!(det.count, 4);
        assert_eq!(det.target.as_deref(), Some("src/router.rs"));

        // Passing test command clears oscillation history even after 4 cycles in the same window.
        events.push(ev(
            seq,
            "paseo_tool",
            "tool_call",
            Some("bash"),
            Some("cargo test"),
            Some("ok"),
            "bash(cargo test) -> ok",
            Some("pass-1"),
        ));
        assert!(detect_coder_loop(&events, &policy).is_none());

        // Self-recovery on RepeatedToolError: 4 fails followed by a passing call of the same tool -> cleared.
        let mut self_healed: Vec<AttemptEventRow> = (1..=4)
            .map(|s| {
                ev(
                    s,
                    "paseo_tool",
                    "tool_call",
                    Some("bash"),
                    Some("cargo test"),
                    Some("fail"),
                    "bash(cargo test) -> fail: borrow checker error",
                    Some(&format!("f{s}")),
                )
            })
            .collect();
        self_healed.push(ev(
            5,
            "paseo_tool",
            "tool_call",
            Some("bash"),
            Some("cargo test"),
            Some("ok"),
            "bash(cargo test) -> ok",
            Some("ok5"),
        ));
        assert!(detect_coder_loop(&self_healed, &LoopGuardPolicy::default()).is_none());
    }

    #[test]
    fn off_mode_and_dedup_guard_behave_deterministically() {
        let off = LoopGuardPolicy {
            mode: LoopGuardMode::Off,
            ..LoopGuardPolicy::default()
        };
        let stuck: Vec<AttemptEventRow> = (1..=6)
            .map(|s| {
                ev(
                    s,
                    "paseo_tool",
                    "tool_call",
                    Some("bash"),
                    Some("cargo test"),
                    Some("fail"),
                    "bash(cargo test) -> fail: same error",
                    Some("d"),
                )
            })
            .collect();
        assert!(detect_coder_loop(&stuck, &off).is_none());

        let det = detect_coder_loop(&stuck, &LoopGuardPolicy::default()).unwrap();
        assert!(!already_recorded_loop_signature(&stuck, &det.signature));

        let mut with_recorded = stuck;
        with_recorded.push(ev(
            7,
            "controller",
            "note",
            Some("loop_guard"),
            det.target.as_deref(),
            Some("observed"),
            &det.diagnostic_summary(),
            Some(&det.signature),
        ));
        assert!(already_recorded_loop_signature(
            &with_recorded,
            &det.signature
        ));
    }
}
