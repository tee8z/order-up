//! Polyglot diagnostic and test-failure parsers (Rust, TypeScript, Python, Go)
//! sharing a bounded retained-byte [`ParsedBucket`] and fallible JSON object extraction.

pub mod go;
pub mod python;
pub mod rust;
pub mod typescript;

use std::collections::BTreeSet;
use std::path::Path;

use serde_json::Value;

use crate::model::{
    CodeDiagnostic, Ecosystem, Severity, Stage, TestFailure, DEFAULT_MAX_PARSE_RETAINED_BYTES,
};

/// Intrusive-free-list diagnostic slot so evicting a slot onto the free list requires
/// zero extra vector storage or allocation.
#[derive(Debug, Clone)]
enum DiagSlot {
    Occupied {
        diag: CodeDiagnostic,
        payload_cost: usize,
    },
    Vacant {
        next_free: Option<usize>,
    },
}

/// Bounded accumulator used by all parsers so one long shared path/analyzer name
/// repeated across thousands of records can never exhaust memory before compaction.
///
/// Diagnostics live in stable slots indexed by per-priority stacks (`priority_queues: [Vec<usize>; 6]`)
/// with an intrusive free list (`free_head`) so both impossible rejections and admissible
/// evictions run in O(1) amortized time and never allocate extra backing storage on eviction.
#[derive(Debug, Clone)]
pub struct ParsedBucket {
    slots: Vec<DiagSlot>,
    free_head: Option<usize>,
    priority_queues: [Vec<usize>; 6],
    last_diag_slot: Option<usize>,
    live_diagnostics: usize,
    live_error_diagnostics: usize,
    pub test_failures: Vec<TestFailure>,
    pub dropped_diagnostics: usize,
    pub dropped_error_diagnostics: usize,
    pub dropped_test_failures: usize,
    edited_files: BTreeSet<String>,
    max_bytes: usize,
    retained_bytes: usize,
    retained_failure_bytes: usize,
    high_water_bytes: usize,
    /// Retained diagnostic payload bytes grouped by discrete priority level (`0..6`), allowing
    /// O(1) rejection when lower-priority diagnostics cannot cover an incoming record.
    priority_bytes: [usize; 6],
    eviction_scan_inspections: usize,
}

impl Default for ParsedBucket {
    fn default() -> Self {
        Self::with_budget(DEFAULT_MAX_PARSE_RETAINED_BYTES)
    }
}

/// Grow `vec` by at least 1 element (doubling when budget allows, bounded so eager capacity
/// pre-allocation never consumes headroom needed by future entries' payloads) and return the
/// exact newly allocated backing bytes.
fn reserve_vec_bounded<T>(
    vec: &mut Vec<T>,
    available_bytes: usize,
    min_entry_bytes: usize,
) -> usize {
    if vec.len() < vec.capacity() {
        return 0;
    }
    let elem_size = std::mem::size_of::<T>().max(1);
    let max_by_elem = available_bytes / elem_size;
    debug_assert!(
        max_by_elem >= 1,
        "caller must verify at least one element fits in available_bytes"
    );
    let unit = min_entry_bytes.max(elem_size);
    let extra_for_future = available_bytes.saturating_sub(elem_size) / unit;
    let max_add = 1usize.saturating_add(extra_for_future).min(max_by_elem);
    let target_cap = if vec.capacity() == 0 {
        4
    } else {
        vec.capacity().saturating_mul(2)
    };
    let desired_add = target_cap.saturating_sub(vec.capacity()).max(1);
    let grant_add = desired_add.min(max_add);
    let before = vec.capacity();
    vec.reserve_exact(grant_add);
    vec.capacity()
        .saturating_sub(before)
        .saturating_mul(elem_size)
}

impl ParsedBucket {
    pub fn with_budget(max_bytes: usize) -> Self {
        Self::with_budget_and_edited_files(max_bytes, BTreeSet::new())
    }

    pub fn with_budget_and_edited_files(max_bytes: usize, edited_files: BTreeSet<String>) -> Self {
        Self {
            slots: Vec::new(),
            free_head: None,
            priority_queues: std::array::from_fn(|_| Vec::new()),
            last_diag_slot: None,
            live_diagnostics: 0,
            live_error_diagnostics: 0,
            test_failures: Vec::new(),
            dropped_diagnostics: 0,
            dropped_error_diagnostics: 0,
            dropped_test_failures: 0,
            edited_files,
            max_bytes,
            retained_bytes: 0,
            retained_failure_bytes: 0,
            high_water_bytes: 0,
            priority_bytes: [0; 6],
            eviction_scan_inspections: 0,
        }
    }

    pub fn diagnostics_len(&self) -> usize {
        self.live_diagnostics
    }

    pub fn slots_len(&self) -> usize {
        self.slots.len()
    }

    pub fn slots_capacity(&self) -> usize {
        self.slots.capacity()
    }

    /// Exact allocated backing bytes across `slots` and all six `priority_queues`.
    pub fn actual_backing_bytes(&self) -> usize {
        let slots_bytes = self
            .slots
            .capacity()
            .saturating_mul(std::mem::size_of::<DiagSlot>());
        let pq_bytes: usize = self
            .priority_queues
            .iter()
            .map(|q| q.capacity().saturating_mul(std::mem::size_of::<usize>()))
            .sum();
        slots_bytes.saturating_add(pq_bytes)
    }

    pub fn diagnostics_vec(&self) -> Vec<CodeDiagnostic> {
        self.slots
            .iter()
            .filter_map(|slot| match slot {
                DiagSlot::Occupied { diag, .. } => Some(diag.clone()),
                DiagSlot::Vacant { .. } => None,
            })
            .collect()
    }

    pub fn into_diagnostics(self) -> Vec<CodeDiagnostic> {
        self.slots
            .into_iter()
            .filter_map(|slot| match slot {
                DiagSlot::Occupied { diag, .. } => Some(diag),
                DiagSlot::Vacant { .. } => None,
            })
            .collect()
    }

    pub fn take_diagnostics(&mut self) -> Vec<CodeDiagnostic> {
        let mut out = Vec::with_capacity(self.live_diagnostics);
        for slot in self.slots.drain(..) {
            if let DiagSlot::Occupied { diag, payload_cost } = slot {
                self.retained_bytes = self.retained_bytes.saturating_sub(payload_cost);
                out.push(diag);
            }
        }
        for q in &mut self.priority_queues {
            q.clear();
        }
        self.free_head = None;
        self.priority_bytes = [0; 6];
        self.last_diag_slot = None;
        self.live_diagnostics = 0;
        self.live_error_diagnostics = 0;
        out
    }

    /// If any retained diagnostic is an edited-file error, drop all non-edited diagnostics
    /// so `Stage::Check` focuses strictly on edited-file diagnostics.
    pub fn retain_edited_diagnostics_if_errors(&mut self) {
        if self.priority_bytes[5] == 0 {
            return;
        }
        for p in 0..3 {
            while let Some(slot_id) = self.priority_queues[p].pop() {
                let prev = std::mem::replace(
                    &mut self.slots[slot_id],
                    DiagSlot::Vacant {
                        next_free: self.free_head,
                    },
                );
                if let DiagSlot::Occupied {
                    diag: evicted,
                    payload_cost: cost,
                } = prev
                {
                    self.free_head = Some(slot_id);
                    self.retained_bytes = self.retained_bytes.saturating_sub(cost);
                    self.priority_bytes[p] = self.priority_bytes[p].saturating_sub(cost);
                    self.live_diagnostics = self.live_diagnostics.saturating_sub(1);
                    if evicted.severity == Severity::Error {
                        self.live_error_diagnostics = self.live_error_diagnostics.saturating_sub(1);
                    }
                    if self.last_diag_slot == Some(slot_id) {
                        self.last_diag_slot = None;
                    }
                } else {
                    self.slots[slot_id] = prev;
                }
            }
        }
    }

    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    pub fn retained_failure_bytes(&self) -> usize {
        self.retained_failure_bytes
    }

    pub fn high_water_bytes(&self) -> usize {
        self.high_water_bytes
    }

    pub fn eviction_scan_inspections(&self) -> usize {
        self.eviction_scan_inspections
    }

    /// Record a test failure that could not be retained due to auxiliary/bucket budget exhaustion.
    pub fn record_dropped_failure(&mut self) {
        self.dropped_test_failures = self.dropped_test_failures.saturating_add(1);
    }

    /// Attempt to reserve auxiliary parser buffer bytes against the shared budget.
    pub fn try_charge_aux(&mut self, bytes: usize) -> bool {
        let next = self.retained_bytes.saturating_add(bytes);
        if next > self.max_bytes {
            return false;
        }
        self.retained_bytes = next;
        if next > self.high_water_bytes {
            self.high_water_bytes = next;
        }
        true
    }

    /// Release previously reserved auxiliary buffer bytes when a temporary buffer is drained.
    pub fn release_aux(&mut self, bytes: usize) {
        self.retained_bytes = self.retained_bytes.saturating_sub(bytes);
    }

    /// Append continuation text to the most recently admitted diagnostic, using geometric
    /// capacity growth capped by the remaining byte budget (falling back to exact growth
    /// when only the minimum fits) and charging exact capacity deltas to both the global
    /// retained budget and that diagnostic's priority tier in O(1) amortized time.
    pub fn append_last_diagnostic_message(&mut self, separator: &str, extra: &str) -> bool {
        let Some(slot_id) = self.last_diag_slot else {
            return false;
        };
        let added = separator.len().saturating_add(extra.len());
        let Some(DiagSlot::Occupied {
            diag,
            payload_cost: tracked_cost,
        }) = self.slots.get_mut(slot_id)
        else {
            return false;
        };
        let cap_before = diag.message.capacity();
        let spare = cap_before.saturating_sub(diag.message.len());
        let min_cap_growth = added.saturating_sub(spare);
        let headroom = self.max_bytes.saturating_sub(self.retained_bytes);
        if min_cap_growth > headroom {
            return false;
        }
        if min_cap_growth > 0 {
            let target_cap = cap_before
                .saturating_mul(2)
                .max(cap_before.saturating_add(min_cap_growth))
                .max(32);
            let desired_growth = target_cap.saturating_sub(cap_before);
            let grant_growth = desired_growth.min(headroom).max(min_cap_growth);
            diag.message
                .reserve_exact(spare.saturating_add(grant_growth));
        }
        diag.message.push_str(separator);
        diag.message.push_str(extra);
        let cap_delta = diag.message.capacity().saturating_sub(cap_before);
        if cap_delta > 0 {
            let prio_idx = Self::diag_priority_index(diag);
            *tracked_cost = tracked_cost.saturating_add(cap_delta);
            self.priority_bytes[prio_idx] = self.priority_bytes[prio_idx].saturating_add(cap_delta);
            self.retained_bytes = self.retained_bytes.saturating_add(cap_delta);
            if self.retained_bytes > self.high_water_bytes {
                self.high_water_bytes = self.retained_bytes;
            }
        }
        true
    }

    fn diag_priority_index(diag: &CodeDiagnostic) -> usize {
        let sev_slot = match diag.severity {
            Severity::Note => 0,
            Severity::Warning => 1,
            Severity::Error => 2,
        };
        if diag.in_edited_files {
            3 + sev_slot
        } else {
            sev_slot
        }
    }

    #[cfg(test)]
    pub(crate) fn slot_backing_overhead() -> usize {
        // Minimum backing storage for one allocated slot (`slots` entry +
        // one priority-queue index entry).
        std::mem::size_of::<DiagSlot>().saturating_add(std::mem::size_of::<usize>())
    }

    #[cfg(test)]
    pub(crate) fn diag_slot_cost(diag: &CodeDiagnostic) -> usize {
        diag.approx_heap_bytes()
            .saturating_add(Self::slot_backing_overhead())
    }

    fn insert_slot(
        &mut self,
        diag: CodeDiagnostic,
        payload_cost: usize,
        prio_idx: usize,
        direct_reuse: Option<usize>,
    ) {
        if diag.severity == Severity::Error {
            self.live_error_diagnostics = self.live_error_diagnostics.saturating_add(1);
        }
        let pq_min_growth =
            if self.priority_queues[prio_idx].len() == self.priority_queues[prio_idx].capacity() {
                std::mem::size_of::<usize>()
            } else {
                0
            };
        let min_slot_unit = std::mem::size_of::<DiagSlot>()
            .saturating_add(std::mem::size_of::<usize>())
            .saturating_add(payload_cost.max(std::mem::size_of::<CodeDiagnostic>()));
        let slot_id = if let Some(reused) = direct_reuse {
            self.slots[reused] = DiagSlot::Occupied { diag, payload_cost };
            reused
        } else if let Some(reused) = self.free_head {
            let next_free = match self.slots[reused] {
                DiagSlot::Vacant { next_free } => next_free,
                DiagSlot::Occupied { .. } => None,
            };
            self.free_head = next_free;
            self.slots[reused] = DiagSlot::Occupied { diag, payload_cost };
            reused
        } else {
            let avail_for_slots = self
                .max_bytes
                .saturating_sub(self.retained_bytes)
                .saturating_sub(payload_cost)
                .saturating_sub(pq_min_growth);
            let slot_delta = reserve_vec_bounded(&mut self.slots, avail_for_slots, min_slot_unit);
            self.retained_bytes = self.retained_bytes.saturating_add(slot_delta);
            let id = self.slots.len();
            self.slots.push(DiagSlot::Occupied { diag, payload_cost });
            id
        };
        let avail_for_pq = self
            .max_bytes
            .saturating_sub(self.retained_bytes)
            .saturating_sub(payload_cost);
        let pq_delta = reserve_vec_bounded(
            &mut self.priority_queues[prio_idx],
            avail_for_pq,
            min_slot_unit,
        );
        self.priority_queues[prio_idx].push(slot_id);
        // Only the reclaimable payload cost enters `priority_bytes`; allocated vector capacity
        // stays charged in `retained_bytes` even while slots sit on the intrusive free list.
        self.priority_bytes[prio_idx] = self.priority_bytes[prio_idx].saturating_add(payload_cost);
        self.retained_bytes = self
            .retained_bytes
            .saturating_add(pq_delta)
            .saturating_add(payload_cost);
        if self.retained_bytes > self.high_water_bytes {
            self.high_water_bytes = self.retained_bytes;
        }
        self.live_diagnostics = self.live_diagnostics.saturating_add(1);
        self.last_diag_slot = Some(slot_id);
    }

    pub fn push_diagnostic(&mut self, mut diag: CodeDiagnostic) -> bool {
        if self.edited_files.contains(&diag.file) {
            diag.in_edited_files = true;
        }
        let payload_cost = diag.approx_heap_bytes();
        let incoming_idx = Self::diag_priority_index(&diag);
        let slot_min_growth =
            if self.free_head.is_none() && self.slots.len() == self.slots.capacity() {
                std::mem::size_of::<DiagSlot>()
            } else {
                0
            };
        let pq_min_growth = if self.priority_queues[incoming_idx].len()
            == self.priority_queues[incoming_idx].capacity()
        {
            std::mem::size_of::<usize>()
        } else {
            0
        };
        let min_direct_cost = payload_cost
            .saturating_add(slot_min_growth)
            .saturating_add(pq_min_growth);
        if self.retained_bytes.saturating_add(min_direct_cost) <= self.max_bytes {
            self.insert_slot(diag, payload_cost, incoming_idx, None);
            return true;
        }

        // O(1) precheck: evicting at least one lower-priority slot supplies a reusable slot
        // (zero `slots` growth and zero intrusive free-list allocation), so the replacement
        // needs only `payload_cost + pq_min_growth`. Even when `needed_after_reuse == 0`
        // (payload + pq fit, only a new slot would exceed the budget), evicting one lower-
        // priority diagnostic lets the higher-priority diagnostic reuse its slot and survive.
        let has_lower = self.priority_queues[..incoming_idx]
            .iter()
            .any(|q| !q.is_empty());
        let needed_after_reuse = self
            .retained_bytes
            .saturating_add(payload_cost)
            .saturating_add(pq_min_growth)
            .saturating_sub(self.max_bytes);
        let lower_available: usize = self.priority_bytes[..incoming_idx].iter().sum();
        if has_lower && lower_available >= needed_after_reuse {
            // O(1) amortized eviction: pop directly from the lowest-priority queues until we
            // have both a reusable slot AND `reclaimed >= needed_after_reuse`.
            let mut reclaimed = 0usize;
            let mut direct_reuse: Option<usize> = None;
            for p in 0..incoming_idx {
                while direct_reuse.is_none() || reclaimed < needed_after_reuse {
                    let Some(slot_id) = self.priority_queues[p].pop() else {
                        break;
                    };
                    self.eviction_scan_inspections =
                        self.eviction_scan_inspections.saturating_add(1);
                    let next_free = self.free_head;
                    let prev =
                        std::mem::replace(&mut self.slots[slot_id], DiagSlot::Vacant { next_free });
                    if let DiagSlot::Occupied {
                        diag: evicted,
                        payload_cost: evicted_payload,
                    } = prev
                    {
                        if direct_reuse.is_none() {
                            direct_reuse = Some(slot_id);
                        } else {
                            self.free_head = Some(slot_id);
                        }
                        self.priority_bytes[p] =
                            self.priority_bytes[p].saturating_sub(evicted_payload);
                        self.retained_bytes = self.retained_bytes.saturating_sub(evicted_payload);
                        self.live_diagnostics = self.live_diagnostics.saturating_sub(1);
                        self.dropped_diagnostics = self.dropped_diagnostics.saturating_add(1);
                        if evicted.severity == Severity::Error {
                            self.live_error_diagnostics =
                                self.live_error_diagnostics.saturating_sub(1);
                            self.dropped_error_diagnostics =
                                self.dropped_error_diagnostics.saturating_add(1);
                        }
                        if self.last_diag_slot == Some(slot_id) {
                            self.last_diag_slot = None;
                        }
                        reclaimed = reclaimed.saturating_add(evicted_payload);
                    } else {
                        self.slots[slot_id] = prev;
                    }
                }
                if direct_reuse.is_some() && reclaimed >= needed_after_reuse {
                    break;
                }
            }
            if direct_reuse.is_some() && reclaimed >= needed_after_reuse {
                self.insert_slot(diag, payload_cost, incoming_idx, direct_reuse);
                return true;
            }
        }

        self.dropped_diagnostics = self.dropped_diagnostics.saturating_add(1);
        if diag.severity == Severity::Error {
            self.dropped_error_diagnostics = self.dropped_error_diagnostics.saturating_add(1);
        }
        false
    }

    pub fn push_failure(&mut self, fail: TestFailure) -> bool {
        let payload_cost = fail.payload_heap_bytes();
        let vec_min_growth = if self.test_failures.len() == self.test_failures.capacity() {
            std::mem::size_of::<TestFailure>()
        } else {
            0
        };
        let min_needed = payload_cost.saturating_add(vec_min_growth);
        if self.retained_bytes.saturating_add(min_needed) > self.max_bytes {
            self.dropped_test_failures = self.dropped_test_failures.saturating_add(1);
            return false;
        }
        let avail_for_vec = self
            .max_bytes
            .saturating_sub(self.retained_bytes)
            .saturating_sub(payload_cost);
        let min_entry_bytes = std::mem::size_of::<TestFailure>().saturating_add(payload_cost);
        let vec_delta =
            reserve_vec_bounded(&mut self.test_failures, avail_for_vec, min_entry_bytes);
        let total_added = vec_delta.saturating_add(payload_cost);
        self.retained_bytes = self.retained_bytes.saturating_add(total_added);
        self.retained_failure_bytes = self.retained_failure_bytes.saturating_add(total_added);
        if self.retained_bytes > self.high_water_bytes {
            self.high_water_bytes = self.retained_bytes;
        }
        self.test_failures.push(fail);
        true
    }

    pub fn has_error_diagnostics(&self) -> bool {
        self.dropped_error_diagnostics > 0 || self.live_error_diagnostics > 0
    }

    pub fn has_any_errors(&self) -> bool {
        self.has_error_diagnostics()
            || self.dropped_test_failures > 0
            || !self.test_failures.is_empty()
    }
}

/// Safely extract a JSON object from tool output that may contain leading/trailing
/// log lines, without panicking on reversed, missing, or unmatched braces.
pub fn extract_json_object(raw: &str) -> Option<Value> {
    if let Ok(val) = serde_json::from_str::<Value>(raw) {
        if val.is_object() {
            return Some(val);
        }
    }
    let start = raw.find('{')?;
    let end = raw.rfind('}')?;
    if start > end {
        return None;
    }
    let slice = raw.get(start..=end)?;
    let val = serde_json::from_str::<Value>(slice).ok()?;
    val.is_object().then_some(val)
}

/// Supported explicit parser formats for `order-up check parse --format <FMT>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseFormat {
    CargoJson,
    CargoTest,
    Tsc,
    VitestJson,
    PyrightJson,
    Pytest,
    GoVet,
    GoTestJson,
}

impl ParseFormat {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "cargo" | "cargo-json" | "clippy" | "rust" => Some(Self::CargoJson),
            "cargo-test" | "nextest" | "rust-test" => Some(Self::CargoTest),
            "tsc" | "typescript" | "ts" => Some(Self::Tsc),
            "vitest" | "jest" | "vitest-json" | "jest-json" | "ts-test" => Some(Self::VitestJson),
            "pyright" | "pyright-json" | "python" => Some(Self::PyrightJson),
            "pytest" | "python-test" => Some(Self::Pytest),
            "go-vet" | "govet" | "go-build" | "go" => Some(Self::GoVet),
            "go-test" | "go-test-json" => Some(Self::GoTestJson),
            _ => None,
        }
    }

    pub fn ecosystem(self) -> Ecosystem {
        match self {
            Self::CargoJson | Self::CargoTest => Ecosystem::Rust,
            Self::Tsc | Self::VitestJson => Ecosystem::TypeScript,
            Self::PyrightJson | Self::Pytest => Ecosystem::Python,
            Self::GoVet | Self::GoTestJson => Ecosystem::Go,
        }
    }

    pub fn default_stage(self) -> Stage {
        match self {
            Self::CargoTest | Self::VitestJson | Self::Pytest | Self::GoTestJson => Stage::Test,
            Self::CargoJson | Self::Tsc | Self::PyrightJson | Self::GoVet => Stage::Compile,
        }
    }
}

/// Dispatch a captured tool output buffer into a bounded [`ParsedBucket`].
pub fn parse_by_format(
    format: ParseFormat,
    input: &str,
    repo_root: Option<&Path>,
    stage: Stage,
) -> ParsedBucket {
    let mut bucket = ParsedBucket::default();
    parse_by_format_into(format, input, repo_root, stage, &mut bucket);
    bucket
}

/// Dispatch a captured tool output buffer into an existing caller-configured [`ParsedBucket`].
pub fn parse_by_format_into(
    format: ParseFormat,
    input: &str,
    repo_root: Option<&Path>,
    stage: Stage,
    bucket: &mut ParsedBucket,
) {
    match format {
        ParseFormat::CargoJson => rust::parse_cargo_json_into(input, repo_root, stage, bucket),
        ParseFormat::CargoTest => rust::parse_rust_test_output_into(input, "", repo_root, bucket),
        ParseFormat::Tsc => typescript::parse_tsc_output_into(input, "", repo_root, stage, bucket),
        ParseFormat::VitestJson => typescript::parse_js_test_json_into(input, repo_root, bucket),
        ParseFormat::PyrightJson => {
            python::parse_pyright_json_into(input, repo_root, stage, bucket)
        }
        ParseFormat::Pytest => python::parse_pytest_output_into(input, "", repo_root, bucket),
        ParseFormat::GoVet => go::parse_go_vet_or_build_into(input, "", repo_root, stage, bucket),
        ParseFormat::GoTestJson => go::parse_go_test_json_into(input, repo_root, bucket),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturated_equal_priority_stream_rejects_in_constant_time_without_scanning() {
        let mut bucket = ParsedBucket::with_budget(2048);
        for i in 0..5_000u32 {
            bucket.push_diagnostic(CodeDiagnostic {
                file: "src/lib.rs".to_owned(),
                line: Some(i),
                col: Some(1),
                end_line: None,
                end_col: None,
                severity: Severity::Error,
                code: Some("E0308".to_owned()),
                message: format!("equal-priority error {i}"),
                suggested_fix: None,
                in_edited_files: false,
                stage: Stage::Compile,
            });
        }
        assert!(bucket.dropped_diagnostics > 4_900);
        assert_eq!(
            bucket.eviction_scan_inspections(),
            0,
            "saturated equal-priority rejections must skip linear candidate scans"
        );
    }

    #[test]
    fn successful_evictions_run_in_linear_total_inspections_across_full_bucket() {
        let sample_warn = CodeDiagnostic {
            file: "src/lib.rs".to_owned(),
            line: Some(1),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Warning,
            code: Some("W001".to_owned()),
            message: "warning payload text ".repeat(16),
            suggested_fix: None,
            in_edited_files: false,
            stage: Stage::Compile,
        };
        let unit_cost = ParsedBucket::diag_slot_cost(&sample_warn);
        let capacity = 64usize;
        // Budget covers 64 warnings plus exact `64 * size_of::<usize>()` headroom for the
        // error priority queue (`512 < unit_cost`), so every error must evict 1 warning and
        // reuse its slot with zero slot-vector reallocation.
        let budget = unit_cost * capacity + capacity * std::mem::size_of::<usize>();
        let mut bucket = ParsedBucket::with_budget(budget);

        for i in 0..capacity as u32 {
            let mut w = sample_warn.clone();
            w.line = Some(i);
            assert!(bucket.push_diagnostic(w));
        }
        assert_eq!(bucket.diagnostics_len(), capacity);
        let cap_before_replace = bucket.slots_capacity();
        assert_eq!(cap_before_replace, capacity);

        // Replace every warning one by one with an equal-sized error.
        for i in 0..capacity as u32 {
            let mut e = sample_warn.clone();
            e.severity = Severity::Error;
            e.line = Some(i);
            assert!(bucket.push_diagnostic(e));
        }
        assert_eq!(bucket.diagnostics_len(), capacity);
        assert_eq!(
            bucket.slots_len(),
            capacity,
            "vacant slots must be reused instead of appending new slots"
        );
        assert_eq!(
            bucket.slots_capacity(),
            cap_before_replace,
            "slot backing vector must not reallocate during equal-count replacements"
        );
        assert!(
            bucket.eviction_scan_inspections() <= capacity,
            "expected <= {capacity} O(1) pops, got {} inspections",
            bucket.eviction_scan_inspections()
        );
        let live_payload: usize = bucket
            .diagnostics_vec()
            .iter()
            .map(CodeDiagnostic::approx_heap_bytes)
            .sum();
        assert!(bucket.actual_backing_bytes() + live_payload <= budget);
    }

    #[test]
    fn many_to_one_replacement_keeps_slot_backing_plus_live_payload_within_budget() {
        let small_warn = CodeDiagnostic {
            file: "a.rs".to_owned(),
            line: Some(1),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Warning,
            code: None,
            message: "w".to_owned(),
            suggested_fix: None,
            in_edited_files: false,
            stage: Stage::Check,
        };
        let slot_overhead = ParsedBucket::slot_backing_overhead();
        let warn_unit = ParsedBucket::diag_slot_cost(&small_warn);
        let warn_count = 20usize;
        let budget = warn_unit * warn_count;

        let mut edited = BTreeSet::new();
        edited.insert("edited.rs".to_owned());
        let mut bucket = ParsedBucket::with_budget_and_edited_files(budget, edited);
        for i in 0..warn_count as u32 {
            let mut w = small_warn.clone();
            w.line = Some(i);
            assert!(bucket.push_diagnostic(w));
        }
        let allocated_backing = bucket.actual_backing_bytes();

        // An edited-file error whose payload alone exceeds `budget - allocated_backing` must NOT
        // be admitted by double-counting non-reclaimable vacant slot backing storage!
        let too_large = CodeDiagnostic {
            file: "edited.rs".to_owned(),
            line: Some(1),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Error,
            code: Some("E0001".to_owned()),
            message: "x".repeat(budget.saturating_sub(allocated_backing) + 64),
            suggested_fix: None,
            in_edited_files: true,
            stage: Stage::Check,
        };
        assert!(
            !bucket.push_diagnostic(too_large),
            "must reject payload that would exceed budget once retained slot backing is counted"
        );

        // An edited-file error whose payload fits alongside all allocated backing + 1 pq index IS admitted.
        let fits_payload_budget = budget
            .saturating_sub(allocated_backing)
            .saturating_sub(small_warn.approx_heap_bytes() + 64);
        let fitting = CodeDiagnostic {
            file: "edited.rs".to_owned(),
            line: Some(2),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Error,
            code: Some("E0002".to_owned()),
            message: "y".repeat(fits_payload_budget),
            suggested_fix: None,
            in_edited_files: true,
            stage: Stage::Check,
        };
        assert!(bucket.push_diagnostic(fitting));
        let live_payload: usize = bucket
            .diagnostics_vec()
            .iter()
            .map(CodeDiagnostic::approx_heap_bytes)
            .sum();
        let total_backing_plus_payload = bucket.actual_backing_bytes().saturating_add(live_payload);
        assert!(
            total_backing_plus_payload <= budget,
            "actual backing ({}) + live payload ({}) = {} exceeded budget {budget}",
            bucket.actual_backing_bytes(),
            live_payload,
            total_backing_plus_payload
        );
        assert!(bucket.high_water_bytes() <= budget);
        let _ = slot_overhead;
    }

    #[test]
    fn edited_file_error_evicts_downstream_warning_when_only_a_slot_is_needed() {
        let warn = CodeDiagnostic {
            file: "downstream.rs".to_owned(),
            line: Some(10),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Warning,
            code: Some("W001".to_owned()),
            message: "downstream warning".to_owned(),
            suggested_fix: None,
            in_edited_files: false,
            stage: Stage::Check,
        };
        let edited_err = CodeDiagnostic {
            file: "edited.rs".to_owned(),
            line: Some(20),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Error,
            code: Some("E001".to_owned()),
            message: "edited error".to_owned(),
            suggested_fix: None,
            in_edited_files: true,
            stage: Stage::Check,
        };
        // Fill the initial 4-slot capacity with 4 downstream warnings, leaving exact headroom
        // for `edited_err`'s payload + 1 pq index, but NOT for a 5th `DiagSlot`.
        // Direct insert fails (needs a 5th slot) while `needed_after_reuse == 0`. Evicting
        // one warning must still run so the edited-file error reuses its slot and survives.
        let warn_unit = ParsedBucket::diag_slot_cost(&warn);
        let budget = warn_unit * 4 + edited_err.approx_heap_bytes() + std::mem::size_of::<usize>();

        let mut edited = BTreeSet::new();
        edited.insert("edited.rs".to_owned());
        let mut bucket = ParsedBucket::with_budget_and_edited_files(budget, edited);
        for i in 0..4u32 {
            let mut w = warn.clone();
            w.line = Some(i);
            assert!(bucket.push_diagnostic(w));
        }
        assert_eq!(bucket.slots_len(), 4);
        assert_eq!(bucket.slots_capacity(), 4);
        // Push the edited-file error: remaining headroom covers `edited_err.approx_heap_bytes() + pq`
        // (`needed_after_reuse == 0`), but NOT a 5th `DiagSlot`.
        assert!(
            bucket.push_diagnostic(edited_err),
            "edited-file error must evict downstream warning when only a slot is needed"
        );
        let retained = bucket.diagnostics_vec();
        assert_eq!(retained.len(), 4);
        assert_eq!(bucket.slots_capacity(), 4);
        assert!(
            retained
                .iter()
                .any(|d| d.file == "edited.rs" && d.severity == Severity::Error),
            "edited-file error must survive via slot-only eviction"
        );
        let live_payload: usize = retained.iter().map(CodeDiagnostic::approx_heap_bytes).sum();
        assert!(bucket.actual_backing_bytes() + live_payload <= budget);
    }

    #[test]
    fn one_record_and_capacity_growth_boundaries_respect_actual_vector_capacities() {
        let sample = CodeDiagnostic {
            file: "src/lib.rs".to_owned(),
            line: Some(1),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Error,
            code: Some("E0308".to_owned()),
            message: "type mismatch".to_owned(),
            suggested_fix: None,
            in_edited_files: false,
            stage: Stage::Compile,
        };
        let unit = ParsedBucket::diag_slot_cost(&sample);

        // 1. Exact 1-record budget: actual vector capacities must be 1 (not default 4) so
        // actual allocated backing + payload stays <= budget.
        let mut one = ParsedBucket::with_budget(unit);
        assert!(one.push_diagnostic(sample.clone()));
        assert_eq!(one.slots_capacity(), 1);
        assert!(
            one.actual_backing_bytes() + sample.approx_heap_bytes() <= unit,
            "1-record bucket exceeded budget: backing={} payload={} budget={unit}",
            one.actual_backing_bytes(),
            sample.approx_heap_bytes()
        );
        assert!(!one.push_diagnostic(sample.clone()));

        // 2. 5-record budget (crossing the 4 -> 8 doubling boundary): 5th push must grow
        // capacity to exactly 5 (not 8) so actual backing + payload stays <= 5 * unit.
        let five_budget = unit * 5;
        let mut five = ParsedBucket::with_budget(five_budget);
        for i in 0..5u32 {
            let mut d = sample.clone();
            d.line = Some(i);
            assert!(five.push_diagnostic(d));
        }
        assert_eq!(five.slots_capacity(), 5);
        let live_payload: usize = five
            .diagnostics_vec()
            .iter()
            .map(CodeDiagnostic::approx_heap_bytes)
            .sum();
        assert!(
            five.actual_backing_bytes() + live_payload <= five_budget,
            "5-record boundary exceeded budget: backing={} payload={} budget={five_budget}",
            five.actual_backing_bytes(),
            live_payload
        );
        assert!(!five.push_diagnostic(sample));
    }

    #[test]
    fn test_failures_one_record_and_capacity_growth_boundaries_respect_actual_capacity() {
        let sample = TestFailure {
            suite: "tests/mod.rs".to_owned(),
            test: "test_case".to_owned(),
            file: Some("tests/mod.rs".to_owned()),
            line: Some(12),
            message: "assertion failed".to_owned(),
        };
        let unit = sample.approx_heap_bytes();

        // 1. Exact 1-record budget: `test_failures.capacity()` must be 1 (not default 4) so
        // allocated vector backing + string payloads stays strictly <= budget.
        let mut one = ParsedBucket::with_budget(unit);
        assert!(one.push_failure(sample.clone()));
        assert_eq!(one.test_failures.capacity(), 1);
        let one_actual = one
            .test_failures
            .capacity()
            .saturating_mul(std::mem::size_of::<TestFailure>())
            .saturating_add(sample.payload_heap_bytes());
        assert!(
            one_actual <= unit,
            "1-record test_failures exceeded budget: actual={one_actual} budget={unit}"
        );
        assert!(!one.push_failure(sample.clone()));

        // 2. 5-record budget (crossing the 4 -> 8 doubling boundary): 5th push must grow
        // `test_failures.capacity()` to exactly 5 (not 8).
        let five_budget = unit * 5;
        let mut five = ParsedBucket::with_budget(five_budget);
        for i in 0..5u32 {
            let mut f = sample.clone();
            f.line = Some(i);
            assert!(five.push_failure(f));
        }
        assert_eq!(five.test_failures.capacity(), 5);
        let live_payload: usize = five
            .test_failures
            .iter()
            .map(TestFailure::payload_heap_bytes)
            .sum();
        let five_actual = five
            .test_failures
            .capacity()
            .saturating_mul(std::mem::size_of::<TestFailure>())
            .saturating_add(live_payload);
        assert!(
            five_actual <= five_budget,
            "5-record test_failures exceeded budget: actual={five_actual} budget={five_budget}"
        );
        assert!(!five.push_failure(sample));
    }

    #[test]
    fn excess_string_capacity_and_tsc_continuation_growth_stay_within_budget() {
        // 1. Short TestFailure with 2048 bytes of pre-allocated String capacity must be
        // charged by capacity (not length) and rejected under a 512-byte budget.
        let make_oversized_fail = || {
            let mut oversized_msg = String::with_capacity(2048);
            oversized_msg.push_str("boom");
            TestFailure {
                suite: "t.rs".to_owned(),
                test: "t".to_owned(),
                file: Some("t.rs".to_owned()),
                line: Some(1),
                message: oversized_msg,
            }
        };
        let mut small_bucket = ParsedBucket::with_budget(512);
        assert!(
            !small_bucket.push_failure(make_oversized_fail()),
            "short failure with 2048-byte pre-allocated String capacity must not bypass 512B budget"
        );
        assert_eq!(small_bucket.test_failures.len(), 0);
        assert_eq!(small_bucket.dropped_test_failures, 1);

        // Under an exact budget covering struct + actual string capacities, it fits.
        let exact_fail = make_oversized_fail();
        let exact_fail_budget = exact_fail.approx_heap_bytes();
        let mut exact_bucket = ParsedBucket::with_budget(exact_fail_budget);
        assert!(exact_bucket.push_failure(exact_fail));
        let f = &exact_bucket.test_failures[0];
        let actual_fail_cap = exact_bucket
            .test_failures
            .capacity()
            .saturating_mul(std::mem::size_of::<TestFailure>())
            .saturating_add(f.suite.capacity())
            .saturating_add(f.test.capacity())
            .saturating_add(f.file.as_ref().map_or(0, String::capacity))
            .saturating_add(f.message.capacity());
        assert!(
            actual_fail_cap <= exact_fail_budget,
            "actual failure backing+capacity ({actual_fail_cap}) exceeded budget {exact_fail_budget}"
        );

        // 2. TSC continuation crossing a `String` capacity boundary under a tight budget:
        // initial message has exact len == cap == 16; appending 5 bytes crosses the capacity
        // boundary. With only 5 bytes of headroom, `reserve_exact` grows cap from 16 -> 21
        // (never doubling to 32!), and a further 1-byte append is rejected.
        let mut initial_msg = String::new();
        initial_msg.reserve_exact(16);
        initial_msg.push_str("0123456789abcdef");
        assert_eq!(initial_msg.len(), 16);
        assert_eq!(initial_msg.capacity(), 16);

        let diag = CodeDiagnostic {
            file: "src/app.ts".to_owned(),
            line: Some(1),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Error,
            code: Some("TS2322".to_owned()),
            message: initial_msg,
            suggested_fix: None,
            in_edited_files: false,
            stage: Stage::Compile,
        };
        let base_unit = ParsedBucket::diag_slot_cost(&diag);
        let budget = base_unit + 5;
        let mut bucket = ParsedBucket::with_budget(budget);
        assert!(bucket.push_diagnostic(diag));
        // Appending "; abc" (5 bytes) fits via `reserve_exact` without doubling to 32!
        assert!(bucket.append_last_diagnostic_message("; ", "abc"));
        // Next continuation has 0 remaining headroom and must be rejected cleanly.
        assert!(!bucket.append_last_diagnostic_message("; ", "x"));

        // Verify actual `String::capacity()` of the retained diagnostic (not `clone()`, which
        // shrinks to `len()`) + vector backing stays strictly <= budget.
        let mut live_string_cap = 0usize;
        for slot in &bucket.slots {
            if let DiagSlot::Occupied { diag, .. } = slot {
                assert_eq!(
                    diag.message.capacity(),
                    21,
                    "continuation must use exact capacity (21), not doubled capacity (32)"
                );
                live_string_cap = live_string_cap
                    .saturating_add(std::mem::size_of::<CodeDiagnostic>())
                    .saturating_add(diag.file.capacity())
                    .saturating_add(diag.code.as_ref().map_or(0, String::capacity))
                    .saturating_add(diag.message.capacity())
                    .saturating_add(diag.suggested_fix.as_ref().map_or(0, String::capacity));
            }
        }
        assert!(
            bucket.actual_backing_bytes() + live_string_cap <= budget,
            "actual backing ({}) + live string capacities ({}) exceeded budget {budget}",
            bucket.actual_backing_bytes(),
            live_string_cap
        );

        // 3. Geometric growth under a generous budget avoids quadratic copying across thousands
        // of short continuation lines (O(log N) capacity changes instead of O(N)).
        let mut big_bucket = ParsedBucket::with_budget(256 * 1024);
        assert!(big_bucket.push_diagnostic(CodeDiagnostic {
            file: "src/app.ts".to_owned(),
            line: Some(1),
            col: Some(1),
            end_line: None,
            end_col: None,
            severity: Severity::Error,
            code: Some("TS2322".to_owned()),
            message: "base".to_owned(),
            suggested_fix: None,
            in_edited_files: false,
            stage: Stage::Compile,
        }));
        let mut prev_cap = match &big_bucket.slots[0] {
            DiagSlot::Occupied { diag, .. } => diag.message.capacity(),
            DiagSlot::Vacant { .. } => unreachable!(),
        };
        let mut cap_changes = 0usize;
        for _ in 0..4_000 {
            assert!(big_bucket.append_last_diagnostic_message("; ", "line"));
            let cur_cap = match &big_bucket.slots[0] {
                DiagSlot::Occupied { diag, .. } => diag.message.capacity(),
                DiagSlot::Vacant { .. } => unreachable!(),
            };
            if cur_cap != prev_cap {
                cap_changes += 1;
                prev_cap = cur_cap;
            }
        }
        assert!(
            cap_changes <= 24,
            "4000 short continuation appends should grow geometrically (<= 24 reallocs), got {cap_changes}"
        );
    }
}
