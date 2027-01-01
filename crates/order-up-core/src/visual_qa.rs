//! Bounded, sanitized visual browser QA evidence types and validation helpers.
//!
//! Used across `order-up-verifier` (capture), `order-up-adapters` (control-record
//! verification), `order-up-db` (SQLite persistence & Paseo thread snapshots),
//! `order-up-server` (read-only image serving), and `order-up-controller` (PR
//! evidence and post-staging draft revert linking).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Maximum number of visual artifacts accepted per browser verification run.
pub const MAX_VISUAL_ARTIFACTS_PER_RUN: usize = 12;

/// Maximum number of visual keyframes accepted per declared browser criterion.
pub const MAX_VISUAL_KEYFRAMES_PER_CRITERION: usize = 3;

/// Maximum decoded byte size of a single visual artifact (64 KiB).
pub const MAX_VISUAL_ARTIFACT_BYTES: usize = 64 * 1024;

/// Maximum total decoded bytes across all visual artifacts in one run (384 KiB).
pub const MAX_VISUAL_TOTAL_BYTES: usize = 384 * 1024;

/// Control-record byte budget when visual browser evidence is attached (768 KiB).
pub const MAX_BROWSER_VISUAL_CONTROL_RECORD_BYTES: usize = 768 * 1024;

const PNG_MAGIC: &[u8; 8] = b"\x89PNG\r\n\x1a\n";
const JPEG_MAGIC: &[u8; 3] = b"\xff\xd8\xff";

/// Frame capture kind within a browser criterion execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VisualArtifactKind {
    Final,
    Failure,
    Keyframe,
}

impl VisualArtifactKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Final => "final",
            Self::Failure => "failure",
            Self::Keyframe => "keyframe",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "final" => Some(Self::Final),
            "failure" => Some(Self::Failure),
            "keyframe" => Some(Self::Keyframe),
            _ => None,
        }
    }
}

/// Criterion outcome associated with a captured visual frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VisualArtifactOutcome {
    Pass,
    Fail,
}

impl VisualArtifactOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "pass" => Some(Self::Pass),
            "fail" => Some(Self::Fail),
            _ => None,
        }
    }
}

/// Allowlisted raster image MIME types. Active formats (such as SVG/HTML) are forbidden.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum VisualArtifactMime {
    #[serde(rename = "image/jpeg")]
    Jpeg,
    #[serde(rename = "image/png")]
    Png,
}

impl VisualArtifactMime {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Jpeg => "image/jpeg",
            Self::Png => "image/png",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "image/jpeg" => Some(Self::Jpeg),
            "image/png" => Some(Self::Png),
            _ => None,
        }
    }

    pub fn extension(self) -> &'static str {
        match self {
            Self::Jpeg => "jpg",
            Self::Png => "png",
        }
    }
}

/// Wire payload emitted by `order-up-verifier` and validated by `order-up-adapters`.
/// Raw bytes are stripped into the `browser_visual_artifacts` table before storing
/// `verifier_results` JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowserVisualArtifactPayload {
    pub criterion: String,
    pub step: u32,
    pub kind: VisualArtifactKind,
    pub outcome: VisualArtifactOutcome,
    pub mime: VisualArtifactMime,
    pub sha256: String,
    pub byte_len: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    pub data_base64: String,
}

/// Sanitized metadata reference persisted in `verifier_results`, PR evidence,
/// Paseo run snapshots, and post-staging revert inputs. Contains zero local paths
/// and zero raw bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowserVisualArtifactRef {
    pub artifact_id: String,
    pub criterion: String,
    pub step: u32,
    pub kind: VisualArtifactKind,
    pub outcome: VisualArtifactOutcome,
    pub mime: VisualArtifactMime,
    pub sha256: String,
    pub byte_len: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
}

/// Compact summary attached to Paseo run snapshots (`RunThreadSnapshot`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowserVisualSummary {
    pub criterion_count: usize,
    pub passed_count: usize,
    pub failed_count: usize,
    pub artifact_count: usize,
    pub artifacts: Vec<BrowserVisualArtifactRef>,
}

/// Returns `true` when `id` matches the sanitized artifact identifier format `vis-<24 lowercase hex>`.
pub fn validate_visual_artifact_id(id: &str) -> bool {
    let Some(hex_part) = id.strip_prefix("vis-") else {
        return false;
    };
    hex_part.len() == 24
        && hex_part
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Returns `true` when `s` is a valid 64-character lowercase SHA-256 hex digest.
pub fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Returns `true` when `criterion` matches the browser criterion label grammar (`^[a-z][a-z0-9-]{0,31}$`).
pub fn is_valid_criterion_label(criterion: &str) -> bool {
    let bytes = criterion.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    if !bytes[0].is_ascii_lowercase() {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Computes a deterministic, sanitized artifact ID scoped to `(run_id, attempt, head, criterion, step, kind, sha256)`.
pub fn deterministic_visual_artifact_id(
    run_id: &str,
    attempt: i64,
    head: &str,
    criterion: &str,
    step: u32,
    kind: VisualArtifactKind,
    sha256: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"order-up:visual-artifact:v1:");
    hasher.update(run_id.as_bytes());
    hasher.update(b":");
    hasher.update(attempt.to_string().as_bytes());
    hasher.update(b":");
    hasher.update(head.as_bytes());
    hasher.update(b":");
    hasher.update(criterion.as_bytes());
    hasher.update(b":");
    hasher.update(step.to_string().as_bytes());
    hasher.update(b":");
    hasher.update(kind.as_str().as_bytes());
    hasher.update(b":");
    hasher.update(sha256.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("vis-{}", &digest[..24])
}

/// Builds a [`BrowserVisualSummary`] from sanitized artifact references.
pub fn summarize_visual_artifacts(
    artifacts: Vec<BrowserVisualArtifactRef>,
) -> Option<BrowserVisualSummary> {
    if artifacts.is_empty() {
        return None;
    }
    let mut by_criterion: BTreeMap<&str, VisualArtifactOutcome> = BTreeMap::new();
    for item in &artifacts {
        let entry = by_criterion
            .entry(item.criterion.as_str())
            .or_insert(item.outcome);
        if item.outcome == VisualArtifactOutcome::Fail {
            *entry = VisualArtifactOutcome::Fail;
        }
    }
    let criterion_count = by_criterion.len();
    let failed_count = by_criterion
        .values()
        .filter(|o| **o == VisualArtifactOutcome::Fail)
        .count();
    let passed_count = criterion_count.saturating_sub(failed_count);
    let artifact_count = artifacts.len();
    Some(BrowserVisualSummary {
        criterion_count,
        passed_count,
        failed_count,
        artifact_count,
        artifacts,
    })
}

/// Encodes raw bytes as standard RFC 4648 base64 with `=` padding.
pub fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = ((b0 as u32) << 16) | ((b1 as u32) << 8) | (b2 as u32);
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Strictly decodes RFC 4648 standard base64 (rejecting whitespace, invalid
/// characters, malformed padding, non-canonical trailing bits, and payloads
/// exceeding `max_decoded_bytes`).
pub fn decode_base64_bounded(
    input: &str,
    max_decoded_bytes: usize,
) -> std::result::Result<Vec<u8>, String> {
    let bytes = input.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return Err("invalid base64 length".to_owned());
    }
    let pad = if bytes.ends_with(b"==") {
        2
    } else if bytes.ends_with(b"=") {
        1
    } else {
        0
    };
    let expected_len = (bytes.len() / 4) * 3 - pad;
    if expected_len == 0 || expected_len > max_decoded_bytes {
        return Err(format!(
            "decoded visual artifact size {expected_len} exceeds limit {max_decoded_bytes}"
        ));
    }

    let decode_char = |b: u8| -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };

    let mut out = Vec::with_capacity(expected_len);
    let total_chunks = bytes.len() / 4;
    for (idx, chunk) in bytes.chunks_exact(4).enumerate() {
        let is_last = idx + 1 == total_chunks;
        let v0 = decode_char(chunk[0]).ok_or_else(|| "invalid base64 character".to_owned())?;
        let v1 = decode_char(chunk[1]).ok_or_else(|| "invalid base64 character".to_owned())?;
        if is_last && chunk[2] == b'=' && chunk[3] == b'=' {
            if (v1 & 0x0f) != 0 {
                return Err("non-canonical base64 padding bits".to_owned());
            }
            out.push((v0 << 2) | (v1 >> 4));
        } else if is_last && chunk[3] == b'=' {
            let v2 = decode_char(chunk[2]).ok_or_else(|| "invalid base64 character".to_owned())?;
            if (v2 & 0x03) != 0 {
                return Err("non-canonical base64 padding bits".to_owned());
            }
            out.push((v0 << 2) | (v1 >> 4));
            out.push((v1 << 4) | (v2 >> 2));
        } else {
            let v2 = decode_char(chunk[2]).ok_or_else(|| "invalid base64 character".to_owned())?;
            let v3 = decode_char(chunk[3]).ok_or_else(|| "invalid base64 character".to_owned())?;
            out.push((v0 << 2) | (v1 >> 4));
            out.push((v1 << 4) | (v2 >> 2));
            out.push((v2 << 6) | v3);
        }
    }
    Ok(out)
}

/// Validates PNG or JPEG magic bytes and extracts `(width, height)` when available.
pub fn validate_raster_magic_and_dimensions(
    mime: VisualArtifactMime,
    bytes: &[u8],
) -> std::result::Result<(Option<u32>, Option<u32>), String> {
    match mime {
        VisualArtifactMime::Png => {
            if bytes.len() < 24 || &bytes[..8] != PNG_MAGIC {
                return Err("invalid PNG signature".to_owned());
            }
            if &bytes[12..16] != b"IHDR" {
                return Err("PNG missing IHDR header".to_owned());
            }
            let width = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
            let height = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
            if width == 0 || height == 0 || width > 16_384 || height > 16_384 {
                return Err("invalid PNG dimensions".to_owned());
            }
            Ok((Some(width), Some(height)))
        }
        VisualArtifactMime::Jpeg => {
            if bytes.len() < 4 || &bytes[..3] != JPEG_MAGIC {
                return Err("invalid JPEG signature".to_owned());
            }
            let (w, h) = parse_jpeg_dimensions(bytes);
            if w.is_none() || h.is_none() {
                return Err("JPEG missing valid SOF dimensions".to_owned());
            }
            Ok((w, h))
        }
    }
}

fn parse_jpeg_dimensions(bytes: &[u8]) -> (Option<u32>, Option<u32>) {
    let mut i = 2usize;
    while i + 4 <= bytes.len() {
        if bytes[i] != 0xff {
            break;
        }
        while i < bytes.len() && bytes[i] == 0xff {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let marker = bytes[i];
        i += 1;
        if marker == 0xd9 || marker == 0xda {
            break;
        }
        if (0xd0..=0xd8).contains(&marker) || marker == 0x01 {
            continue;
        }
        if i + 2 > bytes.len() {
            break;
        }
        let seg_len = u16::from_be_bytes([bytes[i], bytes[i + 1]]) as usize;
        if seg_len < 2 || i + seg_len > bytes.len() {
            break;
        }
        if matches!(
            marker,
            0xc0 | 0xc1
                | 0xc2
                | 0xc3
                | 0xc5
                | 0xc6
                | 0xc7
                | 0xc9
                | 0xca
                | 0xcb
                | 0xcd
                | 0xce
                | 0xcf
        ) && seg_len >= 7
        {
            let height = u16::from_be_bytes([bytes[i + 3], bytes[i + 4]]) as u32;
            let width = u16::from_be_bytes([bytes[i + 5], bytes[i + 6]]) as u32;
            if width > 0 && height > 0 && width <= 16_384 && height <= 16_384 {
                return (Some(width), Some(height));
            }
        }
        i += seg_len;
    }
    (None, None)
}

/// Validates a full set of visual browser artifact payloads emitted by the verifier
/// against the declared criteria map (`criterion -> max_steps`), returning decoded
/// image bytes aligned 1:1 with `artifacts`.
pub fn validate_visual_payloads(
    artifacts: &[BrowserVisualArtifactPayload],
    declared_criteria: &BTreeMap<String, i64>,
) -> std::result::Result<Vec<Vec<u8>>, String> {
    if artifacts.len() > MAX_VISUAL_ARTIFACTS_PER_RUN {
        return Err(format!(
            "too many visual artifacts ({} > {MAX_VISUAL_ARTIFACTS_PER_RUN})",
            artifacts.len()
        ));
    }
    let mut per_criterion: BTreeMap<&str, usize> = BTreeMap::new();
    let mut seen_keys: BTreeSet<(&str, u32, VisualArtifactKind)> = BTreeSet::new();
    let mut total_bytes: usize = 0;
    let mut decoded_all = Vec::with_capacity(artifacts.len());

    for item in artifacts {
        if !is_valid_criterion_label(&item.criterion) {
            return Err(format!(
                "invalid visual criterion label `{}`",
                item.criterion
            ));
        }
        let Some(&max_steps) = declared_criteria.get(&item.criterion) else {
            return Err(format!("undeclared visual criterion `{}`", item.criterion));
        };
        if item.step == 0 || (item.step as i64) > max_steps {
            return Err(format!(
                "visual artifact step {} out of bounds (1..={max_steps}) for criterion `{}`",
                item.step, item.criterion
            ));
        }
        let count = per_criterion.entry(item.criterion.as_str()).or_insert(0);
        *count += 1;
        if *count > MAX_VISUAL_KEYFRAMES_PER_CRITERION {
            return Err(format!(
                "too many visual artifacts for criterion `{}`",
                item.criterion
            ));
        }
        if !seen_keys.insert((item.criterion.as_str(), item.step, item.kind)) {
            return Err(format!(
                "duplicate visual artifact ({}, step {}, {})",
                item.criterion,
                item.step,
                item.kind.as_str()
            ));
        }
        if !is_valid_sha256_hex(&item.sha256) {
            return Err("invalid visual artifact sha256".to_owned());
        }
        let bytes = decode_base64_bounded(&item.data_base64, MAX_VISUAL_ARTIFACT_BYTES)?;
        if bytes.len() != item.byte_len as usize {
            return Err(format!(
                "visual artifact byte_len mismatch (claimed {}, decoded {})",
                item.byte_len,
                bytes.len()
            ));
        }
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > MAX_VISUAL_TOTAL_BYTES {
            return Err(format!(
                "total visual artifact bytes {total_bytes} exceeds limit {MAX_VISUAL_TOTAL_BYTES}"
            ));
        }
        let actual_sha = hex::encode(Sha256::digest(&bytes));
        if actual_sha != item.sha256 {
            return Err("visual artifact sha256 mismatch".to_owned());
        }
        let (parsed_w, parsed_h) = validate_raster_magic_and_dimensions(item.mime, &bytes)?;
        if let (Some(claimed_w), Some(actual_w)) = (item.width, parsed_w) {
            if claimed_w != actual_w {
                return Err("visual artifact width mismatch".to_owned());
            }
        }
        if let (Some(claimed_h), Some(actual_h)) = (item.height, parsed_h) {
            if claimed_h != actual_h {
                return Err("visual artifact height mismatch".to_owned());
            }
        }
        decoded_all.push(bytes);
    }

    Ok(decoded_all)
}

/// Builds a validated [`BrowserVisualArtifactPayload`] from raw raster bytes.
pub fn build_visual_payload(
    criterion: String,
    step: u32,
    kind: VisualArtifactKind,
    outcome: VisualArtifactOutcome,
    mime: VisualArtifactMime,
    bytes: &[u8],
) -> std::result::Result<BrowserVisualArtifactPayload, String> {
    if !is_valid_criterion_label(&criterion) {
        return Err(format!("invalid visual criterion label `{criterion}`"));
    }
    if step == 0 {
        return Err("visual artifact step must be >= 1".to_owned());
    }
    if matches!(
        (kind, outcome),
        (VisualArtifactKind::Failure, VisualArtifactOutcome::Pass)
            | (VisualArtifactKind::Final, VisualArtifactOutcome::Fail)
    ) {
        return Err(format!(
            "contradictory visual artifact kind `{}` for outcome `{}`",
            kind.as_str(),
            outcome.as_str()
        ));
    }
    if bytes.is_empty() || bytes.len() > MAX_VISUAL_ARTIFACT_BYTES {
        return Err(format!(
            "visual artifact bytes {} out of bounds (1..={MAX_VISUAL_ARTIFACT_BYTES})",
            bytes.len()
        ));
    }
    let (width, height) = validate_raster_magic_and_dimensions(mime, bytes)?;
    let sha256 = hex::encode(Sha256::digest(bytes));
    Ok(BrowserVisualArtifactPayload {
        criterion,
        step,
        kind,
        outcome,
        mime,
        sha256,
        byte_len: bytes.len() as u32,
        width,
        height,
        data_base64: encode_base64(bytes),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_png_1x1() -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(PNG_MAGIC);
        // IHDR length = 13
        bytes.extend_from_slice(&13u32.to_be_bytes());
        bytes.extend_from_slice(b"IHDR");
        bytes.extend_from_slice(&1u32.to_be_bytes()); // width
        bytes.extend_from_slice(&2u32.to_be_bytes()); // height
        bytes.extend_from_slice(&[8, 2, 0, 0, 0]);
        bytes.extend_from_slice(&0u32.to_be_bytes()); // dummy CRC for header parse
        bytes
    }

    fn minimal_jpeg_16x9() -> Vec<u8> {
        vec![
            0xff, 0xd8, // SOI
            0xff, 0xc0, 0x00, 0x0b, // SOF0, len=11
            0x08, // precision
            0x00, 0x09, // height=9
            0x00, 0x10, // width=16
            0x01, 0x01, 0x11, 0x00, // 1 component
            0xff, 0xd9, // EOI
        ]
    }

    #[test]
    fn base64_round_trips_and_rejects_malformed_or_non_canonical() {
        for raw in [
            b"a".as_slice(),
            b"ab".as_slice(),
            b"abc".as_slice(),
            b"hello world!".as_slice(),
            &minimal_png_1x1(),
            &minimal_jpeg_16x9(),
        ] {
            let encoded = encode_base64(raw);
            let decoded = decode_base64_bounded(&encoded, 1024).unwrap();
            assert_eq!(decoded, raw);
        }
        assert!(decode_base64_bounded("", 1024).is_err());
        assert!(decode_base64_bounded("abc", 1024).is_err());
        // Non-canonical trailing bit: "AB==" has low 4 bits of 'B' (1) non-zero.
        assert!(decode_base64_bounded("AB==", 1024).is_err());
        assert!(decode_base64_bounded("YW Jj", 1024).is_err());
    }

    #[test]
    fn validates_png_and_jpeg_magic_dimensions_and_rejects_svg() {
        let png = minimal_png_1x1();
        assert_eq!(
            validate_raster_magic_and_dimensions(VisualArtifactMime::Png, &png).unwrap(),
            (Some(1), Some(2))
        );
        let jpg = minimal_jpeg_16x9();
        assert_eq!(
            validate_raster_magic_and_dimensions(VisualArtifactMime::Jpeg, &jpg).unwrap(),
            (Some(16), Some(9))
        );
        assert!(
            validate_raster_magic_and_dimensions(VisualArtifactMime::Png, b"<svg></svg>").is_err()
        );
        assert!(
            validate_raster_magic_and_dimensions(VisualArtifactMime::Jpeg, b"<svg></svg>").is_err()
        );
        // Headerless JPEG prefix without SOF dimensions must be rejected.
        assert!(validate_raster_magic_and_dimensions(
            VisualArtifactMime::Jpeg,
            &[0xff, 0xd8, 0xff, 0xd9]
        )
        .is_err());
    }

    #[test]
    fn validates_payloads_against_declared_criteria_and_enforces_integrity() {
        let jpg = minimal_jpeg_16x9();
        let payload = build_visual_payload(
            "checkout-flow".to_owned(),
            2,
            VisualArtifactKind::Final,
            VisualArtifactOutcome::Pass,
            VisualArtifactMime::Jpeg,
            &jpg,
        )
        .unwrap();
        assert_eq!(payload.width, Some(16));
        assert_eq!(payload.height, Some(9));

        let mut criteria = BTreeMap::new();
        criteria.insert("checkout-flow".to_owned(), 3);
        let decoded = validate_visual_payloads(std::slice::from_ref(&payload), &criteria).unwrap();
        assert_eq!(decoded, vec![jpg]);

        // Undeclared criterion rejected.
        let mut bad_crit = payload.clone();
        bad_crit.criterion = "unknown".to_owned();
        assert!(validate_visual_payloads(&[bad_crit], &criteria).is_err());

        // Out-of-range steps (0 or > max_steps) rejected.
        let mut zero_step = payload.clone();
        zero_step.step = 0;
        assert!(validate_visual_payloads(&[zero_step], &criteria).is_err());

        let mut bad_step = payload.clone();
        bad_step.step = 4;
        assert!(validate_visual_payloads(&[bad_step], &criteria).is_err());

        // Tampered sha256 rejected.
        let mut bad_sha = payload.clone();
        bad_sha.sha256 = "0".repeat(64);
        assert!(validate_visual_payloads(&[bad_sha], &criteria).is_err());

        // Duplicate (criterion, step, kind) rejected.
        assert!(validate_visual_payloads(&[payload.clone(), payload], &criteria).is_err());

        // Constructor parity: rejects step == 0 and contradictory (kind, outcome) pairs.
        assert!(build_visual_payload(
            "checkout-flow".to_owned(),
            0,
            VisualArtifactKind::Final,
            VisualArtifactOutcome::Pass,
            VisualArtifactMime::Jpeg,
            &minimal_jpeg_16x9(),
        )
        .is_err());
        assert!(build_visual_payload(
            "checkout-flow".to_owned(),
            1,
            VisualArtifactKind::Failure,
            VisualArtifactOutcome::Pass,
            VisualArtifactMime::Jpeg,
            &minimal_jpeg_16x9(),
        )
        .is_err());
        assert!(build_visual_payload(
            "checkout-flow".to_owned(),
            1,
            VisualArtifactKind::Final,
            VisualArtifactOutcome::Fail,
            VisualArtifactMime::Jpeg,
            &minimal_jpeg_16x9(),
        )
        .is_err());
    }

    #[test]
    fn artifact_id_is_deterministic_and_sanitized() {
        let id = deterministic_visual_artifact_id(
            "run-1",
            1,
            &"a".repeat(40),
            "home-page",
            2,
            VisualArtifactKind::Final,
            &"b".repeat(64),
        );
        assert!(validate_visual_artifact_id(&id));
        assert!(!validate_visual_artifact_id("../etc/passwd"));
        assert!(!validate_visual_artifact_id("vis-UPPERCASE000000000000000"));
    }
}
