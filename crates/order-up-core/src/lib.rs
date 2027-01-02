//! Pure domain models and derivation logic for order up.
//!
//! This crate has zero database or HTTP dependencies: it owns order up's
//! domain vocabulary (work orders, kinds, station types, runs, actors, config)
//! and pure projection functions that turn stored snapshots into the read models
//! consumed by the web UI, Paseo loopback API, and parity tests.

pub mod actor;
pub mod amendments;
pub mod assumptions;
pub mod autonomy;
pub mod builder;
pub mod capacity;
pub mod config;
pub mod delivery;
pub mod digest;
pub mod dreams;
pub mod error;
pub mod evals;
pub mod expediter;
pub mod external_feedback;
pub mod fleet_learning;
pub mod flow_map;
pub mod forge;
pub mod git_queue;
pub mod kinds;
pub mod land_queue;
pub mod lessons;
pub mod model;
pub mod needs_you;
pub mod nightly;
pub mod offers;
pub mod order_desk;
pub mod pr_advance;
pub mod provider_onboarding;
pub mod repair_events;
pub mod review_disputes;
pub mod review_recovery;
pub mod rounds;
pub mod runtime_trace;
pub mod sandbox;
pub mod scorers;
pub mod settings;
pub mod stations;
pub mod subscription;
pub mod test_health;
pub mod usage;
pub mod visual_qa;
pub mod workflow_proposals;
pub mod workstreams;

pub use actor::{permits, Actor, Decider};
pub use config::{
    normalize_host_alias, Limits, OrderUpConfig, ProjectRegistry, RuntimeMode, TargetProfile,
};
pub use error::{OrderUpError, Result};
pub use forge::{BranchRef, Forge, ForgeAuthority, ForgeRepo, PrRef, PrRoute, RepoPath};

use time::{format_description::FormatItem, macros::format_description, OffsetDateTime, UtcOffset};

const UTC_SECONDS_FORMAT: &[FormatItem<'static>] =
    format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]+00:00");

/// Formats an `OffsetDateTime` in Python's `datetime.isoformat(timespec='seconds')` UTC form
/// (`YYYY-MM-DDTHH:MM:SS+00:00`).
pub fn format_utc_seconds(dt: OffsetDateTime) -> String {
    dt.to_offset(UtcOffset::UTC)
        .format(UTC_SECONDS_FORMAT)
        .expect("UTC second-precision formatting never fails")
}

/// Strictly formats an [`OffsetDateTime`] as canonical UTC RFC 3339, preserving
/// full subsecond precision when non-zero (for example `2026-12-30T12:00:00.9Z`
/// or `2026-12-30T12:00:00Z`).
///
/// Uses checked UTC conversion and enforces canonical UTC years `0000..=9999`
/// so extreme dates or non-UTC offset conversions never panic.
pub fn try_format_utc_rfc3339(dt: OffsetDateTime) -> Option<String> {
    let utc = dt.checked_to_offset(UtcOffset::UTC)?;
    if !(0..=9999).contains(&utc.year()) {
        return None;
    }
    utc.format(&time::format_description::well_known::Rfc3339)
        .ok()
}

/// Strictly parses an RFC 3339 timestamp to UTC [`OffsetDateTime`], preserving
/// lossless nanosecond precision while rejecting leading/trailing whitespace,
/// non-`T`/`t` separators (such as `X` or space), leap seconds (`:60`), more
/// than 9 fractional digits (which would truncate lossily), and UTC year
/// conversions outside canonical `0000..=9999`.
pub fn parse_strict_rfc3339_utc(raw: &str) -> Option<OffsetDateTime> {
    let bytes = raw.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
        || !bytes[0..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
        || !bytes[11..13].iter().all(u8::is_ascii_digit)
        || !bytes[14..16].iter().all(u8::is_ascii_digit)
        || !bytes[17..19].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    // Reject leap seconds (`60`+) before delegation because `time` clamps them
    // lossily to `59.999999999`.
    if bytes[17] > b'5' {
        return None;
    }
    let tz_start = if bytes[19] == b'.' {
        let mut idx = 20;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
        let frac_len = idx - 20;
        if frac_len == 0 || frac_len > 9 || idx >= bytes.len() {
            return None;
        }
        idx
    } else {
        19
    };
    let tz = &bytes[tz_start..];
    match tz {
        [b'Z'] | [b'z'] => {}
        [b'+' | b'-', h1, h2, b':', m1, m2]
            if [h1, h2, m1, m2].into_iter().all(u8::is_ascii_digit) => {}
        _ => return None,
    }
    OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339)
        .ok()
        .and_then(|dt| dt.checked_to_offset(UtcOffset::UTC))
        .filter(|dt| (0..=9999).contains(&dt.year()))
}

/// Returns `true` iff `raw` is an exact 40-character ASCII hexadecimal Git SHA-1
/// object ID (rejecting empty strings, short SHAs, non-hex bytes, and whitespace).
pub fn is_valid_git_sha1(raw: &str) -> bool {
    raw.len() == 40 && raw.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Formats a Unix epoch timestamp (floating seconds) using floor truncation, matching
/// Python's `datetime.fromtimestamp(value, timezone.utc).isoformat(timespec='seconds')`.
pub fn format_epoch_seconds(epoch: f64) -> Option<String> {
    if !epoch.is_finite() {
        return None;
    }
    let secs = epoch.floor() as i64;
    let dt = OffsetDateTime::from_unix_timestamp(secs).ok()?;
    Some(format_utc_seconds(dt))
}

#[cfg(test)]
mod rfc3339_tests {
    use super::*;

    #[test]
    fn parse_strict_rfc3339_utc_preserves_subseconds_and_rejects_malformed() {
        let whole = parse_strict_rfc3339_utc("2026-12-30T10:00:00Z").unwrap();
        let frac = parse_strict_rfc3339_utc("2026-12-30T10:00:00.900Z").unwrap();
        assert!(frac > whole);
        assert_eq!(frac.nanosecond(), 900_000_000);
        assert_eq!(
            parse_strict_rfc3339_utc("2026-12-30t12:00:00.900+02:00"),
            Some(frac)
        );
        assert_eq!(
            parse_strict_rfc3339_utc("2026-12-30T10:00:00+00:00"),
            Some(whole)
        );

        for bad in [
            "",
            "not-a-timestamp",
            "2026-12-30 10:00:00Z",
            "2026-12-30X10:00:00Z",
            " 2026-12-30T10:00:00Z",
            "2026-12-30T10:00:00Z\n",
            "2026-12-30T10:00:00.Z",
            "2026-12-30T10:00:00.1234567891Z",
            "2016-12-31T23:59:60Z",
            "9999-12-31T23:59:59-01:00",
            "0000-01-01T00:00:00+01:00",
            "2026-02-30T10:00:00Z",
        ] {
            assert_eq!(
                parse_strict_rfc3339_utc(bad),
                None,
                "must reject malformed RFC 3339 timestamp {bad:?}"
            );
        }

        let fmt_whole = try_format_utc_rfc3339(whole).unwrap();
        assert_eq!(fmt_whole, "2026-12-30T10:00:00Z");
        assert_eq!(parse_strict_rfc3339_utc(&fmt_whole), Some(whole));

        let fmt_frac = try_format_utc_rfc3339(frac).unwrap();
        assert_eq!(fmt_frac, "2026-12-30T10:00:00.9Z");
        assert_eq!(parse_strict_rfc3339_utc(&fmt_frac), Some(frac));

        let with_offset = OffsetDateTime::new_in_offset(
            time::Date::from_calendar_date(2026, time::Month::December, 30).unwrap(),
            time::Time::from_hms_nano(12, 0, 0, 900_000_000).unwrap(),
            UtcOffset::from_hms(2, 0, 0).unwrap(),
        );
        assert_eq!(
            try_format_utc_rfc3339(with_offset).as_deref(),
            Some("2026-12-30T10:00:00.9Z")
        );

        let out_of_range = OffsetDateTime::new_in_offset(
            time::Date::from_calendar_date(9999, time::Month::December, 31).unwrap(),
            time::Time::from_hms(23, 59, 59).unwrap(),
            UtcOffset::from_hms(-1, 0, 0).unwrap(),
        );
        assert_eq!(try_format_utc_rfc3339(out_of_range), None);
    }

    #[test]
    fn is_valid_git_sha1_accepts_only_exact_40_ascii_hex_chars() {
        assert!(is_valid_git_sha1(&"a".repeat(40)));
        assert!(is_valid_git_sha1(
            "0123456789abcdefABCDEF0123456789abcdef01"
        ));
        for bad in [
            "",
            "abc",
            &"a".repeat(39),
            &"a".repeat(41),
            &"z".repeat(40),
            &format!(" {}", "a".repeat(39)),
            &format!("{} ", "a".repeat(39)),
        ] {
            assert!(!is_valid_git_sha1(bad), "should reject {bad:?}");
        }
    }
}
