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
pub mod rounds;
pub mod runtime_trace;
pub mod sandbox;
pub mod scorers;
pub mod settings;
pub mod stations;
pub mod subscription;
pub mod test_health;
pub mod usage;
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

/// Strictly parses an RFC 3339 timestamp to UTC [`OffsetDateTime`], preserving
/// full subsecond precision while rejecting leading/trailing whitespace,
/// non-RFC3339 separator bytes (such as `X` or space), and out-of-range UTC
/// year conversions outside canonical `0000..=9999`.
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
        || !matches!(bytes[19], b'.' | b'Z' | b'z' | b'+' | b'-')
    {
        return None;
    }
    OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339)
        .ok()
        .and_then(|dt| dt.checked_to_offset(UtcOffset::UTC))
        .filter(|dt| (0..=9999).contains(&dt.year()))
}

#[cfg(test)]
mod rfc3339_tests {
    use super::*;

    #[test]
    fn parse_strict_rfc3339_utc_preserves_subseconds_and_rejects_malformed() {
        let whole = parse_strict_rfc3339_utc("2026-12-30T11:00:00Z").unwrap();
        let frac = parse_strict_rfc3339_utc("2026-12-30T11:00:00.500Z").unwrap();
        assert!(frac > whole);
        assert_eq!(frac.nanosecond(), 500_000_000);
        assert_eq!(
            parse_strict_rfc3339_utc("2026-12-30t13:00:00.500+02:00"),
            Some(frac)
        );
        assert_eq!(parse_strict_rfc3339_utc("2026-12-30X11:00:00Z"), None);
        assert_eq!(parse_strict_rfc3339_utc(" 2026-12-30T11:00:00Z"), None);
        assert_eq!(parse_strict_rfc3339_utc("2026-12-30T11:00:00Z\n"), None);
        assert_eq!(parse_strict_rfc3339_utc("9999-12-31T23:59:59-01:00"), None);
        assert_eq!(parse_strict_rfc3339_utc("0000-01-01T00:00:00+01:00"), None);

        let formatted_whole = try_format_utc_rfc3339(whole).unwrap();
        assert_eq!(parse_strict_rfc3339_utc(&formatted_whole), Some(whole));
        let formatted_frac = try_format_utc_rfc3339(frac).unwrap();
        assert!(formatted_frac.contains('.'));
        assert_eq!(parse_strict_rfc3339_utc(&formatted_frac), Some(frac));

        // Non-UTC offsets round-trip cleanly to canonical UTC with subsecond precision.
        let with_plus_offset = OffsetDateTime::new_in_offset(
            time::Date::from_calendar_date(2026, time::Month::December, 30).unwrap(),
            time::Time::from_hms_nano(13, 0, 0, 500_000_000).unwrap(),
            UtcOffset::from_hms(2, 0, 0).unwrap(),
        );
        let formatted_offset = try_format_utc_rfc3339(with_plus_offset).unwrap();
        assert_eq!(parse_strict_rfc3339_utc(&formatted_offset), Some(frac));

        // Valid canonical UTC year boundaries (`0000` and `9999`) succeed.
        let min_ok = OffsetDateTime::new_in_offset(
            time::Date::from_calendar_date(0, time::Month::January, 1).unwrap(),
            time::Time::from_hms(1, 0, 0).unwrap(),
            UtcOffset::from_hms(1, 0, 0).unwrap(),
        );
        let min_fmt = try_format_utc_rfc3339(min_ok).unwrap();
        assert_eq!(
            parse_strict_rfc3339_utc(&min_fmt),
            Some(min_ok.to_offset(UtcOffset::UTC))
        );
        let max_ok = OffsetDateTime::new_in_offset(
            time::Date::from_calendar_date(9999, time::Month::December, 31).unwrap(),
            time::Time::from_hms_nano(22, 59, 59, 999_999_999).unwrap(),
            UtcOffset::from_hms(-1, 0, 0).unwrap(),
        );
        let max_fmt = try_format_utc_rfc3339(max_ok).unwrap();
        assert_eq!(
            parse_strict_rfc3339_utc(&max_fmt),
            Some(max_ok.to_offset(UtcOffset::UTC))
        );

        // Out-of-range offset conversions and negative UTC years return `None`
        // without panicking.
        let overflow_9999 = OffsetDateTime::new_in_offset(
            time::Date::from_calendar_date(9999, time::Month::December, 31).unwrap(),
            time::Time::from_hms(23, 59, 59).unwrap(),
            UtcOffset::from_hms(-1, 0, 0).unwrap(),
        );
        assert_eq!(try_format_utc_rfc3339(overflow_9999), None);
        let underflow_0000 = OffsetDateTime::new_in_offset(
            time::Date::from_calendar_date(0, time::Month::January, 1).unwrap(),
            time::Time::from_hms(0, 0, 0).unwrap(),
            UtcOffset::from_hms(1, 0, 0).unwrap(),
        );
        assert_eq!(try_format_utc_rfc3339(underflow_0000), None);
        let negative_year = OffsetDateTime::new_in_offset(
            time::Date::from_calendar_date(-1, time::Month::December, 31).unwrap(),
            time::Time::from_hms(23, 59, 59).unwrap(),
            UtcOffset::UTC,
        );
        assert_eq!(try_format_utc_rfc3339(negative_year), None);
    }
}
