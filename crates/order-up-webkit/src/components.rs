//! Reusable Maud UI components for order up's read-only and operator views.

use std::borrow::Cow;

use maud::{html, Markup, Render};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// Andon visual severity matching order up's shop-floor signals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    Moving,
    Decision,
    Stopped,
    Done,
    Waiting,
    Idle,
}

impl Tone {
    pub fn from_state(state: &str) -> Self {
        match state {
            "moving" | "active" | "running" | "coding" | "verifying" | "review" => Self::Moving,
            "decision" | "needs_call" | "ready" | "publication_attention" | "skipped" => {
                Self::Decision
            }
            "stopped" | "failed" | "needs_you" | "interrupted" | "stopping" | "error" => {
                Self::Stopped
            }
            "done" | "merged" | "passed" | "succeeded" | "closed" | "live" => Self::Done,
            "waiting" | "pending" | "queued" | "shaping" | "open" => Self::Waiting,
            _ => Self::Idle,
        }
    }

    pub fn css_class(self) -> &'static str {
        match self {
            Self::Moving => "moving",
            Self::Decision => "decision",
            Self::Stopped => "stopped",
            Self::Done => "done",
            Self::Waiting => "waiting",
            Self::Idle => "idle",
        }
    }

    pub fn chip_css_class(self) -> &'static str {
        match self {
            Self::Moving => "chip moving",
            Self::Decision => "chip decision",
            Self::Stopped => "chip stopped",
            Self::Done => "chip done",
            Self::Waiting => "chip waiting",
            Self::Idle => "chip idle",
        }
    }

    pub fn symbol(self) -> &'static str {
        match self {
            Self::Moving => "▶",
            Self::Decision => "!",
            Self::Stopped => "■",
            Self::Done => "✓",
            Self::Waiting => "▽",
            Self::Idle => "·",
        }
    }
}

/// Andon signal chip carrying symbol + label + color so meaning never relies on color alone.
pub fn signal_chip(tone: Tone, label: &str) -> Markup {
    html! {
        span class=(tone.chip_css_class()) {
            (tone.symbol()) " " (label)
        }
    }
}

/// Human-readable label for raw stage/state identifiers.
pub fn human_stage_label(stage: &str) -> &str {
    match stage {
        "needs_you" => "needs your call",
        "publication_attention" => "PR attention",
        "verification_queued" => "verify queued",
        "in_progress" => "in progress",
        other => other,
    }
}

/// Compact stage or status badge derived from a raw stage/state string.
pub fn stage_badge(stage: &str) -> Markup {
    let tone = Tone::from_state(stage);
    signal_chip(tone, human_stage_label(stage))
}

/// Navigation breadcrumb trail for detail views (`/orders/{id}`, `/runs/{id}`, `/workstreams/{ref}`).
pub fn breadcrumbs(items: &[(&str, Option<&str>)]) -> Markup {
    html! {
        nav class="breadcrumbs" aria-label="Breadcrumb" {
            @for (idx, (label, href)) in items.iter().enumerate() {
                @if idx > 0 {
                    span class="crumb-sep" aria-hidden="true" { "/" }
                }
                @if let Some(url) = href {
                    a href=(url) { (label) }
                } @else {
                    span class="crumb-current" aria-current="page" { (label) }
                }
            }
        }
    }
}

/// Monospace reference pill (e.g. `LAB-88`, order ID, short SHA).
pub fn ref_badge(text: &str) -> Markup {
    html! { span class="ref-badge mono" { (text) } }
}

/// KPI item rendered in [`stat_strip`].
pub struct StatItem<'a> {
    pub label: &'a str,
    pub value: Cow<'a, str>,
    pub sub: Option<Cow<'a, str>>,
    pub class: &'a str,
}

struct StatClass<'a>(&'a str);

impl Render for StatClass<'_> {
    fn render_to(&self, buffer: &mut String) {
        buffer.push_str("stat");
        if !self.0.is_empty() {
            buffer.push(' ');
            self.0.render_to(buffer);
        }
    }
}

/// Responsive KPI strip for page summaries.
pub fn stat_strip(items: &[StatItem<'_>]) -> Markup {
    html! {
        div class="stats" {
            @for item in items {
                div class=(StatClass(item.class)) {
                    div class="stat-label" { (item.label) }
                    div class="stat-value" { (item.value) }
                    @if let Some(sub) = &item.sub {
                        div class="stat-sub" { (sub) }
                    }
                }
            }
        }
    }
}

/// Dashed empty state panel.
pub fn empty_state(title: &str, detail: &str) -> Markup {
    html! {
        div class="empty-box" {
            strong { (title) }
            span { (detail) }
        }
    }
}

/// Error panel rendered inside the page shell for 404 / 503 responses.
pub fn error_panel(status_code: u16, heading: &str, detail: &str) -> Markup {
    html! {
        div class="banner bad" {
            h1 class="error-title" { (status_code) " · " (heading) }
            p class="muted" { (detail) }
        }
    }
}

/// Sanitizes an external GitHub PR URL before rendering a link (rejects non-https/non-github URLs).
pub fn pr_link(url: &str) -> Markup {
    if let Some(rest) = url.strip_prefix("https://github.com/") {
        let mut parts = rest.split("/pull/");
        let first = parts.next().unwrap_or(rest);
        html! {
            a href=(url) target="_blank" rel="noopener noreferrer" {
                (first)
                @for part in parts {
                    " #" (part)
                }
                " ↗"
            }
        }
    } else {
        html! { span class="mono muted" { (url) } }
    }
}

/// Builds a Paseo agent thread link preferring the working HTTPS URL (works in laptop browsers,
/// PWAs, and mobile Universal Links) with an optional quiet `app` (`paseo://`) deep link beside it.
pub fn paseo_agent_link(
    paseo_url: Option<&str>,
    server_id: Option<&str>,
    agent_id: &str,
    label: &str,
) -> Option<Markup> {
    let server = server_id?.trim();
    let agent = agent_id.trim();
    if server.is_empty()
        || agent.is_empty()
        || server == "."
        || server == ".."
        || agent == "."
        || agent == ".."
    {
        return None;
    }
    let valid_seg = |s: &str| {
        s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    if !valid_seg(server) || !valid_seg(agent) {
        return None;
    }
    let app_href = format!("paseo://h/{server}/agent/{agent}");
    let web_href = paseo_url
        .map(|raw| raw.trim_end_matches('/'))
        .filter(|base| base.starts_with("https://") || base.starts_with("http://"))
        .map(|base| format!("{base}/h/{server}/agent/{agent}"));
    Some(html! {
        span class="paseo-links" {
            @if let Some(web) = web_href {
                a class="paseo-app-link" href=(web) data-paseo-app=(app_href) target="_blank" rel="noopener noreferrer" title="Open thread in Paseo app (falls back to web/PWA)" { (label) " ↗" }
                a class="paseo-web-link" href=(web) target="_blank" rel="noopener noreferrer" title="Open directly in Paseo web/PWA" { "web" }
            } @else {
                a class="paseo-app-link" href=(app_href) title="Open in native Paseo app" { (label) " ↗" }
            }
        }
    })
}

/// Formats an ISO-8601/RFC-3339 timestamp relative to `now` (e.g. `just now`, `14m ago`, `3h ago`).
pub fn relative_age(stamp: &str, now: OffsetDateTime) -> Cow<'_, str> {
    let trimmed = stamp.trim();
    if trimmed.is_empty() {
        return Cow::Borrowed("—");
    }
    let Ok(parsed) = OffsetDateTime::parse(trimmed, &Rfc3339) else {
        return Cow::Borrowed(trimmed);
    };
    let secs = (now - parsed).whole_seconds();
    format_elapsed_secs(secs)
}

/// Formats an elapsed duration in seconds cleanly for humans.
pub fn format_elapsed_secs(secs: i64) -> Cow<'static, str> {
    if secs < 0 {
        return Cow::Borrowed("in the future");
    }
    if secs < 45 {
        return Cow::Borrowed("just now");
    }
    let mins = secs / 60;
    if mins < 60 {
        return Cow::Owned(format!("{mins}m ago"));
    }
    let hours = mins / 60;
    if hours < 48 {
        return Cow::Owned(format!("{hours}h ago"));
    }
    let days = hours / 24;
    Cow::Owned(format!("{days}d ago"))
}

/// Formats a UTC timestamp (`HH:MM:SS UTC`) for live refresh banners.
pub fn format_utc_clock(now: OffsetDateTime) -> String {
    format!(
        "{:02}:{:02}:{:02} UTC",
        now.hour(),
        now.minute(),
        now.second()
    )
}

/// Formats an RFC-3339 observed timestamp consistently as `HH:MM:SS UTC` (falling back
/// to the trimmed input if unparseable).
pub fn format_observed_clock(stamp: &str) -> Cow<'_, str> {
    let trimmed = stamp.trim();
    if trimmed.is_empty() {
        return Cow::Borrowed("—");
    }
    match OffsetDateTime::parse(trimmed, &Rfc3339) {
        Ok(parsed) => Cow::Owned(format_utc_clock(parsed.to_offset(time::UtcOffset::UTC))),
        Err(_) => Cow::Borrowed(trimmed),
    }
}

/// Formats an RFC-3339 timestamp with calendar month/day (`MM-DD HH:MM UTC`) so
/// multi-day logbook timelines never confuse a 19-minute step across a 24h boundary.
pub fn format_short_utc(stamp: &str) -> Cow<'_, str> {
    let trimmed = stamp.trim();
    if trimmed.is_empty() {
        return Cow::Borrowed("—");
    }
    match OffsetDateTime::parse(trimmed, &Rfc3339) {
        Ok(parsed) => {
            let utc = parsed.to_offset(time::UtcOffset::UTC);
            Cow::Owned(format!(
                "{:02}-{:02} {:02}:{:02} UTC",
                u8::from(utc.month()),
                utc.day(),
                utc.hour(),
                utc.minute()
            ))
        }
        Err(_) => Cow::Borrowed(trimmed),
    }
}

/// Shortens long identifiers / git SHAs cleanly without splitting UTF-8 boundaries.
pub fn short_id(value: &str, max_chars: usize) -> Cow<'_, str> {
    match value.char_indices().nth(max_chars) {
        None => Cow::Borrowed(value),
        Some((cut, _)) => {
            let mut out = String::with_capacity(cut + '…'.len_utf8());
            out.push_str(&value[..cut]);
            out.push('…');
            Cow::Owned(out)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tone_mapping_classes_symbols_and_badges_cover_all_states() {
        let cases = [
            ("moving", Tone::Moving, "moving", "▶"),
            ("running", Tone::Moving, "moving", "▶"),
            ("ready", Tone::Decision, "decision", "!"),
            ("needs_you", Tone::Stopped, "stopped", "■"),
            ("failed", Tone::Stopped, "stopped", "■"),
            ("merged", Tone::Done, "done", "✓"),
            ("queued", Tone::Waiting, "waiting", "▽"),
            ("unknown_state", Tone::Idle, "idle", "·"),
        ];
        for (raw, expected_tone, expected_cls, expected_sym) in cases {
            let tone = Tone::from_state(raw);
            assert_eq!(tone, expected_tone, "state={raw}");
            assert_eq!(tone.css_class(), expected_cls);
            assert_eq!(tone.symbol(), expected_sym);
        }
        assert_eq!(human_stage_label("needs_you"), "needs your call");
        assert_eq!(human_stage_label("publication_attention"), "PR attention");
        assert_eq!(human_stage_label("verification_queued"), "verify queued");
        assert_eq!(human_stage_label("in_progress"), "in progress");
        assert_eq!(human_stage_label("coding"), "coding");

        let chip = signal_chip(Tone::Moving, "coding").into_string();
        assert!(chip.contains("chip moving") && chip.contains("▶ coding"));
        let badge = stage_badge("needs_you").into_string();
        assert!(badge.contains("chip stopped") && badge.contains("needs your call"));

        let crumbs = breadcrumbs(&[("Orders", Some("/")), ("LAB-1", None)]).into_string();
        assert!(crumbs.contains(r#"href="/""#) && crumbs.contains("LAB-1"));
        assert!(ref_badge("LAB-9").into_string().contains("LAB-9"));

        let stats = stat_strip(&[StatItem {
            label: "Active",
            value: "3".into(),
            sub: Some("moving".into()),
            class: "warn",
        }])
        .into_string();
        assert!(
            stats.contains("Active") && stats.contains("moving") && stats.contains("stat warn")
        );
        assert!(empty_state("Clear", "Nothing queued")
            .into_string()
            .contains("Nothing queued"));
        assert!(error_panel(503, "Unavailable", "DB busy")
            .into_string()
            .contains("503 · Unavailable"));
    }

    #[test]
    fn paseo_agent_link_enforces_every_segment_guard_independently() {
        let base = Some("https://paseo.example.test");
        assert!(paseo_agent_link(base, Some("srv1"), "agent1", "Open").is_some());
        // Each invalid segment condition must be rejected independently (kills || -> && mutants).
        assert!(paseo_agent_link(base, Some(""), "agent1", "Open").is_none());
        assert!(paseo_agent_link(base, Some("srv1"), "", "Open").is_none());
        assert!(paseo_agent_link(base, Some("."), "agent1", "Open").is_none());
        assert!(paseo_agent_link(base, Some(".."), "agent1", "Open").is_none());
        assert!(paseo_agent_link(base, Some("srv1"), ".", "Open").is_none());
        assert!(paseo_agent_link(base, Some("srv1"), "..", "Open").is_none());
        assert!(paseo_agent_link(base, Some("bad/srv"), "agent1", "Open").is_none());
        assert!(paseo_agent_link(base, Some("srv1"), "bad/agent", "Open").is_none());
    }

    #[test]
    fn time_and_short_id_boundaries_hold() {
        assert_eq!(format_elapsed_secs(-1), "in the future");
        assert_eq!(format_elapsed_secs(0), "just now");
        assert_eq!(format_elapsed_secs(44), "just now");
        assert_eq!(format_elapsed_secs(45), "0m ago");
        assert_eq!(format_elapsed_secs(59 * 60), "59m ago");
        assert_eq!(format_elapsed_secs(60 * 60), "1h ago");
        assert_eq!(format_elapsed_secs(47 * 3600), "47h ago");
        assert_eq!(format_elapsed_secs(48 * 3600), "2d ago");

        let dt = time::macros::datetime!(2026-12-10 04:05:06 UTC);
        assert_eq!(format_utc_clock(dt), "04:05:06 UTC");
        assert_eq!(
            format_observed_clock("2026-12-10T04:05:06Z"),
            "04:05:06 UTC"
        );
        assert_eq!(format_observed_clock(""), "—");
        assert_eq!(format_short_utc("2026-12-10T04:05:06Z"), "12-10 04:05 UTC");
        assert_eq!(format_short_utc(""), "—");

        assert_eq!(short_id("abc", 3), "abc");
        assert!(matches!(short_id("abc", 3), Cow::Borrowed("abc")));
        assert_eq!(short_id("abcd", 3), "abc…");
        assert_eq!(short_id("éééé", 3), "ééé…");
        assert!(matches!(format_elapsed_secs(10), Cow::Borrowed("just now")));
        assert_eq!(Tone::Moving.chip_css_class(), "chip moving");
        assert_eq!(Tone::Idle.chip_css_class(), "chip idle");

        let plain_stat = stat_strip(&[StatItem {
            label: "Idle",
            value: Cow::Borrowed("0"),
            sub: None,
            class: "",
        }])
        .into_string();
        assert!(plain_stat.contains(r#"<div class="stat">"#), "{plain_stat}");
        assert!(pr_link("https://github.com/org/repo/pull/42")
            .into_string()
            .contains("org/repo #42 ↗"));
    }
}
