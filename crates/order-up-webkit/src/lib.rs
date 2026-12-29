//! Shared Maud presentation kit for order up's web UI.
//!
//! Holds the page shell, navigation chrome, `HX-Request` detection, strict security headers,
//! embedded CSS, and pinned `htmx-4.0.0.min.js`. Carries zero database or application state.

pub mod components;

use axum::http::HeaderMap;
use maud::{html, Markup, DOCTYPE};
use sha2::{Digest, Sha256};

/// Pinned htmx 4.0.0 release (identical SHA-256 to `order-up-board` and Demo).
pub const HTMX_JS: &[u8] = include_bytes!("../assets/htmx/htmx-4.0.0.min.js");
/// Strict-CSP real-time SSE updater script (enhances htmx polling with instant EventSource pushes).
pub const TIMELINE_JS: &[u8] = include_bytes!("../assets/repository-timeline.js");
pub const TIMELINE_CSS: &[u8] = include_bytes!("../assets/repository-timeline.css");
pub const LIVE_SSE_JS: &[u8] = include_bytes!("../assets/live-sse.js");
/// Unified order up light/dark stylesheet.
pub const ORDER_UP_CSS: &[u8] = include_bytes!("../assets/order-up.css");

pub const HTMX_URL: &str = "/assets/htmx-4.0.0.min.js";
pub const LIVE_SSE_URL: &str = "/assets/live-sse.js";
pub const ORDER_UP_CSS_URL: &str = "/assets/order-up.css";
pub const BOARD_CSS_URL: &str = "/assets/board.css";

/// htmx 4.0.0 settings: no injected styles, allow 4xx/5xx error alerts to retarget #write-feedback, no history mutation.
pub const HTMX_CONFIG: &str = r#"{"includeIndicatorCSS":false,"noSwap":[204,304],"history":false}"#;

/// Strict same-origin CSP for Phase 1 read-only mode: no inline scripts, no inline styles,
/// no HTTP(S) framing (only `paseo:` native app protocol launch), no form submissions.
pub const CSP: &str =
    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; \
     img-src 'self'; frame-src paseo:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

/// Strict same-origin CSP when `--read-write` mode is enabled: permits same-origin form
/// submissions and `paseo:` native app protocol launch while still blocking inline scripts/styles.
pub const CSP_READ_WRITE: &str =
    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; \
     img-src 'self'; frame-src paseo:; base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

/// Top-level sections in order up's unified web UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NavItem {
    Orders,
    Calls,
    Flow,
    Workstreams,
    Signals,
    Builder,
    Evals,
    Health,
    Providers,
}

impl NavItem {
    pub fn href(self) -> &'static str {
        match self {
            Self::Orders => "/",
            Self::Calls => "/calls",
            Self::Flow => "/flow",
            Self::Workstreams => "/workstreams",
            Self::Signals => "/signals",
            Self::Builder => "/builder/",
            Self::Evals => "/evals",
            Self::Health => "/health",
            Self::Providers => "/providers",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Orders => "Orders",
            Self::Calls => "Calls",
            Self::Flow => "Flow",
            Self::Workstreams => "Workstreams",
            Self::Signals => "Signals",
            Self::Builder => "Builder",
            Self::Evals => "Evals",
            Self::Health => "Health",
            Self::Providers => "Providers",
        }
    }

    /// Primary top-bar section that owns this page.
    pub fn primary(self) -> Self {
        match self {
            Self::Workstreams => Self::Flow,
            Self::Signals | Self::Evals | Self::Providers => Self::Health,
            other => other,
        }
    }

    /// Label shown in a section's secondary rail.
    pub fn sub_label(self) -> &'static str {
        match self {
            Self::Health => "Overview",
            other => other.label(),
        }
    }

    /// Eyebrow label for a section's secondary rail.
    pub fn sub_rail_eyebrow(self) -> Option<&'static str> {
        match self.primary() {
            Self::Flow => Some("Brigade"),
            Self::Health => Some("Kitchen"),
            _ => None,
        }
    }

    /// Contextual sub-navigation items for sections with drill-down views.
    pub fn sub_nav(self) -> &'static [Self] {
        match self.primary() {
            Self::Flow => &[Self::Flow, Self::Workstreams],
            Self::Health => &[Self::Health, Self::Signals, Self::Evals, Self::Providers],
            _ => &[],
        }
    }
}

/// Lightweight live badge counts rendered in the top navigation bar.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NavCounts {
    pub needs_call: usize,
    pub active_runs: usize,
    pub signals: usize,
    pub builder_running: usize,
    pub builder_waiting: usize,
    pub builder_blocked: bool,
    pub builder_errors: usize,
}

/// Returns `true` when the request carries `HX-Request: true` (an htmx partial swap).
pub fn is_hx_request(headers: &HeaderMap) -> bool {
    headers
        .get("HX-Request")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// Extra stylesheets to include in the document `<head>` (e.g. `/assets/board.css` on `/builder/`).
pub struct ShellOptions<'a> {
    pub title: &'a str,
    pub active: Option<NavItem>,
    pub counts: &'a NavCounts,
    pub paseo_url: Option<&'a str>,
    pub extra_stylesheets: &'a [&'a str],
    pub read_only: bool,
}

/// Minimal architectural cloche / pass-bell SVG brand emblem (strict CSP safe).
pub fn brand_emblem() -> Markup {
    html! {
        svg class="brand-emblem" viewBox="0 0 20 20" width="20" height="20" aria-hidden="true" role="presentation" {
            circle class="cloche-knob" cx="10" cy="4.2" r="1.4" {}
            path class="cloche-dome" d="M 2.5 14 A 7.5 7.5 0 0 1 17.5 14 Z" {}
            path class="cloche-glint" d="M 5.6 11.4 A 4.8 4.8 0 0 1 9 8.2" {}
            line class="cloche-platter" x1="1" y1="14.6" x2="19" y2="14.6" {}
            line class="cloche-foot" x1="5" y1="17.1" x2="15" y2="17.1" {}
        }
    }
}

/// Renders the live brand Andon status badge (`#brand-status`).
pub fn render_brand_status(counts: &NavCounts, oob: bool) -> Markup {
    let oob_attr = oob.then_some("outerHTML");
    html! {
        @if counts.needs_call > 0 || counts.builder_errors > 0 {
            a id="brand-status" class="brand-tag bad" href=(if counts.needs_call > 0 { "/calls" } else { "/builder/" }) title="Order needs attention or line stopped" hx-swap-oob=[oob_attr] {
                "■ "
                @if counts.needs_call == 1 {
                    "1 needs attention"
                } @else if counts.needs_call > 1 {
                    (counts.needs_call) " need attention"
                } @else {
                    (counts.builder_errors) " stopped"
                }
            }
        } @else if counts.signals > 0 || counts.builder_blocked {
            a id="brand-status" class="brand-tag warn" href=(if counts.builder_blocked { "/builder/" } else { "/signals" }) title="Attention needed on the ticket rail or line" hx-swap-oob=[oob_attr] {
                @if counts.builder_blocked {
                    "▽ Rail held"
                } @else {
                    "! " (counts.signals)
                    @if counts.signals == 1 { " signal" } @else { " signals" }
                }
            }
        } @else {
            span id="brand-status" class="brand-tag ok" title="All stations nominal" hx-swap-oob=[oob_attr] { "● Service nominal" }
        }
    }
}

/// Renders the focused 5-tab primary navigation bar (`#primary-nav`) with live Andon counts.
pub fn render_primary_nav(active: Option<NavItem>, counts: &NavCounts, oob: bool) -> Markup {
    let nav_items = [
        NavItem::Orders,
        NavItem::Calls,
        NavItem::Flow,
        NavItem::Builder,
        NavItem::Health,
    ];
    let active_primary = active.map(NavItem::primary);
    let oob_attr = oob.then_some("outerHTML");
    html! {
        nav id="primary-nav" class="nav" aria-label="Primary" hx-swap-oob=[oob_attr] {
            @for item in nav_items {
                @let is_active = active_primary == Some(item);
                a href=(item.href()) class=(if is_active { "active" } else { "" }) aria-current=[is_active.then_some("page")] {
                    (item.label())
                    @match item {
                        NavItem::Calls if counts.needs_call > 0 => {
                            span class="nav-pill bad" title="Orders waiting on your call" { (counts.needs_call) }
                        }
                        NavItem::Health if counts.signals > 0 => {
                            span class="nav-pill warn" title="Active operational signals" { (counts.signals) }
                        }
                        NavItem::Builder if counts.builder_running + counts.builder_waiting > 0 => {
                            @let b_cls = if counts.builder_errors > 0 {
                                "nav-pill bad"
                            } else if counts.builder_blocked {
                                "nav-pill warn"
                            } else {
                                "nav-pill accent"
                            };
                            @let b_title = format!(
                                "{} verifying, {} waiting",
                                counts.builder_running,
                                counts.builder_waiting
                            );
                            span class=(b_cls) title=(b_title) {
                                (counts.builder_running)
                                @if counts.builder_waiting > 0 {
                                    "+" (counts.builder_waiting)
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

/// Renders the contextual secondary rail (`#sub-nav`) for sections with drill-down views.
pub fn render_sub_nav(active: Option<NavItem>, counts: &NavCounts, oob: bool) -> Markup {
    let Some(current) = active else {
        return html! {};
    };
    let items = current.sub_nav();
    if items.is_empty() {
        return html! {};
    }
    let oob_attr = oob.then_some("outerHTML");
    html! {
        div id="sub-nav" class="subnav" hx-swap-oob=[oob_attr] {
            nav class="subnav-inner" aria-label="Section" {
                @if let Some(eyebrow) = current.sub_rail_eyebrow() {
                    span class="subnav-eyebrow" { (eyebrow) }
                }
                @for &item in items {
                    @let is_active = active == Some(item);
                    a href=(item.href()) class=(if is_active { "active" } else { "" }) aria-current=[is_active.then_some("page")] {
                        (item.sub_label())
                        @if item == NavItem::Signals && counts.signals > 0 {
                            span class="nav-pill warn" title="Active operational signals" { (counts.signals) }
                        }
                    }
                }
            }
        }
    }
}

/// Renders out-of-band topbar updates so htmx fragment polls keep header counts & lamps fresh.
pub fn topbar_oob(active: Option<NavItem>, counts: &NavCounts) -> Markup {
    html! {
        (render_brand_status(counts, true))
        (render_primary_nav(active, counts, true))
        (render_sub_nav(active, counts, true))
    }
}

/// Renders the full HTML5 page shell wrapping `content`.
pub fn page_shell(opts: &ShellOptions<'_>, content: Markup) -> Markup {
    let safe_web_url = opts
        .paseo_url
        .filter(|u| u.starts_with("https://") || u.starts_with("http://"));
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                meta name="htmx-config" content=(HTMX_CONFIG);
                title { (opts.title) " · order up" }
                link rel="stylesheet" href=(ORDER_UP_CSS_URL);
                @for css in opts.extra_stylesheets {
                    link rel="stylesheet" href=(css);
                }
                script src=(HTMX_URL) defer {}
                script src=(LIVE_SSE_URL) defer {}
                link rel="stylesheet" href="/assets/repository-timeline.css";
                script src="/assets/repository-timeline.js" defer {}
            }
            body {
                a class="skip-link" href="#main" { "Skip to main content" }
                header class="topbar" {
                    div class="topbar-inner" {
                        div class="brand-group" {
                            a class="brand" href="/" {
                                (brand_emblem())
                                span class="brand-wordmark" { "order up" }
                            }
                            (render_brand_status(opts.counts, false))
                            @if opts.read_only {
                                span class="brand-tag" { "Read-only" }
                            }
                        }
                        (render_primary_nav(opts.active, opts.counts, false))
                        div class="topbar-right" {
                            span class="paseo-cta-group" {
                                @if let Some(url) = safe_web_url {
                                    a class="paseo-cta" href=(url) data-paseo-app="paseo://" target="_blank" rel="noopener noreferrer" title="Open Paseo app (falls back to Paseo web/PWA)" {
                                        "Open Paseo ↗"
                                    }
                                    a class="paseo-web-cta" href=(url) target="_blank" rel="noopener noreferrer" title="Open Paseo directly in browser/PWA" {
                                        "web"
                                    }
                                } @else {
                                    a class="paseo-cta" href="paseo://" title="Open in native Paseo app" {
                                        "Open Paseo ↗"
                                    }
                                }
                            }
                        }
                    }
                    (render_sub_nav(opts.active, opts.counts, false))
                }
                main id="main" class="shell-main" tabindex="-1" {
                    (content)
                }
                footer class="shell-footer" {
                    @if opts.read_only {
                        span { "order up · read-only" }
                        span { "Start with --read-write to enable controls" }
                    } @else {
                        span { "order up · controller active" }
                        a href="/metrics" { "Metrics" }
                    }
                }
            }
        }
    }
}

/// Computes a 32-byte SHA-256 digest of arbitrary bytes for SSE diff-gating.
pub fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Stream-hashes an HTML fragment plus its out-of-band topbar update into a
/// 32-byte SHA-256 digest while masking `HH:MM:SS` clock digits in-place
/// (matching `00:00:00` substitution with zero intermediate allocations).
pub fn hash_clock_masked_fragment(html: &str, oob: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    update_clock_masked(&mut hasher, html.as_bytes());
    hasher.update(b"\x1f");
    hasher.update(oob.as_bytes());
    hasher.finalize().into()
}

/// Combines a precomputed 32-byte fragment fingerprint with its out-of-band
/// topbar HTML into a single 32-byte SHA-256 digest without allocating.
pub fn combine_fragment_digest(fragment_fp: &[u8; 32], oob: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(fragment_fp);
    hasher.update(b"\x1f");
    hasher.update(oob.as_bytes());
    hasher.finalize().into()
}

fn update_clock_masked(hasher: &mut Sha256, bytes: &[u8]) {
    let mut chunk_start = 0usize;
    let mut i = 0usize;
    while i + 8 <= bytes.len() {
        if bytes[i].is_ascii_digit()
            && bytes[i + 1].is_ascii_digit()
            && bytes[i + 2] == b':'
            && bytes[i + 3].is_ascii_digit()
            && bytes[i + 4].is_ascii_digit()
            && bytes[i + 5] == b':'
            && bytes[i + 6].is_ascii_digit()
            && bytes[i + 7].is_ascii_digit()
        {
            if i > chunk_start {
                hasher.update(&bytes[chunk_start..i]);
            }
            hasher.update(b"00:00:00");
            i += 8;
            chunk_start = i;
        } else {
            i += 1;
        }
    }
    if chunk_start < bytes.len() {
        hasher.update(&bytes[chunk_start..]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn htmx_asset_matches_pinned_sha256() {
        let digest = hex::encode(Sha256::digest(HTMX_JS));
        assert_eq!(
            digest,
            "e484d9171a9db30a39c8f16e3d709d4137f3211c659f8e6125816635033d593f"
        );
    }

    #[test]
    fn detects_hx_request_header() {
        let mut headers = HeaderMap::new();
        assert!(!is_hx_request(&headers));
        headers.insert("HX-Request", HeaderValue::from_static("false"));
        assert!(!is_hx_request(&headers));
        headers.insert("HX-Request", HeaderValue::from_static("true"));
        assert!(is_hx_request(&headers));
    }

    #[test]
    fn page_shell_escapes_title_and_renders_badges() {
        let counts = NavCounts {
            needs_call: 2,
            active_runs: 3,
            signals: 1,
            builder_running: 1,
            builder_waiting: 4,
            builder_blocked: false,
            builder_errors: 0,
        };
        let html = page_shell(
            &ShellOptions {
                title: "<script>alert(1)</script>",
                active: Some(NavItem::Orders),
                counts: &counts,
                paseo_url: Some("https://paseo.lab.example"),
                extra_stylesheets: &[],
                read_only: true,
            },
            html! { p { "hello" } },
        )
        .into_string();
        assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(!html.contains("<script>alert(1)</script>"));
        assert!(!html.contains("style="), "strict CSP forbids inline styles");
        assert!(html.contains(r#"class="brand-emblem""#));
        assert!(html.contains("2 need attention"));
        assert!(html.contains(HTMX_URL));
        assert!(html.contains("Open Paseo ↗"));
        assert!(html.contains("1+4"));
    }

    #[test]
    fn relative_age_and_pr_sanitization() {
        let now = time::macros::datetime!(2026-12-09 18:00:00 UTC);
        assert_eq!(
            components::relative_age("2026-12-09T17:59:30Z", now),
            "just now"
        );
        assert_eq!(
            components::relative_age("2026-12-09T17:45:00Z", now),
            "15m ago"
        );
        assert_eq!(
            components::relative_age("2026-12-09T14:00:00Z", now),
            "4h ago"
        );
        assert_eq!(
            components::relative_age("2026-12-06T18:00:00Z", now),
            "3d ago"
        );

        let good =
            components::pr_link("https://github.com/example/order-up/pull/131").into_string();
        assert!(good.contains("<a href=\"https://github.com/example/order-up/pull/131\""));
        let bad = components::pr_link("javascript:alert(1)").into_string();
        assert!(!bad.contains("<a "));

        let app_link = components::paseo_agent_link(
            Some("https://paseo.lab.example"),
            Some("srv_1"),
            "agent-42",
            "Open in Paseo",
        )
        .unwrap()
        .into_string();
        assert!(app_link.contains(r#"data-paseo-app="paseo://h/srv_1/agent/agent-42""#));
        assert!(app_link.contains(r#"href="https://paseo.lab.example/h/srv_1/agent/agent-42""#));
        assert!(components::paseo_agent_link(
            Some("https://paseo.lab.example"),
            Some(".."),
            "agent-42",
            "Open"
        )
        .is_none());
    }

    #[test]
    fn focused_five_tab_primary_nav_and_contextual_subnav() {
        let counts = NavCounts {
            signals: 3,
            ..NavCounts::default()
        };
        let orders_html = page_shell(
            &ShellOptions {
                title: "Orders",
                active: Some(NavItem::Orders),
                counts: &counts,
                paseo_url: None,
                extra_stylesheets: &[],
                read_only: true,
            },
            html! {},
        )
        .into_string();
        assert!(!orders_html.contains(r#"id="sub-nav""#));
        assert!(orders_html.contains(r#"href="/health""#));
        assert!(!orders_html.contains(r#"href="/evals""#));

        let signals_html = page_shell(
            &ShellOptions {
                title: "Signals",
                active: Some(NavItem::Signals),
                counts: &counts,
                paseo_url: None,
                extra_stylesheets: &[],
                read_only: true,
            },
            html! {},
        )
        .into_string();
        assert!(signals_html.contains(r#"href="/health" class="active""#));
        assert!(signals_html.contains(r#"id="sub-nav""#));
        assert!(signals_html.contains("Overview"));
        assert!(signals_html.contains(r#"href="/signals" class="active""#));
        assert!(signals_html.contains(r#"href="/evals""#));
        assert!(signals_html.contains(r#"href="/providers""#));

        let workstreams_html = page_shell(
            &ShellOptions {
                title: "Workstreams",
                active: Some(NavItem::Workstreams),
                counts: &counts,
                paseo_url: None,
                extra_stylesheets: &[],
                read_only: true,
            },
            html! {},
        )
        .into_string();
        assert!(workstreams_html.contains(r#"href="/flow" class="active""#));
        assert!(workstreams_html.contains(r#"id="sub-nav""#));
        assert!(workstreams_html.contains(r#"href="/workstreams" class="active""#));
    }

    #[test]
    fn clock_masked_fragment_hash_matches_reference_clock_stripping() {
        fn strip_clock_digits_ref(html: &str) -> String {
            let mut out = String::with_capacity(html.len());
            let bytes = html.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                if i + 8 <= bytes.len()
                    && bytes[i].is_ascii_digit()
                    && bytes[i + 1].is_ascii_digit()
                    && bytes[i + 2] == b':'
                    && bytes[i + 3].is_ascii_digit()
                    && bytes[i + 4].is_ascii_digit()
                    && bytes[i + 5] == b':'
                    && bytes[i + 6].is_ascii_digit()
                    && bytes[i + 7].is_ascii_digit()
                {
                    out.push_str("00:00:00");
                    i += 8;
                } else {
                    let ch = html[i..].chars().next().unwrap_or(' ');
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
            out
        }

        let cases = [
            ("short", ""),
            ("Updated 12:34:56 UTC · ok", "<nav>1</nav>"),
            ("12:34:56", "<nav>a</nav>"),
            ("é123:45:67·99:88:77!", "<nav>b</nav>"),
            ("no clocks here · ✓ ↗", "<nav>c</nav>"),
        ];
        for (html, oob) in cases {
            let expected: [u8; 32] =
                Sha256::digest(format!("{}\x1f{oob}", strip_clock_digits_ref(html)).as_bytes())
                    .into();
            assert_eq!(hash_clock_masked_fragment(html, oob), expected, "{html}");
        }
        // Only clock digits changing produces identical digest; real HTML or OOB change differs.
        assert_eq!(
            hash_clock_masked_fragment("Updated 01:02:03 UTC · 3 active", "<nav>3</nav>"),
            hash_clock_masked_fragment("Updated 23:59:59 UTC · 3 active", "<nav>3</nav>"),
        );
        assert_ne!(
            hash_clock_masked_fragment("Updated 01:02:03 UTC · 3 active", "<nav>3</nav>"),
            hash_clock_masked_fragment("Updated 01:02:03 UTC · 4 active", "<nav>3</nav>"),
        );
        assert_ne!(
            hash_clock_masked_fragment("Updated 01:02:03 UTC · 3 active", "<nav>3</nav>"),
            hash_clock_masked_fragment("Updated 01:02:03 UTC · 3 active", "<nav>4</nav>"),
        );
        // combine_fragment_digest & sha256_bytes match direct SHA-256.
        let fp = sha256_bytes(b"board-state");
        assert_eq!(fp, <[u8; 32]>::from(Sha256::digest(b"board-state")));
        let mut h = Sha256::new();
        h.update(fp);
        h.update(b"\x1f<nav>oob</nav>");
        assert_eq!(
            combine_fragment_digest(&fp, "<nav>oob</nav>"),
            <[u8; 32]>::from(h.finalize())
        );
    }
}
