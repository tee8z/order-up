use maud::html;
use proptest::prelude::*;

use order_up_webkit::components::{paseo_agent_link, pr_link, short_id, Tone};
use order_up_webkit::{page_shell, NavCounts, NavItem, ShellOptions};

proptest! {
    #[test]
    fn tone_from_state_is_total_and_symbols_are_non_empty(raw in "\\PC{0,64}") {
        let tone = Tone::from_state(&raw);
        prop_assert!(!tone.css_class().is_empty());
        prop_assert!(!tone.symbol().is_empty());
    }

    #[test]
    fn pr_link_rejects_non_github_https_urls(raw in "\\PC{0,160}") {
        let rendered = pr_link(&raw).into_string();
        if !raw.starts_with("https://github.com/") {
            prop_assert!(!rendered.contains("<a "), "unsafe URL produced anchor: {rendered}");
        }
        prop_assert!(!rendered.contains("<script>"));
    }

    #[test]
    fn paseo_agent_link_rejects_traversal_and_unsafe_urls(
        base in prop::option::of("\\PC{0,80}"),
        server in prop::option::of("\\PC{0,48}"),
        agent in "\\PC{0,48}",
        label in "\\PC{0,48}",
    ) {
        if let Some(markup) = paseo_agent_link(base.as_deref(), server.as_deref(), &agent, &label) {
            let rendered = markup.into_string();
            prop_assert!(!rendered.contains(".."));
            prop_assert!(!rendered.contains("javascript:"));
            prop_assert!(!rendered.contains("<script>"));
        }
    }

    #[test]
    fn short_id_bounds_character_count(raw in "\\PC{0,200}", max in 1usize..=64usize) {
        let clipped = short_id(&raw, max);
        if raw.chars().count() <= max {
            prop_assert_eq!(clipped.as_ref(), raw.as_str());
        } else {
            prop_assert!(clipped.ends_with('…'));
            prop_assert_eq!(clipped.chars().count(), max + 1);
        }
    }

    #[test]
    fn page_shell_escapes_untrusted_titles_and_keeps_strict_csp(
        title in "\\PC{0,120}",
        paseo_url in prop::option::of("\\PC{0,80}"),
        read_only in any::<bool>(),
    ) {
        let rendered = page_shell(
            &ShellOptions {
                title: &title,
                active: Some(NavItem::Builder),
                counts: &NavCounts::default(),
                paseo_url: paseo_url.as_deref(),
                extra_stylesheets: &[],
                read_only,
            },
            html! { p { "ok" } },
        )
        .into_string();
        prop_assert!(!rendered.contains("style="), "inline style leaked into page_shell");
        prop_assert!(!rendered.contains("<script>"), "inline script leaked into page_shell");
        if let Some(ref u) = paseo_url {
            if !u.starts_with("https://") && !u.starts_with("http://") && u.contains("javascript:") {
                prop_assert!(!rendered.contains("javascript:"));
            }
        }
    }
}
