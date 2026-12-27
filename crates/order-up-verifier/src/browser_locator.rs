//! Playwright-compatible locator parser and DOM query builder for the Rust CDP driver.
//!
//! Preserves existing Playwright locator semantics across:
//! - Chained selectors (`a >> b >> nth=0`)
//! - Shadow-piercing CSS (`css=...` and default) and light-DOM CSS (`css:light=...`, `:light(...)`)
//! - Descendant-scoped Playwright CSS extensions (`:has-text(...)`, `:text(...)`, `:text-is(...)`,
//!   `:text-matches(...)`, `:visible`, `:nth-match(...)`)
//! - Shadow-piercing `:has(...)` and `:not(...)` filters (with explicit rejection of unsupported
//!   cross-shadow combinators inside `:is(...)` / `:not(...)` or Playwright filters before `>`/`+`/`~`)
//! - Text locators (`text=...`, quoted `"exact"` / `'exact'`, `/regex/flags`)
//! - XPath locators (`xpath=...`, `//...`, `..`)
//! - Attribute engines (`id=`, `data-testid=`, `data-test-id=`, `data-test=`, plus `:light`)
//! - Role locators (`role=button[name="Save"i][disabled=false]`) using W3C AccName 1.2 precedence
//!   (`aria-labelledby` -> `aria-label` -> native label/legend/caption/alt/value -> content with
//!   hidden-descendant exclusion & CSS `::before`/`::after` generated text -> `title` -> `placeholder`)
//! - Index selectors (`nth=0`, `nth=-1`)
//!
//! Unsupported Playwright engines (`react=`, `vue=`, `internal:*`), layout pseudo-classes
//! (`:left-of`, `:right-of`, `:above`, `:below`, `:near`), and unsupported nested/combinator forms
//! fail explicitly with [`LocatorError::Unsupported`] rather than silently matching a wrong target.

use std::collections::BTreeMap;
use std::fmt;

use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocatorError {
    Syntax(String),
    Unsupported(String),
}

impl fmt::Display for LocatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Syntax(msg) => write!(f, "invalid locator syntax: {msg}"),
            Self::Unsupported(msg) => write!(f, "unsupported Playwright locator feature: {msg}"),
        }
    }
}

impl std::error::Error for LocatorError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ParsedLocator {
    pub parts: Vec<LocatorPart>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LocatorPart {
    Css(CssLocator),
    Text(TextLocator),
    XPath(XPathLocator),
    Attr(AttrLocator),
    Role(RoleLocator),
    Nth(NthLocator),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CssLocator {
    pub steps: Vec<CssStep>,
    pub pierce_shadow: bool,
    pub nth_match: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CssStep {
    pub base: String,
    pub filters: Vec<CssFilter>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CssFilter {
    Visible,
    HasText { matcher: TextMatcher },
    Text { matcher: TextMatcher },
    TextIs { exact: String },
    TextMatches { pattern: String, flags: String },
    Has { inner: Box<CssLocator> },
    Not { inner: Box<CssLocator> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TextMatcher {
    SubstringCaseInsensitive { value: String },
    Exact { value: String },
    Regex { pattern: String, flags: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TextLocator {
    pub matcher: TextMatcher,
    pub pierce_shadow: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct XPathLocator {
    pub expr: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AttrLocator {
    pub attr: String,
    pub value: String,
    pub pierce_shadow: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum TriState {
    True,
    False,
    Mixed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RoleNameOp {
    Equals,
    Contains,
    StartsWith,
    EndsWith,
    DashPrefix,
    Word,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RoleNameMatcher {
    String {
        op: RoleNameOp,
        value: String,
        case_sensitive: bool,
    },
    Regex {
        pattern: String,
        flags: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RoleLocator {
    pub role: String,
    pub name: Option<RoleNameMatcher>,
    pub checked: Option<TriState>,
    pub disabled: Option<bool>,
    pub selected: Option<bool>,
    pub expanded: Option<bool>,
    pub pressed: Option<TriState>,
    pub level: Option<u8>,
    pub include_hidden: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NthLocator {
    pub index: i32,
}

const MAX_FUNCTIONAL_PSEUDO_DEPTH: usize = 8;

fn is_unsupported_layout_pseudo(name: &str) -> bool {
    matches!(name, "left-of" | "right-of" | "above" | "below" | "near")
}

fn is_playwright_pseudo(name: &str, is_function: bool) -> bool {
    match (name, is_function) {
        ("visible", false) => true,
        ("has-text" | "text" | "text-is" | "text-matches" | "nth-match" | "light", true) => true,
        (n, true) if is_unsupported_layout_pseudo(n) => true,
        _ => false,
    }
}

fn is_text_arg_playwright_pseudo(name: &str, is_function: bool) -> bool {
    is_function && matches!(name, "has-text" | "text" | "text-is" | "text-matches")
}

impl ParsedLocator {
    /// Parses a Playwright locator string into typed chained parts.
    pub fn parse(raw: &str) -> Result<Self, LocatorError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(LocatorError::Syntax("locator cannot be empty".to_owned()));
        }
        let segments = split_chain_segments(trimmed)?;
        let mut parts = Vec::with_capacity(segments.len());
        for segment in segments {
            parts.push(parse_segment(&segment)?);
        }
        Ok(Self { parts })
    }

    /// Serializes this parsed locator to JSON suitable for passing into the browser resolver.
    pub fn to_json_literal(&self) -> String {
        let encoded = serde_json::to_string(self).expect("ParsedLocator JSON encoding cannot fail");
        encoded
            .replace('\u{2028}', "\\u2028")
            .replace('\u{2029}', "\\u2029")
    }

    /// Collects every native browser CSS, XPath, and RegExp fragment contained in this locator
    /// (recursing into nested `:has(...)` and `:not(...)` filters) so Chromium can validate their
    /// syntax on `about:blank` before any target page navigation or action runs.
    pub fn collect_native_syntax_checks(&self) -> Vec<NativeSyntaxCheck> {
        let mut out = Vec::new();
        for (idx, part) in self.parts.iter().enumerate() {
            match part {
                LocatorPart::Css(css) => collect_css_native_checks(css, &mut out),
                LocatorPart::Text(t) => {
                    if let TextMatcher::Regex { pattern, flags } = &t.matcher {
                        out.push(NativeSyntaxCheck::Regex {
                            pattern: pattern.clone(),
                            flags: flags.clone(),
                        });
                    }
                }
                LocatorPart::XPath(x) => out.push(NativeSyntaxCheck::XPath {
                    expr: x.expr.clone(),
                    scoped: idx > 0,
                }),
                LocatorPart::Attr(a) => out.push(NativeSyntaxCheck::Css {
                    expr: format!("[{}]", a.attr),
                }),
                LocatorPart::Role(r) => {
                    if let Some(RoleNameMatcher::Regex { pattern, flags }) = &r.name {
                        out.push(NativeSyntaxCheck::Regex {
                            pattern: pattern.clone(),
                            flags: flags.clone(),
                        });
                    }
                }
                LocatorPart::Nth(_) => {}
            }
        }
        out
    }
}

/// Native browser-engine syntax fragment extracted from a [`ParsedLocator`] for pre-effect
/// syntax validation on `about:blank`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NativeSyntaxCheck {
    Css { expr: String },
    XPath { expr: String, scoped: bool },
    Regex { pattern: String, flags: String },
}

fn collect_css_native_checks(css: &CssLocator, out: &mut Vec<NativeSyntaxCheck>) {
    for step in &css.steps {
        if !step.base.trim().is_empty() {
            out.push(NativeSyntaxCheck::Css {
                expr: step.base.clone(),
            });
        }
        for filter in &step.filters {
            match filter {
                CssFilter::Has { inner } | CssFilter::Not { inner } => {
                    collect_css_native_checks(inner, out);
                }
                CssFilter::HasText {
                    matcher: TextMatcher::Regex { pattern, flags },
                }
                | CssFilter::Text {
                    matcher: TextMatcher::Regex { pattern, flags },
                }
                | CssFilter::TextMatches { pattern, flags } => {
                    out.push(NativeSyntaxCheck::Regex {
                        pattern: pattern.clone(),
                        flags: flags.clone(),
                    });
                }
                CssFilter::Visible
                | CssFilter::HasText { .. }
                | CssFilter::Text { .. }
                | CssFilter::TextIs { .. } => {}
            }
        }
    }
}

/// Advances past a `\` at byte offset `i` and the immediately following UTF-8 character (if any),
/// always landing on a valid UTF-8 character boundary.
fn advance_escape(s: &str, i: usize) -> usize {
    let after_backslash = i + 1;
    after_backslash
        + s[after_backslash..]
            .chars()
            .next()
            .map_or(0, char::len_utf8)
}

/// Advances past an unquoted CSS escape sequence starting at `\` (byte offset `i`) per CSS Syntax
/// Level 3 §4.3.7:
/// - `\` followed by 1..=6 ASCII hex digits plus an optional single whitespace terminator
///   (`\r\n`, ` `, `\t`, `\n`, `\r`, or `\f`)
/// - `\` followed by a raw newline (`\n`, `\r`, `\f`) is not a valid unquoted CSS escape, so only
///   the backslash itself is consumed
/// - `\` followed by any other single UTF-8 character advances past that full character
fn advance_css_escape(s: &str, i: usize) -> usize {
    let bytes = s.as_bytes();
    let after = i + 1;
    if after >= bytes.len() {
        return bytes.len();
    }
    if matches!(bytes[after], b'\n' | b'\r' | b'\x0c') {
        return after;
    }
    if bytes[after].is_ascii_hexdigit() {
        let mut j = after;
        let max_hex_end = (after + 6).min(bytes.len());
        while j < max_hex_end && bytes[j].is_ascii_hexdigit() {
            j += 1;
        }
        if j < bytes.len() {
            if bytes[j] == b'\r' && j + 1 < bytes.len() && bytes[j + 1] == b'\n' {
                j += 2;
            } else if matches!(bytes[j], b' ' | b'\t' | b'\n' | b'\r' | b'\x0c') {
                j += 1;
            }
        }
        return j;
    }
    advance_escape(s, i)
}

/// Trims leading ASCII whitespace and trailing *unescaped* ASCII whitespace from a CSS selector
/// slice, preserving trailing escaped spaces (`\ `) and hex-escape whitespace terminators (`\20 `).
fn trim_unescaped_css(input: &str) -> &str {
    let s = input.trim_start_matches(|c: char| c.is_ascii_whitespace());
    let bytes = s.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    let mut last_end = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(s, i);
                last_end = i;
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            last_end = i;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(s, i);
            last_end = i;
            continue;
        }
        if b == b'"' || b == b'\'' {
            quote = Some(b);
            i += 1;
            last_end = i;
            continue;
        }
        if b.is_ascii_whitespace() {
            i += 1;
        } else {
            let ch_len = s[i..].chars().next().map_or(1, char::len_utf8);
            i += ch_len;
            last_end = i;
        }
    }
    &s[..last_end]
}

/// Returns true when a chain segment starting at `segment_from` will be parsed as CSS (`css=`,
/// `css:light=`, or unprefixed CSS) rather than a non-CSS engine (`text=`, `xpath=`, `role=`,
/// `id=`, `data-test*=`, `nth=`, `//...`, `..`, or a quoted text literal).
fn is_css_segment_prefix(segment_from: &str) -> bool {
    let trimmed = segment_from.trim_start();
    if let Some((engine, _)) = split_explicit_engine(trimmed) {
        return matches!(engine, "css" | "css:light");
    }
    !(trimmed.starts_with("//")
        || trimmed.starts_with("..")
        || trimmed.starts_with('"')
        || trimmed.starts_with('\''))
}

/// Splits a Playwright selector by top-level `>>` outside quotes, `(...)`, `[...]`, and unquoted
/// CSS escapes. Fails closed on unquoted CSS comment openers (`/*`) before their contents can
/// affect quoting, delimiters, chain splitting, or filter extraction, while leaving non-CSS
/// engines (`text=`, `xpath=`, `role=`, etc.), quoted strings, and escaped characters valid.
fn split_chain_segments(input: &str) -> Result<Vec<String>, LocatorError> {
    let bytes = input.as_bytes();
    let mut segments = Vec::new();
    let mut start = 0usize;
    let mut seg_is_css = is_css_segment_prefix(input);
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(input, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(input, i);
            continue;
        }
        if seg_is_css && b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            return Err(LocatorError::Unsupported(
                "CSS comments (`/* ... */`) are not supported".to_owned(),
            ));
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'(' => paren_depth += 1,
            b')' => {
                if paren_depth == 0 {
                    return Err(LocatorError::Syntax("unmatched ')'".to_owned()));
                }
                paren_depth -= 1;
            }
            b'[' => bracket_depth += 1,
            b']' => {
                if bracket_depth == 0 {
                    return Err(LocatorError::Syntax("unmatched ']'".to_owned()));
                }
                bracket_depth -= 1;
            }
            b'>' if paren_depth == 0
                && bracket_depth == 0
                && i + 1 < bytes.len()
                && bytes[i + 1] == b'>' =>
            {
                let seg = trim_unescaped_css(&input[start..i]);
                if seg.is_empty() {
                    return Err(LocatorError::Syntax(
                        "empty segment in '>>' chain".to_owned(),
                    ));
                }
                segments.push(seg.to_owned());
                i += 2;
                start = i;
                seg_is_css = is_css_segment_prefix(&input[start..]);
                continue;
            }
            _ => {}
        }
        i += 1;
    }

    if quote.is_some() {
        return Err(LocatorError::Syntax(
            "unterminated string literal".to_owned(),
        ));
    }
    if paren_depth != 0 {
        return Err(LocatorError::Syntax("unclosed '('".to_owned()));
    }
    if bracket_depth != 0 {
        return Err(LocatorError::Syntax("unclosed '['".to_owned()));
    }

    let tail = trim_unescaped_css(&input[start..]);
    if tail.is_empty() {
        return Err(LocatorError::Syntax(
            "empty trailing segment in '>>' chain".to_owned(),
        ));
    }
    segments.push(tail.to_owned());
    Ok(segments)
}

fn split_explicit_engine(segment: &str) -> Option<(&str, &str)> {
    let bytes = segment.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_alphabetic() {
        return None;
    }
    let mut i = 1usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'=' {
            return Some((&segment[..i], &segment[i + 1..]));
        }
        if !(b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':')) {
            return None;
        }
        i += 1;
    }
    None
}

fn parse_segment(segment: &str) -> Result<LocatorPart, LocatorError> {
    if let Some((engine, body)) = split_explicit_engine(segment) {
        let body = body.trim();
        if body.is_empty() {
            return Err(LocatorError::Syntax(format!(
                "empty body for engine `{engine}=`"
            )));
        }
        return match engine {
            "css" => Ok(LocatorPart::Css(CssLocator::parse(body, true)?)),
            "css:light" => Ok(LocatorPart::Css(CssLocator::parse(body, false)?)),
            "text" => Ok(LocatorPart::Text(TextLocator {
                matcher: TextMatcher::parse(body)?,
                pierce_shadow: true,
            })),
            "text:light" => Ok(LocatorPart::Text(TextLocator {
                matcher: TextMatcher::parse(body)?,
                pierce_shadow: false,
            })),
            "xpath" => Ok(LocatorPart::XPath(XPathLocator {
                expr: body.to_owned(),
            })),
            "id" => Ok(LocatorPart::Attr(AttrLocator {
                attr: "id".to_owned(),
                value: unquote_attr_value(body)?,
                pierce_shadow: true,
            })),
            "id:light" => Ok(LocatorPart::Attr(AttrLocator {
                attr: "id".to_owned(),
                value: unquote_attr_value(body)?,
                pierce_shadow: false,
            })),
            "data-testid" | "data-test-id" | "data-test" => Ok(LocatorPart::Attr(AttrLocator {
                attr: engine.to_owned(),
                value: unquote_attr_value(body)?,
                pierce_shadow: true,
            })),
            "data-testid:light" | "data-test-id:light" | "data-test:light" => {
                let attr = engine.strip_suffix(":light").unwrap_or(engine);
                Ok(LocatorPart::Attr(AttrLocator {
                    attr: attr.to_owned(),
                    value: unquote_attr_value(body)?,
                    pierce_shadow: false,
                }))
            }
            "role" => Ok(LocatorPart::Role(RoleLocator::parse(body)?)),
            "nth" => {
                let index: i32 = body
                    .parse()
                    .map_err(|_| LocatorError::Syntax(format!("invalid nth index: {body}")))?;
                Ok(LocatorPart::Nth(NthLocator { index }))
            }
            other => Err(LocatorError::Unsupported(format!(
                "selector engine `{other}=` is not supported"
            ))),
        };
    }

    // Playwright auto-detection rules for unprefixed selectors.
    if segment.starts_with("//") || segment.starts_with("..") {
        return Ok(LocatorPart::XPath(XPathLocator {
            expr: segment.to_owned(),
        }));
    }
    if (segment.starts_with('"') || segment.starts_with('\'')) && is_single_quoted_literal(segment)
    {
        return Ok(LocatorPart::Text(TextLocator {
            matcher: TextMatcher::Exact {
                value: unescape_quoted(segment)?,
            },
            pierce_shadow: true,
        }));
    }

    Ok(LocatorPart::Css(CssLocator::parse(segment, true)?))
}

fn is_single_quoted_literal(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() < 2 {
        return false;
    }
    let quote = bytes[0];
    if quote != b'"' && quote != b'\'' {
        return false;
    }
    let mut i = 1usize;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            i = advance_escape(s, i);
            continue;
        }
        if bytes[i] == quote {
            return i + 1 == bytes.len();
        }
        i += 1;
    }
    false
}

fn unescape_quoted(s: &str) -> Result<String, LocatorError> {
    if !is_single_quoted_literal(s) {
        return Err(LocatorError::Syntax(format!("invalid quoted string: {s}")));
    }
    let inner = &s[1..s.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            let Some(next) = chars.next() else {
                return Err(LocatorError::Syntax(
                    "trailing backslash in string".to_owned(),
                ));
            };
            match next {
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                '\\' => out.push('\\'),
                '"' => out.push('"'),
                '\'' => out.push('\''),
                other => out.push(other),
            }
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

fn unquote_attr_value(raw: &str) -> Result<String, LocatorError> {
    if (raw.starts_with('"') || raw.starts_with('\'')) && is_single_quoted_literal(raw) {
        unescape_quoted(raw)
    } else {
        Ok(raw.to_owned())
    }
}

fn parse_regex_literal(raw: &str) -> Result<Option<(String, String)>, LocatorError> {
    if !raw.starts_with('/') {
        return Ok(None);
    }
    let bytes = raw.as_bytes();
    let mut i = 1usize;
    let mut in_class = false;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            i = advance_escape(raw, i);
            continue;
        }
        if bytes[i] == b'[' {
            in_class = true;
        } else if bytes[i] == b']' {
            in_class = false;
        } else if bytes[i] == b'/' && !in_class {
            let pattern = &raw[1..i];
            let flags = &raw[i + 1..];
            if !flags
                .bytes()
                .all(|b| matches!(b, b'i' | b'm' | b's' | b'u'))
            {
                return Err(LocatorError::Syntax(format!(
                    "unsupported regex flags `{flags}`"
                )));
            }
            return Ok(Some((pattern.to_owned(), flags.to_owned())));
        }
        i += 1;
    }
    Err(LocatorError::Syntax(format!(
        "unterminated regex literal: {raw}"
    )))
}

impl TextMatcher {
    pub fn parse(raw: &str) -> Result<Self, LocatorError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(LocatorError::Syntax("empty text matcher".to_owned()));
        }
        if (trimmed.starts_with('"') || trimmed.starts_with('\''))
            && is_single_quoted_literal(trimmed)
        {
            return Ok(Self::Exact {
                value: unescape_quoted(trimmed)?,
            });
        }
        if let Some((pattern, flags)) = parse_regex_literal(trimmed)? {
            return Ok(Self::Regex { pattern, flags });
        }
        Ok(Self::SubstringCaseInsensitive {
            value: trimmed.to_owned(),
        })
    }
}

impl CssLocator {
    fn parse(raw: &str, pierce_shadow: bool) -> Result<Self, LocatorError> {
        let trimmed = trim_unescaped_css(raw);
        if trimmed.is_empty() {
            return Err(LocatorError::Syntax("empty CSS selector".to_owned()));
        }

        // Single bounded structural preflight across the entire selector (ASCII case-insensitive,
        // escape-aware, rejecting escaped pseudo-class names, unsupported layout pseudos, nested
        // shadow-blind combinators, and excessive nesting across both native and extracted paths).
        preflight_css_structure(trimmed, pierce_shadow, 0)?;

        Self::parse_with_depth(trimmed, pierce_shadow, 0)
    }

    fn parse_with_depth(
        raw: &str,
        mut pierce_shadow: bool,
        mut depth: usize,
    ) -> Result<Self, LocatorError> {
        let trimmed = trim_unescaped_css(raw);
        if trimmed.is_empty() {
            return Err(LocatorError::Syntax("empty CSS selector".to_owned()));
        }

        // Unwrap top-level `:nth-match(inner, N)` and `:light(inner)` (ASCII case-insensitive).
        let mut working = trimmed.to_owned();
        let mut nth_match = None;
        if let Some(inner) = unwrap_outer_pseudo(&working, ":nth-match")? {
            if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                return Err(LocatorError::Unsupported(
                    "nested functional pseudo-class exceeds maximum supported depth".to_owned(),
                ));
            }
            depth += 1;
            let (sel_part, idx_part) = split_last_top_level_comma(inner)?;
            let idx: usize = idx_part.trim().parse().map_err(|_| {
                LocatorError::Syntax(format!("invalid :nth-match index `{}`", idx_part.trim()))
            })?;
            if idx == 0 {
                return Err(LocatorError::Syntax(
                    ":nth-match index is 1-based and cannot be 0".to_owned(),
                ));
            }
            nth_match = Some(idx);
            working = trim_unescaped_css(sel_part).to_owned();
        }
        if let Some(inner) = unwrap_outer_pseudo(&working, ":light")? {
            if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                return Err(LocatorError::Unsupported(
                    "nested functional pseudo-class exceeds maximum supported depth".to_owned(),
                ));
            }
            depth += 1;
            pierce_shadow = false;
            working = trim_unescaped_css(inner).to_owned();
        }

        // Reject comma-separated selector lists that embed Playwright/shadow-piercing extensions
        // where silent reordering could match a different target.
        if has_top_level_comma(&working) {
            if scan_contains_playwright_or_has(&working, true)? {
                return Err(LocatorError::Unsupported(
                    "comma-separated CSS selector lists with Playwright or :has() filters are not supported"
                        .to_owned(),
                ));
            }
            return Ok(Self {
                steps: vec![CssStep {
                    base: working,
                    filters: Vec::new(),
                }],
                pierce_shadow,
                nth_match,
            });
        }

        // Split top-level whitespace descendant segments BEFORE extracting Playwright filters
        // so `div:has-text("Card A") button` applies `:has-text("Card A")` strictly to `div`.
        let raw_steps = split_top_level_css_descendants(&working);
        let mut steps = Vec::with_capacity(raw_steps.len());
        for seg in raw_steps {
            let (base, filters) = extract_css_step_filters(&seg, pierce_shadow, depth)?;
            if base.is_empty() && filters.is_empty() {
                return Err(LocatorError::Syntax("empty CSS selector step".to_owned()));
            }
            // Reject Playwright / extracted filters attached before child/sibling combinators
            // (e.g. `div:has-text("X") > button`) rather than silently moving the filter to the right.
            if !filters.is_empty() && has_top_level_non_descendant_combinator(&base) {
                return Err(LocatorError::Unsupported(
                    "Playwright or :has() filters combined with `>`/`+`/`~` combinators in one step are not supported (use `>>` chaining)".to_owned(),
                ));
            }
            if scan_contains_playwright_or_has(&base, false)? {
                return Err(LocatorError::Unsupported(
                    "unsupported nested or non-outer Playwright pseudo-class in CSS selector"
                        .to_owned(),
                ));
            }
            steps.push(CssStep {
                base: if base.is_empty() {
                    "*".to_owned()
                } else {
                    base
                },
                filters,
            });
        }

        Ok(Self {
            steps,
            pierce_shadow,
            nth_match,
        })
    }
}

struct ScannedPseudo {
    /// Lowercased ASCII pseudo-class name (without leading `:` or trailing `(`).
    name: String,
    /// True if immediately followed by `(`.
    is_function: bool,
    /// Byte length of `:<ident>` (or `:<ident>(` when `is_function` is true).
    prefix_len: usize,
    /// Byte offset of `(` within `rest` when `is_function` is true.
    open_paren_idx: usize,
}

/// Scans a single unescaped CSS pseudo-class starting at `rest[0] == ':'`.
/// - Returns `Ok(None)` for pseudo-elements (`::...`) or lone `:`.
/// - Fails closed with `LocatorError::Unsupported` if the pseudo-class identifier contains an
///   escape (`\`), preventing evasion via `:\69 s(...)`, `:i\73 (...)`, `:\76 isible`, etc.,
///   while leaving escaped colons in IDs (`#café\:visible`) untouched because callers advance
///   past unquoted `\` escapes before reaching this function.
fn scan_pseudo_at_colon(rest: &str) -> Result<Option<ScannedPseudo>, LocatorError> {
    if !rest.starts_with(':') || rest.starts_with("::") {
        return Ok(None);
    }
    let mut i = 1usize;
    while i < rest.len() {
        let ch = rest[i..].chars().next().expect("valid UTF-8 boundary");
        if ch == '\\' {
            return Err(LocatorError::Unsupported(
                "escaped CSS pseudo-class names are not supported".to_owned(),
            ));
        }
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || !ch.is_ascii() {
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    if i == 1 {
        return Ok(None);
    }
    let ident = &rest[1..i];
    let is_function = rest.as_bytes().get(i) == Some(&b'(');
    Ok(Some(ScannedPseudo {
        name: ident.to_ascii_lowercase(),
        is_function,
        prefix_len: if is_function { i + 1 } else { i },
        open_paren_idx: i,
    }))
}

/// Scans `input` (respecting quotes, `[...]`, unquoted CSS escapes, and `::` pseudo-elements) for
/// any Playwright pseudo-class (and `:has(...)` when `include_has` is true), ASCII case-insensitively.
fn scan_contains_playwright_or_has(input: &str, include_has: bool) -> Result<bool, LocatorError> {
    let bytes = input.as_bytes();
    let mut quote: Option<u8> = None;
    let mut bracket = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(input, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(input, i);
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'[' => bracket += 1,
            b']' => bracket = bracket.saturating_sub(1),
            b':' if bracket == 0 => {
                let rest = &input[i..];
                if rest.starts_with("::") {
                    i += 2;
                    continue;
                }
                if let Some(pseudo) = scan_pseudo_at_colon(rest)? {
                    if is_playwright_pseudo(&pseudo.name, pseudo.is_function)
                        || (include_has && pseudo.is_function && pseudo.name == "has")
                    {
                        return Ok(true);
                    }
                    i += pseudo.prefix_len;
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }
    Ok(false)
}

fn has_top_level_comma(input: &str) -> bool {
    let bytes = input.as_bytes();
    let mut quote: Option<u8> = None;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(input, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(input, i);
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'(' => paren += 1,
            b')' => paren = paren.saturating_sub(1),
            b'[' => bracket += 1,
            b']' => bracket = bracket.saturating_sub(1),
            b',' if paren == 0 && bracket == 0 => return true,
            _ => {}
        }
        i += 1;
    }
    false
}

fn has_top_level_non_descendant_combinator(input: &str) -> bool {
    let bytes = input.as_bytes();
    let mut quote: Option<u8> = None;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(input, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(input, i);
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'(' => paren += 1,
            b')' => paren = paren.saturating_sub(1),
            b'[' => bracket += 1,
            b']' => bracket = bracket.saturating_sub(1),
            b'>' | b'+' | b'~' if paren == 0 && bracket == 0 => return true,
            _ => {}
        }
        i += 1;
    }
    false
}

/// Splits top-level whitespace descendant combinators (outside quotes/parens/brackets/escapes and
/// not adjacent to unescaped `>`, `+`, `~`), preserving full UTF-8 characters and raw CSS escapes.
fn split_top_level_css_descendants(input: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    let mut last_token_was_comb = false;
    let mut i = 0usize;
    while i < input.len() {
        let ch = input[i..].chars().next().expect("valid UTF-8 boundary");
        let ch_len = ch.len_utf8();
        if let Some(q) = quote {
            cur.push(ch);
            i += ch_len;
            if ch == '\\' {
                if let Some(escaped) = input[i..].chars().next() {
                    cur.push(escaped);
                    i += escaped.len_utf8();
                }
                continue;
            }
            if ch == q {
                quote = None;
            }
            continue;
        }
        if ch == '\\' {
            let next_i = advance_css_escape(input, i);
            cur.push_str(&input[i..next_i]);
            last_token_was_comb = false;
            i = next_i;
            continue;
        }
        match ch {
            '"' | '\'' => {
                quote = Some(ch);
                cur.push(ch);
                last_token_was_comb = false;
                i += ch_len;
            }
            '(' => {
                paren += 1;
                cur.push('(');
                last_token_was_comb = false;
                i += ch_len;
            }
            ')' => {
                paren = paren.saturating_sub(1);
                cur.push(')');
                last_token_was_comb = false;
                i += ch_len;
            }
            '[' => {
                bracket += 1;
                cur.push('[');
                last_token_was_comb = false;
                i += ch_len;
            }
            ']' => {
                bracket = bracket.saturating_sub(1);
                cur.push(']');
                last_token_was_comb = false;
                i += ch_len;
            }
            '>' | '+' | '~' if paren == 0 && bracket == 0 => {
                cur.push(ch);
                last_token_was_comb = true;
                i += ch_len;
            }
            c if paren == 0 && bracket == 0 && c.is_ascii_whitespace() => {
                let trimmed = trim_unescaped_css(&cur);
                let next_non_ws = input[i..].trim_start().chars().next();
                let next_is_comb = matches!(next_non_ws, Some('>' | '+' | '~'));
                if !trimmed.is_empty()
                    && !last_token_was_comb
                    && !next_is_comb
                    && next_non_ws.is_some()
                {
                    parts.push(trimmed.to_owned());
                    cur.clear();
                    last_token_was_comb = false;
                } else if !cur.ends_with(' ') && !cur.is_empty() {
                    cur.push(' ');
                }
                i += ch_len;
            }
            _ => {
                cur.push(ch);
                if !ch.is_ascii_whitespace() {
                    last_token_was_comb = false;
                }
                i += ch_len;
            }
        }
    }
    let tail = trim_unescaped_css(&cur);
    if !tail.is_empty() {
        parts.push(tail.to_owned());
    }
    if parts.is_empty() {
        parts.push(trim_unescaped_css(input).to_owned());
    }
    parts
}

/// Returns true only for plain CSS An+B arguments (`even`, `odd`, or `[+-0-9nN \t\r\n\f]+`),
/// failing closed on any `of <selector-list>` clause (including escaped `of` such as `\6f f`).
fn is_plain_an_plus_b(arg: &str) -> bool {
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.eq_ignore_ascii_case("even") || trimmed.eq_ignore_ascii_case("odd") {
        return true;
    }
    trimmed.bytes().all(|b| {
        b.is_ascii_digit()
            || matches!(
                b,
                b'+' | b'-' | b'n' | b'N' | b' ' | b'\t' | b'\n' | b'\r' | b'\x0c'
            )
    })
}

/// Extracts the `<selector-list>` tail following an unescaped ASCII `of` keyword inside
/// `:nth-child(...)` / `:nth-last-child(...)` for light-DOM structural validation.
fn split_nth_of_tail(arg: &str) -> Option<&str> {
    let bytes = arg.as_bytes();
    let mut i = 0usize;
    while i + 2 <= bytes.len() {
        let prev_ok = i == 0 || bytes[i - 1].is_ascii_whitespace();
        let next_ok = i + 2 < bytes.len() && bytes[i + 2].is_ascii_whitespace();
        if prev_ok
            && next_ok
            && bytes[i].eq_ignore_ascii_case(&b'o')
            && bytes[i + 1].eq_ignore_ascii_case(&b'f')
        {
            return Some(&arg[i + 2..]);
        }
        i += 1;
    }
    None
}

/// Single bounded structural preflight shared across native (`:is`, `:where`, `:not`,
/// `:nth-child`, `:nth-last-child`) and extracted (`:has`, extracted `:not`, `:light`,
/// `:nth-match`) CSS selector paths:
/// - Recognizes all pseudo-class names ASCII case-insensitively and rejects escaped pseudo-class
///   names before dispatch while preserving escaped IDs, quotes, attribute values, and text args.
/// - Enforces one shared `MAX_FUNCTIONAL_PSEUDO_DEPTH` nesting budget across native, extracted,
///   and mixed functional pseudo-classes.
/// - Rejects unsupported layout pseudos (`:left-of`, `:right-of`, `:above`, `:below`, `:near`),
///   Playwright/`:has` filters inside `:is`/`:where`, and shadow-blind combinators inside
///   `:is`/`:where`/`:not`/`:nth-child(... of S)`/`:nth-last-child(... of S)` at any depth.
fn preflight_css_structure(
    input: &str,
    pierce_shadow: bool,
    depth: usize,
) -> Result<(), LocatorError> {
    let bytes = input.as_bytes();
    let mut quote: Option<u8> = None;
    let mut bracket = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(input, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(input, i);
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            return Err(LocatorError::Unsupported(
                "CSS comments (`/* ... */`) are not supported".to_owned(),
            ));
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'[' => bracket += 1,
            b']' => bracket = bracket.saturating_sub(1),
            b':' if bracket == 0 => {
                let rest = &input[i..];
                if rest.starts_with("::") {
                    i += 2;
                    continue;
                }
                let Some(pseudo) = scan_pseudo_at_colon(rest)? else {
                    i += 1;
                    continue;
                };
                if pseudo.is_function && is_unsupported_layout_pseudo(&pseudo.name) {
                    return Err(LocatorError::Unsupported(format!(
                        "Playwright layout pseudo-class `:{}(...)` is not supported",
                        pseudo.name
                    )));
                }
                if !pseudo.is_function {
                    i += pseudo.prefix_len;
                    continue;
                }
                let (arg, consumed) = consume_balanced_parens(rest, pseudo.open_paren_idx)?;
                if is_text_arg_playwright_pseudo(&pseudo.name, true) {
                    i += consumed;
                    continue;
                }
                match pseudo.name.as_str() {
                    "is" | "where" => {
                        if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                            return Err(LocatorError::Unsupported(format!(
                                "nested functional pseudo-class `:{}(...)` exceeds maximum supported depth",
                                pseudo.name
                            )));
                        }
                        if scan_contains_playwright_or_has(arg, true)? {
                            return Err(LocatorError::Unsupported(format!(
                                "Playwright or :has() filter inside `:{}(...)` is not supported",
                                pseudo.name
                            )));
                        }
                        if pierce_shadow && contains_css_combinator(arg) {
                            return Err(LocatorError::Unsupported(format!(
                                "combinators inside `:{}(...)` cannot safely pierce open shadow roots (use `>>` or `css:light=`)",
                                pseudo.name
                            )));
                        }
                        preflight_css_structure(arg, pierce_shadow, depth + 1)?;
                    }
                    "not" => {
                        if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                            return Err(LocatorError::Unsupported(
                                "nested functional pseudo-class `:not(...)` exceeds maximum supported depth"
                                    .to_owned(),
                            ));
                        }
                        let has_pw_or_has = scan_contains_playwright_or_has(arg, true)?;
                        if !has_pw_or_has && pierce_shadow && contains_css_combinator(arg) {
                            return Err(LocatorError::Unsupported(
                                "combinators inside `:not(...)` cannot safely pierce open shadow roots (use `>>` or `css:light=`)"
                                    .to_owned(),
                            ));
                        }
                        preflight_css_structure(arg, pierce_shadow, depth + 1)?;
                    }
                    "has" => {
                        if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                            return Err(LocatorError::Unsupported(
                                "nested functional pseudo-class `:has(...)` exceeds maximum supported depth"
                                    .to_owned(),
                            ));
                        }
                        preflight_css_structure(arg, pierce_shadow, depth + 1)?;
                    }
                    "light" => {
                        if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                            return Err(LocatorError::Unsupported(
                                "nested functional pseudo-class `:light(...)` exceeds maximum supported depth"
                                    .to_owned(),
                            ));
                        }
                        preflight_css_structure(arg, false, depth + 1)?;
                    }
                    "nth-match" => {
                        if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                            return Err(LocatorError::Unsupported(
                                "nested functional pseudo-class `:nth-match(...)` exceeds maximum supported depth"
                                    .to_owned(),
                            ));
                        }
                        let (sel_part, _) = split_last_top_level_comma(arg)?;
                        preflight_css_structure(sel_part, pierce_shadow, depth + 1)?;
                    }
                    "nth-child" | "nth-last-child" if !is_plain_an_plus_b(arg) => {
                        if pierce_shadow {
                            return Err(LocatorError::Unsupported(format!(
                                "selector list `of ...` inside `:{}(...)` cannot safely pierce open shadow roots (use `css:light=`)",
                                pseudo.name
                            )));
                        }
                        if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                            return Err(LocatorError::Unsupported(format!(
                                "nested functional pseudo-class `:{}(...)` exceeds maximum supported depth",
                                pseudo.name
                            )));
                        }
                        if let Some(tail) = split_nth_of_tail(arg) {
                            if scan_contains_playwright_or_has(tail, true)? {
                                return Err(LocatorError::Unsupported(format!(
                                    "Playwright or :has() filter inside `:{}(...)` is not supported",
                                    pseudo.name
                                )));
                            }
                            preflight_css_structure(tail, false, depth + 1)?;
                        } else if arg.contains('\\') {
                            return Err(LocatorError::Unsupported(format!(
                                "escaped `of` clause inside `:{}(...)` is not supported",
                                pseudo.name
                            )));
                        }
                    }
                    _ => {}
                }
                i += consumed;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    Ok(())
}

fn contains_css_combinator(input: &str) -> bool {
    // Slice each top-level comma-separated branch directly from `input` (UTF-8 & escape safe) and
    // check for whitespace or >, +, ~ combinators outside []/()/quotes/escapes.
    let mut quote: Option<char> = None;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    let mut start = 0usize;
    let mut branches = Vec::new();
    let mut i = 0usize;
    while i < input.len() {
        let ch = input[i..].chars().next().expect("valid UTF-8 boundary");
        let ch_len = ch.len_utf8();
        if let Some(q) = quote {
            if ch == '\\' && i + 1 < input.len() {
                i = advance_escape(input, i);
                continue;
            }
            if ch == q {
                quote = None;
            }
            i += ch_len;
            continue;
        }
        if ch == '\\' {
            i = advance_css_escape(input, i);
            continue;
        }
        match ch {
            '"' | '\'' => quote = Some(ch),
            '(' => paren += 1,
            ')' => paren = paren.saturating_sub(1),
            '[' => bracket += 1,
            ']' => bracket = bracket.saturating_sub(1),
            ',' if paren == 0 && bracket == 0 => {
                branches.push(trim_unescaped_css(&input[start..i]));
                start = i + 1;
            }
            _ => {}
        }
        i += ch_len;
    }
    let tail = trim_unescaped_css(&input[start..]);
    if !tail.is_empty() {
        branches.push(tail);
    }
    for branch in branches {
        if has_top_level_non_descendant_combinator(branch) {
            return true;
        }
        if split_top_level_css_descendants(branch).len() > 1 {
            return true;
        }
    }
    false
}

fn unwrap_outer_pseudo<'a>(input: &'a str, name: &str) -> Result<Option<&'a str>, LocatorError> {
    let prefix = format!("{name}(");
    if input.len() < prefix.len()
        || !input.is_char_boundary(prefix.len())
        || !input[..prefix.len()].eq_ignore_ascii_case(&prefix)
        || !input.ends_with(')')
    {
        return Ok(None);
    }
    let bytes = input.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = name.len();
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(input, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(input, i);
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    if i + 1 == bytes.len() {
                        return Ok(Some(&input[prefix.len()..bytes.len() - 1]));
                    }
                    return Ok(None);
                }
            }
            _ => {}
        }
        i += 1;
    }
    Err(LocatorError::Syntax(format!("unclosed {name}(...)")))
}

fn split_last_top_level_comma(input: &str) -> Result<(&str, &str), LocatorError> {
    let bytes = input.as_bytes();
    let mut quote: Option<u8> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut last_comma = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(input, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(input, i);
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'(' => paren_depth += 1,
            b')' => paren_depth = paren_depth.saturating_sub(1),
            b'[' => bracket_depth += 1,
            b']' => bracket_depth = bracket_depth.saturating_sub(1),
            b',' if paren_depth == 0 && bracket_depth == 0 => last_comma = Some(i),
            _ => {}
        }
        i += 1;
    }
    let Some(pos) = last_comma else {
        return Err(LocatorError::Syntax(
            ":nth-match requires `<selector>, <index>`".to_owned(),
        ));
    };
    Ok((&input[..pos], &input[pos + 1..]))
}

fn extract_css_step_filters(
    input: &str,
    pierce_shadow: bool,
    depth: usize,
) -> Result<(String, Vec<CssFilter>), LocatorError> {
    let mut base = String::with_capacity(input.len());
    let mut filters = Vec::new();
    let mut i = 0usize;
    let mut quote: Option<char> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;

    while i < input.len() {
        let ch = input[i..].chars().next().expect("valid UTF-8 boundary");
        let ch_len = ch.len_utf8();
        if let Some(q) = quote {
            base.push(ch);
            i += ch_len;
            if ch == '\\' {
                if let Some(escaped) = input[i..].chars().next() {
                    base.push(escaped);
                    i += escaped.len_utf8();
                }
                continue;
            }
            if ch == q {
                quote = None;
            }
            continue;
        }
        if ch == '\\' {
            let next_i = advance_css_escape(input, i);
            base.push_str(&input[i..next_i]);
            i = next_i;
            continue;
        }
        match ch {
            '"' | '\'' => {
                quote = Some(ch);
                base.push(ch);
                i += ch_len;
            }
            '(' => {
                paren_depth += 1;
                base.push('(');
                i += ch_len;
            }
            ')' => {
                paren_depth = paren_depth.saturating_sub(1);
                base.push(')');
                i += ch_len;
            }
            '[' => {
                bracket_depth += 1;
                base.push('[');
                i += ch_len;
            }
            ']' => {
                bracket_depth = bracket_depth.saturating_sub(1);
                base.push(']');
                i += ch_len;
            }
            ':' if paren_depth == 0 && bracket_depth == 0 => {
                let rest = &input[i..];
                if rest.starts_with("::") {
                    base.push_str("::");
                    i += 2;
                    continue;
                }
                let Some(pseudo) = scan_pseudo_at_colon(rest)? else {
                    base.push(':');
                    i += 1;
                    continue;
                };
                match (pseudo.name.as_str(), pseudo.is_function) {
                    ("visible", false) => {
                        filters.push(CssFilter::Visible);
                        i += pseudo.prefix_len;
                    }
                    ("has", true) => {
                        if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                            return Err(LocatorError::Unsupported(
                                "nested functional pseudo-class `:has(...)` exceeds maximum supported depth"
                                    .to_owned(),
                            ));
                        }
                        let (arg, end_offset) =
                            consume_balanced_parens(rest, pseudo.open_paren_idx)?;
                        let inner_trimmed = trim_unescaped_css(arg);
                        if inner_trimmed.starts_with('>')
                            || inner_trimmed.starts_with('+')
                            || inner_trimmed.starts_with('~')
                        {
                            if pierce_shadow {
                                return Err(LocatorError::Unsupported(
                                    "relative combinator inside `:has(> / + / ~)` is not supported under shadow-piercing CSS (use `css:light=`)"
                                        .to_owned(),
                                ));
                            }
                            base.push_str(&rest[..end_offset]);
                            i += end_offset;
                            continue;
                        }
                        let inner =
                            CssLocator::parse_with_depth(inner_trimmed, pierce_shadow, depth + 1)?;
                        filters.push(CssFilter::Has {
                            inner: Box::new(inner),
                        });
                        i += end_offset;
                    }
                    ("not", true) => {
                        if depth >= MAX_FUNCTIONAL_PSEUDO_DEPTH {
                            return Err(LocatorError::Unsupported(
                                "nested functional pseudo-class `:not(...)` exceeds maximum supported depth"
                                    .to_owned(),
                            ));
                        }
                        let (arg, end_offset) =
                            consume_balanced_parens(rest, pseudo.open_paren_idx)?;
                        if scan_contains_playwright_or_has(arg, true)? {
                            let inner = CssLocator::parse_with_depth(
                                trim_unescaped_css(arg),
                                pierce_shadow,
                                depth + 1,
                            )?;
                            if inner.nth_match.is_some() {
                                return Err(LocatorError::Unsupported(
                                    "indexed `:nth-match(...)` inside `:not(...)` is not supported"
                                        .to_owned(),
                                ));
                            }
                            if inner.pierce_shadow != pierce_shadow {
                                return Err(LocatorError::Unsupported(
                                    "`:light(...)` inside `:not(...)` is not supported".to_owned(),
                                ));
                            }
                            if inner.steps.len() != 1 {
                                return Err(LocatorError::Unsupported(
                                    "multi-step descendant selector inside `:not(...)` is not supported"
                                        .to_owned(),
                                ));
                            }
                            if pierce_shadow
                                && has_top_level_non_descendant_combinator(&inner.steps[0].base)
                            {
                                return Err(LocatorError::Unsupported(
                                    "combinators inside `:not(...)` cannot safely pierce open shadow roots (use `>>` or `css:light=`)"
                                        .to_owned(),
                                ));
                            }
                            filters.push(CssFilter::Not {
                                inner: Box::new(inner),
                            });
                            i += end_offset;
                            continue;
                        }
                        // Plain `:not(...)` remains in `base` (already validated by preflight).
                        base.push_str(&rest[..end_offset]);
                        i += end_offset;
                    }
                    ("has-text", true) => {
                        let (arg, end_offset) =
                            consume_balanced_parens(rest, pseudo.open_paren_idx)?;
                        filters.push(CssFilter::HasText {
                            matcher: parse_pseudo_text_arg(arg, false)?,
                        });
                        i += end_offset;
                    }
                    ("text", true) => {
                        let (arg, end_offset) =
                            consume_balanced_parens(rest, pseudo.open_paren_idx)?;
                        filters.push(CssFilter::Text {
                            matcher: parse_pseudo_text_arg(arg, false)?,
                        });
                        i += end_offset;
                    }
                    ("text-is", true) => {
                        let (arg, end_offset) =
                            consume_balanced_parens(rest, pseudo.open_paren_idx)?;
                        filters.push(CssFilter::TextIs {
                            exact: parse_pseudo_exact_arg(arg)?,
                        });
                        i += end_offset;
                    }
                    ("text-matches", true) => {
                        let (arg, end_offset) =
                            consume_balanced_parens(rest, pseudo.open_paren_idx)?;
                        filters.push(parse_text_matches_args(arg)?);
                        i += end_offset;
                    }
                    _ => {
                        if pseudo.is_function {
                            let (_, end_offset) =
                                consume_balanced_parens(rest, pseudo.open_paren_idx)?;
                            base.push_str(&rest[..end_offset]);
                            i += end_offset;
                        } else {
                            base.push_str(&rest[..pseudo.prefix_len]);
                            i += pseudo.prefix_len;
                        }
                    }
                }
            }
            _ => {
                base.push(ch);
                i += ch_len;
            }
        }
    }

    Ok((trim_unescaped_css(&base).to_owned(), filters))
}

fn consume_balanced_parens(rest: &str, open_idx: usize) -> Result<(&str, usize), LocatorError> {
    let bytes = rest.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = open_idx;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(rest, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\\' {
            i = advance_css_escape(rest, i);
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Ok((&rest[open_idx + 1..i], i + 1));
                }
            }
            _ => {}
        }
        i += 1;
    }
    Err(LocatorError::Syntax("unclosed pseudo-class '('".to_owned()))
}

fn parse_pseudo_text_arg(arg: &str, force_exact: bool) -> Result<TextMatcher, LocatorError> {
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        return Err(LocatorError::Syntax(
            "empty text pseudo-class argument".to_owned(),
        ));
    }
    if (trimmed.starts_with('"') || trimmed.starts_with('\'')) && is_single_quoted_literal(trimmed)
    {
        let value = unescape_quoted(trimmed)?;
        return Ok(if force_exact {
            TextMatcher::Exact { value }
        } else {
            TextMatcher::SubstringCaseInsensitive { value }
        });
    }
    if let Some((pattern, flags)) = parse_regex_literal(trimmed)? {
        return Ok(TextMatcher::Regex { pattern, flags });
    }
    Ok(if force_exact {
        TextMatcher::Exact {
            value: trimmed.to_owned(),
        }
    } else {
        TextMatcher::SubstringCaseInsensitive {
            value: trimmed.to_owned(),
        }
    })
}

fn parse_pseudo_exact_arg(arg: &str) -> Result<String, LocatorError> {
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        return Err(LocatorError::Syntax("empty :text-is argument".to_owned()));
    }
    if (trimmed.starts_with('"') || trimmed.starts_with('\'')) && is_single_quoted_literal(trimmed)
    {
        unescape_quoted(trimmed)
    } else {
        Ok(trimmed.to_owned())
    }
}

fn parse_text_matches_args(arg: &str) -> Result<CssFilter, LocatorError> {
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        return Err(LocatorError::Syntax(
            "empty :text-matches argument".to_owned(),
        ));
    }
    if let Ok((pat_raw, flags_raw)) = split_last_top_level_comma(trimmed) {
        let pattern = unquote_attr_value(pat_raw.trim())?;
        let flags = unquote_attr_value(flags_raw.trim())?;
        if !flags
            .bytes()
            .all(|b| matches!(b, b'i' | b'm' | b's' | b'u'))
        {
            return Err(LocatorError::Syntax(format!(
                "unsupported :text-matches flags `{flags}`"
            )));
        }
        return Ok(CssFilter::TextMatches { pattern, flags });
    }
    let pattern = unquote_attr_value(trimmed)?;
    Ok(CssFilter::TextMatches {
        pattern,
        flags: String::new(),
    })
}

const ARIA_CHECKED_ROLES: &[&str] = &[
    "checkbox",
    "menuitemcheckbox",
    "option",
    "radio",
    "switch",
    "menuitemradio",
    "treeitem",
];
const ARIA_PRESSED_ROLES: &[&str] = &["button"];
const ARIA_SELECTED_ROLES: &[&str] = &[
    "gridcell",
    "option",
    "row",
    "tab",
    "rowheader",
    "columnheader",
    "treeitem",
];
const ARIA_EXPANDED_ROLES: &[&str] = &[
    "application",
    "button",
    "checkbox",
    "combobox",
    "gridcell",
    "link",
    "listbox",
    "menuitem",
    "row",
    "rowheader",
    "tab",
    "treeitem",
    "columnheader",
    "menuitemcheckbox",
    "menuitemradio",
    "switch",
];
const ARIA_LEVEL_ROLES: &[&str] = &["heading", "listitem", "row", "treeitem"];

struct ParsedRoleAttr<'a> {
    key: &'a str,
    op_val: Option<(&'a str, &'a str)>,
}

fn split_role_attr_op(inner: &str) -> Result<ParsedRoleAttr<'_>, LocatorError> {
    let bytes = inner.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'-' | b'_')) {
        i += 1;
    }
    let key = inner[..i].trim();
    if key.is_empty() {
        return Err(LocatorError::Syntax("empty role attribute name".to_owned()));
    }
    let rest = inner[i..].trim();
    if rest.is_empty() {
        return Ok(ParsedRoleAttr { key, op_val: None });
    }
    for op in ["*=", "^=", "$=", "|=", "~=", "="] {
        if let Some(val) = rest.strip_prefix(op) {
            return Ok(ParsedRoleAttr {
                key,
                op_val: Some((op, val.trim())),
            });
        }
    }
    Err(LocatorError::Syntax(format!(
        "invalid operator in role attribute `{inner}`"
    )))
}

fn validate_role_attr_for_role(
    attr: &str,
    allowed: &[&str],
    role: &str,
) -> Result<(), LocatorError> {
    if !allowed.contains(&role) {
        return Err(LocatorError::Syntax(format!(
            "role attribute `{attr}` is not supported for role `{role}`"
        )));
    }
    Ok(())
}

impl RoleLocator {
    fn parse(raw: &str) -> Result<Self, LocatorError> {
        let trimmed = raw.trim();
        let role_end = trimmed.find('[').unwrap_or(trimmed.len());
        let role = trimmed[..role_end].trim().to_ascii_lowercase();
        if role.is_empty()
            || !role
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(LocatorError::Syntax(format!("invalid role name `{role}`")));
        }

        let mut attrs: BTreeMap<String, Option<(String, String)>> = BTreeMap::new();
        let mut rest = trimmed[role_end..].trim();
        while !rest.is_empty() {
            if !rest.starts_with('[') {
                return Err(LocatorError::Syntax(format!(
                    "expected `[` in role locator, got `{rest}`"
                )));
            }
            let (inner, consumed) = consume_balanced_brackets(rest)?;
            let inner = inner.trim();
            let parsed_attr = split_role_attr_op(inner)?;
            let key = parsed_attr.key.to_ascii_lowercase();
            let entry = parsed_attr
                .op_val
                .map(|(op, v)| (op.to_owned(), v.to_owned()));
            if attrs.insert(key.clone(), entry).is_some() {
                return Err(LocatorError::Syntax(format!(
                    "duplicate role attribute `{key}`"
                )));
            }
            rest = rest[consumed..].trim();
        }

        let require_eq_or_truthy =
            |key: &str, entry: Option<(String, String)>| -> Result<String, LocatorError> {
                match entry {
                    None => Ok("true".to_owned()),
                    Some((op, val)) if op == "=" => Ok(val),
                    Some((op, _)) => Err(LocatorError::Syntax(format!(
                        "role attribute `{key}` does not support operator `{op}`"
                    ))),
                }
            };

        let include_hidden = match attrs.remove("include-hidden") {
            Some(entry) => parse_bool_attr(
                "include-hidden",
                &require_eq_or_truthy("include-hidden", entry)?,
            )?,
            None => false,
        };
        let checked = match attrs.remove("checked") {
            Some(entry) => {
                validate_role_attr_for_role("checked", ARIA_CHECKED_ROLES, &role)?;
                Some(parse_tristate_attr(
                    "checked",
                    &require_eq_or_truthy("checked", entry)?,
                )?)
            }
            None => None,
        };
        let pressed = match attrs.remove("pressed") {
            Some(entry) => {
                validate_role_attr_for_role("pressed", ARIA_PRESSED_ROLES, &role)?;
                Some(parse_tristate_attr(
                    "pressed",
                    &require_eq_or_truthy("pressed", entry)?,
                )?)
            }
            None => None,
        };
        let disabled = match attrs.remove("disabled") {
            Some(entry) => Some(parse_bool_attr(
                "disabled",
                &require_eq_or_truthy("disabled", entry)?,
            )?),
            None => None,
        };
        let selected = match attrs.remove("selected") {
            Some(entry) => {
                validate_role_attr_for_role("selected", ARIA_SELECTED_ROLES, &role)?;
                Some(parse_bool_attr(
                    "selected",
                    &require_eq_or_truthy("selected", entry)?,
                )?)
            }
            None => None,
        };
        let expanded = match attrs.remove("expanded") {
            Some(entry) => {
                validate_role_attr_for_role("expanded", ARIA_EXPANDED_ROLES, &role)?;
                Some(parse_bool_attr(
                    "expanded",
                    &require_eq_or_truthy("expanded", entry)?,
                )?)
            }
            None => None,
        };
        let level = match attrs.remove("level") {
            Some(Some((op, v))) if op == "=" => {
                validate_role_attr_for_role("level", ARIA_LEVEL_ROLES, &role)?;
                let n: u8 = v
                    .parse()
                    .map_err(|_| LocatorError::Syntax(format!("invalid role level `{v}`")))?;
                Some(n)
            }
            Some(_) => {
                return Err(LocatorError::Syntax(
                    "`level` role attribute requires `=<number>`".to_owned(),
                ));
            }
            None => None,
        };
        let name = match attrs.remove("name") {
            Some(Some((op, v))) => Some(parse_role_name_matcher(&op, &v)?),
            Some(None) => {
                return Err(LocatorError::Syntax(
                    "`name` role attribute must have a value".to_owned(),
                ));
            }
            None => None,
        };

        if let Some((unknown, _)) = attrs.into_iter().next() {
            return Err(LocatorError::Syntax(format!(
                "unknown role attribute `{unknown}`"
            )));
        }

        Ok(Self {
            role,
            name,
            checked,
            disabled,
            selected,
            expanded,
            pressed,
            level,
            include_hidden,
        })
    }
}

fn consume_balanced_brackets(rest: &str) -> Result<(&str, usize), LocatorError> {
    let bytes = rest.as_bytes();
    let mut quote: Option<u8> = None;
    let mut in_regex = false;
    let mut i = 1usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(rest, i);
                continue;
            }
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if in_regex {
            if b == b'\\' && i + 1 < bytes.len() {
                i = advance_escape(rest, i);
                continue;
            }
            if b == b'/' {
                in_regex = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'/' if i > 1 && bytes[i - 1] == b'=' => in_regex = true,
            b']' => return Ok((&rest[1..i], i + 1)),
            _ => {}
        }
        i += 1;
    }
    Err(LocatorError::Syntax(
        "unclosed '[' in role locator".to_owned(),
    ))
}

fn parse_bool_attr(key: &str, raw: &str) -> Result<bool, LocatorError> {
    match raw {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(LocatorError::Syntax(format!(
            "invalid boolean value `{other}` for role attribute `{key}`"
        ))),
    }
}

fn parse_tristate_attr(key: &str, raw: &str) -> Result<TriState, LocatorError> {
    match raw {
        "true" => Ok(TriState::True),
        "false" => Ok(TriState::False),
        "mixed" => Ok(TriState::Mixed),
        other => Err(LocatorError::Syntax(format!(
            "invalid tri-state value `{other}` for role attribute `{key}`"
        ))),
    }
}

fn parse_role_name_matcher(op_str: &str, raw: &str) -> Result<RoleNameMatcher, LocatorError> {
    let op = match op_str {
        "=" => RoleNameOp::Equals,
        "*=" => RoleNameOp::Contains,
        "^=" => RoleNameOp::StartsWith,
        "$=" => RoleNameOp::EndsWith,
        "|=" => RoleNameOp::DashPrefix,
        "~=" => RoleNameOp::Word,
        other => {
            return Err(LocatorError::Syntax(format!(
                "unsupported role name operator `{other}`"
            )));
        }
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LocatorError::Syntax("empty role name value".to_owned()));
    }
    if let Some((pattern, flags)) = parse_regex_literal(trimmed)? {
        if op != RoleNameOp::Equals {
            return Err(LocatorError::Syntax(format!(
                "cannot use operator `{op_str}` with regular expression"
            )));
        }
        return Ok(RoleNameMatcher::Regex { pattern, flags });
    }
    // Raw Playwright `role=` defaults to case-sensitive whole equality (`createRoleEngine(false)`):
    // `"Save"` and `"Save"s`/`S` => case_sensitive: true; `"Save"i`/`I` => case_sensitive: false.
    let (body, case_sensitive) =
        if trimmed.len() > 2 && matches!(trimmed.as_bytes().last(), Some(b'i' | b'I')) {
            let candidate = trimmed[..trimmed.len() - 1].trim_end();
            if is_single_quoted_literal(candidate) {
                (candidate, false)
            } else {
                (trimmed, true)
            }
        } else if trimmed.len() > 2 && matches!(trimmed.as_bytes().last(), Some(b's' | b'S')) {
            let candidate = trimmed[..trimmed.len() - 1].trim_end();
            if is_single_quoted_literal(candidate) {
                (candidate, true)
            } else {
                (trimmed, true)
            }
        } else {
            (trimmed, true)
        };
    let value = unquote_attr_value(body)?;
    Ok(RoleNameMatcher::String {
        op,
        value,
        case_sensitive,
    })
}

/// Shared browser-side JavaScript helper that resolves [`ParsedLocator`] JSON objects
/// against the live DOM (piercing open shadow roots where required), computes W3C AccName 1.2
/// accessible names, checks visibility, and performs deep shadow-piercing hit-testing.
pub const JS_LOCATOR_ENGINE: &str = r#"
function __ouNormText(s) {
  return String(s ?? '').replace(/\s+/g, ' ').trim();
}

function __ouVisible(el) {
  if (!el || !el.isConnected) return false;
  let cur = el;
  while (cur) {
    if (cur.nodeType === 1) {
      const s = window.getComputedStyle(cur);
      if (!s || s.display === 'none' || s.visibility === 'hidden' || s.visibility === 'collapse') return false;
    }
    cur = cur.parentNode || (cur.host ? cur.host : null);
  }
  const r = el.getBoundingClientRect();
  return r.width > 0 && r.height > 0;
}

function __ouIsAccHiddenSelf(el) {
  if (!el || el.nodeType !== 1) return false;
  if (el.getAttribute('aria-hidden') === 'true') return true;
  if (el.hidden) return true;
  const s = window.getComputedStyle(el);
  if (!s || s.display === 'none' || s.visibility === 'hidden' || s.visibility === 'collapse') return true;
  return false;
}

function __ouIsAccHiddenTree(el) {
  let cur = el;
  while (cur) {
    if (cur.nodeType === 1 && __ouIsAccHiddenSelf(cur)) return true;
    cur = cur.parentNode || (cur.host ? cur.host : null);
  }
  return false;
}

function __ouMatchText(text, matcher) {
  const norm = __ouNormText(text);
  if (matcher.kind === 'exact') {
    return norm === __ouNormText(matcher.value);
  }
  if (matcher.kind === 'substring_case_insensitive') {
    return norm.toLowerCase().includes(__ouNormText(matcher.value).toLowerCase());
  }
  if (matcher.kind === 'regex') {
    return new RegExp(matcher.pattern, matcher.flags).test(norm);
  }
  return false;
}

function __ouCollectRoots(root, pierce) {
  const roots = [root];
  if (!pierce) return roots;
  const queue = [root];
  const seen = new Set([root]);
  while (queue.length > 0) {
    const cur = queue.shift();
    if (cur && cur.shadowRoot && !seen.has(cur.shadowRoot)) {
      seen.add(cur.shadowRoot);
      roots.push(cur.shadowRoot);
      queue.push(cur.shadowRoot);
    }
    const children = cur && cur.querySelectorAll ? cur.querySelectorAll('*') : [];
    for (const el of children) {
      if (el.shadowRoot && !seen.has(el.shadowRoot)) {
        seen.add(el.shadowRoot);
        roots.push(el.shadowRoot);
        queue.push(el.shadowRoot);
      }
    }
  }
  return roots;
}

function __ouElementText(el) {
  if (el instanceof HTMLInputElement && (el.type === 'button' || el.type === 'submit' || el.type === 'reset')) {
    return el.value || '';
  }
  return el.innerText ?? el.textContent ?? '';
}

function __ouApplyCssFilters(els, filters, pierce) {
  let out = els;
  for (const f of filters) {
    if (f.kind === 'visible') {
      out = out.filter(__ouVisible);
    } else if (f.kind === 'has_text') {
      out = out.filter((el) => __ouMatchText(__ouElementText(el), f.matcher));
    } else if (f.kind === 'text') {
      const matching = out.filter((el) => __ouMatchText(__ouElementText(el), f.matcher));
      out = matching.filter((el) => !matching.some((o) => o !== el && el.contains(o)));
    } else if (f.kind === 'text_is') {
      const target = __ouNormText(f.exact);
      out = out.filter((el) => __ouNormText(__ouElementText(el)) === target);
    } else if (f.kind === 'text_matches') {
      const re = new RegExp(f.pattern, f.flags);
      out = out.filter((el) => re.test(__ouNormText(__ouElementText(el))));
    } else if (f.kind === 'has') {
      out = out.filter((el) => __ouResolveCssLocator([el], f.inner).length > 0);
    } else if (f.kind === 'not') {
      const step = f.inner.steps[0];
      out = out.filter((el) => {
        if (step.base !== '*' && !el.matches(step.base)) return true;
        return __ouApplyCssFilters([el], step.filters, f.inner.pierce_shadow).length === 0;
      });
    }
  }
  return out;
}

function __ouResolveCssLocator(initialScopes, cssLoc) {
  let scopes = initialScopes;
  for (const step of cssLoc.steps) {
    const next = [];
    const seen = new Set();
    for (const scope of scopes) {
      const roots = __ouCollectRoots(scope, cssLoc.pierce_shadow);
      for (const r of roots) {
        if (!r.querySelectorAll) continue;
        for (const el of r.querySelectorAll(step.base)) {
          if (!seen.has(el)) {
            seen.add(el);
            next.push(el);
          }
        }
      }
    }
    scopes = __ouApplyCssFilters(next, step.filters, cssLoc.pierce_shadow);
  }
  if (cssLoc.nth_match !== null && cssLoc.nth_match !== undefined) {
    const idx = cssLoc.nth_match - 1;
    scopes = idx >= 0 && idx < scopes.length ? [scopes[idx]] : [];
  }
  return scopes;
}

function __ouQueryTextInScope(scope, matcher, pierce) {
  const roots = __ouCollectRoots(scope, pierce);
  const candidates = [];
  const seen = new Set();
  for (const r of roots) {
    if (!r.querySelectorAll) continue;
    for (const el of r.querySelectorAll('*')) {
      if (seen.has(el)) continue;
      if (el.tagName === 'SCRIPT' || el.tagName === 'STYLE' || el.tagName === 'NOSCRIPT') continue;
      if (__ouMatchText(__ouElementText(el), matcher)) {
        seen.add(el);
        candidates.push(el);
      }
    }
  }
  // Playwright text= returns deepest matching elements (exclude ancestors of a matching descendant).
  return candidates.filter((el) => !candidates.some((other) => other !== el && el.contains(other)));
}

function __ouParseCssContent(raw) {
  if (!raw || raw === 'none' || raw === 'normal' || raw === '""' || raw === "''") return '';
  // CSS alt-text syntax: `"icon" / "Accessible Alt"` -> prefer alt text after unquoted `/`.
  let slashIdx = -1;
  let quote = null;
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i];
    if (quote) {
      if (ch === '\\') { i++; continue; }
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'") quote = ch;
    else if (ch === '/') { slashIdx = i; break; }
  }
  const segment = slashIdx >= 0 ? raw.slice(slashIdx + 1) : raw;
  let out = '';
  let i = 0;
  while (i < segment.length) {
    const ch = segment[i];
    if (ch === '"' || ch === "'") {
      const q = ch;
      i++;
      while (i < segment.length) {
        if (segment[i] === '\\' && i + 1 < segment.length) {
          out += segment[i + 1];
          i += 2;
          continue;
        }
        if (segment[i] === q) { i++; break; }
        out += segment[i++];
      }
    } else {
      i++;
    }
  }
  return out;
}

function __ouPseudoContent(el, pseudo) {
  try {
    const s = window.getComputedStyle(el, pseudo);
    if (!s || s.display === 'none' || s.visibility === 'hidden' || s.visibility === 'collapse') return '';
    return __ouParseCssContent(s.content);
  } catch (_) {
    return '';
  }
}

function __ouIsInlineDisplay(el) {
  const s = window.getComputedStyle(el);
  if (!s) return true;
  return s.display === 'inline' || s.display === 'inline-block' || s.display === 'inline-flex' || s.display === 'inline-grid' || s.display === 'contents';
}

function __ouImplicitRole(el) {
  const explicit = el.getAttribute('role');
  if (explicit) return explicit.trim().split(/\s+/)[0].toLowerCase();
  const tag = el.tagName.toLowerCase();
  if (tag === 'button') return 'button';
  if (tag === 'a' && el.hasAttribute('href')) return 'link';
  if (tag === 'textarea') return 'textbox';
  if (tag === 'select') return el.multiple || el.size > 1 ? 'listbox' : 'combobox';
  if (tag === 'option') return 'option';
  if (tag === 'input') {
    const t = (el.getAttribute('type') || 'text').toLowerCase();
    if (t === 'button' || t === 'submit' || t === 'reset' || t === 'image') return 'button';
    if (t === 'checkbox') return 'checkbox';
    if (t === 'radio') return 'radio';
    if (t === 'search') return 'searchbox';
    if (t === 'number') return 'spinbutton';
    if (t === 'range') return 'slider';
    if (t === 'hidden') return '';
    return 'textbox';
  }
  if (/^h[1-6]$/.test(tag)) return 'heading';
  if (tag === 'img') return el.getAttribute('alt') === '' ? 'presentation' : 'img';
  if (tag === 'nav') return 'navigation';
  if (tag === 'main') return 'main';
  if (tag === 'ul' || tag === 'ol') return 'list';
  if (tag === 'li') return 'listitem';
  if (tag === 'table') return 'table';
  if (tag === 'tr') return 'row';
  if (tag === 'td') return 'cell';
  if (tag === 'th') return 'columnheader';
  if (tag === 'dialog') return 'dialog';
  if (tag === 'form') return 'form';
  if (tag === 'fieldset') return 'group';
  if (tag === 'figure') return 'figure';
  if (tag === 'progress') return 'progressbar';
  if (tag === 'article') return 'article';
  if (tag === 'aside') return 'complementary';
  if (tag === 'header' && !el.closest('article,aside,main,nav,section')) return 'banner';
  if (tag === 'footer' && !el.closest('article,aside,main,nav,section')) return 'contentinfo';
  if (tag === 'section' && (el.getAttribute('aria-label') || el.getAttribute('aria-labelledby'))) return 'region';
  return '';
}

const __OU_NAME_FROM_CONTENT_ROLES = new Set([
  'button', 'cell', 'checkbox', 'columnheader', 'gridcell', 'heading', 'link',
  'menuitem', 'menuitemcheckbox', 'menuitemradio', 'option', 'radio', 'row',
  'rowheader', 'switch', 'tab', 'tooltip', 'treeitem'
]);

function __ouAccNameInner(el, visited, insideLabelledBy, includeHidden) {
  if (!el || el.nodeType !== 1) return '';
  if (visited.has(el)) return '';
  if (!includeHidden && __ouIsAccHiddenSelf(el)) return '';
  visited.add(el);

  try {
    // Step 2B: aria-labelledby (only at top level, never chained inside another labelledby).
    if (!insideLabelledBy) {
      const labelledBy = el.getAttribute('aria-labelledby');
      if (labelledBy && labelledBy.trim()) {
        const root = el.getRootNode();
        const parts = [];
        for (const id of labelledBy.trim().split(/\s+/)) {
          const ref = (root && root.getElementById ? root.getElementById(id) : null) || document.getElementById(id);
          if (!ref) continue;
          const refHidden = __ouIsAccHiddenSelf(ref);
          const refVisited = new Set(visited);
          // Per W3C AccName 1.2: a directly referenced element is traversed even if hidden.
          const part = __ouAccNameInner(ref, refVisited, true, includeHidden || refHidden);
          if (part) parts.push(part);
        }
        const joined = __ouNormText(parts.join(' '));
        if (joined) return joined;
      }
    }

    // Step 2C: aria-label takes precedence over native labels and text content (including on
    // elements referenced via aria-labelledby).
    const ariaLabel = el.getAttribute('aria-label');
    if (ariaLabel && ariaLabel.trim()) {
      return __ouNormText(ariaLabel);
    }

    // Step 2D: Host-language native labeling.
    const tag = el.tagName.toLowerCase();
    if (!insideLabelledBy) {
      if (el.labels && el.labels.length > 0) {
        const parts = [];
        for (const lbl of Array.from(el.labels)) {
          const part = __ouAccNameInner(lbl, new Set(visited), true, includeHidden);
          if (part) parts.push(part);
        }
        const joined = __ouNormText(parts.join(' '));
        if (joined) return joined;
      }
      if (el.id) {
        const root = el.getRootNode();
        const lbl = root && root.querySelector ? root.querySelector(`label[for="${CSS.escape(el.id)}"]`) : null;
        if (lbl) {
          const part = __ouAccNameInner(lbl, new Set(visited), true, includeHidden);
          if (part) return part;
        }
      }
    }

    if (tag === 'fieldset') {
      const legend = Array.from(el.children).find((c) => c.tagName === 'LEGEND');
      if (legend) {
        const name = __ouAccNameInner(legend, new Set(visited), true, includeHidden);
        if (name) return name;
      }
    }
    if (tag === 'table') {
      const caption = Array.from(el.children).find((c) => c.tagName === 'CAPTION');
      if (caption) {
        const name = __ouAccNameInner(caption, new Set(visited), true, includeHidden);
        if (name) return name;
      }
    }
    if (tag === 'figure') {
      const figcaption = Array.from(el.children).find((c) => c.tagName === 'FIGCAPTION');
      if (figcaption) {
        const name = __ouAccNameInner(figcaption, new Set(visited), true, includeHidden);
        if (name) return name;
      }
    }
    if (tag === 'img' || tag === 'area') {
      const alt = el.getAttribute('alt');
      if (alt !== null) return __ouNormText(alt);
    }
    if (tag === 'input') {
      const t = (el.getAttribute('type') || 'text').toLowerCase();
      if (t === 'image') {
        const alt = el.getAttribute('alt');
        if (alt && alt.trim()) return __ouNormText(alt);
        if (el.value && el.value.trim()) return __ouNormText(el.value);
        return 'Submit';
      }
      if (t === 'button' || t === 'submit' || t === 'reset') {
        if (el.hasAttribute('value')) return __ouNormText(el.value);
        if (t === 'submit') return 'Submit';
        if (t === 'reset') return 'Reset';
      }
    }
    if (tag === 'svg') {
      const titleEl = Array.from(el.children).find((c) => c.tagName.toLowerCase() === 'title');
      if (titleEl) return __ouNormText(titleEl.textContent);
    }

    // Step 2E: Embedded form controls inside a label / aria-labelledby traversal.
    if (insideLabelledBy) {
      if (tag === 'input') {
        const t = (el.getAttribute('type') || 'text').toLowerCase();
        if (!['button', 'submit', 'reset', 'image', 'checkbox', 'radio', 'hidden'].includes(t)) {
          return __ouNormText(el.value);
        }
      } else if (tag === 'textarea') {
        return __ouNormText(el.value);
      } else if (tag === 'select') {
        const sel = Array.from(el.selectedOptions || []).map((o) => __ouNormText(o.textContent)).filter(Boolean);
        return __ouNormText(sel.join(' '));
      }
    }

    // Step 2F: Name from content (including CSS ::before / ::after generated text).
    const role = __ouImplicitRole(el);
    if (insideLabelledBy || __OU_NAME_FROM_CONTENT_ROLES.has(role)) {
      let acc = __ouPseudoContent(el, '::before');
      const walkChildren = (parent) => {
        const nodes = parent.nodeType === 1 && parent.tagName === 'SLOT' && parent.assignedNodes
          ? parent.assignedNodes({ flatten: true })
          : Array.from(parent.childNodes || []);
        for (const child of nodes) {
          if (child.nodeType === 3) {
            acc += child.nodeValue || '';
          } else if (child.nodeType === 1) {
            const ctag = child.tagName;
            if (ctag === 'SCRIPT' || ctag === 'STYLE' || ctag === 'NOSCRIPT' || ctag === 'TEMPLATE') continue;
            if (!includeHidden && __ouIsAccHiddenSelf(child)) continue;
            const childText = __ouAccNameInner(child, visited, true, includeHidden);
            if (childText) {
              const pad = !__ouIsInlineDisplay(child);
              if (pad) acc += ' ';
              acc += childText;
              if (pad) acc += ' ';
            }
          }
        }
      };
      if (el.shadowRoot) {
        walkChildren(el.shadowRoot);
      } else {
        walkChildren(el);
      }
      acc += __ouPseudoContent(el, '::after');
      const norm = __ouNormText(acc);
      if (norm) return norm;
    }

    // Step 2I: title takes precedence over placeholder per HTML-AAM / Playwright.
    const title = el.getAttribute('title');
    if (title && title.trim()) return __ouNormText(title);

    if (tag === 'input' || tag === 'textarea') {
      const placeholder = el.getAttribute('placeholder');
      if (placeholder && placeholder.trim()) return __ouNormText(placeholder);
    }

    return '';
  } finally {
    visited.delete(el);
  }
}

function __ouAccessibleName(el, includeHidden) {
  return __ouAccNameInner(el, new Set(), false, Boolean(includeHidden));
}

const __OU_ARIA_DISABLED_ROLES = new Set([
  'application', 'button', 'composite', 'gridcell', 'group', 'input', 'link',
  'menuitem', 'scrollbar', 'separator', 'tab', 'checkbox', 'columnheader',
  'combobox', 'grid', 'listbox', 'menu', 'menubar', 'menuitemcheckbox',
  'menuitemradio', 'option', 'radio', 'radiogroup', 'row', 'rowheader',
  'searchbox', 'select', 'slider', 'spinbutton', 'switch', 'tablist',
  'textbox', 'toolbar', 'tree', 'treegrid', 'treeitem'
]);
const __OU_ARIA_CHECKED_ROLES = new Set([
  'checkbox', 'menuitemcheckbox', 'option', 'radio', 'switch', 'menuitemradio', 'treeitem'
]);
const __OU_ARIA_SELECTED_ROLES = new Set([
  'gridcell', 'option', 'row', 'tab', 'rowheader', 'columnheader', 'treeitem'
]);
const __OU_ARIA_EXPANDED_ROLES = new Set([
  'application', 'button', 'checkbox', 'combobox', 'gridcell', 'link', 'listbox',
  'menuitem', 'row', 'rowheader', 'tab', 'treeitem', 'columnheader',
  'menuitemcheckbox', 'menuitemradio', 'switch'
]);
const __OU_ARIA_READONLY_ROLES = new Set([
  'checkbox', 'combobox', 'grid', 'gridcell', 'listbox', 'radiogroup', 'slider',
  'spinbutton', 'textbox', 'columnheader', 'rowheader', 'searchbox', 'switch', 'treegrid'
]);

function __ouParentOrShadowHost(el) {
  if (!el) return null;
  if (el.parentElement) return el.parentElement;
  const root = el.getRootNode && el.getRootNode();
  return root && root.host ? root.host : null;
}

function __ouBelongsToDisabledOptGroup(el) {
  return el.tagName === 'OPTION' && Boolean(el.closest && el.closest('optgroup[disabled]'));
}

function __ouBelongsToDisabledFieldSet(el) {
  const fs = el.closest && el.closest('fieldset[disabled]');
  if (!fs) return false;
  // HTML spec & Playwright: controls inside the first child <legend> of a disabled <fieldset>
  // remain enabled.
  const legend = fs.querySelector(':scope > legend');
  return !legend || !legend.contains(el);
}

function __ouIsNativelyDisabled(el) {
  const isControl = ['BUTTON', 'INPUT', 'SELECT', 'TEXTAREA', 'OPTION', 'OPTGROUP'].includes(el.tagName);
  return isControl && (el.hasAttribute('disabled') || __ouBelongsToDisabledOptGroup(el) || __ouBelongsToDisabledFieldSet(el));
}

function __ouHasExplicitAriaDisabled(el, isAncestor) {
  if (!el || el.nodeType !== 1) return false;
  if (isAncestor || __OU_ARIA_DISABLED_ROLES.has(__ouImplicitRole(el))) {
    const attr = (el.getAttribute('aria-disabled') || '').toLowerCase();
    if (attr === 'true') return true;
    if (attr === 'false') return false;
    return __ouHasExplicitAriaDisabled(__ouParentOrShadowHost(el), true);
  }
  return false;
}

function __ouGetAriaDisabled(el) {
  return __ouIsNativelyDisabled(el) || __ouHasExplicitAriaDisabled(el, false);
}

function __ouGetAriaChecked(el) {
  if (el.tagName === 'INPUT' && el.indeterminate) return 'Mixed';
  if (el.tagName === 'INPUT' && (el.type === 'checkbox' || el.type === 'radio')) {
    return el.checked ? 'True' : 'False';
  }
  if (__OU_ARIA_CHECKED_ROLES.has(__ouImplicitRole(el))) {
    const checked = el.getAttribute('aria-checked');
    if (checked === 'true') return 'True';
    if (checked === 'mixed') return 'Mixed';
    return 'False';
  }
  return 'False';
}

function __ouGetAriaPressed(el) {
  if (__ouImplicitRole(el) === 'button') {
    const pressed = el.getAttribute('aria-pressed');
    if (pressed === 'true') return 'True';
    if (pressed === 'mixed') return 'Mixed';
  }
  return 'False';
}

function __ouGetAriaSelected(el) {
  if (el.tagName === 'OPTION') return Boolean(el.selected);
  if (__OU_ARIA_SELECTED_ROLES.has(__ouImplicitRole(el))) {
    return el.getAttribute('aria-selected') === 'true';
  }
  return false;
}

function __ouGetAriaExpanded(el) {
  if (el.tagName === 'DETAILS') return Boolean(el.open);
  if (__OU_ARIA_EXPANDED_ROLES.has(__ouImplicitRole(el))) {
    const expanded = el.getAttribute('aria-expanded');
    if (expanded === null) return undefined;
    return expanded === 'true';
  }
  return undefined;
}

function __ouMatchRoleName(accessibleName, matcher) {
  const norm = __ouNormText(accessibleName);
  if (matcher.kind === 'regex') {
    return new RegExp(matcher.pattern, matcher.flags).test(norm);
  }
  const objVal = matcher.case_sensitive ? norm : norm.toUpperCase();
  const rawTarget = __ouNormText(matcher.value);
  const attrVal = matcher.case_sensitive ? rawTarget : rawTarget.toUpperCase();
  if (matcher.op === 'equals') return objVal === attrVal;
  if (matcher.op === 'contains') return objVal.includes(attrVal);
  if (matcher.op === 'starts_with') return objVal.startsWith(attrVal);
  if (matcher.op === 'ends_with') return objVal.endsWith(attrVal);
  if (matcher.op === 'dash_prefix') return objVal === attrVal || objVal.startsWith(attrVal + '-');
  if (matcher.op === 'word') return objVal.split(' ').includes(attrVal);
  return false;
}

function __ouMatchRole(el, spec) {
  if (!spec.include_hidden) {
    if (!__ouVisible(el) || __ouIsAccHiddenTree(el)) return false;
  }
  if (__ouImplicitRole(el) !== spec.role) return false;
  if (spec.name && !__ouMatchRoleName(__ouAccessibleName(el, spec.include_hidden), spec.name)) return false;
  if (spec.disabled !== null && spec.disabled !== undefined) {
    if (__ouGetAriaDisabled(el) !== spec.disabled) return false;
  }
  if (spec.checked !== null && spec.checked !== undefined) {
    if (__ouGetAriaChecked(el) !== spec.checked) return false;
  }
  if (spec.pressed !== null && spec.pressed !== undefined) {
    if (__ouGetAriaPressed(el) !== spec.pressed) return false;
  }
  if (spec.selected !== null && spec.selected !== undefined) {
    if (__ouGetAriaSelected(el) !== spec.selected) return false;
  }
  if (spec.expanded !== null && spec.expanded !== undefined) {
    if (__ouGetAriaExpanded(el) !== spec.expanded) return false;
  }
  if (spec.level !== null && spec.level !== undefined) {
    const ariaLvl = parseInt(el.getAttribute('aria-level') || '', 10);
    const tagLvl = /^H([1-6])$/.test(el.tagName) ? parseInt(el.tagName[1], 10) : NaN;
    const lvl = Number.isNaN(ariaLvl) ? tagLvl : ariaLvl;
    if (lvl !== spec.level) return false;
  }
  return true;
}

function __ouResolveLocator(locator) {
  let scopes = [document];
  for (const part of locator.parts) {
    if (part.kind === 'nth') {
      const idx = part.index < 0 ? scopes.length + part.index : part.index;
      scopes = idx >= 0 && idx < scopes.length ? [scopes[idx]] : [];
      continue;
    }
    if (part.kind === 'css') {
      scopes = __ouResolveCssLocator(scopes, part);
      continue;
    }
    const next = [];
    const seen = new Set();
    const push = (el) => { if (el && el.nodeType === 1 && !seen.has(el)) { seen.add(el); next.push(el); } };
    for (const scope of scopes) {
      if (part.kind === 'text') {
        for (const el of __ouQueryTextInScope(scope, part.matcher, part.pierce_shadow)) push(el);
      } else if (part.kind === 'x_path') {
        const ctx = scope === document ? document : scope;
        const doc = ctx.ownerDocument || ctx;
        const expr = part.expr.startsWith('/') && ctx.nodeType !== Node.DOCUMENT_NODE
          ? '.' + part.expr
          : part.expr;
        const snap = doc.evaluate(expr, ctx, null, XPathResult.ORDERED_NODE_SNAPSHOT_TYPE, null);
        for (let i = 0; i < snap.snapshotLength; i++) push(snap.snapshotItem(i));
      } else if (part.kind === 'attr') {
        const roots = __ouCollectRoots(scope, part.pierce_shadow);
        for (const r of roots) {
          if (!r.querySelectorAll) continue;
          for (const el of r.querySelectorAll(`[${part.attr}]`)) {
            if (el.getAttribute(part.attr) === part.value) push(el);
          }
        }
      } else if (part.kind === 'role') {
        const roots = __ouCollectRoots(scope, true);
        for (const r of roots) {
          if (!r.querySelectorAll) continue;
          for (const el of r.querySelectorAll('*')) {
            if (__ouMatchRole(el, part)) push(el);
          }
        }
      }
    }
    scopes = next;
  }
  return scopes;
}

function __ouDeepElementFromPoint(x, y) {
  let el = document.elementFromPoint(x, y);
  while (el && el.shadowRoot) {
    const inner = el.shadowRoot.elementFromPoint(x, y);
    if (!inner || inner === el) break;
    el = inner;
  }
  return el;
}

function __ouContainsComposed(ancestor, node) {
  let cur = node;
  while (cur) {
    if (cur === ancestor) return true;
    if (cur.assignedSlot) {
      cur = cur.assignedSlot;
    } else if (cur.parentNode) {
      cur = cur.parentNode;
    } else if (cur.host) {
      cur = cur.host;
    } else {
      break;
    }
  }
  return false;
}

function __ouIsEditable(el) {
  if (!el || el.nodeType !== 1) return false;
  if (__ouGetAriaDisabled(el)) return false;
  if (__OU_ARIA_READONLY_ROLES.has(__ouImplicitRole(el)) && el.getAttribute('aria-readonly') === 'true') {
    return false;
  }
  if (el.isContentEditable) return true;
  const tag = el.tagName.toLowerCase();
  if (tag === 'textarea') return !el.readOnly;
  if (tag === 'input') {
    if (el.readOnly) return false;
    const t = (el.getAttribute('type') || 'text').toLowerCase();
    return ['', 'text', 'search', 'url', 'tel', 'email', 'password', 'number', 'date', 'time', 'datetime-local', 'month', 'week'].includes(t);
  }
  return false;
}

function __ouActiveElementDeep() {
  let el = document.activeElement;
  while (el && el.shadowRoot && el.shadowRoot.activeElement) {
    el = el.shadowRoot.activeElement;
  }
  return el;
}

function __ouEditingHost(node) {
  let cur = node && node.nodeType === 1 ? node : (node ? node.parentElement : null);
  let host = null;
  while (cur && cur.nodeType === 1) {
    if (!cur.isContentEditable) break;
    host = cur;
    cur = cur.parentElement;
  }
  return host;
}

function __ouOwnsEditingFocus(el) {
  const active = __ouActiveElementDeep();
  if (!active || active.nodeType !== 1) return false;
  if (!el.isContentEditable) {
    return active === el;
  }
  const activeTag = active.tagName;
  if (activeTag === 'INPUT' || activeTag === 'TEXTAREA' || activeTag === 'SELECT') {
    return false;
  }
  const targetHost = __ouEditingHost(el);
  const activeHost = __ouEditingHost(active);
  return Boolean(targetHost && activeHost === targetHost && __ouContainsComposed(el, active));
}
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_css_and_shadow_vs_light() {
        let css = ParsedLocator::parse("#name").unwrap();
        assert_eq!(css.parts.len(), 1);
        assert!(matches!(
            &css.parts[0],
            LocatorPart::Css(c)
                if c.steps.len() == 1
                    && c.steps[0].base == "#name"
                    && c.pierce_shadow
                    && c.steps[0].filters.is_empty()
        ));

        let light = ParsedLocator::parse("css:light=.item").unwrap();
        assert!(matches!(
            &light.parts[0],
            LocatorPart::Css(c) if c.steps[0].base == ".item" && !c.pierce_shadow
        ));

        let light_pseudo = ParsedLocator::parse(":light(.item)").unwrap();
        assert!(matches!(
            &light_pseudo.parts[0],
            LocatorPart::Css(c) if c.steps[0].base == ".item" && !c.pierce_shadow
        ));
    }

    #[test]
    fn parses_chained_locators_text_xpath_role_attr_and_nth() {
        let loc = ParsedLocator::parse(
            r##"form#signup >> role=button[name="Save"i][disabled=false] >> nth=0"##,
        )
        .unwrap();
        assert_eq!(loc.parts.len(), 3);
        assert!(matches!(
            &loc.parts[0],
            LocatorPart::Css(c) if c.steps[0].base == "form#signup"
        ));
        assert!(matches!(
            &loc.parts[1],
            LocatorPart::Role(r)
                if r.role == "button"
                    && r.disabled == Some(false)
                    && matches!(
                        &r.name,
                        Some(RoleNameMatcher::String {
                            op: RoleNameOp::Equals,
                            value,
                            case_sensitive: false
                        }) if value == "Save"
                    )
        ));

        // Raw role= separates operator (= vs *=) from case sensitivity (default sensitive, i insensitive).
        let exact_default = ParsedLocator::parse(r#"role=button[name="Save"]"#).unwrap();
        assert!(matches!(
            &exact_default.parts[0],
            LocatorPart::Role(r)
                if matches!(
                    &r.name,
                    Some(RoleNameMatcher::String {
                        op: RoleNameOp::Equals,
                        value,
                        case_sensitive: true
                    }) if value == "Save"
                )
        ));
        let contains_ci = ParsedLocator::parse(r#"role=button[name*="Save"i]"#).unwrap();
        assert!(matches!(
            &contains_ci.parts[0],
            LocatorPart::Role(r)
                if matches!(
                    &r.name,
                    Some(RoleNameMatcher::String {
                        op: RoleNameOp::Contains,
                        value,
                        case_sensitive: false
                    }) if value == "Save"
                )
        ));
        // Raw Playwright role= rejects unknown attrs like [exact=true] and mismatched role/attr combos.
        assert!(matches!(
            ParsedLocator::parse(r#"role=button[name="Save"][exact=true]"#),
            Err(LocatorError::Syntax(_))
        ));
        assert!(matches!(
            ParsedLocator::parse("role=button[checked=true]"),
            Err(LocatorError::Syntax(_))
        ));
        assert!(matches!(
            ParsedLocator::parse("role=button[bogus=true]"),
            Err(LocatorError::Syntax(_))
        ));
        assert!(matches!(
            ParsedLocator::parse("role=rowgroup[expanded=true]"),
            Err(LocatorError::Syntax(_))
        ));
        assert!(matches!(&loc.parts[2], LocatorPart::Nth(n) if n.index == 0));

        let xpath = ParsedLocator::parse("//button[@type='submit']").unwrap();
        assert!(matches!(
            &xpath.parts[0],
            LocatorPart::XPath(x) if x.expr == "//button[@type='submit']"
        ));

        let quoted = ParsedLocator::parse(r#""Save >> now""#).unwrap();
        assert_eq!(quoted.parts.len(), 1);
        assert!(matches!(
            &quoted.parts[0],
            LocatorPart::Text(t)
                if matches!(&t.matcher, TextMatcher::Exact { value } if value == "Save >> now")
        ));

        let testid = ParsedLocator::parse("data-testid=submit-btn").unwrap();
        assert!(matches!(
            &testid.parts[0],
            LocatorPart::Attr(a) if a.attr == "data-testid" && a.value == "submit-btn" && a.pierce_shadow
        ));
    }

    #[test]
    fn parses_playwright_css_extensions_middle_filters_and_shadow_has() {
        let loc = ParsedLocator::parse(r#"button:has-text("Save"):visible"#).unwrap();
        match &loc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, "button");
                assert_eq!(c.steps[0].filters.len(), 2);
                assert!(matches!(
                    &c.steps[0].filters[0],
                    CssFilter::HasText { matcher: TextMatcher::SubstringCaseInsensitive { value } } if value == "Save"
                ));
                assert_eq!(c.steps[0].filters[1], CssFilter::Visible);
                let json_lit = loc.to_json_literal();
                assert!(json_lit.contains("substring_case_insensitive"));
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Middle filter stays attached to `div`, NOT shifted to `button`.
        let middle = ParsedLocator::parse(r#"div:has-text("Card A") button"#).unwrap();
        match &middle.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 2);
                assert_eq!(c.steps[0].base, "div");
                assert_eq!(c.steps[0].filters.len(), 1);
                assert_eq!(c.steps[1].base, "button");
                assert!(c.steps[1].filters.is_empty());
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Shadow-piercing `:has(...)` and `:not(:has(...))` parse into recursive filters.
        let has_loc = ParsedLocator::parse("#sh-outer:has(.marker)").unwrap();
        match &has_loc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps[0].base, "#sh-outer");
                assert!(matches!(&c.steps[0].filters[0], CssFilter::Has { .. }));
            }
            other => panic!("unexpected part: {other:?}"),
        }
        let not_has = ParsedLocator::parse("div:not(:has(.marker))").unwrap();
        match &not_has.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps[0].base, "div");
                assert!(matches!(&c.steps[0].filters[0], CssFilter::Not { .. }));
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let nth = ParsedLocator::parse(r#":nth-match(li:text-is("Item 2"), 1)"#).unwrap();
        match &nth.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps[0].base, "li");
                assert_eq!(c.nth_match, Some(1));
                assert!(
                    matches!(&c.steps[0].filters[0], CssFilter::TextIs { exact } if exact == "Item 2")
                );
            }
            other => panic!("unexpected part: {other:?}"),
        }
    }

    #[test]
    fn rejects_unsupported_engines_layout_pseudos_and_unsafe_combinators_explicitly() {
        for sel in [
            "react=MyButton",
            "vue=Submit",
            "internal:testid=foo",
            "button:right-of(input)",
            "div:near(.label)",
            r#"div:has-text("Card") > button"#,
            r#"button:has-text("A"), button:has-text("B")"#,
            ":is(#sh-outer button.target)",
            "div:not(.outer .inner)",
            r#"div:is(button:has-text("Go"))"#,
            "#sh-outer:has(> .direct)",
        ] {
            assert!(
                matches!(ParsedLocator::parse(sel), Err(LocatorError::Unsupported(_))),
                "expected Unsupported for `{sel}`, got {:?}",
                ParsedLocator::parse(sel)
            );
        }

        // Plain compound `:is()` / `:not()` without combinators and light-DOM `:is()` stay valid.
        ParsedLocator::parse("#sh-outer :is(button.target, a.target)").unwrap();
        ParsedLocator::parse("#sh-outer button:not(.skip)").unwrap();
        ParsedLocator::parse("css:light=:is(.a .b, .c .d)").unwrap();
    }

    #[test]
    fn preserves_utf8_across_css_descendants_filters_quotes_escapes_and_non_latin_identifiers() {
        // Accented filter text must NOT be corrupted to Latin-1 mojibake ("CafÃ©").
        let cafe = ParsedLocator::parse(r#"button:has-text("Café")"#).unwrap();
        match &cafe.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, "button");
                assert!(matches!(
                    &c.steps[0].filters[0],
                    CssFilter::HasText {
                        matcher: TextMatcher::SubstringCaseInsensitive { value }
                    } if value == "Café"
                ));
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Multi-step non-Latin identifiers + accented descendant filter + exact CJK filter.
        let multi = ParsedLocator::parse(
            r#"div.日本語 section:has-text("Café") button.акция:text-is("送信")"#,
        )
        .unwrap();
        match &multi.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 3);
                assert_eq!(c.steps[0].base, "div.日本語");
                assert_eq!(c.steps[1].base, "section");
                assert!(matches!(
                    &c.steps[1].filters[0],
                    CssFilter::HasText {
                        matcher: TextMatcher::SubstringCaseInsensitive { value }
                    } if value == "Café"
                ));
                assert_eq!(c.steps[2].base, "button.акция");
                assert!(matches!(
                    &c.steps[2].filters[0],
                    CssFilter::TextIs { exact } if exact == "送信"
                ));
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Quoted UTF-8 attribute values and escaped UTF-8 characters remain intact.
        let attr = ParsedLocator::parse(r#"button[data-label="Crème brûlée"]:visible"#).unwrap();
        match &attr.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps[0].base, r#"button[data-label="Crème brûlée"]"#);
                assert_eq!(c.steps[0].filters, vec![CssFilter::Visible]);
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let escaped_utf8 =
            ParsedLocator::parse(r#"button[data-x="a\éb"]:has-text("a\"é")"#).unwrap();
        match &escaped_utf8.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps[0].base, r#"button[data-x="a\éb"]"#);
                assert!(matches!(
                    &c.steps[0].filters[0],
                    CssFilter::HasText {
                        matcher: TextMatcher::SubstringCaseInsensitive { value }
                    } if value == "a\"é"
                ));
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // UTF-8 inside :is() / :has() preserves valid compound forms and still rejects shadow combinators.
        let is_utf8 = ParsedLocator::parse("#café :is(button.привет, button.東京)").unwrap();
        match &is_utf8.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 2);
                assert_eq!(c.steps[0].base, "#café");
                assert_eq!(c.steps[1].base, ":is(button.привет, button.東京)");
            }
            other => panic!("unexpected part: {other:?}"),
        }
        assert!(matches!(
            ParsedLocator::parse("#café :is(.日本語 .акция)"),
            Err(LocatorError::Unsupported(_))
        ));
    }

    #[test]
    fn preserves_unquoted_css_escapes_across_structural_scans_and_filters() {
        // Escaped `:visible` inside an ID must stay raw in `base` with zero extracted filters,
        // never stripping `:visible` to turn `#café\:visible.primary` into `#café\.primary`.
        let esc_colon = ParsedLocator::parse(r"#café\:visible.primary").unwrap();
        match &esc_colon.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"#café\:visible.primary");
                assert!(c.steps[0].filters.is_empty());
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Escaped literal backslash followed by real `:visible` MUST extract `:visible`.
        let esc_bs = ParsedLocator::parse(r"#café\\:visible").unwrap();
        match &esc_bs.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"#café\\");
                assert_eq!(c.steps[0].filters, vec![CssFilter::Visible]);
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Escaped `:visible` in ID combined with a trailing real `:visible` filter.
        let esc_plus_real = ParsedLocator::parse(r"#café\:visible:visible").unwrap();
        match &esc_plus_real.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"#café\:visible");
                assert_eq!(c.steps[0].filters, vec![CssFilter::Visible]);
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Hex escapes with optional single whitespace terminator stay indivisible (NOT split into
        // descendant steps), while a second space starts a real descendant step.
        let hex_colon = ParsedLocator::parse(r"#café\3a visible.primary").unwrap();
        match &hex_colon.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"#café\3a visible.primary");
                assert!(c.steps[0].filters.is_empty());
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let hex_space = ParsedLocator::parse(r"#a\20 b.primary").unwrap();
        match &hex_space.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"#a\20 b.primary");
                assert!(c.steps[0].filters.is_empty());
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let hex_space_desc = ParsedLocator::parse(r#"#a\20  button:has-text("Café")"#).unwrap();
        match &hex_space_desc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 2);
                assert_eq!(c.steps[0].base, r"#a\20 ");
                assert!(c.steps[0].filters.is_empty());
                assert_eq!(c.steps[1].base, "button");
                assert_eq!(c.steps[1].filters.len(), 1);
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Escaped trailing space (`\ `) and escaped combinators (`\>`, `\+`) preserve raw bytes and
        // do not confuse descendant splitting or combinator rejection.
        let esc_trail_space = ParsedLocator::parse(r"#a\  span").unwrap();
        match &esc_trail_space.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 2);
                assert_eq!(c.steps[0].base, r"#a\ ");
                assert_eq!(c.steps[1].base, "span");
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let esc_gt_desc = ParsedLocator::parse(r"#a\> span").unwrap();
        match &esc_gt_desc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 2);
                assert_eq!(c.steps[0].base, r"#a\>");
                assert_eq!(c.steps[1].base, "span");
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let esc_plus_filter = ParsedLocator::parse(r"#a\+:visible").unwrap();
        match &esc_plus_filter.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"#a\+");
                assert_eq!(c.steps[0].filters, vec![CssFilter::Visible]);
            }
            other => panic!("unexpected part: {other:?}"),
        }

        // Nested/comma/paren/chain escapes stay intact and do not trigger false rejections.
        let comma_esc = ParsedLocator::parse(r"#café\:visible, #a\,b").unwrap();
        match &comma_esc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"#café\:visible, #a\,b");
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let is_esc = ParsedLocator::parse(r":is(#café\:visible, #a\20 b)").unwrap();
        match &is_esc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r":is(#café\:visible, #a\20 b)");
                assert!(c.steps[0].filters.is_empty());
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let not_esc = ParsedLocator::parse(r"button:not(#café\:visible)").unwrap();
        match &not_esc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"button:not(#café\:visible)");
                assert!(c.steps[0].filters.is_empty());
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let paren_esc = ParsedLocator::parse(r":has(#café\)x)").unwrap();
        match &paren_esc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, "*");
                assert!(matches!(
                    &c.steps[0].filters[0],
                    CssFilter::Has { inner } if inner.steps[0].base == r"#café\)x"
                ));
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let nth_esc = ParsedLocator::parse(r":nth-match(#a\,b, 1)").unwrap();
        match &nth_esc.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.nth_match, Some(1));
                assert_eq!(c.steps[0].base, r"#a\,b");
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let chain_esc = ParsedLocator::parse(r"#a\>>b >> #café\:visible.primary").unwrap();
        assert_eq!(chain_esc.parts.len(), 2);
        match (&chain_esc.parts[0], &chain_esc.parts[1]) {
            (LocatorPart::Css(a), LocatorPart::Css(b)) => {
                assert_eq!(a.steps[0].base, r"#a\>>b");
                assert_eq!(b.steps[0].base, r"#café\:visible.primary");
            }
            other => panic!("unexpected parts: {other:?}"),
        }

        // Unsupported forms remain fail-closed even when preceded by escaped identifiers.
        for unsup in [
            r"#café\:visible:left-of(button)",
            r#"#café\:visible > button:has-text("Café")"#,
            r":is(#café\:visible span)",
            r":is(#café\:visible:visible)",
        ] {
            assert!(
                matches!(
                    ParsedLocator::parse(unsup),
                    Err(LocatorError::Unsupported(_))
                ),
                "expected Unsupported for `{unsup}`, got {:?}",
                ParsedLocator::parse(unsup)
            );
        }
    }

    #[test]
    fn rejects_indexed_not_and_nested_shadow_combinators_with_positive_controls() {
        // Indexed :nth-match inside :not(), nested shadow-blind combinators inside :not(:is(...)),
        // :light() inside :not(), non-outer :nth-match/:light, :nth-child(... of S) under shadow
        // piercing, and excessive functional pseudo-class nesting must all fail closed before dispatch.
        for unsup in [
            r#"button[id^="café"]:not(:nth-match(#café\:visible, 2)) >> nth=0"#,
            r"button:not(:nth-match(button, 1))",
            r"button.target:not(:is(#sh-outer .target))",
            r"button.target:is(:where(#sh-outer > .target))",
            r"button.target:not(:is(.skip, :where(#sh-outer .target)))",
            r"div:has(button.target:not(:is(#sh-outer .target)))",
            r"a, button.target:not(:is(#sh-outer .target))",
            r"button:not(:light(button))",
            r":light(:nth-match(button, 2))",
            r"div :nth-match(button, 2)",
            r"div :light(button)",
            r"li:nth-child(1 of #sh-outer .target)",
            r"li:nth-last-child(2n+1 of .outer > .inner)",
            r"button:is(:is(:is(:is(:is(:is(:is(:is(:is(.deep)))))))))",
        ] {
            assert!(
                matches!(
                    ParsedLocator::parse(unsup),
                    Err(LocatorError::Unsupported(_))
                ),
                "expected Unsupported for `{unsup}`, got {:?}",
                ParsedLocator::parse(unsup)
            );
        }

        // Positive controls: supported nested compound selectors, light-DOM nested combinators,
        // plain :nth-child(), top-level :nth-match(), :has(:nth-match()), and :not(:has(...)) remain valid.
        for supported in [
            r"button.target:not(:is(.skip, .disabled))",
            r"css:light=button.target:not(:is(#sh-outer .target))",
            r"css:light=li:nth-child(1 of #sh-outer .target)",
            r"li:nth-child(2n+1)",
            r#"button[id^="café"]:not(:has-text("Decoy"))"#,
            r#":nth-match(button[id^="café"], 1)"#,
            r"div:has(:nth-match(button, 2))",
            r"div:not(:has(.marker))",
        ] {
            ParsedLocator::parse(supported)
                .unwrap_or_else(|e| panic!("expected Ok for `{supported}`, got {e:?}"));
        }
    }

    #[test]
    fn handles_case_insensitive_pseudos_escaped_pseudo_names_and_shared_nesting_bound() {
        // 1. Mixed-case unsupported variants and escaped pseudo-class names fail closed before dispatch.
        for unsup in [
            r"button.target:not(:IS(#sh-outer .target))",
            r"button.target:NOT(:Is(#sh-outer .target))",
            r"button.target:is(:WHERE(#sh-outer > .target))",
            r"button:NOT(:NTH-MATCH(#café\:visible, 2))",
            r"button:LEFT-OF(input)",
            r"button:Right-Of(input)",
            r"li:NTH-CHILD(1 OF #sh-outer .target)",
            r"li:nth-child(1 \6f f #sh-outer .target)",
            r"button:NOT(:LIGHT(button))",
            r":LIGHT(:NTH-MATCH(button, 2))",
            r"button.target:not(:\69 s(#sh-outer .target))",
            r"button.target:not(:i\73 (#sh-outer .target))",
            r"button:\76 isible",
            r"button:n\6ft (.skip)",
            r"css:light=button:not(:\69 s(.a .b))",
            r"css:light=li:nth-child(1 of :\69 s(.a))",
            // 9-level pure native, pure extracted (:has), and mixed native+extracted (:has/:not/:is/:where)
            r"button:is(:is(:is(:is(:is(:is(:is(:is(:is(.nine)))))))))",
            r"div:has(div:has(div:has(div:has(div:has(div:has(div:has(div:has(div:has(.nine)))))))))",
            r"div:HAS(div:has(button:NOT(:has(button:not(:IS(:where(:not(:is(.nine)))))))))",
            r"div:has(div:has(div:has(div:has(div:has(div:has(div:has(div:has(button:not(:visible)))))))))",
            r":light(:is(:is(:is(:is(:is(:is(:is(:is(.nine)))))))))",
        ] {
            assert!(
                matches!(
                    ParsedLocator::parse(unsup),
                    Err(LocatorError::Unsupported(_))
                ),
                "expected Unsupported for `{unsup}`, got {:?}",
                ParsedLocator::parse(unsup)
            );
        }

        // 2. 8-level pure native, pure extracted, and mixed nesting PASS (exact boundary 8 vs 9).
        for ok_eight in [
            r"button:is(:is(:is(:is(:is(:is(:is(:is(.eight))))))))",
            r"div:has(div:has(div:has(div:has(div:has(div:has(div:has(div:has(.eight))))))))",
            r"div:HAS(div:has(button:NOT(:has(button:not(:IS(:where(:not(.eight))))))))",
            r"div:has(div:has(div:has(div:has(div:has(div:has(div:has(button:not(:VISIBLE))))))))",
            r":LIGHT(:is(:is(:is(:is(:is(:is(:is(.eight))))))))",
        ] {
            ParsedLocator::parse(ok_eight)
                .unwrap_or_else(|e| panic!("expected Ok at depth 8 for `{ok_eight}`, got {e:?}"));
        }

        // 3. Mixed-case supported selectors, literal/escaped IDs, quotes, attribute strings, and
        // case-sensitive values remain preserved verbatim.
        let mixed_has_text =
            ParsedLocator::parse(r#"#café\:visible:HAS-TEXT("Café"):VISIBLE"#).unwrap();
        match &mixed_has_text.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.steps.len(), 1);
                assert_eq!(c.steps[0].base, r"#café\:visible");
                assert_eq!(c.steps[0].filters.len(), 2);
                assert!(matches!(
                    &c.steps[0].filters[0],
                    CssFilter::HasText {
                        matcher: TextMatcher::SubstringCaseInsensitive { value }
                    } if value == "Café"
                ));
                assert_eq!(c.steps[0].filters[1], CssFilter::Visible);
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let mixed_not_text = ParsedLocator::parse(
            r#"button[data-x=":IS(#sh-outer .target)"]:NOT(:TEXT-IS("Decoy"))"#,
        )
        .unwrap();
        match &mixed_not_text.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(
                    c.steps[0].base,
                    r#"button[data-x=":IS(#sh-outer .target)"]"#
                );
                assert!(matches!(&c.steps[0].filters[0], CssFilter::Not { .. }));
            }
            other => panic!("unexpected part: {other:?}"),
        }

        let mixed_nth = ParsedLocator::parse(r#":NTH-MATCH(button[id^="café"], 1)"#).unwrap();
        match &mixed_nth.parts[0] {
            LocatorPart::Css(c) => {
                assert_eq!(c.nth_match, Some(1));
                assert_eq!(c.steps[0].base, r#"button[id^="café"]"#);
            }
            other => panic!("unexpected part: {other:?}"),
        }

        for supported in [
            r"button.target:NOT(:IS(.skip, .disabled))",
            r"css:light=button.target:NOT(:IS(#sh-outer .target))",
            r":LIGHT(button.target:NOT(:IS(#sh-outer .target)))",
            r"css:light=li:NTH-CHILD(1 OF #sh-outer .target)",
            r#"button:has-text(":IS(#sh-outer .target)")"#,
            r"li:NTH-CHILD(2N+1)",
            r"#café\\:VISIBLE",
        ] {
            ParsedLocator::parse(supported)
                .unwrap_or_else(|e| panic!("expected Ok for `{supported}`, got {e:?}"));
        }
    }

    #[test]
    fn rejects_unquoted_css_comments_while_preserving_quotes_escapes_and_non_css_engines() {
        // 1. Unquoted CSS comment openers (inline, nested, unterminated, containing chain
        // delimiters `>>`, quotes, unmatched parens, or explicit `css=`/`css:light=`) fail closed
        // before comment contents affect structure or filters.
        for unsup in [
            r#"button[id^="café"]/*:HAS-TEXT("Decoy")*/ >> nth=0"#,
            r#"/* leading comment */ button"#,
            r#"css=button[id^="café"]/*:HAS-TEXT("Decoy")*/"#,
            r#"css:light=button/* comment */"#,
            r#"button[id^="café"]/* >> nth=1 */ >> nth=0"#,
            r#"button[id^="café"]/* " >> */ >> nth=0"#,
            r#"button[id^="café"]/* ) */"#,
            r#"button[id^="café"]/* unterminated >> nth=0"#,
            r#"button[id^="café"]/* outer /* nested */ */"#,
            r#"button[id^="café"]:not(/*:IS(.a .b)*/)"#,
            r#"button[data-x=/*comment*/]"#,
            r#"button:has-text(/* unquoted comment */)"#,
            r#"div >> button/*:HAS-TEXT("Decoy")*/"#,
        ] {
            assert!(
                matches!(
                    ParsedLocator::parse(unsup),
                    Err(LocatorError::Unsupported(_))
                ),
                "expected Unsupported for `{unsup}`, got {:?}",
                ParsedLocator::parse(unsup)
            );
        }

        // 2. Quoted strings, escaped `/` or `*` in CSS identifiers, and non-CSS engines (`text=`,
        // `xpath=`, `//...`, `..`, `id=`, `data-testid=`, `role=`) remain valid.
        for supported in [
            r#"button[data-note="/*:HAS-TEXT('Decoy')*/"]"#,
            r#"button[data-note='/*:HAS-TEXT("Decoy")*/']"#,
            r#"button:has-text("/* literal */")"#,
            r#"button:text-is('/* literal */')"#,
            r"#esc\/\*id",
            r"#esc/\*id",
            r"text=/* literal */",
            r#"text="/* literal */""#,
            r#"text:light=/* literal */"#,
            r#""/* exact text >> */""#,
            r"xpath=/*",
            r"xpath=//div[@id='scoped-panel']/*",
            r"//div[@id='scoped-panel']/*",
            r"../*",
            r"xpath=//div[@id='scoped-panel']/* >> nth=0",
            r"id=/*foo*/",
            r"data-testid=/*foo*/",
            r#"role=button[name="/*foo*/"]"#,
        ] {
            ParsedLocator::parse(supported)
                .unwrap_or_else(|e| panic!("expected Ok for `{supported}`, got {e:?}"));
        }
    }
}
