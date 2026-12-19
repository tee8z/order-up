//! What each builder admission is for, and an append-only history of its events.
//!
//! The builder board reads both. Nothing here takes part in admission, and a failed
//! history write never stops a gate.
//!

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use regex::Regex;
use serde_json::{Map, Value};
use time::{OffsetDateTime, format_description::FormatItem, macros::format_description};

pub const HISTORY_DIR: &str = ".local/state/lab-build/history";
pub const COMMAND_LIMIT: usize = 512;
pub const LABEL_LIMIT: usize = 80;
/// Only these variables are copied. Agent shells also carry secrets, such as `PASEO_PASSWORD`.
pub const PASEO_FIELDS: [(&str, &str); 2] = [
    ("paseo_agent", "PASEO_AGENT_ID"),
    ("paseo_workspace", "PASEO_WORKSPACE_ID"),
];
pub const PATH_LIMIT: usize = 512;
pub const NAME_LIMIT: usize = 200;
pub const HIDDEN: &str = "***";
/// Redaction reads at most this much of the command; `describe()` keeps only `COMMAND_LIMIT`.
pub const REDACT_LIMIT: usize = 2 * COMMAND_LIMIT;

const USER_OPTIONS: [&str; 3] = ["-u", "--user", "--proxy-user"];

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

fn secret_name_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)token|secret|passw(?:or)?d|pass|auth|credential|cookie|api[-_]?key|private[-_]?key|key",
        )
        .unwrap()
    })
}

fn secret_header_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)token|secret|passw(?:or)?d|auth|cookie|api[-_]?key|private[-_]?key")
            .unwrap()
    })
}

fn option_full_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^--?[\w-]+$").unwrap())
}

fn env_name_full_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Z_][A-Z0-9_]*$").unwrap())
}

fn url_credentials_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(://)[^/@\s]+@").unwrap())
}

fn bearer_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r#"(?i)(\bbearer\s+)[^\s"']+"#).unwrap())
}

fn secret_setting_full_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[\w-]*access-tokens$").unwrap())
}

fn is_secret_option(text: &str) -> bool {
    option_full_re().is_match(text) && secret_name_re().is_match(text)
}

/// Match Python's `_VALUE = r'"[^"]*"?|\'[^\']*\'?|[^\s\'";&|]*'` anchored at `start`.
fn match_value_end(text: &str, start: usize) -> usize {
    let rest = &text[start..];
    let mut chars = rest.char_indices();
    match chars.next() {
        Some((_, '"')) => {
            for (idx, c) in chars {
                if c == '"' {
                    return start + idx + c.len_utf8();
                }
            }
            text.len()
        }
        Some((_, '\'')) => {
            for (idx, c) in chars {
                if c == '\'' {
                    return start + idx + c.len_utf8();
                }
            }
            text.len()
        }
        Some(_) => {
            for (idx, c) in rest.char_indices() {
                if c.is_whitespace() || matches!(c, '\'' | '"' | ';' | '&' | '|') {
                    return start + idx;
                }
            }
            text.len()
        }
        None => start,
    }
}

/// Match Python's `_SETTING_IN_TEXT`:
/// `(?<![\w-])([\w-]*access-tokens)(\s*=\s*|\s+)("[^"]*"?|'[^']*'?|[^\s'";&|]+)`
fn hidden_settings(text: &str) -> String {
    static SETTING_RE: OnceLock<Regex> = OnceLock::new();
    let re = SETTING_RE.get_or_init(|| {
        Regex::new(r#"([\w-]*access-tokens)(\s*=\s*|\s+)("[^"]*"?|'[^']*'?|[^\s'";&|]+)"#).unwrap()
    });

    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    while let Some(caps) = re.captures(&text[cursor..]) {
        let whole = caps.get(0).unwrap();
        let abs_start = cursor + whole.start();
        let abs_end = cursor + whole.end();
        out.push_str(&text[cursor..abs_start]);
        out.push_str(caps.get(1).unwrap().as_str());
        out.push_str(caps.get(2).unwrap().as_str());
        out.push_str(HIDDEN);
        cursor = abs_end;
    }
    out.push_str(&text[cursor..]);
    out
}

/// Match Python's `_hidden_headers`:
/// `_HEADER_NAME = (?<![\w-])([\w-]+)\s*:(?!:)\s*`, `_HEADER_VALUE = [^"'\n]*`.
fn hidden_headers(text: &str) -> String {
    static HEADER_RE: OnceLock<Regex> = OnceLock::new();
    let re = HEADER_RE.get_or_init(|| Regex::new(r"([\w-]+)\s*:").unwrap());

    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut search_from = 0;
    while let Some(caps) = re.captures(&text[search_from..]) {
        let whole = caps.get(0).unwrap();
        let colon_end = search_from + whole.end();

        // Negative lookahead `(?!:)` after the colon. `HEADER_RE` never starts with `:`,
        // so resuming at `colon_end` skips past `::` without arithmetic drift.
        if text[colon_end..].starts_with(':') {
            search_from = colon_end;
            continue;
        }
        // Consume trailing `\s*` after the colon.
        let mut after_ws = colon_end;
        for (idx, c) in text[colon_end..].char_indices() {
            if !c.is_whitespace() {
                after_ws = colon_end + idx;
                break;
            }
            after_ws = colon_end + idx + c.len_utf8();
        }

        let name = caps.get(1).unwrap().as_str();
        out.push_str(&text[cursor..after_ws]);
        if secret_header_re().is_match(name) {
            out.push_str(HIDDEN);
            let mut val_end = after_ws;
            for (idx, c) in text[after_ws..].char_indices() {
                if matches!(c, '"' | '\'' | '\n') {
                    val_end = after_ws + idx;
                    break;
                }
                val_end = after_ws + idx + c.len_utf8();
            }
            cursor = val_end;
            search_from = val_end;
        } else {
            cursor = after_ws;
            search_from = after_ws;
        }
    }
    out.push_str(&text[cursor..]);
    out
}

/// Match Python's `_SPACED_OPTION`:
/// `(?<![\w-])(--?[\w-]+)(\s+)("[^"]*"?|'[^']*'?|[^\s'";&|-][^\s'";&|]*)`
fn hidden_spaced_options(text: &str) -> String {
    static OPT_RE: OnceLock<Regex> = OnceLock::new();
    let re = OPT_RE.get_or_init(|| {
        Regex::new(r#"(--?[\w-]+)(\s+)("[^"]*"?|'[^']*'?|[^\s'";&|-][^\s'";&|]*)"#).unwrap()
    });

    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut search_from = 0;
    while let Some(caps) = re.captures(&text[search_from..]) {
        let whole = caps.get(0).unwrap();
        let abs_start = search_from + whole.start();
        let abs_end = search_from + whole.end();

        let prev = text[..abs_start].chars().next_back();
        if prev.is_some_and(|c| is_word_char(c) || c == '-') {
            let next_char_len = text[abs_start..].chars().next().map_or(1, char::len_utf8);
            search_from = abs_start + next_char_len;
            continue;
        }

        let opt = caps.get(1).unwrap().as_str();
        if is_secret_option(opt) {
            out.push_str(&text[cursor..abs_start]);
            out.push_str(opt);
            out.push_str(caps.get(2).unwrap().as_str());
            out.push_str(HIDDEN);
            cursor = abs_end;
        }
        search_from = abs_end;
    }
    out.push_str(&text[cursor..]);
    out
}

/// Hide the value of each upper-case or secret-named pair, in one pass from the left.
/// Matches Python's `_PAIR_NAME = (?<![\w.-])(--?[\w-]+|[A-Za-z_][\w.-]*)=`.
fn hidden_pairs(text: &str) -> String {
    static PAIR_RE: OnceLock<Regex> = OnceLock::new();
    let re = PAIR_RE.get_or_init(|| Regex::new(r"(--?[\w-]+|[A-Za-z_][\w.-]*)=").unwrap());

    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut search_from = 0;
    while let Some(caps) = re.captures(&text[search_from..]) {
        let whole = caps.get(0).unwrap();
        let abs_start = search_from + whole.start();
        let after = search_from + whole.end();

        let prev = text[..abs_start].chars().next_back();
        if prev.is_some_and(|c| is_word_char(c) || c == '.' || c == '-') {
            // Advance past the invalid match start without skipping a later `=`-preceded pair.
            search_from = after;
            continue;
        }

        let name = caps.get(1).unwrap().as_str();
        out.push_str(&text[cursor..after]);
        if env_name_full_re().is_match(name) || secret_name_re().is_match(name) {
            out.push_str(HIDDEN);
            let val_end = match_value_end(text, after);
            cursor = val_end;
            search_from = val_end;
        } else {
            cursor = after;
            search_from = after;
        }
    }
    out.push_str(&text[cursor..]);
    out
}

pub fn hidden_text(text: &str) -> String {
    let text = url_credentials_re().replace_all(text, format!("${{1}}{HIDDEN}@"));
    let text = hidden_settings(&text);
    let text = hidden_headers(&text);
    let text = bearer_re().replace_all(&text, format!("${{1}}{HIDDEN}"));
    let text = hidden_spaced_options(&text);
    hidden_pairs(&text)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HideNext {
    Value,
    Password,
}

/// Slice at most `max_chars` Unicode scalar values from `s`.
fn take_chars(s: &str, max_chars: usize) -> &str {
    match s.char_indices().nth(max_chars) {
        Some((byte_idx, _)) => &s[..byte_idx],
        None => s,
    }
}

/// Hide secret-looking values; keep the rest readable, reading at most `REDACT_LIMIT` chars.
pub fn redacted(command: &[String]) -> Vec<String> {
    let mut shown = Vec::new();
    let mut hide_next: Option<HideNext> = None;
    let mut used = 0usize;

    for raw_arg in command {
        if used >= REDACT_LIMIT {
            shown.push("…".to_string());
            break;
        }
        let argument = take_chars(raw_arg, REDACT_LIMIT - used);
        used += argument.chars().count() + 1;
        let mode = hide_next.take();

        if mode == Some(HideNext::Value) && !argument.starts_with('-') {
            shown.push(HIDDEN.to_string());
        } else if mode == Some(HideNext::Password) && !argument.starts_with('-') {
            // The user part can be a token too, as in `curl -u TOKEN:x-oauth-basic`.
            if argument.contains(':') {
                shown.push(HIDDEN.to_string());
            } else {
                shown.push(hidden_text(argument));
            }
        } else if is_secret_option(argument) || secret_setting_full_re().is_match(argument) {
            shown.push(argument.to_string());
            hide_next = Some(HideNext::Value);
        } else if USER_OPTIONS.contains(&argument) {
            shown.push(argument.to_string());
            hide_next = Some(HideNext::Password);
        } else {
            shown.push(hidden_text(argument));
        }
    }
    shown
}

/// Python-compatible `shlex.quote`.
pub fn shlex_quote(s: &str) -> String {
    if s.is_empty() {
        return "''".to_string();
    }
    if s.bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"_@%+=:,./-".contains(&b))
    {
        return s.to_string();
    }
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

/// Python-compatible `shlex.join`.
pub fn shlex_join(args: &[String]) -> String {
    args.iter()
        .map(|a| shlex_quote(a))
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_printable(c: char) -> bool {
    if c == ' ' {
        return true;
    }
    !c.is_control() && !c.is_whitespace()
}

pub fn clip(text: &str, limit: usize) -> String {
    let cleaned: String = text
        .chars()
        .map(|c| if is_printable(c) { c } else { ' ' })
        .collect();
    if cleaned.chars().count() <= limit {
        cleaned
    } else if limit == 0 {
        String::new()
    } else {
        let prefix = take_chars(&cleaned, limit - 1);
        format!("{prefix}…")
    }
}

fn run_with_timeout(mut cmd: Command, timeout: Duration) -> Option<std::process::Output> {
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = cmd.spawn().ok()?;
    let events = crate::events::Events::child(&child);
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return child.wait_with_output().ok(),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                events.wait(deadline.saturating_duration_since(Instant::now()));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn git_branch(cwd: &Path) -> Option<String> {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(cwd).args(["branch", "--show-current"]);
    let output = run_with_timeout(cmd, Duration::from_secs(5))?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if text.is_empty() { None } else { Some(text) }
}

/// Build the human-readable description map stored in claims, tickets, and history events.
pub fn describe(
    command: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    caller: Option<&str>,
    label: Option<&str>,
) -> Map<String, Value> {
    let branch = git_branch(cwd);
    let mut map = Map::new();
    map.insert(
        "label".to_string(),
        label
            .filter(|s| !s.is_empty())
            .map(|s| Value::String(clip(s, LABEL_LIMIT)))
            .unwrap_or(Value::Null),
    );
    map.insert(
        "command".to_string(),
        Value::String(clip(&shlex_join(&redacted(command)), COMMAND_LIMIT)),
    );
    map.insert(
        "cwd".to_string(),
        Value::String(clip(&cwd.to_string_lossy(), PATH_LIMIT)),
    );
    map.insert(
        "branch".to_string(),
        branch
            .as_deref()
            .map(|b| Value::String(clip(b, NAME_LIMIT)))
            .unwrap_or(Value::Null),
    );
    map.insert(
        "caller".to_string(),
        caller
            .filter(|s| !s.is_empty())
            .map(|s| Value::String(clip(s, NAME_LIMIT)))
            .unwrap_or(Value::Null),
    );
    for (field, env_name) in PASEO_FIELDS {
        let val = env
            .get(env_name)
            .filter(|s| !s.is_empty())
            .map(|s| Value::String(clip(s, NAME_LIMIT)))
            .unwrap_or(Value::Null);
        map.insert(field.to_string(), val);
    }
    map
}

pub fn unix_timestamp_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

pub(crate) fn format_utc_day(unix_secs: f64) -> Option<String> {
    static DAY_FMT: &[FormatItem<'_>] = format_description!("[year]-[month]-[day]");
    let dt = OffsetDateTime::from_unix_timestamp(unix_secs.floor() as i64).ok()?;
    dt.format(DAY_FMT).ok()
}

/// Append one event as a single write in a private (`0600`) UTC day JSONL file.
/// Never fails the caller; logs to stderr on I/O errors.
pub fn record(home: &Path, event: &str, owner: &str, fields: Map<String, Value>) {
    let now = unix_timestamp_f64();
    let directory = home.join(HISTORY_DIR);
    let mut payload = Map::new();
    payload.insert("event".to_string(), Value::String(event.to_string()));
    payload.insert("at".to_string(), serde_json::json!(now));
    payload.insert("owner".to_string(), Value::String(owner.to_string()));
    for (k, v) in fields {
        payload.insert(k, v);
    }

    let write_res: std::io::Result<()> = (|| {
        let mut line = serde_json::to_string(&Value::Object(payload))
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        line.push('\n');
        std::fs::create_dir_all(&directory)?;
        let day = format_utc_day(now).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid timestamp")
        })?;
        let path = directory.join(format!("{day}.jsonl"));
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(line.as_bytes())?;
        Ok(())
    })();

    if let Err(error) = write_res {
        eprintln!("lab-gate: history not written: {error}");
    }
}

/// Read events from the last `days` UTC day files, oldest first. Damaged lines are skipped.
pub fn events(home: &Path, now: Option<f64>, days: usize) -> Vec<Map<String, Value>> {
    let now = now.unwrap_or_else(unix_timestamp_f64);
    let directory = home.join(HISTORY_DIR);
    let mut found = Vec::new();
    for back in (0..days).rev() {
        let moment = now - (back as f64) * 86_400.0;
        let Some(day) = format_utc_day(moment) else {
            continue;
        };
        let Ok(content) = std::fs::read_to_string(directory.join(format!("{day}.jsonl"))) else {
            continue;
        };
        for line in content.lines() {
            if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(line) {
                found.push(map);
            }
        }
    }
    found
}

/// The latest wait reason of each owner unit that has one.
pub fn wait_reasons(home: &Path, now: Option<f64>) -> HashMap<String, String> {
    let mut reasons = HashMap::new();
    for item in events(home, now, 2) {
        if item.get("event").and_then(Value::as_str) == Some("waiting")
            && let (Some(owner), Some(reason)) = (
                item.get("owner").and_then(Value::as_str),
                item.get("reason").and_then(Value::as_str),
            )
        {
            reasons.insert(owner.to_string(), reason.to_string());
        }
    }
    reasons
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn strs(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn copies_only_listed_fields_and_hides_secret_values() {
        let tmp = tempfile::tempdir().unwrap();
        let mut env = HashMap::new();
        env.insert("PASEO_AGENT_ID".to_string(), "agent-1".to_string());
        env.insert("PASEO_WORKSPACE_ID".to_string(), "ws-1".to_string());
        env.insert("PASEO_PASSWORD".to_string(), "hunter2".to_string());

        let found = describe(
            &strs(&[
                "env",
                "API_TOKEN=abc",
                "cargo",
                "test",
                "--token=def",
                "--password",
                "ghi",
                "--features",
                "x=1",
            ]),
            tmp.path(),
            &env,
            Some("lab-job-x.service"),
            Some("tests"),
        );

        assert_eq!(found["paseo_agent"], "agent-1");
        assert_eq!(found["paseo_workspace"], "ws-1");
        assert_eq!(found["caller"], "lab-job-x.service");
        assert_eq!(found["label"], "tests");
        assert_eq!(found["cwd"], tmp.path().to_string_lossy().as_ref());
        let serialized = serde_json::to_string(&found).unwrap();
        for secret in ["hunter2", "abc", "def", "ghi", "PASEO_PASSWORD"] {
            assert!(!serialized.contains(secret), "leaked {secret}");
        }
        assert_eq!(
            found["command"],
            "env 'API_TOKEN=***' cargo test '--token=***' --password '***' --features x=1"
        );
    }

    #[test]
    fn hides_secrets_in_scripts_urls_headers_and_options() {
        let tmp = tempfile::tempdir().unwrap();
        let empty = HashMap::new();
        let cases: &[(&[&str], &str)] = &[
            (
                &["bash", "-c", "cd x && GH_TOKEN=ghp_1 cargo test"],
                "bash -c 'cd x && GH_TOKEN=*** cargo test'",
            ),
            (
                &[
                    "git",
                    "clone",
                    "https://x-access-token:ghp_2@github.com/o/r",
                ],
                "git clone 'https://***@github.com/o/r'",
            ),
            (
                &[
                    "curl",
                    "-H",
                    "Authorization: Bearer ghp_3",
                    "-H",
                    "X-Api-Key: k",
                    "-u",
                    "me:pw",
                ],
                "curl -H 'Authorization: ***' -H 'X-Api-Key: ***' -u '***'",
            ),
            (
                &[
                    "curl",
                    "-u",
                    "ghp_12:x-oauth-basic",
                    "--user",
                    "--token",
                    "ghp_13",
                ],
                "curl -u '***' --user --token '***'",
            ),
            (
                &[
                    "systemd-run",
                    "--user",
                    "--setenv=GH_TOKEN=ghp_14",
                    "--property=Environment=GH_TOKEN=ghp_15",
                    "cargo",
                    "test",
                ],
                "systemd-run --user '--setenv=GH_TOKEN=***' '--property=Environment=GH_TOKEN=***' cargo test",
            ),
            (
                &["git", "push", "-u", "origin", "main"],
                "git push -u origin main",
            ),
            (
                &["x", "--auth", "--verbose", "--pass", "a"],
                "x --auth --verbose --pass '***'",
            ),
            (
                &[
                    "bash",
                    "-c",
                    "nix build --option access-tokens github.com=ghp_16; echo access-tokens = github.com=ghp_17",
                ],
                "bash -c 'nix build --option access-tokens ***; echo access-tokens = ***'",
            ),
            (
                &[
                    "bash",
                    "-c",
                    "GH_TOKEN=\"ghp_8\" tool --api-key=ghp_9 --token ghp_10 --verbose",
                ],
                "bash -c 'GH_TOKEN=*** tool --api-key=*** --token *** --verbose'",
            ),
            (
                &[
                    "bash",
                    "-c",
                    "curl -H \"Authorization: Bearer ghp_11\" -X POST",
                ],
                "bash -c 'curl -H \"Authorization: ***\" -X POST'",
            ),
            (
                &[
                    "cargo",
                    "nextest",
                    "run",
                    "-E",
                    "test(auth::session)",
                    "--features=auth,keyring",
                ],
                "cargo nextest run -E 'test(auth::session)' --features=auth,keyring",
            ),
            (
                &["systemd-run", "--setenv=GH_TOKEN=ghp_4"],
                "systemd-run '--setenv=GH_TOKEN=***'",
            ),
            (
                &["make", "token=ghp_5", "jobs=4"],
                "make 'token=***' jobs=4",
            ),
            (&["env", "Api_Key=ghp_6"], "env 'Api_Key=***'"),
            (
                &[
                    "nix",
                    "build",
                    "--option",
                    "extra-access-tokens",
                    "github.com=ghp_7",
                ],
                "nix build --option extra-access-tokens '***'",
            ),
            (
                &["x", "--pass", "a", "--auth", "b", "--private-key", "c"],
                "x --pass '***' --auth '***' --private-key '***'",
            ),
            (
                &[
                    "cargo",
                    "test",
                    "-p",
                    "board",
                    "--features",
                    "x=1",
                    "--",
                    "name=ok",
                ],
                "cargo test -p board --features x=1 -- name=ok",
            ),
        ];

        for (argv, expected) in cases {
            let found = describe(&strs(argv), tmp.path(), &empty, None, None);
            assert_eq!(found["command"], *expected, "argv={argv:?}");
        }
    }

    #[test]
    fn redaction_reads_bounded_prefix_and_handles_pathological_inputs() {
        let tmp = tempfile::tempdir().unwrap();
        let empty = HashMap::new();

        let mut huge = vec!["a".repeat(1000), "b".repeat(1024), "c".repeat(50)];
        huge.extend((0..10_000).map(|_| "d".to_string()));
        let shown = redacted(&huge);
        assert_eq!(shown.last().map(String::as_str), Some("…"));

        let started = Instant::now();
        let chain = (0..5000)
            .map(|i| format!("k{i:04}=v"))
            .collect::<Vec<_>>()
            .join(",");
        let found = describe(
            &[format!("{}:", "auth".repeat(32_768)), chain],
            tmp.path(),
            &empty,
            None,
            None,
        );
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(
            found["command"].as_str().unwrap().chars().count(),
            COMMAND_LIMIT
        );

        let open_quote = describe(
            &[
                "bash".to_string(),
                "-c".to_string(),
                format!("API_KEY=\"{}\" cmd", "J".repeat(1100)),
            ],
            tmp.path(),
            &empty,
            None,
            None,
        );
        assert_eq!(open_quote["command"], "bash -c 'API_KEY=***'");
    }

    #[test]
    fn records_private_jsonl_and_reads_last_two_days_skipping_corrupt_lines() {
        let tmp = tempfile::tempdir().unwrap();
        let mut fields = Map::new();
        fields.insert("project".to_string(), Value::String("p".to_string()));
        record(tmp.path(), "queued", "lab-gate-a.service", fields);
        let mut w = Map::new();
        w.insert("reason".to_string(), Value::String("busy".to_string()));
        record(tmp.path(), "waiting", "lab-gate-a.service", w);

        let files: Vec<_> = std::fs::read_dir(tmp.path().join(HISTORY_DIR))
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        assert_eq!(files.len(), 1);
        let mode = files[0].metadata().unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let evs = events(tmp.path(), None, 2);
        assert_eq!(evs.len(), 2);
        assert_eq!(evs[0]["event"], "queued");
        assert_eq!(evs[1]["event"], "waiting");

        // Test yesterday + damaged lines + 2-day cutoff
        let dir = tmp.path().join(HISTORY_DIR);
        let now = 1_796_774_700.0; // 2026-12-09 00:05:00 UTC
        let d_prev = format_utc_day(now - 86_400.0).unwrap();
        let d_curr = format_utc_day(now).unwrap();
        let d_old = format_utc_day(now - 2.0 * 86_400.0).unwrap();
        std::fs::write(
            dir.join(format!("{d_prev}.jsonl")),
            "{\"event\":\"waiting\",\"owner\":\"a\",\"reason\":\"old\"}\n",
        )
        .unwrap();
        std::fs::write(
            dir.join(format!("{d_curr}.jsonl")),
            "{\"event\":\"waiting\",\"own\n\
             {\"event\":\"waiting\",\"owner\":\"a\",\"reason\":\"new\"}\n\
             {\"event\":\"waiting\",\"owner\":\"b\",\"reason\":\"b-reason\"}\n\
             [1]\n",
        )
        .unwrap();
        std::fs::write(
            dir.join(format!("{d_old}.jsonl")),
            "{\"event\":\"waiting\",\"owner\":\"c\",\"reason\":\"x\"}\n",
        )
        .unwrap();
        let reasons = wait_reasons(tmp.path(), Some(now));
        assert_eq!(reasons.get("a").map(String::as_str), Some("new"));
        assert_eq!(reasons.get("b").map(String::as_str), Some("b-reason"));
        assert!(!reasons.contains_key("c"));
    }

    #[test]
    fn git_branch_returns_branch_and_none_when_detached() {
        let tmp = tempfile::tempdir().unwrap();
        let checkout = tmp.path().join("checkout");
        std::fs::create_dir(&checkout).unwrap();
        let run = |args: &[&str]| {
            let status = Command::new("git")
                .args([
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.hooksPath=/dev/null",
                ])
                .arg("-C")
                .arg(&checkout)
                .args(args)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@example.invalid")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@example.invalid")
                .status()
                .unwrap();
            assert!(status.success());
        };
        run(&["init", "-q", "-b", "feat/board"]);
        assert_eq!(git_branch(&checkout).as_deref(), Some("feat/board"));
        run(&["commit", "-q", "--allow-empty", "-m", "x"]);
        run(&["checkout", "-q", "--detach"]);
        assert_eq!(git_branch(&checkout), None);
    }

    #[test]
    fn clip_replaces_control_and_non_space_whitespace_only() {
        assert_eq!(clip("a\nb\tc\u{0007} d\u{2000}e", 64), "a b c  d e");
        assert!(unix_timestamp_f64() > 1_700_000_000.0);
    }

    #[test]
    fn events_looks_backward_across_utc_days() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join(HISTORY_DIR);
        std::fs::create_dir_all(&dir).unwrap();
        let now = 1_700_050_000.0;
        let prev_day = format_utc_day(now - 86_400.0).unwrap();
        let curr_day = format_utc_day(now).unwrap();
        let next_day = format_utc_day(now + 86_400.0).unwrap();
        std::fs::write(
            dir.join(format!("{prev_day}.jsonl")),
            "{\"event\":\"prev\"}\n",
        )
        .unwrap();
        std::fs::write(
            dir.join(format!("{curr_day}.jsonl")),
            "{\"event\":\"curr\"}\n",
        )
        .unwrap();
        std::fs::write(
            dir.join(format!("{next_day}.jsonl")),
            "{\"event\":\"future\"}\n",
        )
        .unwrap();
        let found: Vec<String> = events(tmp.path(), Some(now), 2)
            .into_iter()
            .filter_map(|m| m.get("event").and_then(Value::as_str).map(str::to_string))
            .collect();
        assert_eq!(found, vec!["prev", "curr"]);
    }

    #[test]
    fn redaction_edge_cases_cover_limits_quotes_headers_and_lookbehinds() {
        // REDACT_LIMIT = 2 * COMMAND_LIMIT (1024) and per-argument budget accounting (REDACT_LIMIT - used, +1 separator).
        assert_eq!(REDACT_LIMIT, 1024);
        let arg1 = "a".repeat(200);
        let arg2 = "b".repeat(900);
        let out = redacted(&[arg1.clone(), arg2, "c".to_string()]);
        assert_eq!(out[0].len(), 200);
        assert_eq!(out[1].len(), REDACT_LIMIT - 201);
        assert_eq!(out[2], "…");

        // Single-quoted secret value in pair stops at closing quote and preserves trailing tokens.
        assert_eq!(hidden_text("TOKEN='my-secret' keep"), "TOKEN=*** keep");

        // Double-colon (`::`) is not treated as a header, while a real header right after it is redacted.
        assert_eq!(
            hidden_text("foo::Authorization: secret-val"),
            "foo::Authorization: ***"
        );
        // Header with trailing whitespace reaching EOF keeps all spaces before `***`.
        assert_eq!(hidden_text("Authorization:   "), "Authorization:   ***");

        // Spaced option lookbehind rejects word-char and `-` prefixes (the second pass after `foo` sees `prev == '-'`).
        assert_eq!(hidden_text("foo--token keep"), "foo--token keep");
        assert_eq!(hidden_text("--token secret"), "--token ***");

        // Pair lookbehind rejects word-char, `.`, and `-` prefixes while redacting standalone pairs.
        assert_eq!(hidden_text("1TOKEN=keep"), "1TOKEN=keep");
        assert_eq!(hidden_text("1.TOKEN=keep"), "1.TOKEN=keep");
        assert_eq!(hidden_text("1-TOKEN=keep"), "1-TOKEN=keep");
        assert_eq!(hidden_text("TOKEN=secret"), "TOKEN=***");
    }
}
