//! Typed Rust CDP phone-check harness (`order-up-verifier phone-driver`).
//!
//! Consolidates phone UI test browser control onto the same native Rust CDP
//! `--remote-debugging-pipe` transport, browser-level `Fetch.enable` interception, and
//! all-target pre-navigation/pre-JS `Target.setAutoAttach` isolation used by `browser_driver`.
//! Intentionally exposes only typed structured UI commands (no arbitrary JS eval).

use std::collections::HashSet;
use std::io::{BufReader, Write};
use std::path::Path;
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use url::Url;

use crate::browser_driver::{
    read_bounded_line, CdpBrowser, CdpPage, CriterionFailureCategory, PhonePolicy, StepError,
};

const MAX_PHONE_LINE_BYTES: usize = 64 * 1024;
const DEFAULT_TIMEOUT_MS: u64 = 15_000;
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Shared DOM query engine evaluated in-page by typed phone harness commands.
/// Uses Playwright visibility semantics (`opacity: 0` remains visible; `display: none`,
/// `visibility: hidden|collapse`, and zero-size boxes are hidden; `aria-hidden="true"`
/// ancestors are excluded from `role` queries).
const PHONE_QUERY_ENGINE: &str = r#"
const __ouPhoneNorm = (s) => String(s ?? '').replace(/\s+/g, ' ').trim();
const __ouPhoneVisible = (el) => {
  if (!el || el.nodeType !== 1 || !el.isConnected) return false;
  let cur = el;
  while (cur) {
    if (cur.nodeType === 1) {
      const st = getComputedStyle(cur);
      if (!st || st.display === 'none' || st.visibility === 'hidden' || st.visibility === 'collapse') {
        return false;
      }
    }
    cur = cur.parentNode || (cur.host ? cur.host : null);
  }
  const r = el.getBoundingClientRect();
  return r.width > 0 && r.height > 0;
};
const __ouPhoneAriaHidden = (el) => {
  for (let cur = el; cur && cur.nodeType === 1; cur = cur.parentElement || (cur.getRootNode && cur.getRootNode().host) || null) {
    if (cur.getAttribute('aria-hidden') === 'true') return true;
  }
  return false;
};
const __ouPhoneActiveElementDeep = () => {
  let active = document.activeElement;
  while (active && active.shadowRoot && active.shadowRoot.activeElement) {
    active = active.shadowRoot.activeElement;
  }
  return active;
};
const __ouPhoneContainsComposed = (ancestor, node) => {
  let cur = node;
  while (cur) {
    if (cur === ancestor) return true;
    cur = cur.assignedSlot || cur.parentNode || (cur.host ? cur.host : null);
  }
  return false;
};
const __ouPhoneDeepElementFromPoint = (x, y) => {
  let hit = document.elementFromPoint(x, y);
  while (hit && hit.shadowRoot) {
    const inner = hit.shadowRoot.elementFromPoint(x, y);
    if (!inner || inner === hit) break;
    hit = inner;
  }
  return hit;
};
const __ouPhoneIsDisabled = (el) => {
  if (!el || el.nodeType !== 1) return false;
  if (el.disabled) return true;
  let ariaDecided = false;
  for (
    let cur = el;
    cur && cur.nodeType === 1;
    cur = cur.assignedSlot || cur.parentElement || (cur.getRootNode && cur.getRootNode().host) || null
  ) {
    if (!ariaDecided) {
      const ad = cur.getAttribute('aria-disabled');
      if (ad === 'true') return true;
      if (ad === 'false') ariaDecided = true;
    }
    if (cur.tagName === 'FIELDSET' && cur.disabled) {
      let firstLegend = null;
      for (const ch of cur.children) {
        if (ch.tagName === 'LEGEND') { firstLegend = ch; break; }
      }
      if (!firstLegend || !firstLegend.contains(el)) return true;
    }
  }
  return false;
};
const __ouPhoneEditingHost = (node) => {
  let cur = node && node.nodeType === 1 ? node : (node ? node.parentElement : null);
  let host = null;
  while (cur && cur.nodeType === 1) {
    if (!cur.isContentEditable) break;
    host = cur;
    cur = cur.parentElement;
  }
  return host;
};
const __ouPhoneOwnsEditingFocus = (el) => {
  const active = __ouPhoneActiveElementDeep();
  if (!active || active.nodeType !== 1) return false;
  if (!el.isContentEditable) {
    return active === el;
  }
  const activeTag = active.tagName;
  if (activeTag === 'INPUT' || activeTag === 'TEXTAREA' || activeTag === 'SELECT') {
    return false;
  }
  const targetHost = __ouPhoneEditingHost(el);
  const activeHost = __ouPhoneEditingHost(active);
  return Boolean(targetHost && activeHost === targetHost && __ouPhoneContainsComposed(el, active));
};
const __ouPhoneIsEditable = (el) => {
  if (!el || el.nodeType !== 1 || !el.isConnected) return false;
  if (el.isContentEditable) return true;
  const tag = el.tagName;
  if (tag === 'TEXTAREA') return !el.disabled && !el.readOnly;
  if (tag === 'INPUT') {
    const t = (el.type || 'text').toLowerCase();
    const nonText = ['button', 'submit', 'reset', 'checkbox', 'radio', 'file', 'image', 'range', 'color', 'hidden'];
    return !nonText.includes(t) && !el.disabled && !el.readOnly;
  }
  return false;
};
const __ouPhoneMatchText = (text, m) => {
  const n = __ouPhoneNorm(text);
  if (!m) return true;
  if (m.kind === 'regex') return new RegExp(m.source, m.flags).test(n);
  if (m.exact) return n === __ouPhoneNorm(m.value);
  return n.toLowerCase().includes(__ouPhoneNorm(m.value).toLowerCase());
};
const __ouPhoneRoleOf = (el) => {
  const explicit = (el.getAttribute('role') || '').trim().split(/\s+/)[0];
  if (explicit) return explicit.toLowerCase();
  const tag = el.tagName.toLowerCase();
  if (tag === 'button') return 'button';
  if (tag === 'input') {
    const t = (el.getAttribute('type') || 'text').toLowerCase();
    if (['button', 'submit', 'reset'].includes(t)) return 'button';
    if (t === 'checkbox') return 'checkbox';
    if (t === 'radio') return 'radio';
    return 'textbox';
  }
  if (tag === 'textarea') return 'textbox';
  if (tag === 'a' && el.hasAttribute('href')) return 'link';
  return '';
};
const __ouPhoneAccName = (el) => {
  const lb = el.getAttribute('aria-labelledby');
  if (lb) {
    const parts = lb.trim().split(/\s+/).map((id) => {
      const ref = document.getElementById(id);
      return ref ? __ouPhoneNorm(ref.getAttribute('aria-label') || ref.textContent) : '';
    }).filter(Boolean);
    if (parts.length) return __ouPhoneNorm(parts.join(' '));
  }
  const al = el.getAttribute('aria-label');
  if (al && al.trim()) return __ouPhoneNorm(al);
  if (el.tagName === 'INPUT' && ['button', 'submit', 'reset'].includes((el.type || '').toLowerCase()) && el.value) {
    return __ouPhoneNorm(el.value);
  }
  return __ouPhoneNorm(el.innerText || el.textContent || el.getAttribute('title') || el.getAttribute('placeholder') || '');
};
const __ouPhoneAllElements = () => {
  const out = [];
  const walk = (root) => {
    for (const el of root.querySelectorAll('*')) {
      out.push(el);
      if (el.shadowRoot) walk(el.shadowRoot);
    }
  };
  walk(document);
  return out;
};
const __ouPhoneEvalSpec = (spec) => {
  if (spec.kind === 'or') {
    const seen = new Set();
    const merged = [];
    for (const branch of spec.branches) {
      for (const el of __ouPhoneEvalSpec(branch)) {
        if (!seen.has(el)) { seen.add(el); merged.push(el); }
      }
    }
    return merged;
  }
  if (spec.kind === 'nth') {
    const list = __ouPhoneEvalSpec(spec.inner);
    const idx = spec.index < 0 ? list.length + spec.index : spec.index;
    return idx >= 0 && idx < list.length ? [list[idx]] : [];
  }
  const els = __ouPhoneAllElements();
  if (spec.kind === 'role') {
    return els.filter((el) =>
      __ouPhoneVisible(el) && !__ouPhoneAriaHidden(el) &&
      __ouPhoneRoleOf(el) === spec.role && __ouPhoneMatchText(__ouPhoneAccName(el), spec.name)
    );
  }
  if (spec.kind === 'testid') {
    return els.filter((el) => el.getAttribute('data-testid') === spec.value);
  }
  if (spec.kind === 'css') {
    const seen = new Set();
    const out = [];
    const walk = (root) => {
      for (const el of root.querySelectorAll(spec.selector)) {
        if (!seen.has(el)) { seen.add(el); out.push(el); }
      }
      for (const el of root.querySelectorAll('*')) {
        if (el.shadowRoot) walk(el.shadowRoot);
      }
    };
    walk(document);
    return out;
  }
  if (spec.kind === 'text') {
    const matched = els.filter((el) => {
      if (!__ouPhoneVisible(el)) return false;
      const tag = el.tagName;
      if (tag === 'SCRIPT' || tag === 'STYLE' || tag === 'NOSCRIPT') return false;
      return __ouPhoneMatchText(el.innerText || el.textContent || '', spec.matcher);
    });
    return matched.filter((el) => !matched.some((other) => other !== el && el.contains(other)));
  }
  return [];
};
"#;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PhoneTextMatcher {
    String { value: String, exact: bool },
    Regex { source: String, flags: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PhoneLocatorSpec {
    Role {
        role: String,
        name: Option<PhoneTextMatcher>,
    },
    Text {
        matcher: PhoneTextMatcher,
    },
    Testid {
        value: String,
    },
    Css {
        selector: String,
    },
    Nth {
        inner: Box<PhoneLocatorSpec>,
        index: isize,
    },
    Or {
        branches: Vec<PhoneLocatorSpec>,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PhoneWaitState {
    Visible,
    Hidden,
    Attached,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum PhoneCommand {
    Goto {
        url: String,
        timeout_ms: Option<u64>,
    },
    SetViewport {
        width: u32,
        height: u32,
        mobile: bool,
    },
    Url,
    Destinations,
    Fits {
        max_overflow: Option<f64>,
    },
    WaitFor {
        spec: PhoneLocatorSpec,
        state: PhoneWaitState,
        timeout_ms: Option<u64>,
    },
    IsVisible {
        spec: PhoneLocatorSpec,
    },
    Count {
        spec: PhoneLocatorSpec,
    },
    Click {
        spec: PhoneLocatorSpec,
        force: Option<bool>,
        timeout_ms: Option<u64>,
    },
    Fill {
        spec: PhoneLocatorSpec,
        value: String,
        timeout_ms: Option<u64>,
    },
    GetAttribute {
        spec: PhoneLocatorSpec,
        name: String,
    },
    TextContent {
        spec: PhoneLocatorSpec,
    },
    InnerText {
        spec: PhoneLocatorSpec,
    },
    InputValue {
        spec: PhoneLocatorSpec,
    },
    AllTextContents {
        spec: PhoneLocatorSpec,
    },
    BoundingBox {
        spec: PhoneLocatorSpec,
    },
    Screenshot {
        spec: Option<PhoneLocatorSpec>,
    },
    Close,
}

fn build_ws_guard_script(allowed_host: &str, token: &str) -> String {
    let host_json = serde_json::to_string(allowed_host).expect("serialize allowed host");
    let token_json = serde_json::to_string(token).expect("serialize local credential");
    format!(
        r#"(() => {{
  if (globalThis.__ouPhoneGuardInstalled) return;
  globalThis.__ouPhoneGuardInstalled = true;
  const allowedHost = {host_json};
  const authToken = {token_json};
  const Native = globalThis.WebSocket;
  if (!Native) return;
  globalThis.WebSocket = class extends Native {{
    constructor(address, ...rest) {{
      const base = (globalThis.location && globalThis.location.href) || undefined;
      if (new URL(String(address), base).host !== allowedHost) {{
        throw new Error("External socket disabled in fixture");
      }}
      super(address, ...rest);
    }}
  }};
  const nativeSend = Native.prototype.send;
  Native.prototype.send = function(data) {{
    try {{
      if (new URL(this.url).host === allowedHost && typeof data === "string") {{
        const message = JSON.parse(data);
        if (message && message.type === "hello") {{
          message.auth = {{ kind: "localCredential", token: authToken }};
          data = JSON.stringify(message);
        }}
      }}
    }} catch {{}}
    return nativeSend.call(this, data);
  }};
}})();"#
    )
}

fn resolve_chromium_bin() -> Result<String> {
    if let Ok(path) = std::env::var("ORDER_UP_CHROMIUM_BIN") {
        if !path.trim().is_empty() {
            return Ok(path);
        }
    }
    if let Ok(path) = std::env::var("ORDER_UP_CHROMIUM") {
        if !path.trim().is_empty() {
            return Ok(path);
        }
    }
    Ok("chromium".to_owned())
}

fn host_with_port(url: &Url) -> Result<String> {
    let host = url
        .host_str()
        .ok_or_else(|| anyhow!("phone-driver URL missing host"))?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

fn eval_spec_expr(spec: &PhoneLocatorSpec, extra: Option<&Value>, body: &str) -> Result<String> {
    let spec_json = serde_json::to_string(spec)?;
    let extra_json = match extra {
        Some(v) => serde_json::to_string(v)?,
        None => "null".to_owned(),
    };
    Ok(format!(
        r#"(() => {{
{PHONE_QUERY_ENGINE}
const spec = {spec_json};
const extra = {extra_json};
const els = __ouPhoneEvalSpec(spec);
{body}
}})()"#
    ))
}

async fn eval_phone_js(
    page: &CdpPage<'_>,
    expr: &str,
    deadline: tokio::time::Instant,
) -> Result<Value> {
    page.eval_value_until(expr, true, deadline)
        .await
        .map_err(|err| match err {
            StepError::Criterion(cat) => anyhow!("phone evaluation failed: {}", cat.as_str()),
            StepError::Infra(e) => e,
        })
}

async fn wait_for_spec(
    page: &CdpPage<'_>,
    spec: &PhoneLocatorSpec,
    state: PhoneWaitState,
    timeout_ms: u64,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    let state_str = match state {
        PhoneWaitState::Visible => "visible",
        PhoneWaitState::Hidden => "hidden",
        PhoneWaitState::Attached => "attached",
    };
    let expr = eval_spec_expr(
        spec,
        Some(&Value::String(state_str.to_owned())),
        r#"
if (els.length > 1) return { status: 'ambiguous', count: els.length };
if (extra === 'hidden') {
  return { status: (els.length === 0 || !__ouPhoneVisible(els[0])) ? 'ok' : 'pending' };
}
if (extra === 'attached') {
  return { status: els.length === 1 ? 'ok' : 'pending' };
}
return { status: (els.length === 1 && __ouPhoneVisible(els[0])) ? 'ok' : 'pending' };
"#,
    )?;
    loop {
        let res = eval_phone_js(page, &expr, deadline).await?;
        match res.get("status").and_then(Value::as_str) {
            Some("ok") => return Ok(()),
            Some("ambiguous") => {
                let count = res.get("count").and_then(Value::as_u64).unwrap_or(2);
                bail!("strict mode violation: locator resolved to {count} elements");
            }
            _ => {}
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            bail!("Timed out after {timeout_ms}ms waiting for locator ({state_str})");
        }
        tokio::time::sleep(POLL_INTERVAL.min(deadline - now)).await;
    }
}

/// Locates a unique, visible, actionable target, pins its exact DOM node via `RemoteObjectId`,
/// moves the pointer to `(x, y)`, revalidates original identity, uniqueness, actionability,
/// geometry, and composed hit target at `(x, y)` BEFORE dispatching `mousePressed`/`mouseReleased`,
/// and returns the pinned `RemoteObjectId` (caller must release it).
async fn locate_and_dispatch_phone_click(
    page: &CdpPage<'_>,
    spec: &PhoneLocatorSpec,
    check_editable: bool,
    force: bool,
    deadline: tokio::time::Instant,
) -> Result<String> {
    let spec_json = serde_json::to_string(spec)?;
    let check_editable_js = if check_editable { "true" } else { "false" };
    let force_js = if force { "true" } else { "false" };

    let locate_expr = format!(
        r#"(() => {{
{PHONE_QUERY_ENGINE}
const els = __ouPhoneEvalSpec({spec_json});
if (els.length > 1) return {{ ok: false, reason: 'ambiguous:' + els.length }};
if (els.length === 0) return {{ ok: false, reason: 'missing' }};
const el = els[0];
if (!el || !el.isConnected) return {{ ok: false, reason: 'detached' }};
if (!__ouPhoneVisible(el)) return {{ ok: false, reason: 'not_visible' }};
if (__ouPhoneIsDisabled(el)) return {{ ok: false, reason: 'disabled' }};
if ({check_editable_js} && !__ouPhoneIsEditable(el)) return {{ ok: false, reason: 'not_editable' }};
el.scrollIntoView({{ block: 'center', inline: 'center', behavior: 'instant' }});
const r = el.getBoundingClientRect();
if (r.width <= 0 || r.height <= 0) return {{ ok: false, reason: 'zero_box' }};
const x = r.left + r.width / 2;
const y = r.top + r.height / 2;
if (x < 0 || y < 0 || x >= window.innerWidth || y >= window.innerHeight) {{
  return {{ ok: false, reason: 'offscreen' }};
}}
if (!{force_js}) {{
  const hit = __ouPhoneDeepElementFromPoint(x, y);
  if (!hit || !__ouPhoneContainsComposed(el, hit)) {{
    return {{ ok: false, reason: 'obscured' }};
  }}
}}
return {{ ok: true, el, x, y }};
}})()"#
    );
    let read_meta_fn =
        "function() { return { ok: Boolean(this.ok), reason: this.reason ?? null, x: this.x ?? null, y: this.y ?? null }; }";
    let revalidate_after_move_fn = format!(
        r#"function() {{
{PHONE_QUERY_ENGINE}
const el = this.el;
const x = this.x;
const y = this.y;
if (!el || !el.isConnected) return {{ ok: false, reason: 'detached' }};
const els = __ouPhoneEvalSpec({spec_json});
if (els.length > 1) return {{ ok: false, reason: 'ambiguous:' + els.length }};
if (els.length !== 1) return {{ ok: false, reason: 'missing' }};
if (els[0] !== el) return {{ ok: false, reason: 'target_changed' }};
if (!__ouPhoneVisible(el)) return {{ ok: false, reason: 'not_visible' }};
if (__ouPhoneIsDisabled(el)) return {{ ok: false, reason: 'disabled' }};
if ({check_editable_js} && !__ouPhoneIsEditable(el)) return {{ ok: false, reason: 'not_editable' }};
const r = el.getBoundingClientRect();
if (r.width <= 0 || r.height <= 0) return {{ ok: false, reason: 'zero_box' }};
if (x < r.left || x > r.right || y < r.top || y > r.bottom) {{
  return {{ ok: false, reason: 'moving' }};
}}
if (x < 0 || y < 0 || x >= window.innerWidth || y >= window.innerHeight) {{
  return {{ ok: false, reason: 'offscreen' }};
}}
if (!{force_js}) {{
  const hit = __ouPhoneDeepElementFromPoint(x, y);
  if (!hit || !__ouPhoneContainsComposed(el, hit)) {{
    return {{ ok: false, reason: 'obscured' }};
  }}
}}
return {{ ok: true }};
}}"#
    );

    // Ensure the driven phone tab is foregrounded (e.g. after a same-origin popup opened)
    // so Chromium does not background-throttle Input.dispatchMouseEvent frames.
    page.call_until("Page.bringToFront", json!({}), deadline)
        .await?;

    let mut last_reason = "timeout".to_owned();
    loop {
        let obj_id = match page
            .eval_remote_object_until(&locate_expr, false, deadline)
            .await
        {
            Ok(id) => id,
            Err(StepError::Criterion(CriterionFailureCategory::ActionTimeout))
                if last_reason != "timeout" =>
            {
                bail!("Element not actionable: {last_reason}");
            }
            Err(StepError::Criterion(cat)) => bail!("phone locate failed: {}", cat.as_str()),
            Err(StepError::Infra(e)) => return Err(e),
        };
        let meta = match page
            .call_function_on_value_until(&obj_id, read_meta_fn, false, deadline)
            .await
        {
            Ok(v) => v,
            Err(err) => {
                page.release_remote_object(&obj_id, deadline).await;
                return Err(match err {
                    StepError::Criterion(CriterionFailureCategory::ActionTimeout)
                        if last_reason != "timeout" =>
                    {
                        anyhow!("Element not actionable: {last_reason}")
                    }
                    StepError::Criterion(cat) => anyhow!("phone meta failed: {}", cat.as_str()),
                    StepError::Infra(e) => e,
                });
            }
        };

        let mut coords: Option<(f64, f64)> = None;
        if let Value::Object(map) = meta {
            if map.get("ok").and_then(Value::as_bool) == Some(true) {
                if let (Some(x), Some(y)) = (
                    map.get("x").and_then(Value::as_f64),
                    map.get("y").and_then(Value::as_f64),
                ) {
                    coords = Some((x, y));
                }
            } else if let Some(reason) = map.get("reason").and_then(Value::as_str) {
                if let Some(count) = reason.strip_prefix("ambiguous:") {
                    page.release_remote_object(&obj_id, deadline).await;
                    bail!("strict mode violation: locator resolved to {count} elements");
                }
                last_reason = reason.to_owned();
            }
        }
        let Some((x, y)) = coords else {
            page.release_remote_object(&obj_id, deadline).await;
            let now = tokio::time::Instant::now();
            if now >= deadline {
                bail!("Element not actionable: {last_reason}");
            }
            tokio::time::sleep(POLL_INTERVAL.min(deadline - now)).await;
            continue;
        };

        // Move pointer first, then revalidate original target, uniqueness, geometry, and
        // composed hit target BEFORE dispatching mousePressed.
        if let Err(err) = page
            .call_until(
                "Input.dispatchMouseEvent",
                json!({ "type": "mouseMoved", "x": x, "y": y }),
                deadline,
            )
            .await
        {
            page.release_remote_object(&obj_id, deadline).await;
            return Err(err);
        }

        let recheck = match page
            .call_function_on_value_until(&obj_id, &revalidate_after_move_fn, false, deadline)
            .await
        {
            Ok(v) => v,
            Err(err) => {
                page.release_remote_object(&obj_id, deadline).await;
                return Err(match err {
                    StepError::Criterion(cat) => {
                        anyhow!("phone post-move recheck failed: {}", cat.as_str())
                    }
                    StepError::Infra(e) => e,
                });
            }
        };
        if recheck.get("ok").and_then(Value::as_bool) != Some(true) {
            let reason = recheck
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("recheck_failed");
            page.release_remote_object(&obj_id, deadline).await;
            if let Some(count) = reason.strip_prefix("ambiguous:") {
                bail!("strict mode violation: locator resolved to {count} elements after movement");
            }
            last_reason = reason.to_owned();
            let now = tokio::time::Instant::now();
            if now >= deadline {
                bail!("Element not actionable after movement: {last_reason}");
            }
            tokio::time::sleep(POLL_INTERVAL.min(deadline - now)).await;
            continue;
        }

        if let Err(err) = page
            .call_until(
                "Input.dispatchMouseEvent",
                json!({
                    "type": "mousePressed",
                    "x": x,
                    "y": y,
                    "button": "left",
                    "clickCount": 1,
                }),
                deadline,
            )
            .await
        {
            page.release_remote_object(&obj_id, deadline).await;
            return Err(err);
        }
        if let Err(err) = page
            .call_until(
                "Input.dispatchMouseEvent",
                json!({
                    "type": "mouseReleased",
                    "x": x,
                    "y": y,
                    "button": "left",
                    "clickCount": 1,
                }),
                deadline,
            )
            .await
        {
            page.release_remote_object(&obj_id, deadline).await;
            return Err(err);
        }
        return Ok(obj_id);
    }
}

async fn execute_phone_command(
    page: &mut CdpPage<'_>,
    origin_url: &Url,
    cmd: PhoneCommand,
) -> Result<Value> {
    match cmd {
        PhoneCommand::Goto { url, timeout_ms } => {
            let target = Url::parse(&url).context("parse goto URL")?;
            ensure!(
                target.origin() == origin_url.origin(),
                "phone-driver goto refused cross-origin URL"
            );
            let deadline =
                tokio::time::Instant::now() + Duration::from_millis(timeout_ms.unwrap_or(30_000));
            page.drain_stale_events();
            let nav = page
                .call_until("Page.navigate", json!({ "url": target.as_str() }), deadline)
                .await?;
            if let Some(err_text) = nav.get("errorText").and_then(Value::as_str) {
                bail!("Navigation failed: {err_text}");
            }
            loop {
                match tokio::time::timeout_at(deadline, page.events.recv()).await {
                    Ok(Some(ev)) if ev.method == "Page.domContentEventFired" => break,
                    Ok(Some(_)) => continue,
                    Ok(None) => bail!("CDP event stream closed during navigation"),
                    Err(_) => bail!("goto timed out: {url}"),
                }
            }
            let current = eval_phone_js(page, "location.href", deadline)
                .await?
                .as_str()
                .unwrap_or(target.as_str())
                .to_owned();
            Ok(json!({ "ok": true, "url": current }))
        }
        PhoneCommand::SetViewport {
            width,
            height,
            mobile,
        } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            page.call_until(
                "Emulation.setDeviceMetricsOverride",
                json!({
                    "width": width,
                    "height": height,
                    "deviceScaleFactor": 1,
                    "mobile": mobile,
                }),
                deadline,
            )
            .await?;
            Ok(json!({ "ok": true }))
        }
        PhoneCommand::Url => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let current = eval_phone_js(page, "location.href", deadline)
                .await?
                .as_str()
                .unwrap_or("about:blank")
                .to_owned();
            Ok(json!({ "ok": true, "url": current }))
        }
        PhoneCommand::Destinations => Ok(json!({ "ok": true })),
        PhoneCommand::Fits { max_overflow } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let tol = max_overflow.unwrap_or(2.0);
            let expr = format!(
                "(() => ({{ scrollWidth: document.documentElement.scrollWidth, innerWidth: window.innerWidth, fits: document.documentElement.scrollWidth <= window.innerWidth + ({tol}) }}))()"
            );
            let val = eval_phone_js(page, &expr, deadline).await?;
            Ok(json!({
                "ok": true,
                "fits": val.get("fits").and_then(Value::as_bool).unwrap_or(false),
                "scroll_width": val.get("scrollWidth").cloned().unwrap_or(Value::Null),
                "inner_width": val.get("innerWidth").cloned().unwrap_or(Value::Null),
            }))
        }
        PhoneCommand::WaitFor {
            spec,
            state,
            timeout_ms,
        } => {
            wait_for_spec(page, &spec, state, timeout_ms.unwrap_or(30_000)).await?;
            Ok(json!({ "ok": true }))
        }
        PhoneCommand::IsVisible { spec } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let expr = eval_spec_expr(
                &spec,
                None,
                r#"
if (els.length > 1) return { status: 'ambiguous', count: els.length };
return { status: 'ok', value: els.length === 1 && __ouPhoneVisible(els[0]) };
"#,
            )?;
            let res = eval_phone_js(page, &expr, deadline).await?;
            if res.get("status").and_then(Value::as_str) == Some("ambiguous") {
                let count = res.get("count").and_then(Value::as_u64).unwrap_or(2);
                bail!("strict mode violation: locator resolved to {count} elements");
            }
            Ok(
                json!({ "ok": true, "value": res.get("value").and_then(Value::as_bool).unwrap_or(false) }),
            )
        }
        PhoneCommand::Count { spec } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let expr = eval_spec_expr(&spec, None, "return els.length;")?;
            let val = eval_phone_js(page, &expr, deadline).await?;
            Ok(json!({ "ok": true, "value": val.as_u64().unwrap_or(0) }))
        }
        PhoneCommand::Click {
            spec,
            force,
            timeout_ms,
        } => {
            let timeout = timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
            let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout);
            let obj_id = locate_and_dispatch_phone_click(
                page,
                &spec,
                false,
                force.unwrap_or(false),
                deadline,
            )
            .await?;
            page.release_remote_object(&obj_id, deadline).await;
            Ok(json!({ "ok": true }))
        }
        PhoneCommand::Fill {
            spec,
            value,
            timeout_ms,
        } => {
            let timeout = timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
            let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout);
            let spec_json = serde_json::to_string(&spec)?;

            // Focus target via pinned, uniquely resolved, post-mouseMoved revalidated click.
            let obj_id =
                locate_and_dispatch_phone_click(page, &spec, true, false, deadline).await?;

            let verify_focus_fn = format!(
                r#"function() {{
{PHONE_QUERY_ENGINE}
const el = this.el;
if (!el || !el.isConnected || !__ouPhoneIsEditable(el)) return false;
const els = __ouPhoneEvalSpec({spec_json});
if (els.length !== 1 || els[0] !== el) return false;
return __ouPhoneOwnsEditingFocus(el);
}}"#
            );
            let verify_final_fn = format!(
                r#"function() {{
{PHONE_QUERY_ENGINE}
const el = this.el;
if (!el || !el.isConnected) return {{ status: 'identity_lost' }};
const els = __ouPhoneEvalSpec({spec_json});
if (els.length !== 1 || els[0] !== el) return {{ status: 'identity_lost' }};
if (!__ouPhoneOwnsEditingFocus(el)) return {{ status: 'focus_lost' }};
const actual = el.isContentEditable ? (el.textContent ?? '') : (el.value ?? '');
return {{ status: 'ok', value: actual }};
}}"#
            );

            let fill_res: Result<()> = async {
                // 1. Verify original element still resolves uniquely and owns editing-host focus.
                let focused_before = page
                    .call_function_on_value_until(&obj_id, &verify_focus_fn, false, deadline)
                    .await
                    .map_err(|err| match err {
                        StepError::Criterion(cat) => {
                            anyhow!("phone fill focus check failed: {}", cat.as_str())
                        }
                        StepError::Infra(e) => e,
                    })?;
                ensure!(
                    focused_before == Value::Bool(true),
                    "Fill target lost focus or identity before selectAll"
                );

                // 2. Select existing content via trusted CDP selectAll.
                page.call_until(
                    "Input.dispatchKeyEvent",
                    json!({
                        "type": "rawKeyDown",
                        "modifiers": 2,
                        "key": "a",
                        "code": "KeyA",
                        "windowsVirtualKeyCode": 65,
                        "commands": ["selectAll"],
                    }),
                    deadline,
                )
                .await?;
                page.call_until(
                    "Input.dispatchKeyEvent",
                    json!({
                        "type": "keyUp",
                        "modifiers": 2,
                        "key": "a",
                        "code": "KeyA",
                        "windowsVirtualKeyCode": 65,
                    }),
                    deadline,
                )
                .await?;

                // 3. Re-verify original element identity and focus BEFORE replacing/clearing so
                // focus redirection or DOM swapping during selectAll cannot mutate another field.
                let focused_after_select = page
                    .call_function_on_value_until(&obj_id, &verify_focus_fn, false, deadline)
                    .await
                    .map_err(|err| match err {
                        StepError::Criterion(cat) => {
                            anyhow!("phone fill focus recheck failed: {}", cat.as_str())
                        }
                        StepError::Infra(e) => e,
                    })?;
                ensure!(
                    focused_after_select == Value::Bool(true),
                    "Fill target lost focus or identity after selectAll"
                );

                // 4. Non-empty replacement replaces the selection atomically via Input.insertText
                // without a separate destructive Backspace clear; only empty fill dispatches Backspace.
                if value.is_empty() {
                    page.call_until(
                        "Input.dispatchKeyEvent",
                        json!({
                            "type": "rawKeyDown",
                            "key": "Backspace",
                            "code": "Backspace",
                            "windowsVirtualKeyCode": 8,
                            "commands": ["deleteBackward"],
                        }),
                        deadline,
                    )
                    .await?;
                    page.call_until(
                        "Input.dispatchKeyEvent",
                        json!({
                            "type": "keyUp",
                            "key": "Backspace",
                            "code": "Backspace",
                            "windowsVirtualKeyCode": 8,
                        }),
                        deadline,
                    )
                    .await?;
                } else {
                    page.call_until("Input.insertText", json!({ "text": value }), deadline)
                        .await?;
                }

                // 5. Verify identity, focus, and resulting value directly on the original element.
                let final_val = page
                    .call_function_on_value_until(&obj_id, &verify_final_fn, false, deadline)
                    .await
                    .map_err(|err| match err {
                        StepError::Criterion(cat) => {
                            anyhow!("phone fill verify failed: {}", cat.as_str())
                        }
                        StepError::Infra(e) => e,
                    })?;
                match final_val.get("status").and_then(Value::as_str) {
                    Some("ok") => match final_val.get("value").and_then(Value::as_str) {
                        Some(actual) if actual == value => Ok(()),
                        _ => bail!("Fill value mismatch on target element"),
                    },
                    Some("identity_lost") | Some("focus_lost") => {
                        bail!("Fill target lost focus or identity after input")
                    }
                    _ => bail!("Fill value verification failed"),
                }
            }
            .await;

            page.release_remote_object(&obj_id, deadline).await;
            fill_res?;
            Ok(json!({ "ok": true }))
        }
        PhoneCommand::GetAttribute { spec, name } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let expr = eval_spec_expr(
                &spec,
                Some(&Value::String(name)),
                r#"
if (els.length > 1) return { status: 'ambiguous', count: els.length };
return { status: 'ok', value: els.length === 1 ? els[0].getAttribute(extra) : null };
"#,
            )?;
            let res = eval_phone_js(page, &expr, deadline).await?;
            if res.get("status").and_then(Value::as_str) == Some("ambiguous") {
                let count = res.get("count").and_then(Value::as_u64).unwrap_or(2);
                bail!("strict mode violation: locator resolved to {count} elements");
            }
            Ok(json!({ "ok": true, "value": res.get("value").cloned().unwrap_or(Value::Null) }))
        }
        PhoneCommand::TextContent { spec } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let expr = eval_spec_expr(
                &spec,
                None,
                r#"
if (els.length > 1) return { status: 'ambiguous', count: els.length };
return { status: 'ok', value: els.length === 1 ? (els[0].textContent || '') : null };
"#,
            )?;
            let res = eval_phone_js(page, &expr, deadline).await?;
            if res.get("status").and_then(Value::as_str) == Some("ambiguous") {
                let count = res.get("count").and_then(Value::as_u64).unwrap_or(2);
                bail!("strict mode violation: locator resolved to {count} elements");
            }
            Ok(json!({ "ok": true, "value": res.get("value").cloned().unwrap_or(Value::Null) }))
        }
        PhoneCommand::InnerText { spec } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let expr = eval_spec_expr(
                &spec,
                None,
                r#"
if (els.length > 1) return { status: 'ambiguous', count: els.length };
return { status: 'ok', value: els.length === 1 ? (els[0].innerText || '') : '' };
"#,
            )?;
            let res = eval_phone_js(page, &expr, deadline).await?;
            if res.get("status").and_then(Value::as_str) == Some("ambiguous") {
                let count = res.get("count").and_then(Value::as_u64).unwrap_or(2);
                bail!("strict mode violation: locator resolved to {count} elements");
            }
            Ok(
                json!({ "ok": true, "value": res.get("value").cloned().unwrap_or(Value::String(String::new())) }),
            )
        }
        PhoneCommand::InputValue { spec } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let expr = eval_spec_expr(
                &spec,
                None,
                r#"
if (els.length > 1) return { status: 'ambiguous', count: els.length };
return { status: 'ok', value: els.length === 1 ? (els[0].value ?? null) : null };
"#,
            )?;
            let res = eval_phone_js(page, &expr, deadline).await?;
            if res.get("status").and_then(Value::as_str) == Some("ambiguous") {
                let count = res.get("count").and_then(Value::as_u64).unwrap_or(2);
                bail!("strict mode violation: locator resolved to {count} elements");
            }
            Ok(json!({ "ok": true, "value": res.get("value").cloned().unwrap_or(Value::Null) }))
        }
        PhoneCommand::AllTextContents { spec } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let expr =
                eval_spec_expr(&spec, None, "return els.map((el) => el.textContent || '');")?;
            let val = eval_phone_js(page, &expr, deadline).await?;
            Ok(json!({ "ok": true, "value": val }))
        }
        PhoneCommand::BoundingBox { spec } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let expr = eval_spec_expr(
                &spec,
                None,
                r#"
if (els.length > 1) return { status: 'ambiguous', count: els.length };
if (els.length === 0 || !__ouPhoneVisible(els[0])) return { status: 'ok', value: null };
const r = els[0].getBoundingClientRect();
return { status: 'ok', value: { x: r.x, y: r.y, width: r.width, height: r.height } };
"#,
            )?;
            let res = eval_phone_js(page, &expr, deadline).await?;
            if res.get("status").and_then(Value::as_str) == Some("ambiguous") {
                let count = res.get("count").and_then(Value::as_u64).unwrap_or(2);
                bail!("strict mode violation: locator resolved to {count} elements");
            }
            Ok(json!({ "ok": true, "value": res.get("value").cloned().unwrap_or(Value::Null) }))
        }
        PhoneCommand::Screenshot { spec } => {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS);
            let params = if let Some(spec) = spec {
                let expr = eval_spec_expr(
                    &spec,
                    None,
                    r#"
if (els.length > 1) return { status: 'ambiguous', count: els.length };
if (els.length === 0 || !__ouPhoneVisible(els[0])) return { status: 'ok', value: null };
const r = els[0].getBoundingClientRect();
return { status: 'ok', value: { x: r.x, y: r.y, width: r.width, height: r.height } };
"#,
                )?;
                let res = eval_phone_js(page, &expr, deadline).await?;
                if res.get("status").and_then(Value::as_str) == Some("ambiguous") {
                    let count = res.get("count").and_then(Value::as_u64).unwrap_or(2);
                    bail!("strict mode violation: locator resolved to {count} elements");
                }
                let bx = res.get("value").cloned().unwrap_or(Value::Null);
                if bx.is_null() {
                    bail!("Cannot screenshot hidden element");
                }
                json!({
                    "format": "png",
                    "clip": {
                        "x": bx["x"],
                        "y": bx["y"],
                        "width": bx["width"],
                        "height": bx["height"],
                        "scale": 1,
                    }
                })
            } else {
                json!({ "format": "png" })
            };
            let shot = page
                .call_until("Page.captureScreenshot", params, deadline)
                .await?;
            let data = shot
                .get("data")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("missing screenshot data"))?;
            Ok(json!({ "ok": true, "png_base64": data }))
        }
        PhoneCommand::Close => Ok(json!({ "ok": true, "closed": true })),
    }
}

/// Entrypoint for `order-up-verifier phone-driver <ORIGIN_URL> <TOKEN_FILE>`.
pub async fn run_cli<I>(mut args: I) -> i32
where
    I: Iterator<Item = String>,
{
    match run_inner(&mut args).await {
        Ok(()) => 0,
        Err(err) => {
            eprintln!("phone-driver failed: {err:#}");
            1
        }
    }
}

async fn run_inner<I>(args: &mut I) -> Result<()>
where
    I: Iterator<Item = String>,
{
    let origin_arg = args.next().ok_or_else(|| {
        anyhow!("usage: order-up-verifier phone-driver <ORIGIN_URL> <TOKEN_FILE>")
    })?;
    let token_path = args.next().ok_or_else(|| {
        anyhow!("usage: order-up-verifier phone-driver <ORIGIN_URL> <TOKEN_FILE>")
    })?;
    ensure!(
        args.next().is_none(),
        "unexpected extra arguments to phone-driver"
    );

    let origin_url = Url::parse(&origin_arg).context("parse phone-driver origin URL")?;
    let allowed_host = host_with_port(&origin_url)?;
    let token = std::fs::read_to_string(Path::new(&token_path))
        .with_context(|| format!("read local-credential from {token_path}"))?
        .trim()
        .to_owned();
    let chromium_bin = resolve_chromium_bin()?;
    let init_script = build_ws_guard_script(&allowed_host, &token);

    let policy = PhonePolicy {
        context_id: None,
        main_target_id: None,
        popup_target_ids: HashSet::new(),
        foreign_context_target_ids: HashSet::new(),
        destinations: Vec::new(),
        init_script: init_script.clone(),
        worker_init_script: init_script.clone(),
    };
    let browser =
        CdpBrowser::launch_with_phone_policy(&chromium_bin, origin_url.origin(), Some(policy))
            .await?;

    let init_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut page = CdpPage::open_isolated(&browser.handle, &origin_url).await?;
    browser
        .handle
        .set_phone_main_target(page.context_id.clone(), page.target_id.clone());

    let setup_result: Result<()> = async {
        page.call_until(
            "Page.addScriptToEvaluateOnNewDocument",
            json!({ "source": init_script }),
            init_deadline,
        )
        .await?;
        // Pause every newly created popup, iframe, or worker target BEFORE navigation/JS runs
        // so the reader thread installs the WebSocket host guard before releasing it.
        browser
            .call_until(
                None,
                "Target.setAutoAttach",
                json!({
                    "autoAttach": true,
                    "waitForDebuggerOnStart": true,
                    "flatten": true,
                }),
                init_deadline,
            )
            .await?;
        page.call_until(
            "Target.setAutoAttach",
            json!({
                "autoAttach": true,
                "waitForDebuggerOnStart": true,
                "flatten": true,
            }),
            init_deadline,
        )
        .await?;
        page.call_until(
            "Emulation.setDeviceMetricsOverride",
            json!({
                "width": 1280,
                "height": 860,
                "deviceScaleFactor": 1,
                "mobile": false,
            }),
            init_deadline,
        )
        .await?;
        Ok(())
    }
    .await;

    if let Err(err) = setup_result {
        let _ = page.dispose().await;
        browser.close().await;
        return Err(err);
    }

    {
        let mut stdout = std::io::stdout().lock();
        writeln!(
            stdout,
            "{}",
            json!({
                "ready": true,
                "origin": origin_url.origin().ascii_serialization(),
            })
        )?;
        stdout.flush()?;
    }

    let (line_tx, mut line_rx) = mpsc::channel(32);
    std::thread::Builder::new()
        .name("order-up-phone-stdin".to_owned())
        .spawn(move || {
            let stdin = std::io::stdin();
            let mut reader = BufReader::new(stdin.lock());
            loop {
                match read_bounded_line(&mut reader, MAX_PHONE_LINE_BYTES) {
                    Ok(Some(line)) => {
                        if line_tx.blocking_send(Ok(line)).is_err() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        let _ = line_tx.blocking_send(Err(err));
                        break;
                    }
                }
            }
        })
        .context("spawn phone-driver stdin reader thread")?;

    let mut close_destinations: Option<Vec<String>> = None;
    let loop_result: Result<()> = async {
        while let Some(line_res) = line_rx.recv().await {
            let line = line_res.context("read phone-driver command")?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mut reply = match serde_json::from_str::<PhoneCommand>(trimmed) {
                Err(err) => {
                    json!({ "ok": false, "error": format!("invalid phone command: {err}") })
                }
                Ok(PhoneCommand::Close) => {
                    close_destinations = Some(browser.handle.phone_destinations());
                    break;
                }
                Ok(cmd) => match execute_phone_command(&mut page, &origin_url, cmd).await {
                    Ok(val) => val,
                    Err(err) => json!({ "ok": false, "error": format!("{err:#}") }),
                },
            };
            if let Some(obj) = reply.as_object_mut() {
                obj.insert(
                    "destinations".to_owned(),
                    json!(browser.handle.phone_destinations()),
                );
            }
            let mut stdout = std::io::stdout().lock();
            writeln!(stdout, "{reply}")?;
            stdout.flush()?;
        }
        Ok(())
    }
    .await;

    // Dispose browser context, close/reap Chromium, and drop temp user-data-dir BEFORE
    // acknowledging `close` so callers can await graceful exit without leaking Chromium/profiles.
    let _ = page.dispose().await;
    browser.close().await;
    if let Some(destinations) = close_destinations {
        let mut stdout = std::io::stdout().lock();
        writeln!(
            stdout,
            "{}",
            json!({
                "ok": true,
                "closed": true,
                "destinations": destinations,
            })
        )?;
        stdout.flush()?;
    }
    loop_result
}
