//! Independent expected-output regression test suite for Order Up's sole native Rust CDP
//! browser driver (`ORDER_UP_BROWSER_DRIVER` = packaged `bwrap` `browser-driver`).
//!
//! Covers:
//! - Non-ignored fast schema preflight (`regression_fixture_schemas_pass_validate_app`) validating
//!   all batch, interactive review, calibration, and fail-closed fixtures plus the interactive
//!   review invalid-input corpus without launching browsers.
//! - Sandboxed end-to-end Rust CDP execution (`-- --ignored`):
//!   - 29 batch criteria across 3 schema-valid batches (W3C AccName 1.2, hidden descendants,
//!     label precedence, fieldset/legend, table/caption, CSS ::before/::after, chained filters,
//!     nested open shadow DOM, scoped XPath, raw role= equality/case/ops/invalid attributes,
//!     aria-disabled inheritance + override + fieldset first-legend, aria-expanded absent vs false,
//!     indeterminate checkbox, UTF-8 vs competing mojibake decoys, unquoted CSS escapes vs competing
//!     decoys, hex escapes with whitespace terminators, ASCII case-insensitive pseudos, and quoted/
//!     escaped/non-CSS comment controls)
//!   - 23 valid interactive review commands across 2 sessions
//!   - Synchronous in-memory `/hits` tracking positive calibration & read-only `/app` sandbox proof
//!   - Interactive review invalid-input validation before effects (blank, malformed,
//!     non-object, unknown op, empty try, missing initial open, >12 steps, extra keys, unknown check
//!     with/without steps, invalid paths/fields, invalid inspect: null/blank/wrong type/>300 chars)
//!     asserting deterministic `{"error":"invalid_input"}`, zero raw payload/sentinel disclosure,
//!     zero unintended side effects on `/hits`, and healthy follow-up 1-step, 12-step, and check commands
//!   - 16 fail-closed `unsupported_locator` rejections (exit 1, empty stdout, fixed category, zero
//!     sentinel disclosure)
//!
//! Run explicitly via:
//! `ORDER_UP_BROWSER_DRIVER=<path> cargo test --locked -p order-up-verifier --test browser_driver_regression -- --ignored --nocapture`

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};

use order_up_verifier::browser::{validate_app, validate_review_command};
use order_up_verifier::browser_driver::{parse_and_validate_review_line, DriverErrorCategory};
use order_up_verifier::browser_locator::{LocatorError, ParsedLocator};
use serde_json::{json, Value};

fn require_driver_env(var: &str) -> String {
    let val = std::env::var(var).unwrap_or_else(|_| {
        panic!("{var} must be set to run sandboxed Rust CDP browser regression tests")
    });
    assert!(
        Path::new(&val).is_file(),
        "{var} does not point to an executable file: {val}"
    );
    val
}

const REGRESSION_APP_PY: &str = r#"
import http.server, os, socketserver

HTML = """<!doctype html><html><head><meta charset="utf-8"><style>
  .gen::before { content: "Pre "; }
  .gen::after { content: " Post"; }
  .sr-none { display: none; }
  .sr-vis { visibility: hidden; }
</style></head><body>
  <p id="hit-log">NONE</p>

  <!-- 1. aria-labelledby pointing to span with aria-label != inner text + decoy -->
  <span id="lbl-real" aria-label="Real Action">Decoy Text</span>
  <button id="btn-real" aria-labelledby="lbl-real" onclick="hit('btn-real')">Inner</button>
  <button id="btn-decoy" onclick="hit('btn-decoy')">Decoy Text</button>

  <!-- 2. Hidden descendants excluded from accessible name -->
  <button id="btn-hid" onclick="hit('btn-hid')">Visible <span class="sr-none">HiddenNone</span><span class="sr-vis">HiddenVis</span></button>

  <!-- 3. Hidden aria-labelledby target -->
  <div id="hid-lbl" style="display:none">PlainHidden</div>
  <button id="btn-hid-lbl" aria-labelledby="hid-lbl" onclick="hit('btn-hid-lbl')">Fallback</button>

  <!-- 4. Label precedence: aria-label > label[for] > title > placeholder -->
  <label for="inp-prec">Native Label</label>
  <input id="inp-prec" aria-label="Aria Wins" placeholder="Place" title="Title" oninput="hit('inp-prec:' + this.value)" />
  <label for="inp-nat">Native Only <span class="sr-none">No</span></label>
  <input id="inp-nat" placeholder="Place2" title="Title2" oninput="hit('inp-nat:' + this.value)" />
  <input id="inp-ph-title" placeholder="Place3" title="Title3" oninput="hit('inp-ph-title:' + this.value)" />
  <input id="inp-ph-only" placeholder="PlaceOnly" oninput="hit('inp-ph-only:' + this.value)" />

  <!-- 5. fieldset/legend and table/caption -->
  <fieldset id="fs1"><legend>Billing Info</legend><button id="fs-btn" onclick="hit('fs-btn')">Pay</button></fieldset>
  <table id="tbl1"><caption>Monthly Totals</caption><tr><td><button id="tbl-btn" onclick="hit('tbl-btn')">Row1</button></td></tr></table>

  <!-- 6. CSS ::before / ::after generated text -->
  <button id="btn-gen" class="gen" onclick="hit('btn-gen')">Mid</button>

  <!-- 7. Chained filters & middle filters with decoy -->
  <div id="card-a">CardAlpha <button id="btn-card-a" onclick="hit('btn-card-a')">Go</button></div>
  <div id="card-b">CardBeta <button id="btn-card-b" onclick="hit('btn-card-b')">CardAlpha</button></div>
  <button id="btn-hidden-dup" style="display:none" onclick="hit('btn-hidden-dup')">DupAction</button>
  <button id="btn-visible-dup" onclick="hit('btn-visible-dup')">DupAction</button>

  <!-- 8. Nested open shadow roots + :is / :not / :has -->
  <div id="sh-outer"></div>
  <div id="sh-other"><span class="other">O</span></div>

  <!-- 9. Scoped XPath: outside-only panel vs inside/outside panel -->
  <button id="xp-outside-only" class="xp-only" onclick="hit('xp-outside-only')">Outside Only</button>
  <div id="empty-panel"><span>No button here</span></div>
  <div id="scoped-panel"><button id="xp-inside" class="xp-shared" onclick="hit('xp-inside')">Scoped Btn</button></div>
  <button id="xp-outside-decoy" class="xp-shared" onclick="hit('xp-outside-decoy')">Outside Decoy</button>

  <!-- 10. Raw role= name equality vs prefix/case decoys -->
  <button id="btn-save-draft" onclick="hit('btn-save-draft')">Save draft</button>
  <button id="btn-exact-case" onclick="hit('btn-exact-case')">Publish</button>

  <!-- 11. Disabled semantics: aria-disabled direct, ancestor inheritance, override, fieldset first legend -->
  <div aria-disabled="true" id="aria-dis-wrap">
    <button id="btn-aria-dis-inh" onclick="hit('btn-aria-dis-inh')">Inherited Disabled</button>
    <input id="inp-aria-dis-inh" oninput="hit('inp-aria-dis-inh:' + this.value)" />
    <button id="btn-aria-dis-override" aria-disabled="false" onclick="hit('btn-aria-dis-override')">Override Enabled</button>
  </div>
  <div role="button" id="role-btn-dis" aria-disabled="true" tabindex="0" onclick="hit('role-btn-dis')">Role Disabled</div>
  <fieldset id="fs-disabled" disabled>
    <legend>
      <button id="fs-legend-btn" onclick="hit('fs-legend-btn')">Legend Action</button>
      <input id="fs-legend-inp" oninput="hit('fs-legend-inp:' + this.value)" />
    </legend>
    <button id="fs-body-btn" onclick="hit('fs-body-btn')">Body Disabled</button>
    <input id="fs-body-inp" oninput="hit('fs-body-inp:' + this.value)" />
  </fieldset>

  <!-- 12. aria-expanded absent vs false vs true, rowgroup decoy, and native indeterminate checkbox -->
  <button id="exp-absent" class="exp-grp" onclick="hit('exp-absent')">Exp Absent</button>
  <button id="exp-false" class="exp-grp" aria-expanded="false" onclick="hit('exp-false')">Exp False</button>
  <button id="exp-true" class="exp-grp" aria-expanded="true" onclick="hit('exp-true')">Exp True</button>
  <div id="rg-expanded" role="rowgroup" aria-expanded="true" onclick="hit('rg-expanded')">Rowgroup Decoy</div>
  <input id="cb-indet" type="checkbox" aria-label="Tri State" onchange="hit('cb-indet')" />
  <input id="cb-unchecked" type="checkbox" aria-label="Plain Unchecked" onchange="hit('cb-unchecked')" />

  <!-- 13. UTF-8 accented filters, non-Latin identifiers, and competing mojibake decoys -->
  <button id="btn-cafe" onclick="hit('btn-cafe')">Café</button>
  <button id="btn-cafe-mojibake" onclick="hit('btn-cafe-mojibake')">CafÃ©</button>
  <div class="αβγ-card">
    <button id="btn-nonlatin-real" class="кнопка" data-label="Crème" onclick="hit('btn-nonlatin-real')">код</button>
  </div>
  <div class="Î±Î²Î³-card">
    <button id="btn-nonlatin-mojibake" class="ÐºÐ½Ð¾Ð¿ÐºÐ°" data-label="CrÃ¨me" onclick="hit('btn-nonlatin-mojibake')">ÐºÐ¾Ð´</button>
  </div>
  <div class="日本語-card">
    <button id="btn-jp-real" onclick="hit('btn-jp-real')">送信</button>
  </div>

  <!-- 14. Unquoted CSS escapes (colon, hex + space terminator, backslash) vs competing decoys -->
  <button id="café:visible" class="primary" onclick="hit('esc-colon-real')">Escaped Colon Real</button>
  <button id="café.primary" onclick="hit('esc-colon-decoy')">Escaped Colon Decoy</button>
  <button id="café\\" onclick="hit('esc-backslash-real')">Escaped Backslash Real</button>
  <button id="a b" class="primary" onclick="hit('esc-hexspace-real')">Hex Space Real</button>
  <button id="a" onclick="hit('esc-hexspace-decoy')">Hex Space Decoy</button>
  <div id="a ">
    <button id="esc-hexspace-child" onclick="hit('esc-hexspace-child')">Hex Space Child</button>
  </div>

  <!-- 15. Quoted comment-like strings, escaped comment-like ID, and non-CSS /* controls -->
  <button id="btn-comment-attr" data-note="/*:HAS-TEXT('Decoy')*/" onclick="hit('btn-comment-attr')">/* literal */</button>
  <button id="esc/*id" onclick="hit('btn-esc-comment-id')">Escaped Comment ID</button>

  <!-- 16. opacity:0 visibility semantics: transparent first button vs opaque competing button -->
  <button id="btn-op-zero" class="op-btn" style="opacity:0" onclick="hit('btn-op-zero')">Transparent First</button>
  <button id="btn-op-one" class="op-btn" onclick="hit('btn-op-one')">Opaque Second</button>
  <script>
    function hit(label) {
      document.getElementById('hit-log').textContent = label;
      if (window.location.search === '?track=1') {
        const xhr = new XMLHttpRequest();
        xhr.open('GET', '/hit?l=' + encodeURIComponent(label), false);
        xhr.send();
      }
    }
    const sr1 = document.getElementById('sh-outer').attachShadow({ mode: 'open' });
    sr1.innerHTML = '<div id="sh-inner"></div><button id="sh-btn-skip" class="skip">Skip</button>';
    sr1.getElementById('sh-btn-skip').addEventListener('click', () => hit('sh-btn-skip'));
    const sr2 = sr1.getElementById('sh-inner').attachShadow({ mode: 'open' });
    sr2.innerHTML = '<button id="sh-deep-btn" class="target" data-testid="deep-go">Deep Hit</button><span class="marker">M</span>';
    sr2.getElementById('sh-deep-btn').addEventListener('click', () => hit('sh-deep-btn'));
    document.getElementById('cb-indet').indeterminate = true;
  </script>
</body></html>"""

RECORDED_HITS = []

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def do_GET(self):
        if self.path == "/ready":
            body = b"ready"
            ctype = "text/plain"
        elif self.path == "/" or self.path == "/?track=1":
            body = HTML.encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif self.path.startswith("/hit?l="):
            label = self.path.split("?l=", 1)[1]
            RECORDED_HITS.append(label)
            body = b"ok"
            ctype = "text/plain"
        elif self.path == "/hits":
            joined = ",".join(RECORDED_HITS) if RECORDED_HITS else "NONE"
            body = f"<!doctype html><html><body><p id=\"server-hits\">{joined}</p></body></html>".encode("utf-8")
            ctype = "text/html; charset=utf-8"
        elif self.path == "/ro-check":
            try:
                with open("/app/should_fail_ro", "w", encoding="utf-8") as fh:
                    fh.write("x")
                status = "WRITABLE_BUG"
            except OSError:
                status = "RO_OK"
            body = f"<!doctype html><html><body><p id=\"ro-status\">{status}</p></body></html>".encode("utf-8")
            ctype = "text/html; charset=utf-8"
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

port = int(os.environ["PORT"])
with socketserver.TCPServer(("127.0.0.1", port), Handler) as srv:
    srv.serve_forever()
"#;

fn run_batch(driver: &str, work: &Path, spec: &Value) -> (i32, String, String) {
    let mut child = Command::new(driver)
        .arg(work)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| panic!("spawn {driver} failed: {e}"));
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(spec).unwrap())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn run_review_raw_lines(
    driver: &str,
    work: &Path,
    spec: &Value,
    raw_lines: &[String],
) -> (Vec<Value>, String) {
    let spec_str = serde_json::to_string(spec).unwrap();
    let mut child = Command::new(driver)
        .arg(work)
        .arg("review")
        .arg(&spec_str)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| panic!("spawn review {driver} failed: {e}"));
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);

    let mut ready_line = String::new();
    reader.read_line(&mut ready_line).unwrap();
    let ready: Value = serde_json::from_str(&ready_line)
        .unwrap_or_else(|e| panic!("invalid ready line from {driver}: {e}: {ready_line:?}"));
    assert_eq!(
        ready["ready"],
        json!(true),
        "driver {driver} not ready: {ready}"
    );

    let mut replies = Vec::with_capacity(raw_lines.len());
    for raw in raw_lines {
        writeln!(stdin, "{raw}").unwrap();
        stdin.flush().unwrap();
        let mut line = String::new();
        let n = reader.read_line(&mut line).unwrap();
        assert!(
            n > 0,
            "driver {driver} closed stdout early after line: {raw:?}"
        );
        let reply: Value = serde_json::from_str(&line).unwrap_or_else(|e| {
            panic!("invalid reply JSON from {driver} for {raw:?}: {e}: {line:?}");
        });
        replies.push(reply);
    }
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "review driver {driver} exited {} stderr={}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    (replies, String::from_utf8_lossy(&out.stderr).into_owned())
}

fn run_review_session(driver: &str, work: &Path, spec: &Value, commands: &[Value]) -> Vec<Value> {
    let lines: Vec<String> = commands
        .iter()
        .map(|cmd| serde_json::to_string(cmd).unwrap())
        .collect();
    run_review_raw_lines(driver, work, spec, &lines).0
}

fn assert_batch_expected(
    label: &str,
    driver: &str,
    work: &Path,
    spec: &Value,
    expected: &[(&str, i64)],
) {
    validate_app(spec).unwrap_or_else(|e| panic!("{label}: invalid batch app fixture schema: {e}"));
    let (code, out, err) = run_batch(driver, work, spec);
    assert_eq!(code, 0, "{label}: Rust CDP batch failed: stderr={err}");
    let map: BTreeMap<String, i64> = serde_json::from_str(&out).unwrap();
    assert_eq!(
        map.len(),
        expected.len(),
        "{label}: unexpected criterion count"
    );
    for (name, exp_step) in expected {
        assert_eq!(
            map.get(*name),
            Some(exp_step),
            "{label}: unexpected step for `{name}` (full={map:?})"
        );
    }
}

struct BatchFixture {
    label: &'static str,
    spec: Value,
    expected: Vec<(&'static str, i64)>,
}

struct UnsupportedFixture {
    name: &'static str,
    selector: &'static str,
    sentinel: &'static str,
    spec: Value,
}

struct InvalidReviewFixture {
    name: &'static str,
    raw_line: String,
    sentinel: &'static str,
}

struct RegressionFixtures {
    batch_accname_shadow: BatchFixture,
    batch_scoped_role_states: BatchFixture,
    batch_role_attr_validation: BatchFixture,
    review_commands_v6: Vec<Value>,
    review_commands_v7: Vec<Value>,
    cdp_track_and_ro_spec: Value,
    invalid_review_corpus: Vec<InvalidReviewFixture>,
    unsupported: Vec<UnsupportedFixture>,
}

fn build_regression_fixtures() -> RegressionFixtures {
    let batch_accname_shadow = BatchFixture {
        label: "batch-accname-shadow",
        spec: json!({
            "start": ["python3", "regression_app.py"],
            "ready_url": "http://127.0.0.1:9305/ready",
            "criteria": {
                "labelledby-real": [
                    {"open": "/"},
                    {"click": "role=button[name=\"Real Action\"]"},
                    {"expect_text": "#hit-log", "value": "btn-real"}
                ],
                "labelledby-decoy": [
                    {"open": "/"},
                    {"click": "role=button[name=\"Decoy Text\"]"},
                    {"expect_text": "#hit-log", "value": "btn-decoy"}
                ],
                "hidden-descendants": [
                    {"open": "/"},
                    {"click": "role=button[name=\"Visible\"s]"},
                    {"expect_text": "#hit-log", "value": "btn-hid"}
                ],
                "hidden-labelledby": [
                    {"open": "/"},
                    {"click": "role=button[name=\"PlainHidden\"s]"},
                    {"expect_text": "#hit-log", "value": "btn-hid-lbl"}
                ],
                "label-precedence": [
                    {"open": "/"},
                    {"fill": "role=textbox[name=\"Aria Wins\"]", "value": "A1"},
                    {"expect_text": "#hit-log", "value": "inp-prec:A1"},
                    {"fill": "role=textbox[name=\"Native Only\"s]", "value": "N1"},
                    {"expect_text": "#hit-log", "value": "inp-nat:N1"},
                    {"fill": "role=textbox[name=\"Title3\"]", "value": "T3"},
                    {"expect_text": "#hit-log", "value": "inp-ph-title:T3"},
                    {"fill": "role=textbox[name=\"PlaceOnly\"]", "value": "P4"},
                    {"expect_text": "#hit-log", "value": "inp-ph-only:P4"}
                ],
                "native-and-generated": [
                    {"open": "/"},
                    {"click": "role=group[name=\"Billing Info\"] >> role=button[name=\"Pay\"]"},
                    {"expect_text": "#hit-log", "value": "fs-btn"},
                    {"click": "role=table[name=\"Monthly Totals\"] >> role=button[name=\"Row1\"]"},
                    {"expect_text": "#hit-log", "value": "tbl-btn"},
                    {"click": "role=button[name=\"Pre Mid Post\"s]"},
                    {"expect_text": "#hit-log", "value": "btn-gen"}
                ],
                "chained-filters": [
                    {"open": "/"},
                    {"click": "button:has-text(\"DupAction\"):visible"},
                    {"expect_text": "#hit-log", "value": "btn-visible-dup"},
                    {"click": "div:has-text(\"CardAlpha\") >> button:text-is(\"Go\")"},
                    {"expect_text": "#hit-log", "value": "btn-card-a"}
                ],
                "shadow-selectors": [
                    {"open": "/"},
                    {"click": "#sh-outer :is(button.target, a.target)"},
                    {"expect_text": "#hit-log", "value": "sh-deep-btn"},
                    {"click": "#sh-outer button:not(.skip)"},
                    {"expect_text": "#hit-log", "value": "sh-deep-btn"},
                    {"click": "#sh-outer:has(.marker) >> data-testid=deep-go"},
                    {"expect_text": "#hit-log", "value": "sh-deep-btn"}
                ],
                "neg-overridden-label": [
                    {"open": "/"},
                    {"expect_visible": "role=textbox[name=\"Native Label\"]"}
                ],
                "neg-overridden-placeholder": [
                    {"open": "/"},
                    {"expect_visible": "role=textbox[name=\"Place3\"]"}
                ],
                "neg-strict-ambiguous": [
                    {"open": "/"},
                    {"click": "div:has-text(\"CardAlpha\") button"},
                    {"expect_text": "#hit-log", "value": "btn-card-a"}
                ]
            }
        }),
        expected: vec![
            ("labelledby-real", 0),
            ("labelledby-decoy", 0),
            ("hidden-descendants", 0),
            ("hidden-labelledby", 0),
            ("label-precedence", 0),
            ("native-and-generated", 0),
            ("chained-filters", 0),
            ("shadow-selectors", 0),
            ("neg-overridden-label", 2),
            ("neg-overridden-placeholder", 2),
            ("neg-strict-ambiguous", 2),
        ],
    };

    let batch_scoped_role_states = BatchFixture {
        label: "batch-scoped-role-states",
        spec: json!({
            "start": ["python3", "regression_app.py"],
            "ready_url": "http://127.0.0.1:9305/ready",
            "criteria": {
                "xpath-scoped-inside": [
                    {"open": "/"},
                    {"click": "#scoped-panel >> xpath=//button[@class='xp-shared']"},
                    {"expect_text": "#hit-log", "value": "xp-inside"}
                ],
                "xpath-outside-only": [
                    {"open": "/"},
                    {"click": "#empty-panel >> //button[@class='xp-only']"},
                    {"expect_text": "#hit-log", "value": "xp-outside-only"}
                ],
                "role-prefix-reject": [
                    {"open": "/"},
                    {"click": "role=button[name=\"Save\"i]"},
                    {"expect_text": "#hit-log", "value": "btn-save-draft"}
                ],
                "role-case-reject": [
                    {"open": "/"},
                    {"click": "role=button[name=\"publish\"]"},
                    {"expect_text": "#hit-log", "value": "btn-exact-case"}
                ],
                "role-case-and-contains": [
                    {"open": "/"},
                    {"click": "role=button[name=\"publish\"i]"},
                    {"expect_text": "#hit-log", "value": "btn-exact-case"},
                    {"click": "role=button[name*=\"Save\"]"},
                    {"expect_text": "#hit-log", "value": "btn-save-draft"}
                ],
                "disabled-and-legend-ok": [
                    {"open": "/"},
                    {"expect_visible": "role=button[name=\"Inherited Disabled\"][disabled=true]"},
                    {"expect_visible": "role=button[name=\"Role Disabled\"][disabled=true]"},
                    {"expect_visible": "role=button[name=\"Body Disabled\"][disabled=true]"},
                    {"click": "role=button[name=\"Override Enabled\"][disabled=false]"},
                    {"expect_text": "#hit-log", "value": "btn-aria-dis-override"},
                    {"click": "role=button[name=\"Legend Action\"][disabled=false]"},
                    {"expect_text": "#hit-log", "value": "fs-legend-btn"},
                    {"fill": "#fs-legend-inp", "value": "L1"},
                    {"expect_text": "#hit-log", "value": "fs-legend-inp:L1"}
                ],
                "aria-dis-click-blocked": [
                    {"open": "/"},
                    {"click": "#btn-aria-dis-inh"},
                    {"expect_text": "#hit-log", "value": "btn-aria-dis-inh"}
                ],
                "aria-dis-fill-blocked": [
                    {"open": "/"},
                    {"fill": "#inp-aria-dis-inh", "value": "nope"},
                    {"expect_text": "#hit-log", "value": "inp-aria-dis-inh:nope"}
                ],
                "fs-body-fill-blocked": [
                    {"open": "/"},
                    {"fill": "#fs-body-inp", "value": "nope"},
                    {"expect_text": "#hit-log", "value": "fs-body-inp:nope"}
                ],
                "expanded-and-indet-ok": [
                    {"open": "/"},
                    {"click": "role=button[expanded=false]"},
                    {"expect_text": "#hit-log", "value": "exp-false"},
                    {"click": "role=button[expanded=true]"},
                    {"expect_text": "#hit-log", "value": "exp-true"},
                    {"expect_visible": "role=checkbox[name=\"Tri State\"][checked=mixed]"},
                    {"expect_visible": "role=checkbox[name=\"Plain Unchecked\"][checked=false]"}
                ],
                "indet-not-false": [
                    {"open": "/"},
                    {"expect_visible": "role=checkbox[name=\"Tri State\"][checked=false]"}
                ]
            }
        }),
        expected: vec![
            ("xpath-scoped-inside", 0),
            ("xpath-outside-only", 2),
            ("role-prefix-reject", 2),
            ("role-case-reject", 2),
            ("role-case-and-contains", 0),
            ("disabled-and-legend-ok", 0),
            ("aria-dis-click-blocked", 2),
            ("aria-dis-fill-blocked", 2),
            ("fs-body-fill-blocked", 2),
            ("expanded-and-indet-ok", 0),
            ("indet-not-false", 2),
        ],
    };

    let batch_role_attr_validation = BatchFixture {
        label: "batch-role-attr-validation",
        spec: json!({
            "start": ["python3", "regression_app.py"],
            "ready_url": "http://127.0.0.1:9305/ready",
            "criteria": {
                "role-exact-attr-reject": [
                    {"open": "/"},
                    {"expect_visible": "role=button[name=\"Publish\"][exact=true]"}
                ],
                "role-rowgroup-expanded-reject": [
                    {"open": "/"},
                    {"expect_visible": "role=rowgroup[expanded=true]"}
                ],
                "utf8-accented-vs-mojibake": [
                    {"open": "/"},
                    {"click": "button:has-text(\"Café\")"},
                    {"expect_text": "#hit-log", "value": "btn-cafe"},
                    {"click": "button:has-text(\"CafÃ©\")"},
                    {"expect_text": "#hit-log", "value": "btn-cafe-mojibake"}
                ],
                "utf8-non-latin-identifiers": [
                    {"open": "/"},
                    {"click": ".αβγ-card button.кнопка[data-label=\"Crème\"]:text-is(\"код\")"},
                    {"expect_text": "#hit-log", "value": "btn-nonlatin-real"},
                    {"click": "div:has(button.кнопка:has-text(\"код\")) button"},
                    {"expect_text": "#hit-log", "value": "btn-nonlatin-real"},
                    {"click": ".日本語-card button:text-is(\"送信\")"},
                    {"expect_text": "#hit-log", "value": "btn-jp-real"}
                ],
                "css-escapes-competing-targets": [
                    {"open": "/"},
                    {"click": "#café\\:visible.primary"},
                    {"expect_text": "#hit-log", "value": "esc-colon-real"},
                    {"click": "#café\\3a visible.primary"},
                    {"expect_text": "#hit-log", "value": "esc-colon-real"},
                    {"click": "#café\\:visible:visible"},
                    {"expect_text": "#hit-log", "value": "esc-colon-real"},
                    {"click": "#café\\\\:visible"},
                    {"expect_text": "#hit-log", "value": "esc-backslash-real"}
                ],
                "css-hex-escapes-and-filters": [
                    {"open": "/"},
                    {"click": "#a\\20 b.primary"},
                    {"expect_text": "#hit-log", "value": "esc-hexspace-real"},
                    {"click": "#a\\20  button:has-text(\"Hex Space Child\")"},
                    {"expect_text": "#hit-log", "value": "esc-hexspace-child"},
                    {"click": ":is(#café\\:visible.primary)"},
                    {"expect_text": "#hit-log", "value": "esc-colon-real"},
                    {"click": "#sh-outer button:not(:is(.skip, .disabled))"},
                    {"expect_text": "#hit-log", "value": "sh-deep-btn"},
                    {"click": "#sh-outer button:NOT(:IS(.skip, .disabled))"},
                    {"expect_text": "#hit-log", "value": "sh-deep-btn"},
                    {"click": ":NTH-MATCH(button[id^=\"café\"], 1)"},
                    {"expect_text": "#hit-log", "value": "esc-colon-real"},
                    {"click": "#café\\:visible:HAS-TEXT(\"Escaped Colon Real\"):VISIBLE"},
                    {"expect_text": "#hit-log", "value": "esc-colon-real"}
                ],
                "css-comment-controls": [
                    {"open": "/"},
                    {"click": "button[data-note=\"/*:HAS-TEXT('Decoy')*/\"]:has-text(\"/* literal */\")"},
                    {"expect_text": "#hit-log", "value": "btn-comment-attr"},
                    {"click": "text=\"/* literal */\""},
                    {"expect_text": "#hit-log", "value": "btn-comment-attr"},
                    {"click": "#esc\\/\\*id"},
                    {"expect_text": "#hit-log", "value": "btn-esc-comment-id"},
                    {"click": "xpath=//div[@id='scoped-panel']/*"},
                    {"expect_text": "#hit-log", "value": "xp-inside"}
                ],
                "opacity-zero-visible": [
                    {"open": "/"},
                    {"click": "button.op-btn:visible >> nth=0"},
                    {"expect_text": "#hit-log", "value": "btn-op-zero"}
                ]
            }
        }),
        expected: vec![
            ("role-exact-attr-reject", 2),
            ("role-rowgroup-expanded-reject", 2),
            ("utf8-accented-vs-mojibake", 0),
            ("utf8-non-latin-identifiers", 0),
            ("css-escapes-competing-targets", 0),
            ("css-hex-escapes-and-filters", 0),
            ("css-comment-controls", 0),
            ("opacity-zero-visible", 0),
        ],
    };

    let review_commands_v6 = vec![
        json!({"op": "check", "criterion": "labelledby-real"}),
        json!({"op": "check", "criterion": "shadow-selectors"}),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "role=button[name=\"Real Action\"]"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "role=button[name=\"Pre Mid Post\"s]"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "#sh-outer >> :is(button.target, a.target)"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "div:has(.marker) >> nth=0 >> button:not(.skip)"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "xpath=//button[@id='btn-decoy']"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "div:has-text(\"CardAlpha\") button"}],
            "inspect": "#hit-log"
        }),
    ];

    let review_commands_v7 = vec![
        json!({"op": "check", "criterion": "xpath-scoped-inside"}),
        json!({"op": "check", "criterion": "disabled-and-legend-ok"}),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "#empty-panel >> xpath=//button[@class='xp-only']"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "#scoped-panel >> //button[@class='xp-shared']"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "role=button[name=\"Save\"]"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "role=button[name=\"save draft\"i]"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "#role-btn-dis"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "#fs-legend-btn"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "role=button[expanded=false]"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "role=rowgroup[expanded=true]"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "button:has-text(\"Café\")"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": ".αβγ-card button.кнопка[data-label=\"Crème\"]:text-is(\"код\")"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": ".日本語-card button:text-is(\"送信\")"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "#café\\:visible.primary"}],
            "inspect": "#hit-log"
        }),
        json!({
            "op": "try",
            "steps": [{"open": "/"}, {"click": "#a\\20 b.primary"}],
            "inspect": "#hit-log"
        }),
    ];

    let cdp_track_and_ro_spec = json!({
        "start": ["python3", "regression_app.py"],
        "ready_url": "http://127.0.0.1:9305/ready",
        "criteria": {
            "cdp-track-positive": [
                {"open": "/?track=1"},
                {"click": "button[id^=\"café\"] >> nth=0"},
                {"expect_text": "#hit-log", "value": "esc-colon-real"},
                {"open": "/hits"},
                {"expect_text": "#server-hits", "value": "esc-colon-real"}
            ],
            "sandbox-app-ro": [
                {"open": "/ro-check"},
                {"expect_text": "#ro-status", "value": "RO_OK"}
            ]
        }
    });

    // Invalid interactive review command corpus (with unique sentinels).
    let mut thirteen_steps = vec![json!({"open": "/?track=1"})];
    for _ in 0..12 {
        thirteen_steps.push(json!({"click": "#btn-real"}));
    }
    let over_inspect = format!("SENTINEL_INSPECT_OVER_{}", "a".repeat(300));
    let over_selector = format!("#SENTINEL_STEP_OVER_{}", "b".repeat(500));
    let invalid_review_corpus = vec![
        InvalidReviewFixture {
            name: "blank-empty",
            raw_line: "".to_owned(),
            sentinel: "SENTINEL_NONE_1",
        },
        InvalidReviewFixture {
            name: "blank-spaces",
            raw_line: "   \t  ".to_owned(),
            sentinel: "SENTINEL_NONE_2",
        },
        InvalidReviewFixture {
            name: "malformed-json",
            raw_line: "{not valid SENTINEL_MALFORMED".to_owned(),
            sentinel: "SENTINEL_MALFORMED",
        },
        InvalidReviewFixture {
            name: "non-object-array",
            raw_line: "[\"SENTINEL_ARR\"]".to_owned(),
            sentinel: "SENTINEL_ARR",
        },
        InvalidReviewFixture {
            name: "unknown-op",
            raw_line: r#"{"op":"eval","code":"SENTINEL_EVAL"}"#.to_owned(),
            sentinel: "SENTINEL_EVAL",
        },
        InvalidReviewFixture {
            name: "empty-try",
            raw_line: r#"{"op":"try","steps":[]}"#.to_owned(),
            sentinel: "SENTINEL_NONE_3",
        },
        InvalidReviewFixture {
            name: "missing-initial-open",
            raw_line: r##"{"op":"try","steps":[{"click":"#btn-real"}],"inspect":"#SENTINEL_NO_OPEN"}"##.to_owned(),
            sentinel: "SENTINEL_NO_OPEN",
        },
        InvalidReviewFixture {
            name: "more-than-12-steps",
            raw_line: json!({"op": "try", "steps": thirteen_steps}).to_string(),
            sentinel: "SENTINEL_NONE_4",
        },
        InvalidReviewFixture {
            name: "extra-key-check",
            raw_line: r#"{"op":"check","criterion":"labelledby-real","extra":"SENTINEL_XCHK"}"#.to_owned(),
            sentinel: "SENTINEL_XCHK",
        },
        InvalidReviewFixture {
            name: "extra-key-try",
            raw_line: r##"{"op":"try","steps":[{"open":"/?track=1"},{"click":"#btn-real"}],"extra":"SENTINEL_XTRY"}"##.to_owned(),
            sentinel: "SENTINEL_XTRY",
        },
        InvalidReviewFixture {
            name: "unknown-check-no-steps",
            raw_line: r#"{"op":"check","criterion":"SENTINEL_UNK_CRIT"}"#.to_owned(),
            sentinel: "SENTINEL_UNK_CRIT",
        },
        InvalidReviewFixture {
            name: "unknown-check-with-steps",
            raw_line: r##"{"op":"check","criterion":"SENTINEL_UNK_STEPS","steps":[{"open":"/?track=1"},{"click":"#btn-real"}]}"##.to_owned(),
            sentinel: "SENTINEL_UNK_STEPS",
        },
        InvalidReviewFixture {
            name: "invalid-open-protocol-relative",
            raw_line: r#"{"op":"try","steps":[{"open":"//evil.test/SENTINEL_PROTO"}]}"#.to_owned(),
            sentinel: "SENTINEL_PROTO",
        },
        InvalidReviewFixture {
            name: "invalid-open-hash",
            raw_line: r#"{"op":"try","steps":[{"open":"/?track=1#SENTINEL_FRAG"}]}"#.to_owned(),
            sentinel: "SENTINEL_FRAG",
        },
        InvalidReviewFixture {
            name: "invalid-step-missing-value",
            raw_line: r##"{"op":"try","steps":[{"open":"/?track=1"},{"fill":"#SENTINEL_NOVAL"}]}"##.to_owned(),
            sentinel: "SENTINEL_NOVAL",
        },
        InvalidReviewFixture {
            name: "invalid-step-over-500-chars",
            raw_line: json!({"op": "try", "steps": [{"open": "/?track=1"}, {"click": over_selector}]}).to_string(),
            sentinel: "SENTINEL_STEP_OVER_",
        },
        InvalidReviewFixture {
            name: "invalid-inspect-null",
            raw_line: r##"{"op":"try","steps":[{"open":"/?track=1"},{"click":"#btn-real"}],"inspect":null}"##.to_owned(),
            sentinel: "SENTINEL_NONE_5",
        },
        InvalidReviewFixture {
            name: "invalid-inspect-empty",
            raw_line: r##"{"op":"try","steps":[{"open":"/?track=1"},{"click":"#btn-real"}],"inspect":""}"##.to_owned(),
            sentinel: "SENTINEL_NONE_6",
        },
        InvalidReviewFixture {
            name: "invalid-inspect-blank",
            raw_line: r##"{"op":"try","steps":[{"open":"/?track=1"},{"click":"#btn-real"}],"inspect":"   "}"##.to_owned(),
            sentinel: "SENTINEL_NONE_7",
        },
        InvalidReviewFixture {
            name: "invalid-inspect-wrong-type",
            raw_line: r##"{"op":"try","steps":[{"open":"/?track=1"},{"click":"#btn-real"}],"inspect":42}"##.to_owned(),
            sentinel: "SENTINEL_NONE_8",
        },
        InvalidReviewFixture {
            name: "invalid-inspect-over-300",
            raw_line: json!({"op": "try", "steps": [{"open": "/?track=1"}, {"click": "#btn-real"}], "inspect": over_inspect}).to_string(),
            sentinel: "SENTINEL_INSPECT_OVER_",
        },
    ];

    let unsupported = [
        (
            "layout-pseudo",
            "button:right-of(#SENTINEL_LAYOUT_1)",
            "SENTINEL_LAYOUT_1",
        ),
        (
            "framework-engine",
            "react=SENTINEL_REACT_2",
            "SENTINEL_REACT_2",
        ),
        (
            "cross-shadow-is-combinator",
            ":is(#SENTINEL_IS_3 button.target)",
            "SENTINEL_IS_3",
        ),
        (
            "filter-before-child-comb",
            "div:has-text(\"SENTINEL_COMB_4\") > button",
            "SENTINEL_COMB_4",
        ),
        (
            "escaped-id-with-layout-pseudo",
            "#café\\:visible:left-of(#SENTINEL_ESC_5)",
            "SENTINEL_ESC_5",
        ),
        (
            "not-indexed-nth-match-exact",
            "button[id^=\"café\"]:not(:nth-match(#café\\:visible, 2)) >> nth=0",
            "café",
        ),
        (
            "not-indexed-nth-match-sentinel",
            "button[id^=\"café\"]:not(:nth-match(#SENTINEL_NTH_6\\:visible, 2)) >> nth=0",
            "SENTINEL_NTH_6",
        ),
        (
            "nested-shadow-not-is-combinator-exact",
            "button.target:not(:is(#sh-outer .target))",
            "sh-outer",
        ),
        (
            "nested-shadow-not-is-combinator-sentinel",
            "button.target:not(:is(#SENTINEL_NEST_7 .target))",
            "SENTINEL_NEST_7",
        ),
        (
            "nested-shadow-not-uppercase-is-combinator",
            "button.target:not(:IS(#SENTINEL_UPPER_8 .target))",
            "SENTINEL_UPPER_8",
        ),
        (
            "escaped-pseudo-name-hex-is",
            "button.target:not(:\\69 s(#SENTINEL_ESCPSEUDO_9 .target))",
            "SENTINEL_ESCPSEUDO_9",
        ),
        (
            "mixed-extracted-native-depth-nine",
            "div:has(div:has(button:not(:has(button:not(:IS(:where(:not(:is(#SENTINEL_DEPTH_10)))))))))",
            "SENTINEL_DEPTH_10",
        ),
        (
            "css-comment-filter-exact",
            "button[id^=\"café\"]/*:HAS-TEXT(\"Decoy\")*/ >> nth=0",
            "Decoy",
        ),
        (
            "css-comment-chain-delimiter-sentinel",
            "button[id^=\"café\"]/* >> #SENTINEL_COMMENT_11 */ >> nth=0",
            "SENTINEL_COMMENT_11",
        ),
        (
            "css-comment-unterminated-sentinel",
            "button[id^=\"café\"]/* #SENTINEL_UNTERM_12 >> nth=0",
            "SENTINEL_UNTERM_12",
        ),
        (
            "css-comment-nested-sentinel",
            "button[id^=\"café\"]:not(/* outer /* #SENTINEL_NESTC_13 */ */)",
            "SENTINEL_NESTC_13",
        ),
    ]
    .into_iter()
    .map(|(name, selector, sentinel)| UnsupportedFixture {
        name,
        selector,
        sentinel,
        spec: json!({
            "start": ["python3", "regression_app.py"],
            "ready_url": "http://127.0.0.1:9305/ready",
            "criteria": {
                "unsup": [
                    {"open": "/?track=1"},
                    {"click": selector},
                    {"expect_text": "#hit-log", "value": "NONE"}
                ]
            }
        }),
    })
    .collect();

    RegressionFixtures {
        batch_accname_shadow,
        batch_scoped_role_states,
        batch_role_attr_validation,
        review_commands_v6,
        review_commands_v7,
        cdp_track_and_ro_spec,
        invalid_review_corpus,
        unsupported,
    }
}

fn validate_batch_fixture(batch: &BatchFixture) {
    validate_app(&batch.spec)
        .unwrap_or_else(|e| panic!("{}: invalid batch app fixture schema: {e}", batch.label));
    let actual_keys: BTreeSet<&str> = batch.spec["criteria"]
        .as_object()
        .expect("validated criteria object")
        .keys()
        .map(String::as_str)
        .collect();
    let expected_keys: BTreeSet<&str> = batch.expected.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        expected_keys.len(),
        batch.expected.len(),
        "{}: duplicate expected criterion keys",
        batch.label
    );
    assert_eq!(
        actual_keys, expected_keys,
        "{}: expected criterion keys do not match fixture criteria",
        batch.label
    );
}

fn validate_regression_fixtures(fixtures: &RegressionFixtures) {
    validate_batch_fixture(&fixtures.batch_accname_shadow);
    validate_batch_fixture(&fixtures.batch_scoped_role_states);
    validate_batch_fixture(&fixtures.batch_role_attr_validation);

    let v6_keys: BTreeSet<String> = fixtures.batch_accname_shadow.spec["criteria"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    for (idx, cmd) in fixtures.review_commands_v6.iter().enumerate() {
        validate_review_command(cmd, &v6_keys)
            .unwrap_or_else(|e| panic!("review_commands_v6[{idx}] invalid: {e}"));
    }

    let v7_keys: BTreeSet<String> = fixtures.batch_scoped_role_states.spec["criteria"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    for (idx, cmd) in fixtures.review_commands_v7.iter().enumerate() {
        validate_review_command(cmd, &v7_keys)
            .unwrap_or_else(|e| panic!("review_commands_v7[{idx}] invalid: {e}"));
    }

    validate_app(&fixtures.cdp_track_and_ro_spec)
        .expect("cdp_track_and_ro_spec must satisfy validate_app");

    for inv in &fixtures.invalid_review_corpus {
        let err = parse_and_validate_review_line(&inv.raw_line, &v6_keys)
            .expect_err(&format!("{}: expected InvalidInput", inv.name));
        assert_eq!(
            err.category,
            DriverErrorCategory::InvalidInput,
            "{}: expected InvalidInput category",
            inv.name
        );
    }

    for u in &fixtures.unsupported {
        validate_app(&u.spec)
            .unwrap_or_else(|e| panic!("{}: unsup_spec must satisfy validate_app: {e}", u.name));
        assert!(
            matches!(
                ParsedLocator::parse(u.selector),
                Err(LocatorError::Unsupported(_))
            ),
            "{}: parser must reject unsupported locator before dispatch, got {:?}",
            u.name,
            ParsedLocator::parse(u.selector)
        );
    }
}

#[test]
fn regression_fixture_schemas_pass_validate_app() {
    let fixtures = build_regression_fixtures();
    validate_regression_fixtures(&fixtures);
}

#[test]
#[ignore = "requires ORDER_UP_BROWSER_DRIVER (run with -- --ignored)"]
fn sandboxed_rust_cdp_driver_batch_review_validation_and_rejections() {
    let fixtures = build_regression_fixtures();
    validate_regression_fixtures(&fixtures);

    let driver = require_driver_env("ORDER_UP_BROWSER_DRIVER");

    let work = tempfile::tempdir().unwrap();
    std::fs::write(work.path().join("regression_app.py"), REGRESSION_APP_PY).unwrap();

    // 1. All 29 batch criteria across 3 schema-valid batches.
    for batch in [
        &fixtures.batch_accname_shadow,
        &fixtures.batch_scoped_role_states,
        &fixtures.batch_role_attr_validation,
    ] {
        assert_batch_expected(
            batch.label,
            &driver,
            work.path(),
            &batch.spec,
            &batch.expected,
        );
    }

    // 2. Interactive review session 1 (8 commands: W3C AccName, shadow DOM, document-root XPath, ambiguity).
    let replies_v6 = run_review_session(
        &driver,
        work.path(),
        &fixtures.batch_accname_shadow.spec,
        &fixtures.review_commands_v6,
    );
    assert_eq!(
        replies_v6,
        vec![
            json!({"step": 0}),
            json!({"step": 0}),
            json!({"step": 0, "text": "btn-real"}),
            json!({"step": 0, "text": "btn-gen"}),
            json!({"step": 0, "text": "sh-deep-btn"}),
            json!({"step": 0, "text": "sh-deep-btn"}),
            json!({"step": 0, "text": "btn-decoy"}),
            json!({"step": 2}),
        ]
    );

    // 3. Interactive review session 2 (15 commands: scoped XPath, role states, UTF-8, CSS escapes).
    let replies_v7 = run_review_session(
        &driver,
        work.path(),
        &fixtures.batch_scoped_role_states.spec,
        &fixtures.review_commands_v7,
    );
    assert_eq!(
        replies_v7,
        vec![
            json!({"step": 0}),
            json!({"step": 0}),
            json!({"step": 2}),
            json!({"step": 0, "text": "xp-inside"}),
            json!({"step": 2}),
            json!({"step": 0, "text": "btn-save-draft"}),
            json!({"step": 2}),
            json!({"step": 0, "text": "fs-legend-btn"}),
            json!({"step": 0, "text": "exp-false"}),
            json!({"step": 2}),
            json!({"step": 0, "text": "btn-cafe"}),
            json!({"step": 0, "text": "btn-nonlatin-real"}),
            json!({"step": 0, "text": "btn-jp-real"}),
            json!({"step": 0, "text": "esc-colon-real"}),
            json!({"step": 0, "text": "esc-hexspace-real"}),
        ]
    );

    // 4. Synchronous in-memory /hits tracking positive calibration & read-only /app sandbox check.
    assert_batch_expected(
        "cdp-track-and-ro",
        &driver,
        work.path(),
        &fixtures.cdp_track_and_ro_spec,
        &[("cdp-track-positive", 0), ("sandbox-app-ro", 0)],
    );

    // 5. Interactive review invalid-input validation BEFORE effects:
    // Send every invalid command line in one live sandboxed review session, then inspect `/hits`
    // to prove ZERO invalid commands executed any click/action, followed by valid 1-step try
    // (no inspect), valid 12-step try (with inspect), and valid declared check.
    let mut mixed_lines: Vec<String> = fixtures
        .invalid_review_corpus
        .iter()
        .map(|f| f.raw_line.clone())
        .collect();
    let invalid_count = mixed_lines.len();
    // Preflight selector checks BEFORE effects: trailing unsupported/syntax actions and
    // unsupported/syntax `inspect` after valid open+click MUST record ZERO hits!
    let preflight_cases: Vec<(&str, String, Value, &str)> = vec![
        (
            "preflight-trailing-unsupported-action",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"},
                    {"click": "react=SENTINEL_TRAIL_UNSUP"}
                ]
            })
            .to_string(),
            json!({"error": "unsupported_locator"}),
            "SENTINEL_TRAIL_UNSUP",
        ),
        (
            "preflight-unsupported-inspect",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"}
                ],
                "inspect": "react=Widget"
            })
            .to_string(),
            json!({"error": "unsupported_locator"}),
            "react=Widget",
        ),
        (
            "preflight-trailing-syntax-action",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"},
                    {"click": "button:has-text(\"SENTINEL_TRAIL_SYN"}
                ]
            })
            .to_string(),
            json!({"step": 3}),
            "SENTINEL_TRAIL_SYN",
        ),
        (
            "preflight-syntax-inspect",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"}
                ],
                "inspect": "button:has-text(\"SENTINEL_INSP_SYN"
            })
            .to_string(),
            json!({"step": 3, "error": "The requested element could not be inspected"}),
            "SENTINEL_INSP_SYN",
        ),
        (
            "preflight-native-css-action",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"},
                    {"click": "button..SENTINEL_NATIVE_CSS"}
                ]
            })
            .to_string(),
            json!({"step": 3}),
            "SENTINEL_NATIVE_CSS",
        ),
        (
            "preflight-native-css-inspect",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"}
                ],
                "inspect": "button..bad"
            })
            .to_string(),
            json!({"step": 3, "error": "The requested element could not be inspected"}),
            "button..bad",
        ),
        (
            "preflight-native-xpath-action",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"},
                    {"click": "xpath=//button[@id=SENTINEL_NATIVE_XP"}
                ]
            })
            .to_string(),
            json!({"step": 3}),
            "SENTINEL_NATIVE_XP",
        ),
        (
            "preflight-native-xpath-inspect",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"}
                ],
                "inspect": "xpath=//button[@id="
            })
            .to_string(),
            json!({"step": 3, "error": "The requested element could not be inspected"}),
            "xpath=//button[@id=",
        ),
        (
            "preflight-native-regex-action",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"},
                    {"click": "text=/a/ii"}
                ]
            })
            .to_string(),
            json!({"step": 3}),
            "text=/a/ii",
        ),
        (
            "preflight-native-regex-inspect",
            json!({
                "op": "try",
                "steps": [
                    {"open": "/?track=1"},
                    {"click": "#btn-real"}
                ],
                "inspect": "text=/a/ii"
            })
            .to_string(),
            json!({"step": 3, "error": "The requested element could not be inspected"}),
            "text=/a/ii",
        ),
    ];
    for (_, raw, _, _) in &preflight_cases {
        mixed_lines.push(raw.clone());
    }
    let preflight_end = invalid_count + preflight_cases.len();
    // Verify ZERO clicks were recorded by any of the invalid or preflight-rejected commands above!
    mixed_lines.push(
        json!({"op": "try", "steps": [{"open": "/hits"}], "inspect": "#server-hits"}).to_string(),
    );
    // Valid 1-step try without inspect
    mixed_lines.push(json!({"op": "try", "steps": [{"open": "/"}]}).to_string());
    // Valid 12-step try with inspect
    let mut twelve_steps = vec![json!({"open": "/?track=1"})];
    for _ in 0..10 {
        twelve_steps.push(json!({"expect_visible": "#btn-real"}));
    }
    twelve_steps.push(json!({"click": "#btn-real"}));
    mixed_lines
        .push(json!({"op": "try", "steps": twelve_steps, "inspect": "#hit-log"}).to_string());
    // Verify the single valid click above WAS recorded synchronously on /hits!
    mixed_lines.push(
        json!({"op": "try", "steps": [{"open": "/hits"}], "inspect": "#server-hits"}).to_string(),
    );
    // Valid declared check
    mixed_lines.push(json!({"op": "check", "criterion": "labelledby-real"}).to_string());

    let (mixed_replies, mixed_stderr) = run_review_raw_lines(
        &driver,
        work.path(),
        &fixtures.batch_accname_shadow.spec,
        &mixed_lines,
    );
    for (idx, inv) in fixtures.invalid_review_corpus.iter().enumerate() {
        assert_eq!(
            mixed_replies[idx],
            json!({"error": "invalid_input"}),
            "{}: expected deterministic invalid_input JSON reply, got {:?}",
            inv.name,
            mixed_replies[idx]
        );
        assert!(
            !mixed_stderr.contains(inv.sentinel),
            "{}: sentinel leaked to review stderr: {mixed_stderr}",
            inv.name
        );
    }
    for (offset, (label, _, expected_reply, sentinel)) in preflight_cases.iter().enumerate() {
        assert_eq!(
            mixed_replies[invalid_count + offset],
            *expected_reply,
            "{label}: unexpected preflight review reply: {:?}",
            mixed_replies[invalid_count + offset]
        );
        assert!(
            !mixed_stderr.contains(sentinel),
            "{label}: sentinel leaked to review stderr: {mixed_stderr}"
        );
    }
    assert_eq!(
        mixed_replies[preflight_end],
        json!({"step": 0, "text": "NONE"}),
        "invalid and preflight-rejected review commands must never execute actions!"
    );
    assert_eq!(mixed_replies[preflight_end + 1], json!({"step": 0}));
    assert_eq!(
        mixed_replies[preflight_end + 2],
        json!({"step": 0, "text": "btn-real"})
    );
    assert_eq!(
        mixed_replies[preflight_end + 3],
        json!({"step": 0, "text": "btn-real"})
    );
    assert_eq!(mixed_replies[preflight_end + 4], json!({"step": 0}));

    // Batch preflight with malformed native CSS & XPath criteria followed by `/hits` check and
    // calibrated click inside the unmodified read-only `/app` sandbox: proves malformed selectors
    // record ZERO hits while an identical valid click records `btn-real`.
    let batch_malformed_preflight_spec = json!({
        "start": ["python3", "regression_app.py"],
        "ready_url": "http://127.0.0.1:9305/ready",
        "criteria": {
            "a-bad-css": [
                {"open": "/?track=1"},
                {"click": "#btn-real"},
                {"click": "button..bad"},
                {"expect_text": "#hit-log", "value": "btn-real"}
            ],
            "b-bad-xpath": [
                {"open": "/?track=1"},
                {"click": "#btn-real"},
                {"click": "xpath=//button[@id="},
                {"expect_text": "#hit-log", "value": "btn-real"}
            ],
            "b2-bad-regex": [
                {"open": "/?track=1"},
                {"click": "#btn-real"},
                {"click": "text=/a/ii"},
                {"expect_text": "#hit-log", "value": "btn-real"}
            ],
            "c-verify-zero-hits": [
                {"open": "/hits"},
                {"expect_text": "#server-hits", "value": "NONE"}
            ],
            "d-calibrate-click": [
                {"open": "/?track=1"},
                {"click": "#btn-real"},
                {"expect_text": "#hit-log", "value": "btn-real"}
            ],
            "e-verify-one-hit": [
                {"open": "/hits"},
                {"expect_text": "#server-hits", "value": "btn-real"}
            ]
        }
    });
    assert_batch_expected(
        "batch-malformed-preflight",
        &driver,
        work.path(),
        &batch_malformed_preflight_spec,
        &[
            ("a-bad-css", 3),
            ("b-bad-xpath", 3),
            ("b2-bad-regex", 3),
            ("c-verify-zero-hits", 0),
            ("d-calibrate-click", 0),
            ("e-verify-one-hit", 0),
        ],
    );

    // Batch preflight with a valid first criterion + trailing unsupported second criterion:
    // fails closed before any criterion runs.
    let batch_preflight_spec = json!({
        "start": ["python3", "regression_app.py"],
        "ready_url": "http://127.0.0.1:9305/ready",
        "criteria": {
            "aaa-valid-first": [
                {"open": "/?track=1"},
                {"click": "#btn-real"},
                {"expect_text": "#hit-log", "value": "btn-real"}
            ],
            "zzz-trailing-unsup": [
                {"open": "/?track=1"},
                {"click": "#btn-real"},
                {"click": "react=SENTINEL_BATCH_TRAIL"},
                {"expect_text": "#hit-log", "value": "btn-real"}
            ]
        }
    });
    let (bp_code, bp_out, bp_err) = run_batch(&driver, work.path(), &batch_preflight_spec);
    assert_eq!(bp_code, 1, "batch preflight must exit 1, stderr={bp_err}");
    assert!(bp_out.trim().is_empty(), "batch preflight stdout={bp_out}");
    assert!(bp_err.contains("Browser evaluation failed: unsupported_locator"));
    assert!(!bp_err.contains("SENTINEL_BATCH_TRAIL"));

    // 6. All 16 fail-closed unsupported_locator negatives: parser rejection verified in
    // validate_regression_fixtures before browser launch, plus live sandboxed exit 1, empty
    // stdout, fixed category `unsupported_locator`, and zero sentinel leakage.
    for u in &fixtures.unsupported {
        let (code, out, err) = run_batch(&driver, work.path(), &u.spec);
        assert_eq!(
            code, 1,
            "{}: unsupported locator must exit 1 (UnavailableKind::Driver), stderr={err}",
            u.name
        );
        assert!(
            out.trim().is_empty(),
            "{}: rejected unsupported locator must emit no criterion result JSON, got stdout={out}",
            u.name
        );
        assert!(
            err.contains("Browser evaluation failed: unsupported_locator"),
            "{}: missing fixed category in stderr: {err}",
            u.name
        );
        assert!(
            !err.contains(u.sentinel),
            "{}: raw selector sentinel leaked to stderr: {err}",
            u.name
        );
    }
}
