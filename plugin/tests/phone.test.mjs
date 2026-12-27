import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import { createRequire } from "node:module";
import test from "node:test";

const require = createRequire(import.meta.url);
const phone = require("./phone.cjs");

test("phone.cjs delegates to Rust phone-driver with aligned default grace and zero Playwright/JS browser", () => {
  const src = fs.readFileSync(new URL("./phone.cjs", import.meta.url), "utf8");
  assert.doesNotMatch(src, /require\([^)]*playwright/i);
  assert.doesNotMatch(src, /ORDER_UP_PLAYWRIGHT/);
  assert.doesNotMatch(src, /--remote-debugging-pipe/);
  assert.doesNotMatch(src, /--headless/);
  assert.match(src, /phone-driver/);
  assert.equal(typeof phone.check, "function");
  assert.equal(typeof phone.RustPhoneClient, "function");
  assert.equal(typeof phone.resolveVerifierBin, "function");
  // Default grace must cover Rust 10s dispose + 2s Browser.close + 2s reap + margin.
  assert.ok(
    phone.DEFAULT_CLOSE_GRACE_MS >= 16000,
    `expected DEFAULT_CLOSE_GRACE_MS >= 16000, got ${phone.DEFAULT_CLOSE_GRACE_MS}`,
  );
  assert.deepEqual(phone.PHONE, { width: 390, height: 844 });
  assert.deepEqual(phone.DESKTOP, { width: 1280, height: 860 });
  assert.deepEqual(phone.serializeMatcher("Order Up", true), {
    kind: "string",
    value: "Order Up",
    exact: true,
  });
  assert.deepEqual(phone.serializeMatcher(/Needs you/i, false), {
    kind: "regex",
    source: "Needs you",
    flags: "i",
  });
});

test("phone.check settles immediately and preserves ENOENT when ORDER_UP_VERIFIER_BIN does not exist", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "phone-enoent-test-"));
  const home = path.join(tmp, "home");
  fs.mkdirSync(home);
  fs.writeFileSync(path.join(home, "local-credential"), "tok-enoent\n");

  const origArgv = process.argv;
  const origBin = process.env.ORDER_UP_VERIFIER_BIN;
  process.argv = [origArgv[0], origArgv[1], "http://127.0.0.1:9999/", home];
  process.env.ORDER_UP_VERIFIER_BIN = path.join(tmp, "nonexistent-order-up-verifier");
  const started = Date.now();
  try {
    await assert.rejects(
      () => phone.check({ screen: /Order Up/ }, async () => {}),
      err => {
        assert.equal(err.code, "ENOENT", `expected ENOENT, got ${err.code}: ${err.message}`);
        return true;
      },
    );
    const elapsed = Date.now() - started;
    assert.ok(elapsed < 2500, `failed spawn must settle immediately without hanging, took ${elapsed}ms`);
  } finally {
    process.argv = origArgv;
    if (origBin === undefined) delete process.env.ORDER_UP_VERIFIER_BIN;
    else process.env.ORDER_UP_VERIFIER_BIN = origBin;
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("RustPhoneClient ignores unrelated error on spawned child and bounds post-kill no-exit stall", async () => {
  const fakeProc = new EventEmitter();
  fakeProc.pid = 999999;
  fakeProc.stdin = new PassThrough();
  fakeProc.stdout = new PassThrough();
  fakeProc.stderr = new PassThrough();
  let killSignals = [];
  fakeProc.kill = sig => {
    killSignals.push(sig);
    // Intentionally never emit `exit` to verify post-kill wait is strictly bounded.
    return true;
  };

  const client = new phone.RustPhoneClient(fakeProc, []);
  fakeProc.emit("spawn");
  fakeProc.stdout.write(JSON.stringify({ ready: true }) + "\n");
  await client.waitReady();

  // Unrelated error on a spawned child must NOT mark the child as exited.
  fakeProc.emit("error", new Error("unrelated child stream error"));
  assert.equal(client.exitInfo, null, "unrelated error on spawned child must not mark child as exited");

  const started = Date.now();
  const closeInfo = await client.close({ graceMs: 120, postKillMs: 120 });
  const elapsed = Date.now() - started;
  assert.deepEqual(killSignals, ["SIGKILL"]);
  assert.equal(closeInfo.killed, true);
  assert.equal(closeInfo.timedOutAfterKill, true);
  assert.equal(closeInfo.code, null);
  assert.equal(closeInfo.signal, null);
  assert.ok(elapsed >= 200 && elapsed < 2000, `expected bounded grace + post-kill wait, got ${elapsed}ms`);
  // Short per-call override must never shorten default grace.
  assert.ok(phone.DEFAULT_CLOSE_GRACE_MS >= 16000);
});

test("RustPhoneClient.close kills stalled driver only after bounded grace timeout", async () => {
  const proc = spawn(
    process.execPath,
    ["-e", 'process.stdout.write(JSON.stringify({ready:true}) + "\\n"); setInterval(() => {}, 60000);'],
    { stdio: ["pipe", "pipe", "pipe"] },
  );
  const client = new phone.RustPhoneClient(proc, []);
  await client.waitReady();
  const started = Date.now();
  const closeInfo = await client.close({ graceMs: 250 });
  const elapsed = Date.now() - started;
  assert.equal(closeInfo.killed, true);
  assert.equal(closeInfo.timedOutAfterKill, false);
  assert.equal(closeInfo.signal, "SIGKILL");
  assert.ok(elapsed >= 200 && elapsed < 2500, `expected bounded stalled close timeout, got ${elapsed}ms`);
  assert.ok(phone.DEFAULT_CLOSE_GRACE_MS >= 16000);
});

const hasLiveRuntime = Boolean(
  process.env.ORDER_UP_VERIFIER_BIN &&
    (process.env.ORDER_UP_CHROMIUM_BIN || process.env.ORDER_UP_CHROMIUM),
);

test(
  "phone.cjs enforces two-origin popup/WS isolation, guarded fill, and clean graceful shutdown via Rust CDP driver",
  { skip: !hasLiveRuntime },
  async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "phone-rust-cdp-test-"));
    const home = path.join(tmp, "home");
    const fixtureDir = path.join(tmp, "fixture");
    const shotsDir = path.join(tmp, "shots");
    const driverTmp = path.join(tmp, "driver-tmp");
    fs.mkdirSync(home);
    fs.mkdirSync(fixtureDir);
    fs.mkdirSync(shotsDir);
    fs.mkdirSync(driverTmp);
    fs.writeFileSync(path.join(home, "local-credential"), "tok-local-123\n");
    fs.writeFileSync(path.join(fixtureDir, "case.json"), JSON.stringify({ title: "Demo" }));

    // Second loopback origin: must receive ZERO HTTP requests, ZERO WebSocket upgrades,
    // and ZERO raw TCP connections throughout the entire test.
    const originBHits = [];
    const originBUpgrades = [];
    let originBConnections = 0;
    const serverB = http.createServer((req, res) => {
      originBHits.push(`${req.method} ${req.url}`);
      res.writeHead(200, { "content-type": "text/plain" });
      res.end("LEAKED_ORIGIN_B");
    });
    serverB.on("connection", () => {
      originBConnections += 1;
    });
    serverB.on("upgrade", (req, socket) => {
      originBUpgrades.push(req.url || "");
      socket.destroy();
    });
    await new Promise(resolve => serverB.listen(0, "127.0.0.1", resolve));
    const portB = serverB.address().port;
    const popupExternalUrl = `http://127.0.0.1:${portB}/popup-destination`;
    const samePageExternalUrl = `http://127.0.0.1:${portB}/same-page-fetch`;
    const originBWsUrl = `ws://127.0.0.1:${portB}/ws-leak`;

    // Primary loopback origin hosting the connect flow, same-page controls, cross-origin
    // popup click, same-origin popup attempting cross-origin WS, and guarded fill targets.
    const popupWsReports = [];
    const serverA = http.createServer((req, res) => {
      const reqUrl = new URL(req.url, "http://127.0.0.1");
      if (reqUrl.pathname === "/popup-ws") {
        res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
        res.end(`<!doctype html><html><body><p id="popup-status">running</p><script>
          let outcome = "unexpected-open";
          try {
            new WebSocket(${JSON.stringify(originBWsUrl)});
          } catch (e) {
            outcome = String(e.message).includes("External socket disabled") ? "blocked" : ("err:" + e.message);
          }
          fetch("/popup-ws-report?status=" + encodeURIComponent(outcome))
            .then(() => {
              if (window.opener) {
                window.opener.postMessage({ type: "popup-ws-done", outcome }, location.origin);
              }
              document.getElementById("popup-status").textContent = outcome;
            });
        </script></body></html>`);
        return;
      }
      if (reqUrl.pathname === "/popup-ws-report") {
        popupWsReports.push(reqUrl.searchParams.get("status") || "");
        res.writeHead(200, { "content-type": "text/plain" });
        res.end("ok");
        return;
      }
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
      res.end(`<!doctype html><html><head><meta charset="utf-8"><style>
        body { margin: 0; font-family: sans-serif; }
        button, a { min-width: 48px; min-height: 48px; display: inline-block; }
      </style></head><body>
        <div id="stage-direct">
          <button id="open-direct" onclick="showForm()">Direct connection</button>
          <div id="form" style="display:none">
            <input data-testid="direct-host-input" />
            <input data-testid="direct-port-input" />
            <button data-testid="direct-ssl-toggle" aria-checked="true" onclick="this.setAttribute('aria-checked','false')">SSL</button>
            <button data-testid="direct-host-submit" onclick="showSkip()">Connect</button>
          </div>
        </div>
        <div id="stage-skip" style="display:none">
          <button onclick="showAllow()">Skip setup</button>
        </div>
        <div id="stage-allow" style="display:none">
          <button onclick="showMain()">Allow</button>
        </div>
        <div id="stage-main" style="display:none">
          <button id="nav-btn" onclick="openScreen()">Order Up (2)</button>
          <div id="screen" style="display:none">
            <h1>Needs you</h1>
            <button id="ext-fetch">Open External</button>
            <p id="ext-out">idle</p>
            <button id="popup-ext">Open External Popup</button>
            <p id="popup-ext-clicked">idle</p>
            <button id="popup-same">Open Same-Origin Popup</button>
            <p id="popup-ws-out">waiting</p>
            <button id="same-ws">Test Same-Page WS</button>
            <p id="same-ws-out">idle</p>

            <!-- Guarded PhoneCommand::Fill regression fixtures -->
            <input id="phone-redir-focus" value="orig-focus" onfocus="document.getElementById('phone-decoy-focus').focus()">
            <input id="phone-decoy-focus" value="keep-focus">
            <input id="phone-redir-key" value="orig-key" onkeydown="document.getElementById('phone-decoy-key').focus()">
            <input id="phone-decoy-key" value="keep-key">
            <div id="phone-swap-pre-wrap">
              <input id="phone-swap-pre-orig" class="phone-swap-pre" value="orig-pre" onkeydown="phoneSwapPre()">
            </div>
            <div id="phone-swap-post-wrap">
              <input id="phone-swap-post-orig" class="phone-swap-post" value="orig-post" oninput="phoneSwapPost()">
            </div>
            <input id="phone-normal-fill" value="initial" oninput="logPhoneInput(this.value)">
            <p id="phone-input-log"></p>

            <!-- Nested independent input inside contenteditable focused & selected on Ctrl+A keyup -->
            <div id="phone-ce-redir" contenteditable="true" style="display:flex;align-items:center;width:300px;height:40px" onkeyup="if ((event.key || '').toLowerCase() === 'a') { const n = document.getElementById('phone-nested-decoy'); n.focus(); n.select(); }"><span style="flex:1">Host Text</span><input id="phone-nested-decoy" style="width:40px" value="keep-nested"></div>
            <div id="phone-ce-ok" contenteditable="true">hello-ce</div>

            <!-- Strict unique resolution + post-mouseMoved revalidation regression fixtures -->
            <div style="max-width:100%;box-sizing:border-box">
              <button class="dup-btn" id="dup-btn-1">Dup Action</button>
              <button class="dup-btn" id="dup-btn-2">Dup Action</button>
              <p id="dup-btn-hits">NONE</p>

              <input class="dup-inp" id="dup-inp-1" value="keep-1" style="width:140px">
              <input class="dup-inp" id="dup-inp-2" value="keep-2" style="width:140px">

              <div style="position:relative;width:160px;height:48px">
                <button id="hover-click-btn" style="width:160px;height:48px">Hover Click</button>
                <button id="hover-click-overlay" style="display:none;position:absolute;inset:0;z-index:10;width:160px;height:48px">Overlay Click</button>
              </div>
              <p id="hover-click-hits">NONE</p>

              <div style="position:relative;width:160px;height:48px">
                <input id="hover-fill-inp" value="keep-target" style="width:160px;height:48px;box-sizing:border-box">
                <input id="hover-fill-overlay" value="keep-overlay" style="display:none;position:absolute;inset:0;z-index:10;width:160px;height:48px;box-sizing:border-box">
              </div>
              <p id="hover-fill-hits">NONE</p>

              <div id="move-ambig-wrap">
                <button class="move-ambig-btn" id="move-ambig-1">Move Ambig</button>
              </div>
              <p id="move-ambig-hits">NONE</p>
            </div>
          </div>
        </div>
        <script>
          const SAME_PAGE_EXT_URL = ${JSON.stringify(samePageExternalUrl)};
          const POPUP_EXT_URL = ${JSON.stringify(popupExternalUrl)};
          const ORIGIN_B_WS_URL = ${JSON.stringify(originBWsUrl)};
          const phoneInputEvents = [];
          function logPhoneInput(v) {
            phoneInputEvents.push(v === "" ? "<EMPTY>" : v);
            document.getElementById("phone-input-log").textContent = phoneInputEvents.join("|");
          }
          function appendHit(elId, entry) {
            const node = document.getElementById(elId);
            node.textContent = node.textContent === "NONE" ? entry : (node.textContent + "|" + entry);
          }
          for (const id of ["dup-btn-1", "dup-btn-2"]) {
            const btn = document.getElementById(id);
            btn.addEventListener("mousedown", () => appendHit("dup-btn-hits", "down:" + id));
            btn.addEventListener("click", () => appendHit("dup-btn-hits", "click:" + id));
          }
          document.getElementById("hover-click-btn").addEventListener("mouseenter", () => {
            document.getElementById("hover-click-overlay").style.display = "block";
          });
          for (const [id, tag] of [["hover-click-btn", "btn"], ["hover-click-overlay", "overlay"]]) {
            const el = document.getElementById(id);
            el.addEventListener("mousedown", () => appendHit("hover-click-hits", "down:" + tag));
            el.addEventListener("click", () => appendHit("hover-click-hits", "click:" + tag));
          }
          document.getElementById("hover-fill-inp").addEventListener("mouseenter", () => {
            document.getElementById("hover-fill-overlay").style.display = "block";
          });
          for (const [id, tag] of [["hover-fill-inp", "target"], ["hover-fill-overlay", "overlay"]]) {
            const el = document.getElementById(id);
            el.addEventListener("mousedown", () => appendHit("hover-fill-hits", "down:" + tag));
            el.addEventListener("focus", () => appendHit("hover-fill-hits", "focus:" + tag));
            el.addEventListener("input", () => appendHit("hover-fill-hits", "input:" + tag + ":" + el.value));
          }
          function wireMoveAmbig(btn) {
            btn.addEventListener("mousedown", () => appendHit("move-ambig-hits", "down:" + btn.id));
            btn.addEventListener("click", () => appendHit("move-ambig-hits", "click:" + btn.id));
          }
          const moveAmbig1 = document.getElementById("move-ambig-1");
          wireMoveAmbig(moveAmbig1);
          moveAmbig1.addEventListener("mouseenter", () => {
            if (!document.getElementById("move-ambig-2")) {
              const b2 = document.createElement("button");
              b2.className = "move-ambig-btn";
              b2.id = "move-ambig-2";
              b2.textContent = "Move Ambig";
              wireMoveAmbig(b2);
              document.getElementById("move-ambig-wrap").appendChild(b2);
            }
          });
          function phoneSwapPre() {
            const wrap = document.getElementById("phone-swap-pre-wrap");
            if (document.getElementById("phone-swap-pre-orig")) {
              const rep = document.createElement("input");
              rep.id = "phone-swap-pre-new";
              rep.className = "phone-swap-pre";
              rep.value = "keep-swap";
              wrap.innerHTML = "";
              wrap.appendChild(rep);
              rep.focus();
            }
          }
          function phoneSwapPost() {
            const wrap = document.getElementById("phone-swap-post-wrap");
            if (document.getElementById("phone-swap-post-orig")) {
              const rep = document.createElement("input");
              rep.id = "phone-swap-post-new";
              rep.className = "phone-swap-post";
              rep.value = "target-val";
              wrap.innerHTML = "";
              wrap.appendChild(rep);
              rep.focus();
            }
          }
          document.getElementById("ext-fetch").addEventListener("click", () => {
            fetch(SAME_PAGE_EXT_URL).then(r => r.text()).then(t => {
              document.getElementById("ext-out").textContent = t;
            });
          });
          document.getElementById("popup-ext").addEventListener("click", () => {
            window.open(POPUP_EXT_URL, "_blank");
            document.getElementById("popup-ext-clicked").textContent = "popup-ext-fired";
          });
          document.getElementById("popup-same").addEventListener("click", () => {
            window.open("/popup-ws", "_blank");
          });
          document.getElementById("same-ws").addEventListener("click", () => {
            try {
              new WebSocket(ORIGIN_B_WS_URL);
              document.getElementById("same-ws-out").textContent = "ws-allowed";
            } catch (e) {
              document.getElementById("same-ws-out").textContent =
                String(e.message).includes("External socket disabled") ? "same-ws-blocked" : e.message;
            }
          });
          window.addEventListener("message", ev => {
            if (ev.origin === location.origin && ev.data && ev.data.type === "popup-ws-done") {
              document.getElementById("popup-ws-out").textContent = "popup-ws-" + ev.data.outcome;
            }
          });
          function showForm() { document.getElementById('form').style.display = 'block'; }
          function showSkip() {
            document.getElementById('stage-direct').style.display = 'none';
            document.getElementById('stage-skip').style.display = 'block';
          }
          function showAllow() {
            document.getElementById('stage-skip').style.display = 'none';
            document.getElementById('stage-allow').style.display = 'block';
          }
          function showMain() {
            document.getElementById('stage-allow').style.display = 'none';
            document.getElementById('stage-main').style.display = 'block';
          }
          function openScreen() { document.getElementById('screen').style.display = 'block'; }
        </script>
      </body></html>`);
    });
    await new Promise(resolve => serverA.listen(0, "127.0.0.1", resolve));
    const portA = serverA.address().port;
    const baseUrl = `http://127.0.0.1:${portA}/`;

    const origArgv = process.argv;
    const origTmpDir = process.env.TMPDIR;
    process.argv = [origArgv[0], origArgv[1], baseUrl, home, fixtureDir];
    process.env.TMPDIR = driverTmp;
    let closeInfo = null;
    try {
      await phone.check(
        { screen: /Order Up/, shots: shotsDir, onClose: info => { closeInfo = info; } },
        async (page, tools) => {
          // 1. Preserve phone fixtures + Direct connection form fill/SSL verification via typed API.
          assert.deepEqual(tools.fixture, { title: "Demo" });
          assert.equal(await page.getByTestId("direct-host-input").inputValue(), "127.0.0.1");
          assert.equal(await page.getByTestId("direct-port-input").inputValue(), String(portA));
          assert.equal(await page.getByTestId("direct-ssl-toggle").getAttribute("aria-checked"), "false");

          // 2. Preserve phone viewport, touch/layout checks, and same-page external capture.
          await tools.phone();
          await tools.text("Needs you").waitFor({ state: "visible", timeout: 5000 });
          await tools.fits();
          const extBtn = tools.button("Open External");
          const box = await tools.tappable(extBtn, 44);
          assert.ok(box.width >= 44 && box.height >= 44);
          await extBtn.click();
          await tools.text("Destination captured").waitFor({ state: "visible", timeout: 5000 });
          assert.deepEqual(tools.destinations, [samePageExternalUrl]);

          // 3. Same-page WebSocket host guard blocks second origin.
          await tools.button("Test Same-Page WS").click();
          await tools.text("same-ws-blocked").waitFor({ state: "visible", timeout: 5000 });

          // 4. Actual popup click to second loopback origin: recorded EXACTLY ONCE, ZERO requests to Origin B.
          await tools.button("Open External Popup").click();
          await tools.text("popup-ext-fired").waitFor({ state: "visible", timeout: 5000 });
          const deadline = Date.now() + 5000;
          while (Date.now() < deadline) {
            await page.syncDestinations();
            if (tools.destinations.includes(popupExternalUrl)) break;
            await new Promise(r => setTimeout(r, 50));
          }
          await new Promise(r => setTimeout(r, 250));
          await page.syncDestinations();
          assert.equal(
            tools.destinations.filter(u => u === popupExternalUrl).length,
            1,
            `expected popup destination recorded exactly once, got ${JSON.stringify(tools.destinations)}`,
          );
          assert.deepEqual(tools.destinations, [samePageExternalUrl, popupExternalUrl]);

          // 5. Same-origin popup attempting WebSocket to second loopback origin: blocked before outbound WS!
          await tools.button("Open Same-Origin Popup").click();
          await tools.text("popup-ws-blocked").waitFor({ state: "visible", timeout: 10000 });
          assert.deepEqual(popupWsReports, ["blocked"]);

          // 6. Guarded PhoneCommand::Fill: focus redirection, identical-selector DOM replacement,
          // nested independent input inside contenteditable on Ctrl+A keyup, non-destructive
          // normal fill, valid contenteditable editing control, and explicit empty clear.
          await assert.rejects(
            () => page.locator("#phone-redir-focus").fill("BAD_FOCUS"),
            /lost focus or identity/i,
          );
          assert.equal(await page.locator("#phone-decoy-focus").inputValue(), "keep-focus");

          await assert.rejects(
            () => page.locator("#phone-redir-key").fill("BAD_KEY"),
            /lost focus or identity/i,
          );
          assert.equal(await page.locator("#phone-decoy-key").inputValue(), "keep-key");

          await assert.rejects(
            () => page.locator(".phone-swap-pre").fill("BAD_SWAP_PRE"),
            /lost focus or identity/i,
          );
          assert.equal(await page.locator("#phone-swap-pre-new").inputValue(), "keep-swap");

          await assert.rejects(
            () => page.locator(".phone-swap-post").fill("target-val"),
            /lost focus or identity/i,
          );

          await assert.rejects(
            () => page.locator("#phone-ce-redir").fill("BAD_NESTED"),
            /lost focus or identity/i,
          );
          assert.equal(await page.locator("#phone-nested-decoy").inputValue(), "keep-nested");

          await page.locator("#phone-ce-ok").fill("world-ce");
          assert.equal(await page.locator("#phone-ce-ok").textContent(), "world-ce");
          await page.locator("#phone-ce-ok").fill("");
          assert.equal(await page.locator("#phone-ce-ok").textContent(), "");

          await page.locator("#phone-normal-fill").fill("updated");
          assert.equal(await page.locator("#phone-normal-fill").inputValue(), "updated");
          assert.equal(await page.locator("#phone-input-log").textContent(), "updated");

          await page.locator("#phone-normal-fill").fill("");
          assert.equal(await page.locator("#phone-normal-fill").inputValue(), "");

          // 6b. Strict unique resolution for single-element phone operations, explicit indexed
          // selection, missing-element waits, hover overlay click/fill revalidation, and
          // ambiguity appearing during mouseMoved.
          // Missing-element waits/reads remain valid when 0 elements match.
          assert.equal(await page.locator("#never-exists").isVisible(), false);
          await page.locator("#never-exists").waitFor({ state: "hidden", timeout: 500 });
          assert.equal(await page.locator("#never-exists").textContent(), null);

          // Duplicate visible buttons: ambiguous single-element ops reject with zero unintended hits;
          // count/allTextContents and explicit .first()/.nth() work.
          const dupButtons = tools.button("Dup Action");
          assert.equal(await dupButtons.count(), 2);
          assert.deepEqual(await dupButtons.allTextContents(), ["Dup Action", "Dup Action"]);
          await assert.rejects(() => dupButtons.click({ timeout: 500 }), /strict mode violation/i);
          await assert.rejects(() => dupButtons.isVisible(), /strict mode violation/i);
          await assert.rejects(() => dupButtons.waitFor({ timeout: 500 }), /strict mode violation/i);
          await assert.rejects(() => dupButtons.textContent(), /strict mode violation/i);
          await assert.rejects(() => dupButtons.innerText(), /strict mode violation/i);
          await assert.rejects(() => dupButtons.getAttribute("id"), /strict mode violation/i);
          await assert.rejects(() => dupButtons.boundingBox(), /strict mode violation/i);
          assert.equal(await page.locator("#dup-btn-hits").textContent(), "NONE");
          assert.equal(await dupButtons.first().getAttribute("id"), "dup-btn-1");
          await dupButtons.nth(1).click();
          assert.equal(await page.locator("#dup-btn-hits").textContent(), "down:dup-btn-2|click:dup-btn-2");

          // Duplicate visible inputs: ambiguous fill/inputValue reject with both inputs untouched;
          // explicit .nth(1).fill() mutates only the chosen input.
          const dupInputs = page.locator(".dup-inp");
          assert.equal(await dupInputs.count(), 2);
          await assert.rejects(() => dupInputs.fill("BAD_DUP", { timeout: 500 }), /strict mode violation/i);
          await assert.rejects(() => dupInputs.inputValue(), /strict mode violation/i);
          assert.equal(await page.locator("#dup-inp-1").inputValue(), "keep-1");
          assert.equal(await page.locator("#dup-inp-2").inputValue(), "keep-2");
          await dupInputs.nth(1).fill("written-2");
          assert.equal(await page.locator("#dup-inp-1").inputValue(), "keep-1");
          assert.equal(await page.locator("#dup-inp-2").inputValue(), "written-2");

          // Hover overlay on click: mouseMoved triggers overlay; post-move revalidation blocks
          // mousePressed so neither button nor overlay receives mousedown/click.
          await assert.rejects(
            () => page.locator("#hover-click-btn").click({ timeout: 800 }),
            /obscured/i,
          );
          assert.equal(await page.locator("#hover-click-hits").textContent(), "NONE");
          // Positive calibration: explicitly clicking the revealed overlay records the event.
          await page.locator("#hover-click-overlay").click();
          assert.equal(
            await page.locator("#hover-click-hits").textContent(),
            "down:overlay|click:overlay",
          );

          // Hover overlay on fill: mouseMoved triggers covering editable input; post-move
          // revalidation blocks click/focus/input so both overlay and target remain unchanged.
          await assert.rejects(
            () => page.locator("#hover-fill-inp").fill("SECRET_HOVER", { timeout: 800 }),
            /obscured/i,
          );
          assert.equal(await page.locator("#hover-fill-overlay").inputValue(), "keep-overlay");
          assert.equal(await page.locator("#hover-fill-inp").inputValue(), "keep-target");
          assert.equal(await page.locator("#hover-fill-hits").textContent(), "NONE");
          // Positive calibration: explicitly filling the revealed overlay succeeds while target stays untouched.
          await page.locator("#hover-fill-overlay").fill("overlay-ok");
          assert.equal(await page.locator("#hover-fill-overlay").inputValue(), "overlay-ok");
          assert.equal(await page.locator("#hover-fill-inp").inputValue(), "keep-target");
          assert.match(await page.locator("#hover-fill-hits").textContent(), /input:overlay:overlay-ok/);

          // Ambiguity appearing DURING mouseMoved: mouseenter appends second matching button;
          // post-move revalidation detects strict mode violation before mousePressed (zero hits),
          // then explicit .nth(1).click() hits the second button cleanly.
          const moveAmbig = page.locator(".move-ambig-btn");
          assert.equal(await moveAmbig.count(), 1);
          await assert.rejects(
            () => moveAmbig.click({ timeout: 1000 }),
            /strict mode violation.*after movement/i,
          );
          assert.equal(await page.locator("#move-ambig-hits").textContent(), "NONE");
          assert.equal(await moveAmbig.count(), 2);
          await moveAmbig.nth(1).click();
          assert.equal(
            await page.locator("#move-ambig-hits").textContent(),
            "down:move-ambig-2|click:move-ambig-2",
          );

          // 7. Screenshots & desktop viewport switch preserved.
          await tools.shot("screen-ok");
          assert.ok(fs.existsSync(path.join(shotsDir, "screen-ok.png")));
          await tools.desktop();
        },
      );

      // 8. Graceful close exited 0 with zero SIGKILL and removed temp Chromium profile dir.
      assert.deepEqual(closeInfo, {
        code: 0,
        signal: null,
        killed: false,
        timedOutAfterKill: false,
      });
      assert.deepEqual(
        fs.readdirSync(driverTmp),
        [],
        `temp Chromium profile leaked after graceful close: ${JSON.stringify(fs.readdirSync(driverTmp))}`,
      );

      // 9. Second loopback origin saw ZERO HTTP requests, ZERO WS upgrades, ZERO TCP connections.
      assert.deepEqual(originBHits, [], `origin B received unexpected HTTP requests: ${JSON.stringify(originBHits)}`);
      assert.deepEqual(originBUpgrades, [], `origin B received unexpected WS upgrades: ${JSON.stringify(originBUpgrades)}`);
      assert.equal(originBConnections, 0, `origin B received unexpected TCP connections: ${originBConnections}`);
    } finally {
      process.argv = origArgv;
      if (origTmpDir === undefined) delete process.env.TMPDIR;
      else process.env.TMPDIR = origTmpDir;
      serverA.close();
      serverB.close();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  },
);
