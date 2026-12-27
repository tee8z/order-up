// One harness for every phone-sized check of order up's screens.
//
// It takes care of what every check needs and nothing a check decides: connecting to a
// stock host, answering the connection form, opening a screen, and reporting enough on
// failure to tell a broken screen from a broken fixture. A check supplies the body.
//
//   node check.cjs <base url> <daemon home> <fixture dir>
//
// Delegates all Chromium control, all-target isolation, and typed UI operations to the
// consolidated Rust CDP harness (`order-up-verifier phone-driver`) with zero Playwright
// and zero independent JS browser launch.
// ORDER_UP_VERIFIER_BIN names `order-up-verifier` when not on PATH;
// ORDER_UP_CHROMIUM_BIN or ORDER_UP_CHROMIUM names Chromium when not on PATH.
"use strict";

const {spawn} = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const readline = require("node:readline");

const PHONE = {width: 390, height: 844};
const DESKTOP = {width: 1280, height: 860};
// Aligned with Rust phone-driver worst-case graceful shutdown budget:
// 10s Target.disposeBrowserContext + 2s Browser.close + 2s Chromium reap + 4s margin.
const DEFAULT_CLOSE_GRACE_MS = 18000;
const DEFAULT_POST_KILL_MS = 2000;

function resolveVerifierBin() {
  return process.env.ORDER_UP_VERIFIER_BIN || "order-up-verifier";
}

function serializeMatcher(value, exact) {
  if (value instanceof RegExp) {
    return {kind: "regex", source: value.source, flags: value.flags};
  }
  return {kind: "string", value: String(value), exact: Boolean(exact)};
}

class RustPhoneClient {
  constructor(proc, destinations) {
    this.proc = proc;
    this.destinations = destinations;
    this.stderrTail = "";
    this.closed = false;
    this.spawned = false;
    this.spawnError = null;
    this.queue = [];
    this.exitInfo = null;
    let resolveExit;
    this.exitPromise = new Promise(resolve => {
      resolveExit = resolve;
    });
    const settleExit = info => {
      if (this.exitInfo) return;
      this.exitInfo = info;
      resolveExit(info);
    };
    proc.once("spawn", () => {
      this.spawned = true;
    });
    proc.once("exit", (code, signal) => {
      settleExit({code, signal, spawnFailed: false});
    });
    this.readyResolve = null;
    this.readyReject = null;
    this.readyPromise = new Promise((resolve, reject) => {
      this.readyResolve = resolve;
      this.readyReject = reject;
    });

    if (proc.stderr) {
      proc.stderr.on("data", chunk => {
        this.stderrTail = (this.stderrTail + chunk.toString("utf8")).slice(-4096);
      });
    }

    let readySeen = false;
    if (proc.stdout) {
      const rl = readline.createInterface({input: proc.stdout});
      rl.on("line", line => {
        if (!line.trim()) return;
        let msg;
        try {
          msg = JSON.parse(line);
        } catch (err) {
          this._failAll(new Error(`Invalid JSON from phone-driver: ${err.message}`));
          return;
        }
        if (!readySeen) {
          readySeen = true;
          if (msg.ready === true) {
            this.readyResolve(msg);
          } else {
            this.readyReject(new Error(`phone-driver failed readiness: ${line}`));
          }
          return;
        }
        if (Array.isArray(msg.destinations)) {
          this.destinations.splice(0, this.destinations.length, ...msg.destinations);
        }
        const next = this.queue.shift();
        if (!next) return;
        if (msg.ok === false) {
          next.reject(new Error(msg.error || "phone-driver command failed"));
        } else {
          next.resolve(msg);
        }
      });
    }

    proc.on("exit", (code, signal) => {
      this._failAll(
        new Error(`order-up-verifier phone-driver exited (code=${code}, signal=${signal}): ${this.stderrTail.trim()}`),
      );
    });
    proc.on("error", err => {
      this._failAll(err);
      // Failed spawn emits `error` (e.g. ENOENT) without ever emitting `exit`.
      // Unrelated errors on an already-spawned child must NOT mark the child as exited.
      if (!this.spawned && this.proc.pid === undefined) {
        this.spawnError = err;
        settleExit({code: null, signal: null, spawnFailed: true});
      }
    });
  }

  _failAll(err) {
    if (this.closed) return;
    this.closed = true;
    this.readyReject?.(err);
    while (this.queue.length > 0) {
      this.queue.shift().reject(err);
    }
  }

  async waitReady() {
    return this.readyPromise;
  }

  send(cmd) {
    if (this.closed) {
      return Promise.reject(new Error(`phone-driver closed before ${cmd.op}`));
    }
    return new Promise((resolve, reject) => {
      this.queue.push({resolve, reject});
      this.proc.stdin.write(JSON.stringify(cmd) + "\n", err => {
        if (err) {
          const idx = this.queue.findIndex(q => q.resolve === resolve);
          if (idx !== -1) this.queue.splice(idx, 1);
          reject(err);
        }
      });
    });
  }

  async close({graceMs = DEFAULT_CLOSE_GRACE_MS, postKillMs = DEFAULT_POST_KILL_MS} = {}) {
    const deadline = Date.now() + graceMs;
    const raceTimeout = (promise, ms) => {
      let timer;
      return Promise.race([
        promise.then(value => ({timedOut: false, value})),
        new Promise(resolve => {
          timer = setTimeout(() => resolve({timedOut: true}), Math.max(1, ms));
        }),
      ]).finally(() => {
        if (timer) clearTimeout(timer);
      });
    };

    if (!this.closed && !this.exitInfo) {
      try {
        await raceTimeout(this.send({op: "close"}), Math.max(1, deadline - Date.now()));
      } catch {}
    }
    this.closed = true;
    try { this.proc.stdin?.end(); } catch {}

    let killed = false;
    let timedOutAfterKill = false;
    if (!this.exitInfo) {
      const waited = await raceTimeout(this.exitPromise, Math.max(1, deadline - Date.now()));
      if (waited.timedOut && !this.exitInfo) {
        killed = true;
        try { this.proc.kill("SIGKILL"); } catch {}
        const postKill = await raceTimeout(this.exitPromise, postKillMs);
        if (postKill.timedOut && !this.exitInfo) {
          timedOutAfterKill = true;
        }
      }
    }
    return {
      code: this.exitInfo?.code ?? null,
      signal: this.exitInfo?.signal ?? null,
      killed,
      timedOutAfterKill,
    };
  }
}

class RustPhoneLocator {
  constructor(page, spec) {
    this.page = page;
    this.spec = spec;
  }

  first() {
    return new RustPhoneLocator(this.page, {kind: "nth", inner: this.spec, index: 0});
  }

  nth(index) {
    return new RustPhoneLocator(this.page, {kind: "nth", inner: this.spec, index});
  }

  or(other) {
    return new RustPhoneLocator(this.page, {kind: "or", branches: [this.spec, other.spec]});
  }

  async count() {
    return (await this.page.client.send({op: "count", spec: this.spec})).value;
  }

  async isVisible() {
    return (await this.page.client.send({op: "is_visible", spec: this.spec})).value;
  }

  async allTextContents() {
    return (await this.page.client.send({op: "all_text_contents", spec: this.spec})).value;
  }

  async textContent() {
    return (await this.page.client.send({op: "text_content", spec: this.spec})).value;
  }

  async innerText() {
    return (await this.page.client.send({op: "inner_text", spec: this.spec})).value;
  }

  async inputValue() {
    return (await this.page.client.send({op: "input_value", spec: this.spec})).value;
  }

  async getAttribute(name) {
    return (await this.page.client.send({op: "get_attribute", spec: this.spec, name})).value;
  }

  async boundingBox() {
    return (await this.page.client.send({op: "bounding_box", spec: this.spec})).value;
  }

  async waitFor({state = "visible", timeout = 30000} = {}) {
    await this.page.client.send({op: "wait_for", spec: this.spec, state, timeout_ms: timeout});
  }

  async click({force = false, timeout = 15000} = {}) {
    await this.page.client.send({op: "click", spec: this.spec, force: Boolean(force), timeout_ms: timeout});
  }

  async fill(value, {timeout = 15000} = {}) {
    await this.page.client.send({op: "fill", spec: this.spec, value: String(value), timeout_ms: timeout});
  }

  async screenshot({path: outPath}) {
    const res = await this.page.client.send({op: "screenshot", spec: this.spec});
    fs.writeFileSync(outPath, Buffer.from(res.png_base64, "base64"));
  }
}

class RustPhonePage {
  constructor(client) {
    this.client = client;
    this._currentUrl = "about:blank";
  }

  url() {
    return this._currentUrl;
  }

  async syncUrl() {
    const res = await this.client.send({op: "url"});
    this._currentUrl = res.url || this._currentUrl;
    return this._currentUrl;
  }

  async syncDestinations() {
    await this.client.send({op: "destinations"});
    return this.client.destinations;
  }

  async setViewportSize({width, height}) {
    await this.client.send({
      op: "set_viewport",
      width,
      height,
      mobile: width <= PHONE.width,
    });
  }

  async goto(targetUrl, {timeout = 30000} = {}) {
    const res = await this.client.send({op: "goto", url: targetUrl, timeout_ms: timeout});
    this._currentUrl = res.url || targetUrl;
  }

  async fits(maxOverflow = 2) {
    return this.client.send({op: "fits", max_overflow: maxOverflow});
  }

  async screenshot({path: outPath}) {
    const res = await this.client.send({op: "screenshot", spec: null});
    fs.writeFileSync(outPath, Buffer.from(res.png_base64, "base64"));
  }

  getByRole(role, {name, exact = false} = {}) {
    return new RustPhoneLocator(this, {
      kind: "role",
      role: String(role).toLowerCase(),
      name: name === undefined ? null : serializeMatcher(name, exact),
    });
  }

  getByText(value, {exact = false} = {}) {
    return new RustPhoneLocator(this, {
      kind: "text",
      matcher: serializeMatcher(value, exact),
    });
  }

  getByTestId(value) {
    return new RustPhoneLocator(this, {kind: "testid", value: String(value)});
  }

  locator(selector) {
    return new RustPhoneLocator(this, {kind: "css", selector: String(selector)});
  }
}

async function check(options, body) {
  const [url, home, fixture] = process.argv.slice(2);
  if (!url || !home) throw new Error("Pass the host URL and the daemon home");
  const tokenPath = path.join(home, "local-credential");
  const destinations = [];
  const proc = spawn(resolveVerifierBin(), ["phone-driver", url, tokenPath], {
    stdio: ["pipe", "pipe", "pipe"],
  });
  const client = new RustPhoneClient(proc, destinations);
  let page;
  try {
    await client.waitReady();
    page = new RustPhonePage(client);
    const tools = toolsFor(page, options, destinations, fixture);
    await page.goto(url);
    await connect(page, url, options.screen);
    await body(page, tools);
    if (options.report) console.log(options.report);
  } catch (error) {
    if (page) await explain(page, options);
    throw error;
  } finally {
    const closeInfo = await client.close();
    if (typeof options.onClose === "function") options.onClose(closeInfo);
  }
}

// A stock host asks to be connected to before it shows anything. Since 0.17.4 that is
// the Direct connection form; before it, the screen was already there. Both are
// answered here so a check never depends on which one it met.
async function connect(page, url, screen) {
  // A pattern, when the entry carries a count that a name cannot predict.
  const nav = page.getByRole("button", {name: screen, exact: typeof screen === "string"});
  const direct = page.getByText("Direct connection", {exact: true});
  await nav.or(direct).first().waitFor({timeout: 30000});
  if (await direct.isVisible()) {
    await direct.click();
    await page.getByTestId("direct-host-input").fill("127.0.0.1");
    await page.getByTestId("direct-port-input").fill(new URL(url).port);
    const ssl = page.getByTestId("direct-ssl-toggle");
    if (await ssl.getAttribute("aria-checked") === "true") await ssl.click();
    await page.getByTestId("direct-host-submit").click();
  }
  const skip = page.getByText("Skip setup", {exact: true});
  await skip.or(nav).first().waitFor({timeout: 35000});
  if (await skip.isVisible()) await skip.click();
  // Since 0.19 the app asks once whether to allow each plugin, and contributes nothing
  // from it until the answer. A fixture trusts its own plugin, so this answers it.
  const allow = page.getByRole("button", {name: "Allow", exact: true});
  await allow.or(nav).first().waitFor({timeout: 35000});
  if (await allow.isVisible()) {
    await allow.click();
    // The dialog covers the entry while it closes, and a press then lands on the dialog.
    await allow.waitFor({state: "hidden", timeout: 10000});
  }
  // The entry carries a count that arrives after the first render, which resizes the
  // row. Waiting for it to hold still races that, so this waits for it to be there and
  // presses it without requiring stillness.
  await nav.first().waitFor({state: "visible", timeout: 35000});
  await nav.first().click({force: true});
}

function toolsFor(page, options, destinations, fixture) {
  const shots = options.shots || process.cwd();
  return {
    destinations,
    fixture: fixture && fs.existsSync(path.join(fixture, "case.json"))
      ? JSON.parse(fs.readFileSync(path.join(fixture, "case.json"), "utf8")) : null,
    button: name => page.getByRole("button", {name, exact: typeof name === "string"}),
    text: value => page.getByText(value, {exact: typeof value === "string"}),
    phone: () => page.setViewportSize(PHONE),
    desktop: () => page.setViewportSize(DESKTOP),
    shot: (name, element = page) => element.screenshot({path: path.join(shots, name + ".png")}),
    // A phone has no horizontal scroll. Anything wider is unreachable, not merely tight.
    fits: async () => {
      const res = await page.fits(2);
      if (!res.fits) {
        throw Error("The screen overflows the " + PHONE.width + "px phone.");
      }
    },
    // A tap target smaller than this is a miss on a phone.
    tappable: async (element, least = 44) => {
      const box = await element.boundingBox();
      if (!box || box.height < least || box.width < least) {
        throw Error("Too small to tap: " + JSON.stringify(box));
      }
      return box;
    },
  };
}

async function explain(page, options) {
  try {
    const currentUrl = await page.syncUrl();
    console.log("Failure location " + new URL(currentUrl).pathname);
    const alerts = await page.getByRole("alert").allTextContents();
    console.log("Fixture errors", alerts.map(line => line.slice(-450)));
    const landmarks = options.landmarks || /Needs you|order up|unavailable|Reconnect|Loading/i;
    console.log("On screen", await page.getByText(landmarks).allTextContents()
      .then(found => found.filter(line => line.length < 140).slice(0, 16)));
    await page.screenshot({path: path.join(options.shots || process.cwd(), "phone-diagnostic.png")});
  } catch {}
}

module.exports = {
  check,
  PHONE,
  DESKTOP,
  DEFAULT_CLOSE_GRACE_MS,
  DEFAULT_POST_KILL_MS,
  RustPhoneClient,
  resolveVerifierBin,
  serializeMatcher,
};
