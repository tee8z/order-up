// One harness for every phone-sized check of order up's screens.
//
// It takes care of what every check needs and nothing a check decides: connecting to a
// stock host, answering the connection form, opening a screen, and reporting enough on
// failure to tell a broken screen from a broken fixture. A check supplies the body.
//
//   node check.cjs <base url> <daemon home> <fixture dir>
//
// The browser and Playwright come from the environment, so this file carries no host's
// paths. ORDER_UP_PLAYWRIGHT and ORDER_UP_CHROMIUM name them when they are not on the usual
// resolution path.
const fs = require("node:fs");
const path = require("node:path");

const {chromium} = require(process.env.ORDER_UP_PLAYWRIGHT || "playwright");
const PHONE = {width: 390, height: 844};
const DESKTOP = {width: 1280, height: 860};

async function check(options, body) {
  const [url, home, fixture] = process.argv.slice(2);
  if (!url || !home) throw new Error("Pass the host URL and the daemon home");
  const browser = await chromium.launch({headless: true,
    ...(process.env.ORDER_UP_CHROMIUM ? {executablePath: process.env.ORDER_UP_CHROMIUM} : {}),
    args: ["--disable-dev-shm-usage"]});
  let page;
  try {
    const host = new URL(url).host;
    const context = await browser.newContext({viewport: DESKTOP});
    // Nothing leaves the fixture. A request that tries is recorded and answered here,
    // so a check can assert where a screen would have sent the person.
    const destinations = [];
    await context.route("**/*", route => {
      const target = new URL(route.request().url());
      if (target.host === host || ["data:", "blob:"].includes(target.protocol)) return route.continue();
      destinations.push(route.request().url());
      return route.fulfill({contentType: "text/plain", body: "Destination captured"});
    });
    await context.addInitScript(({token, host}) => {
      const Native = WebSocket;
      window.WebSocket = class extends Native {
        constructor(address, ...rest) {
          if (new URL(address).host !== host) throw Error("External socket disabled in fixture");
          super(address, ...rest);
        }
      };
      const send = WebSocket.prototype.send;
      WebSocket.prototype.send = function (data) {
        if (new URL(this.url).host === host && typeof data === "string") {
          try {
            const message = JSON.parse(data);
            if (message.type === "hello") {
              message.auth = {kind: "localCredential", token};
              data = JSON.stringify(message);
            }
          } catch {}
        }
        return send.call(this, data);
      };
    }, {token: fs.readFileSync(path.join(home, "local-credential"), "utf8").trim(), host});

    page = await context.newPage();
    const tools = toolsFor(page, options, destinations, fixture);
    await page.goto(url, {waitUntil: "domcontentloaded"});
    await connect(page, url, options.screen);
    await body(page, tools);
    if (options.report) console.log(options.report);
  } catch (error) {
    if (page) await explain(page, options);
    throw error;
  } finally {
    await browser.close();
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
      if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth + 2)) {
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
  console.log("Failure location " + new URL(page.url()).pathname);
  const alerts = await page.getByRole("alert").allTextContents();
  console.log("Fixture errors", alerts.map(line => line.slice(-450)));
  const landmarks = options.landmarks || /Needs you|order up|unavailable|Reconnect|Loading/i;
  console.log("On screen", await page.getByText(landmarks).allTextContents()
    .then(found => found.filter(line => line.length < 140).slice(0, 16)));
  await page.screenshot({path: path.join(options.shots || process.cwd(), "phone-diagnostic.png")});
}

module.exports = {check, PHONE, DESKTOP};
