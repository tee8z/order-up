import assert from "node:assert/strict";
import test from "node:test";
import {readFileSync} from "node:fs";
import {fileURLToPath} from "node:url";
import {dirname, join} from "node:path";

const manifest = JSON.parse(readFileSync(
  join(dirname(fileURLToPath(import.meta.url)), "..", "paseo-plugin.json"), "utf8"));

// A deliberately small reader for the one range shape this manifest uses, so the test
// carries no dependency of its own. Paseo itself evaluates the range with semver.
function bounds(range) {
  const match = /^>=(\d+\.\d+\.\d+) <(\d+\.\d+\.\d+)$/.exec(range.trim());
  assert.ok(match, `expected a ">=lower <upper" range, got ${JSON.stringify(range)}`);
  return [match[1], match[2]].map(v => v.split(".").map(Number));
}
const order = (a, b) => a[0] - b[0] || a[1] - b[1] || a[2] - b[2];
const admits = (range, version) => {
  const [lower, upper] = bounds(range);
  const v = version.split(".").map(Number);
  return order(v, lower) >= 0 && order(v, upper) < 0;
};

test("the declared range admits the hosts this plugin has to load in", () => {
  const range = manifest.requirements.paseo;
  // Paseo checks this range against the app as well as the daemon and contributes no
  // screen at all when it fails. A phone on 0.18.0 against a 0.17.4 daemon lost both the
  // Inbox and order up while the daemon loaded the plugin perfectly well, so a range that
  // trails the released app is a user-visible outage rather than a nicety.
  // The 0.19 line is the one a Voltage hosted daemon runs and the one Buzz Setup needs.
  // An app on 0.20.0 connected to the lab daemon on 8 Dec 2026, and 0.21.1 on 12 Dec 2026.
  for (const version of ["0.17.3", "0.17.4", "0.18.0", "0.18.9", "0.19.0", "0.19.3", "0.20.0", "0.20.2", "0.21.0", "0.21.1"]) {
    assert.ok(admits(range, version), `${version} must satisfy ${range}`);
  }
});

test("the range still excludes lines nobody has tried", () => {
  const range = manifest.requirements.paseo;
  for (const version of ["0.17.2", "0.22.0", "1.0.0"]) {
    assert.ok(!admits(range, version), `${version} must not satisfy ${range}`);
  }
});
