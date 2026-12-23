import assert from "node:assert/strict";
import test from "node:test";
import {readFileSync} from "node:fs";
import {fileURLToPath} from "node:url";
import {dirname, join} from "node:path";

const manifest = JSON.parse(readFileSync(
  join(dirname(fileURLToPath(import.meta.url)), "..", "paseo-plugin.json"), "utf8"));

// A deliberately small reader for the daemon range, so the test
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

test("the declared daemon range admits the supported host versions", () => {
  const range = manifest.requirements.paseo;
  // Clients before 0.19 also check this range.
  for (const version of ["0.17.3", "0.17.4", "0.18.0", "0.18.9", "0.19.0", "0.19.3", "0.20.0", "0.20.2", "0.21.0", "0.21.1", "0.22.0", "0.22.4"]) {
    assert.ok(admits(range, version), `${version} must satisfy ${range}`);
  }
});

test("the range still excludes lines nobody has tried", () => {
  const range = manifest.requirements.paseo;
  for (const version of ["0.17.2", "0.23.0", "1.0.0"]) {
    assert.ok(!admits(range, version), `${version} must not satisfy ${range}`);
  }
});

test("auto-updating apps retain the SDK floor without inheriting the daemon ceiling", () => {
  assert.equal(manifest.requirements.app, ">=0.17.3");
});
