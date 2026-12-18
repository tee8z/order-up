import assert from "node:assert/strict";
import test from "node:test";
import {
  applyBumpToTexts,
  needsRangeBump,
  nextMinorCeiling,
  parseRange,
  selectTargetVersion,
} from "../scripts/check-paseo-compat.mjs";

test("parseRange and nextMinorCeiling compute the next minor upper bound", () => {
  const { lower, upper } = parseRange(">=0.17.3 <0.22.0");
  assert.equal(lower.raw, "0.17.3");
  assert.equal(upper.raw, "0.22.0");
  assert.equal(nextMinorCeiling("0.21.1"), "0.22.0");
  assert.equal(nextMinorCeiling("0.22.0-beta.1"), "0.23.0");
});

test("needsRangeBump detects new stable and beta minor lines without dropping older lines", () => {
  assert.equal(needsRangeBump(">=0.17.3 <0.22.0", "0.21.1"), false);
  assert.equal(needsRangeBump(">=0.17.3 <0.22.0", "0.21.9"), false);
  assert.equal(needsRangeBump(">=0.17.3 <0.22.0", "0.22.0"), true);
  assert.equal(needsRangeBump(">=0.17.3 <0.22.0", "0.22.0-beta.1"), true);
  assert.equal(needsRangeBump(">=0.17.3 <0.22.0", "1.0.0"), true);
});

test("selectTargetVersion chooses the highest minor across latest and beta while ignoring canary", () => {
  assert.deepEqual(
    selectTargetVersion({ latest: "0.21.1", beta: "0.21.1", canary: "0.99.0-canary.1" })?.version,
    "0.21.1",
  );
  assert.deepEqual(
    selectTargetVersion({ latest: "0.21.1", beta: "0.22.0-beta.2" })?.version,
    "0.22.0-beta.2",
  );
  assert.deepEqual(
    selectTargetVersion({ latest: "0.22.0", beta: "0.22.0-beta.3" })?.tag,
    "latest",
  );
});

test("applyBumpToTexts raises upper bound and preserves >=0.17.3 floor across manifest, test, and docs", () => {
  const manifestText = JSON.stringify(
    {
      id: "lific-inbox",
      name: "order up",
      requirements: { paseo: ">=0.17.3 <0.22.0", app: ">=0.17.3" },
    },
    null,
    2,
  );
  const requirementsTestText = `
test("the declared range admits the hosts this plugin has to load in", () => {
  const range = manifest.requirements.paseo;
  for (const version of ["0.17.3", "0.21.0", "0.21.1"]) {
    assert.ok(admits(range, version));
  }
});

test("the range still excludes lines nobody has tried", () => {
  const range = manifest.requirements.paseo;
  for (const version of ["0.17.2", "0.22.0", "1.0.0"]) {
    assert.ok(!admits(range, version));
  }
});
`;
  const overviewText = "This plugin requires Paseo `>=0.17.3 <0.22.0`.";
  const orderUpDocText = "The Paseo plugin (`id: lific-inbox`, `paseo >=0.17.3 <0.22.0`) talks to...";

  const res = applyBumpToTexts({
    manifestText,
    requirementsTestText,
    overviewText,
    orderUpDocText,
    targetVersion: "0.22.1",
  });

  assert.equal(res.changed, true);
  assert.equal(res.nextRange, ">=0.17.3 <0.23.0");
  assert.equal(JSON.parse(res.manifestText).requirements.paseo, ">=0.17.3 <0.23.0");
  assert.equal(JSON.parse(res.manifestText).requirements.app, ">=0.17.3");
  assert.match(res.requirementsTestText, /"0\.17\.3", "0\.21\.0", "0\.21\.1", "0\.22\.0", "0\.22\.1"/);
  assert.match(res.requirementsTestText, /"0\.17\.2", "0\.23\.0", "1\.0\.0"/);
  assert.match(res.overviewText, />=0\.17\.3 <0\.23\.0/);
  assert.match(res.orderUpDocText, />=0\.17\.3 <0\.23\.0/);

  // Idempotent when already admitted.
  const noop = applyBumpToTexts({
    manifestText: res.manifestText,
    requirementsTestText: res.requirementsTestText,
    overviewText: res.overviewText,
    orderUpDocText: res.orderUpDocText,
    targetVersion: "0.22.2",
  });
  assert.equal(noop.changed, false);
});
