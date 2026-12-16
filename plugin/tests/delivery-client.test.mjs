import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const { deliveryDates, deliveryEvidence, deliveryPage, deliveryScopeAvailable, deliveryWindow } = await import("../client/fleet-delivery.ts");
const { fleetDay } = await import("../client/fleet-today.ts");

test("Delivery presets include today and advance at local midnight across a year boundary", () => {
  const today = fleetDay(new Date(2026, 0, 2, 23, 58));
  assert.deepEqual(deliveryDates(7, today), { start: "2025-12-27", end: "2026-01-02" });
  assert.deepEqual(deliveryDates(30, today), { start: "2025-12-04", end: "2026-01-02" });
  assert.deepEqual(deliveryDates(90, today), { start: "2025-10-05", end: "2026-01-02" });
  const tomorrow = fleetDay(new Date(today.end));
  assert.deepEqual(deliveryDates(30, tomorrow), { start: "2025-12-05", end: "2026-01-03" });
  const custom = { start: "2025-12-01", end: "2025-12-31" };
  assert.deepEqual(deliveryDates(custom, tomorrow), custom);
});

test("Delivery sends UTC bounds for inclusive local dates on short and long days", () => {
  const previous = process.env.TZ;
  process.env.TZ = "America/New_York";
  try {
    const day = fleetDay(new Date(2026, 10, 1, 23, 30));
    assert.deepEqual(deliveryWindow({ start: "2026-03-08", end: "2026-03-08" }, day), {
      from: "2026-03-08T05:00:00.000Z", until: "2026-03-09T04:00:00.000Z",
    });
    assert.deepEqual(deliveryWindow(deliveryDates(7, day), day), {
      from: "2026-10-26T04:00:00.000Z", until: "2026-11-02T05:00:00.000Z",
    });
    assert.deepEqual(deliveryWindow({ start: "2025-11-01", end: "2026-11-01" }, day), {
      from: "2025-11-01T04:00:00.000Z", until: "2026-11-02T05:00:00.000Z",
    });
  } finally {
    if (previous === undefined) delete process.env.TZ;
    else process.env.TZ = previous;
  }
});

test("Custom dates reject malformed, impossible, reversed, future and oversized ranges", () => {
  const day = fleetDay(new Date(2026, 11, 15));
  const read = (start, end) => deliveryWindow({ start, end }, day);
  assert.match(read("", "2026-02-01"), /YYYY-MM-DD/);
  assert.match(read("2026-01-01", "2026-02-29"), /YYYY-MM-DD/);
  assert.equal(typeof read("2024-02-29", "2024-02-29"), "object");
  assert.match(read("2026-01-02", "2026-01-01"), /on or after/);
  assert.match(read("2026-01-02", "2026-12-16"), /today/);
  assert.match(read("2025-12-14", "2026-12-15"), /366 days/);
});

test("Delivery pages use the selected total and recover when the last page disappears", () => {
  assert.deepEqual(deliveryPage(0, 20, 0), { previous: null, next: null, label: null });
  assert.deepEqual(deliveryPage(0, 20, 40), { previous: null, next: 20, label: "1–20 of 40" });
  assert.deepEqual(deliveryPage(20, 20, 40), { previous: 0, next: null, label: "21–40 of 40" });
  assert.deepEqual(deliveryPage(40, 20, 43), { previous: 20, next: null, label: "41–43 of 43" });
  assert.deepEqual(deliveryPage(40, 20, 12), { previous: 0, next: null, label: null });
});

test("Evidence covers source-only PRs, deployment revisions, done runs and current attention reasons", () => {
  const base = { repository: "org/project", source: "dev" };
  assert.deepEqual(deliveryEvidence({ ...base, kind: "merged" }), {
    label: "Merged", headline: "org/project", details: "",
  });
  assert.deepEqual(deliveryEvidence({ ...base, kind: "deployed", environment: "prod", revision: "abc" }), {
    label: "Deployed", headline: "prod", details: "Revision abc",
  });
  assert.deepEqual(deliveryEvidence({ ...base, kind: "completed", title: "Search", identifier: "P-3", run_id: "r3" }), {
    label: "Completed", headline: "P-3 · Search", details: "Run r3",
  });
  for (const [reason, label] of [["failed", "Failed"], ["decision", "Needs a decision"], ["aging", "Run age 24h+"]]) {
    assert.equal(deliveryEvidence({ ...base, kind: "attention", reason }).label, label);
  }
});

test("A narrowed response hides previously visible repository, project and team selections", () => {
  const available = { repositories: ["org/project"], projects: ["frontend"], teams: ["blue"] };
  const scope = { repo: "org/project", project: "frontend", team: "blue" };
  assert.equal(deliveryScopeAvailable(available, {}), true);
  assert.equal(deliveryScopeAvailable(available, scope), true);
  for (const field of Object.keys(available)) {
    assert.equal(deliveryScopeAvailable({ ...available, [field]: [] }, scope), false);
  }
});
