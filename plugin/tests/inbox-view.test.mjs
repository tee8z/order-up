import assert from "node:assert/strict";
import test from "node:test";
import {
  ago,
  currentRuns,
  filterCatalogModels,
  formatScheduleTime,
  isValidScheduleTime,
  laneOf,
  MODEL_ID,
  readAt,
  runTone,
  slugFamily,
  stamp,
  taskGroups,
} from "../client/inbox-view.ts";

const run = (id, identifier, attempt, created, updated = created) => ({id, identifier, attempt, created, updated});

test("a ticket with several runs shows its current run once, with the rest kept newest first", () => {
  // The live store on 3 Dec 2026: four DEMO-1 runs, three of them stopped at attempt 3.
  const runs = [
    run("d", "DEMO-1", 3, "2026-12-03T21:16:44+00:00", "2026-12-03T21:32:07+00:00"),
    run("c", "DEMO-1", 3, "2026-11-30T19:25:14+00:00", "2026-11-30T19:59:13+00:00"),
    run("b", "DEMO-1", 3, "2026-11-29T22:28:29+00:00", "2026-11-30T18:20:55+00:00"),
    run("a", "DEMO-1", 3, "2026-11-29T20:30:23+00:00", "2026-11-29T21:44:54+00:00"),
    run("f", "FCAST-2", 1, "2026-11-24T20:39:39+00:00"),
  ];
  const {current, earlier} = currentRuns(runs);
  assert.deepEqual(current.map(r => r.id), ["d", "f"]);
  assert.deepEqual(earlier.get("DEMO-1").map(r => r.id), ["c", "b", "a"]);
  assert.equal(earlier.has("FCAST-2"), false);
});

test("a retry outranks an older run even when the older run moved later", () => {
  const runs = [run("old", "LAB-1", 1, "2026-12-01T00:00:00Z", "2026-12-03T00:00:00Z"),
    run("new", "LAB-1", 2, "2026-12-02T00:00:00Z", "2026-12-02T01:00:00Z")];
  assert.deepEqual(currentRuns(runs).current.map(r => r.id), ["new"]);
});

test("a fresh run replaces the exhausted run it was queued after", () => {
  const runs = [run("exhausted", "DEMO-1", 3, "2026-12-01T00:00:00Z", "2026-12-01T02:00:00Z"),
    run("fresh", "DEMO-1", 1, "2026-12-03T00:00:00Z")];
  const {current, earlier} = currentRuns(runs);
  assert.deepEqual(current.map(r => r.id), ["fresh"]);
  assert.deepEqual(earlier.get("DEMO-1").map(r => r.id), ["exhausted"]);
});

test("a pull request follow-up does not hide the run whose pull request it repairs", () => {
  const parent = {...run("parent", "DEMO-9", 1, "2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z"), stage_id:""};
  const child = {...run("child", "DEMO-9", 1, "2026-12-03T00:00:00Z"), stage_id:"", feedback_parent:"parent"};
  const {current, earlier} = currentRuns([parent, child]);
  assert.deepEqual(current.map(r => r.id).sort(), ["child", "parent"]);
  assert.equal(earlier.size, 0);
  assert.equal(laneOf(child), "DEMO-9 · follow-up of parent");
});

test("a check run on the base branch does not hide the ticket's stopped run", () => {
  const stopped = run("stopped", "DEMO-1", 3, "2026-12-03T21:16:44Z");
  const checks = [{...run("gate-1", "DEMO-1", 1, "2026-12-03T22:00:00Z"), stage_id:"gate"},
    {...run("gate-2", "DEMO-1", 1, "2026-12-03T23:00:00Z"), stage_id:"gate"}];
  const {current, earlier} = currentRuns([stopped, ...checks]);
  assert.deepEqual(current.map(r => r.id).sort(), ["gate-2", "stopped"]);
  assert.deepEqual(earlier.get("DEMO-1 · stage gate").map(r => r.id), ["gate-1"]);
});

test("current runs are ordered by when they last moved", () => {
  const runs = [run("quiet", "A-1", 1, "2026-12-01T00:00:00Z"), run("busy", "B-1", 1, "2026-12-01T00:00:00Z", "2026-12-03T00:00:00Z")];
  assert.deepEqual(currentRuns(runs).current.map(r => r.id), ["busy", "quiet"]);
});

test("tasks group by project, active work first, most recently touched first", () => {
  const issue = (identifier, status, updated_at) => ({identifier, status, updated_at});
  const groups = taskGroups([
    issue("LAB-7", "backlog", "2026-11-29 11:51:53"),
    issue("LAB-36", "todo", "2026-12-03 14:00:08"),
    issue("LAB-9", "active", "2026-11-26 19:03:15"),
    issue("LAB-37", "active", "2026-12-04 00:42:38"),
    issue("DEMO-46", "active", "2026-12-04 02:40:00"),
    issue("DEMO-12", "active", "2026-12-04 01:00:00"),
    issue("DEMO-44", "active", "2026-12-03 20:00:00"),
    issue("DEMO-5", "backlog", "2026-12-02 22:15:46"),
  ]);
  assert.deepEqual(groups.map(g => [g.project, g.active]), [["DEMO", 3], ["LAB", 2]]);
  assert.deepEqual(groups[0].issues.map(i => i.identifier), ["DEMO-46", "DEMO-12", "DEMO-44", "DEMO-5"]);
  assert.deepEqual(groups[1].issues.map(i => i.identifier), ["LAB-37", "LAB-9", "LAB-36", "LAB-7"]);
});

test("a tracker timestamp without an offset reads as UTC", () => {
  assert.equal(stamp("2026-12-04 00:42:38"), Date.parse("2026-12-04T00:42:38Z"));
  assert.equal(stamp("2026-12-03T21:32:07+00:00"), Date.parse("2026-12-03T21:32:07Z"));
  assert.equal(stamp(null), null);
  assert.equal(stamp("not a time"), null);
});

test("ago says how long since something moved, and nothing when that is unknown", () => {
  const now = Date.parse("2026-12-04T03:00:00Z");
  assert.equal(ago("2026-12-04T02:59:30Z", now), "just now");
  assert.equal(ago("2026-12-04T02:55:00Z", now), "5m ago");
  assert.equal(ago("2026-12-03T21:32:07+00:00", now), "5h ago");
  assert.equal(ago("2026-11-29 22:28:29", now), "4d ago");
  assert.equal(ago(undefined, now), null);
});

test("the read line says when the tab read its data and whether it is reading now", () => {
  const now = Date.parse("2026-12-04T03:00:00Z");
  assert.equal(readAt(0, true, now), "Reading…");
  assert.equal(readAt(0, false, now), "Not read yet");
  assert.match(readAt(now - 5000, false, now), /^Read \S+/);
  assert.match(readAt(now - 5000, true, now), /refreshing…$/);
  assert.match(readAt(now - 180000, false, now), /\(3m ago\)$/);
});

test("catalog model helpers derive vendor family from 3-part slugs and put pinned models first", () => {
  assert.equal(slugFamily("openrouter/google/gemini-2.5-pro:nitro"), "google");
  assert.equal(slugFamily("openrouter/anthropic/claude-sonnet-4"), "anthropic");
  assert.equal(slugFamily("openrouter/kimi-k3-fireworks-us"), null);
  assert.equal(slugFamily("openrouter/openai/"), null);
  assert.equal(slugFamily("fireworks-ai/accounts/fireworks/models/kimi"), null);
  assert.equal(MODEL_ID.test("openrouter/google/gemini-2.5-pro:nitro"), true);
  assert.equal(MODEL_ID.test("bad model id"), false);

  const catalog = [
    {id: "openrouter/google/gemini-2.5-pro", label: "Gemini 2.5 Pro"},
    {id: "openrouter/kimi-k3-fireworks-us", label: "Kimi K3 (Fireworks US, ZDR)"},
    {id: "openrouter/anthropic/claude-sonnet-4", label: "Claude Sonnet 4"},
  ];
  const all = filterCatalogModels(["openrouter/kimi-k3-fireworks-us"], catalog, "");
  assert.deepEqual(all.map(m => m.id), [
    "openrouter/kimi-k3-fireworks-us",
    "openrouter/google/gemini-2.5-pro",
    "openrouter/anthropic/claude-sonnet-4",
  ]);
  assert.equal(all[0].label, "Kimi K3 (Fireworks US, ZDR)");
  assert.deepEqual(
    filterCatalogModels(["openrouter/kimi-k3-fireworks-us"], catalog, "gemini").map(m => m.id),
    ["openrouter/google/gemini-2.5-pro"],
  );
});

test("runTone, formatScheduleTime, and isValidScheduleTime classify Ops views accurately", () => {
  assert.equal(runTone("failed"), "danger");
  assert.equal(runTone("interrupted"), "danger");
  assert.equal(runTone("needs_you"), "warning");
  assert.equal(runTone("ready"), "warning");
  assert.equal(runTone("publication_attention"), "warning");
  assert.equal(runTone("pr_open"), "warning");
  assert.equal(runTone("merged"), "success");
  assert.equal(runTone("done"), "success");
  assert.equal(runTone("coding"), "accent");
  assert.equal(runTone("checking"), "accent");
  assert.equal(runTone("reviewing"), "accent");
  assert.equal(runTone("queued"), "muted");
  assert.equal(runTone("cancelled"), "muted");

  assert.equal(formatScheduleTime(9, 0), "09:00");
  assert.equal(formatScheduleTime(17, 5), "17:05");
  assert.equal(formatScheduleTime(23, 59), "23:59");

  assert.equal(isValidScheduleTime("09", "00"), true);
  assert.equal(isValidScheduleTime("0", "5"), true);
  assert.equal(isValidScheduleTime("23", "59"), true);
  assert.equal(isValidScheduleTime("24", "00"), false);
  assert.equal(isValidScheduleTime("09", "60"), false);
  assert.equal(isValidScheduleTime("", "00"), false);
  assert.equal(isValidScheduleTime("-1", "00"), false);
});
