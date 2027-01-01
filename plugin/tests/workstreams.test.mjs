import assert from "node:assert/strict";
import test from "node:test";
import { orderUpWorkstream } from "../shared/workstreams.ts";

test("attempt history accepts tracker and direct order references only", () => {
  for (const issueRef of ["DEMO-1", "B2B-123", "PA-abcdef12", "PA-0f3dcbaa", "SKILLS-89c36843"]) {
    assert.equal(orderUpWorkstream.input.safeParse({ issueRef }).success, true, issueRef);
  }
  for (const issueRef of ["PA-abcd", "PA-abcdef123", "PA-zzzzzzzz", "DEMO-abcdef12", "PA-abcd/123", "SKILLS-abcdef1", "SKILLS-abcde123/", "SKILLS-ABCDEF12"]) {
    assert.equal(orderUpWorkstream.input.safeParse({ issueRef }).success, false, issueRef);
  }
});

// The plugin parses workstream board and history documents with shared/workstreams.ts.
const STAGES = ["shaping", "coding", "verifying", "review", "pr", "merged", "live"];
const ACTIONS = ["retry", "queue", "publish", "decide", "open"];

const string = (value) => typeof value === "string";
const nullable = (check) => (value) => value === null || check(value);
const list = (check) => (value) => Array.isArray(value) && value.every(check);
const whole = (value) => Number.isInteger(value);

const WORKSTREAM = {
  issueRef: nullable(string),
  issueId: nullable(whole),
  title: string,
  status: nullable(string),
  stage: string,
  needsYou: (value) => typeof value === "boolean",
  runId: nullable(string),
  attempt: nullable(whole),
  deployedTo: nullable(string),
  prs: list(string),
  tracked: (value) => typeof value === "boolean",
  track: (value) => string(value.stage) && whole(value.index) && list(string)(value.stages),
};
const PROJECT = {
  key: string,
  label: string,
  repositories: list(string),
  workstreams: list((row) => fits(row, WORKSTREAM)),
  needsYouCount: whole,
};
const ATTENTION = {
  key: string,
  issueRef: nullable(string),
  title: string,
  reason: string,
  owner: string,
  action: (value) => ACTIONS.includes(value),
};
const BOARD = {
  projects: list((card) => fits(card, PROJECT)),
  unfiled: list((row) => fits(row, WORKSTREAM)),
  needsYou: list((item) => fits(item, ATTENTION)),
  needsYouCount: whole,
  observed: nullable(string),
  pending: (value) => typeof value === "boolean",
};

function fits(value, contract) {
  for (const [field, check] of Object.entries(contract)) {
    assert.ok(field in value, "missing " + field + " in " + JSON.stringify(value).slice(0, 120));
    assert.ok(check(value[field]), field + " was " + JSON.stringify(value[field]));
  }
  return true;
}

const row = {
  issueRef: "DEMO-1",
  issueId: 41,
  title: "Document the preflight",
  status: "active",
  stage: "coding",
  track: { stage: "coding", index: 1, stages: STAGES },
  needsYou: true,
  runId: "run-1",
  attempt: 3,
  deployedTo: null,
  prs: [],
  tracked: true,
};
const document = {
  projects: [
    {
      key: "DEMO",
      label: "Demo",
      repositories: ["example/demo"],
      workstreams: [row],
      needsYouCount: 1,
    },
  ],
  unfiled: [],
  needsYou: [
    {
      key: "run:run-1",
      issueRef: "DEMO-1",
      issueId: 41,
      title: "DEMO-1",
      reason: "Patch collection failed",
      owner: "operator",
      action: "retry",
      runId: "run-1",
      attempt: 3,
      stage: "needs_you",
    },
  ],
  needsYouCount: 1,
  observed: "2026-11-30T12:00:00+00:00",
  pending: false,
};

test("a board the controller built reads as one project, one row and one call to make", () => {
  fits(document, BOARD);
  assert.equal(document.projects[0].workstreams[0].track.stage, "coding");
  assert.equal(document.needsYou[0].action, "retry");
});

test("a row carries the position of its own track, so a screen cannot invent one", () => {
  const { track, stage } = document.projects[0].workstreams[0];
  assert.equal(track.stages[track.index], track.stage);
  assert.equal(stage, track.stage, "reading one field must answer where the work is");
  assert.deepEqual(track.stages, STAGES);
});

test("a board missing what a row needs is refused rather than shown", () => {
  assert.throws(() => fits({ ...document, projects: [{ key: "DEMO" }] }, BOARD), /missing label/);
  assert.throws(() => fits({ ...document, needsYouCount: "one" }, BOARD), /needsYouCount/);
  assert.throws(
    () => fits({ ...document, needsYou: [{ ...document.needsYou[0], action: "delete" }] }, BOARD),
    /action/,
  );
  fits({ ...document, needsYou: [{ ...document.needsYou[0], action: "queue", attempts: 3 }] }, BOARD);
});

test("work the tracker has closed and work with no issue are both still answers", () => {
  fits(
    {
      ...document,
      projects: [
        {
          ...document.projects[0],
          workstreams: [
            {
              ...row,
              status: null,
              tracked: false,
              deployedTo: "production",
              stage: "live",
              track: { stage: "live", index: 6, stages: STAGES },
            },
          ],
        },
      ],
      unfiled: [
        {
          ...row,
          issueRef: null,
          issueId: null,
          runId: null,
          attempt: null,
          needsYou: false,
          tracked: false,
        },
      ],
    },
    BOARD,
  );
});

const STEP = { stage: string, at: nullable(string) };
const ATTEMPT = {
  runId: string,
  attempt: whole,
  current: (v) => typeof v === "boolean",
  stage: string,
  outcome: string,
  summary: string,
  head: nullable(string),
  pr: nullable(string),
  started: nullable(string),
  updated: nullable(string),
  steps: list((s) => fits(s, STEP)),
};
const HISTORY = {
  issueRef: string,
  attempts: list((a) => fits(a, ATTEMPT)),
  live: list(string),
  prs: list(string),
  runIds: list(string),
  observed: string,
};

const attempt = {
  runId: "run-1",
  attempt: 3,
  current: true,
  stage: "verifying",
  outcome: "needs_you",
  summary: "Verification stage local-gate failed.",
  head: "a".repeat(40),
  pr: null,
  started: "2026-11-30T19:56:02+00:00",
  updated: "2026-11-30T19:59:13+00:00",
  steps: [
    { stage: "queued", at: null },
    { stage: "coding", at: "2026-11-30T19:56:12+00:00" },
  ],
};

test("a workstream's history reads as attempts, each with what it did", () => {
  fits(
    {
      issueRef: "DEMO-1",
      attempts: [attempt],
      live: ["production"],
      prs: [],
      runIds: ["run-1"],
      observed: "2026-11-30T20:00:00+00:00",
    },
    HISTORY,
  );
});

test("a step order up did not stamp is still a step", () => {
  fits({ ...attempt, steps: [{ stage: "queued", at: null }] }, ATTEMPT);
  assert.throws(
    () => fits({ ...attempt, steps: [{ stage: null, at: null }] }, ATTEMPT),
    /stage/,
  );
});
