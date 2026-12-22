import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);
const {
  DEFAULT_ORDER_UP_TAB,
  ORDER_UP_TABS,
  buildWorkInMotion,
  findAgentBuilderActivity,
  formatObservedTime,
  orderUpRowLabel,
  parseOrderUpTab,
  resolveOrderUpEntryTab,
  summarizeSidebarTicket,
} = await import("../client/plugin-views.ts");

function sampleBuilder(overrides = {}) {
  return {
    reachable: true,
    errorMessage: null,
    running: 1,
    waiting: 1,
    url: "https://order-up.example.test/builder/",
    coding: 2,
    attention: 0,
    errors: 0,
    gateFull: false,
    gateBlocked: true,
    nextWaitSummary: "12 GiB left — #1 needs whole builder",
    queueOldestMinutes: 6,
    poolGb: 27,
    poolJobs: 24,
    memTotalGb: 31,
    paseoMemoryGb: 1.2,
    paseoMemoryMaxGb: 4,
    agentsMemoryGb: 3.4,
    agentsMemoryMaxGb: 10,
    layout: {
      mode: "shared",
      slots: [
        {
          project: "example/demo",
          lane: "ordinary",
          priority: 50,
          budgetGb: 6,
          jobs: 6,
          title: "integration-tests",
          place: "feat/wal",
          agentId: "agent-slot-1",
          agentProvider: "kitchen-claude",
          agentModel: "claude-sonnet",
          issueRef: "LAB-103",
          signal: "moving",
          attentionReason: null,
          minutes: 4,
          queuedMinutes: 2.5,
          memoryGb: 3.1,
          reason: null,
          displayReason: null,
          queuePosition: null,
          wasRunning: true,
          command: "bash scripts/local-gate.sh",
          caller: "lab-job-demo.service",
          run: "run-103",
          phases: [
            { title: "format", state: "done" },
            { title: "tests", state: "running" },
          ],
        },
        null,
        null,
      ],
      usedGb: 6,
      usedJobs: 6,
      limitGb: 18,
      limitJobs: 18,
    },
    waitingGates: [
      {
        project: "example/order-up",
        lane: "exclusive",
        priority: 50,
        budgetGb: null,
        jobs: null,
        title: "vm-browser",
        place: "feat/ui",
        agentId: "agent-wait-1",
        agentProvider: "kitchen-codex",
        agentModel: null,
        issueRef: "LAB-102",
        signal: "waiting",
        attentionReason: null,
        minutes: 6,
        memoryGb: null,
        reason: "Draining pool",
        displayReason: "Draining pool",
        queuePosition: 1,
        wasRunning: false,
        command: null,
        caller: null,
        run: "run-102",
        phases: [],
      },
    ],
    codingUnits: [
      {
        key: "workstream:LAB-103",
        project: "example/demo",
        issueRef: "LAB-103",
        title: "WAL fix",
        place: "feat/wal",
        signal: "moving",
        attentionReason: null,
        minutes: 2,
        agents: [
          {
            id: "agent-slot-1",
            provider: "kitchen-claude",
            model: "claude",
            role: "implement",
            status: "running",
            requiresAttention: false,
            attentionReason: null,
          },
        ],
        phases: [],
      },
      {
        key: "workstream:LAB-104",
        project: "example/nixos-config",
        issueRef: "LAB-104",
        title: "Check deploy timer",
        place: "fix/timer",
        signal: "decision",
        attentionReason: "Confirm layout",
        minutes: 5,
        agents: [
          {
            id: "agent-bench-only",
            provider: "antigravity",
            model: "gemini-4-neon",
            role: null,
            status: "running",
            requiresAttention: true,
            attentionReason: "Confirm layout",
          },
        ],
        phases: [],
      },
    ],
    recentGates: [],
    repeatFailures: [],
    activeUnits: [],
    staleGates: [],
    witnessAlerts: [],
    ...overrides,
  };
}

test("resolveOrderUpEntryTab always opens Now regardless of attention count", () => {
  assert.equal(DEFAULT_ORDER_UP_TAB, "Now");
  assert.equal(resolveOrderUpEntryTab(0), "Now");
  assert.equal(resolveOrderUpEntryTab(1), "Now");
  assert.equal(resolveOrderUpEntryTab(4), "Now");
});

test("ORDER_UP_TABS exposes Now, Builder, Evals, Health, and Providers and parseOrderUpTab rejects retired tabs", () => {
  assert.deepEqual(ORDER_UP_TABS, ["Now", "Builder", "Evals", "Health", "Providers"]);
  assert.equal(parseOrderUpTab("Now"), "Now");
  assert.equal(parseOrderUpTab("Builder"), "Builder");
  assert.equal(parseOrderUpTab("Evals"), "Evals");
  assert.equal(parseOrderUpTab("Health"), "Health");
  assert.equal(parseOrderUpTab("Providers"), "Providers");
  assert.equal(parseOrderUpTab("Flow"), null);
  assert.equal(parseOrderUpTab("Plan"), null);
  assert.equal(parseOrderUpTab(undefined), null);
});

test("orderUpRowLabel surfaces attention plus live coding/gating pulse without clipping", () => {
  const idle = { coding: 0, gating: 0, queued: 0, blocked: false, exclusive: false };
  assert.equal(orderUpRowLabel(0, null), "order up");
  assert.equal(orderUpRowLabel(0, idle), "order up");
  assert.equal(orderUpRowLabel(0, { ...idle, coding: 3 }), "order up · 3 coding");
  assert.equal(orderUpRowLabel(0, { ...idle, coding: 1, gating: 1 }), "order up · 1 coding · 1 gating");
  assert.equal(orderUpRowLabel(0, { ...idle, gating: 2 }), "order up · 2 gating");
  assert.equal(orderUpRowLabel(0, { ...idle, gating: 1, exclusive: true }), "order up · 1 whole");
  assert.equal(orderUpRowLabel(0, { ...idle, queued: 2, blocked: true }), "order up · ⊘ 2 queued");
  assert.equal(orderUpRowLabel(1, null), "order up · 1 at the pass");
  assert.equal(orderUpRowLabel(1, idle), "order up · 1 at the pass");
  assert.equal(orderUpRowLabel(1, { ...idle, coding: 3 }), "order up · 1 at the pass · 3 coding");
  assert.equal(
    orderUpRowLabel(1, { ...idle, coding: 2, gating: 1 }),
    "order up · 1 at the pass · 2 coding",
  );
  assert.equal(orderUpRowLabel(1, { ...idle, gating: 2 }), "order up · 1 at the pass · 2 gating");
  assert.equal(
    orderUpRowLabel(2, { ...idle, gating: 1, exclusive: true }),
    "order up · 2 at the pass · 1 whole",
  );
});

test("formatObservedTime formats valid ISO timestamps and handles empty or unparseable input", () => {
  assert.equal(formatObservedTime(null), null);
  assert.equal(formatObservedTime("   "), null);
  assert.equal(formatObservedTime("not-a-date"), "not-a-date");
  const formatted = formatObservedTime("2026-12-11T20:28:44+00:00");
  assert.ok(formatted && !formatted.includes("T20:28:44"), `expected formatted time, got ${formatted}`);
});

test("summarizeSidebarTicket prioritizes stopped > decision > moving > waiting > idle", () => {
  const runningAgent = {
    id: "a1",
    provider: "claude",
    status: "running",
    requiresAttention: false,
    attentionReason: null,
    labels: {},
  };
  const attentionAgent = {
    ...runningAgent,
    id: "a2",
    requiresAttention: true,
    attentionReason: "permission",
  };
  const errorAgent = {
    ...runningAgent,
    id: "a3",
    status: "error",
  };

  const sMoving = summarizeSidebarTicket([runningAgent], null);
  assert.equal(sMoving.signal, "moving");
  assert.equal(sMoving.symbol, "▶");

  const sDecision = summarizeSidebarTicket([runningAgent, attentionAgent], null);
  assert.equal(sDecision.signal, "decision");
  assert.equal(sDecision.symbol, "!");

  const sStopped = summarizeSidebarTicket([attentionAgent, errorAgent], null);
  assert.equal(sStopped.signal, "stopped");
  assert.equal(sStopped.symbol, "■");
  assert.ok(sStopped.rank < sDecision.rank && sDecision.rank < sMoving.rank);

  const sIdle = summarizeSidebarTicket([], {
    track: { stage: "pr", index: 4, stages: ["shaping", "coding", "verifying", "review", "pr", "merged"] },
    needsYou: true,
    deployedTo: null,
    prs: ["https://github.com/example/order-up/pull/165"],
    attempt: 1,
    tracked: true,
  });
  assert.equal(sIdle.signal, "decision");
  assert.equal(sIdle.stageLabel, "PR #165");
});

test("findAgentBuilderActivity matches running slot, queued ticket, and exclusive mode", () => {
  const builder = sampleBuilder();

  const running = findAgentBuilderActivity(builder, "agent-slot-1", null, null);
  assert.equal(running?.kind, "running");
  assert.equal(running?.slotLabel, "Slot 1");
  assert.equal(running?.exclusive, false);

  const queuedByRun = findAgentBuilderActivity(builder, "unrelated", null, "run-102");
  assert.equal(queuedByRun?.kind, "queued");
  assert.equal(queuedByRun?.position, 1);
  assert.equal(queuedByRun?.blocked, true);

  assert.equal(findAgentBuilderActivity(builder, "agent-bench-only", "LAB-104", null), null);
});

test("buildWorkInMotion deduplicates dual-station work units and keeps tap-to-open agent IDs", () => {
  const rows = buildWorkInMotion(sampleBuilder());
  assert.equal(rows.length, 3);
  // Row 0: LAB-103 running in Slot 1 AND on coding bench
  assert.equal(rows[0].issueRef, "LAB-103");
  assert.equal(rows[0].place, "feat/wal");
  assert.equal(rows[0].inCoding, true);
  assert.equal(rows[0].codingMinutes, 2);
  assert.equal(rows[0].queueMinutes, 2.5);
  assert.equal(rows[0].gateLabel, "Slot 1");
  assert.equal(rows[0].gateMinutes, 4);
  assert.equal(rows[0].agentId, "agent-slot-1");
  assert.equal(rows[0].phases.length, 2);
  // Row 1: LAB-102 queued #1 exclusive & blocked
  assert.equal(rows[1].issueRef, "LAB-102");
  assert.equal(rows[1].queuePosition, 1);
  assert.equal(rows[1].queueMinutes, 6);
  assert.equal(rows[1].queueBlocked, true);
  assert.equal(rows[1].exclusive, true);
  // Row 2: LAB-104 bench-only with decision lamp
  assert.equal(rows[2].issueRef, "LAB-104");
  assert.equal(rows[2].place, "fix/timer");
  assert.equal(rows[2].inCoding, true);
  assert.equal(rows[2].codingMinutes, 5);
  assert.equal(rows[2].gateLabel, null);
  assert.equal(rows[2].agentId, "agent-bench-only");
  assert.equal(rows[2].refiredFromGate, false);
});

test("buildWorkInMotion marks active work as refired when its latest matching gate failed", () => {
  const failedFirst = sampleBuilder({
    recentGates: [
      {
        project: "example/nixos-config",
        title: "nix flake check",
        outcome: "exit 1",
        ok: false,
        ranMinutes: 2,
        agoMinutes: 4,
        lane: "ordinary",
        agentId: "agent-bench-only",
      },
      {
        project: "example/demo",
        title: "local-gate",
        outcome: "exit 0",
        ok: true,
        ranMinutes: 3,
        agoMinutes: 1,
        lane: "ordinary",
        agentId: "agent-slot-1",
      },
    ],
  });
  const rows = buildWorkInMotion(failedFirst);
  const nixosRow = rows.find((r) => r.issueRef === "LAB-104");
  assert.equal(nixosRow?.refiredFromGate, true);
  assert.equal(nixosRow?.lastFailedGateOutcome, "exit 1");

  const demoRow = rows.find((r) => r.issueRef === "LAB-103");
  assert.equal(demoRow?.refiredFromGate, false);

  // A newer failure from another agent in the same project must not override this agent's own passing gate.
  const sameProjectOtherAgent = sampleBuilder({
    recentGates: [
      {
        project: "example/demo",
        title: "other-agent-gate",
        outcome: "exit 1",
        ok: false,
        ranMinutes: 1,
        agoMinutes: 0.5,
        lane: "ordinary",
        agentId: "agent-unrelated",
      },
      {
        project: "example/demo",
        title: "local-gate",
        outcome: "exit 0",
        ok: true,
        ranMinutes: 3,
        agoMinutes: 2,
        lane: "ordinary",
        agentId: "agent-slot-1",
      },
    ],
  });
  const isolatedRows = buildWorkInMotion(sameProjectOtherAgent);
  assert.equal(isolatedRows.find((r) => r.issueRef === "LAB-103")?.refiredFromGate, false);
  assert.equal(isolatedRows.find((r) => r.issueRef === "LAB-103")?.provider, "kitchen-claude");
  assert.equal(isolatedRows.find((r) => r.issueRef === "LAB-103")?.model, "claude-sonnet");
  assert.equal(isolatedRows.find((r) => r.issueRef === "LAB-104")?.provider, "antigravity");
  assert.equal(isolatedRows.find((r) => r.issueRef === "LAB-104")?.model, "gemini-4-neon");
});

test("managed totals separate decisions and PRs from execution, including older hosts and bounded pages", async () => {
  const {managedRunActivity} = await import("../client/plugin-views.ts");
  const runs = ["ready", "pr_open", "publication_attention", "coding", "merged"].map(stage => ({
    stage, active:stage !== "merged",
  }));
  const old = managedRunActivity({runs, active_runs:4});
  assert.deepEqual(old.active, [runs[3]]);
  assert.deepEqual(old.awaiting, [runs[1]]);
  assert.equal(old.activeCount, 1);
  const page = managedRunActivity({runs, active_runs:30, open_pr_runs:7});
  assert.equal(page.activeCount, 30);
  assert.equal(page.awaitingCount, 7);
});
