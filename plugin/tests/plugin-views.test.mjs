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
const { sidebarRowCounts } = await import("../client/focus.ts");
const { builderPulse } = await import("../shared/builder-board.ts");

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

test("orderUpRowLabel surfaces attention first, then pipeline stages and non-coding work", () => {
  const idle = { coding: 0, gating: 0, queued: 0, blocked: false, exclusive: false };
  assert.equal(orderUpRowLabel(null, null, "work"), "order up · work · attention count unavailable");
  assert.equal(orderUpRowLabel(0, null), "order up");
  assert.equal(orderUpRowLabel(0, idle), "order up");
  assert.equal(orderUpRowLabel(0, { ...idle, coding: 3 }), "order up · 3 working");
  assert.equal(orderUpRowLabel(0, { ...idle, coding: 1, gating: 1 }), "order up · 1 working · 1 gating");
  assert.equal(
    orderUpRowLabel(0, { ...idle, coding: 3, queued: 2, gating: 1 }, null, { ready: 4 }),
    "order up · 3 working · 2 queued · 1 gating · 4 ready",
  );
  assert.equal(orderUpRowLabel(0, { ...idle, gating: 2 }), "order up · 2 gating");
  assert.equal(orderUpRowLabel(0, { ...idle, gating: 1, exclusive: true }), "order up · 1 whole");
  assert.equal(orderUpRowLabel(0, { ...idle, queued: 2, blocked: true }), "order up · ⊘ 2 queued");
  assert.equal(orderUpRowLabel(1, null), "order up · 1 needs attention");
  assert.equal(orderUpRowLabel(1, idle), "order up · 1 needs attention");
  assert.equal(orderUpRowLabel(1, { ...idle, coding: 3 }), "order up · 1 needs attention · 3 working");
  assert.equal(
    orderUpRowLabel(1, { ...idle, coding: 2, queued: 1, gating: 1 }, null, { ready: 3 }),
    "order up · 1 needs attention · 2 working · 1 queued · 1 gating · 3 ready",
  );
  assert.equal(orderUpRowLabel(1, { ...idle, gating: 2 }), "order up · 1 needs attention · 2 gating");
  assert.equal(
    orderUpRowLabel(2, { ...idle, queued: 3, blocked: true, gating: 1, exclusive: true }),
    "order up · 2 need attention · ⊘ 3 queued · 1 whole",
  );
  // Explicit deduplicated working counts render cleanly alongside pulse gating/queued.
  assert.equal(
    orderUpRowLabel(0, null, "lab", { working: 2, ready: 1 }),
    "order up · lab · 2 working · 1 ready",
  );
  assert.equal(
    orderUpRowLabel(1, { ...idle, gating: 1 }, "lab", { working: 1, ready: 1 }),
    "order up · lab · 1 needs attention · 1 working · 1 gating · 1 ready",
  );
  assert.equal(
    orderUpRowLabel(0, { ...idle, gating: 1 }, null, { working: 0 }),
    "order up · 1 gating",
  );
});

test("sidebarRowCounts + orderUpRowLabel deduplicate overlapping work by identity across builder and live agents", () => {
  const NOW = Date.parse("2026-12-29T16:00:00Z");
  const viewer = { state: null, marks: new Map() };
  const makeAgent = (id, overrides = {}) => ({
    id,
    workspaceId: `ws-${id}`,
    provider: "codex",
    model: "gpt-5.4",
    status: "running",
    requiresAttention: false,
    attentionReason: null,
    backgroundWorkCount: 0,
    title: `Thread ${id}`,
    cwd: "/repo/app",
    lastActivityAt: new Date(NOW - 60_000).toISOString(),
    runId: null,
    issueRef: null,
    projectLabel: null,
    orderUpTitle: null,
    isRunWorker: false,
    ...overrides,
  });
  const baseBuilder = (overrides = {}) => ({
    ...sampleBuilder(),
    running: 0,
    waiting: 0,
    coding: 0,
    attention: 0,
    errors: 0,
    gateBlocked: false,
    layout: { mode: "shared", slots: [], usedGb: 0, usedJobs: 0, limitGb: 24, limitJobs: 12 },
    waitingGates: [],
    staleGates: [],
    activeUnits: [],
    codingUnits: [],
    recentGates: [],
    repeatFailures: [],
    witnessAlerts: [],
    ...overrides,
  });
  const renderSidebar = (builder, agents, hostAlias = "lab") => {
    const input = { projects: [], workspaces: [], board: null, builder, agents, nowMs: NOW };
    const counts = sidebarRowCounts(input, viewer);
    return {
      counts,
      label: orderUpRowLabel(counts.attention, builderPulse(builder), hostAlias, {
        working: counts.working,
        ready: counts.updates,
      }),
    };
  };

  // 1. Attention A (agent needing permission on Gate A) + unrelated working one-off B:
  // Gate A is consumed into attention (absent from Now.running), so B must stay visible.
  const caseAttentionPlusOneOff = renderSidebar(
    baseBuilder({
      running: 1,
      coding: 0,
      activeUnits: [
        {
          key: "workstream:APP-1",
          agentIds: ["agent-a"],
          project: "tee8z/app",
          issueRef: "APP-1",
          title: "Fix deploy",
          station: "verifying",
          signal: "decision",
          attentionReason: "permission",
          gateLane: "ordinary",
          queuePosition: null,
          waitReason: null,
          minutes: 3,
        },
      ],
    }),
    [
      makeAgent("agent-a", { requiresAttention: true, attentionReason: "permission", issueRef: "APP-1" }),
      makeAgent("agent-b", { status: "idle", backgroundWorkCount: 1, title: "One-off research" }),
    ],
  );
  assert.equal(caseAttentionPlusOneOff.counts.working, 1);
  assert.equal(
    caseAttentionPlusOneOff.label,
    "order up · lab · 1 needs attention · 1 working · 1 gating",
  );

  // 2. Matching gate-only (Agent A running Gate A, coding=0, gating=1): never double-count as working.
  const caseGateOnly = renderSidebar(
    baseBuilder({
      running: 1,
      coding: 0,
      activeUnits: [
        {
          key: "workstream:APP-2",
          agentIds: ["agent-a"],
          project: "tee8z/app",
          issueRef: "APP-2",
          title: "Run tests",
          station: "verifying",
          signal: "moving",
          attentionReason: null,
          gateLane: "ordinary",
          queuePosition: null,
          waitReason: null,
          minutes: 2,
        },
      ],
    }),
    [makeAgent("agent-a", { status: "running", issueRef: "APP-2" })],
  );
  assert.equal(caseGateOnly.counts.working, 0);
  assert.equal(caseGateOnly.label, "order up · lab · 1 gating");

  // 3. Mixed coding + independent one-off: C1 & C2 share workstream APP-3 (deduped to 1),
  // while unrelated one-off B adds +1 so total working is 2.
  const caseMixedCodingAndOneOff = renderSidebar(
    baseBuilder({
      coding: 1,
      codingUnits: [
        {
          key: "workstream:APP-3",
          project: "tee8z/app",
          issueRef: "APP-3",
          title: "Implement feature",
          place: "app",
          signal: "moving",
          attentionReason: null,
          minutes: 5,
          agents: [
            { id: "coder-1", provider: "codex", model: "gpt-5.4", role: "coder", status: "running", requiresAttention: false, attentionReason: null },
          ],
          phases: [],
        },
      ],
    }),
    [
      makeAgent("coder-1", { issueRef: "APP-3", runId: "run-3", isRunWorker: true }),
      makeAgent("coder-2", { issueRef: "APP-3", runId: "run-3", isRunWorker: true }),
      makeAgent("one-off-b", { status: "idle", backgroundWorkCount: 1, title: "Docs Q&A" }),
    ],
  );
  assert.equal(caseMixedCodingAndOneOff.counts.working, 2);
  assert.equal(caseMixedCodingAndOneOff.label, "order up · lab · 2 working");

  // 4. Queued-only (coding=0, waiting=2, gating=0): queued agents do not inflate working.
  const caseQueuedOnly = renderSidebar(
    baseBuilder({
      waiting: 2,
      gateBlocked: true,
      activeUnits: [
        {
          key: "workstream:APP-4",
          agentIds: ["queued-1"],
          project: "tee8z/app",
          issueRef: "APP-4",
          title: "Queued check 1",
          station: "queued",
          signal: "waiting",
          attentionReason: null,
          gateLane: "ordinary",
          queuePosition: 1,
          waitReason: "Waiting for memory",
          minutes: 4,
        },
      ],
    }),
    [makeAgent("queued-1", { status: "running", issueRef: "APP-4" })],
  );
  assert.equal(caseQueuedOnly.counts.working, 0);
  assert.equal(caseQueuedOnly.label, "order up · lab · ⊘ 2 queued");

  // 5. Builder unreachable: one-off working and ready threads still surface accurately.
  const caseNoBuilder = renderSidebar(
    null,
    [
      makeAgent("one-off-1", { status: "running" }),
      makeAgent("one-off-2", { status: "idle", backgroundWorkCount: 1 }),
      makeAgent("one-off-done", { status: "idle", requiresAttention: true, attentionReason: "finished" }),
    ],
  );
  assert.equal(caseNoBuilder.counts.working, 2);
  assert.equal(caseNoBuilder.counts.updates, 1);
  assert.equal(caseNoBuilder.label, "order up · lab · 2 working · 1 ready");

  // 6. Partially truncated codingUnits: coding=2 with 1 known unit (A) plus live A/B/C
  // preserves A's known coverage and reconciles unidentified bench (1) against B/C (2) -> 3 working.
  const caseTruncated = renderSidebar(
    baseBuilder({
      coding: 2,
      codingUnits: [
        {
          key: "agent:agent-a",
          project: null,
          issueRef: null,
          title: "Thread A",
          place: "app",
          signal: "moving",
          attentionReason: null,
          minutes: 3,
          agents: [
            { id: "agent-a", provider: "codex", model: "gpt-5.4", role: null, status: "running", requiresAttention: false, attentionReason: null },
          ],
          phases: [],
        },
      ],
    }),
    [makeAgent("agent-a"), makeAgent("agent-b"), makeAgent("agent-c")],
  );
  assert.equal(caseTruncated.counts.working, 3);
  assert.equal(caseTruncated.label, "order up · lab · 3 working");

  // 7. Held dual-station coding bench unit with running companion on a gated workstream:
  // gate driver G verifies, companion C1 needs permission, running companion C2 stays visible as working.
  const caseHeldCompanionOnGatedWorkstream = renderSidebar(
    baseBuilder({
      running: 1,
      coding: 1,
      activeUnits: [
        {
          key: "workstream:APP-5",
          agentIds: ["gate-g", "comp-c1", "comp-c2"],
          project: "tee8z/app",
          issueRef: "APP-5",
          title: "Dual-station run",
          station: "verifying",
          signal: "decision",
          attentionReason: "permission",
          gateLane: "ordinary",
          queuePosition: null,
          waitReason: null,
          minutes: 4,
        },
      ],
      codingUnits: [
        {
          key: "workstream:APP-5:bench",
          project: "tee8z/app",
          issueRef: "APP-5",
          title: "Dual-station run",
          place: "app",
          signal: "decision",
          attentionReason: "permission",
          minutes: 2,
          agents: [
            { id: "comp-c1", provider: "codex", model: "gpt-5.4", role: "coder", status: "running", requiresAttention: true, attentionReason: "permission" },
            { id: "comp-c2", provider: "claude", model: "claude-opus-5", role: "helper", status: "running", requiresAttention: false, attentionReason: null },
          ],
          phases: [],
        },
      ],
    }),
    [
      makeAgent("gate-g", { status: "running", issueRef: "APP-5", runId: "run-5", isRunWorker: true }),
      makeAgent("comp-c1", { status: "running", requiresAttention: true, attentionReason: "permission", issueRef: "APP-5", runId: "run-5" }),
      makeAgent("comp-c2", { status: "running", issueRef: "APP-5", runId: "run-5" }),
    ],
  );
  assert.equal(caseHeldCompanionOnGatedWorkstream.counts.attention, 1);
  assert.equal(caseHeldCompanionOnGatedWorkstream.counts.working, 1);
  assert.equal(
    caseHeldCompanionOnGatedWorkstream.label,
    "order up · lab · 1 needs attention · 1 working · 1 gating",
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

test("completed reviews stay idle unless a thread is active or needs attention", () => {
  const row = {
    track: { stage: "review", index: 3, stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"] },
    status: "done", needsYou: false, deployedTo: null, prs: [], attempt: 1, tracked: true,
  };
  const completed = summarizeSidebarTicket([], row);
  assert.equal(completed.stageLabel, "Review complete");
  assert.equal(completed.signal, "idle");
  assert.equal(summarizeSidebarTicket([], { ...row, status: "active" }).signal, "moving");
  assert.equal(summarizeSidebarTicket([], { ...row, needsYou: true }).signal, "decision");
  const agent = { id: "a", status: "running", requiresAttention: false, labels: {} };
  assert.equal(summarizeSidebarTicket([agent], row).signal, "moving");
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
