import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);
const {
  activeBuilderAgentIds,
  buildAndonBoard,
  computeVerificationConfidence,
  decodeAgents,
  decodeProjects,
  decodeWorkspaces,
  encodeAgentGroup,
  encodeProjectGroup,
  encodeWorkspaceGroup,
  formatAge,
  formatMinutes,
  isAgentWaitingOnOwner,
  liveBoardData,
  sidebarAttentionCount,
} = await import("../client/andon-view.ts");

const NOW = Date.parse("2026-12-10T15:00:00Z");

const project = (id, displayName, rootPath = `/home/operator/Projects/${displayName}`) => ({
  id,
  displayName,
  rootPath,
});

const workspace = (id, projectId, projectDisplayName, extra = {}) => ({
  id,
  projectId,
  projectDisplayName,
  directory: `/home/operator/Projects/${projectDisplayName}`,
  name: id,
  title: null,
  branch: "main",
  indicator: "done",
  ...extra,
});

const agent = (id, workspaceId, extra = {}) => ({
  id,
  workspaceId,
  provider: "antigravity",
  model: "gemini-4-neon",
  status: "idle",
  requiresAttention: false,
  attentionReason: null,
  backgroundWorkCount: 0,
  title: "Work item",
  cwd: "/home/operator/Projects/orderup",
  lastActivityAt: "2026-12-10T14:58:00Z",
  runId: null,
  issueRef: null,
  projectLabel: null,
  orderUpTitle: null,
  isRunWorker: false,
  ...extra,
});

const builder = (extra = {}) => ({
  reachable: true,
  running: 0,
  waiting: 0,
  url: "https://order-up.example.test/builder/",
  coding: 0,
  attention: 0,
  errors: 0,
  gateFull: false,
  gateBlocked: false,
  nextWaitSummary: null,
  queueOldestMinutes: null,
  activeUnits: [],
  staleGates: [],
  witnessAlerts: [],
  ...extra,
});

test("finished agents waiting on active verifying/queued builder gates are routed to In flight, not Needs you", () => {
  const b = builder({
    running: 1,
    waiting: 2,
    activeUnits: [
      {
        key: "agent:a-verifying",
        agentIds: ["a-verifying"],
        project: "example/coordinator",
        title: "Verify coordinator",
        place: "feat/admin",
        station: "verifying",
        signal: "moving",
        gateLane: "ordinary",
        queuePosition: null,
        waitReason: null,
        minutes: 3,
        issueRef: null,
      },
      {
        key: "agent:a-queued",
        agentIds: ["a-queued"],
        project: "example/widget",
        title: "Check widget",
        place: "main",
        station: "queued",
        signal: "waiting",
        gateLane: "ordinary",
        queuePosition: 2,
        waitReason: "An older gate request is waiting for capacity",
        minutes: 11,
        issueRef: null,
      },
      {
        key: "agent:a-perm",
        agentIds: ["a-perm"],
        project: "example/syncapp",
        title: "Needs tool approval",
        place: "main",
        station: "queued",
        signal: "decision",
        gateLane: "ordinary",
        queuePosition: 3,
        waitReason: "Waiting",
        minutes: 5,
        issueRef: null,
      },
    ],
  });

  const activeSet = activeBuilderAgentIds(b);
  assert.equal(activeSet.has("a-verifying"), true);
  assert.equal(activeSet.has("a-queued"), true);

  const aVerifying = agent("a-verifying", "ws-1", {
    requiresAttention: true,
    attentionReason: "finished",
  });
  const aQueued = agent("a-queued", "ws-2", {
    requiresAttention: true,
    attentionReason: "finished",
  });
  const aPerm = agent("a-perm", "ws-3", {
    requiresAttention: true,
    attentionReason: "permission",
  });
  const aRealReply = agent("a-reply", "ws-4", {
    requiresAttention: true,
    attentionReason: "finished",
  });

  assert.equal(isAgentWaitingOnOwner(aVerifying, activeSet), false);
  assert.equal(isAgentWaitingOnOwner(aQueued, activeSet), false);
  assert.equal(isAgentWaitingOnOwner(aPerm, activeSet), true);
  assert.equal(isAgentWaitingOnOwner(aRealReply, activeSet), true);

  const model = buildAndonBoard({
    projects: [
      project("p1", "example"),
      project("p2", "widget"),
      project("p3", "syncapp"),
      project("p4", "demo"),
    ],
    workspaces: [
      workspace("ws-1", "p1", "example", { title: "Add coordinator admin data screens" }),
      workspace("ws-2", "p2", "widget", { title: "Update widget crate" }),
      workspace("ws-3", "p3", "syncapp", { title: "Switch syncapp to sole-writer" }),
      workspace("ws-4", "p4", "demo", { title: "Verify sole-writer migration in Demo" }),
    ],
    agents: [aVerifying, aQueued, aPerm, aRealReply],
    board: null,
    builder: b,
    nowMs: NOW,
  });

  assert.deepEqual(
    model.attention.map((c) => [c.agentId, c.badgeLabel, c.projectLabel]),
    [
      ["a-perm", "PERMISSION", "syncapp"],
      ["a-reply", "FINISHED", "demo"],
    ],
  );
  assert.deepEqual(
    model.inFlight.map((r) => [r.agentId, r.statusLabel, r.signal]),
    [
      ["a-verifying", "Verifying", "moving"],
      ["a-queued", "Queued #2", "waiting"],
    ],
  );
  assert.equal(
    sidebarAttentionCount({
      board: null,
      builder: b,
      agents: [aVerifying, aQueued, aPerm, aRealReply],
    }),
    model.needsYouCount,
  );
});

test("pull queue orders live error -> permission -> stopped kitchen run / stale gate -> ready PR -> reply", () => {
  const board = {
    projects: [
      {
        key: "DEMO",
        label: "Demo",
        repositories: ["example/demo"],
        workstreams: [
          {
            issueRef: "DEMO-1",
            issueId: 8,
            title: "Document builder reservation preflight",
            status: "active",
            stage: "verifying",
            track: { stage: "verifying", index: 2, stages: ["shaping", "coding", "verifying"] },
            needsYou: true,
            runId: "run-1",
            attempt: 1,
            deployedTo: null,
            movedAt: "2026-12-04T18:09:57Z",
            prs: [],
            tracked: true,
            laneRuns: [],
          },
        ],
        needsYouCount: 1,
      },
    ],
    unfiled: [],
    needsYou: [
      {
        key: "run:run-1",
        issueRef: "DEMO-1",
        issueId: 8,
        title: "Document builder reservation preflight",
        reason: "Verification stage gate failed.",
        owner: "operator",
        action: "retry",
        runId: "run-1",
        attempt: 1,
        attempts: 3,
        stage: "needs_you",
        movedAt: "2026-12-04T18:09:57Z",
      },
      {
        key: "run:run-2",
        issueRef: "DEMO-2",
        issueId: 9,
        title: "Publish ready PR",
        reason: "Checks and review passed.",
        owner: "operator",
        action: "publish",
        runId: "run-2",
        attempt: 1,
        attempts: 3,
        stage: "ready",
        movedAt: "2026-12-10T14:30:00Z",
      },
    ],
    needsYouCount: 2,
    observed: "2026-12-10T14:59:00Z",
    pending: false,
  };

  const b = builder({
    staleGates: [
      {
        project: "example/nixos-config",
        title: "Stale gate run",
        place: "master",
        agentId: null,
        minutes: 20,
        owner: "lab-job-stale.service",
      },
    ],
  });

  const agents = [
    agent("a-reply-old", "ws-orderup", {
      requiresAttention: true,
      attentionReason: "finished",
      lastActivityAt: "2026-12-10T13:00:00Z",
      title: "Older finished thread",
    }),
    agent("a-reply-new", "ws-orderup", {
      requiresAttention: true,
      attentionReason: "finished",
      lastActivityAt: "2026-12-10T14:58:00Z",
      title: "Recent finished thread",
    }),
    agent("a-err", "ws-fcast", {
      status: "error",
      requiresAttention: true,
      attentionReason: "error",
      lastActivityAt: "2026-12-10T14:55:00Z",
    }),
    agent("a-perm", "ws-fcast", {
      status: "idle",
      requiresAttention: true,
      attentionReason: "permission",
      lastActivityAt: "2026-12-10T14:59:00Z",
    }),
    // Linked to run-1: attaches to run-1 card instead of producing a duplicate attention card.
    agent("a-linked", "ws-demo", {
      requiresAttention: true,
      attentionReason: "finished",
      runId: "run-1",
      issueRef: "DEMO-1",
    }),
  ];

  const model = buildAndonBoard({
    projects: [
      project("p-demo", "demo"),
      project("p-fcast", "suite"),
      project("p-orderup", "orderup"),
      project("p-inv", "investigation"),
    ],
    workspaces: [
      workspace("ws-demo", "p-demo", "demo", { title: "Demo work" }),
      workspace("ws-fcast", "p-fcast", "suite", { title: "Oracle migration" }),
      workspace("ws-orderup", "p-orderup", "orderup", { title: "Order up plugin" }),
    ],
    agents,
    board,
    builder: b,
    nowMs: NOW,
  });

  assert.deepEqual(
    model.attention.map((c) => [c.key, c.signal, c.badgeLabel, c.projectLabel]),
    [
      ["agent:a-err", "stopped", "STOPPED", "suite"],
      ["agent:a-perm", "decision", "PERMISSION", "suite"],
      ["stale:lab-job-stale.service:Stale gate run", "stopped", "STALE GATE", "nixos-config"],
      ["run:run:run-1", "stopped", "STOPPED", "demo"],
      ["run:run:run-2", "decision", "READY FOR PR", "demo"],
      ["agent:a-reply-new", "decision", "FINISHED", "orderup"],
      ["agent:a-reply-old", "decision", "FINISHED", "orderup"],
    ],
  );
  // DEMO-1 unified with Paseo project "demo" and carried the linked agent ID without duplication.
  const demoCard = model.attention.find((c) => c.issueRef === "DEMO-1");
  assert.equal(demoCard.projectKey, "demo");
  assert.equal(demoCard.agentId, "a-linked");
  assert.equal(demoCard.hasHistory, true);
  assert.equal(demoCard.subtitle, "attempt 1 of 3");
  assert.equal(demoCard.confidence, null);

  // Multi-agent workspace exposes each agent's distinct title as subtitle.
  const recentOrderup = model.attention.find((c) => c.agentId === "a-reply-new");
  assert.equal(recentOrderup.title, "Order up plugin");
  assert.equal(recentOrderup.subtitle, "Recent finished thread");
  assert.equal(recentOrderup.reason, "Review the latest response");

  // Keep all three diagnostics accessible without counting them as decisions.
  assert.deepEqual(model.attention.filter(c => c.section === "stopped").map(c => c.key),
    ["agent:a-err", "stale:lab-job-stale.service:Stale gate run", "run:run:run-1"]);
  assert.deepEqual(
    model.activeProjects.map((p) => [p.label, p.signal, p.stoppedCount, p.decisionCount]),
    [
      ["demo", "decision", 0, 1],
      ["suite", "decision", 0, 1],
    ],
  );
  assert.deepEqual(
    model.clearProjects.map((p) => [p.label, p.signal]),
    [["investigation", "idle"], ["nixos-config", "idle"], ["orderup", "idle"]],
  );
  assert.equal(model.overallSignal, "decision");
  assert.equal(sidebarAttentionCount({ board, builder: b, agents }), model.needsYouCount);
});

test("pending controller board never hides live Paseo agents needing attention", () => {
  const pendingBoard = {
    projects: [],
    unfiled: [],
    needsYou: [],
    needsYouCount: 0,
    observed: null,
    pending: true,
  };
  const a1 = agent("a-1", "ws-1", { requiresAttention: true, attentionReason: "finished" });
  const a2 = agent("a-2", "ws-1", { status: "running", requiresAttention: false });

  const model = buildAndonBoard({
    projects: [project("p1", "demo")],
    workspaces: [workspace("ws-1", "p1", "demo", { title: "Verify migration" })],
    agents: [a1, a2],
    board: pendingBoard,
    builder: null,
    nowMs: NOW,
  });

  assert.equal(model.needsYouCount, 0); // An update, not an owner decision.
  assert.equal(model.attention[0].agentId, "a-1");
  assert.equal(model.inFlight.length, 1);
  assert.equal(model.inFlight[0].statusLabel, "Working");
  assert.equal(sidebarAttentionCount({ board: pendingBoard, builder: null, agents: [a1, a2] }), 0);
});

test("standalone builder gates appear once in In flight and unify with matching Paseo projects", () => {
  const b = builder({
    running: 0,
    waiting: 1,
    activeUnits: [
      {
        key: "gate:lab-gate-123.service",
        agentIds: [],
        project: "example/nixos-config",
        title: "lab-nixos-deploy-build-gated",
        place: "master",
        station: "queued",
        signal: "waiting",
        gateLane: "exclusive",
        queuePosition: 1,
        waitReason: "Waiting for capacity",
        minutes: 8,
        issueRef: null,
      },
    ],
  });
  const model = buildAndonBoard({
    projects: [project("p-home", "homelab")],
    workspaces: [
      workspace("ws-home", "p-home", "homelab", {
        directory: "/home/operator/Projects/homelab/nixos-config",
      }),
    ],
    agents: [],
    board: null,
    builder: b,
    nowMs: NOW,
  });

  assert.equal(model.needsYouCount, 0);
  assert.equal(model.overallSignal, "waiting");
  assert.equal(model.inFlight.length, 1);
  assert.equal(model.inFlight[0].projectLabel, "homelab");
  assert.equal(model.inFlight[0].statusLabel, "Queued #1");
  assert.equal(model.inFlight[0].ageText, "8m");
});

test("encode/decode group helpers omit ticking lastActivityAt for running agents and preserve idle timestamps", () => {
  const runningKey = encodeAgentGroup({
    id: "a-run",
    workspaceId: "ws-1",
    provider: "antigravity",
    model: "gemini-4-neon",
    status: "running",
    requiresAttention: false,
    attentionReason: null,
    backgroundWork: { count: 0 },
    title: "Coding",
    cwd: "/home/operator/Projects/orderup",
    lastActivityAt: "2026-12-10T15:00:01Z",
    labels: { "order-up.project": "Home%20lab" },
    metadata: {},
  });
  const runningKeyLater = encodeAgentGroup({
    id: "a-run",
    workspaceId: "ws-1",
    provider: "antigravity",
    model: "gemini-4-neon",
    status: "running",
    requiresAttention: false,
    attentionReason: null,
    backgroundWork: { count: 0 },
    title: "Coding",
    cwd: "/home/operator/Projects/orderup",
    lastActivityAt: "2026-12-10T15:00:05Z",
    labels: { "order-up.project": "Home%20lab" },
    metadata: {},
  });
  assert.equal(runningKey, runningKeyLater, "streaming activity ticks should not churn group keys");

  const [decodedAgent] = decodeAgents([{ key: runningKey }]);
  assert.equal(decodedAgent.projectLabel, "Home lab");
  assert.equal(decodedAgent.lastActivityAt, null);

  const [decodedProj] = decodeProjects([
    { key: encodeProjectGroup({ ref: { id: "p1" }, displayName: "demo", rootPath: "/p/demo" }) },
  ]);
  assert.deepEqual(decodedProj, { id: "p1", displayName: "demo", rootPath: "/p/demo" });

  const [decodedWs] = decodeWorkspaces([
    {
      key: encodeWorkspaceGroup({
        id: "w1",
        projectId: "p1",
        projectDisplayName: "demo",
        directory: "/p/demo",
        name: "demo",
        title: "Fix bug",
        branch: "main",
        indicator: "attention",
      }),
    },
  ]);
  assert.equal(decodedWs.title, "Fix bug");
});

test("a workspace without a project adds no tile and its agents fall back to their folder", () => {
  const [loose] = decodeWorkspaces([
    { key: encodeWorkspaceGroup(workspace("scratch", null, null, { directory: "/home/operator/scratch" })) },
  ]);
  assert.equal(loose.projectId, null);
  assert.equal(loose.projectDisplayName, null);

  const board = (agents) => buildAndonBoard({
    projects: [project("p-demo", "demo")],
    workspaces: [workspace("ws-demo", "p-demo", "demo"), loose],
    agents,
    board: null,
    builder: builder(),
    nowMs: NOW,
  });
  assert.deepEqual(board([]).projects.map((tile) => tile.label), ["demo"]);

  const waiting = agent("a-loose", "scratch", {
    cwd: "/home/operator/demo",
    requiresAttention: true,
    attentionReason: "permission",
  });
  const model = board([waiting]);
  assert.deepEqual(model.projects.map((tile) => tile.label), ["demo"]);
  assert.ok(JSON.stringify(model).includes("a-loose"), "the agent must still be on the board");
});

test("age and minute formatters stay concise and handle edge cases", () => {
  assert.equal(formatMinutes(0.2), "<1m");
  assert.equal(formatMinutes(7.4), "7m");
  assert.equal(formatMinutes(125), "2h");
  assert.equal(formatMinutes(60 * 72), "3d");
  assert.equal(formatMinutes(null), null);
  assert.equal(formatAge("2026-12-10T14:53:00Z", NOW), "7m");
  assert.equal(formatAge(null, NOW), null);
});

test("unfiled run resolves to matching Paseo project by issueRef prefix instead of Other", () => {
  const model = buildAndonBoard({
    projects: [project("p-demo", "demo")],
    workspaces: [workspace("ws-demo", "p-demo", "demo")],
    agents: [],
    board: {
      projects: [],
      unfiled: [
        {
          issueRef: "DEMO-1",
          issueId: 8,
          title: "Kitchen pilot",
          stage: "shaping",
          track: { stage: "shaping", index: 0, stages: ["shaping"] },
          status: "active",
          needsYou: true,
          runId: "run-demo-1",
          attempt: 1,
          movedAt: "2026-12-10T14:00:00Z",
          laneRuns: [],
          prs: [],
          tracked: true,
        },
      ],
      needsYou: [
        {
          key: "run:run-demo-1",
          issueRef: "DEMO-1",
          issueId: 8,
          title: "Kitchen pilot",
          stage: "needs_you",
          reason: "Verification stage gate failed.",
          action: "retry",
          runId: "run-demo-1",
          attempt: 1,
          attempts: 3,
          movedAt: "2026-12-10T14:00:00Z",
        },
      ],
      needsYouCount: 1,
      observed: "2026-12-10T14:59:00Z",
      pending: false,
    },
    builder: null,
    nowMs: NOW,
  });

  assert.equal(model.attention.length, 1);
  assert.equal(model.attention[0].projectKey, "demo");
  assert.equal(model.attention[0].projectLabel, "demo");
  assert.ok(!model.projects.some((tile) => tile.key === "other"));
});

test("stale gates only attach live Paseo agentIds and boilerplate older-wait text is humanized in flight", () => {
  const model = buildAndonBoard({
    projects: [project("p1", "app", "/home/u/Projects/app")],
    workspaces: [workspace("w1", "p1", "app", { branch: "feat/x", title: "Work" })],
    agents: [
      agent("live-queued", "w1", { status: "idle", requiresAttention: true, attentionReason: "finished" }),
    ],
    board: null,
    builder: builder({
      running: 1,
      waiting: 2,
      activeUnits: [
        {
          key: "agent:live-queued",
          agentIds: ["live-queued"],
          project: "acme/app",
          title: "Queued work",
          place: "feat/x",
          station: "queued",
          signal: "waiting",
          gateLane: "ordinary",
          queuePosition: 2,
          waitReason: "An older gate request is waiting for capacity",
          minutes: 1.5,
          issueRef: null,
        },
      ],
      staleGates: [
        {
          project: "acme/app",
          title: "Old stopped gate",
          place: "main",
          agentId: "dead-closed-agent",
          minutes: 15,
          owner: "lab-gate-dead.service",
          wasRunning: true,
        },
      ],
    }),
    nowMs: NOW,
  });

  const staleCard = model.attention.find((c) => c.kind === "stale_gate");
  assert.ok(staleCard);
  assert.equal(staleCard.agentId, null);
  assert.equal(model.inFlight.length, 1);
  assert.equal(model.inFlight[0].detail, "Behind #1 in queue");
});

test("running coding agents fall back to builder codingUnits minutes when lastActivityAt is omitted", () => {
  const model = buildAndonBoard({
    projects: [project("p-app", "app")],
    workspaces: [workspace("ws-app", "p-app", "app")],
    agents: [
      agent("coding-1", "ws-app", {
        status: "running",
        requiresAttention: false,
        lastActivityAt: null,
        title: "Polish sidebar",
      }),
    ],
    board: null,
    builder: builder({
      coding: 1,
      codingUnits: [
        {
          key: "agent:coding-1",
          project: null,
          issueRef: null,
          title: "Polish sidebar",
          place: "app",
          signal: "moving",
          attentionReason: null,
          minutes: 7,
          agents: [
            {
              id: "coding-1",
              model: "gemini-4-neon",
              role: null,
              status: "running",
              requiresAttention: false,
              attentionReason: null,
            },
          ],
          phases: [],
        },
      ],
    }),
    nowMs: NOW,
  });

  assert.equal(model.inFlight.length, 1);
  assert.equal(model.inFlight[0].statusLabel, "Working");
  assert.equal(model.inFlight[0].ageText, "7m");

  // Order Up run workers / workstream agents keep the Coding status label.
  const codingModel = buildAndonBoard({
    projects: [project("p1", "app")],
    workspaces: [workspace("ws-app", "p1", "app")],
    agents: [
      agent("coding-2", "ws-app", {
        status: "running",
        requiresAttention: false,
        issueRef: "APP-42",
        runId: "run-42",
        isRunWorker: true,
      }),
    ],
    board: null,
    builder: null,
    nowMs: NOW,
  });
  assert.equal(codingModel.inFlight[0].statusLabel, "Coding");
});

test("witness alerts surface thrashing/hung in AT THE PASS with sidebar parity, keep long_turn quiet on In Flight, and dedupe existing attention cards", () => {
  const agents = [
    agent("ag-thrash", "ws-app", {
      status: "running",
      requiresAttention: false,
      title: "Fix flaky check",
    }),
    agent("ag-long", "ws-app", {
      status: "running",
      requiresAttention: false,
      title: "Refactor parser",
    }),
    agent("ag-err-and-thrash", "ws-app", {
      status: "error",
      requiresAttention: true,
      attentionReason: "error",
      title: "Errored agent",
    }),
  ];
  const b = builder({
    coding: 2,
    witnessAlerts: [
      {
        kind: "thrashing",
        agentId: "ag-thrash",
        title: "Fix flaky check",
        project: "acme/app",
        model: "sonnet",
        failStreak: 4,
        minutes: 2,
        summary: "4 gate fails in a row",
      },
      {
        kind: "hung",
        agentId: "ag-hung-detached",
        title: "VM check",
        project: "acme/app",
        model: "sonnet",
        failStreak: 1,
        minutes: 5,
        summary: "Latest gate hung (exit 124) 5m ago",
      },
      {
        kind: "long_turn",
        agentId: "ag-long",
        title: "Refactor parser",
        project: "acme/app",
        model: "gemini-4-neon",
        failStreak: 0,
        minutes: 32,
        summary: "Running 32m with no gate yet",
      },
      {
        kind: "thrashing",
        agentId: "ag-err-and-thrash",
        title: "Errored agent",
        project: "acme/app",
        model: "sonnet",
        failStreak: 5,
        minutes: 1,
        summary: "5 gate fails in a row",
      },
    ],
  });

  const model = buildAndonBoard({
    projects: [project("p-app", "app")],
    workspaces: [workspace("ws-app", "p-app", "app")],
    agents,
    board: null,
    builder: b,
    nowMs: NOW,
  });

  // ag-err-and-thrash gets an agent card (not duplicated as a witness card),
  // ag-thrash + ag-hung-detached get witness cards, ag-long stays in In Flight only.
  assert.equal(model.attention.filter(c => c.section === "stopped").length, 3);
  assert.equal(model.needsYouCount, 0);
  const witnessCards = model.attention.filter((c) => c.kind === "witness");
  assert.equal(witnessCards.length, 2);
  assert.equal(witnessCards[0].badgeLabel, "WITNESS · THRASHING");
  assert.equal(witnessCards[0].agentId, "ag-thrash");
  assert.equal(witnessCards[1].badgeLabel, "WITNESS · HUNG");
  assert.equal(witnessCards[1].agentId, null);

  // Deduplicated errored agent carries the danger Verification Confidence badge from its fail streak.
  const errCard = model.attention.find((c) => c.key === "agent:ag-err-and-thrash");
  assert.ok(errCard);
  assert.deepEqual(errCard.confidence, { tone: "danger", label: "■ 5 fails in a row" });

  // long_turn surfaces quietly as a warning badge on the In Flight row.
  const longRow = model.inFlight.find((r) => r.agentId === "ag-long");
  assert.ok(longRow);
  assert.deepEqual(longRow.witness, { tone: "warning", label: "! 32m no gate" });

  // Sidebar attention count matches buildAndonBoard exactly when given all non-closed agents.
  assert.equal(
    sidebarAttentionCount({ board: null, builder: b, agents }),
    model.needsYouCount,
  );

  // Deduplication parity when board.needsYou is linked to a running agent that also has a witness alert.
  const needsYouBoard = {
    pending: false,
    observed: "2026-12-10T14:59:00Z",
    projects: [],
    unfiled: [],
    needsYouCount: 1,
    needsYou: [
      {
        key: "run-thrash",
        issueRef: "LAB-99",
        issueId: 99,
        title: "Flaky run",
        reason: "Gate failed",
        owner: "owner",
        action: "retry",
        runId: "run-99",
        attempt: 1,
        stage: "failed",
        movedAt: "2026-12-10T14:58:00Z",
      },
    ],
  };
  const linkedAgents = [
    agent("ag-thrash", "ws-app", {
      status: "running",
      requiresAttention: false,
      runId: "run-99",
      issueRef: "LAB-99",
      title: "Fix flaky check",
    }),
  ];
  const linkedBuilder = builder({
    witnessAlerts: [
      {
        kind: "thrashing",
        agentId: "ag-thrash",
        title: "Fix flaky check",
        project: "acme/app",
        model: "sonnet",
        failStreak: 4,
        minutes: 2,
        summary: "4 gate fails in a row",
      },
    ],
  });
  const linkedModel = buildAndonBoard({
    projects: [project("p-app", "app")],
    workspaces: [workspace("ws-app", "p-app", "app")],
    agents: linkedAgents,
    board: needsYouBoard,
    builder: linkedBuilder,
    nowMs: NOW,
  });
  assert.equal(linkedModel.attention.filter(c => c.section === "stopped").length, 1);
  assert.equal(linkedModel.needsYouCount, 0);
  assert.equal(
    sidebarAttentionCount({ board: needsYouBoard, builder: linkedBuilder, agents: linkedAgents }),
    linkedModel.needsYouCount,
  );
});

test("worker completions leave decisions to the run on both Now and the sidebar", () => {
  const thread = (id, role, reason = "finished", runId = id, labelsOverride = null) => ({
    key: encodeAgentGroup(agent(id, "ws", {
      requiresAttention: true,
      attentionReason: reason,
      labels: labelsOverride ?? (role ? { "order-up.run": runId, "order-up.role": role, "order-up.session": id } : {}),
    })),
  });
  const agents = decodeAgents([
    thread("coder", "implement", "finished", "merged"),
    thread("reviewer", "review", "finished", "merged"),
    thread("second", "second-review"),
    thread("specialist", "review_specialist:security", "finished", "merged"),
    thread("advisor", "advisor", "finished", "merged"),
    thread("recon", "recon", "finished", "merged"),
    thread("legacy", null, "finished", "merged", {
      "kitchen.run": "merged", "kitchen.role": "review", "kitchen.session": "legacy",
    }),
    thread("no-session", null, "finished", "merged", {
      "order-up.run": "merged", "order-up.role": "review",
    }),
    thread("question", "implement", "finished", "blocked"),
    thread("chat", null),
    thread("watcher", "builder-watcher"),
    thread("error", "review", "error"),
    thread("permission", "implement", "permission"),
  ]);
  const board = {
    pending: false, projects: [], unfiled: [], needsYouCount: 1,
    needsYou: [{
      key: "blocked", runId: "blocked", stage: "needs_you", title: "Choose a target",
      reason: "Which repository?", action: "decide",
    }],
  };
  const input = { board, builder: null, agents, projects: [], workspaces: [], nowMs: NOW };
  const model = buildAndonBoard(input);
  assert.deepEqual(model.attention.map(card => card.agentId).sort(),
    ["chat", "error", "no-session", "permission", "question", "watcher"]);
  assert.equal(model.attention.find(card => card.agentId === "question").reason, "Which repository?");
  assert.equal(model.attention.find(c => c.agentId === "error").section, "stopped");
  assert.equal(sidebarAttentionCount(input), 2);
  assert.equal(sidebarAttentionCount({...input,board:liveBoardData({data:board,isError:true})}),2);
  for (const unavailable of [null, { ...board, pending: true }]) {
    const fallback = { ...input, board: unavailable };
    assert.equal(buildAndonBoard(fallback).attention.length, agents.length);
    assert.equal(buildAndonBoard(fallback).needsYouCount, 1);
    assert.equal(sidebarAttentionCount(fallback), 1);
  }
  assert.equal(liveBoardData({ data: board, isError: false }), board);
});

test("a stopped run counts prior attempts, not the attempt limit", () => {
  for (const [attempt, expected] of [[1, null], [2, "⚠ 1 refire"], [3, "⚠ 2 refires"], [null, null]]) {
    const item = {
      key: "run:demo", issueRef: "PA-abcdef12", title: "Direct order", reason: "Stopped",
      owner: "operator", action: "retry", runId: "demo", attempt, attempts: 3, stage: "needs_you",
    };
    const board = { projects: [], unfiled: [], needsYou: [item], needsYouCount: 1, pending: false };
    const model = buildAndonBoard({
      projects: [], workspaces: [], agents: [], board, builder: builder(), nowMs: NOW,
    });
    assert.equal(model.attention[0].confidence?.label ?? null, expected);
  }
});

test("computeVerificationConfidence distinguishes clean first pass, refires, passed-after-refire, and fail streaks", () => {
  assert.deepEqual(
    computeVerificationConfidence({
      agentId: "a1",
      recentGates: [
        {
          project: "acme/app",
          title: "gate",
          outcome: "exit 0",
          ok: true,
          ranMinutes: 2,
          agoMinutes: 1,
          lane: "ordinary",
          agentId: "a1",
        },
      ],
      witnessAlerts: [],
    }),
    { tone: "success", label: "✓ Clean first pass" },
  );

  assert.deepEqual(
    computeVerificationConfidence({
      agentId: "a2",
      recentGates: [
        {
          project: "acme/app",
          title: "gate",
          outcome: "exit 0",
          ok: true,
          ranMinutes: 2,
          agoMinutes: 1,
          lane: "ordinary",
          agentId: "a2",
        },
        {
          project: "acme/app",
          title: "gate",
          outcome: "exit 1",
          ok: false,
          ranMinutes: 2,
          agoMinutes: 5,
          lane: "ordinary",
          agentId: "a2",
        },
      ],
      witnessAlerts: [],
    }),
    { tone: "warning", label: "⚠ Passed after 1 refire" },
  );

  assert.deepEqual(
    computeVerificationConfidence({
      agentId: null,
      attempt: 3,
      stage: "ready",
      action: "publish",
      recentGates: [],
      witnessAlerts: [],
    }),
    { tone: "warning", label: "⚠ 2 refires" },
  );

  assert.deepEqual(
    computeVerificationConfidence({
      agentId: null,
      attempt: 1,
      stage: "ready",
      action: "publish",
      recentGates: [],
      witnessAlerts: [],
    }),
    { tone: "success", label: "✓ Clean first pass" },
  );

  assert.deepEqual(
    computeVerificationConfidence({
      agentId: "a3",
      recentGates: [
        { project: "acme/app", title: "g", outcome: "exit 1", ok: false, ranMinutes: 1, agoMinutes: 1, lane: "ordinary", agentId: "a3" },
        { project: "acme/app", title: "g", outcome: "exit 1", ok: false, ranMinutes: 1, agoMinutes: 2, lane: "ordinary", agentId: "a3" },
        { project: "acme/app", title: "g", outcome: "exit 1", ok: false, ranMinutes: 1, agoMinutes: 3, lane: "ordinary", agentId: "a3" },
      ],
      witnessAlerts: [],
    }),
    { tone: "danger", label: "■ 3 fails in a row" },
  );

  // Errored agents and stopped retry runs must NEVER claim "Clean first pass" from an earlier gate pass.
  assert.equal(
    computeVerificationConfidence({
      agentId: "a-err",
      signal: "stopped",
      recentGates: [
        { project: "acme/app", title: "g", outcome: "exit 0", ok: true, ranMinutes: 1, agoMinutes: 5, lane: "ordinary", agentId: "a-err" },
      ],
      witnessAlerts: [],
    }),
    null,
  );
  assert.equal(
    computeVerificationConfidence({
      agentId: "a-retry",
      signal: "stopped",
      attempt: 1,
      stage: "failed",
      action: "retry",
      recentGates: [
        { project: "acme/app", title: "g", outcome: "exit 0", ok: true, ranMinutes: 1, agoMinutes: 5, lane: "ordinary", agentId: "a-retry" },
      ],
      witnessAlerts: [],
    }),
    null,
  );
});

test("buildAndonBoard keeps both provider and model visible on active and queued work", () => {
  const proj = project("p1", "orderup");
  const ws = workspace("ws1", "p1", "orderup", { branch: "feat/providers" });
  const activeAgent = agent("a1", "ws1", {
    provider: "antigravity",
    model: "gemini-4-neon",
    status: "running",
    title: "Fix provider screen",
  });
  const attentionAgent = agent("a2", "ws1", {
    provider: "kitchen-claude",
    model: "claude-opus-5",
    status: "idle",
    requiresAttention: true,
    attentionReason: "finished",
    title: "Review PR",
  });
  const b = builder({
    activeUnits: [
      {
        key: "wait:a1",
        agentIds: ["a1"],
        project: "example/order-up",
        title: "cargo test",
        place: "feat/providers",
        station: "queued",
        signal: "waiting",
        gateLane: "ordinary",
        queuePosition: 2,
        waitReason: "An older gate request is waiting for capacity",
        minutes: 1.5,
        issueRef: null,
      },
    ],
  });
  const model = buildAndonBoard({
    projects: [proj],
    workspaces: [ws],
    agents: [activeAgent, attentionAgent],
    board: null,
    builder: b,
    nowMs: NOW,
  });
  assert.equal(model.inFlight[0]?.providerLabel, "Antigravity · gemini-4-neon");
  assert.equal(model.inFlight[0]?.detail, "Behind #1 in queue");
  assert.equal(model.attention[0]?.meta, "Claude · claude-opus-5");
});

test("builder watcher escalations surface at priority 1 with WATCHER · ESCALATION and deduplicate linked Paseo thread", () => {
  const proj = project("p1", "lab");
  const ws = workspace("ws1", "p1", "builder");
  const watcherAgent = agent("ag-watch", "ws1", {
    provider: "kitchen-codex",
    model: "gpt-6.2-astra",
    status: "idle",
    requiresAttention: true,
    attentionReason: "finished",
    runId: "watcher-run-42",
    title: "Builder watcher · anomaly:disk_pressure",
  });
  const board = {
    pending: false,
    observed: "2026-12-12T16:00:00Z",
    projects: [],
    unfiled: [],
    needsYouCount: 1,
    needsYou: [
      {
        key: "watcher:disk-pressure",
        issueRef: "LAB-120",
        issueId: 120,
        title: "Builder watcher · Low disk space",
        reason: "Only 8 GiB free on state volume — Next: run nix-collect-garbage",
        owner: "operator",
        action: "decide",
        runId: "watcher-run-42",
        stage: "watcher_escalation",
        movedAt: "2026-12-12T15:59:00Z",
      },
    ],
  };
  const model = buildAndonBoard({
    projects: [proj],
    workspaces: [ws],
    agents: [watcherAgent],
    board,
    builder: null,
    nowMs: NOW,
  });
  assert.equal(model.needsYouCount, 1);
  assert.equal(model.attention[0]?.badgeLabel, "WATCHER · ESCALATION");
  assert.equal(model.attention[0]?.priority, 1);
  assert.equal(model.attention[0]?.agentId, "ag-watch");
  assert.equal(model.attention[0]?.issueId, 120);
  assert.equal(model.attention[0]?.watcherFingerprint, "disk-pressure");
  assert.equal(
    sidebarAttentionCount({ board, builder: null, agents: [watcherAgent] }),
    1,
  );
});

test("live permission and error survive old and maintenance stops by issue or run",()=>{
  for (const section of ["earlier","maintenance","now","stopped"]) {
    for (const reason of ["permission","error"]) {
      for(const link of [{issueRef:"DEMO-1"},{runId:"old"}]){
        const live = agent("live","ws",{...link,requiresAttention:true,attentionReason:reason});
        const item = {key:"old",runId:"old",issueRef:"DEMO-1",stage:"failed",action:"retry",
          title:"Failed run",reason:"Retry",section,maintenance:section==="maintenance",
          movedAt:new Date(NOW-5*86400000).toISOString()};
        const input = {projects:[],workspaces:[],agents:[live],builder:null,nowMs:NOW,
          board:{pending:false,projects:[],unfiled:[],needsYou:[item],needsYouCount:1}};
        const board = buildAndonBoard(input);
        const expected = reason === "permission" ? 1 : 0;
        assert.equal(board.attention.length, 2);
        assert.equal(board.attention.find(row => row.key === "run:old").section,
          section === "now" ? "stopped" : section);
        assert.equal(board.needsYouCount,expected);
        assert.equal(sidebarAttentionCount(input),expected);
        assert.equal(board.projects.reduce((n,p)=>n+p.attentionCount,0),expected);
        assert.equal(board.attention.find(row=>row.key==="agent:live")?.badgeLabel,
          reason==="permission"?"PERMISSION":"STOPPED");
      }
    }
  }
});
