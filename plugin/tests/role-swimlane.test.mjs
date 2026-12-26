import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./tsx-test-loader.mjs", import.meta.url);

const React = await import("react");
const {
  buildAttemptSwimlane,
  buildBrigadeSummary,
  classifyStageRole,
} = await import("../client/role-swimlane.ts");
const {
  AttemptSwimlane,
  BrigadeRoleStrip,
} = await import("../client/role-swimlane-view.tsx");

const COLORS = {
  surface0: "#0f1115",
  surface1: "#161922",
  surface2: "#1f2430",
  border: "#2a3140",
  foreground: "#f4f6fa",
  foregroundMuted: "#9aa4b5",
  accent: "#3b82f6",
  accentForeground: "#ffffff",
  statusDanger: "#ef4444",
  statusWarning: "#f59e0b",
  statusSuccess: "#22c55e",
};

function createRenderer(renderFn) {
  const hookStore = new Map();
  let lastTree = null;

  function resolveNode(node, path) {
    if (node === null || node === undefined || typeof node === "boolean") return null;
    if (typeof node === "string" || typeof node === "number") return String(node);
    if (Array.isArray(node)) {
      return node
        .map((child, idx) => resolveNode(child, `${path}[${idx}]`))
        .filter((x) => x !== null);
    }
    if (node.$$typeof !== "test.element") return null;
    if (node.type === React.Fragment) {
      return resolveNode(node.props?.children, `${path}.frag`);
    }
    if (typeof node.type === "function") {
      const key = `${path}:${node.type.name || "anon"}:${node.key ?? ""}`;
      if (!hookStore.has(key)) hookStore.set(key, []);
      React.__beginRender(hookStore.get(key), () => {});
      const rendered = node.type(node.props);
      return resolveNode(rendered, key);
    }
    const rawStyle = node.props?.style;
    const resolvedStyle = typeof rawStyle === "function" ? rawStyle({ pressed: false }) : rawStyle;
    const resolvedChildren = resolveNode(node.props?.children, `${path}.${String(node.type)}`);
    return {
      type: String(node.type),
      props: { ...(node.props ?? {}), style: resolvedStyle },
      children: Array.isArray(resolvedChildren)
        ? resolvedChildren.flat(Infinity)
        : resolvedChildren === null
          ? []
          : [resolvedChildren],
    };
  }

  return {
    render() {
      lastTree = resolveNode(renderFn(), "root");
      React.__flushEffects();
      return lastTree;
    },
    get tree() {
      return lastTree;
    },
  };
}

function collectText(node) {
  if (typeof node === "string") return node;
  if (!node || typeof node !== "object") return "";
  return (node.children ?? []).map(collectText).join(" ");
}

function findAll(node, pred, out = []) {
  if (!node || typeof node !== "object") return out;
  if (pred(node)) out.push(node);
  for (const child of node.children ?? []) {
    findAll(child, pred, out);
  }
  return out;
}

test("classifyStageRole maps real Order Up pipeline stages to role lanes", () => {
  assert.equal(classifyStageRole("queued"), "prep");
  assert.equal(classifyStageRole("preparing"), "prep");
  assert.equal(classifyStageRole("coding"), "coder");
  assert.equal(classifyStageRole("packaging"), "coder");
  assert.equal(classifyStageRole("verification_queued"), "gate");
  assert.equal(classifyStageRole("checking"), "gate");
  assert.equal(classifyStageRole("review_queued"), "reviewer");
  assert.equal(classifyStageRole("reviewing"), "reviewer");
  assert.equal(classifyStageRole("pr_open"), "pass");
  assert.equal(classifyStageRole("merged"), "pass");
});

test("buildAttemptSwimlane preserves true geometry, marks instantaneous events, and rejects ambiguous/out-of-order intervals", () => {
  const attempt = {
    runId: "run-1",
    attempt: 1,
    current: true,
    stage: "pr_open",
    outcome: "pr_open",
    summary: "Opened PR #284",
    head: "abc1234",
    pr: "https://github.com/tee8z/order-up/pull/284",
    started: "2026-12-26T10:00:00Z",
    updated: "2026-12-26T10:20:00Z",
    agentIds: ["ag-1"],
    steps: [
      { stage: "queued", at: "2026-12-26T10:00:00Z" },
      { stage: "coding", at: "2026-12-26T10:02:00Z" },
      { stage: "verification_queued", at: "2026-12-26T10:12:00Z" },
      { stage: "checking", at: "2026-12-26T10:14:00Z" },
      { stage: "reviewing", at: "2026-12-26T10:17:00Z" },
      { stage: "pr_open", at: "2026-12-26T10:20:00Z" },
    ],
  };

  const model = buildAttemptSwimlane(attempt);
  assert.ok(model);
  assert.equal(model.hasTimeline, true);
  assert.equal(model.totalMs, 20 * 60_000);
  // Work: coding (10m) + checking (3m) + reviewing (3m) = 16m; Wait: queued (2m) + verification_queued (2m) = 4m.
  assert.equal(model.workMs, 16 * 60_000);
  assert.equal(model.waitMs, 4 * 60_000);
  assert.equal(model.stepCount, 6);
  assert.equal(model.handoffCount, 4);
  assert.equal(model.summaryText, "16m work · 4m queued · 6 steps · 4 handoffs");
  assert.deepEqual(
    model.lanes.map((l) => l.role),
    ["prep", "coder", "gate", "reviewer", "pass"],
  );

  // True proportional geometry: coding is 10m out of 20m starting at 2m -> startPct=10, widthPct=50.
  const codingSpan = model.lanes.find((l) => l.role === "coder")?.spans[0];
  assert.equal(codingSpan?.startPct, 10);
  assert.equal(codingSpan?.widthPct, 50);
  assert.equal(codingSpan?.isInstant, false);

  // Zero-duration terminal step `pr_open` at 10:20 === updated -> instantaneous marker (widthPct=0, never fabricated 8%).
  const passSpan = model.lanes.find((l) => l.role === "pass")?.spans[0];
  assert.equal(passSpan?.isInstant, true);
  assert.equal(passSpan?.startPct, 100);
  assert.equal(passSpan?.widthPct, 0);

  // Rework loop (`coding -> checking -> coding`) keeps non-overlapping exact spans in Coder lane!
  const rework = buildAttemptSwimlane({
    started: "2026-12-26T10:00:00Z",
    updated: "2026-12-26T10:10:00Z",
    outcome: "coding",
    steps: [
      { stage: "coding", at: "2026-12-26T10:00:00Z" },
      { stage: "checking", at: "2026-12-26T10:04:00Z" },
      { stage: "coding", at: "2026-12-26T10:06:00Z" },
    ],
  });
  const coderSpans = rework?.lanes.find((l) => l.role === "coder")?.spans ?? [];
  assert.equal(coderSpans.length, 2);
  assert.equal(coderSpans[0].startPct, 0);
  assert.equal(coderSpans[0].widthPct, 40);
  assert.equal(coderSpans[1].startPct, 60);
  assert.equal(coderSpans[1].widthPct, 40);

  // Out-of-order steps (00, 10, 05, 15) must NOT misattribute 25m of work in a 15m window.
  const outOfOrder = buildAttemptSwimlane({
    started: "2026-12-26T10:00:00Z",
    updated: "2026-12-26T10:15:00Z",
    outcome: "coding",
    steps: [
      { stage: "coding", at: "2026-12-26T10:00:00Z" },
      { stage: "checking", at: "2026-12-26T10:10:00Z" },
      { stage: "coding", at: "2026-12-26T10:05:00Z" },
      { stage: "pr_open", at: "2026-12-26T10:15:00Z" },
    ],
  });
  assert.ok(outOfOrder);
  assert.equal(outOfOrder.hasTimeline, false);
  assert.equal(outOfOrder.workMs, 0);
  assert.equal(outOfOrder.waitMs, 0);

  // Missing or invalid intermediate timestamp disables proportional timeline (never plots untimed step at 0%)
  // and leaves the preceding step's duration uncounted (never skips across gap).
  const missingGap = buildAttemptSwimlane({
    started: "2026-12-26T10:00:00Z",
    updated: "2026-12-26T10:10:00Z",
    outcome: "pr_open",
    steps: [
      { stage: "coding", at: "2026-12-26T10:00:00Z" },
      { stage: "checking", at: null },
      { stage: "pr_open", at: "2026-12-26T10:10:00Z" },
    ],
  });
  assert.ok(missingGap);
  assert.equal(missingGap.hasTimeline, false, "missing step timestamp must disable proportional timeline");
  assert.equal(missingGap.totalMs, null);
  assert.equal(missingGap.workMs, 0, "ambiguous interval before unrecorded step stays uncounted");

  const invalidTs = buildAttemptSwimlane({
    started: "2026-12-26T10:00:00Z",
    updated: "2026-12-26T10:10:00Z",
    outcome: "pr_open",
    steps: [
      { stage: "coding", at: "2026-12-26T10:00:00Z" },
      { stage: "checking", at: "not-a-timestamp" },
      { stage: "pr_open", at: "2026-12-26T10:10:00Z" },
    ],
  });
  assert.ok(invalidTs);
  assert.equal(invalidTs.hasTimeline, false, "invalid step timestamp must disable proportional timeline");
  assert.equal(invalidTs.totalMs, null);

  // Single-timestamp / identical-timestamp attempt disables proportional timeline cleanly.
  const singleTs = buildAttemptSwimlane({
    started: "2026-12-26T10:00:00Z",
    updated: "2026-12-26T10:00:00Z",
    outcome: "queued",
    steps: [{ stage: "queued", at: "2026-12-26T10:00:00Z" }],
  });
  assert.ok(singleTs);
  assert.equal(singleTs.hasTimeline, false);

  // Empty steps returns null.
  assert.equal(
    buildAttemptSwimlane({ started: null, updated: null, outcome: "queued", steps: [] }),
    null,
  );
});

test("buildBrigadeSummary collapses multi-agent units cleanly and leaves single-agent units untouched", () => {
  const single = buildBrigadeSummary({
    agents: [
      { id: "a1", provider: "codex", model: "gpt-5.4", role: "coder", status: "running", requiresAttention: false, attentionReason: null },
    ],
  });
  assert.equal(single.multiAgent, false);
  assert.equal(single.totalAgents, 1);

  const brigade = buildBrigadeSummary({
    agents: [
      { id: "a1", provider: "codex", model: "gpt-5.4", role: "coder", status: "running", requiresAttention: false, attentionReason: null },
      { id: "a2", provider: "claude", model: "claude-opus-4-6", role: "reviewer", status: "idle", requiresAttention: true, attentionReason: "finished" },
      { id: "a3", provider: "codex", model: "gpt-5.4", role: "coder", status: "idle", requiresAttention: false, attentionReason: null },
    ],
  });
  assert.equal(brigade.multiAgent, true);
  assert.equal(brigade.activeRole, "Coder");
  assert.equal(brigade.totalAgents, 3);
  assert.deepEqual(brigade.groups, [
    { role: "Coder", count: 2, active: true, needsAttention: false },
    { role: "Reviewer", count: 1, active: false, needsAttention: true },
  ]);
});

test("AttemptSwimlane renders bars + instant markers without clipped text or misleading toggle when timeline is absent", () => {
  const attempt = {
    runId: "run-2",
    attempt: 2,
    current: true,
    stage: "merged",
    outcome: "merged",
    summary: "Landed cleanly",
    head: "def5678",
    pr: null,
    started: "2026-12-26T10:00:00Z",
    updated: "2026-12-26T10:15:00Z",
    agentIds: ["ag-1"],
    steps: [
      { stage: "coding", at: "2026-12-26T10:00:00Z" },
      { stage: "checking", at: "2026-12-26T10:10:00Z" },
      { stage: "merged", at: "2026-12-26T10:15:00Z" },
    ],
  };

  const renderer = createRenderer(() =>
    React.createElement(AttemptSwimlane, { attempt, c: COLORS }),
  );
  const tree1 = renderer.render();
  const text1 = collectText(tree1);
  assert.match(text1, /15m work · 3 steps · 2 handoffs/);
  assert.doesNotMatch(text1, /\d+%/, "must never render guessed % complete");
  assert.equal(findAll(tree1, (n) => n.props?.testID === "attempt-swimlane-lanes").length, 1);
  assert.equal(findAll(tree1, (n) => n.props?.testID === "attempt-swimlane-marker-merged").length, 1);
  assert.equal(findAll(tree1, (n) => n.props?.testID === "attempt-swimlane-timestamps").length, 0);

  const toggleBtn = findAll(tree1, (n) => n.props?.accessibilityLabel === "Show step timestamps")[0];
  assert.ok(toggleBtn);
  assert.ok((toggleBtn.props.style?.minHeight ?? 0) >= 44, "toggle button meets 44px touch target");

  toggleBtn.props.onPress();
  const tree2 = renderer.render();
  assert.equal(findAll(tree2, (n) => n.props?.testID === "attempt-swimlane-timestamps").length, 1);
  assert.match(collectText(tree2), /2026-12-26T10:00:00Z/);

  // Single-timestamp attempt shows raw timestamps directly and omits misleading Timestamps toggle.
  const noTimelineRenderer = createRenderer(() =>
    React.createElement(AttemptSwimlane, {
      attempt: {
        ...attempt,
        updated: "2026-12-26T10:00:00Z",
        steps: [{ stage: "queued", at: "2026-12-26T10:00:00Z" }],
      },
      c: COLORS,
    }),
  );
  const treeNoTl = noTimelineRenderer.render();
  assert.equal(findAll(treeNoTl, (n) => n.props?.testID === "attempt-swimlane-lanes").length, 0);
  assert.equal(findAll(treeNoTl, (n) => n.props?.testID === "attempt-swimlane-timestamps").length, 1);
  assert.equal(
    findAll(treeNoTl, (n) => /timestamps/i.test(n.props?.accessibilityLabel ?? "")).length,
    0,
    "must not render misleading collapsed toggle when timestamps are always visible",
  );

  // Missing-timestamp gap falls back to raw steps (no proportional lanes, no toggle, no fabricated 0% marker).
  const missingGapRenderer = createRenderer(() =>
    React.createElement(AttemptSwimlane, {
      attempt: {
        ...attempt,
        updated: "2026-12-26T10:10:00Z",
        steps: [
          { stage: "coding", at: "2026-12-26T10:00:00Z" },
          { stage: "checking", at: null },
          { stage: "pr_open", at: "2026-12-26T10:10:00Z" },
        ],
      },
      c: COLORS,
    }),
  );
  const treeGap = missingGapRenderer.render();
  assert.equal(findAll(treeGap, (n) => n.props?.testID === "attempt-swimlane-lanes").length, 0);
  assert.equal(findAll(treeGap, (n) => n.props?.testID === "attempt-swimlane-timestamps").length, 1);
  assert.equal(
    findAll(treeGap, (n) => /timestamps/i.test(n.props?.accessibilityLabel ?? "")).length,
    0,
  );
  assert.match(collectText(treeGap), /not recorded\s+Running checks/);
});

test("BrigadeRoleStrip surfaces non-color attention indicator and distinct short IDs for same-role agents", () => {
  const opened = [];
  const unit = {
    key: "unit-1",
    agents: [
      { id: "1111aaaa-0000-4000-8000-000000000001", provider: "codex", model: "gpt-5.4", role: "coder", status: "running", requiresAttention: false, attentionReason: null },
      { id: "2222bbbb-0000-4000-8000-000000000002", provider: "codex", model: "gpt-5.4", role: "coder", status: "running", requiresAttention: true, attentionReason: "permission" },
    ],
  };

  const renderer = createRenderer(() =>
    React.createElement(BrigadeRoleStrip, {
      unit,
      openAgent: (id) => opened.push(id),
      c: COLORS,
    }),
  );

  const tree1 = renderer.render();
  const collapsedText = collectText(tree1);
  // Explicit non-color `!` prefix and accessible label when any agent in role needs attention.
  assert.match(collapsedText, /!\s*Coder ×2/);
  assert.equal(
    findAll(tree1, (n) => /needs attention/.test(n.props?.accessibilityLabel ?? "")).length,
    1,
  );
  assert.equal(findAll(tree1, (n) => n.props?.testID === "brigade-agent-lanes-unit-1").length, 0);

  const expandBtn = findAll(tree1, (n) => n.props?.accessibilityLabel === "Expand 2 brigade agents")[0];
  assert.ok(expandBtn);
  expandBtn.props.onPress();

  const tree2 = renderer.render();
  const expandedText = collectText(tree2);
  // Short agent IDs visibly distinguish same-role agents with identical provider/model/status.
  assert.match(expandedText, /Open 1111aaaa ↗/);
  assert.match(expandedText, /Open 2222bbbb ↗/);
  assert.match(expandedText, /! permission/);

  const openBtns = findAll(tree2, (n) => /^Open coder thread/.test(n.props?.accessibilityLabel ?? ""));
  assert.equal(openBtns.length, 2);
  openBtns[1].props.onPress();
  assert.deepEqual(opened, ["2222bbbb-0000-4000-8000-000000000002"]);
});
