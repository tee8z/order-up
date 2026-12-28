import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { register } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

register("./tsx-test-loader.mjs", import.meta.url);

const React = await import("react");
const paseoClient = await import("@getpaseo/plugin/client");
const {
  ACTION_BRIEF_KIND,
  ACTION_BRIEF_VERSION,
  isProtectedBriefReplyMessage,
  parseInlineEmphasis,
  sanitizeActionBrief,
  stripInlineEmphasis,
} = await import("../shared/action-brief.ts");
const { scrubCatchupText } = await import("../shared/catchup.ts");
const {
  ACTION_BRIEF_PROMPT_GUIDANCE,
  briefActHandler,
  briefStateHandler,
  buildPostBriefTool,
  flushPendingActionBriefs,
  registerActionBriefs,
} = await import("../server/action-brief.ts");
const { catchupStateHandler } = await import("../server/catchup.ts");
const { ActionBriefCard } = await import("../client/action-brief-card.tsx");
const { RunFeedback, recommendationButtonLabel } = await import("../client/feedback.tsx");
const { buildAndonBoard, decodeAgents, encodeAgentGroup } = await import("../client/andon-view.ts");
const { buildCatchupBoard } = await import("../client/catchup-view.ts");
const { CatchupBoard } = await import("../client/catchup-board.tsx");

const NOW = Date.parse("2026-12-27T18:00:00Z");
const DAY_START = Date.parse("2026-12-27T05:00:00Z");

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
      return node.map((child, idx) => resolveNode(child, `${path}[${idx}]`)).filter((x) => x !== null);
    }
    if (node.$$typeof !== "test.element") return null;
    if (node.type === React.Fragment) {
      return resolveNode(node.props?.children, `${path}.frag`);
    }
    if (typeof node.type === "function") {
      const key = `${path}:${node.type.name || "anon"}:${node.key ?? ""}`;
      if (!hookStore.has(key)) hookStore.set(key, []);
      React.__beginRender(hookStore.get(key));
      const rendered = node.type(node.props);
      return resolveNode(rendered, key);
    }
    const rawStyle = node.props?.style;
    const resolvedStyle = typeof rawStyle === "function" ? rawStyle({ pressed: false }) : rawStyle;
    const children = resolveNode(node.props?.children, `${path}.${String(node.type)}`);
    return {
      type: String(node.type),
      props: { ...node.props, style: resolvedStyle },
      children: Array.isArray(children) ? children.flat(Infinity) : children === null ? [] : [children],
    };
  }

  function render() {
    lastTree = resolveNode(renderFn(), "root");
    React.__flushEffects();
    return lastTree;
  }

  function unmount() {
    React.__cleanupAll(hookStore);
    hookStore.clear();
  }

  return { render, unmount, getTree: () => lastTree };
}

function collectNodes(node, predicate, out = []) {
  if (!node || typeof node === "string") return out;
  if (Array.isArray(node)) {
    for (const child of node) collectNodes(child, predicate, out);
    return out;
  }
  if (predicate(node)) out.push(node);
  for (const child of node.children ?? []) collectNodes(child, predicate, out);
  return out;
}

function nodeText(node) {
  if (!node) return "";
  if (typeof node === "string") return node;
  if (Array.isArray(node)) return node.map(nodeText).join("");
  return (node.children ?? []).map(nodeText).join("");
}

function flattenStyle(style) {
  if (!style) return {};
  if (Array.isArray(style)) return Object.assign({}, ...style.filter(Boolean));
  return style;
}

function sampleWorkloadBriefInput() {
  return {
    brief_id: "cycle-24-balance",
    lead: "Platform has 13 issues in progress in Cycle 24, and 2 engineers have 9 of them:",
    lead_link: { label: "Cycle 24", url: "https://lific.example.com/cycles/24" },
    rows: [
      { primary: "5 in progress", secondary: "2 completed", actor: "@Tomás Rivera", tone: "warning" },
      { primary: "4 in progress", secondary: "3 completed", actor: "@Dana Kim", tone: "warning" },
      { primary: "2 in progress", secondary: "4 completed", actor: "@Priya Shah" },
      { primary: "1 in progress", secondary: "3 completed", actor: "@Elena Novak" },
      { primary: "1 in progress", secondary: "6 completed", actor: "@Marcus Lee", tone: "success" },
    ],
    proposal:
      "To even out the work before Friday, move **Search migration** from Tomás to Marcus and **API rate limits** from Dana to Priya.",
    primary_action: {
      label: "Move both issues",
      kind: "reply",
      message: "Reassign Search migration from Tomás to Marcus and API rate limits from Dana to Priya.",
      tone: "success",
    },
    secondary_action: {
      label: "View workload",
      kind: "open_url",
      url: "https://lific.example.com/platform/workload",
    },
  };
}

test("shared/action-brief: sanitizes workload brief, parses emphasis, scrubs secrets, and blocks protected approvals", () => {
  const spans = parseInlineEmphasis("Move **Search migration** and **API rate limits** now");
  assert.deepEqual(spans, [
    { text: "Move ", bold: false },
    { text: "Search migration", bold: true },
    { text: " and ", bold: false },
    { text: "API rate limits", bold: true },
    { text: " now", bold: false },
  ]);
  assert.equal(stripInlineEmphasis("Move **Search migration**"), "Move Search migration");
  // Unclosed `**` degrades cleanly to plain text.
  assert.deepEqual(parseInlineEmphasis("Open **unclosed"), [{ text: "Open **unclosed", bold: false }]);

  const res = sanitizeActionBrief(
    {
      briefId: "cycle-24-balance",
      lead: "Check token=ghp_123456789012345678901234567890123456 on /home/tee8z/secret.txt",
      leadLink: { label: "Localhost", url: "http://127.0.0.1:8741/admin" },
      rows: [
        { primary: "5 in progress", secondary: "2 completed", actor: "@Tomás", url: "https://lific.example.com/u/1" },
        { primary: "4 in progress", url: "javascript:alert(1)" },
      ],
      proposal: "Move **Search migration** from Tomás to Marcus.",
      primaryAction: {
        kind: "reply",
        label: "Move both issues",
        message: "Move Search migration to Marcus.",
      },
      secondaryAction: {
        kind: "open_url",
        label: "View workload",
        url: "https://lific.example.com/workload",
      },
      createdAtMs: NOW,
    },
    scrubCatchupText,
  );
  assert.equal(res.ok, true);
  assert.doesNotMatch(res.brief.lead, /ghp_/);
  assert.doesNotMatch(res.brief.lead, /\/home\/tee8z/);
  assert.equal(res.brief.leadLink, undefined, "loopback leadLink must be dropped");
  assert.equal(res.brief.rows[0].url, "https://lific.example.com/u/1");
  assert.equal(res.brief.rows[1].url, undefined, "javascript: row URL must be dropped");

  // Protected owner-approval patterns must be rejected.
  for (const msg of [
    "Decision: Approve A",
    "Approve production release v1.2.3",
    "Push signed release tag v2.0.0",
    "Rollback production to v1.2.2",
    "Run gh pr merge 42 --admin",
  ]) {
    assert.equal(isProtectedBriefReplyMessage(msg), true, `should block: ${msg}`);
    const blocked = sanitizeActionBrief(
      {
        briefId: "blocked",
        lead: "Summary",
        primaryAction: { kind: "reply", label: "Confirm", message: msg },
      },
      scrubCatchupText,
    );
    assert.equal(blocked.ok, false);
  }
});

test("server/action-brief: tool queues brief, flushes at turn end, mirrors to catchup, and executes idempotently", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "order-up-brief-test-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const storeFile = join(dir, "action-briefs.json");
  const catchupFile = join(dir, "catchup-state.json");
  const agentId = "11111111-1111-4111-8111-111111111111";

  const tool = buildPostBriefTool({ file: storeFile, catchupFile, now: () => NOW });
  const toolRes = await tool.execute(sampleWorkloadBriefInput(), {
    agent: { id: agentId },
    paseo: {},
  });
  assert.equal(toolRes.isError, undefined);
  const parsed = JSON.parse(toolRes.text);
  assert.equal(parsed.brief_id, "cycle-24-balance");
  assert.equal(parsed.status, "queued_for_turn_end");

  // Mirrored to catch-up state immediately and scrubbed on read.
  const catchupSnap = await catchupStateHandler({}, { paseo: null }, { file: catchupFile, nowMs: NOW });
  assert.ok(catchupSnap.briefs?.[`agent:${agentId}`]);
  assert.equal(catchupSnap.briefs[`agent:${agentId}`].rows.length, 5);
  assert.equal(catchupSnap.receipts[`agent:${agentId}`].source, "summary");

  // Turn end flushes exactly once onto the timeline with deterministic ID.
  const appended = [];
  const sent = [];
  let rejectQueueOnce = true;
  const paseo = {
    agents: {
      ref(id) {
        return {
          timeline: {
            async append(item) {
              appended.push({ id, item });
            },
          },
          async send(text, opts) {
            if (rejectQueueOnce && opts?.activeTurnBehavior === "queue") {
              rejectQueueOnce = false;
              throw new Error("Unknown option: activeTurnBehavior");
            }
            sent.push({ id, text, opts });
          },
        };
      },
    },
  };

  const flushed1 = await flushPendingActionBriefs(
    { agent: { id: agentId, background: false }, turnId: "turn-1", outcome: { kind: "completed" } },
    { paseo },
    { file: storeFile, catchupFile, now: () => NOW + 1000 },
  );
  assert.equal(flushed1, 1);
  assert.equal(appended.length, 1);
  assert.equal(appended[0].item.kind, ACTION_BRIEF_KIND);
  assert.equal(appended[0].item.version, ACTION_BRIEF_VERSION);
  assert.equal(appended[0].item.id, "order-up-brief:cycle-24-balance");

  // Second turn flush is a no-op (no duplicate timeline card).
  const flushed2 = await flushPendingActionBriefs(
    { agent: { id: agentId, background: false }, turnId: "turn-2", outcome: { kind: "completed" } },
    { paseo },
    { file: storeFile, catchupFile, now: () => NOW + 2000 },
  );
  assert.equal(flushed2, 0);
  assert.equal(appended.length, 1);

  // Acting on primary button sends stored reply (falling back cleanly when activeTurnBehavior is unsupported).
  const act1 = await briefActHandler(
    { agentId, briefId: "cycle-24-balance", slot: "primary" },
    { paseo },
    { file: storeFile, catchupFile, now: () => NOW + 3000 },
  );
  assert.equal(act1.status, "sent");
  assert.equal(act1.actedSlot, "primary");
  assert.equal(act1.actedLabel, "Move both issues");
  assert.equal(sent.length, 1);
  assert.match(sent[0].text, /Reassign Search migration/);

  // Re-clicking is idempotent and does not send a second message.
  const act2 = await briefActHandler(
    { agentId, briefId: "cycle-24-balance", slot: "primary" },
    { paseo },
    { file: storeFile, catchupFile, now: () => NOW + 4000 },
  );
  assert.equal(act2.status, "already_acted");
  assert.equal(sent.length, 1);

  // State RPC and catchup mirror both report acted state.
  const state = await briefStateHandler({ agentId, briefId: "cycle-24-balance" }, { paseo }, { file: storeFile });
  assert.equal(state.actedSlot, "primary");
  assert.equal(state.actedLabel, "Move both issues");
  const catchupAfter = await catchupStateHandler({}, { paseo: null }, { file: catchupFile, nowMs: NOW + 4000 });
  assert.equal(catchupAfter.briefs[`agent:${agentId}`].actedSlot, "primary");
});

test("server/action-brief: agent.open.before attaches tool + guidance only to interactive non-worker chats", async () => {
  const hooks = new Map();
  const handlers = new Map();
  const server = {
    handle(contract, fn) {
      handlers.set(contract.name, fn);
    },
    addHook(name, fn) {
      hooks.set(name, fn);
      return () => hooks.delete(name);
    },
  };
  const cleanup = registerActionBriefs(server, { env: {} });
  try {
    assert.ok(handlers.has("order-up.brief.state"));
    assert.ok(handlers.has("order-up.brief.act"));
    const openHook = hooks.get("agent.open.before");

    const interactive = await openHook({
      request: {
        purpose: "interactive",
        agentId: "ag-1",
        labels: {},
        metadata: {},
        tools: [],
        appendSystemPrompt: [],
      },
    });
    assert.deepEqual(interactive.tools.map((x) => x.name), ["order_up_post_brief"]);
    assert.ok(interactive.appendSystemPrompt.includes(ACTION_BRIEF_PROMPT_GUIDANCE));

    // Worker and decision chats stay untouched.
    const worker = await openHook({
      request: { purpose: "interactive", agentId: "ag-w", labels: { order_up_run: "r1" }, metadata: {} },
    });
    assert.equal(worker, undefined);
    const decision = await openHook({
      request: { purpose: "interactive", agentId: "ag-d", labels: {}, metadata: { "order-up-decision": {} } },
    });
    assert.equal(decision, undefined);
  } finally {
    cleanup();
  }
});

test("client/action-brief-card TSX: renders scannable layout, >=44px buttons, and 1-click primary commit", async () => {
  paseoClient.__clearRpcMocks();
  const acts = [];
  paseoClient.__setRpcMock("order-up.brief.state", async () => ({
    actedSlot: null,
    actedLabel: null,
    actedAtMs: null,
  }));
  paseoClient.__setRpcMock("order-up.brief.act", async (input) => {
    acts.push(input);
    return { status: "sent", actedSlot: input.slot, actedLabel: "Move both issues", actedAtMs: NOW };
  });

  const sanitized = sanitizeActionBrief(
    {
      briefId: "cycle-24-balance",
      lead: "Platform has 13 issues in progress in Cycle 24, and 2 engineers have 9 of them:",
      leadLink: { label: "Cycle 24", url: "https://lific.example.com/cycles/24" },
      rows: sampleWorkloadBriefInput().rows,
      proposal: sampleWorkloadBriefInput().proposal,
      primaryAction: sampleWorkloadBriefInput().primary_action,
      secondaryAction: sampleWorkloadBriefInput().secondary_action,
      createdAtMs: NOW,
    },
    scrubCatchupText,
  );
  assert.equal(sanitized.ok, true);

  const renderer = createRenderer(() =>
    React.createElement(ActionBriefCard, {
      agentId: "ag-1",
      host: { id: "h1" },
      theme: { colors: COLORS, fontSize: { base: 14, sm: 12.5 } },
      item: { id: "order-up-brief:cycle-24-balance", data: sanitized.brief },
    }),
  );

  let tree = renderer.render();
  assert.equal(collectNodes(tree, (n) => n.props?.testID === "action-brief-row").length, 5);
  assert.equal(collectNodes(tree, (n) => n.props?.testID === "action-brief-actor").length, 5);

  // Every Pressable meets >=44x44 tap target dimensions.
  const pressables = collectNodes(tree, (n) => n.type === "Pressable");
  for (const btn of pressables) {
    const style = flattenStyle(btn.props.style);
    assert.ok(style.minHeight >= 44 && style.minWidth >= 44, `small target: ${nodeText(btn)}`);
  }

  // Primary action uses solid green fill; secondary uses surface2 border.
  const primaryBtn = collectNodes(tree, (n) => n.props?.testID === "action-brief-primary")[0];
  const secondaryBtn = collectNodes(tree, (n) => n.props?.testID === "action-brief-secondary")[0];
  assert.equal(nodeText(primaryBtn).trim(), "Move both issues");
  assert.equal(flattenStyle(primaryBtn.props.style).backgroundColor, COLORS.statusSuccess);
  assert.equal(nodeText(secondaryBtn).trim(), "View workload");
  assert.equal(flattenStyle(secondaryBtn.props.style).backgroundColor, COLORS.surface2);

  // Secondary link opens URL.
  secondaryBtn.props.onPress({ preventDefault() {} });
  assert.deepEqual(paseoClient.__getOpenedUrls(), ["https://lific.example.com/platform/workload"]);

  // Primary button executes 1-click reply and locks into completed state.
  primaryBtn.props.onPress({ preventDefault() {} });
  await new Promise((r) => setTimeout(r, 0));
  assert.deepEqual(acts, [{ agentId: "ag-1", briefId: "cycle-24-balance", slot: "primary" }]);

  tree = renderer.render();
  const primaryAfter = collectNodes(tree, (n) => n.props?.testID === "action-brief-primary")[0];
  assert.equal(nodeText(primaryAfter).trim(), "✓ Move both issues");
  assert.equal(primaryAfter.props.disabled, true);
  renderer.unmount();
  paseoClient.__clearRpcMocks();
});

test("client/feedback TSX: promotes recommendation to 1-click green primary CTA and folds custom input", async () => {
  paseoClient.__clearRpcMocks();
  const replies = [];
  paseoClient.__setRpcMock("order-up.thread.run.reply", async (input) => {
    replies.push(input);
    return { status: "accepted" };
  });

  assert.equal(recommendationButtonLabel("Move both issues"), "Move both issues");
  assert.equal(
    recommendationButtonLabel("A very long recommendation sentence that exceeds thirty-six characters"),
    "Use recommendation",
  );

  const snapshot = {
    binding: {
      run_id: "run-1",
      owner: "tee8z",
      paseo_server_id: "srv-1",
      conversation_agent_id: "ag-1",
      workspace_id: null,
      submission_id: "sub-1",
      mode: "local",
      background_workspace_id: null,
      background_workspace_cwd: null,
      card_message_id: null,
      parent_unavailable: false,
      parent_unavailable_reason: null,
      created: "2026-12-27T17:00:00Z",
      updated: "2026-12-27T17:00:00Z",
    },
    run_id: "run-1",
    identifier: "OUOSS-70",
    target_id: "order-up",
    title: "Balance cycle workload",
    stage: "needs_you",
    attempt: 1,
    summary: "Waiting on call",
    pr_url: null,
    pr_is_draft: false,
    published_branch: null,
    checks_status: null,
    review_status: null,
    next_actions: [],
    pending_question: {
      question_id: "q-1",
      run_id: "run-1",
      attempt: 1,
      worker_agent_id: "ag-worker",
      prompt: "Should we move both overloaded issues before Friday?",
      options: ["Move both issues", "Keep current owners"],
      recommendation: "Move both issues",
      decision_kind: "ordinary",
      status: "pending",
      answer: null,
      answered_by: null,
      answered_at: null,
      reply_id: null,
      created: "2026-12-27T17:00:00Z",
      updated: "2026-12-27T17:00:00Z",
    },
    shares: [],
    attempts: [],
    events: [],
    latest_seq: 1,
    updated: "2026-12-27T17:00:00Z",
  };

  const renderer = createRenderer(() =>
    React.createElement(RunFeedback, { snapshot, colors: COLORS, hosted: false }),
  );
  let tree = renderer.render();

  // Custom TextInput is folded initially; primary green button submits recommendation in 1 click.
  assert.equal(collectNodes(tree, (n) => n.type === "TextInput").length, 0);
  const recBtn = collectNodes(tree, (n) => n.props?.testID === "feedback-primary-recommend")[0];
  assert.ok(recBtn);
  assert.equal(nodeText(recBtn).trim(), "Move both issues");
  assert.equal(flattenStyle(recBtn.props.style).backgroundColor, COLORS.statusSuccess);

  // Toggling "Custom reply" reveals the TextInput without submitting.
  const toggleBtn = collectNodes(tree, (n) => n.props?.testID === "feedback-toggle-custom")[0];
  toggleBtn.props.onPress();
  tree = renderer.render();
  assert.equal(collectNodes(tree, (n) => n.type === "TextInput").length, 1);

  // Clicking primary recommendation sends immediately in 1 click.
  const recBtn2 = collectNodes(tree, (n) => n.props?.testID === "feedback-primary-recommend")[0];
  recBtn2.props.onPress();
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(replies.length, 1);
  assert.equal(replies[0].answer, "Move both issues");

  tree = renderer.render();
  const accepted = collectNodes(tree, (n) => n.props?.testID === "feedback-accepted")[0];
  assert.match(nodeText(accepted), /Accepted · Move both issues/);
  renderer.unmount();
  paseoClient.__clearRpcMocks();
});

test("client/catchup-board TSX: renders agent-authored brief Show rows with @actor pills and 1-click commit Ask CTA", () => {
  const projects = [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }];
  const workspaces = [
    {
      id: "ws-1",
      projectId: "p1",
      projectDisplayName: "order-up",
      directory: "/repo/order-up",
      name: "order-up",
      title: "Cycle 24 workload balance",
      branch: "main",
      indicator: "idle",
    },
  ];
  const agents = decodeAgents([
    {
      key: encodeAgentGroup({
        id: "ag-brief-1",
        workspaceId: "ws-1",
        provider: "codex",
        model: "gpt-5.4",
        status: "idle",
        requiresAttention: false,
        attentionReason: null,
        title: "Cycle 24 workload balance",
        cwd: "/repo/order-up",
        lastActivityAt: new Date(NOW - 60_000).toISOString(),
        labels: {},
      }),
    },
  ]);

  const sanitized = sanitizeActionBrief(
    {
      briefId: "cycle-24-balance",
      lead: sampleWorkloadBriefInput().lead,
      rows: sampleWorkloadBriefInput().rows,
      proposal: sampleWorkloadBriefInput().proposal,
      primaryAction: sampleWorkloadBriefInput().primary_action,
      secondaryAction: sampleWorkloadBriefInput().secondary_action,
      createdAtMs: NOW - 30_000,
    },
    scrubCatchupText,
  );
  assert.equal(sanitized.ok, true);

  const andon = buildAndonBoard({ projects, workspaces, agents, board: null, builder: null, nowMs: NOW });
  const model = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board: null,
    builder: null,
    catchupState: {
      checked: {},
      receipts: {},
      briefs: { "agent:ag-brief-1": sanitized.brief },
      updatedAt: NOW,
    },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });

  const card = model.cards.find((c) => c.key === "agent:ag-brief-1");
  assert.ok(card);
  assert.equal(card.bucket, "ready_to_check");
  assert.equal(card.statusLine, "Action ready");
  assert.equal(card.artifactUrl, "https://lific.example.com/platform/workload");
  assert.equal(card.blocks?.length, 2);

  const actedCalls = [];
  const renderer = createRenderer(() =>
    React.createElement(CatchupBoard, {
      model,
      compact: true,
      c: COLORS,
      callbacks: {
        onOpenAgent: () => {},
        onOpenUrl: () => {},
        onBriefAct: (agentId, briefId, slot) => {
          actedCalls.push({ agentId, briefId, slot });
        },
      },
    }),
  );

  const tree = renderer.render();
  const cardNode = collectNodes(tree, (n) => n.props?.testID === "catchup-card-agent:ag-brief-1")[0];
  assert.ok(cardNode);
  assert.ok(collectNodes(cardNode, (n) => n.props?.testID === "catchup-show-actor").length >= 4);

  const moveBtn = collectNodes(cardNode, (n) => n.type === "Pressable").find(
    (p) => nodeText(p).trim() === "Move both issues",
  );
  assert.ok(moveBtn, "expected 1-click brief CTA on Now card");
  assert.equal(flattenStyle(moveBtn.props.style).backgroundColor, COLORS.statusSuccess);
  moveBtn.props.onPress();
  assert.deepEqual(actedCalls, [{ agentId: "ag-brief-1", briefId: "cycle-24-balance", slot: "primary" }]);

  // Ensure strictly at most ONE filled primary/commit button on the card.
  const filledButtons = collectNodes(cardNode, (n) => n.type === "Pressable").filter((p) => {
    const bg = flattenStyle(p.props.style).backgroundColor;
    return bg === COLORS.statusSuccess || bg === COLORS.accent || bg === COLORS.statusWarning;
  });
  assert.equal(filledButtons.length, 1);
  renderer.unmount();

  // A newer turn with a different turnId retires the older brief cleanly.
  const newerModel = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board: null,
    builder: null,
    catchupState: {
      checked: {},
      receipts: {
        "agent:ag-brief-1": {
          text: "Follow-up answer on a newer turn.",
          at: NOW - 10_000,
          source: "excerpt",
          turnId: "turn-2",
        },
      },
      briefs: {
        "agent:ag-brief-1": { ...sanitized.brief, turnId: "turn-1" },
      },
      updatedAt: NOW,
    },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  const newerCard = newerModel.cards.find((c) => c.key === "agent:ag-brief-1");
  assert.ok(newerCard);
  assert.equal(newerCard.statusLine, "Finished · Unseen");
  assert.equal(newerCard.receipt, "Follow-up answer on a newer turn.");
  assert.equal(newerCard.blocks, null);
});
