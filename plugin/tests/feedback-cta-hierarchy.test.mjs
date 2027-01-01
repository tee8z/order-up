import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./tsx-test-loader.mjs", import.meta.url);

const React = await import("react");
const paseoClient = await import("@getpaseo/plugin/client");
const { sanitizeCatchupBlocks, sanitizeSafeExternalLinkUrl } = await import("../shared/catchup.ts");
const { RunFeedback, recommendationButtonLabel } = await import("../client/feedback.tsx");
const { CatchupBoard } = await import("../client/catchup-board.tsx");

const NOW = Date.parse("2026-12-30T05:00:00Z");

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
  const mountedTextInputRefs = new Set();
  let lastTree = null;
  let textInputFocusCalls = 0;

  function resolveNode(node, path, activeRefs) {
    if (node === null || node === undefined || typeof node === "boolean") return null;
    if (typeof node === "string" || typeof node === "number") return String(node);
    if (Array.isArray(node)) {
      return node
        .map((child, idx) => resolveNode(child, `${path}[${idx}]`, activeRefs))
        .filter((x) => x !== null);
    }
    if (node.$$typeof !== "test.element") return null;
    if (node.type === React.Fragment) {
      return resolveNode(node.props?.children, `${path}.frag`, activeRefs);
    }
    if (typeof node.type === "function") {
      const key = `${path}:${node.type.name || "anon"}:${node.key ?? ""}`;
      if (!hookStore.has(key)) hookStore.set(key, []);
      React.__beginRender(hookStore.get(key));
      const rendered = node.type(node.props);
      return resolveNode(rendered, key, activeRefs);
    }
    if (String(node.type) === "TextInput" && node.props?.ref && typeof node.props.ref === "object") {
      activeRefs.add(node.props.ref);
      if (!node.props.ref.current) {
        node.props.ref.current = {
          focus() {
            textInputFocusCalls += 1;
          },
        };
      }
      mountedTextInputRefs.add(node.props.ref);
    }
    const rawStyle = node.props?.style;
    const resolvedStyle = typeof rawStyle === "function" ? rawStyle({ pressed: false }) : rawStyle;
    const children = resolveNode(node.props?.children, `${path}.${String(node.type)}`, activeRefs);
    return {
      type: String(node.type),
      props: { ...node.props, style: resolvedStyle },
      children: Array.isArray(children) ? children.flat(Infinity) : children === null ? [] : [children],
    };
  }

  function render() {
    const activeRefs = new Set();
    lastTree = resolveNode(renderFn(), "root", activeRefs);
    for (const ref of mountedTextInputRefs) {
      if (!activeRefs.has(ref)) {
        ref.current = null;
        mountedTextInputRefs.delete(ref);
      }
    }
    React.__flushEffects();
    return lastTree;
  }

  function unmount() {
    for (const ref of mountedTextInputRefs) {
      ref.current = null;
    }
    mountedTextInputRefs.clear();
    React.__cleanupAll(hookStore);
    hookStore.clear();
  }

  return {
    render,
    unmount,
    getTree: () => lastTree,
    getTextInputFocusCalls: () => textInputFocusCalls,
  };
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

function makeSnapshot(overrides = {}) {
  return {
    binding: {
      run_id: "run-1",
      owner: "operator",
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
      created: "2026-12-30T04:00:00Z",
      updated: "2026-12-30T04:00:00Z",
    },
    run_id: "run-1",
    identifier: "DEMO-75",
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
      created: "2026-12-30T04:00:00Z",
      updated: "2026-12-30T04:00:00Z",
    },
    shares: [],
    attempts: [],
    events: [],
    latest_seq: 1,
    updated: "2026-12-30T04:00:00Z",
    ...overrides,
  };
}

test("RunFeedback: promotes short recommendation to 1-click green CTA, folds custom reply, and locks double-send", async () => {
  paseoClient.__clearRpcMocks();
  const replies = [];
  paseoClient.__setRpcMock("order-up.thread.run.reply", async (input) => {
    replies.push(input);
    return { status: "accepted" };
  });

  assert.equal(recommendationButtonLabel("Move both issues"), "Move both issues");
  assert.equal(
    recommendationButtonLabel("A long recommendation string exceeding thirty-six characters"),
    "Use recommendation",
  );

  const renderer = createRenderer(() =>
    React.createElement(RunFeedback, { snapshot: makeSnapshot(), colors: COLORS, hosted: false }),
  );
  let tree = renderer.render();

  // Custom TextInput is folded initially; primary green button shows exact short reply.
  assert.equal(collectNodes(tree, (n) => n.type === "TextInput").length, 0);
  const recBtn = collectNodes(tree, (n) => n.props?.testID === "feedback-primary-recommend")[0];
  assert.ok(recBtn);
  assert.equal(nodeText(recBtn).trim(), "Move both issues");
  assert.equal(flattenStyle(recBtn.props.style).backgroundColor, COLORS.statusSuccess);
  assert.equal(flattenStyle(recBtn.props.style).minHeight, 44);
  assert.equal(flattenStyle(recBtn.props.style).minWidth, 44);

  // Alternate option deduplicates recommendation (only "Keep current owners" rendered as alternate).
  const buttons = collectNodes(tree, (n) => n.type === "Pressable").map((p) => nodeText(p).trim());
  assert.deepEqual(buttons, ["Move both issues", "Custom reply", "Keep current owners"]);

  // Toggle custom reply mounts TextInput and focuses it post-mount without sending.
  assert.equal(renderer.getTextInputFocusCalls(), 0);
  const toggleBtn = collectNodes(tree, (n) => n.props?.testID === "feedback-toggle-custom")[0];
  toggleBtn.props.onPress();
  tree = renderer.render();
  assert.equal(collectNodes(tree, (n) => n.type === "TextInput").length, 1);
  assert.equal(renderer.getTextInputFocusCalls(), 1, "Custom reply toggle must focus TextInput after mount");

  // Collapse composer again, then select alternate option -> opens composer, prefills draft, and focuses post-mount.
  const hideBtn = collectNodes(tree, (n) => n.props?.testID === "feedback-toggle-custom")[0];
  hideBtn.props.onPress();
  tree = renderer.render();
  assert.equal(collectNodes(tree, (n) => n.type === "TextInput").length, 0);
  assert.equal(renderer.getTextInputFocusCalls(), 1);

  const altOptionBtn = collectNodes(tree, (n) => n.type === "Pressable").find(
    (p) => nodeText(p).trim() === "Keep current owners",
  );
  assert.ok(altOptionBtn);
  altOptionBtn.props.onPress();
  tree = renderer.render();
  const mountedInput = collectNodes(tree, (n) => n.type === "TextInput")[0];
  assert.ok(mountedInput);
  assert.equal(mountedInput.props.value, "Keep current owners");
  assert.equal(renderer.getTextInputFocusCalls(), 2, "Alternate option must focus TextInput after mount");

  // Clicking primary recommendation sends immediately once and distinguishes delivery from task completion.
  const recBtn2 = collectNodes(tree, (n) => n.props?.testID === "feedback-primary-recommend")[0];
  recBtn2.props.onPress();
  recBtn2.props.onPress();
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(replies.length, 1);
  assert.equal(replies[0].answer, "Move both issues");

  tree = renderer.render();
  const sent = collectNodes(tree, (n) => n.props?.testID === "feedback-sent")[0];
  assert.match(nodeText(sent), /Answer sent · Move both issues/);
  renderer.unmount();
  paseoClient.__clearRpcMocks();
});

test("RunFeedback: long recommendation displays exact text before Use recommendation; protected and hosted stay read-only", () => {
  paseoClient.__clearRpcMocks();
  const longRec = "Reassign Search migration from Tomás to Marcus and API rate limits from Dana to Priya";

  // 1. Long recommendation displays full text above "Use recommendation" button.
  const longSnap = makeSnapshot({
    pending_question: {
      ...makeSnapshot().pending_question,
      recommendation: longRec,
      options: [],
    },
  });
  const longRenderer = createRenderer(() =>
    React.createElement(RunFeedback, { snapshot: longSnap, colors: COLORS, hosted: false }),
  );
  const longTree = longRenderer.render();
  const recText = collectNodes(longTree, (n) => n.props?.testID === "feedback-recommended-text")[0];
  assert.match(nodeText(recText), /Reassign Search migration/);
  const recBtn = collectNodes(longTree, (n) => n.props?.testID === "feedback-primary-recommend")[0];
  assert.equal(nodeText(recBtn).trim(), "Use recommendation");
  longRenderer.unmount();

  // 2. Protected decision_kind hides all inline reply buttons.
  const protectedSnap = makeSnapshot({
    pending_question: {
      ...makeSnapshot().pending_question,
      decision_kind: "production_release",
    },
  });
  const protectedRenderer = createRenderer(() =>
    React.createElement(RunFeedback, { snapshot: protectedSnap, colors: COLORS, hosted: false }),
  );
  const protectedTree = protectedRenderer.render();
  assert.equal(collectNodes(protectedTree, (n) => n.type === "Pressable").length, 0);
  protectedRenderer.unmount();

  // 3. Hosted mode renders reference guidance only, zero inline buttons.
  const hostedRenderer = createRenderer(() =>
    React.createElement(RunFeedback, { snapshot: makeSnapshot(), colors: COLORS, hosted: true }),
  );
  const hostedTree = hostedRenderer.render();
  assert.equal(collectNodes(hostedTree, (n) => n.type === "Pressable").length, 0);
  assert.match(nodeText(hostedTree), /question_id=q-1/);
  hostedRenderer.unmount();

  // 4. Case-sensitive options differing only by capitalization are preserved alongside recommendation.
  const caseSnap = makeSnapshot({
    pending_question: {
      ...makeSnapshot().pending_question,
      recommendation: "main",
      options: ["main", "Main"],
    },
  });
  const caseRenderer = createRenderer(() =>
    React.createElement(RunFeedback, { snapshot: caseSnap, colors: COLORS, hosted: false }),
  );
  const caseTree = caseRenderer.render();
  const caseButtons = collectNodes(caseTree, (n) => n.type === "Pressable").map((p) => nodeText(p).trim());
  assert.deepEqual(caseButtons, ["main", "Custom reply", "Main"]);
  caseRenderer.unmount();
});

test("CatchupBoard & sanitizeCatchupBlocks: rich Show rows scrub secrets/URLs and cards enforce single primary CTA", () => {
  const blocks = sanitizeCatchupBlocks([
    {
      id: "workload",
      revision: 1,
      type: "show",
      variant: "metric",
      rows: [
        {
          label: "Tomás",
          value: "5 in progress",
          secondary: "2 completed",
          actor: "@Tomás Rivera",
          url: "https://lific.example.com/u/tomas",
          tone: "warning",
        },
        {
          label: "Secret",
          value: "token=ghp_123456789012345678901234567890123456",
          secondary: "/home/alice/private",
          actor: "@Dana",
          url: "http://127.0.0.1:8741/admin",
        },
      ],
    },
    {
      id: "approve-pass",
      revision: 1,
      type: "ask",
      prompt: "Verified head is ready for landing approval.",
      actionLabel: "Approve head",
      actionKind: "approve_pass",
      tone: "commit",
    },
  ]);

  assert.equal(blocks.length, 2);
  assert.equal(blocks[0].rows[0].actor, "@Tomás Rivera");
  assert.equal(blocks[0].rows[0].url, "https://lific.example.com/u/tomas");
  assert.doesNotMatch(blocks[0].rows[1].value, /ghp_/);
  assert.doesNotMatch(blocks[0].rows[1].secondary ?? "", /\/home\/alice/);
  assert.match(blocks[0].rows[1].secondary ?? "", /\[path\]/);
  assert.equal(blocks[0].rows[1].url, undefined, "loopback URL must be stripped");
  assert.equal(blocks[1].tone, "commit");

  const card = {
    key: "pass:run-99",
    bucket: "ready_to_check",
    priority: 0,
    containerKey: "order-up",
    containerLabel: "order-up",
    actor: { name: "The Pass", badge: "queued", kind: "station" },
    title: "PR #350 · Ready to land",
    subtitle: null,
    context: "abcdef123456",
    statusLine: "The Pass #1 · queued",
    statusTone: "warning",
    receipt: "Verified head ready.",
    receiptSource: "status",
    activityMs: NOW - 60_000,
    ageText: "1m ago",
    unseen: true,
    canCheck: false,
    checkedAtMs: null,
    agentId: null,
    runId: "run-99",
    issueRef: "DEMO-75",
    issueId: 75,
    prUrl: "https://github.com/example/order-up/pull/350",
    artifactUrl: null,
    action: "approve_pass",
    passHead: "abcdef123456",
    hasHistory: true,
    openBuilder: true,
    openHealth: true,
    blocks,
  };

  const model = {
    cards: [card],
    byBucket: {
      needs_you: [],
      ready_to_check: [card],
      in_progress: [],
      done_today: [],
    },
    counts: { needs_you: 0, ready_to_check: 1, in_progress: 0, done_today: 0 },
    catchupCount: 1,
    stoppedCount: 0,
    waitingCount: 1,
    movingCount: 0,
    totalCount: 1,
    nowMs: NOW,
    oldestWaiting: null,
    stalledActiveCount: 0,
  };

  const openedUrls = [];
  const approved = [];
  const renderer = createRenderer(() =>
    React.createElement(CatchupBoard, {
      model,
      compact: true,
      c: COLORS,
      callbacks: {
        onApprovePass: (runId, head) => approved.push({ runId, head }),
        onOpenBuilder: () => {},
        onOpenHealth: () => {},
        onOpenUrl: (url) => openedUrls.push(url),
      },
    }),
  );

  const tree = renderer.render();
  const cardNode = collectNodes(tree, (n) => n.props?.testID === "catchup-card-pass:run-99")[0];
  assert.ok(cardNode);
  assert.equal(collectNodes(cardNode, (n) => n.props?.testID === "catchup-show-actor").length, 2);

  // Strictly ONE filled primary/commit button on the card; Open Builder & Inspect in Health downgrade to subtle.
  const pressables = collectNodes(cardNode, (n) => n.type === "Pressable");
  const filledButtons = pressables.filter((p) => {
    const bg = flattenStyle(p.props.style).backgroundColor;
    return bg === COLORS.statusSuccess || bg === COLORS.accent || bg === COLORS.statusWarning;
  });
  assert.equal(filledButtons.length, 1);
  assert.equal(nodeText(filledButtons[0]).trim(), "Approve head");
  assert.equal(flattenStyle(filledButtons[0].props.style).backgroundColor, COLORS.statusSuccess);

  // Clicking Approve head and inline row URL both work cleanly.
  filledButtons[0].props.onPress();
  assert.deepEqual(approved, [{ runId: "run-99", head: "abcdef123456" }]);
  const rowLink = pressables.find((p) => nodeText(p).trim() === "↗");
  assert.ok(rowLink);
  rowLink.props.onPress();
  assert.deepEqual(openedUrls, ["https://lific.example.com/u/tomas"]);
  renderer.unmount();
});

test("sanitizeSafeExternalLinkUrl: rejects query/fragment credentials, double-encoding, form-encoded values, invalid UTF-8 escapes, userinfo, and loopback while allowing benign links", () => {
  assert.equal(
    sanitizeSafeExternalLinkUrl("https://lific.example.com/u/tomas?tab=workload&q=search+migration#summary"),
    "https://lific.example.com/u/tomas?tab=workload&q=search+migration#summary",
  );
  assert.equal(
    sanitizeSafeExternalLinkUrl("https://example.com/report?growth=50%25"),
    "https://example.com/report?growth=50%25",
  );
  for (const unsafeUrl of [
    "https://example.com/report?access_token=secret123",
    "https://example.com/report?tab=1&api_key=abc999",
    "https://example.com/report?tab=1;api_key=abc999",
    "https://example.com/report#id_token=eyJhbGciOiJIUzI1NiJ9.payload.sig",
    "https://example.com/#/callback?id_token=secret123",
    "https://example.com/#/auth/done?tab=1&access_token=secret123",
    "https://example.com/#/callback?q=Bearer+exampleCredential",
    "https://example.com/report?tab=%23#session%3Dabc",
    "https://example.com/#foo%26access_token%3Dsecret",
    "https://example.com/#tab=1;token=rawsecret",
    "https://example.com/report#token=rawsecret",
    "https://example.com/report?q=ghp_123456789012345678901234567890123456",
    "https://example.com/report?q=%67hp_123456789012345678901234567890123456",
    "https://example.com/report?q=%2567hp_123456789012345678901234567890123456",
    "https://example.com/report?%2561ccess_token=secret123",
    "https://example.com/%ZZ?q=%67hp_123456789012345678901234567890123456",
    "https://example.com/%ZZ/report",
    "https://example.com/report?q=%FF",
    "https://example.com/report?q=%C0%AF",
    "https://example.com/report?q=%25FF",
    "https://user:pass@example.com/report",
    "http://127.0.0.1:8741/admin",
  ]) {
    assert.equal(sanitizeSafeExternalLinkUrl(unsafeUrl), null, `must reject: ${unsafeUrl}`);
  }
});

test("CatchupBoard: mixed Ask + Unstick, Open-thread Ask + approve_pass footer, and label-preserving secondary rows", () => {
  const mixedBlocks = sanitizeCatchupBlocks([
    {
      id: "metrics",
      revision: 1,
      type: "show",
      variant: "metric",
      rows: [
        {
          label: "Search",
          value: "5",
          secondary: "2 completed",
          url: "https://example.com/report?access_token=leaked",
        },
      ],
    },
    {
      id: "ask-open",
      revision: 1,
      type: "ask",
      prompt: "Review thread before landing.",
      actionLabel: "Open thread",
      actionKind: "open",
      tone: "primary",
    },
    {
      id: "unstick-auth",
      revision: 1,
      type: "unstick",
      kind: "access",
      prompt: "Grant access to external runner.",
      actionLabel: "Sign in",
      url: "https://example.com/auth",
    },
  ]);
  // Credentialed Show row URL must be stripped at sanitization time.
  assert.equal(mixedBlocks[0].rows[0].url, undefined);

  const card = {
    key: "mixed:run-101",
    bucket: "needs_you",
    priority: 0,
    containerKey: "order-up",
    containerLabel: "order-up",
    actor: { name: "Order Up", kind: "station" },
    title: "Mixed block and footer actions",
    subtitle: null,
    context: "DEMO-76",
    statusLine: "Needs call",
    statusTone: "warning",
    receipt: "Waiting on review.",
    receiptSource: "status",
    activityMs: NOW - 60_000,
    ageText: "1m ago",
    unseen: true,
    canCheck: false,
    checkedAtMs: null,
    agentId: "ag-mixed-1",
    runId: "run-101",
    issueRef: "DEMO-76",
    issueId: 76,
    prUrl: null,
    artifactUrl: null,
    action: "approve_pass",
    passHead: "abcdef123456",
    hasHistory: false,
    openBuilder: true,
    openHealth: true,
    blocks: mixedBlocks,
  };

  const model = {
    cards: [card],
    byBucket: { needs_you: [card], ready_to_check: [], in_progress: [], done_today: [] },
    counts: { needs_you: 1, ready_to_check: 0, in_progress: 0, done_today: 0 },
    catchupCount: 1,
    stoppedCount: 0,
    waitingCount: 1,
    movingCount: 0,
    totalCount: 1,
    nowMs: NOW,
    oldestWaiting: null,
    stalledActiveCount: 0,
  };

  const renderer = createRenderer(() =>
    React.createElement(CatchupBoard, {
      model,
      compact: true,
      c: COLORS,
      callbacks: {
        onOpenAgent: () => {},
        onApprovePass: () => {},
        onOpenBuilder: () => {},
        onOpenHealth: () => {},
        onOpenUrl: () => {},
      },
    }),
  );

  const tree = renderer.render();
  const cardNode = collectNodes(tree, (n) => n.props?.testID === "catchup-card-mixed:run-101")[0];
  assert.ok(cardNode);

  // Label is preserved on secondary-only rows without an actor.
  const labelNode = collectNodes(cardNode, (n) => n.props?.testID === "catchup-show-label")[0];
  assert.ok(labelNode, "expected label on rich row without actor");
  assert.match(nodeText(labelNode), /Search/);
  assert.match(nodeText(cardNode), /5/);
  assert.match(nodeText(cardNode), /2 completed/);

  // Strictly ONE filled CTA across Ask ("Open thread"), URL-backed Unstick ("Sign in"),
  // and footer ("Approve head", "Open Builder", "Inspect in Health").
  const pressables = collectNodes(cardNode, (n) => n.type === "Pressable");
  const filledButtons = pressables.filter((p) => {
    const bg = flattenStyle(p.props.style).backgroundColor;
    return bg === COLORS.statusSuccess || bg === COLORS.accent || bg === COLORS.statusWarning;
  });
  assert.equal(filledButtons.length, 1);
  assert.equal(nodeText(filledButtons[0]).trim(), "Open thread");

  // Competing actions remain clickable as subtle buttons.
  const signInBtn = pressables.find((p) => nodeText(p).trim() === "Sign in");
  const approveBtn = pressables.find((p) => nodeText(p).trim() === "Approve head");
  assert.ok(signInBtn && approveBtn);
  assert.equal(flattenStyle(signInBtn.props.style).backgroundColor, "transparent");
  assert.equal(flattenStyle(approveBtn.props.style).backgroundColor, "transparent");
  renderer.unmount();
});

const { Expediter } = await import("../client/expediter.tsx");
const tick = () => new Promise((resolve) => setImmediate(resolve));

function deck(t) {
  paseoClient.__clearRpcMocks();
  const items = ["A", "B", "C", "D"].map((runId) => ({
    runId,
    action: runId === "C" ? "publish" : "decide",
    stage: "needs_you",
    title: "Task " + runId,
  }));
  const visible = items.slice(0, 3).concat(items[1]);
  const renderer = createRenderer(() =>
    React.createElement(Expediter, { items, visible, c: COLORS, refresh() {}, openTask() {}, openAgent() {} }),
  );
  t.after(() => {
    renderer.unmount();
    paseoClient.__clearRpcMocks();
  });
  const button = (label) =>
    collectNodes(renderer.render(), (n) => n.props?.accessibilityLabel === label)[0]?.props;
  const tap = (label) => {
    const props = button(label);
    assert.ok(props && !props.disabled, label + " should be actionable");
    props.onPress();
  };
  return { button, tap, render: renderer.render, text: () => nodeText(renderer.render()), visible };
}

test("Expediter only suggests on review, skips and returns to a draft, sends once and advances", async (t) => {
  const { tap, button, render, text, visible } = deck(t);
  const requests = [],
    replies = [];
  paseoClient.__setRpcMock("order-up.expediter.question", async ({ runId }) => {
    requests.push(runId);
    return {
      prompt: "Question " + runId,
      revision: runId,
      mode: "chat",
      conversation: "origin",
      options: [],
      recommendation: runId === "B" ? "Keep owners" : null,
    };
  });
  paseoClient.__setRpcMock("order-up.expediter.advice", async () => ({
    answer: "Split the work",
    reason: "Both are overloaded.",
    alternatives:["Move one issue","Keep owners"],
  }));
  paseoClient.__setRpcMock("order-up.expediter.answer", async (input) => {
    replies.push(input);
    return "sent";
  });
  assert.match(text(), /Review 2 questions/);
  assert.equal(requests.length, 0);
  tap("Review 2 questions");
  render();
  await tick();
  assert.match(text(), /Question 1 of 2.*Question A.*Model recommendation.*Split the work.*Both are overloaded/);
  tap("Review answers");
  collectNodes(render(), (n) => n.type === "TextInput")[0].props.onChangeText("Change priority");
  tap("Skip");
  render();
  await tick();
  assert.match(text(), /Question B.*Keep owners/);
  assert.doesNotMatch(text(), /Change priority/);
  visible.reverse();
  assert.match(text(), /Question B/);
  tap("Previous");
  render();
  await tick();
  assert.equal(collectNodes(render(), (n) => n.type === "TextInput")[0].props.value, "Change priority");
  assert.deepEqual(replies, []);
  tap("Back to question");
  tap("Review answers");
  assert.ok(button("Choose answer Keep owners"));
  tap("Choose answer Move one issue");
  assert.equal(collectNodes(render(), (n) => n.type === "TextInput")[0].props.value,"Move one issue");
  tap("Recommended answer Split the work");
  assert.deepEqual(replies, []);
  const send = button("Send answer");
  send.onPress();
  send.onPress();
  assert.equal(button("Skip").disabled, true);
  await tick();
  render();
  await tick();
  assert.deepEqual(replies, [{ runId: "A", revision: "A", answer: "Split the work" }]);
  assert.match(text(), /Sent to the original chat.*Question B/);
});

test("Expediter stays on a stale question, keeps hosted answers out of direct RPC and treats unbound runs as read only", async (t) => {
  const { tap, button, render, text } = deck(t);
  const direct = [];
  paseoClient.__setRpcMock("order-up.expediter.question", async ({ runId }) => ({
    prompt: "Question " + runId,
    revision: runId,
    mode: runId === "A" ? "direct" : "inspect",
    conversation: null,
    direct: runId === "A" ? { kind: "question", questionId: "old" } : null,
    options: ["Leave as is"],
  }));
  paseoClient.__setRpcMock("order-up.expediter.advice", async () => {
    throw new Error("private detail");
  });
  paseoClient.__setRpcMock("order-up.thread.run.reply", async (input) => {
    direct.push(input);
    return { status: "stale" };
  });
  tap("Review 2 questions");
  render();
  await tick();
  assert.match(text(), /Recommendation unavailable/);
  tap("Review answers");
  collectNodes(render(), (n) => n.type === "TextInput")[0].props.onChangeText("  Another answer ");
  tap("Send answer");
  await tick();
  assert.deepEqual(direct, [{ target: { kind: "question", questionId: "old" }, answer: "Another answer" }]);
  assert.match(text(), /Question A.*question changed/);
  assert.doesNotMatch(text(), /private detail/);
  tap("Skip");
  render();
  await tick();
  assert.match(text(), /Read only.*No linked chat/);
  assert.ok(button("Reload"));
  assert.doesNotMatch(text(), /recommendation/i);
  assert.equal(button("Review answers"), undefined);
  assert.equal(button("Send recommendation"), undefined);
});

test("Expediter caps choices, honors supplied options, and never pads a binary or open question", async ()=>{
  const {answerChoices}=await import("../shared/expediter.ts");
  const model={answer:"Yes",reason:"Fits",alternatives:["Maybe","Later"]};
  assert.deepEqual(answerChoices({options:["yes","No"]},model),["Yes","No"]);
  assert.deepEqual(answerChoices({options:[]},{...model,alternatives:[]}),["Yes"]);
  assert.deepEqual(answerChoices({options:[]},null),[]);
  assert.deepEqual(answerChoices({options:["A","B","C","D"]},null),["A","B","C"]);
});

test("phone keeps the exact head approval on a grouped Now card and disables it while pending", async () => {
  const { buildAndonBoard } = await import("../client/andon-view.ts");
  const { buildCatchupBoard } = await import("../client/catchup-view.ts");
  const { focusBoard } = await import("../client/focus.ts");
  const head = "abc12345".repeat(5);
  const input = {
    nowMs: NOW, projects: [], workspaces: [], agents: [], builder: null,
    board: { pending: false, projects: [], unfiled: [], needsYou: [{
      key: "ready", runId: "run", action: "publish", stage: "ready", section: "now",
      title: "Publish candidate", issueRef: null, reason: "Ready", owner: "owner",
    }] },
    gitQueue: [{ run_id: "run", source_head: head, source_ref: "topic", target_ref: "main",
      target: "demo", state: "approval", can_approve: true }],
  };
  const board = buildCatchupBoard({ ...input, andon: buildAndonBoard(input) });
  const { model } = focusBoard(board, new Map(), "now");
  assert.equal(model.cards.length, 1);
  const approvals = [];
  let pending = new Set();
  const renderer = createRenderer(() => React.createElement(CatchupBoard, {
    model, compact: true, c: COLORS,
    callbacks: { section: "now", approvingRunIds: pending, onApprovePass: (...args) => approvals.push(args) },
  }));
  const buttons = label => collectNodes(renderer.render(), n => n.type === "Pressable" && nodeText(n).trim() === label);
  assert.equal(buttons("Approve head").length, 1);
  buttons("Approve head")[0].props.onPress();
  assert.deepEqual(approvals, [["run", head]]);
  pending = new Set(["run", "other"]);
  assert.equal(buttons("Submitting…")[0].props.disabled, true);
  renderer.unmount();
});
