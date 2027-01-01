import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./tsx-test-loader.mjs", import.meta.url);

const React = await import("react");
const { buildAndonBoard, decodeAgents, encodeAgentGroup } = await import("../client/andon-view.ts");
const { buildCatchupBoard } = await import("../client/catchup-view.ts");
const { createCatchupBoardActions, createCatchupStore } = await import("../client/catchup-store.ts");
const { CatchupBoard } = await import("../client/catchup-board.tsx");
const { builderSummary } = await import("../shared/builder-board.ts");

const NOW = Date.parse("2026-12-26T10:00:00Z");
const DAY_START = Date.parse("2026-12-26T05:00:00Z");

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

/**
 * Deterministic stateful tree renderer for CatchupBoard TSX tests.
 * Keeps component hook state across re-renders by component path so real clicks on
 * phone pills, swim-lane toggles, and card actions work end-to-end.
 */
function createRenderer(renderFn) {
  const hookStore = new Map();
  let lastTree = null;
  let externalUpdates = 0;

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
      React.__beginRender(hookStore.get(key), () => {
        externalUpdates += 1;
      });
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

  return { render, unmount, getTree: () => lastTree, getExternalUpdates: () => externalUpdates };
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

function makeTypedFixtures({ includeNullMovedPr = true } = {}) {
  const projects = [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }];
  const workspaces = [
    {
      id: "ws-1",
      projectId: "p1",
      projectDisplayName: "order-up",
      directory: "/repo/order-up",
      name: "order-up",
      title: "Fix catch-up state consistency",
      branch: "feat/ouoss-48",
      indicator: "idle",
    },
  ];
  const agents = decodeAgents([
    {
      key: encodeAgentGroup({
        id: "ag-fin-1",
        workspaceId: "ws-1",
        provider: "codex",
        model: "gpt-5.4",
        status: "idle",
        requiresAttention: true,
        attentionReason: "finished",
        title: "Finished agent turn A",
        cwd: "/repo/order-up",
        lastActivityAt: new Date(NOW - 5 * 60_000).toISOString(),
        labels: {},
      }),
    },
    {
      key: encodeAgentGroup({
        id: "ag-fin-2",
        workspaceId: "ws-1",
        provider: "claude",
        model: "claude-opus-4",
        status: "idle",
        requiresAttention: true,
        attentionReason: "finished",
        title: "Finished agent turn B",
        cwd: "/repo/order-up",
        lastActivityAt: new Date(NOW - 4 * 60_000).toISOString(),
        labels: {},
      }),
    },
    {
      key: encodeAgentGroup({
        id: "ag-stale-live",
        workspaceId: "ws-1",
        provider: "codex",
        model: "gpt-5.4",
        status: "idle",
        requiresAttention: false,
        attentionReason: null,
        title: "Stale gate with live agent",
        cwd: "/repo/order-up",
        lastActivityAt: new Date(NOW - 10 * 60_000).toISOString(),
        labels: {},
      }),
    },
  ]);

  const board = {
    projects: [
      {
        key: "order-up",
        label: "order-up",
        repositories: ["tee8z/order-up"],
        needsYouCount: 0,
        workstreams: includeNullMovedPr
          ? [
              {
                issueRef: "OUOSS-48",
                issueId: 48,
                title: "Timeless PR row",
                status: "active",
                stage: "pr",
                track: {
                  stage: "pr",
                  index: 4,
                  stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"],
                },
                needsYou: false,
                runId: "run-pr-48",
                attempt: 1,
                deployedTo: null,
                movedAt: null,
                prs: ["https://github.com/tee8z/order-up/pull/300"],
                tracked: true,
                laneRuns: [],
              },
            ]
          : [],
      },
    ],
    unfiled: [],
    needsYou: [],
    needsYouCount: 0,
    observed: new Date(NOW).toISOString(),
    pending: false,
  };

  const builder = builderSummary.parse({
    reachable: true,
    url: "http://127.0.0.1:8741/",
    running: 0,
    waiting: 0,
    recentGates: [],
    staleGates: [
      {
        project: "tee8z/order-up",
        title: "Orphaned builder gate",
        owner: "lab-job-orphan",
        place: "gate/main",
        minutes: 20,
        agentId: null,
      },
      {
        project: "tee8z/order-up",
        title: "Live-agent builder gate",
        owner: "lab-job-live",
        place: "gate/pr",
        minutes: 10,
        agentId: "ag-stale-live",
      },
    ],
    witnessAlerts: [
      {
        agentId: "ag-witness-orphan",
        kind: "thrashing",
        project: "order-up",
        title: "Repeated flaky check",
        summary: "Flaky suite in order-up",
        model: "codex/gpt-5.4",
        failStreak: 4,
        minutes: 15,
      },
    ],
  });

  const andon = buildAndonBoard({
    projects,
    workspaces,
    agents,
    board,
    builder,
    nowMs: NOW,
  });

  return { projects, workspaces, agents, board, builder, andon };
}

test("OUOSS-48 TSX: Open Builder, Inspect in Health, zero duplicate buttons, and >=44px mobile/desktop tap targets", () => {
  const { workspaces, agents, board, builder, andon } = makeTypedFixtures();
  const model = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board,
    builder,
    catchupState: { checked: {}, receipts: {}, updatedAt: NOW },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });

  let builderClicks = 0;
  const healthProjects = [];
  const openedAgents = [];

  for (const compact of [false, true]) {
    builderClicks = 0;
    healthProjects.length = 0;
    openedAgents.length = 0;

    const renderer = createRenderer(() =>
      React.createElement(CatchupBoard, {
        model,
        compact,
        c: COLORS,
        callbacks: {
          onOpenBuilder: () => {
            builderClicks += 1;
          },
          onOpenHealth: (project) => {
            healthProjects.push(project ?? null);
          },
          onOpenAgent: (agentId) => {
            openedAgents.push(agentId);
          },
          onCheck: () => {},
          onUncheck: () => {},
          onDismissEscalation: () => {},
          onOpenUrl: () => {},
        },
      }),
    );

    const tree = renderer.render();
    const pressables = collectNodes(tree, (n) => n.type === "Pressable");
    assert.ok(pressables.length > 0);

    // Every rendered Pressable must meet >= 44px touch target height, and compact mode must
    // never emit fixed widths exceeding the 390px phone viewport.
    for (const btn of pressables) {
      const style = flattenStyle(btn.props.style);
      assert.ok(
        typeof style.minHeight === "number" && style.minHeight >= 44,
        `compact=${compact}: Pressable "${btn.props.accessibilityLabel || nodeText(btn)}" missing minHeight>=44`,
      );
    }
    if (compact) {
      // Audit 390px compact phone layout safety:
      // 1. No fixed width/minWidth > 390.
      // 2. Top-level control strip, tablist, and card action rows wrap cleanly (`flexWrap: "wrap"`).
      // 3. No horizontal flex row accumulates unwrapped fixed widths > 390.
      const allNodes = collectNodes(tree, () => true);
      for (const n of allNodes) {
        const style = flattenStyle(n.props?.style);
        if (typeof style.width === "number") {
          assert.ok(style.width <= 390, `compact node width ${style.width} exceeds 390px phone viewport`);
        }
        if (typeof style.minWidth === "number") {
          assert.ok(style.minWidth <= 390, `compact node minWidth ${style.minWidth} exceeds 390px phone viewport`);
        }
        if (style.flexDirection === "row" && style.flexWrap !== "wrap") {
          const fixedSum = (n.children ?? []).reduce((sum, child) => {
            if (!child || typeof child === "string") return sum;
            const cs = flattenStyle(child.props?.style);
            return sum + (typeof cs.width === "number" ? cs.width : 0);
          }, 0);
          assert.ok(
            fixedSum <= 390,
            `unwrapped compact row cumulative fixed width ${fixedSum} exceeds 390px`,
          );
        }
      }
      const tablist = collectNodes(tree, (n) => n.props?.accessibilityRole === "tablist")[0];
      assert.ok(tablist, "compact mode must render phone filter tablist");
      assert.equal(flattenStyle(tablist.props.style).flexWrap, "wrap");

      // Every card action button meets >=44x44 tap target dimensions.
      const cardActionBtns = collectNodes(
        tree,
        (n) => typeof n.props?.testID === "string" && n.props.testID.startsWith("catchup-card-"),
      ).flatMap((card) => collectNodes(card, (n) => n.type === "Pressable"));
      for (const btn of cardActionBtns) {
        const style = flattenStyle(btn.props.style);
        assert.ok(style.minHeight >= 44 && style.minWidth >= 44, "card action button must be >=44x44");
      }
    }

    // Real Open Builder button works on stale_gate card.
    const builderBtns = pressables.filter((n) => nodeText(n).trim() === "Open Builder");
    assert.equal(builderBtns.length, 2, `compact=${compact}: both stale_gate cards should render Open Builder`);
    builderBtns[0].props.onPress();
    assert.equal(builderClicks, 1);

    // Real Inspect in Health button passes card.healthProject ("order-up").
    const healthBtns = pressables.filter((n) => nodeText(n).trim() === "Inspect in Health");
    assert.equal(healthBtns.length, 1, `compact=${compact}: witness card should render Inspect in Health`);
    healthBtns[0].props.onPress();
    assert.deepEqual(healthProjects, ["order-up"]);

    // Verify no card renders duplicate button labels (e.g. live-agent stale_gate must not duplicate Open thread).
    const cardNodes = collectNodes(
      tree,
      (n) => typeof n.props?.testID === "string" && n.props.testID.startsWith("catchup-card-"),
    );
    for (const cardNode of cardNodes) {
      const labels = collectNodes(cardNode, (n) => n.type === "Pressable").map((p) =>
        nodeText(p).trim(),
      );
      assert.equal(
        new Set(labels).size,
        labels.length,
        `compact=${compact}: duplicate buttons on ${cardNode.props.testID}: ${labels.join(", ")}`,
      );
    }

    // Clicking Open thread on the live-agent stale_gate invokes onOpenAgent.
    const openThreadBtn = pressables.find((n) => nodeText(n).trim() === "Open thread");
    assert.ok(openThreadBtn);
    openThreadBtn.props.onPress();
    assert.deepEqual(openedAgents, ["ag-stale-live"]);
  }
});

test("OUOSS-66 TSX: compact Check and Done tabs expose the selected filter and show only its cards", () => {
  const model = buildCatchupBoard({
    ...makeTypedFixtures({ includeNullMovedPr: false }),
    catchupState: { checked: { "agent:ag-fin-2": NOW }, receipts: {}, updatedAt: NOW },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  const renderer = createRenderer(() =>
    React.createElement(CatchupBoard, { model, compact: true, c: COLORS, callbacks: {} }),
  );

  function renderTabs(expected) {
    const tree = renderer.render();
    const tabs = collectNodes(tree, (n) => n.props?.accessibilityRole === "tab");
    assert.equal(tabs.filter((tab) => tab.props.accessibilityLabel === expected).length, 1, expected);
    for (const { props } of tabs) {
      const selected = props.accessibilityLabel === expected;
      assert.equal(props["aria-selected"], selected, props.accessibilityLabel);
      assert.equal(props.accessibilityState.selected, selected, props.accessibilityLabel);
    }
    return tabs;
  }

  const cardIds = new Set(model.cards.map((card) => `catchup-card-${card.key}`));
  let tabs = renderTabs(`Catch up, ${model.catchupCount}`);
  for (const [label, agent] of [
    ["Check, 1", "ag-fin-1"],
    ["Done, 1", "ag-fin-2"],
    ["Check, 1", "ag-fin-1"],
  ]) {
    const tab = tabs.find((node) => node.props.accessibilityLabel === label);
    assert.ok(tab, label);
    tab.props.onPress();
    tabs = renderTabs(label);
    const cards = collectNodes(renderer.getTree(), (n) => cardIds.has(n.props?.testID));
    assert.deepEqual(cards.map((card) => card.props.testID), [`catchup-card-agent:${agent}`]);
  }
  renderer.unmount();
});

test("OUOSS-48 TSX: catch-up load errors surface banners with Retry, disable check while unavailable, and suppress false All caught up", () => {
  const { workspaces, agents, board, builder, andon } = makeTypedFixtures();
  const nonEmptyModel = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board,
    builder,
    catchupState: null,
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  const emptyModel = buildCatchupBoard({
    andon: {
      attention: [],
      inFlight: [],
      projects: [],
      activeProjects: [],
      clearProjects: [],
      stoppedCount: 0,
      decisionCount: 0,
      movingCount: 0,
      waitingCount: 0,
      overallSignal: "clear",
    },
    agents: [],
    workspaces: [],
    board: null,
    builder: null,
    catchupState: null,
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });

  // 1. Non-empty board with initial catchupState error + server error:
  //    both banners visible, Retry fires callback, Checked buttons disabled, error banner flexShrink/minWidth safe.
  let retries = 0;
  const renderer = createRenderer(() =>
    React.createElement(CatchupBoard, {
      model: nonEmptyModel,
      compact: true,
      errorText: "Connect to order-up-server above to load kitchen workstreams.",
      catchupErrorText: "daemon offline",
      catchupHasLoaded: false,
      c: COLORS,
      callbacks: {
        onCheck: () => {},
        onUncheck: () => {},
        onRetryCatchup: () => {
          retries += 1;
        },
      },
    }),
  );
  const tree = renderer.render();
  const catchupBanner = collectNodes(tree, (n) => n.props?.testID === "catchup-error-banner")[0];
  assert.ok(catchupBanner, "catchup-error-banner must render even when cards exist");
  assert.match(nodeText(catchupBanner), /Catch-up state unavailable/);
  assert.match(nodeText(catchupBanner), /daemon offline/);
  const bannerStyle = flattenStyle(catchupBanner.props.style);
  assert.equal(bannerStyle.flexWrap, "wrap");

  const boardBanner = collectNodes(tree, (n) => n.props?.testID === "catchup-board-error-banner")[0];
  assert.ok(boardBanner, "errorText must remain visible when model.cards.length > 0");

  const retryBtn = collectNodes(catchupBanner, (n) => n.type === "Pressable")[0];
  assert.ok(retryBtn);
  assert.equal(nodeText(retryBtn).trim(), "Retry");
  retryBtn.props.onPress();
  assert.equal(retries, 1);

  const checkBtns = collectNodes(
    tree,
    (n) => n.type === "Pressable" && nodeText(n).trim() === "✓ Checked",
  );
  assert.ok(checkBtns.length >= 2);
  for (const btn of checkBtns) {
    assert.equal(btn.props.disabled, true, "Checked buttons must be disabled after a read error");
  }

  // 2. Empty board with catchupErrorText must NOT render "✓ All caught up".
  const emptyErrRenderer = createRenderer(() =>
    React.createElement(CatchupBoard, {
      model: emptyModel,
      compact: false,
      catchupErrorText: "RPC failed",
      catchupHasLoaded: false,
      c: COLORS,
      callbacks: { onRetryCatchup: () => {} },
    }),
  );
  const emptyErrTree = emptyErrRenderer.render();
  assert.equal(collectNodes(emptyErrTree, (n) => n.props?.testID === "catchup-all-caught-up").length, 0);
  assert.equal(collectNodes(emptyErrTree, (n) => n.props?.testID === "catchup-empty-unavailable").length, 1);
  assert.doesNotMatch(nodeText(emptyErrTree), /All caught up/);
});

test("OUOSS-48 TSX: multi-key checkingKeys and live null-movedAt check -> done_today -> Reopen button flow", async () => {
  const { workspaces, agents, board, builder, andon } = makeTypedFixtures();
  const checkedState = {};
  const store = createCatchupStore({
    fetchState: async () => ({ checked: { ...checkedState }, receipts: {}, updatedAt: NOW }),
    checkRpc: async (input) => {
      const ts = input.checkedAtMs ?? NOW;
      checkedState[input.key] = ts;
      return { key: input.key, checkedAtMs: ts };
    },
    uncheckRpc: async (input) => {
      delete checkedState[input.key];
      return { key: input.key };
    },
    now: () => NOW,
  });
  await store.refresh();

  let currentBusyKeys = new Set(["agent:ag-fin-1", "agent:ag-fin-2"]);
  const renderer = createRenderer(() => {
    const snap = store.getSnapshot();
    const model = buildCatchupBoard({
      andon,
      agents,
      workspaces,
      board,
      builder,
      catchupState: snap.state,
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    return React.createElement(CatchupBoard, {
      model,
      compact: false,
      c: COLORS,
      callbacks: {
        onCheck: (card) => {
          void store.check(card);
        },
        onUncheck: (card) => {
          void store.uncheck(card);
        },
        checkingKeys: currentBusyKeys,
      },
    });
  });

  // Both agent cards in checkingKeys simultaneously show "Saving…" while timeless PR stays enabled.
  let tree = renderer.render();
  const cardA = collectNodes(tree, (n) => n.props?.testID === "catchup-card-agent:ag-fin-1")[0];
  const cardB = collectNodes(tree, (n) => n.props?.testID === "catchup-card-agent:ag-fin-2")[0];
  const prCardNode = collectNodes(tree, (n) => n.props?.testID === "catchup-card-workstream:OUOSS-48")[0];
  assert.ok(cardA && cardB && prCardNode);

  const btnA = collectNodes(cardA, (n) => n.type === "Pressable").find((p) => nodeText(p).includes("Saving"));
  const btnB = collectNodes(cardB, (n) => n.type === "Pressable").find((p) => nodeText(p).includes("Saving"));
  assert.ok(btnA?.props.disabled === true && btnB?.props.disabled === true);

  // Tap ✓ Checked on the null-movedAt PR card -> commits via store -> re-renders into done_today with Reopen!
  currentBusyKeys = new Set();
  const prCheckBtn = collectNodes(prCardNode, (n) => n.type === "Pressable").find(
    (p) => nodeText(p).trim() === "✓ Checked",
  );
  assert.ok(prCheckBtn && prCheckBtn.props.disabled === false);
  prCheckBtn.props.onPress();
  await new Promise((r) => setTimeout(r, 0));

  tree = renderer.render();
  const prDoneNode = collectNodes(tree, (n) => n.props?.testID === "catchup-card-workstream:OUOSS-48")[0];
  assert.ok(prDoneNode);
  const reopenBtn = collectNodes(prDoneNode, (n) => n.type === "Pressable").find(
    (p) => nodeText(p).trim() === "Reopen",
  );
  assert.ok(reopenBtn, "checked null-movedAt PR card must render Reopen in done_today");

  // Tap Reopen -> moves back to ready_to_check with ✓ Checked!
  reopenBtn.props.onPress();
  await new Promise((r) => setTimeout(r, 0));

  tree = renderer.render();
  const prReopenedNode = collectNodes(tree, (n) => n.props?.testID === "catchup-card-workstream:OUOSS-48")[0];
  const checkAgainBtn = collectNodes(prReopenedNode, (n) => n.type === "Pressable").find(
    (p) => nodeText(p).trim() === "✓ Checked",
  );
  assert.ok(checkAgainBtn, "reopened null-movedAt PR card must return to ready_to_check");
  renderer.unmount();
});

test("OUOSS-48 TSX: useSyncExternalStore subscription fires on store mutations and production createCatchupBoardActions suppresses auto-check when unavailable", async () => {
  const { workspaces, agents, board, builder, andon } = makeTypedFixtures();
  let checkRpcCount = 0;
  let shouldFailFetch = true;
  const openedAgentIds = [];

  const store = createCatchupStore({
    fetchState: async () => {
      if (shouldFailFetch) {
        throw new Error("Request failed: offline code=ECONNREFUSED");
      }
      return { checked: {}, receipts: {}, updatedAt: NOW };
    },
    checkRpc: async (input) => {
      checkRpcCount += 1;
      return { key: input.key, checkedAtMs: input.checkedAtMs ?? NOW, acknowledgedAtMs: NOW };
    },
    uncheckRpc: async (input) => ({ key: input.key }),
    now: () => NOW,
  });

  function Harness() {
    React.useEffect(() => {
      store.activate();
      return () => store.dispose();
    }, []);
    const snap = React.useSyncExternalStore(store.subscribe, store.getSnapshot, store.getSnapshot);
    const model = buildCatchupBoard({
      andon,
      agents,
      workspaces,
      board,
      builder,
      catchupState: snap.state,
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    return React.createElement(CatchupBoard, {
      model,
      compact: true,
      catchupErrorText: snap.loadError,
      catchupHasLoaded: snap.hasLoaded,
      catchupLoading: snap.loading,
      c: COLORS,
      callbacks: {
        ...createCatchupBoardActions({
          store,
          catchupUnavailable: snap.loadError !== null,
          openAgent: (agentId) => openedAgentIds.push(agentId),
        }),
        checkingKeys: snap.busyKeys,
      },
    });
  }

  const renderer = createRenderer(() => React.createElement(Harness, {}));
  renderer.render();
  assert.equal(renderer.getExternalUpdates(), 0);

  // Trigger failing initial refresh -> subscription must notify harness.
  await store.refresh();
  assert.ok(renderer.getExternalUpdates() >= 1);

  let tree = renderer.render();
  const finCard = collectNodes(tree, (n) => n.props?.testID === "catchup-card-agent:ag-fin-1")[0];
  assert.ok(finCard);
  const openBtn = collectNodes(finCard, (n) => n.type === "Pressable").find(
    (p) => nodeText(p).trim() === "Open",
  );
  assert.ok(openBtn);
  openBtn.props.onPress();
  await new Promise((r) => setTimeout(r, 0));

  // Production callback navigates to thread while suppressing auto-check when catchupUnavailable=true.
  assert.deepEqual(openedAgentIds, ["ag-fin-1"]);
  assert.equal(checkRpcCount, 0);

  // After Retry succeeds, production callback DOES auto-check on Open for a checkable non-blocking card.
  shouldFailFetch = false;
  const retryBtn = collectNodes(tree, (n) => n.props?.testID === "catchup-error-banner")[0];
  collectNodes(retryBtn, (n) => n.type === "Pressable")[0].props.onPress();
  await new Promise((r) => setTimeout(r, 0));

  tree = renderer.render();
  const finCardAfterRetry = collectNodes(tree, (n) => n.props?.testID === "catchup-card-agent:ag-fin-1")[0];
  const openBtnAfterRetry = collectNodes(finCardAfterRetry, (n) => n.type === "Pressable").find(
    (p) => nodeText(p).trim() === "Open",
  );
  openBtnAfterRetry.props.onPress();
  await new Promise((r) => setTimeout(r, 0));
  assert.deepEqual(openedAgentIds, ["ag-fin-1", "ag-fin-1"]);
  assert.equal(checkRpcCount, 1);

  // Cleanup runs store.dispose() and unsubscribes cleanly without affecting other renderers.
  renderer.unmount();
});

test("OUOSS-57 TSX: cached cards keep navigation and Retry but cannot acknowledge until recovery", async () => {
  const fixtures = makeTypedFixtures();
  const writes = [];
  const opened = [];
  let offline = false;
  const store = createCatchupStore({
    fetchState: async () => {
      if (offline) throw new Error("offline");
      return {
        checked: { "agent:ag-fin-2": NOW },
        receipts: { "agent:ag-fin-1": { text: "Cached receipt", at: NOW, source: "excerpt" } },
        updatedAt: NOW,
      };
    },
    checkRpc: async ({ key }) => {
      writes.push(`check:${key}`);
      return { key, checkedAtMs: NOW };
    },
    uncheckRpc: async ({ key }) => {
      writes.push(`uncheck:${key}`);
      return { key };
    },
    now: () => NOW,
  });
  const renderer = createRenderer(() => {
    const snap = store.getSnapshot();
    return React.createElement(CatchupBoard, {
      model: buildCatchupBoard({ ...fixtures, catchupState: snap.state, nowMs: NOW, localDayStartMs: DAY_START }),
      compact: false,
      c: COLORS,
      catchupHasLoaded: snap.hasLoaded,
      catchupErrorText: snap.loadError,
      catchupLoading: snap.loading,
      callbacks: {
        ...createCatchupBoardActions({
          store,
          catchupUnavailable: snap.loadError !== null,
          openAgent: (id) => opened.push(id),
        }),
        checkingKeys: snap.busyKeys,
      },
    });
  });
  function controls() {
    const tree = renderer.render();
    function button(id, label) {
      const [card] = collectNodes(tree, (n) => n.props?.testID === `catchup-card-agent:${id}`);
      const [node] = collectNodes(card, (n) => n.type === "Pressable" && nodeText(n).trim() === label);
      assert.ok(node, `${id} missing ${label}`);
      return node.props;
    }
    return {
      tree,
      check: button("ag-fin-1", "✓ Checked"),
      open: button("ag-fin-1", "Open"),
      reopen: button("ag-fin-2", "Reopen"),
    };
  }

  assert.equal(await store.refresh(), true);
  const stale = controls();
  offline = true;
  assert.equal(await store.refresh(), false);
  const cached = controls();
  assert.match(nodeText(cached.tree), /Cached receipt/);
  assert.match(nodeText(cached.tree), /showing last saved state/);
  assert.equal(cached.check.disabled, true);
  assert.equal(cached.reopen.disabled, true);
  assert.equal(cached.open.disabled, false);
  const before = store.getSnapshot();
  cached.open.onPress();
  stale.open.onPress();
  stale.check.onPress();
  stale.reopen.onPress();
  assert.equal(store.getSnapshot(), before);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(opened, ["ag-fin-1", "ag-fin-1"]);
  assert.deepEqual(writes, []);

  const [retry] = collectNodes(cached.tree, (n) => n.props?.accessibilityLabel === "Retry loading catch-up state");
  assert.equal(retry.props.disabled, false);
  offline = false;
  retry.props.onPress();
  await new Promise((resolve) => setImmediate(resolve));
  const recovered = controls();
  assert.equal(store.getSnapshot().loadError, null);
  assert.equal(recovered.check.disabled, false);
  assert.equal(recovered.reopen.disabled, false);
  recovered.open.onPress();
  recovered.reopen.onPress();
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(writes, ["check:agent:ag-fin-1", "uncheck:agent:ag-fin-2"]);
  renderer.unmount();
});

test("OUOSS-53 TSX: Andon time pulse, 2px hairline split bar, progressive aging, deduplicated SourceOfTruth, and thin List mode", () => {
  const twoDaysAgo = NOW - 48 * 3_600_000;
  const freshWait = NOW - 8 * 60_000;
  const model = {
    cards: [
      {
        key: "run:overdue-work",
        bucket: "needs_you",
        priority: 1,
        containerKey: "order-up",
        containerLabel: "order-up",
        actor: { name: "Order Up", badge: "codex", kind: "station" },
        title: "Overdue review decision",
        subtitle: null,
        context: "OUOSS-53",
        statusLine: "Decision needed",
        statusTone: "warning",
        receipt: "Choose layout mode.",
        receiptSource: "status",
        activityMs: twoDaysAgo,
        workStartedAtMs: twoDaysAgo - 38 * 60_000,
        waitingSinceMs: twoDaysAgo,
        ageText: "2d ago",
        unseen: true,
        canCheck: false,
        checkedAtMs: null,
        agentId: "ag-overdue",
        runId: "run-overdue",
        issueRef: "OUOSS-53",
        issueId: 53,
        prUrl: null,
        artifactUrl: null,
        action: "decide",
        passHead: null,
        hasHistory: true,
        sourceOfTruth: {
          kind: "issue",
          label: "Decision needed",
          author: "Order Up",
          timestamp: "2d ago",
          excerpt: "Choose layout mode.",
          url: null,
        },
        blocks: null,
      },
      {
        key: "agent:fresh-check",
        bucket: "ready_to_check",
        priority: 10,
        containerKey: "order-up",
        containerLabel: "order-up",
        actor: { name: "Codex", kind: "runtime" },
        title: "Fresh finished turn",
        subtitle: null,
        context: null,
        statusLine: "Finished turn",
        statusTone: "warning",
        receipt: "All tests pass.",
        receiptSource: "status",
        activityMs: freshWait,
        workStartedAtMs: null,
        waitingSinceMs: freshWait,
        ageText: "8m ago",
        unseen: true,
        canCheck: true,
        checkedAtMs: null,
        agentId: "ag-fresh",
        runId: null,
        issueRef: null,
        issueId: null,
        prUrl: null,
        artifactUrl: null,
        action: null,
        passHead: null,
        hasHistory: false,
      },
      {
        key: "agent:done-1",
        bucket: "done_today",
        priority: 20,
        containerKey: "order-up",
        containerLabel: "order-up",
        actor: { name: "Claude", kind: "runtime" },
        title: "Checked earlier",
        subtitle: null,
        context: null,
        statusLine: "Checked · Finished turn",
        statusTone: "success",
        receipt: "Shipped cleanly.",
        receiptSource: "status",
        activityMs: NOW - 60 * 60_000,
        workStartedAtMs: NOW - 90 * 60_000,
        waitingSinceMs: NOW - 60 * 60_000,
        ageText: "1h ago",
        unseen: false,
        canCheck: false,
        checkedAtMs: NOW - 45 * 60_000,
        agentId: "ag-done",
        runId: null,
        issueRef: null,
        issueId: null,
        prUrl: null,
        artifactUrl: null,
        action: null,
        passHead: null,
        hasHistory: false,
      },
    ],
    byBucket: { needs_you: [], ready_to_check: [], in_progress: [], done_today: [] },
    counts: { needs_you: 1, ready_to_check: 1, in_progress: 0, done_today: 1 },
    catchupCount: 2,
    unseenCount: 2,
    hasPersonaActors: false,
    nowMs: NOW,
    stoppedCount: 0,
    waitingCount: 2,
    oldestWaiting: { bucket: "needs_you", waitMs: 48 * 3_600_000, agingTier: "overdue", label: "2d" },
    stalledActiveCount: 0,
  };
  model.byBucket.needs_you.push(model.cards[0]);
  model.byBucket.ready_to_check.push(model.cards[1]);
  model.byBucket.done_today.push(model.cards[2]);

  // 1. Desktop Board: Andon time pulse + 2px hairline split bar on overdue card + calm fresh card + SourceOfTruth dedupe.
  let layoutMode = "board";
  const desktopRenderer = createRenderer(() =>
    React.createElement(CatchupBoard, {
      model,
      compact: false,
      layout: layoutMode,
      onLayoutChange: (next) => {
        layoutMode = next;
      },
      c: COLORS,
      callbacks: { onOpenAgent: () => {}, onCheck: () => {}, onUncheck: () => {} },
    }),
  );
  let tree = desktopRenderer.render();
  const pulseNode = collectNodes(tree, (n) => n.props?.testID === "catchup-andon-pulse")[0];
  assert.ok(pulseNode);
  assert.ok(nodeText(pulseNode).includes("Pass: 2 waiting"));
  assert.ok(nodeText(pulseNode).includes("oldest 2d"));

  const overdueCard = collectNodes(tree, (n) => n.props?.testID === "catchup-card-run:overdue-work")[0];
  assert.ok(overdueCard);
  assert.equal(flattenStyle(overdueCard.props.style).borderColor, COLORS.statusDanger);
  const overdueTiming = collectNodes(overdueCard, (n) => n.props?.testID === "catchup-card-timing")[0];
  assert.equal(nodeText(overdueTiming), "38m work · waiting 2d");
  const timingBar = collectNodes(overdueCard, (n) => n.props?.testID === "catchup-timing-bar")[0];
  assert.ok(timingBar, "waiting card where waitMs > workMs must render 2px hairline bar");

  // SourceOfTruth header must omit all 3 repeated tokens (Decision needed, Order Up, 2d ago).
  const sourceBox = collectNodes(overdueCard, (n) => n.props?.testID === "catchup-source-of-truth")[0];
  assert.ok(sourceBox);
  assert.equal(nodeText(sourceBox).trim(), "Choose layout mode.");

  // Fresh ready_to_check card stays calm (surface1 + neutral border + no hairline bar).
  const freshCard = collectNodes(tree, (n) => n.props?.testID === "catchup-card-agent:fresh-check")[0];
  assert.ok(freshCard);
  assert.equal(flattenStyle(freshCard.props.style).backgroundColor, COLORS.surface1);
  assert.equal(flattenStyle(freshCard.props.style).borderColor, COLORS.border);
  assert.equal(collectNodes(freshCard, (n) => n.props?.testID === "catchup-timing-bar").length, 0);

  // 2. Switching to List layout renders thin single-column ListSections with Done today collapsed by default.
  const listBtn = collectNodes(tree, (n) => n.type === "Pressable").find(
    (p) => p.props?.accessibilityLabel === "List layout",
  );
  assert.ok(listBtn);
  listBtn.props.onPress();
  assert.equal(layoutMode, "list");
  tree = desktopRenderer.render();
  const listSections = collectNodes(tree, (n) => n.props?.testID === "catchup-list-sections")[0];
  assert.ok(listSections);
  assert.equal(
    collectNodes(listSections, (n) => n.props?.testID === "catchup-card-agent:done-1").length,
    0,
    "Done today stays collapsed by default in List layout",
  );
  const showDoneBtn = collectNodes(listSections, (n) => n.type === "Pressable").find((p) =>
    nodeText(p).includes("Done today (1)"),
  );
  assert.ok(showDoneBtn);
  assert.ok(flattenStyle(showDoneBtn.props.style).minHeight >= 44);
  showDoneBtn.props.onPress();
  tree = desktopRenderer.render();
  assert.equal(
    collectNodes(tree, (n) => n.props?.testID === "catchup-card-agent:done-1").length,
    1,
    "Tapping Done today expands checked items in List layout",
  );
  desktopRenderer.unmount();
});

test("CatchupBoard caps large buckets at 40 cards with Show more expansion and resetKey resets without unmount", () => {
  const cards = Array.from({ length: 55 }, (_, i) => ({
    key: `workstream:WS-${i}`,
    bucket: "ready_to_check",
    priority: 1,
    containerKey: "proj:order-up",
    containerLabel: "order-up",
    actor: { name: "Order Up", kind: "station" },
    title: `Workstream ${i}`,
    subtitle: null,
    context: `WS-${i}`,
    statusLine: "PR open",
    statusTone: "warning",
    receipt: "Awaiting review.",
    receiptSource: "status",
    activityMs: NOW - i * 60_000,
    workStartedAtMs: null,
    waitingSinceMs: NOW - i * 60_000,
    ageText: "5m ago",
    unseen: true,
    canCheck: true,
    checkedAtMs: null,
    agentId: null,
    runId: `run-${i}`,
    issueRef: `WS-${i}`,
    issueId: null,
    prUrl: null,
    artifactUrl: null,
    action: null,
    passHead: null,
    hasHistory: true,
  }));
  const model = {
    cards,
    byBucket: { needs_you: [], ready_to_check: cards, in_progress: [], done_today: [] },
    counts: { needs_you: 0, ready_to_check: 55, in_progress: 0, done_today: 0 },
    catchupCount: 55,
    unseenCount: 55,
    hasPersonaActors: false,
    nowMs: NOW,
    stoppedCount: 0,
    waitingCount: 55,
    oldestWaiting: null,
    stalledActiveCount: 0,
  };
  let resetKey = "now:0";
  const renderer = createRenderer(() =>
    React.createElement(CatchupBoard, {
      model,
      compact: false,
      layout: "board",
      c: COLORS,
      callbacks: { section: "now" },
      resetKey,
    }),
  );

  let tree = renderer.render();
  assert.equal(
    collectNodes(tree, (n) => n.props?.testID?.startsWith("catchup-card-workstream:")).length,
    40,
    "Large buckets render 40 cards initially",
  );
  const showMoreBtn = collectNodes(tree, (n) => n.type === "Pressable").find((p) =>
    nodeText(p).includes("Show 15 more (15 remaining)"),
  );
  assert.ok(showMoreBtn, "Show more button must render for remaining cards");
  showMoreBtn.props.onPress();
  tree = renderer.render();
  assert.equal(
    collectNodes(tree, (n) => n.props?.testID?.startsWith("catchup-card-workstream:")).length,
    55,
    "Clicking Show more reveals the remaining cards",
  );

  // Changing resetKey resets expansion state without unmounting CatchupBoard.
  resetKey = "waiting:0";
  tree = renderer.render();
  assert.equal(
    collectNodes(tree, (n) => n.props?.testID?.startsWith("catchup-card-workstream:")).length,
    40,
    "Changing resetKey resets the progressive bucket limit",
  );
  renderer.unmount();
});
