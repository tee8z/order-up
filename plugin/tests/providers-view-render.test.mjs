import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./tsx-test-loader.mjs", import.meta.url);

const React = await import("react");
const PaseoClient = await import("@getpaseo/plugin/client");
const ReactQuery = await import("@tanstack/react-query");
const { ProvidersView } = await import("../client/providers-view.tsx");
const { safeVerificationFailureMessage } = await import("../client/provider-format.ts");
const {
  orderUpProviders,
  orderUpProviderVerify,
  orderUpProviderOnboardingStart,
  orderUpProviderOnboardingGet,
  orderUpProviderOnboardingSubmit,
  orderUpProviderOnboardingCancel,
} = await import("../shared/ops-api.ts");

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
    const children = resolveNode(node.props?.children, `${path}.${String(node.type)}`);
    return {
      type: String(node.type),
      props: { ...node.props, style: resolvedStyle },
      children: Array.isArray(children)
        ? children.flat(Infinity)
        : children === null
          ? []
          : [children],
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

  return { render, unmount };
}

function collectNodes(node, predicate, out = []) {
  if (!node || typeof node === "string") return out;
  if (Array.isArray(node)) {
    for (const child of node) collectNodes(child, predicate, out);
    return out;
  }
  if (predicate(node)) out.push(node);
  if (Array.isArray(node.children)) {
    for (const child of node.children) collectNodes(child, predicate, out);
  }
  return out;
}

function nodeText(node) {
  if (!node) return "";
  if (typeof node === "string") return node;
  if (Array.isArray(node)) return node.map(nodeText).join(" ");
  return (node.children ?? []).map(nodeText).join(" ");
}

function findPressableByLabel(tree, label) {
  const hits = collectNodes(
    tree,
    (n) => n.type === "Pressable" && nodeText(n).trim() === label,
  );
  return hits[0] ?? null;
}

function findTextInput(tree) {
  const hits = collectNodes(tree, (n) => n.type === "TextInput");
  return hits[0] ?? null;
}

function makeProvidersSnapshot(overrides = {}) {
  return {
    reachable: true,
    errorMessage: null,
    observed_at: "2026-12-30T12:00:00Z",
    read_only: false,
    host_mode: "local_builder",
    usage_stale: false,
    credential_writer_available: true,
    health: { worker_ready: true, controller_live: true, message: "ready" },
    agents: {
      revision: 1,
      order: ["kitchen-maple"],
      coder: "kitchen-maple",
      reviewer: null,
      advisor: null,
      recon: null,
      providers: [
        {
          provider: "kitchen-maple",
          label: "Kitchen Maple",
          enabled: true,
          available: true,
          status: "available",
          models: [],
          allow_coder: true,
          allow_review: true,
          allow_advisor: true,
          allow_recon: true,
        },
      ],
      builder_providers: [],
    },
    connections: [],
    usage_reports: [],
    ...overrides,
  };
}

async function flushMicrotasks(rounds = 8) {
  for (let i = 0; i < rounds; i++) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

test("ProvidersView verifying drawer Close and toolbar Close connect stay enabled during verifying polling and cancel locally", async () => {
  for (const cancelButtonLabel of ["Close", "Close connect"]) {
    PaseoClient.__clearRpcMocks();
    ReactQuery.__clearQueryData();

    const snapshot = makeProvidersSnapshot();
    const hostId = "srv_test";
    ReactQuery.__setQueryData(["order-up.providers", hostId], { data: snapshot });
    ReactQuery.__setQueryData(["order-up.models.performance", hostId, 14, 48], {
      data: { reachable: true, models: [] },
    });

    let getCalls = 0;
    const cancelCalls = [];
    let releaseSubmit;
    const submitGate = new Promise((resolve) => {
      releaseSubmit = resolve;
    });

    PaseoClient.__setRpcMock(orderUpProviders.name, async () => snapshot);
    PaseoClient.__setRpcMock(orderUpProviderOnboardingStart.name, async () => ({
      ok: true,
      errorMessage: null,
      session: {
        state: "awaiting_user",
        session_id: "onb_live_verify",
        operator: "local",
        provider_id: "kitchen-maple",
        owner: "isolated_cook",
        uses: ["autonomous_coding"],
        mechanism: "api_key",
        created_at: 1000,
        updated_at: 1000,
        expires_at: 9_999_999_999,
      },
    }));
    PaseoClient.__setRpcMock(orderUpProviderOnboardingSubmit.name, async () => {
      await submitGate;
      throw new Error("socket reset while server verifying");
    });
    PaseoClient.__setRpcMock(orderUpProviderOnboardingGet.name, async ({ session_id }) => {
      getCalls += 1;
      return {
        ok: true,
        errorMessage: null,
        session: {
          state: "verifying",
          session_id,
          operator: "local",
          provider_id: "kitchen-maple",
          owner: "isolated_cook",
          uses: ["autonomous_coding"],
          mechanism: "api_key",
          created_at: 1000,
          updated_at: 1001,
          expires_at: 9_999_999_999,
        },
      };
    });
    PaseoClient.__setRpcMock(orderUpProviderOnboardingCancel.name, async ({ session_id }) => {
      cancelCalls.push(session_id);
      return { ok: true, errorMessage: null, session: null };
    });

    const renderer = createRenderer(() =>
      React.createElement(ProvidersView, { hostId, compact: false, c: COLORS }),
    );
    try {
      let tree = renderer.render();
      // Open connect drawer and switch purpose to Autonomous coding (inline secret for kitchen-maple).
      findPressableByLabel(tree, "+ Connect provider").props.onPress();
      tree = renderer.render();
      findPressableByLabel(tree, "Autonomous coding").props.onPress();
      tree = renderer.render();
      findPressableByLabel(tree, "Usage reporting").props.onPress();
      tree = renderer.render();

      const input = findTextInput(tree);
      assert.ok(input, "expected inline secret TextInput for kitchen-maple autonomous_coding");
      input.props.onChangeText("fixtureSecretValue12345");
      tree = renderer.render();

      // Click Save connection; while awaiting_user submit is in flight, toolbar Close connect MUST stay disabled.
      findPressableByLabel(tree, "Save connection").props.onPress();
      await flushMicrotasks();
      tree = renderer.render();
      const closeConnectDuringSubmit = findPressableByLabel(tree, "Close connect");
      assert.ok(closeConnectDuringSubmit);
      assert.equal(
        closeConnectDuringSubmit.props.disabled,
        true,
        "toolbar Close connect must stay disabled during secret submission",
      );

      // Release submit to fail -> reconciles via GET into `verifying` and enters bounded polling.
      releaseSubmit();
      await flushMicrotasks();
      tree = renderer.render();

      assert.equal(getCalls, 1, "initial reconciliation GET should observe verifying");
      const checkingBtn = findPressableByLabel(tree, "Checking…");
      const verifyingCloseBtn = findPressableByLabel(tree, "Close");
      const toolbarCloseConnect = findPressableByLabel(tree, "Close connect");
      assert.ok(checkingBtn, "expected verifying drawer Checking… button");
      assert.equal(checkingBtn.props.disabled, true, "Checking… must stay disabled while polling");
      assert.ok(verifyingCloseBtn, "expected verifying drawer Close button");
      assert.equal(
        verifyingCloseBtn.props.disabled,
        false,
        "verifying drawer Close must stay enabled during polling",
      );
      assert.ok(toolbarCloseConnect, "expected toolbar Close connect button");
      assert.equal(
        toolbarCloseConnect.props.disabled,
        false,
        "toolbar Close connect must stay enabled during verifying polling",
      );

      // Trigger actual rendered button to locally cancel polling.
      const startCancelMs = Date.now();
      findPressableByLabel(tree, cancelButtonLabel).props.onPress();
      await flushMicrotasks();
      tree = renderer.render();
      const cancelElapsedMs = Date.now() - startCancelMs;

      assert.ok(cancelElapsedMs < 500, `local cancel via ${cancelButtonLabel} took ${cancelElapsedMs}ms`);
      assert.ok(
        findPressableByLabel(tree, "+ Connect provider"),
        `drawer should close immediately after pressing ${cancelButtonLabel}`,
      );
      assert.equal(
        findPressableByLabel(tree, "+ Connect provider").props.disabled,
        false,
        "connectBusy must clear after local cancellation",
      );
      assert.equal(getCalls, 1, "no further status polls should fire after local cancellation");
      assert.deepEqual(
        cancelCalls,
        [],
        "closing a verifying poll must cancel locally without issuing server /cancel",
      );
    } finally {
      renderer.unmount();
    }
  }
});

test("ProvidersView verifying Close completes immediately while a status GET request is unresolved without calling server cancel", async () => {
  PaseoClient.__clearRpcMocks();
  ReactQuery.__clearQueryData();

  const snapshot = makeProvidersSnapshot();
  const hostId = "srv_inflight_get";
  ReactQuery.__setQueryData(["order-up.providers", hostId], { data: snapshot });
  ReactQuery.__setQueryData(["order-up.models.performance", hostId, 14, 48], {
    data: { reachable: true, models: [] },
  });

  const cancelCalls = [];
  let getCalls = 0;
  let markSecondGetStarted;
  const secondGetStarted = new Promise((resolve) => {
    markSecondGetStarted = resolve;
  });

  PaseoClient.__setRpcMock(orderUpProviders.name, async () => snapshot);
  PaseoClient.__setRpcMock(orderUpProviderOnboardingStart.name, async () => ({
    ok: true,
    errorMessage: null,
    session: {
      state: "awaiting_user",
      session_id: "onb_hung_get",
      operator: "local",
      provider_id: "kitchen-maple",
      owner: "isolated_cook",
      uses: ["autonomous_coding"],
      mechanism: "api_key",
      created_at: 1000,
      updated_at: 1000,
      expires_at: 9_999_999_999,
    },
  }));
  PaseoClient.__setRpcMock(orderUpProviderOnboardingSubmit.name, async () => ({
    ok: true,
    errorMessage: null,
    session: {
      state: "verifying",
      session_id: "onb_hung_get",
      operator: "local",
      provider_id: "kitchen-maple",
      owner: "isolated_cook",
      uses: ["autonomous_coding"],
      mechanism: "api_key",
      created_at: 1000,
      updated_at: 1001,
      expires_at: 9_999_999_999,
    },
  }));
  PaseoClient.__setRpcMock(orderUpProviderOnboardingGet.name, () => {
    getCalls += 1;
    markSecondGetStarted();
    // Never resolves: simulates a hung status GET in flight when operator clicks Close.
    return new Promise(() => {});
  });
  PaseoClient.__setRpcMock(orderUpProviderOnboardingCancel.name, async ({ session_id }) => {
    cancelCalls.push(session_id);
    return { ok: true, errorMessage: null, session: null };
  });

  const renderer = createRenderer(() =>
    React.createElement(ProvidersView, { hostId, compact: false, c: COLORS }),
  );
  try {
    let tree = renderer.render();
    findPressableByLabel(tree, "+ Connect provider").props.onPress();
    tree = renderer.render();
    findPressableByLabel(tree, "Autonomous coding").props.onPress();
    tree = renderer.render();
    findPressableByLabel(tree, "Usage reporting").props.onPress();
    tree = renderer.render();
    findTextInput(tree).props.onChangeText("fixtureSecretHungGet123");
    tree = renderer.render();

    // Save -> server returns `verifying`, then after 2s poll starts an unresolved GET.
    findPressableByLabel(tree, "Save connection").props.onPress();
    await secondGetStarted;
    tree = renderer.render();

    assert.equal(getCalls, 1);
    const closeBtn = findPressableByLabel(tree, "Close");
    assert.ok(closeBtn, "expected Close button while verifying status GET is in flight");
    assert.equal(closeBtn.props.disabled, false);

    const startCancelMs = Date.now();
    closeBtn.props.onPress();
    await flushMicrotasks();
    tree = renderer.render();
    const cancelElapsedMs = Date.now() - startCancelMs;

    assert.ok(cancelElapsedMs < 500, `cancelling during unresolved GET took ${cancelElapsedMs}ms`);
    assert.ok(findPressableByLabel(tree, "+ Connect provider"));
    assert.equal(findPressableByLabel(tree, "+ Connect provider").props.disabled, false);
    assert.equal(
      ReactQuery.__getInvalidations().length >= 1,
      true,
      "aborted verifying operation should complete immediately and invalidate providers cache",
    );
    assert.deepEqual(
      cancelCalls,
      [],
      "closing during unresolved verifying status GET must not call server /cancel",
    );
  } finally {
    renderer.unmount();
  }
});

test("ProvidersView projects fixed category messages for failed card badges and targeted verify notices", async () => {
  PaseoClient.__clearRpcMocks();
  ReactQuery.__clearQueryData();

  const opaqueCardCred = "opaqueCardProbeLeak991122";
  const opaqueVerifyCred = "opaqueVerifyNoticeLeak883344";
  const hostId = "srv_verify_test";

  const snapshot = makeProvidersSnapshot({
    connections: [
      {
        provider_id: "kitchen-maple",
        display_name: "Kitchen Maple",
        adapter: "maple",
        family: "maple",
        owner: "isolated_cook",
        host_mode: "local_builder",
        supported_uses: ["autonomous_coding"],
        install: { state: "ready" },
        auth: { state: "connected", account_label: "Ops", auth_method: "api_key" },
        verification: {
          state: "failed",
          failed_at: "2026-12-30T12:00:02Z",
          credential_saved: true,
          category: "proxy_outage",
          message: `raw card echo ${opaqueCardCred}`,
        },
        usage: { state: "unsupported", reason: null },
        enrollment: { state: "disabled" },
        last_observed_at: "2026-12-30T12:00:02Z",
        next_action: "retry_verification",
      },
    ],
  });

  ReactQuery.__setQueryData(["order-up.providers", hostId], { data: snapshot });
  ReactQuery.__setQueryData(["order-up.models.performance", hostId, 14, 48], {
    data: { reachable: true, models: [] },
  });

  PaseoClient.__setRpcMock(orderUpProviderVerify.name, async () => ({
    ok: true,
    errorMessage: null,
    connection: {
      ...snapshot.connections[0],
      verification: {
        state: "failed",
        failed_at: "2026-12-30T12:01:00Z",
        credential_saved: false,
        category: "auth_expired",
        message: `raw verify echo ${opaqueVerifyCred}`,
      },
    },
  }));

  const renderer = createRenderer(() =>
    React.createElement(ProvidersView, { hostId, compact: false, c: COLORS }),
  );
  try {
    let tree = renderer.render();
    const initialText = nodeText(tree);
    assert.equal(initialText.includes(opaqueCardCred), false, "card must not render raw verification.message");
    assert.equal(
      initialText.includes(safeVerificationFailureMessage("proxy_outage", true)),
      true,
      "card must render fixed category failure message",
    );

    const retryBtn = findPressableByLabel(tree, "Retry verification");
    assert.ok(retryBtn, "expected Retry verification action chip on failed provider card");
    retryBtn.props.onPress();
    await flushMicrotasks();
    tree = renderer.render();

    const afterVerifyText = nodeText(tree);
    assert.equal(
      afterVerifyText.includes(opaqueVerifyCred),
      false,
      "targeted verify notice must not render raw verification.message",
    );
    assert.equal(
      afterVerifyText.includes(safeVerificationFailureMessage("auth_expired", false)),
      true,
      "targeted verify notice must render fixed category failure message",
    );
  } finally {
    renderer.unmount();
  }
});

test("ProvidersView fences server /cancel on unmount and capability loss during pending submit or reconciliation while preserving pre-submit cancellation", async () => {
  const hostId = "srv_fence_test";
  const awaitingSession = (sessionId) => ({
    state: "awaiting_user",
    session_id: sessionId,
    operator: "local",
    provider_id: "kitchen-maple",
    owner: "isolated_cook",
    uses: ["autonomous_coding"],
    mechanism: "api_key",
    created_at: 1000,
    updated_at: 1000,
    expires_at: 9_999_999_999,
  });

  // 1. Pending unresolved submit AND pending unresolved post-submit reconciliation GET:
  //    neither re-renders + unmount nor re-renders + background capability loss may call /cancel.
  for (const scenario of [
    "unmount_during_submit",
    "capability_loss_during_submit",
    "unmount_during_reconcile_get",
    "capability_loss_during_reconcile_get",
  ]) {
    PaseoClient.__clearRpcMocks();
    ReactQuery.__clearQueryData();

    const snapshot = makeProvidersSnapshot();
    ReactQuery.__setQueryData(["order-up.providers", hostId], { data: snapshot });
    ReactQuery.__setQueryData(["order-up.models.performance", hostId, 14, 48], {
      data: { reachable: true, models: [] },
    });

    const cancelCalls = [];
    let markPhaseReached;
    const phaseReached = new Promise((resolve) => {
      markPhaseReached = resolve;
    });
    const isReconcileScenario = scenario.includes("reconcile");

    PaseoClient.__setRpcMock(orderUpProviders.name, async () => snapshot);
    PaseoClient.__setRpcMock(orderUpProviderOnboardingStart.name, async () => ({
      ok: true,
      errorMessage: null,
      session: awaitingSession(`onb_${scenario}`),
    }));
    PaseoClient.__setRpcMock(orderUpProviderOnboardingSubmit.name, () => {
      if (isReconcileScenario) {
        return Promise.reject(new Error("socket dropped mid-submit"));
      }
      markPhaseReached();
      return new Promise(() => {});
    });
    PaseoClient.__setRpcMock(orderUpProviderOnboardingGet.name, () => {
      markPhaseReached();
      return new Promise(() => {});
    });
    PaseoClient.__setRpcMock(orderUpProviderOnboardingCancel.name, async ({ session_id }) => {
      cancelCalls.push(session_id);
      return { ok: true, errorMessage: null, session: null };
    });

    const renderer = createRenderer(() =>
      React.createElement(ProvidersView, { hostId, compact: false, c: COLORS }),
    );
    try {
      let tree = renderer.render();
      findPressableByLabel(tree, "+ Connect provider").props.onPress();
      tree = renderer.render();
      findPressableByLabel(tree, "Autonomous coding").props.onPress();
      tree = renderer.render();
      findPressableByLabel(tree, "Usage reporting").props.onPress();
      tree = renderer.render();
      findTextInput(tree).props.onChangeText("fixtureSecretFenceTest123");
      tree = renderer.render();

      findPressableByLabel(tree, "Save connection").props.onPress();
      await phaseReached;
      // Force multiple re-renders while submit / reconciliation GET is unresolved to
      // prove render-time ref sync never re-arms `activeAwaitingSessionIdRef`.
      renderer.render();
      renderer.render();

      if (scenario.startsWith("capability_loss_")) {
        ReactQuery.__setQueryData(["order-up.providers", hostId], {
          data: makeProvidersSnapshot({ credential_writer_available: false }),
        });
        renderer.render();
        await flushMicrotasks();
        assert.deepEqual(
          cancelCalls,
          [],
          `${scenario} must not issue /cancel while submission outcome is unknown`,
        );
      } else {
        renderer.unmount();
        await flushMicrotasks();
        assert.deepEqual(
          cancelCalls,
          [],
          `${scenario} must not issue /cancel while submission outcome is unknown`,
        );
      }
    } finally {
      renderer.unmount();
    }
  }

  // 2. Genuine pre-submit / confirmed `awaiting_user` session (after a rejected submit
  //    where GET confirmed the server session is STILL `awaiting_user`): both background
  //    capability loss and unmount MUST still issue server `/cancel`.
  for (const cleanupKind of ["capability_loss", "unmount"]) {
    PaseoClient.__clearRpcMocks();
    ReactQuery.__clearQueryData();

    const snapshot = makeProvidersSnapshot();
    ReactQuery.__setQueryData(["order-up.providers", hostId], { data: snapshot });
    ReactQuery.__setQueryData(["order-up.models.performance", hostId, 14, 48], {
      data: { reachable: true, models: [] },
    });

    const cancelCalls = [];
    const sessionId = `onb_confirmed_${cleanupKind}`;
    PaseoClient.__setRpcMock(orderUpProviders.name, async () => snapshot);
    PaseoClient.__setRpcMock(orderUpProviderOnboardingStart.name, async () => ({
      ok: true,
      errorMessage: null,
      session: awaitingSession(sessionId),
    }));
    PaseoClient.__setRpcMock(orderUpProviderOnboardingSubmit.name, async () => ({
      ok: false,
      errorMessage: "Rejected credential format.",
      session: null,
    }));
    PaseoClient.__setRpcMock(orderUpProviderOnboardingGet.name, async () => ({
      ok: true,
      errorMessage: null,
      session: awaitingSession(sessionId),
    }));
    PaseoClient.__setRpcMock(orderUpProviderOnboardingCancel.name, async ({ session_id }) => {
      cancelCalls.push(session_id);
      return { ok: true, errorMessage: null, session: null };
    });

    const renderer = createRenderer(() =>
      React.createElement(ProvidersView, { hostId, compact: false, c: COLORS }),
    );
    try {
      let tree = renderer.render();
      findPressableByLabel(tree, "+ Connect provider").props.onPress();
      tree = renderer.render();
      findPressableByLabel(tree, "Autonomous coding").props.onPress();
      tree = renderer.render();
      findPressableByLabel(tree, "Usage reporting").props.onPress();
      tree = renderer.render();
      findTextInput(tree).props.onChangeText("fixtureSecretRejected123");
      tree = renderer.render();

      findPressableByLabel(tree, "Save connection").props.onPress();
      await flushMicrotasks();
      renderer.render();
      assert.deepEqual(cancelCalls, [], "confirmed awaiting_user stays active before cleanup");

      if (cleanupKind === "capability_loss") {
        ReactQuery.__setQueryData(["order-up.providers", hostId], {
          data: makeProvidersSnapshot({ credential_writer_available: false }),
        });
        renderer.render();
        await flushMicrotasks();
      } else {
        renderer.unmount();
        await flushMicrotasks();
      }
      assert.deepEqual(
        cancelCalls,
        [sessionId],
        `confirmed awaiting_user MUST still be cancelled on ${cleanupKind}`,
      );
    } finally {
      renderer.unmount();
    }
  }
});
