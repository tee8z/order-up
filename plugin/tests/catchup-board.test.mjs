import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { register } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  MAX_BLOCKS_PER_CARD,
  MAX_SHOW_ROWS_PER_BLOCK,
  blockWatermarkSegment,
  cleanReceiptText,
  extractActorMetadata,
  extractChannelLabelMetadata,
  hasBlockingBlock,
  resolveAskBlockActionTarget,
  resolveBlockActionOwnership,
  resolveUnstickBlockActionTarget,
  sanitizeCatchupBlocks,
  sanitizeCatchupSourceContext,
} = await import("../shared/catchup.ts");
const {
  BACKFILL_RETRY_COOLDOWN_MS,
  MAX_STORE_ENTRIES,
  RETENTION_MS,
  catchupStateHandler,
  catchupTurnEnded,
  clearAttemptedBackfillForTest,
  extractTurnReceipt,
  markCatchupChecked,
  pruneCatchupState,
  readCatchupStateFile,
  recordCatchupReceipt,
  serializeWrite,
  unmarkCatchupChecked,
} = await import("../server/catchup.ts");
const { readHostInfo, resolveEmbeddedInGhostKitchen } = await import("../server/host.ts");
const {
  buildAndonBoard,
  decodeAgents,
  encodeAgentGroup,
} = await import("../client/andon-view.ts");
const {
  buildCatchupBoard,
  groupCatchupCards,
  selectReceiptBackfillAgentIds,
} = await import("../client/catchup-view.ts");

const NOW = Date.parse("2026-12-25T20:00:00Z");
const DAY_START = Date.parse("2026-12-25T05:00:00Z");

test("cleanReceiptText strips markdown, collapses fences, and clips cleanly at word boundaries", () => {
  assert.equal(cleanReceiptText("   \n\t  "), null);
  assert.equal(
    cleanReceiptText("## Summary\n- Fixed **auth** [PR #42](https://example.com/pull/42)\n```rust\nfn main() {}\n```\nAll tests pass."),
    "Summary · Fixed auth PR #42 · [code]",
  );
  const longText = "Implemented mobile catch-up board ".repeat(12);
  const clipped = cleanReceiptText(longText, 80);
  assert.ok(clipped && clipped.length <= 80 && clipped.endsWith("…"));
});

test("extractActorMetadata and extractChannelLabelMetadata read Ghost Kitchen persona metadata safely", () => {
  assert.equal(extractActorMetadata(undefined), null);
  assert.equal(extractActorMetadata({}), null);

  const actor = extractActorMetadata({
    "buzz-channels.persona": {
      display_name: "Brokkr",
      role: "builder",
      harness: "codex",
      avatar: "https://cdn.example.com/brokkr.png",
    },
  });
  assert.deepEqual(actor, {
    name: "Brokkr",
    role: "builder",
    badge: "codex",
    avatarUrl: "https://cdn.example.com/brokkr.png",
    kind: "persona",
  });

  // Reject unsafe avatar URLs (e.g. javascript:) while keeping persona name.
  const safeActor = extractActorMetadata({
    "order-up.actor": {
      name: "Forger",
      avatarUrl: "javascript:alert(1)",
    },
  });
  assert.equal(safeActor?.name, "Forger");
  assert.equal(safeActor?.avatarUrl, null);

  assert.equal(extractChannelLabelMetadata({ "buzz-channels.channelName": "ops" }), "#ops");
  assert.equal(extractChannelLabelMetadata({ "buzz-channels.channelName": "#research" }), "#research");
});

test("resolveEmbeddedInGhostKitchen toggles hostInfo.embeddedInGhostKitchen cleanly", async () => {
  assert.equal(resolveEmbeddedInGhostKitchen({}), false);
  assert.equal(resolveEmbeddedInGhostKitchen({ ORDER_UP_EMBEDDED_IN_GHOST_KITCHEN: "1" }), true);
  assert.equal(resolveEmbeddedInGhostKitchen({ ORDER_UP_EMBEDDED_IN_GHOST_KITCHEN: "true" }), true);
  assert.equal(resolveEmbeddedInGhostKitchen({ ORDER_UP_EMBEDDED_IN_GHOST_KITCHEN: "0" }), false);

  const embedded = await readHostInfo(
    { ORDER_UP_EMBEDDED_IN_GHOST_KITCHEN: "1" },
    { consultServer: false },
  );
  assert.equal(embedded.embeddedInGhostKitchen, true);

  const standalone = await readHostInfo({}, { consultServer: false });
  assert.equal(standalone.embeddedInGhostKitchen, false);
});

test("extractTurnReceipt selects the target turn's latest assistant message or error fallback", () => {
  const entries = [
    { turnId: "t1", item: { type: "assistant_message", text: "Earlier turn output" } },
    { turnId: "t2", item: { type: "user_message", text: "Check tests" } },
    { turnId: "t2", item: { type: "tool_call", text: "ignored" } },
    { turnId: "t2", item: { type: "assistant_message", text: "All 42 unit tests passed cleanly." } },
  ];
  assert.deepEqual(extractTurnReceipt(entries, "t2"), {
    text: "All 42 unit tests passed cleanly.",
    source: "excerpt",
  });
  assert.deepEqual(
    extractTurnReceipt([{ turnId: "t3", item: { type: "error", message: "Quota exceeded" } }], "t3"),
    { text: "Quota exceeded", source: "status" },
  );
  // Strict turnId scoping: never misattribute a newer turn's message when target turnId is absent.
  assert.equal(
    extractTurnReceipt([{ turnId: "t-newer", item: { type: "assistant_message", text: "Newer turn" } }], "t-old"),
    null,
  );
});

test("server catchup store persists receipts from agent.turn.after, backfills missing agents, and tracks check/uncheck", async () => {
  const dir = await mkdtemp(join(tmpdir(), "catchup-test-"));
  const file = join(dir, "catchup-state.json");
  try {
    const fakePaseo = {
      agents: {
        ref: (id) => ({
          timeline: {
            refetch: async () => ({
              entries:
                id === "a1"
                  ? [{ turnId: "turn-1", item: { type: "assistant_message", text: "Drafted Q1 renewal options; Option B saves $4k." } }]
                  : id === "a-backfill"
                    ? [{ turnId: "turn-9", item: { type: "assistant_message", text: "Backfilled summary from prior session." } }]
                    : [],
            }),
          },
        }),
      },
    };

    // Completed turn hook records receipt.
    await catchupTurnEnded(
      {
        agent: { id: "a1", background: false },
        turnId: "turn-1",
        outcome: { kind: "completed" },
      },
      { paseo: fakePaseo },
      { file, nowMs: NOW - 60_000 },
    );

    // Failed turn hook records failure status.
    await catchupTurnEnded(
      {
        agent: { id: "a2", background: false },
        turnId: "turn-2",
        outcome: { kind: "failed", error: { message: "Compiler exited with status 101" } },
      },
      { paseo: fakePaseo },
      { file, nowMs: NOW - 30_000 },
    );

    // Background agent is ignored.
    await catchupTurnEnded(
      {
        agent: { id: "bg-1", background: true },
        turnId: "turn-bg",
        outcome: { kind: "completed" },
      },
      { paseo: fakePaseo },
      { file, nowMs: NOW },
    );

    // Mark checked, then verify state + lazy backfill for a-backfill.
    await markCatchupChecked("agent:a1", NOW - 10_000, { file, nowMs: NOW - 10_000 });
    const state = await catchupStateHandler(
      { agentIds: ["a1", "a-backfill"] },
      { paseo: fakePaseo },
      { file, nowMs: NOW },
    );

    assert.equal(state.receipts["agent:a1"]?.text, "Drafted Q1 renewal options; Option B saves $4k.");
    assert.equal(state.receipts["agent:a2"]?.text, "Compiler exited with status 101");
    assert.equal(state.receipts["agent:bg-1"], undefined);
    assert.equal(state.receipts["agent:a-backfill"]?.text, "Backfilled summary from prior session.");
    assert.equal(state.checked["agent:a1"], NOW - 10_000);

    // Uncheck removes the marker.
    await unmarkCatchupChecked("agent:a1", { file, nowMs: NOW + 1_000 });
    const afterUncheck = await readCatchupStateFile(file);
    assert.equal(afterUncheck.checked["agent:a1"], undefined);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("buildCatchupBoard routes blockers, unseen finishes, checked->done_today, re-surface on newer activity, and personas", () => {
  const projects = [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }];
  const workspaces = [
    {
      id: "ws-1",
      projectId: "p1",
      projectDisplayName: "order-up",
      directory: "/repo/order-up",
      name: "order-up",
      title: "Fix gate timeout",
      branch: "fix/gate-timeout",
      indicator: "idle",
    },
    {
      id: "ws-2",
      projectId: null,
      projectDisplayName: null,
      directory: "/ops",
      name: "ops",
      title: "Q1 vendor renewal",
      branch: null,
      indicator: "idle",
    },
  ];

  // Encode through encodeAgentGroup/decodeAgents to verify persona metadata round-trip too.
  const encoded = [
    encodeAgentGroup({
      id: "agent-perm",
      workspaceId: "ws-1",
      provider: "codex",
      model: "gpt-5.4",
      status: "idle",
      requiresAttention: true,
      attentionReason: "permission",
      title: "Needs shell permission",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 5 * 60_000).toISOString(),
      labels: {},
    }),
    encodeAgentGroup({
      id: "agent-fin-unseen",
      workspaceId: "ws-2",
      provider: "claude",
      model: "claude-opus-4",
      status: "idle",
      requiresAttention: true,
      attentionReason: "finished",
      title: "Q1 vendor renewal",
      cwd: "/ops",
      lastActivityAt: new Date(NOW - 4 * 60_000).toISOString(),
      labels: {},
      metadata: {
        "buzz-channels.persona": { display_name: "Forger", role: "docs", harness: "claude" },
        "buzz-channels.channelName": "ops",
      },
    }),
    encodeAgentGroup({
      id: "agent-fin-checked",
      workspaceId: "ws-1",
      provider: "codex",
      model: "gpt-5.4",
      status: "idle",
      requiresAttention: false,
      attentionReason: null,
      title: "Earlier checked task",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 30 * 60_000).toISOString(),
      labels: {},
    }),
    encodeAgentGroup({
      id: "agent-running",
      workspaceId: "ws-1",
      provider: "codex",
      model: "gpt-5.4",
      status: "running",
      requiresAttention: false,
      attentionReason: null,
      title: "Running integration suite",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 1 * 60_000).toISOString(),
      labels: {},
    }),
  ].map((key) => ({ key }));

  const agents = decodeAgents(encoded);
  const andon = buildAndonBoard({
    projects,
    workspaces,
    agents,
    board: {
      projects: [
        {
          key: "order-up",
          label: "order-up",
          repositories: ["tee8z/order-up"],
          needsYouCount: 0,
          workstreams: [
            {
              issueRef: "LAB-479",
              issueId: 479,
              title: "Catch-up board PR",
              status: "active",
              stage: "pr",
              track: { stage: "pr", index: 4, stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"] },
              needsYou: false,
              runId: "run-pr-1",
              attempt: 1,
              deployedTo: null,
              movedAt: new Date(NOW - 10 * 60_000).toISOString(),
              prs: ["https://github.com/tee8z/order-up/pull/265"],
              tracked: true,
              laneRuns: [],
            },
            {
              issueRef: "LAB-474",
              issueId: 474,
              title: "Close shipped needs-you runs",
              status: "done",
              stage: "merged",
              track: { stage: "merged", index: 5, stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"] },
              needsYou: false,
              runId: "run-merged-1",
              attempt: 1,
              deployedTo: null,
              movedAt: new Date(NOW - 45 * 60_000).toISOString(),
              prs: ["https://github.com/tee8z/order-up/pull/263"],
              tracked: true,
              laneRuns: [],
            },
          ],
        },
      ],
      unfiled: [],
      needsYou: [],
      needsYouCount: 0,
      observed: new Date(NOW).toISOString(),
      pending: false,
    },
    builder: null,
    nowMs: NOW,
  });

  const catchupState = {
    checked: {
      "agent:agent-fin-checked": NOW - 20 * 60_000,
      // Checked timestamp on a permission blocker must NOT dismiss it from needs_you.
      "agent:agent-perm": NOW,
    },
    receipts: {
      "agent:agent-fin-unseen": {
        text: "Drafted 3 options; recommends Option B ($4k savings).",
        at: NOW - 4 * 60_000,
        source: "excerpt",
      },
      "agent:agent-fin-checked": {
        text: "Cleaned up stale fixtures.",
        at: NOW - 30 * 60_000,
        source: "excerpt",
      },
    },
    updatedAt: NOW,
  };

  const boardModel = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board: {
      projects: [
        {
          key: "order-up",
          label: "order-up",
          repositories: ["tee8z/order-up"],
          needsYouCount: 0,
          workstreams: [
            {
              issueRef: "LAB-479",
              issueId: 479,
              title: "Catch-up board PR",
              status: "active",
              stage: "pr",
              track: { stage: "pr", index: 4, stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"] },
              needsYou: false,
              runId: "run-pr-1",
              attempt: 1,
              deployedTo: null,
              movedAt: new Date(NOW - 10 * 60_000).toISOString(),
              prs: ["https://github.com/tee8z/order-up/pull/265"],
              tracked: true,
              laneRuns: [],
            },
            {
              issueRef: "LAB-474",
              issueId: 474,
              title: "Close shipped needs-you runs",
              status: "done",
              stage: "merged",
              track: { stage: "merged", index: 5, stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"] },
              needsYou: false,
              runId: "run-merged-1",
              attempt: 1,
              deployedTo: null,
              movedAt: new Date(NOW - 45 * 60_000).toISOString(),
              prs: ["https://github.com/tee8z/order-up/pull/263"],
              tracked: true,
              laneRuns: [],
            },
          ],
        },
      ],
      unfiled: [],
      needsYou: [],
      needsYouCount: 0,
      observed: new Date(NOW).toISOString(),
      pending: false,
    },
    builder: null,
    catchupState,
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });

  // 1. Permission blocker stays in needs_you.
  assert.deepEqual(
    boardModel.byBucket.needs_you.map((c) => c.key),
    ["agent:agent-perm"],
  );
  assert.equal(boardModel.byBucket.needs_you[0].canCheck, false);

  // 2. Unseen finished persona thread + open PR sit in ready_to_check.
  const checkKeys = boardModel.byBucket.ready_to_check.map((c) => c.key);
  assert.ok(checkKeys.includes("agent:agent-fin-unseen"));
  assert.ok(checkKeys.includes("workstream:LAB-479"));
  const personaCard = boardModel.byBucket.ready_to_check.find((c) => c.key === "agent:agent-fin-unseen");
  assert.equal(personaCard?.actor?.kind, "persona");
  assert.equal(personaCard?.actor?.name, "Forger");
  assert.equal(personaCard?.containerLabel, "#ops");
  assert.equal(personaCard?.receipt, "Drafted 3 options; recommends Option B ($4k savings).");
  assert.equal(personaCard?.canCheck, true);
  assert.equal(boardModel.hasPersonaActors, true);

  // 3. Running session sits in in_progress.
  assert.deepEqual(
    boardModel.byBucket.in_progress.map((c) => c.key),
    ["agent:agent-running"],
  );

  // 4. Checked idle session + merged PR from today sit in done_today.
  const doneKeys = boardModel.byBucket.done_today.map((c) => c.key);
  assert.ok(doneKeys.includes("agent:agent-fin-checked"));
  assert.ok(doneKeys.includes("workstream:LAB-474"));

  // 5. Swim lane grouping by container and by persona actor works cleanly.
  const byContainer = groupCatchupCards(boardModel.cards, "container");
  assert.ok(byContainer.some((l) => l.label === "#ops"));
  assert.ok(byContainer.some((l) => l.label === "order-up"));

  const byActor = groupCatchupCards(boardModel.cards, "actor");
  assert.ok(byActor.some((l) => l.label === "Forger"));

  // 6. Newer activity on a checked agent automatically re-surfaces it to ready_to_check!
  const resurfaced = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board: null,
    builder: null,
    catchupState: {
      checked: { "agent:agent-fin-checked": NOW - 20 * 60_000 },
      receipts: {
        "agent:agent-fin-checked": {
          text: "Follow-up fix pushed after review.",
          at: NOW - 2 * 60_000,
          source: "excerpt",
        },
      },
      updatedAt: NOW,
    },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  assert.ok(resurfaced.byBucket.ready_to_check.some((c) => c.key === "agent:agent-fin-checked"));

  // 7. Backfill selector returns recent non-closed agents sorted newest-first.
  const backfill = selectReceiptBackfillAgentIds(agents, NOW, DAY_START);
  assert.ok(backfill.includes("agent-fin-unseen"));
  assert.ok(backfill.includes("agent-fin-checked"));
});

test("serializeWrite preserves concurrent updates and does not emit unhandled rejections on failure", async () => {
  const dir = await mkdtemp(join(tmpdir(), "catchup-conc-"));
  const file = join(dir, "catchup-state.json");
  try {
    // Run 12 concurrent mutations against the same state file; none may clobber another.
    await Promise.all([
      ...Array.from({ length: 6 }, (_, i) =>
        markCatchupChecked(`agent:c-${i}`, NOW - i * 1_000, { file, nowMs: NOW }),
      ),
      ...Array.from({ length: 6 }, (_, i) =>
        recordCatchupReceipt(
          `agent:r-${i}`,
          { text: `Receipt ${i}`, at: NOW - i * 1_000, source: "excerpt" },
          { file, nowMs: NOW },
        ),
      ),
    ]);
    const state = await readCatchupStateFile(file);
    for (let i = 0; i < 6; i += 1) {
      assert.equal(state.checked[`agent:c-${i}`], NOW - i * 1_000);
      assert.equal(state.receipts[`agent:r-${i}`]?.text, `Receipt ${i}`);
    }

    // Monotonic markCatchupChecked returns the effective (stored) timestamp.
    const older = await markCatchupChecked("agent:c-0", NOW - 50_000, { file, nowMs: NOW });
    assert.equal(older.checkedAtMs, NOW);

    // Failed serialized task rejects caller without leaking an unhandled rejection on the chain.
    let unhandled = 0;
    const onUnhandled = () => {
      unhandled += 1;
    };
    process.on("unhandledRejection", onUnhandled);
    try {
      await assert.rejects(
        () => serializeWrite(file, async () => { throw new Error("boom"); }),
        /boom/,
      );
      await new Promise((resolve) => setTimeout(resolve, 20));
      assert.equal(unhandled, 0);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("corrupt catch-up state file refuses silent overwrite and preserves bytes on disk", async () => {
  const dir = await mkdtemp(join(tmpdir(), "catchup-corrupt-"));
  const file = join(dir, "catchup-state.json");
  const sentinel = "{not-valid-json";
  try {
    await writeFile(file, sentinel, "utf8");
    await assert.rejects(() => readCatchupStateFile(file));
    await assert.rejects(() => markCatchupChecked("agent:x", NOW, { file, nowMs: NOW }));
    // Turn hook swallows error cleanly and does not overwrite the corrupt file.
    await catchupTurnEnded(
      { agent: { id: "x", background: false }, turnId: "t1", outcome: { kind: "failed", error: { message: "err" } } },
      { paseo: {} },
      { file, nowMs: NOW },
    );
    assert.equal(await readFile(file, "utf8"), sentinel);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("pruneCatchupState enforces RETENTION_MS and MAX_STORE_ENTRIES", () => {
  const checked = {};
  const receipts = {};
  for (let i = 0; i < MAX_STORE_ENTRIES + 25; i += 1) {
    checked[`agent:k-${i}`] = NOW - i * 1_000;
    receipts[`agent:k-${i}`] = { text: `r-${i}`, at: NOW - i * 1_000, source: "excerpt" };
  }
  checked["agent:expired"] = NOW - RETENTION_MS - 1_000;
  receipts["agent:expired"] = { text: "old", at: NOW - RETENTION_MS - 1_000, source: "excerpt" };

  const pruned = pruneCatchupState({ checked, receipts, updatedAt: NOW }, NOW);
  assert.equal(Object.keys(pruned.checked).length, MAX_STORE_ENTRIES);
  assert.equal(Object.keys(pruned.receipts).length, MAX_STORE_ENTRIES);
  assert.equal(pruned.checked["agent:expired"], undefined);
  assert.equal(pruned.receipts["agent:expired"], undefined);
  assert.equal(pruned.checked["agent:k-0"], NOW);
});

test("attemptedBackfill respects cooldown before retrying empty agents", async () => {
  const dir = await mkdtemp(join(tmpdir(), "catchup-cooldown-"));
  const file = join(dir, "catchup-state.json");
  clearAttemptedBackfillForTest();
  let calls = 0;
  const fakePaseo = {
    agents: {
      ref: () => ({
        timeline: {
          refetch: async () => {
            calls += 1;
            return { entries: [] };
          },
        },
      }),
    },
  };
  try {
    await catchupStateHandler({ agentIds: ["empty-1"] }, { paseo: fakePaseo }, { file, nowMs: NOW });
    assert.equal(calls, 1);
    // Within cooldown: skipped.
    await catchupStateHandler({ agentIds: ["empty-1"] }, { paseo: fakePaseo }, { file, nowMs: NOW + 1_000 });
    assert.equal(calls, 1);
    // Past cooldown: retried.
    await catchupStateHandler(
      { agentIds: ["empty-1"] },
      { paseo: fakePaseo },
      { file, nowMs: NOW + BACKFILL_RETRY_COOLDOWN_MS + 1_000 },
    );
    assert.equal(calls, 2);
  } finally {
    clearAttemptedBackfillForTest();
    await rm(dir, { recursive: true, force: true });
  }
});

test("Pass entries deduplicate linked review workstreams and recent gates keep stable keys", () => {
  const andon = buildAndonBoard({
    projects: [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }],
    workspaces: [],
    agents: [],
    board: null,
    builder: null,
    nowMs: NOW,
  });
  const board = {
    projects: [
      {
        key: "order-up",
        label: "order-up",
        repositories: ["tee8z/order-up"],
        needsYouCount: 0,
        workstreams: [
          {
            issueRef: "LAB-479",
            issueId: 479,
            title: "Catch-up board",
            status: "active",
            stage: "pr",
            track: { stage: "pr", index: 4, stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"] },
            needsYou: false,
            runId: "run-pass-1",
            attempt: 1,
            deployedTo: null,
            movedAt: new Date(NOW - 5 * 60_000).toISOString(),
            prs: ["https://github.com/tee8z/order-up/pull/265"],
            tracked: true,
            laneRuns: [],
          },
        ],
      },
    ],
    unfiled: [],
    needsYou: [],
    needsYouCount: 0,
    observed: new Date(NOW).toISOString(),
    pending: false,
  };
  const gitQueue = [
    {
      id: "q1",
      run_id: "run-pass-1",
      target: "order-up",
      state: "waiting_approval",
      position: 1,
      source_ref: "feat/catchup-board",
      target_ref: "main",
      source_head: "b527f738b9c195243190f7d2e974f377e442d0d9",
      can_approve: true,
    },
  ];
  const builder = {
    reachable: true,
    running: 0,
    waiting: 0,
    gateBlocked: false,
    staleGates: [],
    recentGates: [
      { project: "order-up", title: "plugin", outcome: "ok", ok: true, ranMinutes: 1, agoMinutes: 5, lane: "quick", agentId: null },
    ],
    witnessAlerts: [],
    activeUnits: [],
    codingUnits: [],
    waitingGates: [],
  };
  const m1 = buildCatchupBoard({
    andon,
    agents: [],
    workspaces: [],
    board,
    builder,
    gitQueue,
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  // Only one ready_to_check card (Pass), not a duplicate workstream:LAB-479 card.
  assert.equal(m1.byBucket.ready_to_check.length, 1);
  assert.equal(m1.byBucket.ready_to_check[0].action, "approve_pass");
  assert.equal(m1.byBucket.ready_to_check[0].activityMs, NOW - 5 * 60_000);
  // Actionable Pass card populates inline source-of-truth and Show + single Ask block.
  assert.equal(m1.byBucket.ready_to_check[0].sourceOfTruth?.kind, "pr");
  assert.equal(m1.byBucket.ready_to_check[0].blocks?.length, 2);
  assert.equal(m1.byBucket.ready_to_check[0].blocks?.[0].type, "show");
  assert.equal(m1.byBucket.ready_to_check[0].blocks?.[1].type, "ask");
  assert.equal(m1.byBucket.ready_to_check[0].canCheck, false);
  // Gate key is stable (does not embed array index).
  assert.equal(m1.byBucket.done_today[0].key, "gate:order-up:quick:plugin");
});

test("sanitizeCatchupSourceContext and sanitizeCatchupBlocks enforce single-Ask, URL hygiene, scrubbing, and watermarks", () => {
  // Source of truth scrubs secrets & host paths and rejects unsafe/credentialed URLs.
  const src = sanitizeCatchupSourceContext({
    kind: "slack",
    label: "Slack #ops",
    author: "Alice",
    timestamp: "2m ago",
    excerpt: "Failed with Bearer secretToken12345 reading /home/alice/secrets.env",
    url: "https://user:pass@example.com/private",
  });
  assert.ok(src);
  assert.equal(src.kind, "slack");
  assert.ok(!src.excerpt.includes("secretToken12345"));
  assert.ok(!src.excerpt.includes("/home/alice"));
  assert.equal(src.url, null);

  const validSrc = sanitizeCatchupSourceContext({
    kind: "pr",
    label: "PR #269",
    excerpt: "Reviewer flagged an irreversible row deletion.",
    url: "https://github.com/tee8z/order-up/pull/269",
  });
  assert.equal(validSrc?.url, "https://github.com/tee8z/order-up/pull/269");

  // Blocks enforce max 1 ask, dedupe IDs, positive integer revisions, and sanitized URLs.
  const blocks = sanitizeCatchupBlocks([
    {
      id: "evidence",
      revision: 2.9,
      type: "show",
      variant: "evidence",
      title: "Checks",
      rows: [{ label: "Stage", value: "quick/test failed with ghp_1234567890abcdef1234", tone: "danger" }],
    },
    {
      id: "ask-1",
      revision: 3,
      type: "ask",
      prompt: "Approve this head?",
      actionLabel: "Approve head",
      actionKind: "approve_pass",
    },
    {
      id: "ask-2",
      revision: 1,
      type: "ask",
      prompt: "Competing second ask should be dropped",
      actionLabel: "Retry",
      actionKind: "retry",
    },
    {
      id: "unstick-1",
      revision: 1,
      type: "unstick",
      kind: "permission",
      prompt: "Approve shell command in thread",
      actionLabel: "Open thread",
      url: "javascript:alert(1)",
    },
  ]);

  assert.equal(blocks.length, 3);
  assert.equal(blocks.filter((b) => b.type === "ask").length, 1);
  assert.equal(blocks[0].revision, 2);
  assert.ok(blocks[0].type === "show" && !blocks[0].rows[0].value.includes("ghp_"));
  assert.equal(blocks[2].type, "unstick");
  if (blocks[2].type === "unstick") {
    assert.equal(blocks[2].url, null);
  }
  assert.equal(hasBlockingBlock(blocks), true);
  assert.equal(hasBlockingBlock([blocks[0]]), false);

  // Deterministic bounded watermark segment supports same-second resurfacing.
  assert.equal(blockWatermarkSegment(blocks), "evidence@2,ask-1@3,unstick-1@1");
  const clipped = blockWatermarkSegment(blocks, 16);
  assert.ok(clipped && clipped.length <= 16);
  assert.notEqual(
    blockWatermarkSegment([{ ...blocks[0], revision: 2 }]),
    blockWatermarkSegment([{ ...blocks[0], revision: 3 }]),
  );

  // cleanReceiptText scrubs secrets and host paths symmetrically with sourceOfTruth.
  const scrubbedReceipt = cleanReceiptText("Error with Bearer tok_987654321 in /home/bob/key.pem");
  assert.ok(scrubbedReceipt && !scrubbedReceipt.includes("tok_987654321") && !scrubbedReceipt.includes("/home/bob"));

  // Caps: MAX_BLOCKS_PER_CARD (5 valid blocks -> 4) and MAX_SHOW_ROWS_PER_BLOCK (5 rows -> 4).
  const cappedBlocks = sanitizeCatchupBlocks([
    {
      id: "s1",
      revision: 1,
      type: "show",
      variant: "metric",
      rows: [
        { label: "r1", value: "v1" },
        { label: "r2", value: "v2" },
        { label: "r3", value: "v3" },
        { label: "r4", value: "v4" },
        { label: "r5", value: "v5" },
      ],
    },
    { id: "s2", revision: 1, type: "show", variant: "note", rows: [{ label: "k", value: "v" }] },
    { id: "s3", revision: 1, type: "show", variant: "note", rows: [{ label: "k", value: "v" }] },
    { id: "s4", revision: 1, type: "show", variant: "note", rows: [{ label: "k", value: "v" }] },
    { id: "s5", revision: 1, type: "show", variant: "note", rows: [{ label: "k", value: "v" }] },
  ]);
  assert.equal(cappedBlocks.length, MAX_BLOCKS_PER_CARD);
  assert.equal(cappedBlocks[0].type, "show");
  if (cappedBlocks[0].type === "show") {
    assert.equal(cappedBlocks[0].rows.length, MAX_SHOW_ROWS_PER_BLOCK);
  }
});

test("buildCatchupBoard populates needs_you blocks for retry, unstick-agent, and ask-decide without mislabeled retry", () => {
  const andon = {
    attention: [
      {
        key: "run:retry-ok",
        kind: "run",
        signal: "stopped",
        priority: 1,
        projectKey: "order-up",
        projectLabel: "order-up",
        title: "Retryable failed run",
        subtitle: null,
        context: "OUOSS-39",
        badgeLabel: "Checks failed",
        reason: "Verification stage quick/test failed with Bearer secretToken99999.",
        meta: null,
        ageText: "3m ago",
        sortTimeMs: NOW - 3 * 60_000,
        agentId: "ag-retry",
        runId: "run-123",
        issueRef: "OUOSS-39",
        issueId: 39,
        action: "retry",
        hasHistory: true,
      },
      {
        key: "run:retry-no-runid",
        kind: "run",
        signal: "stopped",
        priority: 2,
        projectKey: "order-up",
        projectLabel: "order-up",
        title: "Retry action missing runId",
        subtitle: null,
        context: "OUOSS-40",
        badgeLabel: "Checks failed",
        reason: "Checks failed.",
        meta: null,
        ageText: "4m ago",
        sortTimeMs: NOW - 4 * 60_000,
        agentId: "ag-norun",
        runId: null,
        issueRef: "OUOSS-40",
        issueId: 40,
        action: "retry",
        hasHistory: false,
      },
      {
        key: "agent:perm-1",
        kind: "agent",
        signal: "decision",
        priority: 0,
        projectKey: "order-up",
        projectLabel: "order-up",
        title: "Needs shell permission",
        subtitle: null,
        context: "order-up",
        badgeLabel: "Permission needed",
        reason: "Approve running cargo test.",
        meta: null,
        ageText: "1m ago",
        sortTimeMs: NOW - 60_000,
        agentId: "perm-1",
        runId: null,
        issueRef: null,
        issueId: null,
        action: null,
        hasHistory: false,
      },
      {
        key: "run:decide-1",
        kind: "run",
        signal: "decision",
        priority: 1,
        projectKey: "order-up",
        projectLabel: "order-up",
        title: "Needs owner decision",
        subtitle: null,
        context: "OUOSS-41",
        badgeLabel: "Decision needed",
        reason: "Choose Option A or Option B.",
        meta: null,
        ageText: "2m ago",
        sortTimeMs: NOW - 2 * 60_000,
        agentId: "ag-decide",
        runId: "run-456",
        issueRef: "OUOSS-41",
        issueId: 41,
        action: "decide",
        hasHistory: true,
      },
    ],
    inFlight: [],
    projects: [],
    needsYouCount: 4,
    movingCount: 0,
    waitingCount: 0,
    overallSignal: "stopped",
  };

  const model = buildCatchupBoard({
    andon,
    agents: [],
    workspaces: [],
    board: null,
    builder: null,
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });

  const byKey = new Map(model.byBucket.needs_you.map((c) => [c.key, c]));

  const retryCard = byKey.get("run:retry-ok");
  assert.ok(retryCard?.sourceOfTruth);
  assert.ok(!retryCard.receipt?.includes("secretToken99999"));
  assert.ok(!retryCard.sourceOfTruth.excerpt.includes("secretToken99999"));
  const retryAsk = retryCard.blocks?.find((b) => b.type === "ask");
  assert.equal(retryAsk?.type, "ask");
  if (retryAsk?.type === "ask") {
    assert.equal(retryAsk.actionKind, "retry");
  }

  // Missing runId must NOT emit a mislabeled retry Ask; falls back to decide/Open thread.
  const noRunCard = byKey.get("run:retry-no-runid");
  const noRunAsk = noRunCard?.blocks?.find((b) => b.type === "ask");
  assert.ok(noRunAsk && noRunAsk.type === "ask" && noRunAsk.actionKind === "decide");

  const permCard = byKey.get("agent:perm-1");
  const unstick = permCard?.blocks?.find((b) => b.type === "unstick");
  assert.ok(unstick && unstick.type === "unstick" && unstick.kind === "permission");

  const decideCard = byKey.get("run:decide-1");
  const decideAsk = decideCard?.blocks?.find((b) => b.type === "ask");
  assert.ok(decideAsk && decideAsk.type === "ask" && decideAsk.actionKind === "decide");
});

test("resolveBlockActionOwnership prevents publish/queue fallback and duplicate Open thread", () => {
  const fullCaps = {
    canOpenAgent: true,
    canApprovePass: true,
    canRetry: true,
    canOpenUrl: true,
  };

  // publish and queue Ask blocks have no dedicated inline RPC handler and must NOT fall back to open_agent.
  const publishAsk = {
    id: "ask-pub",
    revision: 1,
    updatedAtMs: 1,
    type: "ask",
    prompt: "Publish release?",
    actionLabel: "Publish",
    actionKind: "publish",
    tone: "primary",
  };
  const queueAsk = {
    ...publishAsk,
    id: "ask-queue",
    actionLabel: "Queue",
    actionKind: "queue",
  };
  assert.equal(resolveAskBlockActionTarget(publishAsk, fullCaps), null);
  assert.equal(resolveAskBlockActionTarget(queueAsk, fullCaps), null);
  assert.deepEqual(resolveBlockActionOwnership([publishAsk], fullCaps), {
    handlesOpenAgent: false,
    handlesApprovePass: false,
    handlesRetry: false,
  });

  // Two unstick blocks (first has URL, second has null URL) -> handlesOpenAgent must be true so Row 5 does not duplicate.
  const urlUnstick = {
    id: "u1",
    revision: 1,
    updatedAtMs: 1,
    type: "unstick",
    kind: "credential",
    prompt: "Re-authenticate.",
    actionLabel: "Sign in",
    url: "https://example.com/auth",
  };
  const threadUnstick = {
    id: "u2",
    revision: 1,
    updatedAtMs: 2,
    type: "unstick",
    kind: "permission",
    prompt: "Approve shell command.",
    actionLabel: "Open thread",
    url: null,
  };
  assert.equal(resolveUnstickBlockActionTarget(urlUnstick, fullCaps), "open_url");
  assert.equal(resolveUnstickBlockActionTarget(threadUnstick, fullCaps), "open_agent");
  assert.equal(
    resolveBlockActionOwnership([urlUnstick, threadUnstick], fullCaps).handlesOpenAgent,
    true,
  );

  // URL unstick without onOpenUrl falls back to open_agent and must claim handlesOpenAgent to prevent duplicate Row 5 Open thread.
  const noUrlCaps = { ...fullCaps, canOpenUrl: false };
  assert.equal(resolveUnstickBlockActionTarget(urlUnstick, noUrlCaps), "open_agent");
  assert.equal(resolveBlockActionOwnership([urlUnstick], noUrlCaps).handlesOpenAgent, true);
});
