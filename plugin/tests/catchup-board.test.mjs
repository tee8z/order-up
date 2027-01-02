import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { register } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  CATCHUP_AGING_THRESHOLDS,
  MAX_BLOCKS_PER_CARD,
  MAX_SHOW_ROWS_PER_BLOCK,
  blockWatermarkSegment,
  buildCardWatermarkId,
  cleanReceiptText,
  deriveCardTiming,
  extractActorMetadata,
  extractChannelLabelMetadata,
  formatDurationCompact,
  hasBlockingBlock,
  isWatermarkChecked,
  resolveAskBlockActionTarget,
  resolveBlockActionOwnership,
  resolveUnstickBlockActionTarget,
  sanitizeCatchupBlocks,
  sanitizeCatchupSourceContext,
  scrubCatchupText,
} = await import("../shared/catchup.ts");
const { isLoopbackHost, sanitizeNonLoopbackExternalUrl } = await import("../shared/host.ts");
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
  filterCatchupBoardModel,
  groupCatchupCards,
  selectReceiptBackfillAgentIds,
  summarizeCatchupProjects,
} = await import("../client/catchup-view.ts");
const {
  createCatchupBoardActions,
  createCatchupStore,
  resolveCheckTimestamp,
} = await import("../client/catchup-store.ts");
const { builderSummary } = await import("../shared/builder-board.ts");
const { focusBoard } = await import("../client/focus.ts");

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

  // 6. Newer finished-turn activity on a checked agent resurfaces it to ready_to_check,
  //    while an idle agent whose Paseo `requiresAttention` is false stays in done_today
  //    with checkedAtMs=null (so no broken Reopen action is advertised)!
  const idleCheckedCard = boardModel.byBucket.done_today.find((c) => c.key === "agent:agent-fin-checked");
  assert.ok(idleCheckedCard);
  assert.equal(idleCheckedCard.canCheck, false);
  assert.equal(idleCheckedCard.checkedAtMs, null);

  const idleUnchecked = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board: null,
    builder: null,
    catchupState: {
      checked: {},
      receipts: {
        "agent:agent-fin-checked": {
          text: "Already viewed directly in Paseo.",
          at: NOW - 2 * 60_000,
          source: "excerpt",
        },
      },
      updatedAt: NOW,
    },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  assert.ok(idleUnchecked.byBucket.done_today.some((c) => c.key === "agent:agent-fin-checked"));
  assert.ok(!idleUnchecked.byBucket.ready_to_check.some((c) => c.key === "agent:agent-fin-checked"));

  const finishedAgainAgents = agents.map((a) =>
    a.id === "agent-fin-checked" ? { ...a, requiresAttention: true, attentionReason: "finished" } : a,
  );
  const finishedAgainAndon = buildAndonBoard({
    projects,
    workspaces,
    agents: finishedAgainAgents,
    board: null,
    builder: null,
    nowMs: NOW,
  });
  const resurfaced = buildCatchupBoard({
    andon: finishedAgainAndon,
    agents: finishedAgainAgents,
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

  // 7. Unchecked finished turns expire from ready_to_check after 24h, while <24h stays visible,
  //    and uncovered idle Order Up run workers never enter ready_to_check when the board is ready.
  const expiryAgents = [
    {
      id: "ag-fin-23h",
      workspaceId: "ws-1",
      provider: "codex",
      model: "gpt-5.4",
      status: "idle",
      requiresAttention: true,
      attentionReason: "finished",
      backgroundWorkCount: 0,
      title: "Recent unread reply",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 23 * 3_600_000).toISOString(),
      runId: null,
      issueRef: null,
      projectLabel: "order-up",
      orderUpTitle: null,
      isRunWorker: false,
      actor: null,
      channelLabel: null,
    },
    {
      id: "ag-fin-25h",
      workspaceId: "ws-1",
      provider: "codex",
      model: "gpt-5.4",
      status: "idle",
      requiresAttention: true,
      attentionReason: "finished",
      backgroundWorkCount: 0,
      title: "Stale unread reply",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 25 * 3_600_000).toISOString(),
      runId: null,
      issueRef: null,
      projectLabel: "order-up",
      orderUpTitle: null,
      isRunWorker: false,
      actor: null,
      channelLabel: null,
    },
    {
      id: "ag-worker-idle",
      workspaceId: "ws-1",
      provider: "codex",
      model: "gpt-5.4",
      status: "idle",
      requiresAttention: true,
      attentionReason: "finished",
      backgroundWorkCount: 0,
      title: "Completed autonomous worker",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 5 * 60_000).toISOString(),
      runId: "run-merged-old",
      issueRef: "OU-1",
      projectLabel: "order-up",
      orderUpTitle: null,
      isRunWorker: true,
      actor: null,
      channelLabel: null,
    },
  ];
  const emptyLiveBoard = { projects: [], unfiled: [], needsYou: [], needsYouCount: 0, observed: new Date(NOW).toISOString(), pending: false };
  const expiryAndon = buildAndonBoard({
    projects,
    workspaces,
    agents: expiryAgents,
    board: emptyLiveBoard,
    builder: null,
    nowMs: NOW,
  });
  const expiryModel = buildCatchupBoard({
    andon: expiryAndon,
    agents: expiryAgents,
    workspaces,
    board: emptyLiveBoard,
    builder: null,
    catchupState: { checked: {}, receipts: {}, updatedAt: NOW },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  assert.deepEqual(
    expiryModel.byBucket.ready_to_check.map((c) => c.key),
    ["agent:ag-fin-23h"],
  );
  assert.ok(!expiryModel.cards.some((c) => c.key === "agent:ag-fin-25h"));
  assert.ok(!expiryModel.cards.some((c) => c.key === "agent:ag-worker-idle"));

  // A 25h-old finished turn acknowledged today stays in History with checkedAtMs=null (no broken Reopen).
  const ackedExpiredModel = buildCatchupBoard({
    andon: expiryAndon,
    agents: expiryAgents,
    workspaces,
    board: emptyLiveBoard,
    builder: null,
    catchupState: {
      checked: { "agent:ag-fin-25h": NOW - 25 * 3_600_000 },
      checkedAck: { "agent:ag-fin-25h": NOW - 60_000 },
      receipts: {},
      updatedAt: NOW,
    },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  const ackedExpiredCard = ackedExpiredModel.byBucket.done_today.find((c) => c.key === "agent:ag-fin-25h");
  assert.ok(ackedExpiredCard);
  assert.equal(ackedExpiredCard.checkedAtMs, null);

  // 8. An expired non-worker FINISHED thread linked to an open PR or Pass approval must NEVER
  //    reserve coveredRunIds / coveredIssueRefs and suppress the PR or Pass approval card.
  const linkedExpiredAgents = [
    {
      ...expiryAgents[1],
      id: "ag-exp-pr",
      issueRef: "OU-400",
      runId: "run-pr-open",
    },
    {
      ...expiryAgents[1],
      id: "ag-exp-pass",
      issueRef: "OU-401",
      runId: "run-pass-approve",
    },
  ];
  const linkedBoard = {
    projects: [
      {
        key: "order-up",
        label: "order-up",
        repositories: ["tee8z/order-up"],
        needsYouCount: 0,
        workstreams: [
          {
            issueRef: "OU-400",
            issueId: 400,
            title: "Open PR stays visible after linked chat expires",
            status: "active",
            stage: "pr",
            track: { stage: "pr", index: 4, stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"] },
            needsYou: false,
            runId: "run-pr-open",
            attempt: 1,
            deployedTo: null,
            movedAt: new Date(NOW - 30 * 60_000).toISOString(),
            prs: ["https://github.com/tee8z/order-up/pull/400"],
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
  const linkedPassQueue = [
    {
      id: 401,
      run_id: "run-pass-approve",
      target: "order-up",
      state: "ready",
      position: 1,
      source_ref: "feat/ou-401",
      target_ref: "main",
      source_head: "abcdef1234567890",
      can_approve: true,
    },
  ];
  const linkedAndon = buildAndonBoard({
    projects,
    workspaces,
    agents: linkedExpiredAgents,
    board: linkedBoard,
    builder: null,
    gitQueue: linkedPassQueue,
    nowMs: NOW,
  });
  const linkedModel = buildCatchupBoard({
    andon: linkedAndon,
    agents: linkedExpiredAgents,
    workspaces,
    board: linkedBoard,
    builder: null,
    gitQueue: linkedPassQueue,
    catchupState: { checked: {}, receipts: {}, updatedAt: NOW },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  assert.ok(linkedModel.byBucket.ready_to_check.some((c) => c.key === "workstream:OU-400"));
  assert.ok(linkedModel.byBucket.ready_to_check.some((c) => c.action === "approve_pass" && c.runId === "run-pass-approve"));
  assert.ok(!linkedModel.cards.some((c) => c.key === "agent:ag-exp-pr" || c.key === "agent:ag-exp-pass"));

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

function reviewCatchup(status, movedAt, title, prUrl, checked = {}) {
  const row = {
    issueRef: "DEMO-7", issueId: 7, title, status, stage: "review", runId: "review-7",
    track: { stage: "review", index: 3, stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"] },
    needsYou: false, tracked: true, laneRuns: [], attempt: 1, deployedTo: null,
    movedAt: movedAt == null ? null : new Date(movedAt).toISOString(),
    prs: prUrl ? [prUrl] : [],
  };
  const input = {
    projects: [], agents: [], workspaces: [], builder: null, nowMs: NOW,
    board: {
      projects: [{ key: "demo", label: "Demo", repositories: [], needsYouCount: 0, workstreams: [row] }],
      pending: false, unfiled: [], needsYou: [], needsYouCount: 0, observed: new Date(NOW).toISOString(),
    },
  };
  return buildCatchupBoard({
    ...input, andon: buildAndonBoard(input), localDayStartMs: DAY_START,
    catchupState: { checked, receipts: {}, updatedAt: NOW },
  });
}

test("completed reviews appear only in History for both verdicts without claiming a merge", () => {
  // The workstream projection does not carry a structured verdict.
  for (const [verdict, url, label, checked] of [
    ["pass", "https://github.com/example/demo/pull/7", "PR #7 · Review complete", {}],
    ["changes requested", "https://example.com/reviews/7", "Review complete", { "workstream:DEMO-7": NOW - 1 }],
  ]) {
    const model = reviewCatchup("done", DAY_START, verdict, url, checked);
    const focus = focusBoard(model, new Map(), "history");
    assert.equal(focus.counts.now, 0);
    assert.equal(focus.counts.waiting, 0);
    assert.equal(focus.counts.history, 1);
    assert.equal(model.catchupCount, 0);
    assert.equal(model.waitingCount, 0);
    assert.equal(model.unseenCount, 0);
    assert.equal(model.oldestWaiting, null);
    assert.equal(summarizeCatchupProjects(model, true)[0].waitingCount, 0);
    const [card] = focus.model.byBucket.done_today;
    assert.equal(card.statusLine, label);
    assert.equal(card.statusTone, "muted");
    assert.equal(card.actor.name, "Review complete");
    assert.doesNotMatch(card.actor.badge ?? "", /open|merged|live/i);
    assert.equal(card.prUrl, url);
    assert.equal(card.receipt, null);
    assert.equal(card.canCheck, false);
    assert.equal(card.checkedAtMs, null);
    assert.equal(card.waitingSinceMs, null);
  }
});

test("older reviews expire from history while active reviews remain actionable", () => {
  for (const movedAt of [DAY_START - 1, null]) {
    assert.deepEqual(reviewCatchup("done", movedAt, "Finished").cards, []);
    const active = reviewCatchup("active", movedAt, "Ongoing");
    assert.equal(active.waitingCount, 1);
    assert.equal(active.byBucket.ready_to_check[0].canCheck, true);
    assert.equal(focusBoard(active, new Map(), "now").counts.now, 1);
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

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

test("OUOSS-48: stale-render check sends card.activityMs (not Date.now()), server clamps clock skew, and newer reply resurfaces", async () => {
  const dir = await mkdtemp(join(tmpdir(), "catchup-stale-"));
  const file = join(dir, "catchup-state.json");
  try {
    const tSeen = NOW - 5 * 60_000;
    const tNewerUnseen = NOW - 2 * 60_000;
    const tClientSkewedFuture = NOW + 15 * 60_000;

    const sentInputs = [];
    const store = createCatchupStore({
      fetchState: async () => ({ checked: {}, receipts: {}, updatedAt: NOW }),
      checkRpc: async (input) => {
        sentInputs.push(input);
        return markCatchupChecked(input.key, input.checkedAtMs, { file, nowMs: NOW });
      },
      uncheckRpc: async (input) => unmarkCatchupChecked(input.key, { file, nowMs: NOW }),
      now: () => tClientSkewedFuture,
    });

    await store.refresh();

    // Card rendered before the newer reply arrived: activityMs is tSeen.
    const staleCard = { key: "agent:stale-1", activityMs: tSeen, blocks: null };
    assert.equal(resolveCheckTimestamp(staleCard), tSeen);
    const ok = await store.check(staleCard);
    assert.equal(ok, true);
    assert.deepEqual(sentInputs, [{ key: "agent:stale-1", checkedAtMs: tSeen }]);
    assert.equal(store.getSnapshot().state?.checked["agent:stale-1"], tSeen);

    // Server also clamps any skewed future timestamp from older clients to server nowMs.
    const clamped = await markCatchupChecked("agent:skewed-1", tClientSkewedFuture, {
      file,
      nowMs: NOW,
    });
    assert.equal(clamped.checkedAtMs, NOW);
    const persisted = await readCatchupStateFile(file);
    assert.equal(persisted.checked["agent:skewed-1"], NOW);

    // When the newer reply at tNewerUnseen (> tSeen) arrives, the card MUST resurface.
    const agents = decodeAgents([
      {
        key: encodeAgentGroup({
          id: "stale-1",
          workspaceId: "ws-1",
          provider: "codex",
          model: "gpt-5.4",
          status: "idle",
          requiresAttention: true,
          attentionReason: "finished",
          title: "Stale render check target",
          cwd: "/repo/order-up",
          lastActivityAt: new Date(tNewerUnseen).toISOString(),
          labels: {},
        }),
      },
    ]);
    const andon = buildAndonBoard({
      projects: [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }],
      workspaces: [
        {
          id: "ws-1",
          projectId: "p1",
          projectDisplayName: "order-up",
          directory: "/repo/order-up",
          name: "order-up",
          title: "Stale render check target",
          branch: "feat/ouoss-48",
          indicator: "idle",
        },
      ],
      agents,
      board: null,
      builder: null,
      nowMs: NOW,
    });
    const model = buildCatchupBoard({
      andon,
      agents,
      workspaces: [
        {
          id: "ws-1",
          projectId: "p1",
          projectDisplayName: "order-up",
          directory: "/repo/order-up",
          name: "order-up",
          title: "Stale render check target",
          branch: "feat/ouoss-48",
          indicator: "idle",
        },
      ],
      board: null,
      builder: null,
      catchupState: store.getSnapshot().state,
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    assert.deepEqual(
      model.byBucket.ready_to_check.map((c) => c.key),
      ["agent:stale-1"],
    );
    assert.equal(model.byBucket.done_today.length, 0);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("OUOSS-48: overlapping distinct cards retain independent successes and roll back only the failed key", async () => {
  const rpcA = deferred();
  const rpcB = deferred();
  const errors = [];

  const store = createCatchupStore({
    fetchState: async () => ({ checked: {}, receipts: {}, updatedAt: NOW - 10_000 }),
    checkRpc: (input) => (input.key === "agent:a" ? rpcA.promise : rpcB.promise),
    uncheckRpc: async (input) => ({ key: input.key }),
    onMutationError: (message, key, op) => errors.push({ message, key, op }),
  });

  await store.refresh();

  const pA = store.check({ key: "agent:a", activityMs: NOW - 30_000, blocks: null });
  const pB = store.check({ key: "agent:b", activityMs: NOW - 20_000, blocks: null });

  // Both keys are tracked concurrently in busyKeys and reflected optimistically.
  const midSnap = store.getSnapshot();
  assert.equal(midSnap.busyKeys.has("agent:a"), true);
  assert.equal(midSnap.busyKeys.has("agent:b"), true);
  assert.equal(midSnap.state?.checked["agent:a"], NOW - 30_000);
  assert.equal(midSnap.state?.checked["agent:b"], NOW - 20_000);

  // Card B succeeds first.
  rpcB.resolve({ key: "agent:b", checkedAtMs: NOW - 20_000 });
  assert.equal(await pB, true);
  assert.equal(store.getSnapshot().busyKeys.has("agent:b"), false);
  assert.equal(store.getSnapshot().busyKeys.has("agent:a"), true);

  // Card A fails later -> ONLY Card A rolls back; Card B's confirmed success is retained.
  rpcA.reject(new Error("Request failed: disk full requestType=rpc code=EIO"));
  assert.equal(await pA, false);

  const finalSnap = store.getSnapshot();
  assert.equal(finalSnap.busyKeys.size, 0);
  assert.equal(finalSnap.state?.checked["agent:a"], undefined);
  assert.equal(finalSnap.state?.checked["agent:b"], NOW - 20_000);
  assert.deepEqual(errors, [{ message: "disk full", key: "agent:a", op: "check" }]);
});

test("OUOSS-48: per-key FIFO serialization prevents out-of-order same-key races and stale polls never clobber updates", async () => {
  const order = [];
  const check1 = deferred();
  const uncheck1 = deferred();
  const stalePoll = deferred();
  const newerPoll = deferred();
  let pollCount = 0;

  const store = createCatchupStore({
    fetchState: () => {
      pollCount += 1;
      if (pollCount === 1) {
        return Promise.resolve({ checked: {}, receipts: {}, updatedAt: NOW - 60_000 });
      }
      if (pollCount === 2) return stalePoll.promise;
      return newerPoll.promise;
    },
    checkRpc: (input) => {
      order.push(`check:${input.key}`);
      return check1.promise;
    },
    uncheckRpc: (input) => {
      order.push(`uncheck:${input.key}`);
      return uncheck1.promise;
    },
  });

  await store.refresh();

  // Start a slow poll before local mutations begin.
  const stalePollPromise = store.refresh();

  // Queue check then uncheck on the same key while check is still in flight.
  const pCheck = store.check({ key: "agent:fifo", activityMs: NOW - 5_000, blocks: null });
  const pUncheck = store.uncheck({ key: "agent:fifo" });
  // Allow the queued head operation to start on the microtask queue.
  await Promise.resolve();
  await Promise.resolve();

  // Strict FIFO: uncheckRpc must NOT run until checkRpc settles.
  assert.deepEqual(order, ["check:agent:fifo"]);
  // Latest optimistic intent is uncheck, and key remains busy.
  assert.equal(store.getSnapshot().state?.checked["agent:fifo"], undefined);
  assert.equal(store.getSnapshot().busyKeys.has("agent:fifo"), true);

  // Settle check -> triggers queued uncheck.
  check1.resolve({ key: "agent:fifo", checkedAtMs: NOW - 5_000 });
  assert.equal(await pCheck, true);
  // Wait microtasks for queued uncheck to start.
  await Promise.resolve();
  await Promise.resolve();
  assert.deepEqual(order, ["check:agent:fifo", "uncheck:agent:fifo"]);
  assert.equal(store.getSnapshot().busyKeys.has("agent:fifo"), true);

  // Settle uncheck -> key becomes unchecked and idle.
  uncheck1.resolve({ key: "agent:fifo" });
  assert.equal(await pUncheck, true);
  assert.equal(store.getSnapshot().busyKeys.size, 0);
  assert.equal(store.getSnapshot().state?.checked["agent:fifo"], undefined);

  // Now the earlier stale poll resolves with an old checked entry for agent:fifo AND a fresh receipt.
  // Fencing must preserve the newer committed uncheck for agent:fifo while adopting other keys/receipts.
  stalePoll.resolve({
    checked: { "agent:fifo": NOW - 10_000, "agent:other": NOW - 4_000 },
    receipts: {
      "agent:other": { text: "Fresh receipt from poll", at: NOW - 4_000, source: "excerpt" },
    },
    updatedAt: NOW - 3_000,
  });
  assert.equal(await stalePollPromise, true);
  assert.equal(store.getSnapshot().state?.checked["agent:fifo"], undefined);
  assert.equal(store.getSnapshot().state?.checked["agent:other"], NOW - 4_000);
  assert.equal(
    store.getSnapshot().state?.receipts["agent:other"]?.text,
    "Fresh receipt from poll",
  );

  // Out-of-order failure of an older poll after a newer poll succeeds must NOT surface loadError.
  const olderSlowPoll = deferred();
  const fastNewPoll = deferred();
  let phase = 0;
  const store2 = createCatchupStore({
    fetchState: () => {
      phase += 1;
      return phase === 1 ? olderSlowPoll.promise : fastNewPoll.promise;
    },
    checkRpc: async (input) => ({ key: input.key, checkedAtMs: input.checkedAtMs ?? NOW }),
    uncheckRpc: async (input) => ({ key: input.key }),
  });
  const pOld = store2.refresh();
  const pNew = store2.refresh();
  fastNewPoll.resolve({
    checked: { "agent:fresh": NOW - 1_000 },
    receipts: {},
    updatedAt: NOW,
  });
  assert.equal(await pNew, true);
  olderSlowPoll.reject(new Error("old poll timed out"));
  assert.equal(await pOld, false);
  assert.equal(store2.getSnapshot().loadError, null);
  assert.equal(store2.getSnapshot().state?.checked["agent:fresh"], NOW - 1_000);

  // Conversely, an older poll succeeding AFTER a newer poll failed must NOT clear loadError
  // or overwrite state with stale data; and while the older poll hangs, `loading` MUST become
  // false immediately after the newer poll fails so Retry is never stuck disabled.
  const staleOkPoll = deferred();
  const newerFailPoll = deferred();
  const recoveryPoll = deferred();
  let phase3 = 0;
  const store3 = createCatchupStore({
    fetchState: () => {
      phase3 += 1;
      if (phase3 === 1) return staleOkPoll.promise;
      if (phase3 === 2) return newerFailPoll.promise;
      return recoveryPoll.promise;
    },
    checkRpc: async (input) => ({ key: input.key, checkedAtMs: input.checkedAtMs ?? NOW }),
    uncheckRpc: async (input) => ({ key: input.key }),
  });
  const pStaleOk = store3.refresh();
  const pNewerFail = store3.refresh();
  assert.equal(store3.getSnapshot().loading, true);

  newerFailPoll.reject(new Error("Request failed: backend unreachable code=503"));
  assert.equal(await pNewerFail, false);
  assert.equal(store3.getSnapshot().loadError, "backend unreachable");
  assert.equal(store3.getSnapshot().hasLoaded, false);
  // Older poll is STILL hung, yet loading must be false so Retry is immediately enabled!
  assert.equal(store3.getSnapshot().loading, false);

  // User clicks Retry while older poll #1 is STILL hung -> poll #3 runs and recovers cleanly.
  const pRecover = store3.refresh();
  assert.equal(store3.getSnapshot().loading, true);
  recoveryPoll.resolve({
    checked: { "agent:recovered": NOW - 500 },
    receipts: {},
    updatedAt: NOW,
  });
  assert.equal(await pRecover, true);
  assert.equal(store3.getSnapshot().loading, false);
  assert.equal(store3.getSnapshot().loadError, null);
  assert.equal(store3.getSnapshot().hasLoaded, true);
  assert.equal(store3.getSnapshot().state?.checked["agent:recovered"], NOW - 500);

  // Finally the ancient poll #1 resolves -> dropped cleanly without rewinding state.
  staleOkPoll.resolve({
    checked: { "agent:stale": NOW - 90_000 },
    receipts: {},
    updatedAt: NOW - 90_000,
  });
  assert.equal(await pStaleOk, false);
  assert.equal(store3.getSnapshot().loadError, null);
  assert.equal(store3.getSnapshot().state?.checked["agent:recovered"], NOW - 500);
  assert.equal(store3.getSnapshot().state?.checked["agent:stale"], undefined);
});

test("OUOSS-48: failed catchupState reads surface loadError, preserve committed state on refresh failure, and recover on retry", async () => {
  let attempt = 0;
  const store = createCatchupStore({
    fetchState: async () => {
      attempt += 1;
      if (attempt === 1) throw new Error("Request failed: daemon offline code=ECONNREFUSED");
      if (attempt === 2) {
        return {
          checked: { "agent:saved": NOW - 10_000 },
          receipts: {
            "agent:saved": { text: "Saved receipt", at: NOW - 15_000, source: "excerpt" },
          },
          updatedAt: NOW - 10_000,
        };
      }
      if (attempt === 3) throw new Error("Request failed: transient timeout");
      return {
        checked: { "agent:saved": NOW - 10_000 },
        receipts: {
          "agent:saved": { text: "Saved receipt", at: NOW - 15_000, source: "excerpt" },
        },
        updatedAt: NOW,
      };
    },
    checkRpc: async (input) => ({ key: input.key, checkedAtMs: input.checkedAtMs ?? NOW }),
    uncheckRpc: async (input) => ({ key: input.key }),
  });

  // Initial load fails -> unavailable state with clean error message.
  assert.equal(await store.refresh(), false);
  assert.equal(store.getSnapshot().hasLoaded, false);
  assert.equal(store.getSnapshot().state, null);
  assert.equal(store.getSnapshot().loadError, "daemon offline");

  // Retry succeeds -> loads saved checked state and receipts, clears error.
  assert.equal(await store.refresh(), true);
  assert.equal(store.getSnapshot().hasLoaded, true);
  assert.equal(store.getSnapshot().loadError, null);
  assert.equal(store.getSnapshot().state?.checked["agent:saved"], NOW - 10_000);
  assert.equal(store.getSnapshot().state?.receipts["agent:saved"]?.text, "Saved receipt");

  // Subsequent poll failure -> preserves committed state while exposing refresh error.
  assert.equal(await store.refresh(), false);
  assert.equal(store.getSnapshot().hasLoaded, true);
  assert.equal(store.getSnapshot().loadError, "transient timeout");
  assert.equal(store.getSnapshot().state?.checked["agent:saved"], NOW - 10_000);
  assert.equal(store.getSnapshot().state?.receipts["agent:saved"]?.text, "Saved receipt");

  // Recovery retry clears loadError again.
  assert.equal(await store.refresh(), true);
  assert.equal(store.getSnapshot().loadError, null);
});

test("OUOSS-57: cached reads stay read-only through an older poll and a pending Retry", async () => {
  const cached = {
    checked: { saved: NOW },
    receipts: { saved: { text: "Saved receipt", at: NOW, source: "excerpt" } },
    updatedAt: NOW,
  };
  const older = deferred();
  const retry = deferred();
  const reads = [
    () => cached,
    () => older.promise,
    () => { throw new Error("offline"); },
    () => ({ ...cached, checked: { saved: "invalid" } }),
    () => retry.promise,
  ];
  const writes = [];
  const store = createCatchupStore({
    fetchState: async () => reads.shift()(),
    checkRpc: async ({ key }) => {
      writes.push(`check:${key}`);
      return { key, checkedAtMs: NOW };
    },
    uncheckRpc: async ({ key }) => {
      writes.push(`uncheck:${key}`);
      return { key };
    },
  });
  const fresh = { key: "fresh", activityMs: NOW, blocks: null };
  const saved = { key: "saved" };
  async function assertReadOnly() {
    const before = store.getSnapshot();
    assert.ok(before.loadError);
    assert.deepEqual(before.state, cached);
    const check = store.check(fresh);
    const uncheck = store.uncheck(saved);
    assert.equal(store.getSnapshot(), before, "no optimistic update or busy keys");
    assert.deepEqual(await Promise.all([check, uncheck]), [false, false]);
    assert.deepEqual(writes, []);
  }

  assert.equal(await store.refresh(), true);
  const stale = store.refresh();
  assert.equal(await store.refresh(), false);
  await assertReadOnly();
  older.resolve({ checked: {}, receipts: {}, updatedAt: NOW - 1 });
  assert.equal(await stale, false);
  await assertReadOnly();
  assert.equal(await store.refresh(), false, "invalid data must not restore writes");
  const recovery = store.refresh();
  await assertReadOnly();
  retry.resolve(cached);
  assert.equal(await recovery, true);
  assert.equal(await store.check(fresh), true);
  assert.equal(await store.uncheck(saved), true);
  assert.deepEqual(writes, ["check:fresh", "uncheck:saved"]);
});

test("OUOSS-57: a failed refresh allows dispatched writes to settle but blocks queued RPCs", async () => {
  const started = deferred();
  const result = deferred();
  let offline = false;
  const writes = [];
  const store = createCatchupStore({
    fetchState: async () => {
      if (offline) throw new Error("offline");
      return { checked: {}, receipts: {}, updatedAt: NOW };
    },
    checkRpc: ({ key }) => {
      writes.push(`check:${key}`);
      started.resolve();
      return result.promise;
    },
    uncheckRpc: async ({ key }) => {
      writes.push(`uncheck:${key}`);
      return { key };
    },
  });
  await store.refresh();
  const card = { key: "pending", activityMs: NOW, blocks: null };
  const inFlight = store.check(card);
  await started.promise;
  const queued = store.uncheck(card);
  offline = true;
  assert.equal(await store.refresh(), false);
  result.resolve({ key: card.key, checkedAtMs: NOW, acknowledgedAtMs: NOW });
  assert.equal(await inFlight, true);
  assert.equal(await queued, false);
  const snap = store.getSnapshot();
  assert.equal(snap.state.checked.pending, NOW);
  assert.equal(snap.busyKeys.size, 0);
  assert.equal(snap.loadError, "offline");
  assert.equal(await store.uncheck(card), false);
  assert.deepEqual(writes, ["check:pending"]);
});

async function openFixture(checkRpc = async (input) => input) {
  const writes = [];
  const saved = { checked: {}, receipts: {}, updatedAt: NOW };
  const store = createCatchupStore({
    fetchState: async () => saved,
    checkRpc: (input) => {
      writes.push(input);
      return checkRpc(input);
    },
    uncheckRpc: async (input) => {
      writes.push(input);
      return input;
    },
    now: () => NOW,
  });
  await store.refresh();
  const card = {
    agentId: "a", key: "agent:a", canCheck: true, blocks: null,
    activityMs: NOW - 5000, watermarkId: "turn-1",
  };
  // The board creates new actions each render, retaining only the host store.
  const actions = (openAgent, getCurrentCard) => createCatchupBoardActions({
    store, openAgent, getCurrentCard, catchupUnavailable: store.getSnapshot().loadError !== null,
  });
  return { actions, card, saved, store, writes };
}

async function observeVoidOpen(t, cleanup) {
  const { actions, card, store, writes } = await openFixture();
  const expected = { key: card.key, checkedAtMs: card.activityMs, watermarkId: card.watermarkId };
  let current = card;
  const dispatches = [];
  const callbacks = actions(
    (id) => { dispatches.push({ id, writes: writes.slice() }); },
    (key, agentId) => current?.key === key && current.agentId === agentId ? current : undefined,
  );
  // Keep cleanup in the press turn, before the first promise continuation.
  const opening = callbacks.onOpenAgent(card.agentId, card);
  const beforeCleanup = writes.slice();
  if (cleanup !== "mounted") current = null;
  if (cleanup === "dispose") store.dispose();
  await opening;
  const settled = writes.slice();
  t.diagnostic(JSON.stringify({ cleanup, dispatches, beforeCleanup, settled }));
  assert.deepEqual(dispatches, [{ id: card.agentId, writes: [] }]);
  assert.equal(store.getSnapshot().busyKeys.size, 0);
  if (cleanup === "dispose") {
    assert.deepEqual(settled, beforeCleanup, "no RPC may start after disposal");
  }
  assert.deepEqual(settled, [expected], "Open must preserve the original evidence exactly once");
  if (cleanup !== "mounted") assert.deepEqual(beforeCleanup, [expected]);
}

test("OUOSS-65: void Open while the board stays mounted", async (t) => {
  await observeVoidOpen(t, "mounted");
});

test("OUOSS-65: void Open immediately followed by layout cleanup", async (t) => {
  await observeVoidOpen(t, "layout");
});

test("OUOSS-65: void Open immediately followed by layout cleanup and disposal", async (t) => {
  await observeVoidOpen(t, "dispose");
});

test("OUOSS-65: Reopen inside the Open RPC waits for the same-key check to settle", async () => {
  const result = deferred();
  let reopening;
  const { actions, card, store, writes } = await openFixture(() => {
    reopening = store.uncheck(card);
    return result.promise;
  });
  const expected = { key: card.key, checkedAtMs: card.activityMs, watermarkId: card.watermarkId };
  const opening = actions(() => {}).onOpenAgent(card.agentId, card);
  assert.deepEqual(writes, [expected]);
  // Let any incorrectly unreserved Reopen run before the check can settle.
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(writes, [expected]);
  assert.equal(store.getSnapshot().busyKeys.has(card.key), true);
  assert.equal(store.getSnapshot().state.checked[card.key], undefined);
  result.resolve(expected);
  await opening;
  assert.equal(await reopening, true);
  assert.deepEqual(writes, [expected, { key: card.key }]);
  assert.equal(store.getSnapshot().state.checked[card.key], undefined);
  assert.equal(store.getSnapshot().busyKeys.size, 0);
});

test("OUOSS-65: a thrown or rejected check releases the key for the next void Open", async () => {
  for (const failure of ["throw", "reject"]) {
    let attempts = 0;
    const { actions, card, store, writes } = await openFixture((input) => {
      if (++attempts > 1) return Promise.resolve(input);
      const error = new Error("check failed");
      if (failure === "throw") throw error;
      return Promise.reject(error);
    });
    const open = () => actions(() => {}).onOpenAgent(card.agentId, card);
    await open();
    assert.equal(store.getSnapshot().busyKeys.size, 0);
    assert.equal(store.getSnapshot().state.checked[card.key], undefined);
    const retry = open();
    assert.equal(attempts, 2, "the retry must enter the RPC before cleanup");
    await retry;
    assert.deepEqual(writes[1], writes[0]);
    assert.equal(store.getSnapshot().state.checked[card.key], card.activityMs);
    assert.equal(store.getSnapshot().busyKeys.size, 0);
  }
});

test("OUOSS-65: thenable Open still rechecks the committed card at queued dispatch", async () => {
  const { actions, card, store, writes } = await openFixture();
  let current = card;
  const unsubscribe = store.subscribe(() => {
    if (store.getSnapshot().busyKeys.has(card.key)) queueMicrotask(() => { current = null; });
  });
  await actions(async () => {}, () => current).onOpenAgent(card.agentId, card);
  unsubscribe();
  assert.equal(current, null);
  assert.deepEqual(writes, []);
  assert.equal(store.getSnapshot().busyKeys.size, 0);
});

test("OUOSS-60: Open handles throws and rejections without acknowledging or surfacing host errors", async () => {
  const { actions, card, store, writes } = await openFixture();
  const before = store.getSnapshot();
  const fail = () => { throw new Error("private navigation detail"); };
  await actions(fail).onOpenAgent("a", card);
  await actions(async () => fail()).onOpenAgent("a", card);
  assert.equal(store.getSnapshot(), before);
  assert.deepEqual(writes, []);

  await actions((id) => {
    assert.equal(id, "a");
    assert.equal(store.getSnapshot(), before, "no optimistic check before synchronous dispatch");
  }).onOpenAgent("a", card);
  assert.deepEqual(writes, [{ key: card.key, checkedAtMs: card.activityMs, watermarkId: "turn-1" }]);
});

test("OUOSS-60: delayed Open on an untimed finished card leaves a newer receipt unseen", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "catchup-untimed-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, "state.json");
  const store = createCatchupStore({
    fetchState: () => readCatchupStateFile(file),
    checkRpc: ({ key, checkedAtMs, watermarkId }) =>
      markCatchupChecked(key, checkedAtMs, { file, nowMs: NOW, watermarkId }),
    uncheckRpc: ({ key }) => unmarkCatchupChecked(key, { file, nowMs: NOW }),
    now: () => NOW,
  });
  const agents = decodeAgents([{ key: encodeAgentGroup({
    id: "untimed", workspaceId: "ws-1", provider: "codex", model: null,
    status: "idle", requiresAttention: true, attentionReason: "finished",
    title: "Finished task", cwd: "/repo/order-up", lastActivityAt: null, labels: {},
  }) }]);
  const inputs = { agents, projects: [], workspaces: [], board: null, builder: null, nowMs: NOW };
  const andon = buildAndonBoard(inputs);
  const currentCard = () => buildCatchupBoard({
    ...inputs, andon, localDayStartMs: DAY_START, catchupState: store.getSnapshot().state,
  }).cards[0];
  assert.equal(await store.refresh(), true);
  const original = currentCard();
  assert.equal(original.activityMs, 0);
  assert.equal(original.canCheck, true);
  const navigation = deferred();
  const opened = [];
  const actions = createCatchupBoardActions({
    store, catchupUnavailable: false, getCurrentCard: currentCard,
    openAgent: (id) => { opened.push(id); return navigation.promise; },
  });
  const opening = actions.onOpenAgent(original.agentId, original);
  assert.deepEqual(opened, ["untimed"]);
  await recordCatchupReceipt(original.key, {
    text: "New reply", source: "excerpt", at: NOW - 1000, turnId: "new-turn",
  }, { file, nowMs: NOW });
  assert.equal(await store.refresh(), true);
  assert.notEqual(currentCard().watermarkId, original.watermarkId);
  navigation.resolve();
  await opening;
  const latest = currentCard();
  assert.equal(latest.activityMs, NOW - 1000);
  assert.equal(latest.receipt, "New reply");
  assert.equal(latest.bucket, "ready_to_check");
  assert.equal(latest.unseen, true);
  assert.deepEqual((await readCatchupStateFile(file)).checked, {});
});

test("OUOSS-60: Open requires a positive resolved millisecond but manual Checked may omit it", async () => {
  const { actions, card, store, writes } = await openFixture();
  const opened = [];
  const { onOpenAgent } = actions((id) => { opened.push(id); });
  for (const activityMs of [0, 0.5, -1, NaN, Infinity]) {
    await onOpenAgent("a", { ...card, activityMs });
  }
  assert.equal(opened.length, 5);
  assert.deepEqual(writes, []);
  await onOpenAgent("a", { ...card, activityMs: 1 });
  assert.equal(writes[0].checkedAtMs, 1);
  await store.check({ key: "manual", activityMs: 0 });
  assert.deepEqual(writes[1], { key: "manual" });
});

test("OUOSS-60: delayed Open acknowledges only the displayed activity and watermark", async () => {
  const { actions, card, saved, store, writes } = await openFixture();
  const navigation = deferred();
  const original = card.activityMs;
  const opening = actions(() => navigation.promise).onOpenAgent("a", card);
  assert.equal(store.getSnapshot().busyKeys.size, 0);
  card.activityMs = NOW;
  card.watermarkId = "turn-2";
  saved.receipts[card.key] = { text: "New reply", at: NOW, source: "excerpt", turnId: "turn-2" };
  await store.refresh();
  navigation.resolve();
  await opening;
  assert.deepEqual(writes, [{ key: card.key, checkedAtMs: original, watermarkId: "turn-1" }]);
  const { state } = store.getSnapshot();
  assert.equal(isWatermarkChecked({
    activityMs: original, checkedAtMs: state.checked[card.key],
    watermarkId: "turn-2", checkedWatermarkId: state.watermarks[card.key],
  }), false, "a different turn at the same timestamp stays visible");
});

test("OUOSS-60: an eligible replacement cannot substitute new activity for the opened evidence", async () => {
  const { actions, card, writes } = await openFixture();
  const navigation = deferred();
  let current = { ...card };
  const opening = actions(() => navigation.promise, () => current).onOpenAgent("a", card);
  current = { ...card, activityMs: NOW, watermarkId: "turn-2" };
  navigation.resolve();
  await opening;
  assert.deepEqual(writes, [{ key: card.key, checkedAtMs: card.activityMs, watermarkId: "turn-1" }]);
});

test("OUOSS-60: missing, retargeted or blocked replacements cancel a delayed Open", async () => {
  const { actions, card, writes, store } = await openFixture();
  for (const replacement of [
    undefined,
    { ...card, key: "other" },
    { ...card, agentId: "b" },
    { ...card, canCheck: false },
    { ...card, blocks: [{ type: "ask" }] },
  ]) {
    let current = card;
    const navigation = deferred();
    const opening = actions(() => navigation.promise, () => current).onOpenAgent("a", card);
    current = replacement;
    navigation.resolve();
    await opening;
  }
  assert.deepEqual(writes, []);
  assert.equal(store.getSnapshot().busyKeys.size, 0);
});

test("OUOSS-60: a committed optimistic Done card permits its own Open unless a blocker arrives", async () => {
  for (const blocked of [false, true]) {
    const { actions, store, writes } = await openFixture();
    const agents = [{
      id: "a", workspaceId: "ws-a", status: "idle", title: "Update", provider: "codex", model: null,
      requiresAttention: true, attentionReason: "finished", backgroundWorkCount: 0,
      cwd: "/repo/order-up", lastActivityAt: new Date(NOW).toISOString(),
      runId: null, issueRef: null, projectLabel: "order-up", orderUpTitle: null, isRunWorker: false,
    }];
    const andon = buildAndonBoard({ projects: [], workspaces: [], agents, board: null, builder: null, nowMs: NOW });
    const model = () => buildCatchupBoard({
      andon, workspaces: [], agents, board: null, builder: null,
      nowMs: NOW, localDayStartMs: DAY_START, catchupState: store.getSnapshot().state,
    });
    let current = model().cards[0];
    const original = current;
    assert.equal(original.canCheck, true);
    let optimistic;
    const unsubscribe = store.subscribe(() => {
      current = model().cards[0];
      if (store.getSnapshot().busyKeys.has(original.key)) {
        optimistic = current;
        if (blocked) current = { ...current, blocks: [{ type: "unstick" }] };
      }
    });
    await actions(() => {}, (key, agentId) =>
      current.key === key && current.agentId === agentId ? current : undefined,
    ).onOpenAgent("a", original);
    unsubscribe();
    assert.equal(optimistic.bucket, "done_today");
    assert.equal(optimistic.canCheck, false);
    assert.equal(store.getSnapshot().busyKeys.size, 0);
    assert.equal(current.canCheck, blocked);
    assert.deepEqual(writes, blocked ? [] : [
      { key: original.key, checkedAtMs: original.activityMs, watermarkId: original.watermarkId },
    ]);
  }
});

test("OUOSS-60: later Open across renders and explicit same-card actions supersede pending navigation", async () => {
  const { actions, card, writes } = await openFixture();
  const other = { ...card, agentId: "b", key: "agent:b" };
  const first = deferred();
  const opening = actions(() => first.promise).onOpenAgent("a", card);
  await actions(() => {}).onOpenAgent("b", other);
  first.resolve();
  await opening;
  assert.deepEqual(writes.map((w) => w.key), [other.key]);

  for (const action of ["onCheck", "onUncheck"]) {
    const next = deferred();
    const pending = actions(() => next.promise).onOpenAgent("a", card);
    actions()[action]({ ...card, watermarkId: "manual" });
    next.resolve();
    await pending;
    await new Promise((resolve) => setImmediate(resolve));
  }
  assert.deepEqual(writes.slice(1), [
    { key: card.key, checkedAtMs: card.activityMs, watermarkId: "manual" },
    { key: card.key },
  ]);
});

test("OUOSS-60: read failure invalidates Open across Retry without disabling cached navigation", async () => {
  const { actions, card, saved, store, writes } = await openFixture();
  const opened = [];
  const navigate = (id) => { opened.push(id); };
  const stale = actions(navigate);
  const first = deferred();
  const opening = actions(() => first.promise).onOpenAgent("a", card);
  saved.checked = { invalid: "bad timestamp" };
  assert.equal(await store.refresh(), false);
  const cached = actions(navigate);
  saved.checked = {};
  actions().onRetryCatchup();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(store.getSnapshot().loadError, null);
  first.resolve();
  await opening;
  await cached.onOpenAgent("a", card);
  saved.checked = { invalid: "bad timestamp" };
  await store.refresh();
  await stale.onOpenAgent("a", card);
  await actions(navigate).onOpenAgent("a", card);
  assert.deepEqual(opened, ["a", "a", "a"]);
  assert.deepEqual(writes, []);
});

test("OUOSS-60: only eligible Opens can acknowledge, including at queued dispatch", async () => {
  const { actions, card, saved, store, writes } = await openFixture();
  const opened = [];
  const navigate = (id) => { opened.push(id); };
  await actions(navigate).onOpenAgent("a", { ...card, canCheck: false });
  await actions(navigate).onOpenAgent("a", { ...card, blocks: [{ type: "ask" }] });
  assert.deepEqual(opened, ["a", "a"]);

  for (const change of [
    () => { store.dispose(); store.activate(); },
    (current) => { current.canCheck = false; },
    (current) => { current.blocks = [{ type: "unstick" }]; },
    async () => {
      saved.checked = { [card.key]: NOW };
      await store.refresh();
    },
  ]) {
    const current = { ...card };
    const next = deferred();
    const pending = actions(() => next.promise).onOpenAgent("a", current);
    await change(current);
    next.resolve();
    await pending;
  }
  assert.equal(store.getSnapshot().state.checked[card.key], NOW);

  const other = { ...card, agentId: "b", key: "agent:b" };
  const unsubscribe = store.subscribe(() => {
    if (store.getSnapshot().busyKeys.has(other.key)) other.canCheck = false;
  });
  await actions(navigate).onOpenAgent("b", other);
  unsubscribe();
  assert.equal(other.canCheck, false);
  assert.equal(store.getSnapshot().busyKeys.size, 0);
  assert.equal(store.getSnapshot().state.checked[other.key], undefined);
  assert.deepEqual(writes, []);
});

test("OUOSS-48: null movedAt review/PR workstreams can be checked, stay in done_today, resurface on newer movedAt, and stale_gate/witness expose Builder/Health flags", async () => {
  const dir = await mkdtemp(join(tmpdir(), "catchup-null-moved-"));
  const file = join(dir, "catchup-state.json");
  try {
    const makeBoard = (movedAt) => ({
      projects: [
        {
          key: "order-up",
          label: "order-up",
          repositories: ["tee8z/order-up"],
          needsYouCount: 0,
          workstreams: [
            {
              issueRef: "OUOSS-48",
              issueId: 48,
              title: "Catch-up state consistency",
              status: "active",
              stage: "pr",
              track: {
                stage: "pr",
                index: 4,
                stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"],
              },
              needsYou: false,
              runId: "run-null-moved",
              attempt: 1,
              deployedTo: null,
              movedAt,
              prs: ["https://github.com/tee8z/order-up/pull/299"],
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
    });

    const builder = builderSummary.parse({
      reachable: true,
      url: "http://127.0.0.1:8741/",
      running: 0,
      waiting: 0,
      recentGates: [],
      staleGates: [
        {
          project: "tee8z/order-up",
          title: "Stale gate lock",
          owner: "lab-job-stale",
          place: "gate/main",
          minutes: 14,
          agentId: null,
        },
      ],
      witnessAlerts: [
        {
          agentId: "ag-witness-1",
          kind: "thrashing",
          project: "order-up",
          title: "Repeated verifier flake",
          summary: "3 consecutive timeout failures in order-up",
          model: "codex/gpt-5.4",
          failStreak: 3,
          minutes: 12,
        },
      ],
    });

    const boardNull = makeBoard(null);
    const andon = buildAndonBoard({
      projects: [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }],
      workspaces: [],
      agents: [],
      board: boardNull,
      builder,
      nowMs: NOW,
    });

    // Unchecked null-movedAt PR sits in ready_to_check with activityMs === 0.
    const initial = buildCatchupBoard({
      andon,
      agents: [],
      workspaces: [],
      board: boardNull,
      builder,
      catchupState: { checked: {}, receipts: {}, updatedAt: NOW },
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    const prCard = initial.byBucket.ready_to_check.find((c) => c.key === "workstream:OUOSS-48");
    assert.ok(prCard);
    assert.equal(prCard.activityMs, 0);
    assert.equal(prCard.canCheck, true);
    assert.equal(resolveCheckTimestamp(prCard), undefined);

    // stale_gate exposes openBuilder=true and witness exposes openHealth=true + healthProject.
    const staleCard = initial.byBucket.needs_you.find((c) => c.statusLine === "STALE GATE");
    assert.ok(staleCard);
    assert.equal(staleCard.openBuilder, true);
    const witnessCard = initial.byBucket.needs_you.find((c) => c.key === "witness:ag-witness-1");
    assert.ok(witnessCard);
    assert.equal(witnessCard.openHealth, true);
    assert.equal(witnessCard.healthProject, "order-up");

    // Checking the null-movedAt row omits checkedAtMs -> server stamps NOW -> moves to done_today.
    const checkedRes = await markCatchupChecked(prCard.key, resolveCheckTimestamp(prCard), {
      file,
      nowMs: NOW,
    });
    assert.equal(checkedRes.checkedAtMs, NOW);
    assert.equal(checkedRes.acknowledgedAtMs, NOW);

    const afterCheck = buildCatchupBoard({
      andon,
      agents: [],
      workspaces: [],
      board: boardNull,
      builder,
      catchupState: {
        checked: { [prCard.key]: checkedRes.checkedAtMs },
        checkedAck: { [prCard.key]: checkedRes.acknowledgedAtMs },
        receipts: {},
        updatedAt: NOW,
      },
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    assert.equal(afterCheck.byBucket.ready_to_check.some((c) => c.key === prCard.key), false);
    const doneCard = afterCheck.byBucket.done_today.find((c) => c.key === prCard.key);
    assert.ok(doneCard);
    assert.equal(doneCard.canCheck, false);
    assert.equal(doneCard.checkedAtMs, NOW);

    // When a newer movedAt later arrives, the card resurfaces to ready_to_check.
    const boardMovedLater = makeBoard(new Date(NOW + 60_000).toISOString());
    const resurfaced = buildCatchupBoard({
      andon,
      agents: [],
      workspaces: [],
      board: boardMovedLater,
      builder,
      catchupState: {
        checked: { [prCard.key]: checkedRes.checkedAtMs },
        checkedAck: { [prCard.key]: checkedRes.acknowledgedAtMs },
        receipts: {},
        updatedAt: NOW,
      },
      nowMs: NOW + 60_000,
      localDayStartMs: DAY_START,
    });
    assert.equal(resurfaced.byBucket.ready_to_check.some((c) => c.key === prCard.key), true);

    // Next day, the checked null-movedAt row drops cleanly from done_today.
    const nextDay = buildCatchupBoard({
      andon,
      agents: [],
      workspaces: [],
      board: boardNull,
      builder,
      catchupState: {
        checked: { [prCard.key]: checkedRes.checkedAtMs },
        checkedAck: { [prCard.key]: checkedRes.acknowledgedAtMs },
        receipts: {},
        updatedAt: NOW,
      },
      nowMs: NOW + 24 * 60 * 60_000,
      localDayStartMs: DAY_START + 24 * 60 * 60_000,
    });
    assert.equal(nextDay.byBucket.done_today.some((c) => c.key === prCard.key), false);
    assert.equal(nextDay.byBucket.ready_to_check.some((c) => c.key === prCard.key), false);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("OUOSS-48: checking yesterday's or >30d-old activity persists via checkedAck, stays in done_today today, and resurfaces on newer activity", async () => {
  const dir = await mkdtemp(join(tmpdir(), "catchup-old-ack-"));
  const file = join(dir, "catchup-state.json");
  try {
    const tFortyFiveDaysAgo = NOW - 45 * 24 * 60 * 60_000;
    const tYesterday = DAY_START - 2 * 60 * 60_000;
    const tYesterdayNewer = DAY_START - 60 * 60_000;

    // 1. Checking 45-day-old activity MUST NOT be immediately pruned by 30-day retention!
    const oldCheck = await markCatchupChecked("agent:ancient-1", tFortyFiveDaysAgo, {
      file,
      nowMs: NOW,
    });
    assert.equal(oldCheck.checkedAtMs, tFortyFiveDaysAgo);
    assert.equal(oldCheck.acknowledgedAtMs, NOW);

    const persisted = await readCatchupStateFile(file);
    assert.equal(persisted.checked["agent:ancient-1"], tFortyFiveDaysAgo);
    assert.equal(persisted.checkedAck?.["agent:ancient-1"], NOW);

    // Writing a receipt on another agent preserves checkedAck and does not prune ancient-1.
    await recordCatchupReceipt(
      "agent:other-1",
      { text: "Unrelated receipt", at: NOW, source: "excerpt" },
      { file, nowMs: NOW },
    );
    const afterReceipt = await readCatchupStateFile(file);
    assert.equal(afterReceipt.checked["agent:ancient-1"], tFortyFiveDaysAgo);
    assert.equal(afterReceipt.checkedAck?.["agent:ancient-1"], NOW);

    // 2. Checking yesterday's finished turn + yesterday's PR today moves BOTH to done_today today
    //    (with Reopen available), still resurfaces on newer activity from yesterday evening,
    //    and drops cleanly tomorrow.
    const yestAgent = decodeAgents([
      {
        key: encodeAgentGroup({
          id: "yest-fin",
          workspaceId: "ws-1",
          provider: "codex",
          model: "gpt-5.4",
          status: "idle",
          requiresAttention: true,
          attentionReason: "finished",
          title: "Yesterday finished turn",
          cwd: "/repo/order-up",
          lastActivityAt: new Date(tYesterday).toISOString(),
          labels: {},
        }),
      },
    ]);
    const workspaces = [
      {
        id: "ws-1",
        projectId: "p1",
        projectDisplayName: "order-up",
        directory: "/repo/order-up",
        name: "order-up",
        title: "Yesterday finished turn",
        branch: "feat/yest",
        indicator: "idle",
      },
    ];
    const makeBoard = (movedAt) => ({
      projects: [
        {
          key: "order-up",
          label: "order-up",
          repositories: ["tee8z/order-up"],
          needsYouCount: 0,
          workstreams: [
            {
              issueRef: "OUOSS-99",
              issueId: 99,
              title: "Yesterday PR",
              status: "active",
              stage: "pr",
              track: {
                stage: "pr",
                index: 4,
                stages: ["shaping", "coding", "verifying", "review", "pr", "merged", "live"],
              },
              needsYou: false,
              runId: "run-yest-pr",
              attempt: 1,
              deployedTo: null,
              movedAt,
              prs: ["https://github.com/tee8z/order-up/pull/301"],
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
    });

    await markCatchupChecked("agent:yest-fin", tYesterday, { file, nowMs: NOW });
    await markCatchupChecked("workstream:OUOSS-99", tYesterday, { file, nowMs: NOW });
    const stateToday = await readCatchupStateFile(file);

    const boardYest = makeBoard(new Date(tYesterday).toISOString());
    const andonYest = buildAndonBoard({
      projects: [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }],
      workspaces,
      agents: yestAgent,
      board: boardYest,
      builder: null,
      nowMs: NOW,
    });
    const todayModel = buildCatchupBoard({
      andon: andonYest,
      agents: yestAgent,
      workspaces,
      board: boardYest,
      builder: null,
      catchupState: stateToday,
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    assert.ok(todayModel.byBucket.done_today.some((c) => c.key === "agent:yest-fin"));
    assert.ok(todayModel.byBucket.done_today.some((c) => c.key === "workstream:OUOSS-99"));
    assert.equal(todayModel.byBucket.ready_to_check.length, 0);

    // Newer activity even from yesterday evening (> tYesterday) resurfaces immediately!
    const boardYestNewer = makeBoard(new Date(tYesterdayNewer).toISOString());
    const resurfacedModel = buildCatchupBoard({
      andon: andonYest,
      agents: yestAgent,
      workspaces,
      board: boardYestNewer,
      builder: null,
      catchupState: stateToday,
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    assert.ok(resurfacedModel.byBucket.ready_to_check.some((c) => c.key === "workstream:OUOSS-99"));

    // Tomorrow, both cards acknowledged today drop cleanly from done_today.
    const tomorrowModel = buildCatchupBoard({
      andon: andonYest,
      agents: yestAgent,
      workspaces,
      board: boardYest,
      builder: null,
      catchupState: stateToday,
      nowMs: NOW + 24 * 60 * 60_000,
      localDayStartMs: DAY_START + 24 * 60 * 60_000,
    });
    assert.equal(tomorrowModel.byBucket.done_today.length, 0);

    // Unchecking removes both checked and checkedAck cleanly.
    await unmarkCatchupChecked("agent:ancient-1", { file, nowMs: NOW + 1_000 });
    const afterUncheck = await readCatchupStateFile(file);
    assert.equal(afterUncheck.checked["agent:ancient-1"], undefined);
    assert.equal(afterUncheck.checkedAck?.["agent:ancient-1"], undefined);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("OUOSS-48: store enforces non-empty error fallback, snapshot identity, and dispose/activate lifecycle", async () => {
  const rpcA = deferred();
  const rpcB = deferred();
  let checkCalls = 0;
  let offline = true;
  const mutationErrors = [];

  const store = createCatchupStore({
    fetchState: async () => {
      // Stripped to empty string by cleanRpcError -> store must still emit non-empty loadError.
      if (offline) throw new Error("Request failed: code=500");
      return { checked: {}, receipts: {}, updatedAt: NOW };
    },
    checkRpc: () => {
      checkCalls += 1;
      return checkCalls === 1 ? rpcA.promise : rpcB.promise;
    },
    uncheckRpc: async (input) => ({ key: input.key }),
    formatError: () => "   ",
    onMutationError: (msg) => mutationErrors.push(msg),
  });

  // Snapshot identity is strictly preserved when no state changes occur.
  const snap0 = store.getSnapshot();
  assert.equal(Object.is(snap0, store.getSnapshot()), true);

  await store.refresh();
  const snapErr = store.getSnapshot();
  assert.notEqual(snapErr, snap0);
  assert.equal(snapErr.hasLoaded, false);
  assert.ok(snapErr.loadError && snapErr.loadError.length > 0);
  assert.equal(Object.is(snapErr, store.getSnapshot()), true);

  // StrictMode / host-switch lifecycle: dispose -> activate re-enables; dispose suppresses
  // queued follow-up RPCs and stale error notifications.
  let listenerCalls = 0;
  const unsub = store.subscribe(() => {
    listenerCalls += 1;
  });
  store.dispose();
  store.activate();
  assert.equal(await store.check({ key: "agent:life", activityMs: NOW, blocks: null }), false);
  assert.equal(checkCalls, 0, "reactivating the store does not clear a read error");
  offline = false;
  assert.equal(await store.refresh(), true);
  const p1 = store.check({ key: "agent:life", activityMs: NOW - 1_000, blocks: null });
  const p2 = store.check({ key: "agent:life", activityMs: NOW, blocks: null });
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(checkCalls, 1);

  const callsBeforeDispose = listenerCalls;
  store.dispose();
  rpcA.reject(new Error("late failure after host switch"));
  assert.equal(await p1, false);
  assert.equal(await p2, false);
  // Queued second op never fired after dispose, and stale error never notified UI.
  assert.equal(checkCalls, 1);
  assert.equal(mutationErrors.length, 0);
  assert.equal(listenerCalls, callsBeforeDispose);
  unsub();
});

test("OUOSS-53: deriveCardTiming computes Process-vs-Wait labels, aging tiers, Jidoka stall, and waitRatio", () => {
  assert.equal(formatDurationCompact(30_000), "<1m");
  assert.equal(formatDurationCompact(38 * 60_000), "38m");
  assert.equal(formatDurationCompact(6 * 3_600_000), "6h");
  assert.equal(formatDurationCompact(48 * 3_600_000), "2d");

  // Waiting card where work finished in 38m and sat waiting 2d -> overdue + hairline waitRatio.
  const twoDaysAgo = NOW - 48 * 3_600_000;
  const overdueReady = deriveCardTiming(
    {
      bucket: "ready_to_check",
      activityMs: twoDaysAgo,
      workStartedAtMs: twoDaysAgo - 38 * 60_000,
      waitingSinceMs: twoDaysAgo,
      checkedAtMs: null,
      ageText: "2d ago",
    },
    NOW,
  );
  assert.equal(overdueReady.agingTier, "overdue");
  assert.equal(overdueReady.label, "38m work · waiting 2d");
  assert.ok(overdueReady.waitRatio !== null && overdueReady.waitRatio > 0.98);

  // Fresh needs_you (<30m) stays fresh; warming (30m..4h) escalates; overdue (>=4h) escalates.
  const freshNeeds = deriveCardTiming(
    {
      bucket: "needs_you",
      activityMs: NOW - 10 * 60_000,
      workStartedAtMs: NOW - 50 * 60_000,
      waitingSinceMs: NOW - 10 * 60_000,
      checkedAtMs: null,
      ageText: "10m ago",
    },
    NOW,
  );
  assert.equal(freshNeeds.agingTier, "fresh");
  assert.equal(freshNeeds.label, "40m work · waiting 10m");
  assert.equal(freshNeeds.waitRatio, null, "waitRatio omitted when workMs >= waitMs");

  const warmingNeeds = deriveCardTiming(
    {
      bucket: "needs_you",
      activityMs: NOW - CATCHUP_AGING_THRESHOLDS.needsYouWarmingMs,
      workStartedAtMs: null,
      waitingSinceMs: NOW - CATCHUP_AGING_THRESHOLDS.needsYouWarmingMs,
      checkedAtMs: null,
      ageText: "30m ago",
    },
    NOW,
  );
  assert.equal(warmingNeeds.agingTier, "warming");
  assert.equal(warmingNeeds.label, "waiting 30m");
  assert.equal(warmingNeeds.waitRatio, null);

  // Pass card with missing timestamps never falls back to literal "Pass".
  const untimedPass = deriveCardTiming(
    {
      bucket: "ready_to_check",
      activityMs: 0,
      workStartedAtMs: null,
      waitingSinceMs: null,
      checkedAtMs: null,
      ageText: "Pass",
    },
    NOW,
  );
  assert.equal(untimedPass.label, null);
  assert.equal(untimedPass.agingTier, "fresh");

  // Active card: quiet while moving, Jidoka stalled after >=20m silence.
  const moving = deriveCardTiming(
    {
      bucket: "in_progress",
      activityMs: NOW - 5 * 60_000,
      workStartedAtMs: NOW - 22 * 60_000,
      waitingSinceMs: null,
      checkedAtMs: null,
      ageText: "22m",
    },
    NOW,
  );
  assert.equal(moving.agingTier, "quiet");
  assert.equal(moving.isStalled, false);
  assert.equal(moving.label, "running 22m");

  const stalled = deriveCardTiming(
    {
      bucket: "in_progress",
      activityMs: NOW - 25 * 60_000,
      workStartedAtMs: NOW - 70 * 60_000,
      waitingSinceMs: null,
      checkedAtMs: null,
      ageText: "70m",
    },
    NOW,
  );
  assert.equal(stalled.agingTier, "stalled");
  assert.equal(stalled.isStalled, true);
  assert.equal(stalled.label, "running 1h · quiet 25m");

  // Done card stays quiet and formats work + wait when available.
  const done = deriveCardTiming(
    {
      bucket: "done_today",
      activityMs: NOW - 30 * 60_000,
      workStartedAtMs: NOW - 68 * 60_000,
      waitingSinceMs: NOW - 30 * 60_000,
      checkedAtMs: NOW - 16 * 60_000,
      ageText: "30m ago",
    },
    NOW,
  );
  assert.equal(done.agingTier, "quiet");
  assert.equal(done.label, "done · 38m work, waited 14m");
});

test("OUOSS-53: FIFO ordering at the Pass, unified project filter counts, and no duplicate needs_you evidence show block", () => {
  const projects = [
    { id: "p1", displayName: "order-up", rootPath: "/repo/order-up" },
    { id: "p2", displayName: "trupe", rootPath: "/repo/trupe" },
  ];
  const workspaces = [
    { id: "ws1", projectId: "p1", projectDisplayName: "order-up", directory: "/repo/order-up", name: "order-up", title: "Older wait", branch: "main", indicator: null },
    { id: "ws2", projectId: "p1", projectDisplayName: "order-up", directory: "/repo/order-up", name: "order-up", title: "Newer wait", branch: "main", indicator: null },
    { id: "ws3", projectId: "p2", projectDisplayName: "trupe", directory: "/repo/trupe", name: "trupe", title: "Trupe check", branch: "main", indicator: null },
  ];
  const agents = [
    {
      id: "ag-old-fin",
      workspaceId: "ws1",
      provider: "codex",
      model: "gpt-5.4",
      status: "idle",
      requiresAttention: true,
      attentionReason: "finished",
      backgroundWorkCount: 0,
      title: "Older finished turn",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 5 * 3_600_000).toISOString(),
      runId: null,
      issueRef: null,
      projectLabel: "order-up",
      orderUpTitle: null,
      isRunWorker: false,
      actor: null,
      channelLabel: null,
    },
    {
      id: "ag-new-fin",
      workspaceId: "ws2",
      provider: "codex",
      model: "gpt-5.4",
      status: "idle",
      requiresAttention: true,
      attentionReason: "finished",
      backgroundWorkCount: 0,
      title: "Newer finished turn",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 10 * 60_000).toISOString(),
      runId: null,
      issueRef: null,
      projectLabel: "order-up",
      orderUpTitle: null,
      isRunWorker: false,
      actor: null,
      channelLabel: null,
    },
    {
      id: "ag-trupe-fin",
      workspaceId: "ws3",
      provider: "claude",
      model: "claude-opus-4-6",
      status: "idle",
      requiresAttention: true,
      attentionReason: "finished",
      backgroundWorkCount: 0,
      title: "Trupe finished turn",
      cwd: "/repo/trupe",
      lastActivityAt: new Date(NOW - 30 * 60_000).toISOString(),
      runId: null,
      issueRef: null,
      projectLabel: "trupe",
      orderUpTitle: null,
      isRunWorker: false,
      actor: null,
      channelLabel: null,
    },
    {
      id: "ag-perm",
      workspaceId: "ws1",
      provider: "claude",
      model: "claude-opus-4-6",
      status: "idle",
      requiresAttention: true,
      attentionReason: "permission",
      backgroundWorkCount: 0,
      title: "Permission blocker",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 45 * 60_000).toISOString(),
      runId: null,
      issueRef: "OUOSS-53",
      projectLabel: "order-up",
      orderUpTitle: null,
      isRunWorker: false,
      actor: null,
      channelLabel: null,
    },
  ];

  const andon = buildAndonBoard({ projects, workspaces, agents, board: null, builder: null, nowMs: NOW });
  const unfiltered = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board: null,
    builder: null,
    catchupState: { checked: {}, receipts: {}, updatedAt: NOW },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });

  // FIFO ordering inside ready_to_check: 5h-old turn comes BEFORE 30m and 10m turns.
  assert.deepEqual(
    unfiltered.byBucket.ready_to_check.map((c) => c.key),
    ["agent:ag-old-fin", "agent:ag-trupe-fin", "agent:ag-new-fin"],
  );
  assert.equal(unfiltered.waitingCount, 4);
  assert.equal(unfiltered.oldestWaiting?.label, "5h");
  assert.equal(unfiltered.oldestWaiting?.bucket, "ready_to_check");
  assert.equal(unfiltered.oldestWaiting?.agingTier, "warming");

  // needs_you card no longer synthesizes a redundant Target/Signal show block.
  const permCard = unfiltered.byBucket.needs_you.find((c) => c.key === "agent:ag-perm");
  assert.ok(permCard);
  assert.equal(permCard.blocks?.some((b) => b.type === "show" && b.id === "evidence"), false);

  // Project summary + filter derive directly from CatchupBoardModel and drop when checked.
  const summariesBefore = summarizeCatchupProjects(unfiltered);
  assert.equal(summariesBefore.length, 2);
  const trupeOnly = filterCatchupBoardModel(unfiltered, "trupe");
  assert.equal(trupeOnly.counts.ready_to_check, 1);
  assert.equal(trupeOnly.waitingCount, 1);

  // Checking off Trupe's finished turn immediately clears it from waitingCount and project summaries.
  const afterCheck = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board: null,
    builder: null,
    catchupState: {
      checked: { "agent:ag-trupe-fin": NOW },
      checkedAck: { "agent:ag-trupe-fin": NOW },
      receipts: {},
      updatedAt: NOW,
    },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });
  assert.equal(afterCheck.waitingCount, 3);
  assert.equal(summarizeCatchupProjects(afterCheck).length, 1);
});

test("queued waitingGates never render as running, and running agents with omitted lastActivityAt never falsely stall on stale receipts", () => {
  const projects = [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }];
  const workspaces = [
    {
      id: "ws1",
      projectId: "p1",
      projectDisplayName: "order-up",
      directory: "/repo/order-up",
      name: "order-up",
      title: "Fresh coding turn",
      branch: "main",
      indicator: null,
    },
  ];
  const agents = [
    {
      id: "ag-running",
      workspaceId: "ws1",
      provider: "codex",
      model: "gpt-5.4",
      status: "running",
      requiresAttention: false,
      attentionReason: null,
      backgroundWorkCount: 0,
      title: "Fresh coding turn",
      cwd: "/repo/order-up",
      // encodeAgentGroup intentionally omits lastActivityAt while running
      lastActivityAt: undefined,
      runId: null,
      issueRef: "OUOSS-99",
      projectLabel: "order-up",
      orderUpTitle: null,
      isRunWorker: false,
      actor: null,
      channelLabel: null,
    },
    {
      id: "ag-queued",
      workspaceId: "ws1",
      provider: "codex",
      model: "gpt-5.4",
      status: "idle",
      requiresAttention: false,
      attentionReason: null,
      backgroundWorkCount: 0,
      title: "Queued plugin check",
      cwd: "/repo/order-up",
      lastActivityAt: new Date(NOW - 12 * 60_000).toISOString(),
      runId: "run-queued-1",
      issueRef: "OUOSS-98",
      projectLabel: "order-up",
      orderUpTitle: null,
      isRunWorker: true,
      actor: null,
      channelLabel: null,
    },
  ];
  const builder = {
    reachable: true,
    checkedAt: NOW,
    url: "http://127.0.0.1:8741",
    gateBlocked: false,
    reservation: null,
    layout: { mode: "shared", slots: [null, null], remainingGb: 20, remainingJobs: 8 },
    codingUnits: [],
    activeUnits: [
      {
        key: "queued:order-up:plugin",
        station: "queued",
        title: "Queued plugin check",
        project: "order-up",
        issueRef: "OUOSS-98",
        agentIds: ["ag-queued"],
        minutes: 12,
        queuePosition: 1,
        waitReason: "Waiting for capacity",
      },
    ],
    waitingGates: [
      {
        title: "Queued plugin check",
        project: "order-up",
        stage: "plugin",
        run: "run-queued-1",
        issueRef: "OUOSS-98",
        agentId: "ag-queued",
        minutes: 12,
        exclusive: false,
        queued: true,
      },
    ],
    staleGates: [],
    recentGates: [],
    summary: { running: 0, waiting: 1, stale: 0, coding: 0, exclusive: false },
  };
  const andon = buildAndonBoard({ projects, workspaces, agents, board: null, builder, nowMs: NOW });
  const model = buildCatchupBoard({
    andon,
    agents,
    workspaces,
    board: null,
    builder,
    catchupState: {
      checked: {},
      receipts: {
        // Prior-turn receipt from 45m ago must NOT make a newly started running turn look stalled.
        "agent:ag-running": { text: "Previous turn summary", at: NOW - 45 * 60_000, source: "summary" },
      },
      updatedAt: NOW,
    },
    nowMs: NOW,
    localDayStartMs: DAY_START,
  });

  const runningCard = model.byBucket.in_progress.find((c) => c.agentId === "ag-running");
  assert.ok(runningCard);
  const runningTiming = deriveCardTiming(runningCard, NOW);
  assert.equal(runningTiming.isStalled, false);
  assert.equal(runningTiming.agingTier, "quiet");

  const queuedCard = model.byBucket.in_progress.find((c) => c.runId === "run-queued-1");
  assert.ok(queuedCard);
  assert.equal(queuedCard.workStartedAtMs, null);
  const queuedTiming = deriveCardTiming(queuedCard, NOW);
  assert.equal(queuedTiming.isStalled, false);
  assert.doesNotMatch(queuedTiming.label ?? "", /^running\b/);
});

test("LAB-494 parity: stricter secret/loopback/bidi sanitization and composite watermarkId same-second resurface", async () => {
  // 1. Loopback URLs are rejected in sourceOfTruth & unstick blocks, while public HTTPS passes.
  assert.equal(isLoopbackHost("localhost"), true);
  assert.equal(isLoopbackHost("127.0.0.1"), true);
  assert.equal(isLoopbackHost("[::1]"), true);
  assert.equal(isLoopbackHost("::ffff:127.0.0.1"), true);
  assert.equal(isLoopbackHost("github.com"), false);
  assert.equal(sanitizeNonLoopbackExternalUrl("http://127.0.0.1:8741/admin"), null);
  assert.equal(sanitizeNonLoopbackExternalUrl("http://localhost:3000/"), null);
  assert.equal(sanitizeNonLoopbackExternalUrl("https://github.com/tee8z/order-up/pull/280"), "https://github.com/tee8z/order-up/pull/280");

  // 2. Stricter secret/path/bidi/hex-author/query-string scrubbing matches Ghost Kitchen.
  const scrubbed = scrubCatchupText(
    'Leaked nsec1abcdefghijklmnopqrstuvwx github_pat_1234567890abcdef1234 xoxb-1234567890-abcdef /nix/store/abc/secret.key \u202eoverride password=abc&def https://api.example.com/v1?token=sec,ret;123&password="pw,456"&ok=1',
  );
  assert.doesNotMatch(scrubbed, /nsec1|github_pat_|xoxb-|\/nix\/store|\u202e|abc&def|&def|sec,ret|ret;123|pw,456/);
  assert.match(scrubbed, /&ok=1/);

  // Distinct turn IDs differing only in repeated punctuation (`turn--1` vs `turn-1`) never collide.
  assert.notEqual(
    buildCardWatermarkId({ activityMs: NOW, turnId: "turn--1" }),
    buildCardWatermarkId({ activityMs: NOW, turnId: "turn-1" }),
  );

  // Long (>48-char) distinct turn IDs sharing a 60-char prefix never collide in buildCardWatermarkId.
  const sharedPrefix = "turn-".padEnd(60, "a");
  const wmLong1 = buildCardWatermarkId({ activityMs: NOW, turnId: `${sharedPrefix}-1` });
  const wmLong2 = buildCardWatermarkId({ activityMs: NOW, turnId: `${sharedPrefix}-2` });
  assert.ok(wmLong1 && wmLong2 && wmLong1 !== wmLong2);
  // Overflowing (>160-char) composite watermarks hash deterministically without prefix collision.
  const wmOverflow1 = buildCardWatermarkId({
    activityMs: NOW,
    turnId: "t".repeat(120) + "-1",
    stage: "review",
    prTag: "PR #283",
    blocks: [{ id: "block-evidence-1", revision: 1, type: "show", variant: "note", rows: [{ label: "k", value: "v" }] }],
  });
  const wmOverflow2 = buildCardWatermarkId({
    activityMs: NOW,
    turnId: "t".repeat(120) + "-2",
    stage: "review",
    prTag: "PR #283",
    blocks: [{ id: "block-evidence-1", revision: 1, type: "show", variant: "note", rows: [{ label: "k", value: "v" }] }],
  });
  assert.ok(wmOverflow1 && wmOverflow2 && wmOverflow1.length <= 160 && wmOverflow2.length <= 160);
  assert.notEqual(wmOverflow1, wmOverflow2);

  const hex64 = "a".repeat(64);
  const src = sanitizeCatchupSourceContext({
    kind: "thread",
    label: "Ops",
    author: hex64,
    excerpt: "See http://localhost:8080/secret and github_pat_1234567890abcdef1234",
    url: "http://127.0.0.1:8080/internal",
  });
  assert.ok(src);
  assert.equal(src.author, null);
  assert.equal(src.url, null);
  assert.doesNotMatch(src.excerpt, /github_pat_/);

  const blocks = sanitizeCatchupBlocks([
    {
      id: "unstick-loopback",
      revision: 1,
      type: "unstick",
      kind: "access",
      prompt: "Check local daemon",
      actionLabel: "Open",
      url: "http://[::1]:8741/debug",
    },
  ]);
  assert.equal(blocks.length, 1);
  assert.equal(blocks[0].type, "unstick" && blocks[0].url === null ? "unstick" : "fail");

  // 3. Composite watermarkId same-second resurface (server + store + board model).
  const dir = await mkdtemp(join(tmpdir(), "ou-lab494-wm-"));
  const file = join(dir, "catchup-state.json");
  try {
    const sameSecMs = NOW - 60_000;
    const wmTurn1 = buildCardWatermarkId({ activityMs: sameSecMs, turnId: "turn-1" });
    const wmTurn2 = buildCardWatermarkId({ activityMs: sameSecMs, turnId: "turn-2" });
    assert.ok(wmTurn1 && wmTurn2 && wmTurn1 !== wmTurn2);
    assert.equal(
      isWatermarkChecked({ activityMs: sameSecMs, checkedAtMs: sameSecMs, watermarkId: wmTurn1, checkedWatermarkId: wmTurn1 }),
      true,
    );
    assert.equal(
      isWatermarkChecked({ activityMs: sameSecMs, checkedAtMs: sameSecMs, watermarkId: wmTurn2, checkedWatermarkId: wmTurn1 }),
      false,
    );
    // Legacy entries without stored watermark remain backward-compatible.
    assert.equal(
      isWatermarkChecked({ activityMs: sameSecMs, checkedAtMs: sameSecMs, watermarkId: wmTurn2, checkedWatermarkId: null }),
      true,
    );

    // Persists watermarkId on check, preserves on receipt write, clears on uncheck.
    const checked = await markCatchupChecked("agent:wm-1", sameSecMs, {
      file,
      nowMs: NOW,
      watermarkId: wmTurn1,
    });
    assert.equal(checked.watermarkId, wmTurn1);

    const stateAfterCheck = await readCatchupStateFile(file);
    assert.equal(stateAfterCheck.watermarks?.["agent:wm-1"], wmTurn1);

    const projects = [{ id: "p1", displayName: "order-up", rootPath: "/repo/order-up" }];
    const workspaces = [
      {
        id: "ws1",
        projectId: "p1",
        projectDisplayName: "order-up",
        directory: "/repo/order-up",
        name: "order-up",
        title: "Same-second turns",
        branch: "main",
        indicator: null,
      },
    ];
    const agents = [
      {
        id: "wm-1",
        workspaceId: "ws1",
        provider: "codex",
        model: "gpt-5.4",
        status: "idle",
        requiresAttention: true,
        attentionReason: "finished",
        backgroundWorkCount: 0,
        title: "Same-second turns",
        cwd: "/repo/order-up",
        lastActivityAt: new Date(sameSecMs).toISOString(),
        runId: null,
        issueRef: null,
        projectLabel: "order-up",
        orderUpTitle: null,
        isRunWorker: false,
        actor: null,
        channelLabel: null,
      },
    ];
    const andon = buildAndonBoard({ projects, workspaces, agents, board: null, builder: null, nowMs: NOW });

    // Turn 1 matches checked watermark -> stays in done_today.
    const modelTurn1 = buildCatchupBoard({
      andon,
      agents,
      workspaces,
      board: null,
      builder: null,
      catchupState: {
        ...stateAfterCheck,
        receipts: { "agent:wm-1": { text: "Turn 1 done", at: sameSecMs, source: "excerpt", turnId: "turn-1" } },
      },
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    assert.equal(modelTurn1.cards.find((c) => c.key === "agent:wm-1")?.bucket, "done_today");

    // Turn 2 finishes in the EXACT same second (`sameSecMs`) -> resurfaces to ready_to_check!
    const modelTurn2 = buildCatchupBoard({
      andon,
      agents,
      workspaces,
      board: null,
      builder: null,
      catchupState: {
        ...stateAfterCheck,
        receipts: { "agent:wm-1": { text: "Turn 2 done", at: sameSecMs, source: "excerpt", turnId: "turn-2" } },
      },
      nowMs: NOW,
      localDayStartMs: DAY_START,
    });
    assert.equal(modelTurn2.cards.find((c) => c.key === "agent:wm-1")?.bucket, "ready_to_check");

    await unmarkCatchupChecked("agent:wm-1", { file, nowMs: NOW + 1_000 });
    const afterUncheck = await readCatchupStateFile(file);
    assert.equal(afterUncheck.watermarks?.["agent:wm-1"], undefined);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
