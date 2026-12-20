import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { register } from "node:module";

register("./ts-resolve.mjs", import.meta.url);

const {
  RUN_CARD_KIND,
  RUN_NOTICE_KIND,
  acceptOrderedSnapshot,
  presentRunSnapshot,
  resolvePlainReplyTarget,
} = await import("../shared/paseo-threads.ts");
const {
  readOriginSecret,
  reconcileBoundRunSnapshot,
  registerPaseoThreads,
  signOriginPayload,
} = await import("../server/paseo-threads.ts");

function makeSnapshot(overrides = {}) {
  const { binding: bindingOverrides, ...rest } = overrides;
  const runId = rest.run_id ?? "11111111-1111-4111-8111-111111111111";
  return {
    binding: {
      run_id: runId,
      owner: "tee8z",
      paseo_server_id: "srv_test123456",
      conversation_agent_id: "22222222-2222-4222-8222-222222222222",
      workspace_id: "wks_origin",
      submission_id: "sub-12345678",
      mode: "managed",
      background_workspace_id: "wks_bg_1",
      background_workspace_cwd: "/home/paseo/assistant",
      card_message_id: null,
      parent_unavailable: false,
      parent_unavailable_reason: null,
      created: "2026-12-17T20:00:00Z",
      updated: "2026-12-17T20:00:00Z",
      ...(bindingOverrides ?? {}),
    },
    run_id: runId,
    identifier: "PA-11111111",
    target_id: "ghost-kitchen",
    title: "Fix the flaky checkout test",
    stage: "coding",
    attempt: 1,
    summary: "Coding session running.",
    pr_url: null,
    pr_is_draft: false,
    published_branch: null,
    checks_status: null,
    review_status: null,
    next_actions: ["view_attempts", "cancel"],
    pending_question: null,
    attempts: [],
    events: [],
    latest_seq: 1,
    updated: "2026-12-17T20:00:00Z",
    ...rest,
  };
}

test("signOriginPayload produces verifiable base64url context and 64-hex HMAC", () => {
  const secret = "a".repeat(64);
  const signed = signOriginPayload(
    {
      owner: "tee8z",
      server_id: "srv_test123456",
      agent_id: "22222222-2222-4222-8222-222222222222",
      workspace_id: "wks_1",
      issued_at: 1_760_000_000,
    },
    secret,
  );
  assert.match(signed.proof, /^[0-9a-f]{64}$/);
  const decoded = JSON.parse(Buffer.from(signed.context, "base64url").toString("utf8"));
  assert.equal(decoded.v, 1);
  assert.equal(decoded.owner, "tee8z");
  assert.equal(decoded.server_id, "srv_test123456");
  assert.equal(decoded.agent_id, "22222222-2222-4222-8222-222222222222");
});

test("reconcileBoundRunSnapshot places one card, skips routine notices, records question & outcome once, and ignores replayed older events", async () => {
  const appended = [];
  const acks = [];
  const adapter = {
    async inspectParent() {
      return { exists: true, archived: false };
    },
    async appendTimeline(agentId, item) {
      appended.push({ agentId, item });
    },
    async ack(runId, body) {
      acks.push({ runId, body });
    },
  };
  const seen = new Map();

  // Pass 1: routine queued + coding events -> ONLY 1 card appended, ZERO history notices.
  const snap1 = makeSnapshot({
    events: [
      {
        run_id: "11111111-1111-4111-8111-111111111111",
        seq: 1,
        event_id: "ev-queued",
        attempt: 1,
        kind: "queued",
        stage: "queued",
        summary: "Queued",
        payload_json: "{}",
        record_in_history: false,
        delivered_to_chat: false,
        created: "2026-12-17T20:00:00Z",
      },
      {
        run_id: "11111111-1111-4111-8111-111111111111",
        seq: 2,
        event_id: "ev-coding",
        attempt: 1,
        kind: "coding",
        stage: "coding",
        summary: "Coding",
        payload_json: "{}",
        record_in_history: false,
        delivered_to_chat: false,
        created: "2026-12-17T20:00:05Z",
      },
    ],
    latest_seq: 2,
  });
  await reconcileBoundRunSnapshot(snap1, "srv_test123456", adapter, seen);
  assert.equal(appended.length, 1);
  assert.equal(appended[0].item.kind, RUN_CARD_KIND);
  assert.equal(acks.length, 1);
  assert.equal(acks[0].body.card_message_id, "order-up-run-card:11111111-1111-4111-8111-111111111111");

  // Pass 2: a worker question arrives during a turn, followed by routine progress.
  const snap2 = makeSnapshot({
    binding: { card_message_id: "order-up-run-card:11111111-1111-4111-8111-111111111111" },
    stage: "needs_you",
    attempt: 2,
    events: [
      ...snap1.events,
      {
        run_id: "11111111-1111-4111-8111-111111111111",
        seq: 3,
        event_id: "ev-question-q1",
        attempt: 2,
        kind: "question",
        stage: "needs_you",
        summary: "Should I also cover the expired checkout case?",
        payload_json: JSON.stringify({ question_id: "q1", attempt: 2 }),
        record_in_history: true,
        delivered_to_chat: false,
        created: "2026-12-17T20:01:00Z",
      },
    ],
    latest_seq: 4,
  });
  snap2.events.push({
    ...snap1.events[1],
    seq: 4,
    event_id: "ev-progress",
    attempt: 2,
    kind: "progress",
    stage: "needs_you",
  });
  await reconcileBoundRunSnapshot(snap2, "srv_test123456", {
    ...adapter,
    async inspectParent() {
      return { exists: true, archived: false, turnActive: true };
    },
  }, seen);
  assert.equal(appended.length, 1);
  assert.equal(acks.length, 1);

  await reconcileBoundRunSnapshot(snap2, "srv_test123456", adapter, seen);
  assert.equal(appended.length, 2);
  assert.equal(appended[1].item.kind, RUN_NOTICE_KIND);
  assert.equal(appended[1].item.data.questionId, "q1");

  // Pass 3: replay same snapshot -> zero duplicate notices!
  await reconcileBoundRunSnapshot(snap2, "srv_test123456", adapter, seen);
  assert.equal(appended.length, 2);
});

test("the live card follows the parent reply even when the worker starts during the turn", async () => {
  const seen = new Map();
  const timeline = ["enqueue tool"];
  const acks = [];
  let turnActive = true;
  const adapter = {
    async inspectParent() {
      return { exists: true, archived: false, turnActive };
    },
    async appendTimeline(agentId, item) {
      timeline.push(item.kind);
    },
    async ack(runId, body) {
      acks.push(body);
    },
  };
  const reconcile = (snap) => reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen);
  const coding = makeSnapshot({ summary: "Coding session running on Tyr (buzz)." });
  await reconcile(makeSnapshot({ stage: "queued", summary: "Queued" }));
  await reconcile(coding);
  assert.deepEqual(timeline, ["enqueue tool"]);
  assert.deepEqual(acks, []);

  timeline.push("assistant reply");
  turnActive = false;
  await reconcile(coding);
  await reconcile(coding);
  assert.deepEqual(timeline, ["enqueue tool", "assistant reply", RUN_CARD_KIND]);
  assert.deepEqual(acks, [{ card_message_id: `order-up-run-card:${coding.run_id}` }]);
  assert.equal(presentRunSnapshot(coding).statusLabel, "Coding");
  assert.equal(presentRunSnapshot(coding).headline, coding.summary);
});

test("reconcileBoundRunSnapshot marks parent_unavailable without reviving or redirecting archived parent", async () => {
  const appended = [];
  const woken = [];
  const acks = [];
  const adapter = {
    async inspectParent() {
      return { exists: true, archived: true };
    },
    async appendTimeline(agentId, item) {
      appended.push({ agentId, item });
    },
    async wakeParent(agentId, prompt, options) {
      woken.push({ agentId, prompt, options });
    },
    async ack(runId, body) {
      acks.push({ runId, body });
    },
  };
  await reconcileBoundRunSnapshot(makeSnapshot(), "srv_test123456", adapter, new Map());
  assert.equal(appended.length, 0);
  assert.equal(woken.length, 0);
  assert.equal(acks.length, 1);
  assert.equal(acks[0].body.parent_unavailable, true);
});

test("reconcileBoundRunSnapshot wakes originating assistant thread once for review_complete and sandbox_failed", async () => {
  const appended = [];
  const woken = [];
  const acks = [];
  const seen = new Map();
  const adapter = {
    async inspectParent() {
      return { exists: true, archived: false, turnActive: false };
    },
    async appendTimeline(agentId, item) {
      appended.push({ agentId, item });
    },
    async wakeParent(agentId, prompt, options) {
      woken.push({ agentId, prompt, options });
    },
    async ack(runId, body) {
      acks.push({ runId, body });
    },
  };
  const snap = makeSnapshot({
    binding: { card_message_id: "order-up-run-card:11111111-1111-4111-8111-111111111111" },
    stage: "done",
    pr_url: "https://github.com/voltagecloud/ghost-kitchen/pull/111",
    events: [
      {
        event_id: "ev-review-done",
        seq: 2,
        attempt: 1,
        kind: "review_complete",
        stage: "done",
        summary: "Independent review of PR #111: pass.",
        payload_json: "{}",
        record_in_history: true,
        delivered_to_chat: false,
        created: "2026-12-19T22:00:00Z",
      },
    ],
    latest_seq: 2,
  });
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen);
  assert.equal(appended.length, 1);
  assert.equal(woken.length, 1);
  assert.equal(woken[0].options.messageId, "order-up-wake:ev-review-done");
  assert.match(woken[0].prompt, /review_complete/);
  assert.match(woken[0].prompt, /pull\/111/);
  // Replay must not wake again.
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen);
  assert.equal(woken.length, 1);
});

test("acceptOrderedSnapshot ignores replayed older sequence or earlier attempt", () => {
  const current = makeSnapshot({ attempt: 2, latest_seq: 5, stage: "reviewing" });
  const olderSeq = makeSnapshot({ attempt: 2, latest_seq: 3, stage: "coding" });
  const olderAttempt = makeSnapshot({ attempt: 1, latest_seq: 9, stage: "coding" });
  const newer = makeSnapshot({ attempt: 2, latest_seq: 6, stage: "ready" });

  assert.equal(acceptOrderedSnapshot(current, olderSeq), current);
  assert.equal(acceptOrderedSnapshot(current, olderAttempt), current);
  assert.equal(acceptOrderedSnapshot(current, newer), newer);
});

test("presentRunSnapshot distinguishes draft PR from merge and formats checks/review", () => {
  const draft = presentRunSnapshot(
    makeSnapshot({
      stage: "pr_open",
      pr_url: "https://github.com/voltagecloud/ghost-kitchen/pull/99",
      pr_is_draft: true,
      checks_status: "pass",
      review_status: "pass",
    }),
  );
  assert.equal(draft.statusLabel, "Ready for review");
  assert.equal(draft.subtitle, "Checks passed · Independent review passed");
  assert.equal(draft.prBadge, "Draft PR");

  const merged = presentRunSnapshot(
    makeSnapshot({
      stage: "merged",
      pr_url: "https://github.com/voltagecloud/ghost-kitchen/pull/99",
      pr_is_draft: false,
    }),
  );
  assert.equal(merged.statusLabel, "Merged");
  assert.equal(merged.prBadge, "Merged PR");
});

test("resolvePlainReplyTarget disambiguates single vs multiple pending questions in one chat", () => {
  const q1 = {
    question_id: "q1",
    run_id: "r1",
    attempt: 1,
    worker_agent_id: null,
    prompt: "Cover expired case?",
    status: "pending",
    answer: null,
    answered_by: null,
    answered_at: null,
    reply_id: null,
    created: "2026-12-17T20:00:00Z",
    updated: "2026-12-17T20:00:00Z",
  };
  const q2 = { ...q1, question_id: "q2", run_id: "r2", prompt: "Keep legacy flag?" };
  const s1 = makeSnapshot({ run_id: "r1", stage: "needs_you", pending_question: q1 });
  const s2 = makeSnapshot({ run_id: "r2", stage: "needs_you", pending_question: q2 });

  assert.equal(resolvePlainReplyTarget([]).kind, "none");
  assert.equal(resolvePlainReplyTarget([s1]).kind, "unique");
  const ambig = resolvePlainReplyTarget([s1, s2]);
  assert.equal(ambig.kind, "ambiguous");
  if (ambig.kind === "ambiguous") {
    assert.equal(ambig.candidates.length, 2);
  }
});

test("readOriginSecret prefers ORDER_UP_ORIGIN_SECRET_FILE and fails closed without falling back", async () => {
  const dir = mkdtempSync(join(tmpdir(), "order-up-origin-secret-"));
  try {
    const homeKey = join(dir, ".order-up-origin.key");
    writeFileSync(homeKey, `${"b".repeat(64)}\n`);
    const secretFile = join(dir, "origin.key");
    const shared = "c".repeat(64);
    writeFileSync(secretFile, `${shared}\n`);

    const loaded = await readOriginSecret({
      PASEO_HOME: dir,
      ORDER_UP_ORIGIN_SECRET: "d".repeat(64),
      ORDER_UP_ORIGIN_SECRET_FILE: secretFile,
    });
    assert.equal(loaded, shared);

    // Missing configured secret file fails closed (no fallback to env or PASEO_HOME).
    const missing = await readOriginSecret({
      PASEO_HOME: dir,
      ORDER_UP_ORIGIN_SECRET: "d".repeat(64),
      ORDER_UP_ORIGIN_SECRET_FILE: join(dir, "does-not-exist.key"),
    });
    assert.equal(missing, null);

    // Too-short configured secret file fails closed.
    const shortFile = join(dir, "short.key");
    writeFileSync(shortFile, "short\n");
    const shortRes = await readOriginSecret({
      PASEO_HOME: dir,
      ORDER_UP_ORIGIN_SECRET: "d".repeat(64),
      ORDER_UP_ORIGIN_SECRET_FILE: shortFile,
    });
    assert.equal(shortRes, null);

    // Embedded control char or >4096-byte secret file fails closed.
    const ctrlFile = join(dir, "ctrl.key");
    writeFileSync(ctrlFile, `${"a".repeat(32)}\n${"b".repeat(32)}\n`);
    assert.equal(await readOriginSecret({ ORDER_UP_ORIGIN_SECRET_FILE: ctrlFile }), null);
    const bigFile = join(dir, "big.key");
    writeFileSync(bigFile, "x".repeat(4097));
    assert.equal(await readOriginSecret({ ORDER_UP_ORIGIN_SECRET_FILE: bigFile }), null);

    // Empty/whitespace ORDER_UP_ORIGIN_SECRET_FILE falls back to env, then PASEO_HOME.
    assert.equal(
      await readOriginSecret({
        PASEO_HOME: dir,
        ORDER_UP_ORIGIN_SECRET: "d".repeat(64),
        ORDER_UP_ORIGIN_SECRET_FILE: "   ",
      }),
      "d".repeat(64),
    );
    assert.equal(
      await readOriginSecret({ PASEO_HOME: dir, ORDER_UP_ORIGIN_SECRET_FILE: "" }),
      "b".repeat(64),
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("agent.open.before signs with ORDER_UP_ORIGIN_SECRET_FILE and strips secret vars from agent env", async () => {
  const dir = mkdtempSync(join(tmpdir(), "order-up-origin-hook-"));
  try {
    const secretFile = join(dir, "origin.key");
    const shared = "f".repeat(64);
    writeFileSync(secretFile, `${shared}\n`);

    const hooks = new Map();
    const fakeServer = {
      handle() {},
      addHook(name, fn) {
        hooks.set(name, fn);
        return () => hooks.delete(name);
      },
    };
    const cleanup = registerPaseoThreads(fakeServer, {
      PASEO_HOME: join(dir, "empty-daemon-home"),
      PASEO_SERVER_ID: "srv_hosted_separate_1",
      ORDER_UP_OWNER: "tee8z",
      ORDER_UP_SERVER_API: "http://127.0.0.1:1",
      ORDER_UP_ORIGIN_SECRET_FILE: secretFile,
      ORDER_UP_PASEO_AGENT_TOOLS: "0",
    });
    try {
      const openHook = hooks.get("agent.open.before");
      assert.equal(typeof openHook, "function");
      const res = await openHook(
        {
          request: {
            purpose: "interactive",
            agentId: "33333333-3333-4333-8333-333333333333",
            workspaceId: "wks_hosted",
            env: {
              KEEP_ME: "1",
              ORDER_UP_ORIGIN_SECRET: "leaked-env-secret",
              ORDER_UP_ORIGIN_SECRET_FILE: secretFile,
            },
          },
        },
        { paseo: { hosts: { async list() { return { self: { serverId: "srv_hosted_separate_1" } }; } } } },
      );
      assert.equal(res.env.KEEP_ME, "1");
      assert.equal(res.env.ORDER_UP_ORIGIN_SECRET, undefined);
      assert.equal(res.env.ORDER_UP_ORIGIN_SECRET_FILE, undefined);
      assert.equal(res.env.PASEO_SERVER_ID, "srv_hosted_separate_1");
      assert.ok(res.env.ORDER_UP_ORIGIN_CONTEXT);
      assert.match(res.env.ORDER_UP_ORIGIN_PROOF, /^[0-9a-f]{64}$/);
      assert.notEqual(res.env.ORDER_UP_ORIGIN_PROOF, shared);

      // Background/worker sessions never receive origin signing secrets or proofs.
      const workerRes = await openHook(
        {
          request: {
            purpose: "interactive",
            background: true,
            agentId: "44444444-4444-4444-8444-444444444444",
            env: {
              KEEP_ME: "1",
              ORDER_UP_ORIGIN_SECRET: "leaked-worker-secret",
              ORDER_UP_ORIGIN_SECRET_FILE: secretFile,
            },
          },
        },
        { paseo: {} },
      );
      assert.equal(workerRes.env.KEEP_ME, "1");
      assert.equal(workerRes.env.ORDER_UP_ORIGIN_SECRET, undefined);
      assert.equal(workerRes.env.ORDER_UP_ORIGIN_SECRET_FILE, undefined);
      assert.equal(workerRes.env.ORDER_UP_ORIGIN_PROOF, undefined);
    } finally {
      cleanup();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
