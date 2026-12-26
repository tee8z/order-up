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
  runNoticeItemDataSchema,
  acceptOrderedSnapshot,
  discussionReference,
  presentRunSnapshot,
  presentResumedPr,
  resolvePlainReplyTarget,
  resolveRunCardActions,
  resolveRunCardReplyUi,
} = await import("../shared/paseo-threads.ts");
const { noticeLabel, noticeTone } = await import("../client/run-notice-label.ts");
const {
  ENQUEUE_RUN_TOOL_DESCRIPTION,
  formatAssistantWakePrompt,
  isHostedChatRepliesEnabled,
  prTargetedKindError,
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

function resumedDraft() {
  const snapshot = makeSnapshot({
    binding: { parent_unavailable: true, card_message_id: "old-card" },
    stage: "needs_you", pr_url: "https://github.com/acme/example/pull/125", pr_is_draft: true,
    checks_status: "pass", review_status: "changes", summary: "Private review notes",
    latest_seq: 13,
  });
  const observer = "33333333-3333-4333-8333-333333333333";
  const marker = `run:${snapshot.run_id}:att:1:pr_resume`;
  const event = (seq, kind, stage, suffix) => ({
    run_id: snapshot.run_id, seq, event_id: marker + suffix, attempt: 1, kind, stage,
    record_in_history: false, delivered_to_chat: false, summary: "",
    payload_json: JSON.stringify({ observer_agent_id: observer }), created: snapshot.updated,
  });
  snapshot.events = [
    { ...event(10, "needs_input", "needs_you", ":old"), event_id: "old", record_in_history: true,
      summary: "Invalid structured review", delivered_to_chat: true },
    event(11, "pr_resume", "verification_queued", ""),
    { ...event(12, "needs_input", "needs_you", ":needs_input:needs_you"), record_in_history: true },
    event(13, "pr_resume_notice", "needs_you", ":notice:needs_you"),
  ];
  return { snapshot, observer };
}

test("the read-only card follows a draft through promotion without showing the original summary", () => {
  const { snapshot } = resumedDraft();
  const draft = { ...snapshot, stage: "pr_open", review_status: "pass" };
  const open = { ...draft, pr_is_draft: false };
  assert.equal(presentResumedPr(draft).prBadge, "Draft PR");
  assert.match(presentResumedPr(draft).headline, /draft PR/);
  assert.equal(presentResumedPr(open).prBadge, "Open PR");
  assert.equal(presentResumedPr(open).headline, "The PR is open for review.");
  assert.equal(presentRunSnapshot(open).headline, open.summary);
  assert.equal(presentResumedPr({ ...open, stage: "ready", pr_url: null }).headline, "Ready to open a draft PR.");
});

test("a verified second chat gets one read-only card and its own notice after a same-attempt review", async () => {
  const { snapshot, observer } = resumedDraft();
  const calls = [], acks = [];
  let active = true;
  const adapter = {
    async inspectParent(id) {
      assert.equal(id, observer);
      return { exists: true, archived: false, turnActive: active };
    },
    async appendTimeline(id, item) { calls.push({ id, item }); },
    async ack(id, body) { acks.push(body); },
    async wakeParent() { assert.fail("observers cannot wake an agent"); },
  };
  const seen = new Map();
  const sync = () => reconcileBoundRunSnapshot(snapshot, snapshot.binding.paseo_server_id, adapter, seen);
  await sync();
  assert.deepEqual(calls, []);
  active = false;
  await sync();
  await sync();
  assert.deepEqual(calls.map(({ id, item }) => [id, item.kind]), [
    [observer, RUN_CARD_KIND], [observer, RUN_NOTICE_KIND],
  ]);
  assert.equal(calls[0].item.data.readOnly, true);
  assert.match(calls[0].item.data.title, /PR #125/);
  assert.match(calls[1].item.data.summary, /requested changes/);
  assert.doesNotMatch(JSON.stringify(calls), /Private review notes|Invalid structured review/);
  assert.deepEqual(acks[0], { delivered_event_ids: [snapshot.events[1].event_id, snapshot.events[3].event_id] });
  for (const i of [1, 3]) snapshot.events[i].delivered_to_chat = true;
  seen.clear();
  await sync();
  assert.equal(calls.length, 2);
  assert.equal(snapshot.events[2].delivered_to_chat, false);
  assert.equal(presentResumedPr({ ...snapshot, stage: "checking" }).statusLabel, "Checking");
});

test("a resumed review skips foreign servers, archived observers and stale results", async () => {
  const { snapshot } = resumedDraft();
  const seen = new Map();
  const calls = [];
  let archived = true;
  const adapter = {
    async inspectParent() { return { exists: true, archived }; },
    async appendTimeline(_, item) { calls.push(item); },
    async ack() {},
  };
  const sync = (server = snapshot.binding.paseo_server_id) =>
    reconcileBoundRunSnapshot(snapshot, server, adapter, seen);
  await sync();
  archived = false;
  await sync("foreign");
  await sync(null);
  snapshot.attempt++;
  await sync();
  assert.equal(calls.length, 0);
  snapshot.attempt--;
  snapshot.stage = "checking";
  await sync();
  assert.deepEqual(calls.map((item) => item.kind), [RUN_CARD_KIND]);
  snapshot.stage = "merged";
  snapshot.events[3].stage = "merged";
  snapshot.events[3].event_id = snapshot.events[1].event_id + ":notice:merged";
  await sync();
  assert.equal(calls[1].data.kind, "merged");
  assert.equal(calls[1].data.summary, "The pull request merged.");
});

test("a busy requester never blocks the original chat, and delivery retries preserve the same card", async () => {
  const { snapshot, observer } = resumedDraft();
  snapshot.binding.parent_unavailable = false;
  const owner = snapshot.binding.conversation_agent_id;
  const calls = [], acks = [], seen = new Map();
  let busy = true, lost = true;
  const adapter = {
    async inspectParent(id) { return { exists: true, archived: false, turnActive: id === observer && busy }; },
    async appendTimeline(id, item) { calls.push([id, item.kind]); },
    async ack(_, body) {
      if (!busy && lost) {
        lost = false;
        throw new Error("acknowledgement lost");
      }
      acks.push(body.delivered_event_ids);
    },
  };
  const sync = () => reconcileBoundRunSnapshot(snapshot, snapshot.binding.paseo_server_id, adapter, seen);
  await sync();
  assert.deepEqual(calls, [[owner, RUN_NOTICE_KIND]]);
  assert.deepEqual(acks, [[snapshot.events[2].event_id]]);
  busy = false;
  await sync();
  await sync();
  assert.deepEqual(calls.slice(1), [[observer, RUN_CARD_KIND], [observer, RUN_NOTICE_KIND]]);
  assert.deepEqual(acks[1], [snapshot.events[1].event_id, snapshot.events[3].event_id]);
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

test("superseded and closed runs never claim their drafts merged", () => {
  const closed = makeSnapshot({ stage: "closed", pr_url: "https://github.com/example/app/pull/5" });
  assert.equal(presentRunSnapshot(closed).statusLabel, "Closed");
  const replaced = presentRunSnapshot({ ...closed, superseded_by: "replacement", summary: "Superseded by PA-6." });
  assert.equal(replaced.statusLabel, "Superseded");
  assert.equal(replaced.tone, "muted");
  assert.equal(replaced.prBadge, null);
  assert.equal(replaced.headline, "Superseded by PA-6.");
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

test("landing recovery notices render distinctly and only a needed intervention wakes the chat", async () => {
  assert.equal(noticeLabel("landing_recovery"), "Landing recovery in progress");
  assert.equal(noticeLabel("landing_attention"), "Landing needs attention");
  assert.equal(noticeTone("landing_attention"), "warning");
  assert.equal(noticeTone("landing_recovery"), "muted");
  assert.equal(noticeLabel("ready", true), "Draft PR ready for review");
  const appended = [];
  const woken = [];
  const adapter = {
    async inspectParent() { return { exists: true, archived: false, turnActive: false }; },
    async appendTimeline(agentId, item) { appended.push(item); },
    async wakeParent(agentId, prompt, options) { woken.push({ prompt, options }); },
    async ack() {},
  };
  const event = (seq, kind, history, summary) => ({
    event_id: `ev-${seq}`, seq, attempt: 1, kind, stage: "pr_open", summary,
    payload_json: "{}", record_in_history: history, delivered_to_chat: false,
    created: "2026-12-21T00:00:00Z",
  });
  const snap = makeSnapshot({
    binding: { card_message_id: "order-up-run-card:11111111-1111-4111-8111-111111111111" },
    stage: "pr_open",
    pr_url: "https://github.com/voltagecloud/ghost-kitchen/pull/125",
    events: [
      event(2, "landing_recovery", false, "Base moved; rebasing, reverifying and re-waiting (1/5)."),
      event(3, "landing_attention", true, "MERGE_DENIED: forbidden"),
    ],
    latest_seq: 3,
  });
  const seen = new Map();
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen);
  const notices = appended.filter((i) => i.kind === RUN_NOTICE_KIND);
  assert.equal(notices.length, 1);
  assert.equal(notices[0].data.kind, "landing_attention");
  assert.equal(woken.length, 1);
  assert.match(woken[0].prompt, /landing_attention/);
  assert.match(woken[0].prompt, /MERGE_DENIED/);
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen);
  assert.equal(woken.length, 1);
});

test("order_up_enqueue_run routes PR revisions to kind=revise, reviews to kind=review, and new work to a normal run", async () => {
  const dir = mkdtempSync(join(tmpdir(), "order-up-enqueue-tool-"));
  try {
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
      ORDER_UP_SERVER_API: "http://127.0.0.1:1",
      ORDER_UP_PASEO_AGENT_TOOLS: "1",
    });
    try {
      const res = await hooks.get("agent.open.before")(
        { request: { purpose: "interactive", agentId: "55555555-5555-4555-8555-555555555555", env: {} } },
        { paseo: {} },
      );
      const tool = res.tools.find((t) => t.name === "order_up_enqueue_run");
      assert.ok(tool, "enqueue tool is exposed to interactive assistants");
      assert.equal(tool.description, ENQUEUE_RUN_TOOL_DESCRIPTION);
      assert.match(tool.description, /kind="revise" with pr_number or pr_url/);
      assert.match(tool.description, /update\/revise\/fix PR #N/);
      assert.match(tool.description, /never opens a second PR or force-pushes/);
      assert.match(tool.description, /kind="review"/);
      assert.match(tool.description, /Normal run \(omit kind\)/);
      const parsed = tool.input.safeParse({
        target_id: "demo",
        title: "Update the docs in PR #111",
        instructions: "Update the setup docs in the existing PR to match the new flags.",
        kind: "revise",
        pr_number: 111,
      });
      assert.equal(parsed.success, true);
      assert.equal(
        tool.input.safeParse({
          target_id: "demo",
          title: "t",
          instructions: "Update the setup docs in the existing PR to match.",
          kind: "revise",
          pr_number: 0,
        }).success,
        false,
      );
      const missing = await tool.execute(
        {
          target_id: "demo",
          title: "Update PR",
          instructions: "Update the setup docs in the existing PR to match.",
          kind: "revise",
        },
        { agent: { id: "55555555-5555-4555-8555-555555555555" }, paseo: {} },
      );
      assert.equal(missing.isError, true);
      assert.match(missing.text, /needs pr_number or pr_url/);
      assert.equal(
        tool.input.safeParse({
          target_id: "demo",
          title: "Spoofed origin",
          instructions: "Try to pass _verified_paseo_origin directly.",
          _verified_paseo_origin: { owner: "spoofed" },
        }).success,
        false,
      );
      await assert.rejects(
        () =>
          tool.execute(
            {
              target_id: "demo",
              title: "Spoofed origin",
              instructions: "Try to pass _verified_paseo_origin directly.",
              _verified_paseo_origin: { owner: "spoofed" },
            },
            { agent: { id: "55555555-5555-4555-8555-555555555555" }, paseo: {} },
          ),
        /Origin or destination field "_verified_paseo_origin" cannot be supplied by the model\./,
      );
    } finally {
      cleanup();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("prTargetedKindError only requires a PR reference for revise and review kinds", () => {
  assert.equal(prTargetedKindError({}), null);
  assert.equal(prTargetedKindError({ kind: "refit" }), null);
  assert.equal(prTargetedKindError({ kind: "revise", pr_number: 111 }), null);
  assert.equal(prTargetedKindError({ kind: "Review", pr_url: "https://github.com/acme/app/pull/1" }), null);
  assert.match(prTargetedKindError({ kind: "revise" }), /pr_number or pr_url/);
  assert.match(prTargetedKindError({ kind: "pr-review", pr_url: "  " }), /pr_number or pr_url/);
});

test("ORDER_UP_HOSTED_CHAT_REPLIES switches wake prompts, run cards, and reply RPC to hosted chat mode", async () => {
  assert.equal(isHostedChatRepliesEnabled({}), false);
  assert.equal(isHostedChatRepliesEnabled({ ORDER_UP_HOSTED_CHAT_REPLIES: "0" }), false);
  assert.equal(isHostedChatRepliesEnabled({ ORDER_UP_HOSTED_CHAT_REPLIES: "1" }), true);
  assert.equal(isHostedChatRepliesEnabled({ ORDER_UP_HOSTED_CHAT_REPLIES: "true" }), true);

  const snapshot = makeSnapshot({
    stage: "needs_you",
    events: [
      {
        run_id: "11111111-1111-4111-8111-111111111111",
        seq: 2,
        event_id: "ev-q-1",
        attempt: 1,
        kind: "question",
        stage: "needs_you",
        summary: "Which target branch?",
        payload_json: JSON.stringify({ question_id: "q-1" }),
        record_in_history: true,
        delivered_to_chat: false,
        created: "2026-12-17T20:01:00Z",
      },
    ],
  });

  const localWake = formatAssistantWakePrompt(
    snapshot,
    snapshot.events[0],
    { question_id: "q-1" },
    { hostedChatReplies: false },
  );
  assert.match(localWake, /Ask the developer or call order_up_reply_question when answered\./);

  const hostedWake = formatAssistantWakePrompt(
    snapshot,
    snapshot.events[0],
    { question_id: "q-1" },
    { hostedChatReplies: true },
  );
  assert.match(
    hostedWake,
    /Wait for a clear owner answer in chat\. Check order_up_read pending_questions, then use order_up_write reply_question once for this exact question\./,
  );

  const appended = [];
  const woken = [];
  const adapter = {
    async inspectParent() {
      return { exists: true, archived: false, turnActive: false };
    },
    async appendTimeline(_agentId, item) {
      appended.push(item);
    },
    async wakeParent(_agentId, prompt) {
      woken.push(prompt);
    },
    async ack() {},
  };
  await reconcileBoundRunSnapshot(snapshot, "srv_test123456", adapter, new Map(), {
    hostedChatReplies: true,
  });
  const card = appended.find((item) => item.kind === RUN_CARD_KIND);
  assert.equal(card?.data?.hostedChatReplies, true);
  assert.equal(woken.length, 1);
  assert.match(woken[0], /order_up_write reply_question/);

  // Client reply UI state machine: legacy cards (no initial flag) adopt hosted
  // mode on live snapshot/subscription updates; readOnly cards stay guidance-free.
  const pendingQuestion = {
    question_id: "q-1",
    run_id: snapshot.run_id,
    attempt: 1,
    worker_agent_id: null,
    prompt: "Which target branch?",
    status: "pending",
    answer: null,
    answered_by: null,
    answered_at: null,
    reply_id: null,
    created: "2026-12-17T20:01:00Z",
    updated: "2026-12-17T20:01:00Z",
  };
  assert.equal(
    resolveRunCardReplyUi({ readOnly: false, hostedChatReplies: false, pendingQuestion }),
    "inline",
  );
  assert.equal(
    resolveRunCardReplyUi({ readOnly: false, hostedChatReplies: true, pendingQuestion }),
    "hosted_guidance",
  );
  assert.equal(
    resolveRunCardReplyUi({ readOnly: true, hostedChatReplies: true, pendingQuestion }),
    "none",
  );

  // Registration with ONLY ORDER_UP_HOSTED_CHAT_REPLIES=1 (agent tools left enabled):
  // - omits `order_up_reply_question` while keeping `order_up_enqueue_run`;
  // - snapshot and subscribe handlers both emit `hostedChatReplies: true`;
  // - direct reply RPC rejects.
  const makeServerStub = () => {
    const handlers = new Map();
    const hooks = new Map();
    return {
      handlers,
      hooks,
      server: {
        handle(def, fn) {
          handlers.set(def.name, fn);
        },
        registerAgentTool() {},
        addHook(name, fn) {
          hooks.set(name, fn);
          return () => {};
        },
        on() {
          return () => {};
        },
      },
    };
  };

  const hostedStub = makeServerStub();
  const hostedEnv = {
    ORDER_UP_HOSTED_CHAT_REPLIES: "1",
    ORDER_UP_SERVER_API: "http://127.0.0.1:1",
    PASEO_HOME: join(tmpdir(), "order-up-nonexistent-paseo-home"),
  };
  const cleanupHosted = registerPaseoThreads(hostedStub.server, hostedEnv);
  try {
    const openHook = hostedStub.hooks.get("agent.open.before");
    assert.ok(openHook);
    const opened = await openHook(
      {
        request: {
          purpose: "interactive",
          agentId: "55555555-5555-4555-8555-555555555555",
          env: {},
          tools: [],
        },
      },
      { paseo: {} },
    );
    const toolNames = (opened?.tools ?? []).map((t) => t.name);
    assert.deepEqual(toolNames, ["order_up_enqueue_run", "order_up_share_result"]);

    const replyHandler = hostedStub.handlers.get("order-up.thread.run.reply");
    assert.ok(replyHandler);
    await assert.rejects(
      () =>
        replyHandler(
          { runId: snapshot.run_id, attempt: 1, questionId: "q-1", answer: "main" },
          { paseo: {} },
        ),
      /Hosted mode routes question answers through the main chat composer/,
    );

    const shareTarget = {
      kind: "share", runId: snapshot.run_id, attempt: 1, itemId: "preview", revision: 3,
      serverId: snapshot.binding.paseo_server_id, conversation: snapshot.binding.conversation_agent_id,
      recipient: snapshot.binding.owner,
    };
    assert.equal(discussionReference(shareTarget), `run_id=${snapshot.run_id} attempt=1 item_id=preview revision=3`);
    await assert.rejects(
      replyHandler({ target: shareTarget, answer: "One" }, { paseo: {} }),
      /main chat composer/,
    );

    const snapshotHandler = hostedStub.handlers.get("order-up.thread.run.snapshot");
    assert.ok(snapshotHandler);
    const snapRes = await snapshotHandler({ runId: snapshot.run_id }, { paseo: {} });
    assert.equal(snapRes.hostedChatReplies, true);

    const subscribeHandler = hostedStub.handlers.get("order-up.thread.run.subscribe");
    assert.ok(subscribeHandler);
    const pushedHosted = [];
    const subAbort = new AbortController();
    subscribeHandler(
      { runId: snapshot.run_id },
      {
        paseo: {},
        signal: subAbort.signal,
        async push(ev) {
          pushedHosted.push(ev);
          subAbort.abort();
        },
      },
    );
    await new Promise((resolve) => setTimeout(resolve, 100));
    subAbort.abort();
    assert.ok(pushedHosted.length >= 1, "subscribe handler must push initial hosted event");
    assert.equal(pushedHosted[0].hostedChatReplies, true);
  } finally {
    cleanupHosted();
  }

  // Unset flag: local mode exposes both tools and emits `hostedChatReplies: false`.
  const localStub = makeServerStub();
  const cleanupLocal = registerPaseoThreads(localStub.server, {
    ORDER_UP_SERVER_API: "http://127.0.0.1:1",
    PASEO_HOME: join(tmpdir(), "order-up-nonexistent-paseo-home"),
  });
  try {
    const openHook = localStub.hooks.get("agent.open.before");
    const opened = await openHook(
      {
        request: {
          purpose: "interactive",
          agentId: "55555555-5555-4555-8555-555555555555",
          env: {},
          tools: [],
        },
      },
      { paseo: {} },
    );
    const toolNames = (opened?.tools ?? []).map((t) => t.name);
    assert.deepEqual(toolNames, ["order_up_enqueue_run", "order_up_share_result", "order_up_reply_question"]);

    const snapRes = await localStub.handlers.get("order-up.thread.run.snapshot")(
      { runId: snapshot.run_id },
      { paseo: {} },
    );
    assert.equal(snapRes.hostedChatReplies, false);

    const pushedLocal = [];
    const subAbort = new AbortController();
    localStub.handlers.get("order-up.thread.run.subscribe")(
      { runId: snapshot.run_id },
      {
        paseo: {},
        signal: subAbort.signal,
        async push(ev) {
          pushedLocal.push(ev);
          subAbort.abort();
        },
      },
    );
    await new Promise((resolve) => setTimeout(resolve, 100));
    subAbort.abort();
    assert.ok(pushedLocal.length >= 1, "subscribe handler must push initial local event");
    assert.equal(pushedLocal[0].hostedChatReplies, false);
  } finally {
    cleanupLocal();
  }
});

test("share feedback retries a lost receipt without waking or duplicating a completed run", async () => {
  const snapshot = makeSnapshot({
    stage: "done", binding: { card_message_id: "existing-card" },
    events: [{
      seq: 225, event_id: "feedback", attempt: 1, kind: "share_reply", stage: "done",
      summary: "Feedback on preview (revision 2): Compact", payload_json: "{}",
      record_in_history: true, delivered_to_chat: false,
    }],
    latest_seq: 225,
  });
  const appended = [];
  let receipts = 0;
  const adapter = {
    async inspectParent() { return { exists: true, archived: false }; },
    async appendTimeline(id, item) { appended.push([id, item.id]); },
    async wakeParent() { assert.fail("feedback cannot start a turn"); },
    async ack(id, body) {
      assert.equal(id, snapshot.run_id);
      assert.deepEqual(body.delivered_event_ids, ["feedback"]);
      if (++receipts === 1) throw new Error("lost acknowledgement");
    },
  };
  const seen = new Map();
  const reconcile = (state) => reconcileBoundRunSnapshot(snapshot, snapshot.binding.paseo_server_id, adapter, state);
  await assert.rejects(reconcile(seen), /lost acknowledgement/);
  await reconcile(seen);
  snapshot.events[0].delivered_to_chat = true;
  await reconcile(new Map());
  assert.equal(receipts, 2);
  assert.deepEqual(appended, [[snapshot.binding.conversation_agent_id, "order-up-notice:feedback"]]);
});

test("restarting before a feedback receipt reuses the same timeline ID and renders the full answer", async () => {
  const summary = `Feedback on ${"a".repeat(96)} (revision 9007199254740991): ${"👍".repeat(800)}`;
  const snapshot = makeSnapshot({
    binding: { card_message_id: "existing-card" },
    events: [{
      seq: 1, event_id: "feedback", attempt: 1, kind: "share_reply", stage: "coding",
      summary, payload_json: "{}", record_in_history: true, delivered_to_chat: false,
    }],
  });
  const ids = [];
  const adapter = {
    async inspectParent() { return { exists: true, archived: false }; },
    async appendTimeline(agent, item) {
      assert.equal(agent, snapshot.binding.conversation_agent_id);
      assert.equal(runNoticeItemDataSchema.parse(item.data).summary, summary);
      ids.push(item.id);
    },
    async ack() {
      if (ids.length === 1) throw new Error("restart");
    },
  };
  const restart = () => reconcileBoundRunSnapshot(snapshot, snapshot.binding.paseo_server_id, adapter, new Map());
  await assert.rejects(restart(), /restart/);
  await restart();
  assert.deepEqual(ids, ["order-up-notice:feedback", "order-up-notice:feedback"]);
});

test("a later decision does not suppress a deferred feedback page", async () => {
  const ids = [], wakes = [], receipts = [];
  const adapter = {
    async inspectParent() { return { exists: true, archived: false }; },
    async appendTimeline(_agent, item) { ids.push(item.id); },
    async wakeParent(_, prompt) { wakes.push(prompt); },
    async ack(_, body) {
      receipts.push(body.delivered_event_ids);
      if (receipts.length === 1 || receipts.length === 3) throw new Error("lost receipt");
    },
  };
  const seen = new Map();
  const notice = (seq, kind) => ({
    seq, event_id: String(seq), attempt: 1, kind, stage: "coding", summary: kind,
    payload_json: "{}", record_in_history: true, delivered_to_chat: false,
  });
  const first = notice(1, "share_reply");
  const second = notice(2, "share_reply");
  const decision = notice(3, "question");
  const stale = { ...notice(4, "question"), attempt: 1 };
  decision.attempt = 2;
  const deliver = events => {
    const snap = makeSnapshot({ attempt: 2, binding: { card_message_id: "card" }, events, latest_seq: 4 });
    return reconcileBoundRunSnapshot(snap, snap.binding.paseo_server_id, adapter, seen);
  };
  for (const page of [[first, decision, stale], [second]]) {
    await assert.rejects(deliver(page), /lost receipt/);
    await deliver(page);
  }
  assert.equal(wakes.length, 1);
  assert.deepEqual(receipts, [["1", "3"], ["1", "3"], ["2"], ["2"]]);
  assert.deepEqual(ids, ["order-up-notice:1", "order-up-notice:3", "order-up-notice:2"]);
});

function feedbackFixture(t) {
  const snapshot = makeSnapshot({ stage: "needs_you", shares: [] });
  const { run_id: runId, binding: b, attempt } = snapshot;
  const scope = { runId, attempt, recipient: b.owner, serverId: b.paseo_server_id, conversation: b.conversation_agent_id };
  const question = { ...scope, kind: "question", questionId: "q1" };
  const share = { ...scope, kind: "share", itemId: "preview", revision: 2 };
  snapshot.pending_question = {
    run_id: runId, question_id: "q1", attempt, worker_agent_id: null, prompt: "Which platform?",
    status: "pending", answer: null, answered_by: null, answered_at: null, reply_id: null,
    created: snapshot.updated, updated: snapshot.updated,
  };
  snapshot.shares.push({
    run_id: runId, attempt, recipient: b.owner, conversation_agent_id: b.conversation_agent_id,
    author_agent_id: b.conversation_agent_id, item_id: share.itemId, revision: 2,
    summary: "Preview ready", question: "Which heading?", options: ["One", "Two"], created: snapshot.updated,
  });
  const handlers = new Map();
  const cleanup = registerPaseoThreads({
    handle: (def, fn) => handlers.set(def.name, fn), addHook: () => () => {}, on: () => () => {},
  }, { ORDER_UP_SERVER_API: "http://127.0.0.1:1", PASEO_SERVER_ID: scope.serverId });
  t.after(cleanup);
  const send = (target, answer = "Other") => handlers.get("order-up.thread.run.reply")({ target, answer }, { paseo: {} });
  const kitchen = { owner: scope.recipient, paseo_server_id: scope.serverId };
  const posts = [];
  const authority = { loseReceipt: false, count: 0 };
  t.mock.method(globalThis, "fetch", async (url, init) => {
    const path = new URL(url).pathname;
    if (path === "/api/v1/kitchen") return Response.json(kitchen);
    if (path === "/api/v1/paseo/threads/events") return new Response(null, { status: 503 });
    if (path === "/api/v1/paseo/threads/runs") return Response.json({ runs: [] });
    if (path === `/api/v1/paseo/threads/runs/${runId}`) {
      const after = new URL(url).searchParams.get("after_seq");
      if (after === String(Number.MAX_SAFE_INTEGER)) return Response.json({ ...snapshot, events: [] });
      return Response.json(snapshot);
    }
    assert.equal(path, `/api/v1/runs/${runId}/reply`);
    assert.equal(init.method, "POST");
    const body = JSON.parse(init.body);
    posts.push(body);
    let receipt;
    if (body.item_id) {
      const current = snapshot.shares[0];
      if (current.answer && current.answer !== body.answer) return Response.json({}, { status: 409 });
      if (!current.answer) authority.count++;
      current.answer = body.answer;
      receipt = current;
    } else {
      if (!snapshot.pending_question) return Response.json({}, { status: 409 });
      snapshot.pending_question = null;
      authority.count++;
      receipt = { run_id: runId, attempt, question_id: body.question_id, delivered: true };
    }
    if (authority.loseReceipt) throw new Error("connection closed");
    return Response.json(receipt);
  });
  const read = feedbackOnly => handlers.get("order-up.thread.run.snapshot")({ runId, feedbackOnly }, { paseo: {} });
  return { snapshot, question, share, send, posts, authority, kitchen, read };
}

test("feedback skips oversized history while retaining current identity and ordinary detail limits", async t => {
  const { snapshot, question, share, send, posts, read } = feedbackFixture(t);
  snapshot.events = Array.from({ length: 200 }, (_, i) => ({
    run_id: snapshot.run_id, seq: i + 1, event_id: String(i), attempt: 1, kind: "share", stage: "coding",
    summary: "Preview", payload_json: "x".repeat(3000), record_in_history: false,
    delivered_to_chat: true, created: snapshot.updated,
  }));
  assert.match((await read()).error, /exceeded size limit/);
  const compact = (await read(true)).snapshot;
  assert.deepEqual(compact.events, []);
  assert.equal(compact.pending_question.question_id, question.questionId);
  assert.equal(compact.shares[0].item_id, share.itemId);
  const original = snapshot.binding.conversation_agent_id;
  snapshot.binding.conversation_agent_id = "different";
  assert.equal((await send(share)).status, "stale");
  assert.equal((await send(question)).status, "stale");
  assert.equal(posts.length, 0);
  snapshot.binding.conversation_agent_id = original;
  assert.equal((await send(share)).status, "accepted");
  assert.equal((await send(question)).status, "accepted");
  snapshot.events.length = 1;
  assert.deepEqual((await read()).snapshot.events, snapshot.events);
});

test("two devices and double tap submit only one effective ordinary answer without choices", async t => {
  const { question, send, posts, authority } = feedbackFixture(t);
  const results = await Promise.all([send(question), send(question), send(question, "Different")]);
  assert.deepEqual(results.map(r => r.status).sort(), ["accepted", "stale", "stale"]);
  assert.equal(authority.count, 1);
  assert.deepEqual(posts[0], { attempt: 1, owner: "tee8z", answer: "Other", question_id: "q1" });
});

test("a lost share acknowledgement is recoverable without resolving a worker wait", async t => {
  const { snapshot, share, send, posts, authority } = feedbackFixture(t);
  authority.loseReceipt = true;
  await assert.rejects(send(share, "Two"), /connection closed/);
  assert.equal((await send(share, "Two")).status, "accepted");
  assert.equal((await send(share, "One")).status, "stale");
  assert.deepEqual(posts, [{ item_id: "preview", revision: 2, attempt: 1,
    recipient: share.recipient, conversation_agent_id: share.conversation, answer: "Two" }]);
  assert.equal(snapshot.pending_question.status, "pending");
});

test("lost worker acknowledgement never resends to a new question", async t => {
  const { question, send, snapshot, authority, posts } = feedbackFixture(t);
  const next = { ...snapshot.pending_question, question_id: "q2" };
  authority.loseReceipt = true;
  await assert.rejects(send(question), /connection closed/);
  snapshot.pending_question = next;
  assert.equal((await send(question)).status, "stale");
  assert.equal(posts.length, 1);
});

test("scope, revision, current question, protected workflow and recipient are rechecked before writing", async t => {
  const { question, share, send, snapshot, posts, kitchen } = feedbackFixture(t);
  for (const target of [question, share]) {
    for (const change of [{ attempt: 2 }, { recipient: "other" }, { serverId: "other" }, { conversation: "other" }]) {
      assert.equal((await send({ ...target, ...change })).status, "stale");
    }
  }
  assert.equal((await send({ ...share, revision: 1 })).status, "stale");
  assert.equal((await send({ ...question, questionId: "old" })).status, "stale");
  for (const decision_kind of ["merge", "deployment", "release", "unknown"]) {
    snapshot.pending_question.decision_kind = decision_kind;
    assert.equal((await send(question)).status, "stale");
  }
  delete snapshot.pending_question.decision_kind;
  delete snapshot.shares[0].question;
  assert.equal((await send(share)).status, "stale");
  kitchen.owner = "other";
  assert.equal((await send(question)).status, "stale");
  assert.deepEqual(posts, []);
});

test("ten workers, a visual replacement and a lost blocker receipt produce one hosted interruption", async () => {
  const snapshot = makeSnapshot({ attempt: 2, binding: { card_message_id: "lead-card" }, stage: "needs_you" });
  const append = (kind, payload, history = false, attempt = snapshot.attempt) => {
    const seq = snapshot.events.length + 1;
    snapshot.events.push({ run_id: snapshot.run_id, seq, event_id: kind + seq, attempt, kind,
      stage: snapshot.stage, summary: kind, payload_json: JSON.stringify(payload),
      record_in_history: history, delivered_to_chat: false, created: snapshot.updated });
  };
  for (let i = 0; i < 10; i++) append("progress", { worker_agent_id: "worker-" + i });
  append("question", { question_id: "superseded" }, true, 1);
  append("retry", {});
  for (const revision of [1, 2]) append("share", { item_id: "layout", revision, artifact_ref: "visual-" + revision });
  append("question", { question_id: "blocker" }, true);
  const seen = new Map();
  const notices = [], wakes = [];
  let receipts = 0;
  const adapter = {
    async inspectParent() { return { exists: true, archived: false }; },
    async appendTimeline(_, item) { notices.push(item.data.questionId); },
    async wakeParent(_, prompt) { wakes.push(prompt); },
    async ack(_, body) {
      assert.deepEqual(body.delivered_event_ids, ["question15"]);
      if (++receipts === 1) throw new Error("lost receipt");
    },
  };
  const replay = state => reconcileBoundRunSnapshot(snapshot, snapshot.binding.paseo_server_id, adapter, state,
    { hostedChatReplies: true });
  await assert.rejects(replay(seen), /lost receipt/);
  await replay(seen);
  snapshot.events.at(-1).delivered_to_chat = true;
  await replay(new Map());
  assert.equal(receipts, 2);
  assert.deepEqual(notices, ["blocker"]);
  assert.equal(wakes.length, 1);
  assert.match(wakes[0], /order_up_write reply_question/);
});

const { progress, duration } = await import("../client/run-progress.ts");
const { runThreadSnapshotSchema } = await import("../shared/paseo-threads.ts");
const at = seconds => new Date(Date.parse("2026-12-17T20:00:00Z") + seconds * 1000).toISOString();

test("legacy cards use sequenced notices, retain a current stage and tolerate absent clocks", () => {
  const old = runThreadSnapshotSchema.parse(makeSnapshot());
  assert.equal(old.history, undefined);
  const data = progress({ ...old, events: [
    { attempt: 1, stage: "queued", created: at(0), summary: "Waiting for a slot" },
  ] }, Date.parse(at(90)));
  assert.deepEqual(data.route.map(l => l.station), ["Claim", "Code"]);
  assert.ok(data.route[0].steps.includes("Waiting for a slot"));
  assert.equal(data.elapsed, "1m 30s");
  assert.deepEqual(data.future, ["Verify", "Review", "Publish", "Land"]);
  assert.equal(duration(null, 0), "—");
  assert.equal(duration(5, 4), "—");
});

test("verification errors stay visible across retries and require a later pass for recovery", () => {
  const history = {
    created: at(0),
    milestones: [
      { attempt: 1, stage: "queued", stamp: null },
      { attempt: 1, stage: "coding", stamp: at(2) },
      { attempt: 1, stage: "checking", stamp: at(12) },
      { attempt: 1, stage: "needs_you", stamp: at(15) },
      { attempt: 2, stage: "coding", stamp: at(30) },
      { attempt: 2, stage: "verifying", stamp: at(45) },
    ],
    rounds: [{ attempt: 1, kind: "quick", started: at(12), finished: at(15), outcome: "fail" }],
  };
  const run = runThreadSnapshotSchema.parse(makeSnapshot({ history, attempt: 2, stage: "verifying", updated: at(45) }));
  const first = progress(run, Date.parse(at(50)));
  assert.equal(first.route[2].outcome, "fail · retried");
  assert.equal(first.route[2].end, Date.parse(at(15)));
  assert.equal(first.route[2].steps.at(-1), "quick · fail · 3s");
  run.history.rounds.push({ attempt: 2, kind: "full", started: at(45), finished: at(52), outcome: "pass" });
  const done = progress({ ...run, stage: "done", updated: at(55) }, Date.parse(at(125)));
  assert.equal(done.route[2].outcome, "fail · passed on retry");
  assert.equal(done.elapsed, "55s");
  assert.equal(done.live, false);
  assert.deepEqual(done.future, []);
  assert.equal(done.route.at(-1).station, "Verify");
});

test("only current workers tick and a pending question owns the waiting clock", () => {
  const attempts = [1, 2].map(attempt => ({ role: "implement", attempt, model: "gpt",
    status: "running", started: at(attempt * 5), finished: null }));
  const run = makeSnapshot({ attempt: 2, attempts, updated: at(10) });
  const active = progress(run, Date.parse(at(22)));
  assert.deepEqual(active.active, [attempts[1]]);
  assert.equal(active.bars[0].end, null);
  assert.equal(active.bars[1].end, Date.parse(at(22)));
  const waiting = progress({ ...run, stage: "needs_you", pending_question: { created: at(20) } }, Date.parse(at(64)));
  assert.equal(waiting.timer, "44s");
  assert.deepEqual(waiting.active, []);
  assert.ok(waiting.bars.every(bar => bar.end == null));
});

test("parallel workers do not create a handoff until another role takes over", () => {
  const run = makeSnapshot({ stage: "reviewing", attempts: [
    { role: "implement", attempt: 1, started: at(1), finished: at(9), status: "done" },
    { role: "advisor", attempt: 1, started: at(3), finished: at(10), status: "done" },
    { role: "review", attempt: 1, started: at(12), finished: null, status: "running" },
  ] });
  const data = progress(run, Date.parse(at(21)));
  assert.equal(data.handoffs, 1);
  assert.equal(data.active[0].role, "review");
});

test("resuming a question keeps the pause separate from active work on the same attempt", () => {
  const history = { created: at(0), rounds: [], milestones: [
    { attempt: 1, stage: "coding", stamp: at(2) },
    { attempt: 1, stage: "needs_you", stamp: at(10) },
    { attempt: 1, stage: "coding", stamp: at(70) },
  ] };
  const run = makeSnapshot({ history, updated: at(70), events: [
    { attempt: 1, stage: "coding", created: at(71), summary: "Resuming with your answer" },
  ] });
  const data = progress(run, Date.parse(at(75)));
  assert.equal(data.route.length, 2);
  assert.equal(data.route[0].outcome, "Stopped · resumed");
  assert.equal(data.route[0].end, Date.parse(at(10)));
  assert.equal(data.route[0].steps.includes("Resuming with your answer"), false);
  assert.equal(data.route[1].steps.at(-1), "Resuming with your answer");
  assert.equal(data.timer, "5s");
});

test("an answered worker retains the old finish timestamp without painting the pause", () => {
  const history = { created: at(0), rounds: [], milestones: [
    { attempt: 1, stage: "coding", stamp: at(2) },
    { attempt: 1, stage: "needs_you", stamp: at(10) },
    { attempt: 1, stage: "coding", stamp: at(70) },
  ] };
  const worker = { attempt: 1, role: "implement", model: "gpt", status: "running",
    outcome: "answered", started: at(3), finished: at(10) };
  const run = makeSnapshot({ history, attempts: [worker], updated: at(70) });
  const data = progress(run, Date.parse(at(75)));
  assert.deepEqual(data.active, [worker]);
  assert.deepEqual(data.bars.map(b => [b.start, b.end, b.tone]), [
    [Date.parse(at(3)), Date.parse(at(10)), "warning"],
    [Date.parse(at(70)), Date.parse(at(75)), "active"],
  ]);
  assert.ok(data.route[1].steps.includes("Coder · gpt · running"));
  const done = progress({ ...run, stage: "done", updated: at(90),
    attempts: [{ ...worker, status: "done", outcome: "packaged", finished: at(80) }] }, Date.parse(at(92)));
  assert.deepEqual(done.bars.map(b => duration(b.start, b.end)), ["7s", "10s"]);
});

test("reviewers stay live while checks run concurrently", () => {
  const attempts = ["review", "second-review"].map(role => ({
    role, attempt: 1, model: "gpt", status: "running", started: at(3), finished: null,
  }));
  const run = makeSnapshot({ stage: "checking", attempts });
  const data = progress(run, Date.parse(at(7)));
  assert.deepEqual(data.active, attempts);
  assert.equal(data.bars.filter(b => b.tone === "active" && b.end === Date.parse(at(7))).length, 3);
  assert.ok(data.route[0].steps.includes("Reviewer · gpt · running"));
  assert.deepEqual(progress({ ...run, stage: "publishing" }, Date.parse(at(10))).active, []);
});

test("a failed full check requires a later full pass", () => {
  const history = { created: at(0), milestones: [
    { attempt: 1, stage: "checking", stamp: at(0) },
    { attempt: 2, stage: "checking", stamp: at(10) },
  ], rounds: [
    { attempt: 1, kind: "full", started: at(1), finished: at(5), outcome: "fail" },
    { attempt: 2, kind: "quick", started: at(10), finished: at(11), outcome: "pass" },
  ] };
  const run = makeSnapshot({ stage: "checking", attempt: 2, history, checks_status: "pass" });
  assert.equal(progress(run, Date.parse(at(12))).route[0].outcome, "fail · retried");
  history.rounds.push({ attempt: 2, kind: "full", started: at(12), finished: at(15), outcome: "pass" });
  assert.equal(progress(run, Date.parse(at(16))).route[0].outcome, "fail · passed on retry");
});

test("finished timestamps alone do not imply successful worker outcomes", () => {
  const attempts = [["failed", "task_failed"], ["failed", "missing_result"], ["cancelled", null],
    ["needs_input", "question"], ["done", "pass"]].map(([status, outcome]) => ({
      status, outcome, attempt: 1, role: "review", started: at(2), finished: at(4),
    }));
  const data = progress(makeSnapshot({ attempts, stage: "reviewing" }), Date.parse(at(6)));
  assert.deepEqual(data.bars.map(b => b.tone), ["danger", "danger", "muted", "warning", "success"]);
});

test("publication retry restarts timing after intervention", () => {
  const history = { created: at(0), rounds: [], milestones: [
    { attempt: 1, stage: "publishing", stamp: at(2) },
    { attempt: 1, stage: "publication_attention", stamp: at(10) },
    { attempt: 1, stage: "publication_retry", stamp: at(70) },
  ] };
  const data = progress(makeSnapshot({ stage: "publication_retry", history, updated: at(70) }), Date.parse(at(75)));
  assert.equal(data.timer, "5s");
  assert.deepEqual(data.route.map(l => duration(l.start, l.end)), ["8s", "5s"]);
  assert.deepEqual(data.bars.map(b => b.tone), ["warning", "active"]);
});

test("Verify only lists reviewers whose work overlapped checking", () => {
  const history = { created: at(0), rounds: [], milestones: [
    { attempt: 1, stage: "checking", stamp: at(5) },
    { attempt: 1, stage: "reviewing", stamp: at(10) },
  ] };
  const attempts = [
    { role: "review", attempt: 1, model: "parallel", started: at(7), finished: at(9), status: "done" },
    { role: "review", attempt: 1, model: "sequential", started: at(10), finished: null, status: "running" },
  ];
  const run = makeSnapshot({ history, stage: "reviewing", attempts, updated: at(10) });
  const [verify, review] = progress(run, Date.parse(at(13))).route;
  assert.ok(verify.steps.includes("Reviewer · parallel · done"));
  assert.ok(!verify.steps.includes("Reviewer · sequential · running"));
  assert.ok(review.steps.includes("Reviewer · sequential · running"));
});

test("run card retry follows server next_actions, not stage or attempt", () => {
  // A local cook run at the attempt ceiling stays in needs_you with no
  // question; the server withholds `retry`, so the card must not offer it.
  const capped = makeSnapshot({ stage: "needs_you", attempt: 3, next_actions: ["cancel"] });
  assert.deepEqual(resolveRunCardActions(capped, false), { canRetry: false, canCancel: true });

  const retryable = makeSnapshot({
    stage: "needs_you",
    attempt: 2,
    next_actions: ["retry", "cancel"],
  });
  assert.deepEqual(resolveRunCardActions(retryable, false), { canRetry: true, canCancel: true });
  assert.deepEqual(resolveRunCardActions(retryable, true), { canRetry: false, canCancel: false });
  assert.deepEqual(resolveRunCardActions(null, false), { canRetry: false, canCancel: false });
  assert.deepEqual(resolveRunCardActions(undefined, false), { canRetry: false, canCancel: false });
});
