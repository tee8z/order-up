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
  TIMELINE_SCAN_MAX_PAGES,
  computeDeferBackoffMs,
  createThreadReconciler,
  formatAssistantWakePrompt,
  isHostedChatRepliesEnabled,
  isQuestionStillPending,
  makePaseoReconcileAdapter,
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
    pending_question: {
      question_id: "q1",
      run_id: "11111111-1111-4111-8111-111111111111",
      attempt: 2,
      worker_agent_id: null,
      prompt: "Should I also cover the expired checkout case?",
      status: "pending",
      answer: null,
      answered_by: null,
      answered_at: null,
      reply_id: null,
      created: "2026-12-17T20:01:00Z",
      updated: "2026-12-17T20:01:00Z",
    },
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
        run_id: "11111111-1111-4111-8111-111111111111",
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

test("read-only retries on one attempt deliver each card and notice to its own caller", async () => {
  const { snapshot, observer } = resumedDraft();
  const second = "44444444-4444-4444-8444-444444444444";
  const [marker, notice] = [snapshot.events[1], snapshot.events[3]];
  const eventsFor = (round, agent, seq) => {
    const event_id = marker.event_id + ":review-" + round;
    const payload_json = JSON.stringify({ observer_agent_id: agent });
    return [
      { ...marker, seq, event_id, payload_json, stage: "review_queued" },
      { ...notice, seq: seq + 1, event_id: event_id + ":notice:needs_you", payload_json },
    ];
  };
  const calls = [], acks = [];
  const adapter = {
    async inspectParent() { return { exists: true, archived: false, turnActive: false }; },
    async appendTimeline(id, item) { calls.push([id, item.kind]); },
    async ack(id, body) { acks.push(body.delivered_event_ids); },
    async wakeParent() { assert.fail("observers cannot wake an agent"); },
  };
  const seen = new Map();
  const sync = () => reconcileBoundRunSnapshot(snapshot, snapshot.binding.paseo_server_id, adapter, seen);
  const firstEvents = eventsFor(81, observer, 12);
  const secondEvents = eventsFor(82, second, 14);
  snapshot.events = firstEvents;
  await sync();
  // Delayed acknowledgement leaves the old pair visible during retry two.
  snapshot.events = [...firstEvents, ...secondEvents];
  snapshot.latest_seq = 15;
  await sync();
  assert.deepEqual(calls, [
    [observer, RUN_CARD_KIND], [observer, RUN_NOTICE_KIND],
    [second, RUN_CARD_KIND], [second, RUN_NOTICE_KIND],
  ]);
  assert.deepEqual(acks, [firstEvents, secondEvents].map((pair) => pair.map((ev) => ev.event_id)));
  snapshot.events = [...firstEvents, ...secondEvents.map((ev) => ({ ...ev, payload_json: "{}" }))];
  await reconcileBoundRunSnapshot(snapshot, snapshot.binding.paseo_server_id, adapter, new Map());
  assert.equal(calls.length, 4);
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
    run_id: "11111111-1111-4111-8111-111111111111",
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
    pending_question: {
      question_id: "q-1",
      run_id: "11111111-1111-4111-8111-111111111111",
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
    },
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
      run_id: "11111111-1111-4111-8111-111111111111",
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
      run_id: "11111111-1111-4111-8111-111111111111",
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
    run_id: "11111111-1111-4111-8111-111111111111",
    seq, event_id: String(seq), attempt: 1, kind, stage: "coding", summary: kind,
    payload_json: kind === "question" ? JSON.stringify({ question_id: "q-decision" }) : "{}",
    record_in_history: true, delivered_to_chat: false,
  });
  const first = notice(1, "share_reply");
  const second = notice(2, "share_reply");
  const decision = notice(3, "question");
  const stale = { ...notice(4, "question"), attempt: 1 };
  decision.attempt = 2;
  const deliver = events => {
    const snap = makeSnapshot({
      attempt: 2,
      binding: { card_message_id: "card" },
      pending_question: {
        question_id: "q-decision",
        run_id: "11111111-1111-4111-8111-111111111111",
        attempt: 2,
        worker_agent_id: null,
        prompt: "question",
        status: "pending",
        answer: null,
        answered_by: null,
        answered_at: null,
        reply_id: null,
        created: "2026-12-17T20:00:00Z",
        updated: "2026-12-17T20:00:00Z",
      },
      events,
      latest_seq: 4,
    });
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
  const snapshot = makeSnapshot({
    attempt: 2,
    binding: { card_message_id: "lead-card" },
    stage: "needs_you",
    pending_question: {
      question_id: "blocker",
      run_id: "11111111-1111-4111-8111-111111111111",
      attempt: 2,
      worker_agent_id: null,
      prompt: "blocker",
      status: "pending",
      answer: null,
      answered_by: null,
      answered_at: null,
      reply_id: null,
      created: "2026-12-17T20:00:00Z",
      updated: "2026-12-17T20:00:00Z",
    },
  });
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

function makePendingQuestion(runId, questionId, attempt = 1, status = "pending") {
  return {
    question_id: questionId,
    run_id: runId,
    attempt,
    worker_agent_id: null,
    prompt: "Proceed with synthetic fixture?",
    status,
    answer: status === "answered" ? "yes" : null,
    answered_by: status === "answered" ? "tee8z" : null,
    answered_at: status === "answered" ? "2026-12-17T20:05:00Z" : null,
    reply_id: null,
    created: "2026-12-17T20:01:00Z",
    updated: "2026-12-17T20:01:00Z",
  };
}

test("transient parent lookup errors and mismatched IDs defer with bounded exponential backoff and never mark unavailable or redirect", async () => {
  assert.equal(computeDeferBackoffMs(1, 1000, 60_000), 1000);
  assert.equal(computeDeferBackoffMs(2, 1000, 60_000), 2000);
  assert.equal(computeDeferBackoffMs(3, 1000, 60_000), 4000);
  assert.equal(computeDeferBackoffMs(7, 1000, 60_000), 60_000);
  assert.equal(computeDeferBackoffMs(50, 1000, 60_000), 60_000);

  let clock = 10_000;
  let inspectCalls = 0;
  const responses = [
    () => { throw new Error("ECONNRESET daemon restarting"); },
    () => ({ status: "transient_error", exists: false, archived: false, error: "503" }),
    () => ({ status: "ok", exists: true, archived: false, agentId: "99999999-9999-4999-8999-999999999999" }),
    () => ({ status: "id_mismatch", exists: false, archived: false, returnedAgentId: "88888888-8888-4888-8888-888888888888" }),
    () => ({ status: "ok", exists: true, archived: false, turnActive: false, agentId: "22222222-2222-4222-8222-222222222222" }),
  ];
  const appended = [];
  const woken = [];
  const acks = [];
  const adapter = {
    async inspectParent() {
      const fn = responses[Math.min(inspectCalls++, responses.length - 1)];
      return fn();
    },
    async appendTimeline(agentId, item) { appended.push({ agentId, item }); },
    async wakeParent(agentId, prompt, options) { woken.push({ agentId, prompt, options }); },
    async ack(runId, body) { acks.push({ runId, body }); },
  };
  const snap = makeSnapshot({
    binding: { card_message_id: "order-up-run-card:11111111-1111-4111-8111-111111111111" },
    stage: "ready",
    events: [{
      run_id: "11111111-1111-4111-8111-111111111111",
      seq: 2,
      event_id: "ev-ready-1",
      attempt: 1,
      kind: "ready",
      stage: "ready",
      summary: "Draft ready",
      payload_json: "{}",
      record_in_history: true,
      delivered_to_chat: false,
      created: "2026-12-17T20:01:00Z",
    }],
    latest_seq: 2,
  });
  const seen = new Map();
  const opts = { now: () => clock, backoffBaseMs: 1000, backoffMaxMs: 5000 };

  // Attempt 1: thrown transient error -> backoff 1000ms
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(inspectCalls, 1);
  assert.equal(acks.length, 0);

  // Within backoff window -> skipped without calling inspectParent
  clock += 999;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(inspectCalls, 1);

  // Attempt 2 (at +1000ms): transient_error -> backoff 2000ms
  clock += 1;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(inspectCalls, 2);
  assert.equal(acks.length, 0);

  // Within 2000ms window -> skipped
  clock += 1999;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(inspectCalls, 2);

  // Attempt 3: mismatched agentId on ok payload -> backoff 4000ms, never redirects or marks unavailable
  clock += 1;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(inspectCalls, 3);
  assert.equal(appended.length, 0);
  assert.equal(acks.length, 0);

  // Attempt 4: explicit id_mismatch -> backoff capped at 5000ms
  clock += 4000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(inspectCalls, 4);
  assert.equal(appended.length, 0);
  assert.equal(acks.length, 0);

  // Still inside capped 5000ms window at +4999ms
  clock += 4999;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(inspectCalls, 4);

  // Attempt 5: confirmed live parent with exact ID -> delivers to original conversation only
  clock += 1;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(inspectCalls, 5);
  assert.equal(appended.length, 1);
  assert.equal(appended[0].agentId, snap.binding.conversation_agent_id);
  assert.equal(woken.length, 1);
  assert.equal(woken[0].agentId, snap.binding.conversation_agent_id);
  assert.equal(acks.length, 1);
  assert.deepEqual(acks[0].body, { delivered_event_ids: ["ev-ready-1"] });
});

test("requires two consecutive confirmed misses before parent_unavailable, resets on transient/live, and handles archived immediately", async () => {
  let clock = 1_000;
  const acks = [];
  let mode = "not_found";
  const adapter = {
    async inspectParent() {
      if (mode === "not_found") return { status: "not_found", exists: false, archived: false };
      if (mode === "transient") return { status: "transient_error", exists: false, archived: false };
      if (mode === "archived") return { status: "ok", exists: true, archived: true };
      return { status: "ok", exists: true, archived: false };
    },
    async appendTimeline() {},
    async ack(runId, body) { acks.push({ runId, body }); },
  };
  const snap = makeSnapshot();
  const seen = new Map();
  const opts = { now: () => clock, backoffBaseMs: 1000, backoffMaxMs: 10_000 };

  // Confirmed miss #1 -> defers, does NOT mark unavailable
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(acks.length, 0);

  // Intervening transient error resets consecutive miss counter
  clock += 1000;
  mode = "transient";
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(acks.length, 0);

  // Confirmed miss #1 again (not consecutive with earlier miss) -> still does NOT mark unavailable
  clock += 2000;
  mode = "not_found";
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(acks.length, 0);

  // Confirmed miss #2 (consecutive!) -> marks parent_unavailable
  clock += 4000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(acks.length, 1);
  assert.equal(acks[0].body.parent_unavailable, true);
  assert.match(acks[0].body.reason, /deleted or inaccessible/i);

  // Archived chat is marked parent_unavailable immediately on first inspection
  mode = "archived";
  const archivedAcks = [];
  await reconcileBoundRunSnapshot(
    makeSnapshot({ run_id: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", binding: { run_id: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" } }),
    "srv_test123456",
    { ...adapter, async ack(runId, body) { archivedAcks.push({ runId, body }); } },
    new Map(),
    opts,
  );
  assert.equal(archivedAcks.length, 1);
  assert.equal(archivedAcks[0].body.parent_unavailable, true);
  assert.match(archivedAcks[0].body.reason, /archived/i);
});

test("enforces binding to owner, local server, conversation, and submission and rejects drift", async () => {
  const appended = [];
  const acks = [];
  const adapter = {
    async inspectParent() { return { status: "ok", exists: true, archived: false }; },
    async appendTimeline(agentId, item) { appended.push({ agentId, item }); },
    async ack(runId, body) { acks.push({ runId, body }); },
  };
  const seen = new Map();

  // Missing localServerId, wrong server, wrong owner, empty submission_id -> all refused
  await reconcileBoundRunSnapshot(makeSnapshot(), null, adapter, seen, { localOwner: "tee8z" });
  await reconcileBoundRunSnapshot(makeSnapshot(), "srv_other", adapter, seen, { localOwner: "tee8z" });
  await reconcileBoundRunSnapshot(makeSnapshot(), "srv_test123456", adapter, seen, { localOwner: "other-owner" });
  await reconcileBoundRunSnapshot(makeSnapshot(), "srv_test123456", adapter, seen, { localOwner: null });
  await reconcileBoundRunSnapshot(makeSnapshot({ binding: { submission_id: "   " } }), "srv_test123456", adapter, seen, { localOwner: "tee8z" });
  assert.equal(appended.length, 0);
  assert.equal(acks.length, 0);

  // Valid binding places card
  const valid = makeSnapshot();
  await reconcileBoundRunSnapshot(valid, "srv_test123456", adapter, seen, { localOwner: "tee8z" });
  assert.equal(appended.length, 1);
  assert.equal(acks.length, 1);

  // Drifted conversation_agent_id or submission_id on subsequent snapshot -> refused
  const driftedChat = makeSnapshot({
    binding: {
      card_message_id: "order-up-run-card:11111111-1111-4111-8111-111111111111",
      conversation_agent_id: "77777777-7777-4777-8777-777777777777",
    },
    events: [{
      run_id: valid.run_id, seq: 2, event_id: "ev-drift", attempt: 1, kind: "ready", stage: "ready",
      summary: "Ready", payload_json: "{}", record_in_history: true, delivered_to_chat: false,
      created: "2026-12-17T20:02:00Z",
    }],
  });
  await reconcileBoundRunSnapshot(driftedChat, "srv_test123456", adapter, seen, { localOwner: "tee8z" });
  assert.equal(appended.length, 1);
  assert.equal(acks.length, 1);
});

test("verifies question is still pending before delayed delivery (snapshot and live check)", async () => {
  const runId = "11111111-1111-4111-8111-111111111111";
  const questionEvent = {
    run_id: runId,
    seq: 2,
    event_id: "ev-q-delayed",
    attempt: 1,
    kind: "question",
    stage: "needs_you",
    summary: "Proceed?",
    payload_json: JSON.stringify({ question_id: "q-delayed" }),
    record_in_history: true,
    delivered_to_chat: false,
    created: "2026-12-17T20:01:00Z",
  };
  const appended = [];
  const woken = [];
  const acks = [];
  let turnActive = true;
  let liveStatus = "resolved";
  const adapter = {
    async inspectParent() { return { status: "ok", exists: true, archived: false, turnActive }; },
    async verifyQuestionPending() { return liveStatus; },
    async appendTimeline(agentId, item) { appended.push({ agentId, item }); },
    async wakeParent(agentId, prompt, options) { woken.push({ agentId, prompt, options }); },
    async ack(id, body) { acks.push({ id, body }); },
  };
  const seen = new Map();
  const snap = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    stage: "needs_you",
    pending_question: makePendingQuestion(runId, "q-delayed", 1, "pending"),
    events: [questionEvent],
    latest_seq: 2,
  });

  // Pass 1: deferred because parent turn is active
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen);
  assert.equal(appended.length, 0);

  // Pass 2: parent idle, stale snapshot still has pending_question, but live check says resolved -> skipped
  turnActive = false;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen);
  assert.equal(appended.length, 0);
  assert.equal(woken.length, 0);
  assert.equal(acks.length, 0);

  // Also skipped directly when snapshot shows answered or replaced question
  const answeredSnap = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    stage: "coding",
    pending_question: makePendingQuestion(runId, "q-delayed", 1, "answered"),
    events: [questionEvent],
    latest_seq: 2,
  });
  liveStatus = "pending";
  await reconcileBoundRunSnapshot(answeredSnap, "srv_test123456", adapter, new Map());
  assert.equal(appended.length, 0);

  // Missing/empty question_id, wrong run_id, or wrong attempt are rejected
  const invalidQuestions = [
    { ...questionEvent, event_id: "ev-q-empty", payload_json: JSON.stringify({ question_id: "   " }) },
    { ...questionEvent, event_id: "ev-q-missing", payload_json: "{}" },
    { ...questionEvent, event_id: "ev-q-wrong-run", run_id: "99999999-9999-4999-8999-999999999999" },
    { ...questionEvent, event_id: "ev-q-wrong-att", attempt: 2 },
  ];
  await reconcileBoundRunSnapshot(
    makeSnapshot({
      binding: { card_message_id: `order-up-run-card:${runId}` },
      stage: "needs_you",
      pending_question: makePendingQuestion(runId, "q-delayed", 1, "pending"),
      events: invalidQuestions,
      latest_seq: 5,
    }),
    "srv_test123456",
    adapter,
    new Map(),
  );
  assert.equal(appended.length, 0);
  assert.equal(woken.length, 0);
  assert.equal(acks.length, 0);

  // When still pending both in snapshot and live check after delay -> delivers once
  const seenLive = new Map();
  turnActive = true;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seenLive);
  turnActive = false;
  liveStatus = "pending";
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seenLive);
  assert.equal(appended.length, 1);
  assert.equal(appended[0].item.id, "order-up-notice:ev-q-delayed");
  assert.equal(woken.length, 1);
  assert.equal(woken[0].options.messageId, "order-up-wake:ev-q-delayed");
  assert.equal(acks.length, 1);
});

test("never treats generic 409, agent_request_key_conflict, agent_request_outcome_unknown, or missing ref.send as delivery; only positive timeline confirmation resolves uncertain outcomes", async t => {
  const runId = "11111111-1111-4111-8111-111111111111";
  const agentId = "22222222-2222-4222-8222-222222222222";
  const makeReadySnap = (cardId = `order-up-run-card:${runId}`, eventId = "ev-ready-dup") => makeSnapshot({
    binding: { card_message_id: cardId },
    stage: "ready",
    events: [{
      run_id: runId, seq: 2, event_id: eventId, attempt: 1, kind: "ready", stage: "ready",
      summary: "Ready", payload_json: "{}", record_in_history: true, delivered_to_chat: false,
      created: "2026-12-17T20:01:00Z",
    }],
    latest_seq: 2,
  });

  // 1. Generic 409 / uniqueness message / agent_request_key_conflict must NEVER falsely ack or blindly resend
  for (const err of [
    Object.assign(new Error("409 conflict: already exists"), { status: 409 }),
    Object.assign(new Error("SQLITE_CONSTRAINT_UNIQUE"), { code: "SQLITE_CONSTRAINT_UNIQUE" }),
    new Error("agent_request_key_conflict"),
  ]) {
    let clock = 1000;
    let sendCalls = 0;
    const acks = [];
    const adapter = {
      async inspectParent() { return { status: "ok", exists: true, archived: false }; },
      async appendTimeline() { sendCalls++; throw err; },
      async wakeParent() { assert.fail("must not wake after failed timeline append"); },
      async ack(_id, body) { acks.push(body); },
    };
    const seen = new Map();
    await reconcileBoundRunSnapshot(makeReadySnap(), "srv_test123456", adapter, seen, { now: () => clock });
    clock += 60_000;
    await reconcileBoundRunSnapshot(makeReadySnap(), "srv_test123456", adapter, seen, { now: () => clock });
    assert.equal(sendCalls, 1);
    assert.equal(acks.length, 0);
  }

  // 2. agent_request_outcome_unknown on wakeParent via real adapter:
  //    - rejected user_message (no turnId) or wrong prompt does NOT confirm
  //    - positive timeline confirmation (turnId + exact messageId + exact prompt) resolves & acks without resending
  let clock = 1000;
  let timelineEntries = [];
  let appendCalls = 0;
  let sendCalls = 0;
  let wakePromptSeen = "";
  const ackBodies = [];
  t.mock.method(globalThis, "fetch", async (_url, init) => {
    const body = JSON.parse(init.body);
    ackBodies.push(body);
    return new Response(JSON.stringify({ run_id: runId, delivered_count: body.delivered_event_ids?.length ?? 0 }), { status: 200 });
  });
  const paseo = {
    agents: {
      ref() {
        return {
          async refresh() { return { agent: { id: agentId, archivedAt: null, activeTurn: null } }; },
          timeline: {
            async append() { appendCalls++; return { seq: 1, epoch: "e1" }; },
            async refetch() { return { entries: timelineEntries }; },
          },
          async send(prompt) {
            sendCalls++;
            wakePromptSeen = prompt;
            throw new Error("agent_request_outcome_unknown");
          },
        };
      },
    },
  };
  const realAdapter = makePaseoReconcileAdapter(paseo, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });
  const seen = new Map();
  const snap = makeReadySnap(`order-up-run-card:${runId}`, "ev-outcome-unknown");

  // Initial attempt: timeline succeeds, wake throws agent_request_outcome_unknown -> no ack
  await reconcileBoundRunSnapshot(snap, "srv_test123456", realAdapter, seen, { now: () => clock });
  assert.equal(appendCalls, 1);
  assert.equal(sendCalls, 1);
  assert.equal(ackBodies.length, 0);

  // Retry with rejected user_message (turnId: null) and incomplete pagination (hasOlder: true without cursor) -> still unconfirmed, no resend, no ack
  timelineEntries = [{
    turnId: null,
    item: { type: "user_message", text: wakePromptSeen, clientMessageId: "order-up-wake:ev-outcome-unknown" },
  }];
  let refetchPage = () => ({ entries: timelineEntries, hasOlder: true, startCursor: null });
  const paseoWithRefetch = {
    agents: {
      ref() {
        return {
          async refresh() { return { agent: { id: agentId, archivedAt: null, activeTurn: null } }; },
          timeline: {
            async append() { appendCalls++; return { seq: 1, epoch: "e1" }; },
            async refetch() { return refetchPage(); },
          },
          async send(prompt) {
            sendCalls++;
            wakePromptSeen = prompt;
            throw new Error("agent_request_outcome_unknown");
          },
        };
      },
    },
  };
  const pagedAdapter = makePaseoReconcileAdapter(paseoWithRefetch, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });
  clock += 60_000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", pagedAdapter, seen, { now: () => clock });
  assert.equal(appendCalls, 1);
  assert.equal(sendCalls, 1);
  assert.equal(ackBodies.length, 0);

  // Retry with positive evidence (accepted turnId + exact deterministic messageId + prompt) -> acks without resending
  timelineEntries = [{
    turnId: "turn-1",
    item: { type: "user_message", text: wakePromptSeen, clientMessageId: "order-up-wake:ev-outcome-unknown" },
  }];
  refetchPage = () => ({
    projection: "canonical",
    gap: false,
    reset: false,
    staleCursor: false,
    entries: timelineEntries,
    hasOlder: false,
  });
  clock += 60_000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", pagedAdapter, seen, { now: () => clock });
  assert.equal(appendCalls, 1);
  assert.equal(sendCalls, 1);
  assert.deepEqual(ackBodies, [{ delivered_event_ids: ["ev-outcome-unknown"] }]);

  // 3. Missing ref.send on real adapter must throw and never falsely ack
  const noSendAdapter = makePaseoReconcileAdapter({
    agents: {
      ref() {
        return {
          async refresh() { return { agent: { id: agentId, archivedAt: null, activeTurn: null } }; },
          timeline: { async append() { return { seq: 1, epoch: "e1" }; } },
        };
      },
    },
  }, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });
  const prevAckCount = ackBodies.length;
  await reconcileBoundRunSnapshot(makeReadySnap(`order-up-run-card:${runId}`, "ev-no-send"), "srv_test123456", noSendAdapter, new Map());
  assert.equal(ackBodies.length, prevAckCount);
});

test("makePaseoReconcileAdapter follows pinned SDK refresh contract, requires valid matching ack receipts, and chunks >100 event acks without losing events", async t => {
  const agentId = "22222222-2222-4222-8222-222222222222";
  const runId = "11111111-1111-4111-8111-111111111111";
  let refreshFn = async () => ({ agent: { id: agentId, archivedAt: null, activeTurn: null } });
  let appendCount = 0;
  const paseo = {
    agents: {
      ref() {
        return {
          refresh: () => refreshFn(),
          timeline: { async append() { appendCount++; return { seq: appendCount, epoch: "e1" }; } },
          async send() {},
        };
      },
    },
  };
  const adapter = makePaseoReconcileAdapter(paseo, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });

  // Pinned SDK contract: top-level null = confirmed not_found; malformed / { agent: null } / thrown 404 = transient_error
  refreshFn = async () => ({ agent: { id: "other-agent-id", archivedAt: null } });
  assert.equal((await adapter.inspectParent(agentId)).status, "id_mismatch");

  refreshFn = async () => { throw new Error("fetch failed"); };
  assert.equal((await adapter.inspectParent(agentId)).status, "transient_error");

  refreshFn = async () => { throw Object.assign(new Error("unrelated 404"), { status: 404 }); };
  assert.equal((await adapter.inspectParent(agentId)).status, "transient_error");

  refreshFn = async () => ({});
  assert.equal((await adapter.inspectParent(agentId)).status, "transient_error");

  refreshFn = async () => ({ agent: null });
  assert.equal((await adapter.inspectParent(agentId)).status, "transient_error");

  refreshFn = async () => null;
  assert.equal((await adapter.inspectParent(agentId)).status, "not_found");

  // Top-level null through real adapter requires two consecutive confirmed misses before parent_unavailable
  let clock = 1000;
  const ackPosts = [];
  let ackResponse = (_body) => new Response(JSON.stringify({ run_id: runId, delivered_count: 0 }), { status: 200 });
  t.mock.method(globalThis, "fetch", async (_url, init) => {
    const body = JSON.parse(init.body);
    ackPosts.push(body);
    return ackResponse(body);
  });
  const nullSeen = new Map();
  const snap = makeSnapshot();
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, nullSeen, { now: () => clock });
  assert.equal(ackPosts.length, 0);
  clock += 1000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, nullSeen, { now: () => clock });
  assert.equal(ackPosts.length, 1);
  assert.equal(ackPosts[0].parent_unavailable, true);

  // Unrelated 404 thrown by refresh never marks parent_unavailable even across retries
  refreshFn = async () => { throw Object.assign(new Error("proxy 404"), { status: 404 }); };
  const err404Seen = new Map();
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, err404Seen, { now: () => clock });
  clock += 2000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, err404Seen, { now: () => clock });
  assert.equal(ackPosts.length, 1);

  // Strict ack receipt validation: reject 503, blank 200, {} 200, missing delivered_count, wrong run_id
  ackResponse = () => new Response(JSON.stringify({ error: "db locked" }), { status: 503 });
  await assert.rejects(() => adapter.ack(runId, { delivered_event_ids: ["e1"] }), /db locked/);

  ackResponse = () => new Response("", { status: 200 });
  await assert.rejects(() => adapter.ack(runId, { delivered_event_ids: ["e1"] }), /empty response/);

  ackResponse = () => new Response("{}", { status: 200 });
  await assert.rejects(() => adapter.ack(runId, { delivered_event_ids: ["e1"] }), /mismatched run_id/);

  ackResponse = () => new Response(JSON.stringify({ run_id: runId }), { status: 200 });
  await assert.rejects(() => adapter.ack(runId, { delivered_event_ids: ["e1"] }), /delivered_count/);

  ackResponse = () => new Response(JSON.stringify({ run_id: "wrong-run", delivered_count: 1 }), { status: 200 });
  await assert.rejects(() => adapter.ack(runId, { delivered_event_ids: ["e1"] }), /mismatched run_id/);

  // >100 delivered events: chunked at 100 so server cap never drops events; failed 2nd chunk retries ack-only without resending
  refreshFn = async () => ({ agent: { id: agentId, archivedAt: null, activeTurn: null } });
  const bigEvents = Array.from({ length: 125 }, (_, i) => ({
    run_id: runId,
    seq: i + 1,
    event_id: `ev-share-${i + 1}`,
    attempt: 1,
    kind: "share_reply",
    stage: "coding",
    summary: `Feedback ${i + 1}`,
    payload_json: "{}",
    record_in_history: true,
    delivered_to_chat: false,
    created: "2026-12-17T20:01:00Z",
  }));
  const bigSnap = makeSnapshot({ events: bigEvents, latest_seq: 125 });
  const chunkBatches = [];
  let failSecondBatch = true;
  ackResponse = (body) => {
    chunkBatches.push(body);
    if (failSecondBatch && chunkBatches.length === 2) {
      return new Response(JSON.stringify({ error: "transient ack failure" }), { status: 503 });
    }
    return new Response(JSON.stringify({ run_id: runId, delivered_count: body.delivered_event_ids?.length ?? 0 }), { status: 200 });
  };
  appendCount = 0;
  const bigSeen = new Map();
  await assert.rejects(
    reconcileBoundRunSnapshot(bigSnap, "srv_test123456", adapter, bigSeen),
    /transient ack failure/,
  );
  assert.equal(appendCount, 126); // 1 card + 125 notices
  assert.equal(chunkBatches.length, 2);
  assert.equal(chunkBatches[0].card_message_id, `order-up-run-card:${runId}`);
  assert.equal(chunkBatches[0].delivered_event_ids.length, 100);
  assert.equal(chunkBatches[1].card_message_id, undefined);
  assert.equal(chunkBatches[1].delivered_event_ids.length, 25);

  // Retry: ack-only for the remaining 25 events, ZERO additional timeline appends
  failSecondBatch = false;
  await reconcileBoundRunSnapshot(bigSnap, "srv_test123456", adapter, bigSeen);
  assert.equal(appendCount, 126);
  assert.equal(chunkBatches.length, 3);
  assert.equal(chunkBatches[2].card_message_id, undefined);
  assert.equal(chunkBatches[2].delivered_event_ids.length, 25);
  assert.equal(chunkBatches[2].delivered_event_ids[0], "ev-share-101");
  assert.equal(chunkBatches[2].delivered_event_ids[24], "ev-share-125");
});

test("disabled parent_unavailable bindings stay disabled without recovery or replay", async () => {
  const runId = "11111111-1111-4111-8111-111111111111";
  const appended = [];
  const woken = [];
  const acks = [];
  const adapter = {
    async inspectParent() {
      return { status: "ok", exists: true, archived: false, agentId: "22222222-2222-4222-8222-222222222222" };
    },
    async appendTimeline(id, item) { appended.push({ id, item }); },
    async wakeParent(id, prompt) { woken.push({ id, prompt }); },
    async ack(id, body) { acks.push({ id, body }); },
  };
  const unavailableActive = makeSnapshot({
    stage: "coding",
    binding: {
      card_message_id: `order-up-run-card:${runId}`,
      parent_unavailable: true,
      parent_unavailable_reason: "Originating conversation is deleted or inaccessible; retaining result in Order Up and Inbox.",
    },
    events: [{
      run_id: runId, seq: 2, event_id: "ev-old-notice", attempt: 1, kind: "ready", stage: "coding",
      summary: "Old notice", payload_json: "{}", record_in_history: true, delivered_to_chat: false,
      created: "2026-12-17T20:01:00Z",
    }],
  });

  await reconcileBoundRunSnapshot(unavailableActive, "srv_test123456", adapter, new Map(), { localOwner: "tee8z" });
  assert.equal(appended.length, 0);
  assert.equal(woken.length, 0);
  assert.equal(acks.length, 0);
});

test("transient send failure does not block later notices, proven-unsent recovers with same ID, and resumed PR path isolates failures", async () => {
  const runId = "11111111-1111-4111-8111-111111111111";
  let clock = 1_000;
  let failEv1 = true;
  let confirmResult = "absent";
  const appendedIds = [];
  const acks = [];
  const adapter = {
    async inspectParent() { return { status: "ok", exists: true, archived: false }; },
    async appendTimeline(_id, item) {
      appendedIds.push(item.id);
      if (item.id === "order-up-notice:ev-1" && failEv1) {
        throw new Error("transient socket reset");
      }
    },
    async confirmTimelineItem(_agentId, itemId) {
      return itemId === "order-up-notice:ev-1" ? confirmResult : "unknown";
    },
    async ack(_id, body) { acks.push(body); },
  };
  const snap = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    stage: "ready",
    events: [
      {
        run_id: runId, seq: 2, event_id: "ev-1", attempt: 1, kind: "share_reply", stage: "coding",
        summary: "First", payload_json: "{}", record_in_history: true, delivered_to_chat: false,
        created: "2026-12-17T20:01:00Z",
      },
      {
        run_id: runId, seq: 3, event_id: "ev-2", attempt: 1, kind: "ready", stage: "ready",
        summary: "Second", payload_json: "{}", record_in_history: true, delivered_to_chat: false,
        created: "2026-12-17T20:02:00Z",
      },
    ],
    latest_seq: 3,
  });
  const seen = new Map();
  const opts = { now: () => clock, backoffBaseMs: 1000, backoffMaxMs: 10_000 };

  // Pass 1: ev-1 fails transiently, but ev-2 STILL delivers and acks!
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.deepEqual(appendedIds, ["order-up-notice:ev-1", "order-up-notice:ev-2"]);
  assert.deepEqual(acks, [{ delivered_event_ids: ["ev-2"] }]);

  // Pass 2: complete scan proves ev-1 is absent -> recovers with exact same deterministic ID
  failEv1 = false;
  confirmResult = "absent";
  clock += 1_000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.deepEqual(appendedIds, ["order-up-notice:ev-1", "order-up-notice:ev-2", "order-up-notice:ev-1"]);
  assert.deepEqual(acks, [{ delivered_event_ids: ["ev-2"] }, { delivered_event_ids: ["ev-1"] }]);

  // Resumed PR path: transient failure on card does not suppress notice, and proven-unsent card recovers with same ID
  const { snapshot: resumed } = resumedDraft();
  let failCard = true;
  const resumedAppends = [];
  const resumedAcks = [];
  const resumedAdapter = {
    async inspectParent() { return { status: "ok", exists: true, archived: false, turnActive: false }; },
    async appendTimeline(_id, item) {
      resumedAppends.push(item.id);
      if (item.kind === RUN_CARD_KIND && failCard) throw new Error("transient observer error");
    },
    async confirmTimelineItem() { return "absent"; },
    async ack(_id, body) { resumedAcks.push(body.delivered_event_ids); },
  };
  const resumedSeen = new Map();
  await reconcileBoundRunSnapshot(resumed, resumed.binding.paseo_server_id, resumedAdapter, resumedSeen, opts);
  assert.equal(resumedAppends.length, 2);
  assert.deepEqual(resumedAcks, [[resumed.events[3].event_id]]);
  failCard = false;
  clock += 5_000;
  await reconcileBoundRunSnapshot(resumed, resumed.binding.paseo_server_id, resumedAdapter, resumedSeen, opts);
  assert.equal(resumedAppends.length, 3);
  assert.equal(resumedAppends[2], `order-up-follow:${resumed.events[1].event_id}`);
  assert.deepEqual(resumedAcks[1], [resumed.events[1].event_id]);
});

test("canonical timeline pagination scans beyond 50 entries with cursor guards and rejects incomplete scans or rejected wakes", async () => {
  const agentId = "22222222-2222-4222-8222-222222222222";
  const makeEntry = (seq, item = { type: "plugin", id: `other-${seq}`, kind: RUN_NOTICE_KIND }, turnId = "t1") => ({
    seq,
    turnId,
    item,
  });

  // 1. Finds deterministic item on page 3 (>120 entries back) -> "confirmed"
  let pagesByCursor = new Map();
  const makeAdapter = (refetchImpl) => makePaseoReconcileAdapter({
    agents: {
      ref() {
        return {
          async refresh() { return { agent: { id: agentId, archivedAt: null, activeTurn: null } }; },
          timeline: {
            async append() { return { seq: 1, epoch: "ep1" }; },
            refetch: refetchImpl,
          },
          async send() {},
        };
      },
    },
  }, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });

  const page3Item = { type: "plugin", id: "order-up-notice:deep-ev", kind: RUN_NOTICE_KIND };
  const canonicalMeta = { projection: "canonical", gap: false, reset: false, staleCursor: false };
  pagesByCursor.set("tail", {
    ...canonicalMeta,
    epoch: "ep1",
    hasOlder: true,
    startCursor: { seq: 121, epoch: "ep1" },
    entries: Array.from({ length: 60 }, (_, i) => makeEntry(180 - i)),
  });
  pagesByCursor.set(121, {
    ...canonicalMeta,
    epoch: "ep1",
    hasOlder: true,
    startCursor: { seq: 61, epoch: "ep1" },
    entries: Array.from({ length: 60 }, (_, i) => makeEntry(120 - i)),
  });
  pagesByCursor.set(61, {
    ...canonicalMeta,
    epoch: "ep1",
    hasOlder: false,
    startCursor: { seq: 1, epoch: "ep1" },
    entries: [makeEntry(10, page3Item)],
  });
  const observedProjections = [];
  const deepAdapter = makeAdapter(async (opts) => {
    observedProjections.push(opts.projection);
    return opts.direction === "tail" ? pagesByCursor.get("tail") : pagesByCursor.get(opts.cursor.seq);
  });
  assert.equal(await deepAdapter.confirmTimelineItem(agentId, "order-up-notice:deep-ev", RUN_NOTICE_KIND), "confirmed");
  assert.equal(await deepAdapter.confirmTimelineItem(agentId, "order-up-notice:missing-ev", RUN_NOTICE_KIND), "absent");
  assert.ok(observedProjections.length >= 6 && observedProjections.every((p) => p === "canonical"));

  // 2. Cursor guard: non-advancing cursor -> "unknown" (cannot prove absence)
  const stuckAdapter = makeAdapter(async (opts) =>
    opts.direction === "tail"
      ? { ...canonicalMeta, epoch: "ep1", hasOlder: true, startCursor: { seq: 50, epoch: "ep1" }, entries: [] }
      : { ...canonicalMeta, epoch: "ep1", hasOlder: false, startCursor: { seq: 50, epoch: "ep1" }, entries: [] },
  );
  assert.equal(await stuckAdapter.confirmTimelineItem(agentId, "order-up-notice:missing", RUN_NOTICE_KIND), "unknown");

  // 3. Cursor guard: epoch change -> "unknown"
  const epochChangeAdapter = makeAdapter(async (opts) =>
    opts.direction === "tail"
      ? { ...canonicalMeta, epoch: "ep1", hasOlder: true, startCursor: { seq: 50, epoch: "ep1" }, entries: [] }
      : { ...canonicalMeta, epoch: "ep2", hasOlder: false, startCursor: { seq: 10, epoch: "ep2" }, entries: [] },
  );
  assert.equal(await epochChangeAdapter.confirmTimelineItem(agentId, "order-up-notice:missing", RUN_NOTICE_KIND), "unknown");

  // 4. Bounded page limit exceeded while hasOlder stays true -> "unknown" (incomplete scan cannot prove absence)
  let seqCursor = 10_000;
  let calls = 0;
  const boundedAdapter = makeAdapter(async () => {
    calls++;
    seqCursor -= 60;
    return { ...canonicalMeta, epoch: "ep1", hasOlder: true, startCursor: { seq: seqCursor, epoch: "ep1" }, entries: [] };
  });
  assert.equal(await boundedAdapter.confirmTimelineItem(agentId, "order-up-notice:missing", RUN_NOTICE_KIND), "unknown");
  assert.equal(calls, TIMELINE_SCAN_MAX_PAGES);

  // 5. Rejected/queued wake (matching ID, empty/null turnId) returns "unknown" (never "absent" or "confirmed")
  const wakeAdapter = makeAdapter(async () => ({
    ...canonicalMeta,
    epoch: "ep1",
    hasOlder: false,
    entries: [
      { turnId: "", item: { type: "user_message", text: "hello", clientMessageId: "order-up-wake:w1" } },
      { turnId: null, item: { type: "user_message", text: "hello", clientMessageId: "order-up-wake:w1" } },
    ],
  }));
  assert.equal(await wakeAdapter.confirmWakeMessage(agentId, "order-up-wake:w1", "hello"), "unknown");
});

test("rejects missing, blank, or foreign event run_id before any state change, send, or ack for all kinds", async () => {
  const runId = "11111111-1111-4111-8111-111111111111";
  const appended = [];
  const woken = [];
  const acks = [];
  const adapter = {
    async inspectParent() { return { status: "ok", exists: true, archived: false }; },
    async appendTimeline(id, item) { appended.push({ id, item }); },
    async wakeParent(id, prompt) { woken.push({ id, prompt }); },
    async ack(id, body) { acks.push({ id, body }); },
  };
  const snap = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    stage: "ready",
    events: [
      { run_id: "", seq: 100, event_id: "ev-blank", attempt: 1, kind: "progress", stage: "coding", summary: "s", payload_json: "{}", record_in_history: false, delivered_to_chat: false, created: "2026-12-17T20:01:00Z" },
      { run_id: "   ", seq: 101, event_id: "ev-space", attempt: 1, kind: "ready", stage: "ready", summary: "s", payload_json: "{}", record_in_history: true, delivered_to_chat: false, created: "2026-12-17T20:01:00Z" },
      { run_id: "99999999-9999-4999-8999-999999999999", seq: 102, event_id: "ev-foreign", attempt: 1, kind: "share_reply", stage: "ready", summary: "s", payload_json: "{}", record_in_history: true, delivered_to_chat: false, created: "2026-12-17T20:01:00Z" },
      { seq: 103, event_id: "ev-missing", attempt: 1, kind: "ready", stage: "ready", summary: "s", payload_json: "{}", record_in_history: true, delivered_to_chat: false, created: "2026-12-17T20:01:00Z" },
    ],
    latest_seq: 103,
  });
  const seen = new Map();
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen);
  assert.equal(appended.length, 0);
  assert.equal(woken.length, 0);
  assert.equal(acks.length, 0);
  assert.equal(seen.get(runId).maxSeq, 0);
  assert.equal(seen.get(runId).ids.size, 0);

  // isQuestionStillPending requires exact event run_id
  const qSnap = makeSnapshot({ pending_question: makePendingQuestion(runId, "q1", 1, "pending") });
  assert.equal(isQuestionStillPending(qSnap, 1, "q1", runId), true);
  assert.equal(isQuestionStillPending(qSnap, 1, "q1", ""), false);
  assert.equal(isQuestionStillPending(qSnap, 1, "q1", "99999999-9999-4999-8999-999999999999"), false);
});

test("rechecks delayed questions immediately before wake after confirmed uncertain append so resolved questions never wake", async () => {
  const runId = "11111111-1111-4111-8111-111111111111";
  let clock = 1_000;
  let verifyCalls = 0;
  let liveState = "pending";
  const woken = [];
  const adapter = {
    async inspectParent() { return { status: "ok", exists: true, archived: false }; },
    async appendTimeline() { throw new Error("agent_request_outcome_unknown"); },
    async confirmTimelineItem() { return "confirmed"; },
    async verifyQuestionPending() { verifyCalls++; return liveState; },
    async wakeParent(id, prompt) { woken.push({ id, prompt }); },
    async ack() {},
  };
  const snap = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    stage: "needs_you",
    pending_question: makePendingQuestion(runId, "q-uncertain", 1, "pending"),
    events: [{
      run_id: runId, seq: 2, event_id: "ev-q-uncertain", attempt: 1, kind: "question", stage: "needs_you",
      summary: "Confirm?", payload_json: JSON.stringify({ question_id: "q-uncertain" }),
      record_in_history: true, delivered_to_chat: false, created: "2026-12-17T20:01:00Z",
    }],
    latest_seq: 2,
  });
  const seen = new Map();
  const opts = { now: () => clock, backoffBaseMs: 1000, backoffMaxMs: 10_000 };

  // Pass 1: appendTimeline throws agent_request_outcome_unknown -> deferred
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(woken.length, 0);

  // Pass 2: timeline scan confirms append succeeded, but question is now resolved -> NO wake!
  liveState = "resolved";
  clock += 1_000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(verifyCalls, 1);
  assert.equal(woken.length, 0);
});

test("ack requires safe integer delivered_count in [0, batchSize] and card-only must be zero", async t => {
  const runId = "11111111-1111-4111-8111-111111111111";
  const adapter = makePaseoReconcileAdapter({ agents: { ref() { return {}; } } }, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });
  let receiptBody = "";
  t.mock.method(globalThis, "fetch", async () => new Response(receiptBody, { status: 200 }));

  // Card-only ack must return delivered_count === 0
  receiptBody = JSON.stringify({ run_id: runId, delivered_count: 1 });
  await assert.rejects(() => adapter.ack(runId, { card_message_id: `order-up-run-card:${runId}` }), /delivered_count/);
  receiptBody = JSON.stringify({ run_id: runId, delivered_count: 0 });
  await adapter.ack(runId, { card_message_id: `order-up-run-card:${runId}` });

  // Batch of 2 events rejects 3, -1, 1.5, and unsafe integers; accepts 0..2
  for (const bad of [3, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    receiptBody = JSON.stringify({ run_id: runId, delivered_count: bad });
    await assert.rejects(() => adapter.ack(runId, { delivered_event_ids: ["e1", "e2"] }), /delivered_count/);
  }
  receiptBody = JSON.stringify({ run_id: runId, delivered_count: 2 });
  await adapter.ack(runId, { delivered_event_ids: ["e1", "e2"] });
});

test("createThreadReconciler uses fresh controller identity (no cache/env fallback) and schedules coalesced bounded retries on an idle SSE stream", async t => {
  const runId = "11111111-1111-4111-8111-111111111111";
  const agentId = "22222222-2222-4222-8222-222222222222";
  const snap = makeSnapshot({
    stage: "ready",
    events: [{
      run_id: runId, seq: 2, event_id: "ev-idle-retry", attempt: 1, kind: "ready", stage: "ready",
      summary: "Ready", payload_json: "{}", record_in_history: true, delivered_to_chat: false,
      created: "2026-12-17T20:01:00Z",
    }],
    latest_seq: 2,
  });

  // Scenario: SSE delivers 1 frame then stays connected & idle (no further writes).
  // Poll 1 fails closed on mismatched kitchen server (even though ORDER_UP_OWNER env is set).
  // Poll 2 has valid kitchen identity, appends card+notice+wake, but ack fails 503.
  // Poll 3 (scheduled automatically on idle stream!) retries ack-only and succeeds without duplicating sends.
  let kitchenStage = 0;
  let ackAttempts = 0;
  let appendCount = 0;
  let wakeCount = 0;
  let deliveredOnServer = false;
  let sseController;

  t.mock.method(globalThis, "fetch", async (url, init) => {
    const path = new URL(url).pathname;
    if (path === "/api/v1/paseo/threads/events") {
      const stream = new ReadableStream({
        start(controller) {
          sseController = controller;
          const payload = JSON.stringify({ runs: [snap] });
          controller.enqueue(new TextEncoder().encode(`event: thread_runs\ndata: ${payload}\n\n`));
          // Stream remains open and idle with zero further writes!
        },
      });
      return new Response(stream, { status: 200, headers: { "content-type": "text/event-stream" } });
    }
    if (path === "/api/v1/kitchen") {
      kitchenStage++;
      if (kitchenStage === 1) {
        // Mismatched server -> must fail closed despite ORDER_UP_OWNER env!
        return Response.json({ owner: "tee8z", paseo_server_id: "srv_wrong" });
      }
      return Response.json({ owner: "tee8z", paseo_server_id: "srv_test123456" });
    }
    if (path === "/api/v1/paseo/threads/runs") {
      const currentSnap = deliveredOnServer
        ? {
            ...snap,
            binding: { ...snap.binding, card_message_id: `order-up-run-card:${runId}` },
            events: snap.events.map((e) => ({ ...e, delivered_to_chat: true })),
          }
        : snap;
      return Response.json({ runs: [currentSnap] });
    }
    if (path === `/api/v1/paseo/threads/runs/${runId}/ack`) {
      ackAttempts++;
      if (ackAttempts === 1) {
        return new Response(JSON.stringify({ error: "ack transient" }), { status: 503 });
      }
      deliveredOnServer = true;
      const body = JSON.parse(init.body);
      return Response.json({ run_id: runId, delivered_count: body.delivered_event_ids?.length ?? 0 });
    }
    return new Response("not found", { status: 404 });
  });

  const paseo = {
    hosts: { async list() { return { self: { serverId: "srv_test123456" } }; } },
    agents: {
      ref() {
        return {
          async refresh() { return { agent: { id: agentId, archivedAt: null, activeTurn: null } }; },
          timeline: {
            async append() { appendCount++; return { seq: appendCount, epoch: "ep1" }; },
            async refetch() { return { epoch: "ep1", hasOlder: false, entries: [] }; },
          },
          async send() { wakeCount++; },
        };
      },
    },
  };

  const reconciler = createThreadReconciler(
    {
      ORDER_UP_SERVER_API: "http://127.0.0.1:1",
      ORDER_UP_OWNER: "tee8z", // must NOT be used as fallback when kitchen mismatches
      PASEO_SERVER_ID: "srv_test123456",
    },
    { backoffBaseMs: 25, backoffMaxMs: 100 },
  );
  t.after(() => {
    reconciler.close();
    try { sseController?.close(); } catch {}
  });
  reconciler.attach(paseo);

  // Wait for idle-stream scheduled retries to complete without any further SSE writes
  const deadline = Date.now() + 2_000;
  while (!deliveredOnServer && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 20));
  }
  assert.equal(deliveredOnServer, true, "reconciler must recover deferred work and failed ack on an idle SSE stream");
  assert.equal(appendCount, 2, "must not duplicate card or notice when retrying failed ack");
  assert.equal(wakeCount, 1, "must not duplicate wake when retrying failed ack");
  assert.equal(ackAttempts, 2, "failed ack retried once and succeeded");

  // Stopping reconciler clears any scheduled retry timer
  reconciler.close();
  const callsAfterStop = kitchenStage;
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(kitchenStage, callsAfterStop);
});

test("deterministic timers: overdue nextAttemptAt never defeats failure backoff on failed poll, malformed poll, failed identity, disappeared run, or resolved question", async t => {
  const runId = "11111111-1111-4111-8111-111111111111";
  const agentId = "22222222-2222-4222-8222-222222222222";
  let clock = 10_000;
  const scheduled = [];
  let nextHandle = 1;
  let activeTimer = null;
  const setTimer = (fn, ms) => {
    const h = nextHandle++;
    scheduled.push(ms);
    activeTimer = { h, fn, ms };
    return h;
  };
  const clearTimer = (h) => {
    if (activeTimer?.h === h) activeTimer = null;
  };

  let runsMode = "pending_question";
  let kitchenOk = true;
  let refreshFails = true;
  const questionSnap = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    stage: "needs_you",
    pending_question: makePendingQuestion(runId, "q-timer", 1, "pending"),
    events: [{
      run_id: runId, seq: 2, event_id: "ev-q-timer", attempt: 1, kind: "question", stage: "needs_you",
      summary: "Proceed?", payload_json: JSON.stringify({ question_id: "q-timer" }),
      record_in_history: true, delivered_to_chat: false, created: "2026-12-17T20:01:00Z",
    }],
    latest_seq: 2,
  });

  t.mock.method(globalThis, "fetch", async (url) => {
    const path = new URL(url).pathname;
    if (path === "/api/v1/paseo/threads/events") {
      // Keep SSE stream open and idle without emitting frames
      return new Response(new ReadableStream({ start() {} }), { status: 200 });
    }
    if (path === "/api/v1/kitchen") {
      if (!kitchenOk) return new Response("unavailable", { status: 503 });
      return Response.json({ owner: "tee8z", paseo_server_id: "srv_test123456" });
    }
    if (path === "/api/v1/paseo/threads/runs") {
      if (runsMode === "503") return new Response("server error", { status: 503 });
      if (runsMode === "malformed") return Response.json({ not_runs: true });
      if (runsMode === "empty") return Response.json({ runs: [] });
      if (runsMode === "resolved") {
        return Response.json({ runs: [{ ...questionSnap, pending_question: null }] });
      }
      return Response.json({ runs: [questionSnap] });
    }
    return new Response("not found", { status: 404 });
  });

  const paseo = {
    hosts: { async list() { return { self: { serverId: "srv_test123456" } }; } },
    agents: {
      ref() {
        return {
          async refresh() {
            if (refreshFails) throw new Error("transient lookup");
            return { agent: { id: agentId, archivedAt: null, activeTurn: null } };
          },
          timeline: { async append() { return { seq: 1, epoch: "ep1" }; } },
          async send() {},
        };
      },
    },
  };

  const reconciler = createThreadReconciler(
    { ORDER_UP_SERVER_API: "http://127.0.0.1:1", PASEO_SERVER_ID: "srv_test123456" },
    { now: () => clock, backoffBaseMs: 30, backoffMaxMs: 500, setTimer, clearTimer },
  );
  t.after(() => reconciler.close());
  reconciler.attach(paseo);

  // Seed a deferred run (sets nextAttemptAt = 10_030)
  await reconciler.reconcileNow();
  assert.deepEqual(scheduled, [30]);

  // Advance clock past nextAttemptAt so it is OVERDUE (clock = 10_500 > 10_030)
  clock = 10_500;
  const fireActiveTimer = async () => {
    assert.ok(activeTimer !== null, "expected a scheduled retry timer");
    const tmr = activeTimer;
    activeTimer = null;
    clock += tmr.ms;
    tmr.fn();
    // Allow async pollOnce microtasks to settle
    await new Promise((r) => setTimeout(r, 10));
  };

  // 1. Failed poll (503) & malformed poll must apply positive exponential backoff (30, 60), NEVER 0ms
  runsMode = "503";
  await fireActiveTimer();
  assert.equal(scheduled.at(-1), 30);

  runsMode = "malformed";
  await fireActiveTimer();
  assert.equal(scheduled.at(-1), 60);

  // 2. Failed identity must apply positive exponential backoff (120), NEVER 0ms
  runsMode = "pending_question";
  kitchenOk = false;
  await fireActiveTimer();
  assert.equal(scheduled.at(-1), 120);

  // 3. Disappeared run retires its stale overdue deadline -> NO retry timer scheduled!
  kitchenOk = true;
  runsMode = "empty";
  await fireActiveTimer();
  assert.equal(activeTimer, null, "disappeared run must retire stale deadline without scheduling a retry");

  // 4. Re-seed deferred question, make overdue, then resolve question -> retires stale deadline, NO retry timer!
  runsMode = "pending_question";
  await reconciler.reconcileNow();
  assert.ok(activeTimer !== null);
  clock += 500;
  runsMode = "resolved";
  await fireActiveTimer();
  assert.equal(activeTimer, null, "resolved question must retire stale deadline without scheduling a retry");
  assert.ok(scheduled.every((ms) => ms >= 30), "no zero-delay or sub-base failure spin loop");
});

test("projected/gap/reset/staleCursor scans and rejected/queued/unidentified/outcome-unknown wakes never trigger a second send or false ack", async t => {
  const runId = "11111111-1111-4111-8111-111111111111";
  const agentId = "22222222-2222-4222-8222-222222222222";
  const canonical = { projection: "canonical", epoch: "ep1", gap: false, reset: false, staleCursor: false, hasOlder: false };

  // Independent scan checks for non-canonical, gap, reset, staleCursor, rejected, queued, and unidentified wakes
  const makeProbeAdapter = (page) => makePaseoReconcileAdapter({
    agents: {
      ref() {
        return {
          async refresh() { return { agent: { id: agentId, archivedAt: null, activeTurn: null } }; },
          timeline: { async append() { return { seq: 1, epoch: "ep1" }; }, async refetch() { return page; } },
          async send() {},
        };
      },
    },
  }, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });

  assert.equal(await makeProbeAdapter({ ...canonical, projection: "projected", entries: [] }).confirmTimelineItem(agentId, "order-up-notice:e1", RUN_NOTICE_KIND), "unknown");
  assert.equal(await makeProbeAdapter({ ...canonical, gap: true, entries: [] }).confirmTimelineItem(agentId, "order-up-notice:e1", RUN_NOTICE_KIND), "unknown");
  assert.equal(await makeProbeAdapter({ ...canonical, reset: true, entries: [] }).confirmTimelineItem(agentId, "order-up-notice:e1", RUN_NOTICE_KIND), "unknown");
  assert.equal(await makeProbeAdapter({ ...canonical, staleCursor: true, entries: [] }).confirmTimelineItem(agentId, "order-up-notice:e1", RUN_NOTICE_KIND), "unknown");

  // Unidentified wake (matching prompt, no clientMessageId/messageId) -> "unknown"
  assert.equal(
    await makeProbeAdapter({
      ...canonical,
      entries: [{ turnId: "t1", item: { type: "user_message", text: "exact prompt" } }],
    }).confirmWakeMessage(agentId, "order-up-wake:e1", "exact prompt"),
    "unknown",
  );

  // End-to-end: rejected wake on projected page with gap/staleCursor, AND clean canonical miss after wake error,
  // must NEVER trigger a second ref.send or false ack until positive acceptance arrives!
  let clock = 1_000;
  let sendCount = 0;
  let wakePromptSeen = "";
  let pageToReturn = {
    projection: "projected",
    epoch: "ep1",
    gap: true,
    reset: false,
    staleCursor: true,
    hasOlder: false,
    entries: [],
  };
  const acks = [];
  t.mock.method(globalThis, "fetch", async (_url, init) => {
    const body = JSON.parse(init.body);
    acks.push(body);
    return Response.json({ run_id: runId, delivered_count: body.delivered_event_ids?.length ?? 0 });
  });
  const adapter = makePaseoReconcileAdapter({
    agents: {
      ref() {
        return {
          async refresh() { return { agent: { id: agentId, archivedAt: null, activeTurn: null } }; },
          timeline: {
            async append() { return { seq: 1, epoch: "ep1" }; },
            async refetch() { return pageToReturn; },
          },
          async send(prompt) {
            sendCount++;
            wakePromptSeen = prompt;
            throw new Error("agent_request_outcome_unknown");
          },
        };
      },
    },
  }, { ORDER_UP_SERVER_API: "http://127.0.0.1:1" });
  const snap = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    stage: "ready",
    events: [{
      run_id: runId, seq: 2, event_id: "ev-wake-hold", attempt: 1, kind: "ready", stage: "ready",
      summary: "Ready", payload_json: "{}", record_in_history: true, delivered_to_chat: false,
      created: "2026-12-17T20:01:00Z",
    }],
    latest_seq: 2,
  });
  const seen = new Map();
  const opts = { now: () => clock, backoffBaseMs: 1000, backoffMaxMs: 10_000 };

  // Initial send throws agent_request_outcome_unknown
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(sendCount, 1);
  assert.equal(acks.length, 0);

  // Retry 1: rejected wake (no turnId) on projected page with gap & staleCursor -> NO second send, NO ack
  pageToReturn = {
    projection: "projected", epoch: "ep1", gap: true, reset: false, staleCursor: true, hasOlder: false,
    entries: [{ turnId: null, item: { type: "user_message", text: wakePromptSeen, clientMessageId: "order-up-wake:ev-wake-hold" } }],
  };
  clock += 10_000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(sendCount, 1);
  assert.equal(acks.length, 0);

  // Retry 2: clean canonical scan miss (empty entries) -> scan miss alone cannot disprove in-flight wake -> NO second send, NO ack
  pageToReturn = { ...canonical, entries: [] };
  clock += 10_000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(sendCount, 1);
  assert.equal(acks.length, 0);

  // Retry 3: positive acceptance (canonical + non-empty turnId + exact messageId + exact prompt) -> acks without resending!
  pageToReturn = {
    ...canonical,
    entries: [{ turnId: "turn-accepted", item: { type: "user_message", text: wakePromptSeen, clientMessageId: "order-up-wake:ev-wake-hold" } }],
  };
  clock += 10_000;
  await reconcileBoundRunSnapshot(snap, "srv_test123456", adapter, seen, opts);
  assert.equal(sendCount, 1);
  assert.deepEqual(acks, [{ delivered_event_ids: ["ev-wake-hold"] }]);
});

test("out-of-order seq 2 deferral and seq 3 delivery preserve watermark so late seq 1 delivers, seq 2 recovers, and seq 3 is never duplicated (including progress events)", async () => {
  const runId = "11111111-1111-4111-8111-111111111111";
  let clock = 1_000;
  let failSeq2 = true;
  const appended = [];
  const acks = [];
  const adapter = {
    async inspectParent() { return { status: "ok", exists: true, archived: false }; },
    async appendTimeline(_id, item) {
      appended.push(item.id);
      if (item.id === "order-up-notice:ev-2" && failSeq2) {
        throw new Error("transient failure on seq 2");
      }
    },
    async confirmTimelineItem(_id, itemId) {
      return itemId === "order-up-notice:ev-2" ? "absent" : "unknown";
    },
    async ack(_id, body) { acks.push(body.delivered_event_ids); },
  };
  const ev = (seq, kind, history = true) => ({
    run_id: runId, seq, event_id: `ev-${seq}`, attempt: 1, kind, stage: "coding",
    summary: `Event ${seq}`, payload_json: "{}", record_in_history: history, delivered_to_chat: false,
    created: "2026-12-17T20:01:00Z",
  });
  const seen = new Map();
  const opts = { now: () => clock, backoffBaseMs: 1000, backoffMaxMs: 10_000 };

  // Pass 1: seq 2 fails transiently, seq 3 succeeds, seq 4 is a progress event.
  // maxSeq must NOT jump to 3 or 4 while seq 2 is unresolved!
  const snap1 = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    events: [ev(2, "ready"), ev(3, "ready"), ev(4, "progress", false)],
    latest_seq: 4,
  });
  await reconcileBoundRunSnapshot(snap1, "srv_test123456", adapter, seen, opts);
  assert.deepEqual(appended, ["order-up-notice:ev-2", "order-up-notice:ev-3"]);
  assert.deepEqual(acks, [["ev-3"]]);
  assert.equal(seen.get(runId).maxSeq, 0);

  // Pass 2: late seq 1 arrives, seq 2 recovers, seq 3 is NOT duplicated, progress seq 4 still present.
  failSeq2 = false;
  clock += 1_000;
  const snap2 = makeSnapshot({
    binding: { card_message_id: `order-up-run-card:${runId}` },
    events: [ev(1, "ready"), ev(2, "ready"), ev(3, "ready"), ev(4, "progress", false)],
    latest_seq: 4,
  });
  await reconcileBoundRunSnapshot(snap2, "srv_test123456", adapter, seen, opts);
  assert.deepEqual(appended, [
    "order-up-notice:ev-2",
    "order-up-notice:ev-3",
    "order-up-notice:ev-1",
    "order-up-notice:ev-2",
  ]);
  assert.deepEqual(acks, [["ev-3"], ["ev-1", "ev-2"]]);
  assert.equal(seen.get(runId).maxSeq, 4);

  // Pass 3: replay snap2 -> zero duplicates
  await reconcileBoundRunSnapshot(snap2, "srv_test123456", adapter, seen, opts);
  assert.equal(appended.length, 4);
  assert.equal(acks.length, 2);
});

async function expediterFixture(t) {
  const { registerExpediter } = await import("../server/expediter.ts");
  const handlers = {};
  registerExpediter({
    handle(contract, fn) {
      handlers[contract.name] = fn;
    },
  });
  const live = makeSnapshot({ stage: "needs_you" });
  const runId = live.run_id;
  live.pending_question = makePendingQuestion(runId, "decision");
  const home = mkdtempSync(join(tmpdir(), "expediter-"));
  const env = { ...process.env };
  Object.assign(process.env, {
    PASEO_SERVER_ID: live.binding.paseo_server_id,
    ORDER_UP_HOSTED_CHAT_REPLIES: "1",
    HOME: home,
  });
  t.after(() => {
    for (const key of ["PASEO_SERVER_ID", "ORDER_UP_HOSTED_CHAT_REPLIES", "HOME"]) {
      if (env[key] === undefined) delete process.env[key];
      else process.env[key] = env[key];
    }
    rmSync(home, { recursive: true, force: true });
  });
  const kitchen = { owner: live.binding.owner, paseo_server_id: live.binding.paseo_server_id };
  const legacy = { entry: null };
  const sent = [];
  const agent = { id: live.binding.conversation_agent_id, status: "idle" };
  const paseo = {
    agents: {
      ref: (id) => ({
        async refresh() {
          return { agent };
        },
        async send(message, opts) {
          sent.push({ id, message, opts });
        },
      }),
    },
  };
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(init.method ?? "GET", "GET");
    if (url.endsWith("/kitchen")) return Response.json(kitchen);
    if (legacy.entry && url.endsWith("/workstreams"))
      return Response.json({
        pending: false,
        observed: live.updated,
        projects: [],
        unfiled: [],
        needsYou: [legacy.entry],
        needsYouCount: 1,
      });
    if (url.includes("/runs/" + runId + "?after_seq="))
      return legacy.entry ? new Response(null, { status: 404 }) : Response.json(live);
    throw new Error("Unexpected endpoint");
  });
  const call = (name, input = {}) => handlers["order-up.expediter." + name]({ runId, ...input }, { paseo });
  return { call, live, kitchen, paseo, agent, sent, legacy };
}

test("Expediter binds hosted answers to the current owner, daemon, thread, question and attempt", async (t) => {
  const { call, live, kitchen, agent, sent } = await expediterFixture(t);
  const slide = await call("question");
  assert.equal(slide.mode, "chat");
  assert.equal(slide.direct, null);
  const answer = { revision: slide.revision, answer: "Only the two tracked issues." };
  for (const [obj, key, value] of [
    [kitchen, "owner", "someone-else"],
    [kitchen, "paseo_server_id", "other"],
    [live.binding, "conversation_agent_id", "other"],
    [live, "attempt", 2],
    [live.pending_question, "question_id", "new"],
    [live.pending_question, "prompt", "Different?"],
    [live, "stage", "coding"],
    [live.binding, "parent_unavailable", true],
  ]) {
    const saved = obj[key];
    obj[key] = value;
    assert.equal(await call("answer", answer), "stale", key);
    obj[key] = saved;
  }
  live.pending_question.decision_kind = "release";
  const protectedSlide = await call("question");
  assert.equal(protectedSlide.mode, "inspect");
  assert.equal(await call("answer", { ...answer, revision: protectedSlide.revision }), "stale");
  delete live.pending_question.decision_kind;
  agent.status = "running";
  assert.equal(await call("answer", answer), "busy");
  agent.status = "idle";
  assert.deepEqual(sent, []);
  assert.equal(await call("answer", answer), "sent");
  assert.equal(sent.length, 1);
  assert.equal(sent[0].id, agent.id);
  assert.deepEqual(JSON.parse(sent[0].message.split("\n").at(-1)), {
    arguments: [live.run_id],
    body: { attempt: 1, question_id: "decision", answer: answer.answer, reply_id: slide.revision },
  });
  assert.equal(await call("answer", answer), "busy");
  assert.equal(sent.length, 1);
  process.env.ORDER_UP_HOSTED_CHAT_REPLIES = "0";
  const direct = await call("question");
  assert.equal(direct.direct.questionId, "decision");
  assert.equal(await call("answer", answer), "stale");
});

test("Expediter coalesces model requests, scrubs input and output and never sends advice itself", async (t) => {
  const { call, live, paseo, sent } = await expediterFixture(t);
  const calls = [],
    archived = [];
  live.pending_question.prompt = "Which fixture in /home/private/example should we use?";
  paseo.workspaces = {
    create: async () => ({
      agents: {
        create: async (request) => ({
          async run(input) {
            calls.push({ request, input });
            return {
              status: "idle",
              lastMessage: JSON.stringify({ answer: "Synthetic", reason: "Avoid /tmp/sensitive", alternatives:["Local", "Staging", "Extra"] }),
            };
          },
          async archive() {
            archived.push(true);
          },
        }),
      },
    }),
  };
  const { revision } = await call("question");
  const results = await Promise.all([call("advice", { revision }), call("advice", { revision })]);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].request.config.options.sandbox_mode, "read-only");
  assert.doesNotMatch(calls[0].input, /private/);
  assert.equal(archived.length, 1);
  assert.equal(results[0].answer, "Synthetic");
  assert.deepEqual(results[0].alternatives,["Local","Staging"]);
  assert.doesNotMatch(results[0].reason, /sensitive/);
  assert.deepEqual(results[0], results[1]);
  live.pending_question.question_id = "next";
  assert.equal(await call("advice", { revision }), null);
  assert.deepEqual(sent, []);
});

test("Expediter shows only the current owner's unbound questions and never invents a reply target", async (t) => {
  const { call, live, kitchen, sent, legacy } = await expediterFixture(t);
  legacy.entry = {
    runId: live.run_id,
    key: "unbound",
    issueRef: "DEMO-42",
    owner: kitchen.owner,
    stage: "needs_you",
    action: "decide",
    title: "Legacy",
    reason: "Which platform?",
  };
  const slide = await call("question");
  assert.equal(slide.prompt, "Which platform?");
  assert.equal(slide.mode, "inspect");
  assert.equal(slide.conversation, null);
  assert.equal(slide.direct, null);
  assert.equal(await call("advice", { revision: slide.revision }), null);
  assert.equal(await call("answer", { revision: slide.revision, answer: "Mobile" }), "stale");
  legacy.entry.action = "retry";
  assert.equal(await call("question"), null);
  legacy.entry.action = "decide";
  legacy.entry.owner = "someone-else";
  assert.equal(await call("question"), null);
  assert.deepEqual(sent, []);
});
