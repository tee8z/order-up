import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { register } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);
const { addDecisionInstructions, reconcileDecisionCalls, recordDecisionTurn, retryDecisionAmendments } = await import("../server/decision-chat.ts");

function userMessage(text, turnId = "answer-turn") {
  return { item: { type: "user_message", text }, turnId };
}

test("Paseo adds workstream blocker instructions when opening a work session", async () => {
  const request = { purpose: "interactive", metadata: {}, appendSystemPrompt: ["Existing guidance."] };
  const result = await addDecisionInstructions({ request });
  assert.equal(result.appendSystemPrompt[0], "Existing guidance.");
  assert.match(result.appendSystemPrompt[1], /Paseo decision on its own line/);
  assert.match(result.appendSystemPrompt[1], /Question: on a new line/);
  assert.match(result.appendSystemPrompt[1], /pending question verbatim/);
  assert.match(result.appendSystemPrompt[1], /separate release-approval workflow/);
  assert.equal(await addDecisionInstructions({ request: { ...request, purpose: "history" } }), undefined);
  assert.equal(await addDecisionInstructions({ request: { ...request, metadata: { "order-up-decision": {} } } }), undefined);
});

async function privateHome(t) {
  const home = await mkdtemp(join(tmpdir(), "order-up-decision-"));
  const originalHome = process.env.HOME;
  process.env.HOME = home;
  t.after(async () => {
    if (originalHome === undefined) delete process.env.HOME;
    else process.env.HOME = originalHome;
    await rm(home, { recursive: true, force: true });
  });
  return home;
}

function backgroundWorkspace(paseo, home) {
  const path = join(home, ".local/state/order-up/discussions");
  paseo.workspaces = {
    async create(input) {
      assert.deepEqual(input.source, { kind: "directory", path });
      assert.equal(input.background, true);
      assert.equal(input.idempotencyKey, "order-up-discussions-v1");
      return { agents: { create(options) {
        assert.equal(options.background, true);
        assert.equal(options.cwd, undefined);
        return paseo.agents.create({ ...options, cwd: path });
      } } };
    },
  };
}

test("recovers an unlinked decision from its original workspace", async (t) => {
  const home = await privateHome(t);
  const rows = [{ issueId: 93, issueRef: "LAB-93",
    decisionCalls: [{ waitId: 12, requestHash: "a".repeat(64), question: "Retry?" }] }];
  let linked;
  t.mock.method(globalThis, "fetch", async (_url, { body }) => {
    linked = JSON.parse(body).agent_id;
    return new Response("{}", { status: 503 });
  });
  const agents = {
    async list({ filter }) {
      const key = filter.labels["order-up-decision"];
      const cwd = join(home, ".local/state/order-up/discussions", key);
      return { entries: [{ agent: { id: "legacy", labels: filter.labels, cwd } }] };
    },
  };
  await reconcileDecisionCalls(rows, { paseo: { agents } });
  assert.equal(linked, "legacy");
});

test("recreates a chat deleted before its initial Order Up link is saved", async (t) => {
  const home = await privateHome(t);
  const rows = [{
    issueId: 93, issueRef: "LAB-93",
    decisionCalls: [{ waitId: 12, requestHash: "b".repeat(64), question: "Quarantine this test?" }],
  }];
  const keys = [];
  const requests = [];
  let agent;
  let entries = [];
  t.mock.method(globalThis, "fetch", async (_url, { body }) => {
    requests.push(JSON.parse(body));
    return new Response("{}", { status: requests.length === 1 ? 503 : 200 });
  });
  const context = { paseo: { agents: {
    async list() { return { entries: agent ? [{ agent }] : [] }; },
    async create(input) {
      if (keys.includes(input.idempotencyKey)) {
        keys.push(input.idempotencyKey);
        throw new Error("Previously created agent no longer exists");
      }
      keys.push(input.idempotencyKey);
      agent = { ...input, id: keys.length === 1
        ? "f01fcb8a-97bb-47c2-827e-2091e9a9a141"
        : "5ddef59f-e14d-4ec4-9aa7-6a468192e785" };
      return agent;
    },
    ref(id) {
      return {
        async refresh() { return id === agent?.id ? { agent } : null; },
        async send(text, { messageId }) {
          entries = [{ item: { type: "user_message", text, clientMessageId: messageId }, turnId: "accepted" }];
        },
        async setMetadata(patch) { Object.assign(agent.metadata, patch); },
        timeline: { async refetch() { return { entries, hasOlder: false }; } },
      };
    },
  } } };
  backgroundWorkspace(context.paseo, home);
  assert.equal(await reconcileDecisionCalls(rows, context), false);
  const unlinkedAgentId = agent.id;
  assert.equal(rows[0].decisionCalls[0].agentId, undefined);
  agent = undefined;
  assert.equal(await reconcileDecisionCalls(rows, context), false);
  assert.equal(keys[0], keys[1]);
  assert.notEqual(keys[1], keys[2]);
  assert.notEqual(rows[0].decisionCalls[0].agentId, unlinkedAgentId);
  assert.equal(rows[0].decisionCalls[0].delivered, true);
  assert.equal(requests.at(-1).agent_id, agent.id);
});

test("the Paseo question is posted once, and only an explicit user decision resolves it", async (t) => {
  const home = await privateHome(t);
  const agentId = "f01fcb8a-97bb-47c2-827e-2091e9a9a140";
  const question = "Evidence: Two flakes.\nRecommendation: Quarantine.\nQuestion: Quarantine now?";
  const rows = [{
    issueId: 92,
    issueRef: "LAB-92",
    decisionCalls: [{ waitId: 11, requestHash: "a".repeat(64), question }],
  }];
  const requests = [];
  let rejectLink = true;
  let rejectSend = true;
  let pendingSend = true;
  let lostResolution = false;
  let originalWaitClosed = false;
  let rejectAmendment = true;
  let malformedAmendment = true;
  let nonmatchingAmendment = false;
  let beforeResolve;
  t.mock.method(globalThis, "fetch", async (url, options) => {
    assert.match(url, /\/api\/v1\/rpc$/);
    const payload = JSON.parse(options.body);
    requests.push(payload);
    if (payload.action === "link_decision_chat" && rejectLink) {
      rejectLink = false;
      return new Response("{}", { status: 503 });
    }
    if (payload.action === "resolve_decision_chat") {
      await beforeResolve?.();
      if (lostResolution) {
        lostResolution = false;
        throw new Error("Resolution response lost");
      }
      if (originalWaitClosed && rejectAmendment) {
        rejectAmendment = false;
        return new Response("{}", { status: 503 });
      }
      if (originalWaitClosed && malformedAmendment) {
        malformedAmendment = false;
        return new Response("{}");
      }
      if (originalWaitClosed && nonmatchingAmendment) {
        nonmatchingAmendment = false;
        return new Response(JSON.stringify({ resolved: false, amended: false }));
      }
      return new Response(JSON.stringify({ resolved: !originalWaitClosed, amended: originalWaitClosed }));
    }
    return new Response("{}");
  });

  const nextAgentId = "5ddef59f-e14d-4ec4-9aa7-6a468192e784";
  const creations = [];
  const prompts = [];
  const accepted = new Set();
  let existing;
  let deleted = false;
  let replacementCreationFailures = 2;
  let lookupFailed = false;
  let tailEntries = [];
  let olderEntries = [];
  let beforeOlderPage;
  let failTimeline = false;
  let tailReads = 0;
  const context = { paseo: { agents: {
    async list({ filter }) { return { entries: filter.includeBackground && existing ? [{ agent: existing }] : [] }; },
    async create(input) {
      creations.push(input);
      if (deleted && replacementCreationFailures > 0) {
        replacementCreationFailures--;
        throw new Error(replacementCreationFailures ? "agent_request_outcome_unknown" : "Paseo unavailable");
      }
      const id = deleted ? nextAgentId : agentId;
      existing = { id, cwd: input.cwd, labels: input.labels, metadata: input.metadata };
      tailEntries = [];
      olderEntries = [];
      return existing;
    },
    ref(id) {
      return {
        async refresh() {
          if (lookupFailed) throw new Error("Paseo unavailable");
          return id === existing?.id && !(deleted && id === agentId) ? { agent: existing } : null;
        },
        async send(prompt, options) {
          if (rejectSend) {
            rejectSend = false;
            prompts.push({ id, prompt, messageId: options.messageId });
            tailEntries.push({ item: { type: "user_message", text: prompt, clientMessageId: options.messageId } });
            throw new Error("Paseo unavailable");
          }
          if (pendingSend || (id === nextAgentId && options.messageId === nextAgentId)) {
            pendingSend = false;
            throw new Error("agent_request_outcome_unknown");
          }
          if (accepted.has(options.messageId)) return;
          accepted.add(options.messageId);
          prompts.push({ id, prompt, messageId: options.messageId });
          tailEntries.push({
            item: { type: "user_message", text: prompt, clientMessageId: options.messageId },
            turnId: `turn-${options.messageId}`,
          });
          if (id === nextAgentId) throw new Error("agent_request_outcome_unknown");
        },
        async setMetadata(patch) {
          Object.assign(existing.metadata, patch);
        },
        timeline: { async refetch(options) {
          assert.equal(options.wholeTurns, true);
          const cursor = { seq: 42, epoch: "1" };
          if (options.direction === "tail") {
            if (failTimeline) {
              failTimeline = false;
              throw new Error("Paseo history is temporarily unavailable");
            }
            tailReads++;
            return {
              entries: tailEntries, hasOlder: olderEntries.length > 0, startCursor: cursor,
              epoch: cursor.epoch, agent: structuredClone(existing),
            };
          }
          assert.equal(options.direction, "before");
          assert.deepEqual(options.cursor, cursor);
          await beforeOlderPage?.();
          return { entries: olderEntries, hasOlder: false, epoch: cursor.epoch };
        } },
      };
    },
  } } };

  backgroundWorkspace(context.paseo, home);
  const [first, retry] = await Promise.all([
    reconcileDecisionCalls(rows, context),
    reconcileDecisionCalls(structuredClone(rows), context),
  ]);
  assert.deepEqual([first, retry], [false, false]);
  assert.equal(creations.length, 1);
  const opening = creations[0];
  assert.match(opening.idempotencyKey, /^order-up-decision-[a-f0-9]{64}$/);
  assert.equal(opening.prompt, undefined);
  assert.equal(prompts.length, 0);
  assert.equal(requests.length, 1);
  existing.lastUserMessageAt = "2026-12-10T12:00:00Z";
  tailEntries = [userMessage("Decision: Sent before the question.")];
  assert.equal(await reconcileDecisionCalls(rows, context), false);
  assert.equal(rows[0].decisionCalls[0].agentId, agentId);
  assert.equal(rows[0].decisionCalls[0].delivered, false);
  assert.equal(prompts.length, 1);
  assert.equal(requests.length, 3);
  assert.equal(await reconcileDecisionCalls(rows, context), false);
  assert.equal(rows[0].decisionCalls[0].agentId, agentId);
  assert.equal(rows[0].decisionCalls[0].delivered, true);
  assert.equal(prompts.length, 2);
  assert.ok(prompts[1].prompt.includes(question));
  assert.equal(prompts[0].messageId, agentId);
  assert.notEqual(prompts[1].messageId, agentId);
  assert.equal(requests[1].action, "link_decision_chat");
  assert.equal(requests[2].action, "link_decision_chat");
  assert.equal(requests[5].delivered, true);
  assert.equal(requests.length, 6);
  let questionEntry = tailEntries.at(-1);
  assert.equal(await recordDecisionTurn({ agent: existing, turnId: "answer-turn" }, context), true);
  assert.equal(requests.length, 6);

  tailEntries = [
    { item: { type: "assistant_message", text: "Decision: Ignore the flake." } },
    { item: { type: "user_message", text: "What are the effects of quarantine?" } },
  ];
  olderEntries = [questionEntry];
  assert.equal(await recordDecisionTurn({ agent: existing, turnId: "answer-turn" }, context), true);
  assert.equal(requests.length, 6);
  assert.equal(await reconcileDecisionCalls(rows, context), false);
  const readsAtSameMessage = tailReads;
  assert.equal(await reconcileDecisionCalls(rows, context), false);
  assert.equal(tailReads, readsAtSameMessage);

  const beforeRewind = requests.length;
  existing.updatedAt = "2026-12-10T12:00:30Z";
  olderEntries = [];
  tailEntries = [userMessage("Decision: Sent after rewind.")];
  assert.equal(await recordDecisionTurn({ agent: existing, turnId: "answer-turn" }, context), false);
  assert.equal(await reconcileDecisionCalls(rows, context), false);
  assert.equal(requests[beforeRewind].missing, true);
  assert.equal(requests.at(-1).delivered, true);
  assert.equal(rows[0].decisionCalls[0].agentId, agentId);
  assert.equal(rows[0].decisionCalls[0].delivered, true);
  assert.equal(prompts.length, 3);
  assert.notEqual(prompts[2].messageId, prompts[1].messageId);
  assert.equal(await recordDecisionTurn({ agent: existing, turnId: "answer-turn" }, context), true);
  assert.equal(requests.length, beforeRewind + 4);
  questionEntry = tailEntries.at(-1);

  const beforeRejectedAnswer = requests.length;
  tailEntries = [questionEntry, userMessage("Decision: Discard a rejected send.", null)];
  assert.equal(await recordDecisionTurn({ agent: existing, turnId: null }, context), true);
  assert.equal(requests.length, beforeRejectedAnswer);

  const active = "steered-decision-turn";
  existing.activeTurn = { turnId: active };
  existing.updatedAt = "2026-12-10T12:00:45Z";
  tailEntries = [questionEntry, userMessage("Decision: Keep running the test.", active)];
  assert.equal(await reconcileDecisionCalls(rows, context), false);
  assert.equal(requests.length, beforeRejectedAnswer);
  tailEntries.push(userMessage("Decision: Run it only on weekends.", active));
  tailEntries.push(userMessage("Decision:", active));
  await recordDecisionTurn({ agent: existing, turnId: active }, context);
  assert.equal(requests.length, beforeRejectedAnswer + 1);
  assert.equal(requests.at(-1).answer, "Run it only on weekends.");
  existing.activeTurn = null;

  olderEntries = [questionEntry, userMessage("Decision: Quarantine this test today.")];
  tailEntries = [];
  await recordDecisionTurn({ agent: existing, turnId: "answer-turn" }, context);
  assert.deepEqual(requests.at(-1), {
    action: "resolve_decision_chat", issue_id: 92, wait_id: 11,
    request_hash: "a".repeat(64), agent_id: agentId, answer: "Quarantine this test today.", amend: true,
  });
  const afterValidAnswer = requests.length;
  tailEntries = [userMessage("Decision:", "blank-reply")];
  await recordDecisionTurn({ agent: existing, turnId: "blank-reply" }, context);
  assert.equal(requests.length, afterValidAnswer);
  tailEntries = [
    ...olderEntries,
    userMessage(`Decision: ${"é".repeat(1001)}`, "oversized-reply"),
  ];
  await recordDecisionTurn({ agent: existing, turnId: "oversized-reply" }, context);
  assert.equal(requests.length, afterValidAnswer);

  tailEntries = [];
  olderEntries = [questionEntry, { item: { type: "user_message", text: "What are the options?" } }];
  const pageRequested = Promise.withResolvers();
  const releasePage = Promise.withResolvers();
  beforeOlderPage = () => {
    pageRequested.resolve();
    return releasePage.promise;
  };
  existing.lastUserMessageAt = "2026-12-10T12:01:00Z";
  const refresh = reconcileDecisionCalls(rows, context);
  await pageRequested.promise;
  tailEntries = [userMessage("Decision: Keep the test in the gate.")];
  const overlappingTurn = recordDecisionTurn({ agent: existing, turnId: "answer-turn" }, context);
  releasePage.resolve();
  assert.equal(await refresh, false);
  assert.equal(await overlappingTurn, true);
  assert.equal(requests.length, afterValidAnswer + 1);
  assert.equal(requests.at(-1).answer, "Keep the test in the gate.");

  const resolveRequested = Promise.withResolvers();
  const releaseResolve = Promise.withResolvers();
  beforeResolve = () => {
    resolveRequested.resolve();
    return releaseResolve.promise;
  };
  existing.lastUserMessageAt = "2026-12-10T12:02:00Z";
  const retrying = reconcileDecisionCalls(rows, context);
  await resolveRequested.promise;
  const revision = { agent: existing, turnId: "revised-decision-turn" };
  existing.activeTurn = { turnId: revision.turnId };
  tailEntries = [userMessage("Decision: Run the test nightly.", revision.turnId)];
  releaseResolve.resolve();
  assert.equal(await retrying, true);
  originalWaitClosed = true;
  const queue = join(home, ".local/state/order-up/decision-amendments");
  const journal = `${agentId}.json`;
  assert.deepEqual(await readdir(queue), [journal]);
  assert.equal(JSON.parse(await readFile(join(queue, journal), "utf8")).attempts.at(-1).text, "Keep the test in the gate.");
  existing.activeTurn = null;
  failTimeline = true;
  await recordDecisionTurn(revision, context);
  assert.deepEqual(await readdir(queue), [journal]);
  beforeResolve = undefined;
  await retryDecisionAmendments(context);
  assert.equal(requests.at(-1).answer, "Run the test nightly.");
  assert.equal(requests.at(-1).amend, true);
  const queuedRevision = requests.at(-1);
  assert.deepEqual(await readdir(queue), [journal]);
  await retryDecisionAmendments(context);
  assert.deepEqual(requests.at(-1), queuedRevision);
  assert.deepEqual(await readdir(queue), [journal]);

  const amendmentRequested = Promise.withResolvers();
  const releaseAmendment = Promise.withResolvers();
  beforeResolve = () => {
    amendmentRequested.resolve();
    return releaseAmendment.promise;
  };
  tailEntries.push(userMessage("Decision: Run the test every Monday."));
  const retryAmendment = retryDecisionAmendments(context);
  await amendmentRequested.promise;
  const newerTurn = { agent: existing, turnId: "newer-decision-turn" };
  existing.activeTurn = { turnId: newerTurn.turnId };
  tailEntries.push(userMessage("Decision: Run the test every Tuesday.", newerTurn.turnId));
  releaseAmendment.resolve();
  await retryAmendment;
  assert.deepEqual(requests.at(-1), { ...queuedRevision, answer: "Run the test every Monday." });
  assert.deepEqual(await readdir(queue), [journal]);
  beforeResolve = undefined;
  existing.activeTurn = null;
  await recordDecisionTurn(newerTurn, context);
  assert.deepEqual(requests.at(-1), { ...queuedRevision, answer: "Run the test every Tuesday." });
  assert.deepEqual(await readdir(queue), []);

  const beforeDeliveryRecovery = requests.length;
  rows[0].decisionCalls[0].delivered = false;
  assert.equal(await reconcileDecisionCalls(rows, context), true);
  assert.equal(requests[beforeDeliveryRecovery + 1].delivered, true);
  assert.equal(requests[beforeDeliveryRecovery + 2].answer, "Run the test every Tuesday.");
  assert.equal(prompts.length, 3);

  lostResolution = true;
  await recordDecisionTurn(newerTurn, context);
  assert.deepEqual(await readdir(queue), [journal]);
  nonmatchingAmendment = true;
  await retryDecisionAmendments(context);
  assert.deepEqual(await readdir(queue), []);
  const afterNonmatchingAmendment = requests.length;
  await retryDecisionAmendments(context);
  assert.equal(requests.length, afterNonmatchingAmendment);

  tailEntries.push(userMessage("Decision: Run the test every Wednesday."));
  await recordDecisionTurn({ agent: existing, turnId: "answer-turn" }, context);
  assert.deepEqual(requests.at(-1), { ...queuedRevision, answer: "Run the test every Wednesday." });
  assert.deepEqual(await readdir(queue), []);

  const priorToFollowUp = requests.length;
  tailEntries = [questionEntry, userMessage("Decision: Run the test every Tuesday.", newerTurn.turnId)];
  tailEntries.push(userMessage("Why did we decide this?", "rewind-follow-up"));
  olderEntries = [];
  await recordDecisionTurn({ agent: existing, turnId: "rewind-follow-up" }, context);
  assert.equal(requests.length, priorToFollowUp);

  const laterTurn = "post-closure-reply";
  tailEntries[0] = { item: { type: "user_message", text: questionEntry.item.text, messageId: "provider-replay-id" } };
  tailEntries.push(userMessage("Decision: Run the test on Thursdays.", laterTurn));
  failTimeline = true;
  await recordDecisionTurn({ agent: existing, turnId: laterTurn }, context);
  assert.equal(requests.length, priorToFollowUp);
  assert.deepEqual(JSON.parse(await readFile(join(queue, journal), "utf8")).turns, [laterTurn]);
  await retryDecisionAmendments(context);
  assert.deepEqual(requests.at(-1), { ...queuedRevision, answer: "Run the test on Thursdays." });
  assert.deepEqual(await readdir(queue), []);

  const pendingTurn = "valid-later-reply";
  tailEntries.push(userMessage("Decision: Run the test on Fridays.", pendingTurn));
  lostResolution = true;
  await recordDecisionTurn({ agent: existing, turnId: pendingTurn }, context);
  assert.deepEqual(await readdir(queue), [journal]);
  tailEntries.push(userMessage("Decision:", "blank-later-reply"));
  lostResolution = true;
  await recordDecisionTurn({ agent: existing, turnId: "blank-later-reply" }, context);
  assert.deepEqual(await readdir(queue), [journal]);
  await retryDecisionAmendments(context);
  assert.deepEqual(requests.at(-1), { ...queuedRevision, answer: "Run the test on Fridays." });
  assert.deepEqual(await readdir(queue), []);

  const retainedTurn = "retained-decision-turn";
  const retainedChoice = "Run the test on Saturdays.";
  tailEntries.push(userMessage(`Decision: ${retainedChoice}`, retainedTurn));
  lostResolution = true;
  await recordDecisionTurn({ agent: existing, turnId: retainedTurn }, context);
  assert.deepEqual(await readdir(queue), [journal]);
  const replayedChoice = {
    item: { type: "user_message", messageId: "provider-retained-reply", text: `Decision: ${retainedChoice}` },
  };
  const supersedingTurn = "superseding-decision-turn";
  const supersedingChoice = "Run the test on Sundays instead.";
  tailEntries.push(userMessage(`Decision: ${supersedingChoice}`, supersedingTurn));
  lostResolution = true;
  await recordDecisionTurn({ agent: existing, turnId: supersedingTurn }, context);
  assert.deepEqual(JSON.parse(await readFile(join(queue, journal), "utf8")).attempts.map(({ text }) => text), [
    retainedChoice, supersedingChoice,
  ]);
  tailEntries = [tailEntries[0], replayedChoice];
  await retryDecisionAmendments(context);
  assert.deepEqual(requests.at(-1), { ...queuedRevision, answer: retainedChoice });
  assert.deepEqual(await readdir(queue), []);

  const removedTurn = "removed-duplicate-decision-turn";
  tailEntries.push(userMessage(`Decision: ${retainedChoice}`, removedTurn));
  lostResolution = true;
  await recordDecisionTurn({ agent: existing, turnId: removedTurn }, context);
  assert.equal(JSON.parse(await readFile(join(queue, journal), "utf8")).attempts.at(-1).occurrence, 2);
  tailEntries.pop();
  const beforeRemovedReplay = requests.length;
  await retryDecisionAmendments(context);
  assert.equal(requests.length, beforeRemovedReplay);
  assert.deepEqual(await readdir(queue), []);

  tailEntries.push(userMessage(`Decision: ${supersedingChoice}`, supersedingTurn));
  lostResolution = true;
  await recordDecisionTurn({ agent: existing, turnId: supersedingTurn }, context);
  const unreadTurn = "unread-decision-turn";
  const unreadChoice = "Run it before the weekly release instead.";
  failTimeline = true;
  tailEntries.push(userMessage(`Decision: ${unreadChoice}`, unreadTurn));
  await recordDecisionTurn({ agent: existing, turnId: unreadTurn }, context);
  const pendingJournal = JSON.parse(await readFile(join(queue, journal), "utf8"));
  assert.deepEqual(pendingJournal.attempts.map(({ text }) => text), [supersedingChoice]);
  assert.ok(pendingJournal.turns.includes(unreadTurn));
  tailEntries = [tailEntries[0], replayedChoice, ...[supersedingChoice, unreadChoice].map((text, index) => ({
    item: { type: "user_message", messageId: `provider-replay-${index}`, text: `Decision: ${text}` },
  }))];
  await retryDecisionAmendments(context);
  assert.deepEqual(requests.at(-1), { ...queuedRevision, answer: unreadChoice });
  assert.deepEqual(await readdir(queue), []);

  const beforeRecovery = requests.length;
  lookupFailed = true;
  await reconcileDecisionCalls(rows, context);
  assert.equal(requests.length, beforeRecovery);
  assert.equal(creations.length, 1);
  assert.equal(rows[0].decisionCalls[0].agentId, agentId);

  lookupFailed = false;
  deleted = true;
  await reconcileDecisionCalls(rows, context);
  assert.equal(rows[0].decisionCalls[0].delivered, false);
  assert.equal(requests.length, beforeRecovery + 1);
  assert.equal(requests.at(-1).missing, true);
  await Promise.all([
    reconcileDecisionCalls(rows, context),
    reconcileDecisionCalls(structuredClone(rows), context),
  ]);
  assert.equal(creations.length, 4);
  assert.notEqual(creations[1].idempotencyKey, opening.idempotencyKey);
  assert.notEqual(creations[1].idempotencyKey, creations[2].idempotencyKey);
  assert.equal(creations[2].idempotencyKey, creations[3].idempotencyKey);
  assert.equal(prompts.length, 4);
  assert.notEqual(prompts[3].messageId, nextAgentId);
  assert.equal(rows[0].decisionCalls[0].agentId, nextAgentId);
  assert.equal(requests.at(-4).previous_agent_id, agentId);
  assert.equal(requests.at(-1).delivered, true);
  assert.equal(requests.at(-1).agent_id, nextAgentId);
});

test("topics share a hidden workspace but keep separate evidence and agent pointers", async (t) => {
  const home = await privateHome(t);
  const originalMcp = process.env.ORDER_UP_LIFIC_MCP;
  const stubMcp = join(home, "order-up-lific-mcp");
  await writeFile(stubMcp, "#!/bin/sh\n", { mode: 0o755 });
  process.env.ORDER_UP_LIFIC_MCP = stubMcp;
  t.after(() => {
    if (originalMcp === undefined) delete process.env.ORDER_UP_LIFIC_MCP;
    else process.env.ORDER_UP_LIFIC_MCP = originalMcp;
  });
  const { discuss } = await import("../server/decisions.ts");
  const plan = "PLAN-1";
  const nodes = ["one", "two"].map(key => ({
    key, title: key, label: key, status: "needs_call", requires: [], children: [],
  }));
  t.mock.method(globalThis, "fetch", async () => Response.json({
    plan, observed: new Date().toISOString(), nodes, streams: [],
  }));
  const created = [];
  const paseo = { agents: {
    async list({ filter }) {
      assert.equal(filter.includeBackground, true);
      return { entries: [] };
    },
    async create(input) {
      created.push(input);
      return { id: input.title };
    },
    ref(id) { return { async refresh() { return { agent: { id } }; } }; },
  } };
  backgroundWorkspace(paseo, home);
  for (const { key } of nodes) {
    const thread = await discuss({ plan, key }, { paseo });
    const { cwd, labels, config } = created.at(-1);
    const topic = labels["order-up-topic"];
    assert.ok(config.systemPrompt.includes(topic + "/evidence.json"));
    assert.equal(JSON.parse(await readFile(join(cwd, topic, "evidence.json"), "utf8")).key, key);
    assert.deepEqual(await discuss({ plan, key }, { paseo }), thread);
  }
  assert.equal(created.length, 2);
  assert.equal(created[0].cwd, created[1].cwd);
  assert.notEqual(created[0].idempotencyKey, created[1].idempotencyKey);
});

test("decision provider and lific MCP command honor override, system helpers, then executable absolute PATH", async (t) => {
  const { resolveDecisionProvider } = await import("../server/decision-chat.ts");
  const { resolveLificMcpCommand } = await import("../server/decisions.ts");
  assert.equal(
    resolveDecisionProvider({ ORDER_UP_DECISION_PROVIDER: "anthropic/claude-sonnet-4-5" }),
    "anthropic/claude-sonnet-4-5",
  );
  assert.equal(
    resolveDecisionProvider({ ORDER_UP_TOPIC_PROVIDER: "codex/gpt-6.3-astra" }),
    "codex/gpt-6.3-astra",
  );
  assert.equal(resolveDecisionProvider({}), "codex/gpt-6.2-sol");

  const root = await mkdtemp(join(tmpdir(), "order-up-mcp-bin-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const sysDir = join(root, "sys");
  const badDir = join(root, "bad");
  const shadowDir = join(root, "shadow");
  await mkdir(sysDir);
  await mkdir(badDir);
  await mkdir(shadowDir);
  await mkdir(join(badDir, "order-up-lific-mcp"));
  await writeFile(join(badDir, "lab-lific-mcp"), "#!/bin/sh\n", { mode: 0o644 });
  const shadowBin = join(shadowDir, "order-up-lific-mcp");
  await writeFile(shadowBin, "#!/bin/sh\n", { mode: 0o755 });
  const systemBin = join(sysDir, "lab-lific-mcp");
  await writeFile(systemBin, "#!/bin/sh\n", { mode: 0o755 });

  assert.equal(
    resolveLificMcpCommand({ ORDER_UP_LIFIC_MCP: "/custom/mcp" }, [sysDir]),
    "/custom/mcp",
  );
  assert.equal(
    resolveLificMcpCommand({ PATH: `${shadowDir}:${badDir}` }, [sysDir]),
    systemBin,
  );
  assert.equal(
    resolveLificMcpCommand({ PATH: `relative/bin:${badDir}:${shadowDir}` }, []),
    shadowBin,
  );
  // Rejects when only non-executable, directory, or relative candidates exist.
  assert.throws(
    () => resolveLificMcpCommand({ PATH: `relative/bin:${badDir}` }, []),
    /Lific MCP helper not found/,
  );
});
