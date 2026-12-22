import assert from "node:assert/strict";
import test from "node:test";
import { currentRuns } from "../client/inbox-view.ts";
import { currentChat, currentRunChat, inboxStatus, ownerInbox } from "../client/owner-inbox.ts";

const wait = { id: 13, owner_wait: true, can_clear: true, state: "holding", paseo_decision: true,
  paseo_agent_id: "decision", decision_question: "Keep the old layout?", note: "" };
const issue = { id: 18, identifier: "APP-18", status: "active", needs_owner: true,
  waits: [wait], title: "Layout", assignees: [] };
const run = { id: "worker", stage: "needs_you", summary: wait.decision_question,
  identifier: issue.identifier, issue_id: issue.id, agent_id: "coder", title: issue.title,
  attempt: 1, created: "2026-12-01T10:00:00Z" };

test("one waiting question with a delivered chat and current run survives replay", () => {
  const latest = { ...run, attempt: 2, id: "retry", created: "2026-12-02T10:00:00Z" };
  for (const input of [[run, latest], [latest, run]]) {
    const { current, earlier } = currentRuns(input);
    const view = ownerInbox([{ ...issue, waits: [wait, wait] }], current);
    assert.equal(view.count, 1);
    assert.equal(view.cards[0].run.id, "retry");
    assert.equal(currentChat(issue, view.cards[0]), "decision");
    assert.deepEqual(view.runs, []);
    assert.equal(earlier.get(issue.identifier)[0].id, "worker");
  }
});

test("two distinct questions stay separate and ambiguous or unrelated runs keep their controls", () => {
  const other = { ...wait, id: 14, decision_question: "Change spacing?", paseo_agent_id: "other" };
  const multiple = { ...issue, waits: [wait, other] };
  const view = ownerInbox([multiple], [run]);
  assert.equal(view.count, 2);
  assert.deepEqual(view.cards.map(c => currentChat(multiple, c)), ["decision", "other"]);
  for (const patch of [{ summary: "Something else?" }, { issue_id: 99 }, { stage_id: "test" },
    { feedback_parent: "prior" }, { stage: "failed" }, { stage: "ready" }]) {
    assert.equal(ownerInbox([issue], [{ ...run, ...patch }]).count, 2);
  }
  assert.equal(ownerInbox([{ ...issue, waits: [wait, { ...other, decision_question: run.summary }] }], [run]).count, 3);
});

test("refresh refuses replaced, resolved and undelivered questions even if the task title matches", () => {
  const card = ownerInbox([issue], []).cards[0];
  for (const patch of [{ state: "cleared" }, { id: 15 }, { decision_question: "Edited" },
    { paseo_decision_closed: true }, { paseo_agent_id: null }, { paseo_agent_id: "other" }]) {
    assert.equal(currentChat({ ...issue, waits: [{ ...wait, ...patch }] }, card), undefined);
  }
  assert.equal(currentChat(undefined, card), undefined);
  assert.equal(currentChat({ ...issue, needs_owner: false }, card), undefined);
  assert.equal(ownerInbox([{ ...issue, waits: [{ ...wait, paseo_decision_closed: true }] }], []).count, 0);
  assert.equal(ownerInbox([{ ...issue, status: "done" }], []).count, 0);
});

test("standalone, unassigned and older snapshots do not need a hosted chat", () => {
  const legacy = { ...issue, needs_owner: undefined, needs_human: true, waits: [] };
  assert.equal(ownerInbox([legacy], []).count, 1);
  assert.equal(ownerInbox([{ ...legacy, assignees: [{ username: "someone" }] }], []).count, 0);
  assert.equal(ownerInbox([], [run]).count, 1);
  const plain = { id: 11, owner_wait: true, state: "holding", note: "Check layout" };
  const view = ownerInbox([{ ...issue, waits: [plain, { ...wait, owner_wait: false }] }], []);
  assert.deepEqual(view.cards.map(c => c.wait), [plain]);
  assert.equal(inboxStatus(0, false), "Status unavailable");
  assert.equal(inboxStatus(2, false), "2 last seen");
  assert.equal(inboxStatus(0, true), "All clear");
});

test("mixed-owner legacy details cannot supply a shortcut through either entry point", () => {
  const legacy = { ...wait, owner_wait: undefined, can_clear: false, paseo_agent_id: "foreign" };
  const mixed = { ...issue, waits: [legacy, { ...wait, id: 14 }] };
  assert.deepEqual(ownerInbox([mixed], []).cards.map(row => row.wait?.id), [14]);
  assert.equal(currentChat(mixed, { issue: mixed, wait: legacy }), undefined);
  const forged = { ...legacy, owner_wait: true };
  assert.equal(currentChat({ ...issue, waits: [forged] }, { issue, wait: forged }), undefined);
  assert.equal(currentChat({ ...issue, waits: [legacy] }, { issue, wait }), undefined);
});

test("a hosted question opens only its current bound conversation on this host", () => {
  const question = { question_id: "q1", server_id: "host", conversation_agent_id: "origin",
    worker_agent_id: "coder", created: "2026-12-01T10:03:00Z" };
  const hosted = { ...run, inbox_question: question };
  assert.equal(ownerInbox([issue], [hosted]).count, 2);
  assert.equal(currentRunChat(hosted, hosted, "host"), "origin");
  assert.equal(currentRunChat(hosted, hosted, "other"), undefined);
  assert.equal(currentRunChat(hosted, undefined, "host"), undefined);
  for (const patch of [{ id: "new" }, { attempt: 2 }, { stage: "done" }, { inbox_question: undefined }]) {
    assert.equal(currentRunChat(hosted, { ...hosted, ...patch }, "host"), undefined);
  }
  for (const patch of [{ question_id: "q2" }, { conversation_agent_id: "unrelated" },
    { worker_agent_id: "replacement" }, { server_id: "other" }]) {
    assert.equal(currentRunChat(hosted, { ...hosted, inbox_question: { ...question, ...patch } }, "host"), undefined);
  }
});
