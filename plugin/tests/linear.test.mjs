import assert from "node:assert/strict";
import test from "node:test";
import { kitchenRpc, result } from "../shared/contracts.ts";

test("the first Linear team can be the inbox default and accept new tasks", () => {
  const snapshot = {
    projects: [{id: 0, name: "Development", identifier: "DEV"}],
    inbox: {default_project_id: 0},
  };
  const parsed = result.parse(snapshot);
  const create = {action: "create", project: "DEV", project_id: parsed.inbox.default_project_id, title: "Task", description: ""};
  assert.equal(kitchenRpc.input.parse(create).project_id, 0);
  assert.equal(kitchenRpc.input.safeParse({...create, project_id: -1}).success, false);
  assert.equal(result.safeParse({inbox: {default_project_id: -1}}).success, false);
});

test("task updates accept named workflows and still require positive issue IDs", () => {
  const update = {action: "update", issue_id: 42, seq: 123, status: "In review"};
  assert.deepEqual(kitchenRpc.input.parse(update), update);
  for (const status of ["active", "todo", "done"]) {
    assert.equal(kitchenRpc.input.parse({...update, status}).status, status);
  }
  assert.equal(kitchenRpc.input.safeParse({...update, status: "  "}).success, false);
  assert.equal(kitchenRpc.input.safeParse({...update, issue_id: 0}).success, false);
});

test("issue details accept Linear UUIDs and numeric Lific comment IDs", () => {
  const comments = [1, "c28ff870-0391-4762-90b2-191da5e95198"].map(id => ({
    id, content: "Note", created_at: "2026-12-01T00:00:00Z",
  }));
  assert.deepEqual(result.parse({comments}).comments, comments);
});
