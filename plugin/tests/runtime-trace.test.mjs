import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { register } from "node:module";

register("./ts-resolve.mjs", import.meta.url);

const {
  orderUpThreadRunRuntimeTrace,
  runRuntimeTraceSchema,
  runtimeTraceSummarySchema,
} = await import("../shared/paseo-threads.ts");
const { registerPaseoThreads } = await import("../server/paseo-threads.ts");
const {
  buildTraceAgentPrompt,
  buildTraceProofKey,
  collectChangedPaths,
  filterTraceRecords,
  formatDurationUs,
  formatRuntimeChangeLine,
  runtimeChangeTone,
  spanHasError,
  traceRecordMatchesProof,
} = await import("../client/runtime-trace.ts");

const samplePayload = {
  round_id: 7,
  run_id: "run-123",
  attempt: 1,
  head: "a".repeat(40),
  outcome: "pass",
  started: "2026-12-28T20:00:00+00:00",
  finished: "2026-12-28T20:00:12+00:00",
  trace_diff: {
    summary: {
      test: "land_queue::fixes_bug",
      before_traces: 1,
      after_traces: 1,
      first_divergence: {
        path: "land.verify",
        before: "verifier.phase (error)",
        after: "verifier.phase ×1",
      },
      resolved_errors: 1,
      new_errors: 0,
      moved_errors: 0,
      change_count: 2,
      hidden_by_folding: 0,
      headline: "1 error resolved · first divergence under land.verify",
      top_changes: [
        "- error  land.verify > verifier.phase: 1 -> 0 gone from crates/a.rs:14",
        "~ faster land.verify: 12.0ms -> 2.0ms per call",
      ],
    },
    diff: {
      before_traces: 1,
      after_traces: 1,
      first_divergence: {
        path: "land.verify",
        before: "verifier.phase (error)",
        after: "verifier.phase ×1",
      },
      changes: [
        {
          kind: "errors",
          path: "land.verify > verifier.phase",
          before: 1,
          after: 0,
          new_sites: [],
          gone_sites: ["crates/a.rs:14"],
        },
        {
          kind: "duration",
          path: "land.verify",
          before_mean_us: 12000,
          after_mean_us: 2000,
        },
      ],
      hidden_by_folding: 0,
    },
    before: [
      {
        v: 1,
        root: {
          name: "land.verify",
          target: "order_up_controller",
          at: "crates/a.rs:10",
          dur_us: 12000,
          fields: { entry_id: "u64" },
          marks: [],
          children: [
            {
              kind: "span",
              name: "verifier.phase",
              target: "order_up_controller",
              at: "crates/a.rs:12",
              dur_us: 9000,
              fields: {},
              marks: [
                {
                  level: "error",
                  at: "crates/a.rs:14",
                  target: "order_up_controller",
                  message: null,
                },
              ],
              children: [],
            },
          ],
        },
      },
    ],
    after: [
      {
        v: 1,
        root: {
          name: "land.verify",
          target: "order_up_controller",
          at: "crates/a.rs:10",
          dur_us: 2000,
          fields: { entry_id: "u64" },
          marks: [],
          children: [
            {
              kind: "folded",
              name: "verifier.phase",
              target: "order_up_controller",
              count: 1,
              total_us: 800,
              max_us: 800,
              errors: 0,
            },
          ],
        },
      },
    ],
    truncated: false,
  },
};

test("runRuntimeTraceSchema validates structured spanshot evidence and enforces version/bounds", () => {
  const parsed = runRuntimeTraceSchema.parse(samplePayload);
  assert.equal(parsed.round_id, 7);
  assert.equal(parsed.run_id, "run-123");
  assert.equal(parsed.trace_diff.summary.resolved_errors, 1);
  assert.equal(runtimeTraceSummarySchema.parse(samplePayload.trace_diff.summary).test, "land_queue::fixes_bug");

  const badVersion = structuredClone(samplePayload);
  badVersion.trace_diff.before[0].v = 2;
  assert.throws(() => runRuntimeTraceSchema.parse(badVersion));

  const badUnsafeInt = structuredClone(samplePayload);
  badUnsafeInt.trace_diff.before[0].root.dur_us = Number.MAX_SAFE_INTEGER + 2;
  assert.throws(() => runRuntimeTraceSchema.parse(badUnsafeInt));

  const tooManyRoots = structuredClone(samplePayload);
  tooManyRoots.trace_diff.before = Array.from({ length: 17 }, () =>
    structuredClone(samplePayload.trace_diff.before[0]),
  );
  assert.throws(() => runRuntimeTraceSchema.parse(tooManyRoots));
});

test("runtime trace helpers format changes, filter errors/changes, and build agent prompts", () => {
  const parsed = runRuntimeTraceSchema.parse(samplePayload);
  const diff = parsed.trace_diff.diff;
  assert.equal(formatDurationUs(850), "850us");
  assert.equal(formatDurationUs(12000), "12.0ms");
  assert.equal(formatDurationUs(2_500_000), "2.50s");

  assert.equal(
    formatRuntimeChangeLine(diff.changes[0]),
    "- error  land.verify > verifier.phase: 1 -> 0 gone from crates/a.rs:14",
  );
  assert.equal(runtimeChangeTone(diff.changes[0]), "success");
  assert.equal(runtimeChangeTone(diff.changes[1]), "success");

  assert.equal(spanHasError(parsed.trace_diff.before[0].root), true);
  assert.equal(spanHasError(parsed.trace_diff.after[0].root), false);

  const changed = collectChangedPaths(diff);
  assert.equal(changed.has("land.verify"), true);
  assert.equal(changed.has("land.verify > verifier.phase"), true);

  assert.equal(filterTraceRecords(parsed.trace_diff.before, "errors", changed).length, 1);
  assert.equal(filterTraceRecords(parsed.trace_diff.after, "errors", changed).length, 0);
  assert.equal(filterTraceRecords(parsed.trace_diff.after, "changed", changed).length, 1);
  assert.equal(filterTraceRecords(parsed.trace_diff.after, "changed", new Set()).length, 0);

  // Original record indices stay stable across filters when earlier roots are omitted.
  const mixedRoots = [parsed.trace_diff.after[0], parsed.trace_diff.before[0]];
  const filteredErrors = filterTraceRecords(mixedRoots, "errors", changed);
  assert.equal(filteredErrors.length, 1);
  assert.equal(filteredErrors[0].originalIndex, 1);

  const key1 = buildTraceProofKey({
    runId: "run-123",
    attempt: 1,
    roundId: 7,
    summary: parsed.trace_diff.summary,
  });
  const key2 = buildTraceProofKey({
    runId: "run-123",
    attempt: 1,
    roundId: 8,
    summary: parsed.trace_diff.summary,
  });
  assert.notEqual(key1, key2);
  assert.equal(traceRecordMatchesProof(parsed, { runId: "run-123", attempt: 1, roundId: 7 }), true);
  assert.equal(traceRecordMatchesProof(parsed, { runId: "run-123", attempt: 1, roundId: 8 }), false);
  assert.equal(traceRecordMatchesProof(parsed, { runId: "run-123", attempt: 2, roundId: 7 }), false);
  assert.equal(traceRecordMatchesProof(parsed, { runId: "other", attempt: 1, roundId: 7 }), false);

  const prompt = buildTraceAgentPrompt({
    test: parsed.trace_diff.summary.test,
    side: "before",
    path: "land.verify > verifier.phase",
    at: "crates/a.rs:12",
    durUs: 9000,
    firstDivergence: diff.first_divergence,
  });
  assert.match(prompt, /land_queue::fixes_bug/);
  assert.match(prompt, /land\.verify > verifier\.phase/);
  assert.match(prompt, /First divergence under `land\.verify`/);
});

test("orderUpThreadRunRuntimeTrace RPC fetches and validates runtime trace diff", async () => {
  const dir = mkdtempSync(join(tmpdir(), "order-up-runtime-trace-rpc-"));
  const requests = [];
  const server = http.createServer((req, res) => {
    requests.push(req.url);
    if (req.url === "/api/v1/paseo/threads/runs/run-123/runtime-trace") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(samplePayload));
      return;
    }
    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "not found" }));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  const handlers = new Map();
  const fakeServer = {
    handle(def, fn) {
      handlers.set(def, fn);
    },
    addHook() {
      return () => {};
    },
  };
  const cleanup = registerPaseoThreads(fakeServer, {
    PASEO_HOME: join(dir, "empty-daemon-home"),
    ORDER_UP_SERVER_API: baseUrl,
    ORDER_UP_PASEO_AGENT_TOOLS: "0",
  });
  try {
    const handler = handlers.get(orderUpThreadRunRuntimeTrace);
    assert.equal(typeof handler, "function");
    const result = await handler({ runId: "run-123" }, { paseo: {} });
    assert.equal(result.run_id, "run-123");
    assert.equal(result.trace_diff.summary.resolved_errors, 1);
    assert.deepEqual(requests, ["/api/v1/paseo/threads/runs/run-123/runtime-trace"]);
    await assert.rejects(() => handler({ runId: "missing" }, { paseo: {} }), /not found/);
  } finally {
    cleanup?.();
    await new Promise((resolve) => server.close(resolve));
    rmSync(dir, { recursive: true, force: true });
  }
});
