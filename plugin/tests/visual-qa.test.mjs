import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { register } from "node:module";

register("./ts-resolve.mjs", import.meta.url);

const {
  browserVisualArtifactPreviewSchema,
  browserVisualSummarySchema,
  orderUpThreadRunVisualArtifacts,
  runVisualArtifactsSchema,
} = await import("../shared/paseo-threads.ts");
const { registerPaseoThreads } = await import("../server/paseo-threads.ts");

const SAMPLE_ARTIFACT = {
  artifact_id: "vis-0123456789abcdef01234567",
  criterion: "checkout-flow",
  step: 2,
  kind: "final",
  outcome: "pass",
  mime: "image/jpeg",
  sha256: "a".repeat(64),
  byte_len: 17,
  width: 1280,
  height: 720,
  data_url: "data:image/jpeg;base64,/9j/wAALCAABAAEAAQERAA/9k=",
};

test("visual artifact schemas allow raster JPEG/PNG and reject SVG or invalid IDs", () => {
  const parsed = browserVisualArtifactPreviewSchema.parse(SAMPLE_ARTIFACT);
  assert.equal(parsed.criterion, "checkout-flow");
  assert.equal(parsed.width, 1280);

  assert.throws(() =>
    browserVisualArtifactPreviewSchema.parse({
      ...SAMPLE_ARTIFACT,
      mime: "image/svg+xml",
      data_url: "data:image/svg+xml;base64,PHN2Zz48L3N2Zz4=",
    }),
  );
  assert.throws(() =>
    browserVisualArtifactPreviewSchema.parse({
      ...SAMPLE_ARTIFACT,
      artifact_id: "../etc/passwd",
    }),
  );
  assert.throws(() =>
    browserVisualArtifactPreviewSchema.parse({
      ...SAMPLE_ARTIFACT,
      data_url: "javascript:alert(1)",
    }),
  );

  const summary = browserVisualSummarySchema.parse({
    criterion_count: 1,
    passed_count: 1,
    failed_count: 0,
    artifact_count: 1,
    artifacts: [
      {
        artifact_id: SAMPLE_ARTIFACT.artifact_id,
        criterion: SAMPLE_ARTIFACT.criterion,
        step: SAMPLE_ARTIFACT.step,
        kind: SAMPLE_ARTIFACT.kind,
        outcome: SAMPLE_ARTIFACT.outcome,
        mime: SAMPLE_ARTIFACT.mime,
        sha256: SAMPLE_ARTIFACT.sha256,
        byte_len: SAMPLE_ARTIFACT.byte_len,
        width: SAMPLE_ARTIFACT.width,
        height: SAMPLE_ARTIFACT.height,
      },
    ],
  });
  assert.equal(summary.artifact_count, 1);
});

test("orderUpThreadRunVisualArtifacts RPC fetches and validates sanitized screenshots", async () => {
  const dir = mkdtempSync(join(tmpdir(), "order-up-visual-qa-rpc-"));
  const requests = [];
  const server = http.createServer((req, res) => {
    requests.push(req.url);
    if (req.url === "/api/v1/paseo/threads/runs/run-visual-1/visual-artifacts") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          run_id: "run-visual-1",
          summary: {
            criterion_count: 1,
            passed_count: 1,
            failed_count: 0,
            artifact_count: 1,
            artifacts: [
              {
                artifact_id: SAMPLE_ARTIFACT.artifact_id,
                criterion: SAMPLE_ARTIFACT.criterion,
                step: SAMPLE_ARTIFACT.step,
                kind: SAMPLE_ARTIFACT.kind,
                outcome: SAMPLE_ARTIFACT.outcome,
                mime: SAMPLE_ARTIFACT.mime,
                sha256: SAMPLE_ARTIFACT.sha256,
                byte_len: SAMPLE_ARTIFACT.byte_len,
                width: SAMPLE_ARTIFACT.width,
                height: SAMPLE_ARTIFACT.height,
              },
            ],
          },
          artifacts: [SAMPLE_ARTIFACT],
        }),
      );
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
    const handler = handlers.get(orderUpThreadRunVisualArtifacts);
    assert.equal(typeof handler, "function");
    const result = runVisualArtifactsSchema.parse(
      await handler({ runId: "run-visual-1" }, { paseo: {} }),
    );
    assert.equal(result.run_id, "run-visual-1");
    assert.equal(result.artifacts.length, 1);
    assert.equal(result.artifacts[0].artifact_id, SAMPLE_ARTIFACT.artifact_id);
    assert.deepEqual(requests, ["/api/v1/paseo/threads/runs/run-visual-1/visual-artifacts"]);
    await assert.rejects(() => handler({ runId: "missing" }, { paseo: {} }), /not found/);
  } finally {
    cleanup?.();
    await new Promise((resolve) => server.close(resolve));
    rmSync(dir, { recursive: true, force: true });
  }
});
