import {
  landQueueSnapshot,
  landQueueState,
  speculativeLaneState,
  type LandQueueEntry,
  type LandQueueFailureCard,
  type LandQueueSnapshot,
  type LandQueueState,
  type SpeculativeLaneRecord,
  type SpeculativeLaneState,
} from "../shared/land-queue";
import { extractErrorMessage, orderUpGet } from "./order-up-http";

const FETCH_TIMEOUT_MS = 4000;
const MAX_RESPONSE_BYTES = 256 * 1024;
const MAX_ENTRIES = 50;
const MAX_LANES = 20;
const MAX_FAILING_CHECKS = 16;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function nonNegInt(value: unknown, fallback = 0): number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : fallback;
}

function optionalString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function stringOrEmpty(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

function parseEntryState(value: unknown): LandQueueState | null {
  const parsed = landQueueState.safeParse(typeof value === "string" ? value.trim() : value);
  return parsed.success ? parsed.data : null;
}

function parseLaneState(value: unknown): SpeculativeLaneState | null {
  const parsed = speculativeLaneState.safeParse(typeof value === "string" ? value.trim() : value);
  return parsed.success ? parsed.data : null;
}

function unreachableLandQueue(errorMessage: string | null = null): LandQueueSnapshot {
  return {
    reachable: false,
    errorMessage,
    activeCount: 0,
    activeSpeculativeLanes: 0,
    counts: {
      queued: 0,
      rebasing: 0,
      verifying: 0,
      waitingChecks: 0,
      merging: 0,
      merged: 0,
      dequeued: 0,
      cancelled: 0,
    },
    entries: [],
    speculativeLanes: [],
  };
}

function parseFailureCard(raw: unknown): LandQueueFailureCard | null {
  if (!isRecord(raw)) return null;
  const kind = optionalString(raw.kind);
  const summary = optionalString(raw.summary);
  if (!kind && !summary) return null;
  const failedTests: string[] = [];
  if (Array.isArray(raw.failed_tests)) {
    for (const item of raw.failed_tests) {
      if (failedTests.length >= 24) break;
      const t = optionalString(item);
      if (t) failedTests.push(t);
    }
  }
  const tail = typeof raw.tail === "string" ? raw.tail.slice(0, 4096) : "";
  return {
    kind: kind ?? "unknown",
    stage: optionalString(raw.stage),
    summary: summary ?? "",
    failedTests,
    tail,
    base: optionalString(raw.base),
    head: optionalString(raw.head),
    logPath: optionalString(raw.log_path),
    retryCommand: optionalString(raw.retry_command),
    requeueCommand: stringOrEmpty(raw.requeue_command),
    notes: optionalString(raw.notes),
    retries: nonNegInt(raw.retries),
  };
}

function parseEntries(raw: unknown): LandQueueEntry[] {
  if (!Array.isArray(raw)) return [];
  const out: LandQueueEntry[] = [];
  for (const item of raw) {
    if (out.length >= MAX_ENTRIES) break;
    if (!isRecord(item)) continue;
    const repository = optionalString(item.repository);
    const branch = optionalString(item.branch);
    const state = parseEntryState(item.state);
    if (!repository || !branch || !state) continue;
    const failingChecks: string[] = [];
    if (Array.isArray(item.failing_checks)) {
      for (const chk of item.failing_checks) {
        if (failingChecks.length >= MAX_FAILING_CHECKS) break;
        const name = optionalString(chk);
        if (name) failingChecks.push(name);
      }
    }
    const dependsOnPr =
      typeof item.depends_on_pr === "number" &&
      Number.isSafeInteger(item.depends_on_pr) &&
      item.depends_on_pr > 0
        ? item.depends_on_pr
        : null;
    out.push({
      id: nonNegInt(item.id),
      repository,
      targetId: stringOrEmpty(item.target_id),
      prNumber: nonNegInt(item.pr_number),
      prUrl: stringOrEmpty(item.pr_url),
      branch,
      baseBranch: optionalString(item.base_branch) ?? "main",
      queuedHead: stringOrEmpty(item.queued_head),
      rebasedHead: optionalString(item.rebased_head),
      patchId: optionalString(item.patch_id),
      runId: optionalString(item.run_id),
      state,
      reason: stringOrEmpty(item.reason),
      failingChecks,
      failureCard: parseFailureCard(item.failure_card),
      batchId: optionalString(item.batch_id),
      queuedBy: stringOrEmpty(item.queued_by),
      queuedAt: stringOrEmpty(item.queued_at),
      updatedAt: stringOrEmpty(item.updated_at),
      dependsOnPr,
      stackBase: optionalString(item.stack_base),
    });
  }
  return out;
}

function parseSpeculativeLanes(raw: unknown): SpeculativeLaneRecord[] {
  if (!Array.isArray(raw)) return [];
  const out: SpeculativeLaneRecord[] = [];
  for (const item of raw) {
    if (out.length >= MAX_LANES) break;
    if (!isRecord(item)) continue;
    const trainId = optionalString(item.train_id);
    const repository = optionalString(item.repository);
    const state = parseLaneState(item.state);
    if (!trainId || !repository || !state) continue;
    const predecessorEntryIds: number[] = [];
    if (Array.isArray(item.predecessor_entry_ids)) {
      for (const id of item.predecessor_entry_ids) {
        if (predecessorEntryIds.length >= 16) break;
        if (typeof id === "number" && Number.isSafeInteger(id) && id >= 0) {
          predecessorEntryIds.push(id);
        }
      }
    }
    out.push({
      id: nonNegInt(item.id),
      trainId,
      entryId: nonNegInt(item.entry_id),
      repository,
      prNumber: nonNegInt(item.pr_number),
      laneIndex: nonNegInt(item.lane_index),
      baseSha: stringOrEmpty(item.base_sha),
      queuedHead: stringOrEmpty(item.queued_head),
      speculativeHead: stringOrEmpty(item.speculative_head),
      speculativeTree: stringOrEmpty(item.speculative_tree),
      policyHash: stringOrEmpty(item.policy_hash),
      predecessorEntryIds,
      state,
      detail: stringOrEmpty(item.detail),
      createdAt: stringOrEmpty(item.created_at),
      updatedAt: stringOrEmpty(item.updated_at),
    });
  }
  return out;
}

export function parseLandQueuePayload(raw: unknown): LandQueueSnapshot {
  if (!isRecord(raw) || typeof raw.active_count !== "number" || !Array.isArray(raw.entries)) {
    return unreachableLandQueue("Unexpected land-queue payload from order-up-server.");
  }
  const countsRaw = isRecord(raw.counts) ? raw.counts : {};
  return landQueueSnapshot.parse({
    reachable: true,
    errorMessage: null,
    activeCount: nonNegInt(raw.active_count),
    activeSpeculativeLanes: nonNegInt(raw.active_speculative_lanes),
    counts: {
      queued: nonNegInt(countsRaw.queued),
      rebasing: nonNegInt(countsRaw.rebasing),
      verifying: nonNegInt(countsRaw.verifying),
      waitingChecks: nonNegInt(countsRaw.waiting_checks),
      merging: nonNegInt(countsRaw.merging),
      merged: nonNegInt(countsRaw.merged),
      dequeued: nonNegInt(countsRaw.dequeued),
      cancelled: nonNegInt(countsRaw.cancelled),
    },
    entries: parseEntries(raw.entries),
    speculativeLanes: parseSpeculativeLanes(raw.speculative_lanes),
  });
}

export async function readLandQueue(
  input: { repo?: string; activeOnly?: boolean; limit?: number } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<LandQueueSnapshot> {
  const params = new URLSearchParams();
  const repo = input.repo?.trim();
  if (repo) params.set("repo", repo);
  if (input.activeOnly) params.set("active_only", "true");
  if (typeof input.limit === "number" && Number.isSafeInteger(input.limit) && input.limit > 0) {
    params.set("limit", String(Math.min(200, input.limit)));
  }
  const qs = params.toString();
  const path = qs ? `/api/v1/land-queue?${qs}` : "/api/v1/land-queue";
  try {
    const reply = await orderUpGet(path, {
      timeoutMs: FETCH_TIMEOUT_MS,
      maxBytes: MAX_RESPONSE_BYTES,
      env,
    });
    if (reply.status < 200 || reply.status >= 300) {
      return unreachableLandQueue(
        extractErrorMessage(reply.body, `order-up-server returned HTTP ${reply.status}`),
      );
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(reply.body);
    } catch {
      return unreachableLandQueue("order-up-server returned invalid JSON for land-queue.");
    }
    return parseLandQueuePayload(parsed);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return unreachableLandQueue(message);
  }
}

export async function landQueueHandler(
  input: { repo?: string; activeOnly?: boolean; limit?: number } = {},
): Promise<LandQueueSnapshot> {
  return readLandQueue(input);
}
