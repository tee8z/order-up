import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

export const landQueueState = z.enum([
  "queued",
  "rebasing",
  "verifying",
  "waiting_checks",
  "merging",
  "blocked",
  "merged",
  "dequeued",
  "cancelled",
]);
export type LandQueueState = z.infer<typeof landQueueState>;

export const speculativeLaneState = z.enum([
  "verifying",
  "passed",
  "failed",
  "invalidated",
  "promoted",
]);
export type SpeculativeLaneState = z.infer<typeof speculativeLaneState>;

export const landQueueFailureCard = z.object({
  kind: z.string(),
  stage: z.string().nullable().default(null),
  summary: z.string(),
  failedTests: z.array(z.string()).default([]),
  tail: z.string().default(""),
  base: z.string().nullable().default(null),
  head: z.string().nullable().default(null),
  logPath: z.string().nullable().default(null),
  retryCommand: z.string().nullable().default(null),
  requeueCommand: z.string().default(""),
  notes: z.string().nullable().default(null),
  retries: z.number().int().nonnegative().default(0),
});
export type LandQueueFailureCard = z.infer<typeof landQueueFailureCard>;

export const landQueueEntry = z.object({
  id: z.number().int().nonnegative(),
  repository: z.string(),
  targetId: z.string(),
  prNumber: z.number().int().nonnegative(),
  prUrl: z.string(),
  branch: z.string(),
  baseBranch: z.string(),
  queuedHead: z.string(),
  rebasedHead: z.string().nullable(),
  patchId: z.string().nullable(),
  runId: z.string().nullable(),
  state: landQueueState,
  reason: z.string(),
  failingChecks: z.array(z.string()),
  failureCard: landQueueFailureCard.nullable().default(null),
  batchId: z.string().nullable(),
  queuedBy: z.string(),
  queuedAt: z.string(),
  updatedAt: z.string(),
  dependsOnPr: z.number().int().nonnegative().nullable().default(null),
  stackBase: z.string().nullable().default(null),
});
export type LandQueueEntry = z.infer<typeof landQueueEntry>;

export const speculativeLaneRecord = z.object({
  id: z.number().int().nonnegative(),
  trainId: z.string(),
  entryId: z.number().int().nonnegative(),
  repository: z.string(),
  prNumber: z.number().int().nonnegative(),
  laneIndex: z.number().int().nonnegative(),
  baseSha: z.string(),
  queuedHead: z.string(),
  speculativeHead: z.string(),
  speculativeTree: z.string(),
  policyHash: z.string(),
  predecessorEntryIds: z.array(z.number().int().nonnegative()),
  state: speculativeLaneState,
  detail: z.string(),
  createdAt: z.string(),
  updatedAt: z.string(),
});
export type SpeculativeLaneRecord = z.infer<typeof speculativeLaneRecord>;

export const landQueueCounts = z.object({
  queued: z.number().int().nonnegative(),
  rebasing: z.number().int().nonnegative(),
  verifying: z.number().int().nonnegative(),
  waitingChecks: z.number().int().nonnegative(),
  merging: z.number().int().nonnegative(),
  merged: z.number().int().nonnegative(),
  dequeued: z.number().int().nonnegative(),
  cancelled: z.number().int().nonnegative(),
});
export type LandQueueCounts = z.infer<typeof landQueueCounts>;

export const landQueueSnapshot = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  activeCount: z.number().int().nonnegative(),
  activeSpeculativeLanes: z.number().int().nonnegative(),
  counts: landQueueCounts,
  entries: z.array(landQueueEntry),
  speculativeLanes: z.array(speculativeLaneRecord),
});
export type LandQueueSnapshot = z.infer<typeof landQueueSnapshot>;

export const orderUpLandQueue = defineRpc({
  name: "order-up.land-queue",
  input: z.object({
    repo: z.string().optional(),
    activeOnly: z.boolean().optional(),
    limit: z.number().int().min(1).max(200).optional(),
  }),
  output: landQueueSnapshot,
});

export function isLandQueueActiveState(state: LandQueueState): boolean {
  return (
    state === "queued" ||
    state === "rebasing" ||
    state === "verifying" ||
    state === "waiting_checks" ||
    state === "merging" ||
    state === "blocked"
  );
}

export function isSpeculativeLaneActive(state: SpeculativeLaneState): boolean {
  return state === "verifying" || state === "passed";
}

export function landQueueStateLabel(state: LandQueueState): string {
  switch (state) {
    case "queued":
      return "Queued";
    case "rebasing":
      return "Rebasing";
    case "verifying":
      return "Verifying";
    case "waiting_checks":
      return "Waiting checks";
    case "merging":
      return "Merging";
    case "blocked":
      return "Blocked";
    case "merged":
      return "Merged";
    case "dequeued":
      return "Dequeued";
    case "cancelled":
      return "Cancelled";
  }
}

/** Maximum age (ms) for a `dequeued` entry to stay surfaced in the live Builder panel. */
export const DEQUEUED_VISIBLE_MAX_AGE_MS = 4 * 60 * 60 * 1000;

/**
 * Returns entries worth surfacing on Builder: all active entries first,
 * followed by up to `maxDequeued` recently dequeued entries that have not been
 * superseded by a newer entry for the same PR and are within `maxDequeuedAgeMs`.
 */
export function visibleLandQueueEntries(
  snapshot: Pick<LandQueueSnapshot, "entries"> | null | undefined,
  maxDequeued = 5,
  nowMs = Date.now(),
  maxDequeuedAgeMs = DEQUEUED_VISIBLE_MAX_AGE_MS,
): LandQueueEntry[] {
  if (!snapshot) return [];
  const latestIdByPr = new Map<string, number>();
  for (const entry of snapshot.entries) {
    const key = `${entry.repository.toLowerCase()}#${entry.prNumber}`;
    const prev = latestIdByPr.get(key);
    if (prev === undefined || entry.id > prev) {
      latestIdByPr.set(key, entry.id);
    }
  }
  const active: LandQueueEntry[] = [];
  const dequeued: LandQueueEntry[] = [];
  for (const entry of snapshot.entries) {
    if (isLandQueueActiveState(entry.state)) {
      active.push(entry);
    } else if (entry.state === "dequeued" && dequeued.length < maxDequeued) {
      const key = `${entry.repository.toLowerCase()}#${entry.prNumber}`;
      if (latestIdByPr.get(key) !== entry.id) {
        continue;
      }
      const updatedMs = Date.parse(entry.updatedAt);
      if (Number.isFinite(updatedMs) && nowMs - updatedMs > maxDequeuedAgeMs) {
        continue;
      }
      dequeued.push(entry);
    }
  }
  return [...active, ...dequeued];
}

/** Allow external opens only for credential-free https:// URLs. */
export function safeHttpsUrl(raw: string | null | undefined): string | null {
  if (!raw) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== "https:" || parsed.username || parsed.password) {
      return null;
    }
    return parsed.toString();
  } catch {
    return null;
  }
}
