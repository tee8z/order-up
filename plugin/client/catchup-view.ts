// Pure Catch-up & Swim-lane Board view model (zero SDK/React imports).
// Transforms live Paseo agents, Order Up workstreams, builder gates, Land Queue / Pass rows,
// and persisted check/receipt state into the 4 human-attention buckets:
//   Needs you -> Ready to check -> In progress -> Done today
//
// Designed to stay domain-agnostic and persona-optional so Order Up (homelab) and
// Ghost Kitchen (software + non-software personas) share the exact same board UI.

import type { BuilderSummary } from "../shared/builder-board";
import { stripInlineEmphasis, type ActionBriefSummary } from "../shared/action-brief";
import {
  CATCHUP_BUCKETS,
  buildCardWatermarkId,
  cleanReceiptText,
  deriveCardTiming,
  formatDurationCompact,
  isWatermarkChecked,
  sanitizeCatchupBlocks,
  sanitizeCatchupSourceContext,
  scrubCatchupText,
  type CatchupActor,
  type CatchupAgingTier,
  type CatchupBlock,
  type CatchupBucket,
  type CatchupCard,
  type CatchupGroupBy,
  type CatchupReceipt,
  type CatchupSourceContext,
  type CatchupState,
} from "../shared/catchup";
import { sanitizeNonLoopbackExternalUrl } from "../shared/host";
import type { OrderUpBoard, Workstream } from "../shared/workstreams";
import type {
  AndonAgentInput,
  AndonBoardModel,
  AndonWorkspaceInput,
} from "./andon-view";
import { formatProviderModel } from "./provider-format";

export type GitQueueEntry = {
  readonly id?: string | number | null;
  readonly run_id?: string | null;
  readonly target: string;
  readonly state: string;
  readonly position?: number | null;
  readonly source_ref: string;
  readonly target_ref: string;
  readonly source_head: string;
  readonly candidate?: string | null;
  readonly message?: string | null;
  readonly can_approve?: boolean;
  readonly can_enqueue?: boolean;
};

// Use the same queue eligibility and run deduplication for cards and tiles.
export function visiblePassRows(queue: readonly GitQueueEntry[] | null | undefined,
  covered: Iterable<string>) {
  const seen = new Set(covered);
  return (queue ?? []).filter(row => {
    if (row.state === "merged" || row.state === "cancelled") return false;
    if (!row.run_id) return true;
    if (seen.has(row.run_id)) return false;
    seen.add(row.run_id);
    return true;
  });
}

export function needsApproval(row: GitQueueEntry) {
  return Boolean(row.can_approve || row.can_enqueue);
}

export type CatchupLane = {
  readonly key: string;
  readonly label: string;
  readonly kind: "priority" | "container" | "actor";
  readonly cards: readonly CatchupCard[];
  readonly byBucket: Readonly<Record<CatchupBucket, readonly CatchupCard[]>>;
  readonly counts: Readonly<Record<CatchupBucket, number>>;
  readonly attentionCount: number;
};

export type CatchupOldestWaiting = {
  readonly bucket: "needs_you" | "ready_to_check";
  readonly waitMs: number;
  readonly agingTier: CatchupAgingTier;
  readonly label: string;
};

export type CatchupProjectSummary = {
  readonly historyCount?: number;
  readonly key: string;
  readonly label: string;
  readonly stoppedCount: number;
  readonly needsYouCount: number;
  readonly readyToCheckCount: number;
  readonly inProgressCount: number;
  readonly waitingCount: number;
};

export type CatchupBoardModel = {
  readonly cards: readonly CatchupCard[];
  readonly byBucket: Readonly<Record<CatchupBucket, readonly CatchupCard[]>>;
  readonly counts: Readonly<Record<CatchupBucket, number>>;
  readonly catchupCount: number;
  readonly unseenCount: number;
  readonly hasPersonaActors: boolean;
  readonly nowMs: number;
  readonly stoppedCount: number;
  readonly waitingCount: number;
  readonly oldestWaiting: CatchupOldestWaiting | null;
  readonly stalledActiveCount: number;
};

export const BUCKET_META: Readonly<
  Record<
    CatchupBucket,
    {
      readonly label: string;
      readonly shortLabel: string;
      readonly emptyText: string;
      readonly tone: "danger" | "warning" | "accent" | "success";
    }
  >
> = {
  needs_you: {
    label: "Needs you",
    shortLabel: "Needs you",
    emptyText: "Nothing blocked on you.",
    tone: "danger",
  },
  ready_to_check: {
    label: "Ready to check",
    shortLabel: "Check",
    emptyText: "All finished work checked.",
    tone: "warning",
  },
  in_progress: {
    label: "In progress",
    shortLabel: "Active",
    emptyText: "Nothing running right now.",
    tone: "accent",
  },
  done_today: {
    label: "Done today",
    shortLabel: "Done",
    emptyText: "Nothing wrapped up yet today.",
    tone: "success",
  },
};

export function startOfLocalDayMs(nowMs: number): number {
  const date = new Date(nowMs);
  return new Date(date.getFullYear(), date.getMonth(), date.getDate()).getTime();
}

function formatAgeMs(tsMs: number | null | undefined, nowMs: number): string | null {
  if (!tsMs || !Number.isFinite(tsMs) || tsMs <= 0) return null;
  const mins = Math.max(0, Math.round((nowMs - tsMs) / 60_000));
  if (mins < 1) return "now";
  if (mins < 60) return `${mins}m ago`;
  const hours = Math.floor(mins / 60);
  if (hours < 24) return `${hours}h ago`;
  return `${Math.floor(hours / 24)}d ago`;
}

function formatProvider(provider: string, model: string | null): string | null {
  const clean = formatProviderModel(provider, model);
  return clean || null;
}

function buildRuntimeActor(
  agent: AndonAgentInput | null,
  fallbackLabel: string | null,
  station?: string | null,
): CatchupActor | null {
  if (agent?.actor) return agent.actor;
  const runtime = agent ? formatProvider(agent.provider, agent.model) : fallbackLabel;
  if (station && runtime) {
    return { name: station, badge: runtime, kind: "station" };
  }
  if (runtime) {
    return { name: runtime, kind: "runtime" };
  }
  if (station) {
    return { name: station, kind: "station" };
  }
  return null;
}

function parseIsoMs(raw: string | null | undefined): number {
  if (!raw) return 0;
  const parsed = Date.parse(raw);
  return Number.isFinite(parsed) ? parsed : 0;
}

function resolveRecentGateWorkStartMs(
  builder: BuilderSummary | null | undefined,
  agentId: string | null,
  endMs: number,
): number | null {
  if (!builder?.reachable || !agentId || endMs <= 0) return null;
  for (const gate of builder.recentGates ?? []) {
    if (gate.agentId === agentId && gate.ranMinutes != null && Number.isFinite(gate.ranMinutes) && gate.ranMinutes > 0) {
      return Math.max(0, endMs - Math.round(gate.ranMinutes) * 60_000);
    }
  }
  return null;
}

function resolveBuilderActiveStartMs(
  builder: BuilderSummary | null | undefined,
  agentId: string | null,
  runId: string | null,
  issueRef: string | null,
  nowMs: number,
): number | null {
  if (!builder?.reachable) return null;
  for (const unit of builder.codingUnits ?? []) {
    const matches =
      (agentId && unit.agents.some((a) => a.id === agentId)) ||
      (issueRef && unit.issueRef === issueRef);
    if (matches && typeof unit.minutes === "number" && Number.isFinite(unit.minutes) && unit.minutes >= 0) {
      return Math.max(0, nowMs - Math.round(unit.minutes) * 60_000);
    }
  }
  const activeGateItems =
    builder.layout?.mode === "exclusive"
      ? builder.layout.items
      : builder.layout?.mode === "shared"
        ? builder.layout.slots.filter((s): s is NonNullable<typeof s> => Boolean(s))
        : [];
  for (const item of activeGateItems) {
    const matches =
      (agentId && item.agentId === agentId) ||
      (runId && item.run === runId) ||
      (issueRef && item.issueRef === issueRef);
    if (matches && typeof item.minutes === "number" && Number.isFinite(item.minutes) && item.minutes >= 0) {
      return Math.max(0, nowMs - Math.round(item.minutes) * 60_000);
    }
  }
  return null;
}

function firstPrUrl(prs: readonly string[] | null | undefined): string | null {
  if (!prs) return null;
  for (const pr of prs) {
    const safe = sanitizeNonLoopbackExternalUrl(pr);
    if (safe) return safe;
  }
  return null;
}

function prShortLabel(url: string | null): string | null {
  if (!url) return null;
  const match = /\/pull\/(\d+)/.exec(url);
  return match ? `PR #${match[1]}` : "PR open";
}

export function normalizeProjectKey(label: string): string {
  return label
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "") || "general";
}

function lookupReceipt(
  state: CatchupState | null | undefined,
  keys: readonly (string | null | undefined)[],
): CatchupReceipt | null {
  if (!state) return null;
  for (const key of keys) {
    if (!key) continue;
    const hit = state.receipts[key];
    if (hit) return hit;
  }
  return null;
}

function lookupCheckedState(
  state: CatchupState | null | undefined,
  keys: readonly (string | null | undefined)[],
): { checkedAtMs: number | null; checkedWatermarkId: string | null } {
  if (!state) return { checkedAtMs: null, checkedWatermarkId: null };
  let latest: number | null = null;
  let winningKey: string | null = null;
  for (const key of keys) {
    if (!key) continue;
    const ts = state.checked[key];
    if (typeof ts === "number" && Number.isFinite(ts)) {
      if (latest === null || ts > latest) {
        latest = ts;
        winningKey = key;
      }
    }
  }
  const wm = winningKey ? state.watermarks?.[winningKey] : undefined;
  return {
    checkedAtMs: latest,
    checkedWatermarkId: typeof wm === "string" && wm.length > 0 ? wm : null,
  };
}

function lookupCheckedAckAt(
  state: CatchupState | null | undefined,
  keys: readonly (string | null | undefined)[],
): number | null {
  if (!state?.checkedAck) return null;
  let latest: number | null = null;
  for (const key of keys) {
    if (!key) continue;
    const ts = state.checkedAck[key];
    if (typeof ts === "number" && Number.isFinite(ts)) {
      latest = latest === null ? ts : Math.max(latest, ts);
    }
  }
  return latest;
}

function isGenericAttentionReason(reason: string): boolean {
  const lower = reason.trim().toLowerCase();
  return (
    lower === "review the latest response" ||
    lower === "needs your attention" ||
    lower === "stopped with an error"
  );
}

export function buildCatchupBoard(input: {
  readonly andon: AndonBoardModel;
  readonly agents: readonly AndonAgentInput[];
  readonly workspaces: readonly AndonWorkspaceInput[];
  readonly board: OrderUpBoard | null | undefined;
  readonly builder: BuilderSummary | null | undefined;
  readonly gitQueue?: readonly GitQueueEntry[] | null;
  readonly catchupState?: CatchupState | null;
  readonly nowMs: number;
  readonly localDayStartMs?: number;
  readonly projectFilter?: string | null;
}): CatchupBoardModel {
  const {
    andon,
    agents,
    workspaces,
    board,
    builder,
    gitQueue,
    catchupState,
    nowMs,
    projectFilter,
  } = input;
  const dayStartMs = input.localDayStartMs ?? startOfLocalDayMs(nowMs);

  const agentById = new Map<string, AndonAgentInput>();
  for (const agent of agents) {
    if (agent.status !== "closed") agentById.set(agent.id, agent);
  }
  const workspaceById = new Map<string, AndonWorkspaceInput>();
  for (const ws of workspaces) {
    workspaceById.set(ws.id, ws);
  }

  // Index board workstreams by runId / issueRef to attach PR URLs and project labels.
  const workstreamByRun = new Map<string, { projectKey: string; projectLabel: string; row: Workstream }>();
  const workstreamByIssue = new Map<string, { projectKey: string; projectLabel: string; row: Workstream }>();
  const allWorkstreams: Array<{ projectKey: string; projectLabel: string; row: Workstream }> = [];
  if (board && !board.pending) {
    for (const proj of board.projects) {
      for (const row of proj.workstreams) {
        const entry = { projectKey: proj.key, projectLabel: proj.label, row };
        allWorkstreams.push(entry);
        if (row.runId) workstreamByRun.set(row.runId, entry);
        for (const laneRun of row.laneRuns ?? []) {
          if (!workstreamByRun.has(laneRun)) workstreamByRun.set(laneRun, entry);
        }
        if (row.issueRef && !workstreamByIssue.has(row.issueRef)) {
          workstreamByIssue.set(row.issueRef, entry);
        }
      }
    }
    for (const row of board.unfiled) {
      const entry = { projectKey: "unfiled", projectLabel: "Other work", row };
      allWorkstreams.push(entry);
      if (row.runId) workstreamByRun.set(row.runId, entry);
      if (row.issueRef && !workstreamByIssue.has(row.issueRef)) {
        workstreamByIssue.set(row.issueRef, entry);
      }
    }
  }

  const cards: CatchupCard[] = [];
  const seenCardKeys = new Set<string>();
  const uniqueKey = (base: string): string => {
    if (!seenCardKeys.has(base)) {
      seenCardKeys.add(base);
      return base;
    }
    let suffix = 2;
    while (seenCardKeys.has(`${base}#${suffix}`)) suffix += 1;
    const resolved = `${base}#${suffix}`;
    seenCardKeys.add(resolved);
    return resolved;
  };
  const coveredAgentIds = new Set<string>();
  const coveredRunIds = new Set<string>();
  const coveredIssueRefs = new Set<string>();

  // 1. Attention items from Andon:
  //    - Hard blockers stay in `needs_you` (never dismissed by `✓ Checked`).
  //    - `FINISHED` agent completions route into `ready_to_check` (or `done_today` if already checked).
  for (const item of andon.attention) {
    if (projectFilter && item.projectKey !== projectFilter) continue;
    const linkedAgent = item.agentId ? agentById.get(item.agentId) ?? null : null;
    if (linkedAgent) coveredAgentIds.add(linkedAgent.id);
    if (item.runId) coveredRunIds.add(item.runId);
    if (item.issueRef) coveredIssueRefs.add(item.issueRef);

    const linkedWs =
      (item.runId ? workstreamByRun.get(item.runId) : undefined) ??
      (item.issueRef ? workstreamByIssue.get(item.issueRef) : undefined);
    const prUrl = firstPrUrl(linkedWs?.row.prs);
    const receiptEntry = lookupReceipt(catchupState, [
      item.agentId ? `agent:${item.agentId}` : null,
      item.key,
    ]);
    const isFinishedTurn = item.kind === "agent" && item.badgeLabel === "FINISHED";
    const activityMs = Math.max(item.sortTimeMs, receiptEntry?.at ?? 0);
    const { checkedAtMs, checkedWatermarkId } = lookupCheckedState(catchupState, [
      item.key,
      item.agentId ? `agent:${item.agentId}` : null,
    ]);

    const containerLabel = linkedAgent?.channelLabel ?? item.projectLabel;
    const containerKey = linkedAgent?.channelLabel
      ? `channel:${normalizeProjectKey(linkedAgent.channelLabel)}`
      : item.projectKey;

    if (isFinishedTurn) {
      const watermarkId = buildCardWatermarkId({
        activityMs,
        turnId: receiptEntry?.turnId ?? null,
      });
      const checked = isWatermarkChecked({
        activityMs,
        checkedAtMs,
        watermarkId,
        checkedWatermarkId,
      });
      const ackAtMs = lookupCheckedAckAt(catchupState, [
        item.key,
        item.agentId ? `agent:${item.agentId}` : null,
      ]);
      if (checked && checkedAtMs !== null && Math.max(activityMs, checkedAtMs, ackAtMs ?? 0) < dayStartMs) {
        continue;
      }
      const bucket: CatchupBucket = checked ? "done_today" : "ready_to_check";
      const workStartedAtMs = resolveRecentGateWorkStartMs(builder, item.agentId, activityMs);
      cards.push({
        key: item.key,
        bucket,
        priority: checked ? 20 : 10,
        containerKey,
        containerLabel,
        actor: buildRuntimeActor(linkedAgent, item.meta, null),
        title: item.title,
        subtitle: item.subtitle,
        context: item.context,
        statusLine: checked ? "Checked · Finished turn" : "Finished turn",
        statusTone: checked ? "success" : "warning",
        receipt: receiptEntry?.text ?? item.reason,
        receiptSource: receiptEntry?.source ?? "status",
        activityMs,
        watermarkId,
        workStartedAtMs,
        waitingSinceMs: activityMs > 0 ? activityMs : null,
        ageText: formatAgeMs(activityMs, nowMs) ?? item.ageText,
        unseen: !checked,
        canCheck: !checked,
        checkedAtMs,
        agentId: item.agentId,
        runId: item.runId,
        issueRef: item.issueRef,
        issueId: item.issueId,
        prUrl,
        artifactUrl: null,
        action: null,
        passHead: null,
        hasHistory: item.hasHistory,
        healthProject: item.healthProject ?? null,
        watcherFingerprint: item.watcherFingerprint ?? null,
        confidence: item.confidence ?? null,
      });
      continue;
    }

    const useExcerpt = Boolean(receiptEntry?.text && isGenericAttentionReason(item.reason));
    const actor = buildRuntimeActor(linkedAgent, item.meta, item.kind === "run" ? "Order Up" : null);
    const effectiveAge = formatAgeMs(activityMs, nowMs) ?? item.ageText;
    const rawExcerpt = useExcerpt ? receiptEntry!.text : item.reason;
    const excerptText = cleanReceiptText(rawExcerpt) ?? scrubCatchupText(rawExcerpt);
    const sourceKind =
      item.kind === "agent"
        ? "thread"
        : item.kind === "stale_gate" || item.kind === "witness"
          ? "check"
          : "issue";
    const sourceOfTruth: CatchupSourceContext | null = sanitizeCatchupSourceContext({
      kind: sourceKind,
      label: item.badgeLabel,
      author: actor?.name ?? null,
      timestamp: effectiveAge,
      excerpt: excerptText,
      url: prUrl,
    });
    const rawBlocks: CatchupBlock[] = [];
    if (item.action === "retry" && item.runId) {
      rawBlocks.push({
        id: "action-retry",
        revision: 1,
        updatedAtMs: activityMs || null,
        type: "ask",
        prompt: "Review the failure above and retry when ready.",
        actionLabel: "Retry",
        actionKind: "retry",
        tone: "warning",
      });
    } else if (item.kind === "agent" && item.agentId) {
      rawBlocks.push({
        id: "unstick-agent",
        revision: 1,
        updatedAtMs: activityMs || null,
        type: "unstick",
        kind: item.badgeLabel.toLowerCase().includes("permission") ? "permission" : "decision",
        prompt: "Agent is paused waiting for your response in this thread.",
        actionLabel: "Open thread",
        url: null,
      });
    } else if (item.agentId) {
      rawBlocks.push({
        id: "ask-decide",
        revision: 1,
        updatedAtMs: activityMs || null,
        type: "ask",
        prompt: "Your call is needed before work can continue.",
        actionLabel: "Open thread",
        actionKind: item.action === "open" ? "open" : "decide",
        tone: "primary",
      });
    }
    const blocks = sanitizeCatchupBlocks(rawBlocks);
    cards.push({
      key: item.key,
      bucket: "needs_you",
      priority: item.priority,
      section: item.section,
      containerKey,
      containerLabel,
      actor,
      title: item.title,
      subtitle: item.subtitle,
      context: item.context,
      statusLine: item.badgeLabel,
      statusTone: item.signal === "stopped" ? "danger" : "warning",
      receipt: excerptText,
      receiptSource: useExcerpt ? receiptEntry!.source : "status",
      activityMs,
      workStartedAtMs: resolveRecentGateWorkStartMs(builder, item.agentId, activityMs),
      waitingSinceMs: activityMs > 0 ? activityMs : null,
      ageText: effectiveAge,
      unseen: true,
      canCheck: false,
      checkedAtMs: null,
      agentId: item.agentId,
      runId: item.runId,
      issueRef: item.issueRef,
      issueId: item.issueId,
      prUrl,
      artifactUrl: null,
      action: item.action,
      passHead: null,
      hasHistory: item.hasHistory,
      openBuilder: item.kind === "stale_gate" ? true : undefined,
      openHealth: item.kind === "witness" ? true : undefined,
      healthProject: item.healthProject ?? null,
      watcherFingerprint: item.watcherFingerprint ?? null,
      confidence: item.confidence ?? null,
      sourceOfTruth,
      blocks: blocks.length > 0 ? blocks : null,
    });
  }

  // 2. Active Pass / Land Queue items -> `ready_to_check` (actionable approval/merge queue).
  for (const row of visiblePassRows(gitQueue, coveredRunIds)) {
    const projKey = normalizeProjectKey(row.target);
    if (projectFilter && projKey !== projectFilter) continue;
    if (row.run_id) coveredRunIds.add(row.run_id);

    const linkedWs = row.run_id ? workstreamByRun.get(row.run_id) : undefined;
    if (linkedWs?.row.issueRef) coveredIssueRefs.add(linkedWs.row.issueRef);
    const prUrl = firstPrUrl(linkedWs?.row.prs);
    const pos = row.position ? ` #${row.position}` : "";
    const statusLine = `The Pass${pos} · ${row.state}`;
    const receipt =
      row.message?.trim() ||
      `${row.source_ref} → ${row.target_ref} · ${row.source_head.slice(0, 12)}`;
    const passActivityMs = parseIsoMs(linkedWs?.row.movedAt);
    const passNeedsAction = needsApproval(row);
    const passSourceOfTruth = passNeedsAction
      ? sanitizeCatchupSourceContext({
          kind: "pr",
          label: "The Pass",
          author: row.target,
          timestamp: formatAgeMs(passActivityMs, nowMs),
          excerpt: receipt,
          url: prUrl,
        })
      : null;
    const passBlocks = passNeedsAction
      ? sanitizeCatchupBlocks([
          {
            id: "pass-summary",
            revision: 1,
            updatedAtMs: passActivityMs || null,
            type: "show",
            variant: "evidence",
            title: null,
            rows: [
              { label: "Branch", value: `${row.source_ref} → ${row.target_ref}`, tone: "muted" },
              { label: "Head", value: row.source_head.slice(0, 12), tone: "accent" },
            ],
          },
          {
            id: "pass-approve",
            revision: 1,
            updatedAtMs: passActivityMs || null,
            type: "ask",
            prompt: "Verified head is ready for landing approval.",
            actionLabel: "Approve head",
            actionKind: "approve_pass",
            tone: "primary",
          },
        ])
      : [];
    cards.push({
      key: uniqueKey(`pass:${row.id ?? row.run_id ?? `${row.target}:${row.source_head}`}`),
      bucket: "ready_to_check",
      priority: passNeedsAction ? 0 : 2,
      containerKey: linkedWs?.projectKey ?? projKey,
      containerLabel: linkedWs?.projectLabel ?? row.target,
      actor: { name: "The Pass", badge: row.state, kind: "station" },
      title: linkedWs?.row.title ?? `${row.target} · ${row.source_ref}`,
      subtitle: null,
      context: linkedWs?.row.issueRef ?? row.source_head.slice(0, 12),
      statusLine,
      statusTone: passNeedsAction ? "warning" : "accent",
      receipt,
      receiptSource: "status",
      activityMs: passActivityMs,
      workStartedAtMs: null,
      waitingSinceMs: passActivityMs > 0 ? passActivityMs : null,
      ageText: formatAgeMs(passActivityMs, nowMs),
      unseen: passNeedsAction,
      canCheck: false,
      checkedAtMs: null,
      agentId: null,
      runId: row.run_id ?? null,
      issueRef: linkedWs?.row.issueRef ?? null,
      issueId: linkedWs?.row.issueId ?? null,
      prUrl,
      artifactUrl: null,
      action: passNeedsAction ? "approve_pass" : null,
      passHead: row.source_head,
      hasHistory: Boolean(linkedWs?.row.issueRef),
      sourceOfTruth: passSourceOfTruth,
      blocks: passBlocks.length > 0 ? passBlocks : null,
    });
  }

  // 3. Actively moving / queued in-flight rows -> `in_progress`.
  for (const row of andon.inFlight) {
    if (projectFilter && row.projectKey !== projectFilter) continue;
    const linkedAgent = row.agentId ? agentById.get(row.agentId) ?? null : null;
    if (linkedAgent) coveredAgentIds.add(linkedAgent.id);
    if (row.runId) coveredRunIds.add(row.runId);
    if (row.issueRef) coveredIssueRefs.add(row.issueRef);

    const linkedWs =
      (row.runId ? workstreamByRun.get(row.runId) : undefined) ??
      (row.issueRef ? workstreamByIssue.get(row.issueRef) : undefined);
    const prUrl = firstPrUrl(linkedWs?.row.prs);
    const receiptEntry = lookupReceipt(catchupState, [
      row.agentId ? `agent:${row.agentId}` : null,
      row.key,
    ]);
    const statusParts = [row.statusLabel, row.witness?.label].filter(Boolean);
    const containerLabel = linkedAgent?.channelLabel ?? row.projectLabel;
    const containerKey = linkedAgent?.channelLabel
      ? `channel:${normalizeProjectKey(linkedAgent.channelLabel)}`
      : row.projectKey;

    const linkedActivityMs = linkedAgent?.lastActivityAt ? parseIsoMs(linkedAgent.lastActivityAt) : 0;
    // `encodeAgentGroup` omits ticking `lastActivityAt` while a Paseo agent is actively running
    // or initializing to prevent streaming render churn; never fall back to an older prior-turn
    // receipt timestamp or a newly started turn will falsely appear stalled.
    const inFlightActivityMs =
      linkedAgent?.status === "running" || linkedAgent?.status === "initializing"
        ? linkedActivityMs
        : Math.max(linkedActivityMs, receiptEntry?.at ?? 0);
    const inFlightWorkStartMs =
      row.signal === "moving"
        ? resolveBuilderActiveStartMs(builder, row.agentId, row.runId, row.issueRef, nowMs)
        : null;

    cards.push({
      key: row.key,
      section: row.signal === "waiting" ? "waiting" : "now",
      bucket: "in_progress",
      priority: row.sortOrder,
      containerKey,
      containerLabel,
      actor: buildRuntimeActor(linkedAgent, row.providerLabel ?? null, null),
      title: row.title,
      subtitle: null,
      context: row.context,
      statusLine: statusParts.join(" · "),
      statusTone: row.witness?.tone === "danger" ? "danger" : row.signal === "moving" ? "accent" : "muted",
      receipt: row.detail ?? receiptEntry?.text ?? null,
      receiptSource: row.detail ? "status" : receiptEntry?.source ?? null,
      activityMs: inFlightActivityMs,
      workStartedAtMs: inFlightWorkStartMs,
      waitingSinceMs: null,
      ageText: row.ageText,
      unseen: false,
      canCheck: false,
      checkedAtMs: null,
      agentId: row.agentId,
      runId: row.runId,
      issueRef: row.issueRef,
      issueId: linkedWs?.row.issueId ?? null,
      prUrl,
      artifactUrl: null,
      action: null,
      passHead: null,
      hasHistory: Boolean(linkedWs?.row.issueRef),
    });
  }

  // 4. Open PR / review workstreams & merged/live workstreams from today.
  for (const { projectKey, projectLabel, row } of allWorkstreams) {
    if (projectFilter && projectKey !== projectFilter) continue;
    if (row.runId && coveredRunIds.has(row.runId)) continue;
    if (row.issueRef && coveredIssueRefs.has(row.issueRef)) continue;

    const stage = row.stage.toLowerCase();
    const movedMs = parseIsoMs(row.movedAt);
    const prUrl = firstPrUrl(row.prs);
    const key = uniqueKey(
      `workstream:${row.issueRef ?? row.runId ?? `${projectKey}:${row.title}`}`,
    );
    const { checkedAtMs, checkedWatermarkId } = lookupCheckedState(catchupState, [key]);

    if (stage === "review" || stage === "pr") {
      if (row.issueRef) coveredIssueRefs.add(row.issueRef);
      if (row.runId) coveredRunIds.add(row.runId);
      const prTag = prShortLabel(prUrl);
      const watermarkId = buildCardWatermarkId({
        activityMs: movedMs,
        stage,
        prTag,
      });
      const checked = isWatermarkChecked({
        activityMs: movedMs,
        checkedAtMs,
        watermarkId,
        checkedWatermarkId,
      });
      const ackAtMs = lookupCheckedAckAt(catchupState, [key]);
      const bucket: CatchupBucket = checked ? "done_today" : "ready_to_check";
      if (checked && checkedAtMs !== null && Math.max(movedMs, checkedAtMs, ackAtMs ?? 0) < dayStartMs) continue;
      cards.push({
        key,
        bucket,
        priority: checked ? 15 : 5,
        revision: row.revision,
        containerKey: projectKey,
        containerLabel: projectLabel,
        actor: { name: stage === "review" ? "In Review" : "Open PR", badge: prTag, kind: "station" },
        title: row.title,
        subtitle: null,
        context: row.issueRef,
        statusLine: prTag ? `${prTag} · ${stage === "review" ? "Reviewing" : "Open"}` : "In review",
        statusTone: checked ? "success" : "warning",
        receipt: prUrl ? "Pull request open and awaiting review or merge." : "Workstream waiting in review.",
        receiptSource: "status",
        activityMs: movedMs,
        watermarkId,
        workStartedAtMs: null,
        waitingSinceMs: movedMs > 0 ? movedMs : null,
        ageText: formatAgeMs(movedMs, nowMs),
        unseen: !checked,
        canCheck: !checked,
        checkedAtMs,
        agentId: null,
        runId: row.runId,
        issueRef: row.issueRef,
        issueId: row.issueId,
        prUrl,
        artifactUrl: null,
        action: null,
        passHead: null,
        hasHistory: Boolean(row.issueRef),
      });
      continue;
    }

    if ((stage === "merged" || stage === "live") && movedMs >= dayStartMs) {
      if (row.issueRef) coveredIssueRefs.add(row.issueRef);
      if (row.runId) coveredRunIds.add(row.runId);
      const prTag = prShortLabel(prUrl);
      cards.push({
        key,
        bucket: "done_today",
        priority: 5,
        containerKey: projectKey,
        containerLabel: projectLabel,
        actor: { name: stage === "live" ? "Live" : "Merged", badge: prTag, kind: "station" },
        title: row.title,
        subtitle: null,
        context: row.issueRef,
        statusLine:
          stage === "live" && row.deployedTo
            ? `Live on ${row.deployedTo}`
            : prTag
              ? `${prTag} · Merged`
              : "Merged today",
        statusTone: "success",
        receipt: row.deployedTo
          ? `Deployed to ${row.deployedTo}.`
          : prTag
            ? `${prTag} merged to default branch.`
            : "Completed today.",
        receiptSource: "status",
        activityMs: movedMs,
        workStartedAtMs: null,
        waitingSinceMs: null,
        ageText: formatAgeMs(movedMs, nowMs),
        unseen: false,
        canCheck: false,
        checkedAtMs,
        agentId: null,
        runId: row.runId,
        issueRef: row.issueRef,
        issueId: row.issueId,
        prUrl,
        artifactUrl: null,
        action: null,
        passHead: null,
        hasHistory: Boolean(row.issueRef),
      });
    }
  }

  // 5. Remaining idle Paseo agents active since local midnight:
  //    - Unseen (never checked or activityMs > checkedAtMs) -> `ready_to_check`
  //    - Checked (checkedAtMs >= activityMs) -> `done_today`
  for (const agent of agents) {
    if (agent.status === "closed" || coveredAgentIds.has(agent.id)) continue;
    if (agent.isRunWorker && agent.runId && coveredRunIds.has(agent.runId)) continue;

    const key = `agent:${agent.id}`;
    const receiptEntry = lookupReceipt(catchupState, [key]);
    const rawBrief: ActionBriefSummary | null = catchupState?.briefs?.[key] ?? null;
    const nonBriefActivityMs = Math.max(parseIsoMs(agent.lastActivityAt), receiptEntry?.at ?? 0);
    // Keep a persisted Action Brief active only while it matches the agent's latest turn/activity,
    // so later normal turns cleanly retire an older brief instead of re-displaying stale actions.
    const briefFresh = Boolean(
      rawBrief &&
        rawBrief.createdAtMs >= dayStartMs &&
        (rawBrief.turnId && receiptEntry?.turnId
          ? rawBrief.turnId === receiptEntry.turnId
          : nonBriefActivityMs === 0 || rawBrief.createdAtMs + 60_000 >= nonBriefActivityMs),
    );
    const brief: ActionBriefSummary | null = briefFresh ? rawBrief : null;
    const activityMs = Math.max(nonBriefActivityMs, brief?.createdAtMs ?? 0);
    if (activityMs < dayStartMs) continue;

    const ws = workspaceById.get(agent.workspaceId) ?? null;
    const rawLabel =
      agent.channelLabel ??
      agent.projectLabel ??
      ws?.projectDisplayName ??
      (ws?.name ? ws.name : "Direct");
    const containerKey = agent.channelLabel
      ? `channel:${normalizeProjectKey(agent.channelLabel)}`
      : normalizeProjectKey(rawLabel);
    if (projectFilter && containerKey !== projectFilter) continue;

    const title =
      ws?.title?.trim() ||
      agent.orderUpTitle?.trim() ||
      agent.title?.trim() ||
      ws?.name?.trim() ||
      "Untitled thread";

    // Build agent-authored Show / Ask blocks when a fresh Action Brief is present for this agent.
    const briefBlocksRaw: CatchupBlock[] = [];
    if (brief && brief.createdAtMs >= dayStartMs) {
      if (brief.rows.length > 0) {
        briefBlocksRaw.push({
          id: `brief-show-${brief.briefId.slice(0, 48)}`,
          revision: 1,
          updatedAtMs: brief.createdAtMs,
          type: "show",
          variant: "metric",
          title: null,
          rows: brief.rows.map((row) => ({
            label: row.actor ?? row.secondary ?? "Detail",
            value: row.primary,
            secondary: row.secondary ?? null,
            actor: row.actor ?? null,
            url: row.url ?? null,
            tone: row.tone,
          })),
        });
      }
      if (brief.primaryAction?.kind === "reply" && !brief.actedSlot) {
        briefBlocksRaw.push({
          id: `brief-ask-${brief.briefId.slice(0, 48)}`,
          revision: 1,
          updatedAtMs: brief.createdAtMs,
          type: "ask",
          prompt: stripInlineEmphasis(brief.proposal ?? brief.lead),
          actionLabel: brief.primaryAction.label,
          actionKind: "brief_act",
          tone:
            brief.primaryAction.tone === "warning"
              ? "warning"
              : brief.primaryAction.tone === "primary"
                ? "primary"
                : "commit",
          briefId: brief.briefId,
          briefSlot: "primary",
        });
      }
    }
    const briefBlocks = sanitizeCatchupBlocks(briefBlocksRaw);
    const hasPendingBriefAsk = briefBlocks.some((b) => b.type === "ask");
    const briefArtifactUrl =
      brief?.secondaryAction?.kind === "open_url"
        ? sanitizeNonLoopbackExternalUrl(brief.secondaryAction.url)
        : brief?.primaryAction?.kind === "open_url"
          ? sanitizeNonLoopbackExternalUrl(brief.primaryAction.url)
          : brief?.leadLink?.url
            ? sanitizeNonLoopbackExternalUrl(brief.leadLink.url)
            : null;
    const effectiveReceipt = brief
      ? brief.actedLabel
        ? `✓ ${brief.actedLabel} · ${stripInlineEmphasis(brief.lead)}`
        : stripInlineEmphasis(brief.lead)
      : (receiptEntry?.text ?? null);

    const { checkedAtMs, checkedWatermarkId } = lookupCheckedState(catchupState, [key]);
    const watermarkId = buildCardWatermarkId({
      activityMs,
      turnId: receiptEntry?.turnId ?? brief?.turnId ?? null,
      stage: brief?.actedSlot ? `acted-${brief.actedSlot}` : null,
      blocks: briefBlocks.length > 0 ? briefBlocks : null,
    });
    const checked =
      !hasPendingBriefAsk &&
      isWatermarkChecked({
        activityMs,
        checkedAtMs,
        watermarkId,
        checkedWatermarkId,
      });
    const bucket: CatchupBucket = checked ? "done_today" : "ready_to_check";

    cards.push({
      key,
      bucket,
      priority: hasPendingBriefAsk ? 4 : checked ? 25 : 12,
      containerKey,
      containerLabel: rawLabel,
      actor: buildRuntimeActor(agent, null, null),
      title,
      subtitle: null,
      context: agent.issueRef ?? ws?.branch ?? null,
      statusLine: hasPendingBriefAsk
        ? "Action ready"
        : checked
          ? "Checked · Idle"
          : "Finished · Unseen",
      statusTone: checked ? "success" : "warning",
      receipt: effectiveReceipt,
      receiptSource: brief ? "summary" : (receiptEntry?.source ?? null),
      activityMs,
      watermarkId,
      workStartedAtMs: null,
      waitingSinceMs: activityMs > 0 ? activityMs : null,
      ageText: formatAgeMs(activityMs, nowMs),
      unseen: !checked,
      canCheck: !checked && !hasPendingBriefAsk,
      checkedAtMs,
      agentId: agent.id,
      runId: agent.runId,
      issueRef: agent.issueRef,
      issueId: null,
      prUrl: null,
      artifactUrl: briefArtifactUrl,
      action: hasPendingBriefAsk ? "brief_act" : null,
      passHead: null,
      hasHistory: false,
      blocks: briefBlocks.length > 0 ? briefBlocks : null,
    });
    coveredAgentIds.add(agent.id);
  }

  // 6. Recent completed builder gates from today not already represented by an agent.
  if (builder?.reachable) {
    for (const gate of builder.recentGates ?? []) {
      if (gate.agentId && coveredAgentIds.has(gate.agentId)) continue;
      // Round ended timestamp to the nearest minute so relative agoMinutes stays stable across ticks.
      const endedMs = Math.floor((nowMs - gate.agoMinutes * 60_000) / 60_000) * 60_000;
      if (endedMs < dayStartMs) continue;
      const containerKey = normalizeProjectKey(gate.project);
      if (projectFilter && containerKey !== projectFilter) continue;

      const ranPart = gate.ranMinutes != null ? ` · ${Math.round(gate.ranMinutes)}m` : "";
      const gateKey = uniqueKey(`gate:${gate.project}:${gate.lane ?? "default"}:${gate.title}`);
      cards.push({
        key: gateKey,
        bucket: "done_today",
        priority: 30,
        containerKey,
        containerLabel: gate.project,
        actor: { name: "Builder Gate", badge: gate.lane, kind: "station" },
        title: gate.title,
        subtitle: null,
        context: gate.lane,
        statusLine: `${gate.ok ? "Gate passed" : "Gate failed"}${ranPart}`,
        statusTone: gate.ok ? "success" : "danger",
        receipt: gate.outcome || (gate.ok ? "Verification gate passed." : "Verification gate failed."),
        receiptSource: "status",
        activityMs: endedMs,
        workStartedAtMs:
          gate.ranMinutes != null && Number.isFinite(gate.ranMinutes) && gate.ranMinutes > 0
            ? Math.max(0, endedMs - Math.round(gate.ranMinutes) * 60_000)
            : null,
        waitingSinceMs: null,
        ageText: formatAgeMs(endedMs, nowMs),
        unseen: false,
        canCheck: false,
        checkedAtMs: null,
        agentId: gate.agentId,
        runId: null,
        issueRef: null,
        issueId: null,
        prUrl: null,
        artifactUrl: null,
        action: null,
        passHead: null,
        hasHistory: false,
      });
    }
  }

  // Deterministic Toyota Pass ordering:
  // - Waiting buckets (`needs_you`, `ready_to_check`): urgency priority first, then FIFO (oldest waiting first).
  // - Active (`in_progress`): Jidoka stalled items first, then priority, then newest activity.
  // - Done (`done_today`): priority, then newest activity first.
  const timingByKey = new Map<string, ReturnType<typeof deriveCardTiming>>();
  for (const card of cards) {
    timingByKey.set(card.key, deriveCardTiming(card, nowMs));
  }

  cards.sort((a, b) => {
    const bucketDiff = CATCHUP_BUCKETS.indexOf(a.bucket) - CATCHUP_BUCKETS.indexOf(b.bucket);
    if (bucketDiff !== 0) return bucketDiff;

    if (a.bucket === "in_progress") {
      const aStalled = timingByKey.get(a.key)?.isStalled ? 0 : 1;
      const bStalled = timingByKey.get(b.key)?.isStalled ? 0 : 1;
      if (aStalled !== bStalled) return aStalled - bStalled;
    }

    if (a.priority !== b.priority) return a.priority - b.priority;

    if (a.bucket === "needs_you" || a.bucket === "ready_to_check") {
      const aWait = timingByKey.get(a.key)?.waitMs ?? -1;
      const bWait = timingByKey.get(b.key)?.waitMs ?? -1;
      if (bWait !== aWait) return bWait - aWait;
    } else if (b.activityMs !== a.activityMs) {
      return b.activityMs - a.activityMs;
    }

    return a.title.localeCompare(b.title);
  });

  const byBucket: Record<CatchupBucket, CatchupCard[]> = {
    needs_you: [],
    ready_to_check: [],
    in_progress: [],
    done_today: [],
  };
  for (const card of cards) {
    byBucket[card.bucket].push(card);
  }

  const counts: Record<CatchupBucket, number> = {
    needs_you: byBucket.needs_you.length,
    ready_to_check: byBucket.ready_to_check.length,
    in_progress: byBucket.in_progress.length,
    done_today: byBucket.done_today.length,
  };

  let oldestWaiting: CatchupOldestWaiting | null = null;
  for (const card of [...byBucket.needs_you, ...byBucket.ready_to_check]) {
    const timing = timingByKey.get(card.key);
    if (!timing || timing.waitMs === null) continue;
    if (!oldestWaiting || timing.waitMs > oldestWaiting.waitMs) {
      oldestWaiting = {
        bucket: card.bucket as "needs_you" | "ready_to_check",
        waitMs: timing.waitMs,
        agingTier: timing.agingTier,
        label: timing.waitMs < 60_000 ? "now" : formatDurationCompact(timing.waitMs),
      };
    }
  }

  let stalledActiveCount = 0;
  for (const card of byBucket.in_progress) {
    if (timingByKey.get(card.key)?.isStalled) stalledActiveCount += 1;
  }

  const stoppedCount = byBucket.needs_you.filter((c) => c.statusTone === "danger").length;

  return {
    cards,
    byBucket,
    counts,
    catchupCount: counts.needs_you + counts.ready_to_check + counts.in_progress,
    unseenCount: cards.filter((c) => c.unseen).length,
    hasPersonaActors: cards.some((c) => c.actor?.kind === "persona"),
    nowMs,
    stoppedCount,
    waitingCount: counts.needs_you + counts.ready_to_check,
    oldestWaiting,
    stalledActiveCount,
  };
}

/**
 * Filters a built CatchupBoardModel to a single container key without re-running
 * full board assembly, keeping header/filter/board counts strictly unified.
 */
export function filterCatchupBoardModel(
  model: CatchupBoardModel,
  containerKey: string | null,
  visible?: ReadonlySet<string>,
): CatchupBoardModel {
  if (!containerKey && !visible) return model;
  const cards = model.cards.filter(c => (!containerKey || c.containerKey === containerKey) && (!visible || visible.has(c.key)));
  const byBucket: Record<CatchupBucket, CatchupCard[]> = {
    needs_you: [],
    ready_to_check: [],
    in_progress: [],
    done_today: [],
  };
  for (const card of cards) byBucket[card.bucket].push(card);
  const counts: Record<CatchupBucket, number> = {
    needs_you: byBucket.needs_you.length,
    ready_to_check: byBucket.ready_to_check.length,
    in_progress: byBucket.in_progress.length,
    done_today: byBucket.done_today.length,
  };
  let oldestWaiting: CatchupOldestWaiting | null = null;
  for (const card of [...byBucket.needs_you, ...byBucket.ready_to_check]) {
    const timing = deriveCardTiming(card, model.nowMs);
    if (timing.waitMs === null) continue;
    if (!oldestWaiting || timing.waitMs > oldestWaiting.waitMs) {
      oldestWaiting = {
        bucket: card.bucket as "needs_you" | "ready_to_check",
        waitMs: timing.waitMs,
        agingTier: timing.agingTier,
        label: timing.waitMs < 60_000 ? "now" : formatDurationCompact(timing.waitMs),
      };
    }
  }
  let stalledActiveCount = 0;
  for (const card of byBucket.in_progress) {
    if (deriveCardTiming(card, model.nowMs).isStalled) stalledActiveCount += 1;
  }
  const stoppedCount = byBucket.needs_you.filter((c) => c.statusTone === "danger").length;
  return {
    cards,
    byBucket,
    counts,
    catchupCount: counts.needs_you + counts.ready_to_check + counts.in_progress,
    unseenCount: cards.filter((c) => c.unseen).length,
    hasPersonaActors: cards.some((c) => c.actor?.kind === "persona"),
    nowMs: model.nowMs,
    stoppedCount,
    waitingCount: counts.needs_you + counts.ready_to_check,
    oldestWaiting,
    stalledActiveCount,
  };
}

/**
 * Summarizes active/waiting containers directly from a CatchupBoardModel so the
 * Now project filter strip shares one exact source of truth with the board.
 */
export function summarizeCatchupProjects(
  model: Pick<CatchupBoardModel, "cards">,
  includeHistory=false,
): readonly CatchupProjectSummary[] {
  const map = new Map<
    string,
    {
      label: string;
      historyCount: number;
      stoppedCount: number;
      needsYouCount: number;
      readyToCheckCount: number;
      inProgressCount: number;
    }
  >();
  for (const card of model.cards) {
    if (!includeHistory && card.bucket === "done_today") continue;
    let entry = map.get(card.containerKey);
    if (!entry) {
      entry = {
        label: card.containerLabel,
        historyCount:0,
        stoppedCount: 0,
        needsYouCount: 0,
        readyToCheckCount: 0,
        inProgressCount: 0,
      };
      map.set(card.containerKey, entry);
    }
    if(card.bucket==="done_today") entry.historyCount++;
    if (card.bucket === "needs_you") {
      entry.needsYouCount += 1;
      if (card.statusTone === "danger") entry.stoppedCount += 1;
    } else if (card.bucket === "ready_to_check") {
      entry.readyToCheckCount += 1;
    } else if (card.bucket === "in_progress") {
      entry.inProgressCount += 1;
    }
  }
  const out: CatchupProjectSummary[] = [];
  for (const [key, entry] of map.entries()) {
    out.push({
      key,
      label: entry.label,
      ...(includeHistory ? {historyCount:entry.historyCount}:{}),
      stoppedCount: entry.stoppedCount,
      needsYouCount: entry.needsYouCount,
      readyToCheckCount: entry.readyToCheckCount,
      inProgressCount: entry.inProgressCount,
      waitingCount: entry.needsYouCount + entry.readyToCheckCount,
    });
  }
  out.sort(
    (a, b) =>
      b.stoppedCount - a.stoppedCount ||
      b.needsYouCount - a.needsYouCount ||
      b.readyToCheckCount - a.readyToCheckCount ||
      b.inProgressCount - a.inProgressCount ||
      a.label.localeCompare(b.label),
  );
  return out;
}

/**
 * Groups Catch-up cards into horizontal swim lanes (by container/project or by persona/actor),
 * sorting lanes with `Needs you` and `Ready to check` work to the top.
 */
export function groupCatchupCards(
  cards: readonly CatchupCard[],
  groupBy: CatchupGroupBy,
): readonly CatchupLane[] {
  if (groupBy === "priority") {
    const byBucket: Record<CatchupBucket, CatchupCard[]> = {
      needs_you: [],
      ready_to_check: [],
      in_progress: [],
      done_today: [],
    };
    for (const card of cards) byBucket[card.bucket].push(card);
    return [
      {
        key: "all",
        label: "All work",
        kind: "priority",
        cards,
        byBucket,
        counts: {
          needs_you: byBucket.needs_you.length,
          ready_to_check: byBucket.ready_to_check.length,
          in_progress: byBucket.in_progress.length,
          done_today: byBucket.done_today.length,
        },
        attentionCount: byBucket.needs_you.length + byBucket.ready_to_check.length,
      },
    ];
  }

  const map = new Map<string, { label: string; cards: CatchupCard[] }>();
  for (const card of cards) {
    const key =
      groupBy === "actor"
        ? `actor:${(card.actor?.name ?? "Unassigned").toLowerCase()}`
        : card.containerKey;
    const label =
      groupBy === "actor" ? card.actor?.name ?? "Unassigned" : card.containerLabel;
    const existing = map.get(key);
    if (existing) existing.cards.push(card);
    else map.set(key, { label, cards: [card] });
  }

  const lanes: CatchupLane[] = [];
  for (const [key, entry] of map.entries()) {
    const byBucket: Record<CatchupBucket, CatchupCard[]> = {
      needs_you: [],
      ready_to_check: [],
      in_progress: [],
      done_today: [],
    };
    for (const card of entry.cards) byBucket[card.bucket].push(card);
    lanes.push({
      key,
      label: entry.label,
      kind: groupBy,
      cards: entry.cards,
      byBucket,
      counts: {
        needs_you: byBucket.needs_you.length,
        ready_to_check: byBucket.ready_to_check.length,
        in_progress: byBucket.in_progress.length,
        done_today: byBucket.done_today.length,
      },
      attentionCount: byBucket.needs_you.length + byBucket.ready_to_check.length,
    });
  }

  lanes.sort((a, b) => {
    if (b.counts.needs_you !== a.counts.needs_you) return b.counts.needs_you - a.counts.needs_you;
    if (b.counts.ready_to_check !== a.counts.ready_to_check) {
      return b.counts.ready_to_check - a.counts.ready_to_check;
    }
    if (b.counts.in_progress !== a.counts.in_progress) {
      return b.counts.in_progress - a.counts.in_progress;
    }
    return a.label.localeCompare(b.label);
  });

  return lanes;
}

/**
 * Lists recent non-closed agent IDs that should be passed to `order-up.catchup.state`
 * for lazy tail-receipt backfill when the server hasn't captured a turn hook yet.
 */
export function selectReceiptBackfillAgentIds(
  agents: readonly AndonAgentInput[],
  nowMs: number,
  localDayStartMs?: number,
  limit = 24,
): string[] {
  const dayStart = localDayStartMs ?? startOfLocalDayMs(nowMs);
  return agents
    .filter((agent) => {
      if (agent.status === "closed") return false;
      if (agent.requiresAttention || agent.status === "error") return true;
      const ts = parseIsoMs(agent.lastActivityAt);
      return ts >= dayStart;
    })
    .sort((a, b) => parseIsoMs(b.lastActivityAt) - parseIsoMs(a.lastActivityAt))
    .slice(0, limit)
    .map((agent) => agent.id);
}
