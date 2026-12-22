// Pure view-model helpers for Paseo-native order up plugin surfaces:
// sidebar entry routing, sidebar ticket Andon lamps, AgentWorkstream gate context,
// and tap-to-open-chat Builder Work-in-Motion rows. Zero SDK imports.

import type {
  BuilderGateItem,
  BuilderPhase,
  BuilderPulse,
  BuilderSummary,
} from "../shared/builder-board";
import type { FastRunsResult } from "../shared/ops-api";
import { normalizeHostAlias } from "../shared/host";
import type { AndonSignal } from "./andon-view";
import { signalSpec } from "./andon-view";
import { activeTurn, signal as rowSignal, working, type Agent, type Row } from "./board-view";

// Older controllers include open PRs and publication decisions in "active".
// A newer controller sends global totals even when the response is paginated.
export function managedRunActivity(data: FastRunsResult) {
  const active = data.runs.filter(r => r.active && !["pr_open", "ready", "publication_attention"].includes(r.stage));
  const awaiting = data.runs.filter(r => r.stage === "pr_open");
  return {
    active,
    awaiting,
    activeCount: data.open_pr_runs == null ? active.length : data.active_runs,
    awaitingCount: data.open_pr_runs ?? awaiting.length,
  };
}

export const ORDER_UP_TABS = ["Now", "Builder", "Evals", "Health", "Providers"] as const;
export const ORDER_UP_TABS_WITH_FLEET = ["Now", "Builder", "Evals", "Health", "Providers", "Fleet"] as const;
export type OrderUpTab = (typeof ORDER_UP_TABS_WITH_FLEET)[number];
export const DEFAULT_ORDER_UP_TAB = "Now" as const;

export function visibleOrderUpTabs(fleetEnabled: boolean): readonly OrderUpTab[] {
  return fleetEnabled ? ORDER_UP_TABS_WITH_FLEET : ORDER_UP_TABS;
}

export function parseOrderUpTab(
  raw: string | undefined,
  fleetEnabled = false,
): OrderUpTab | null {
  if (
    raw === "Now" ||
    raw === "Builder" ||
    raw === "Evals" ||
    raw === "Health" ||
    raw === "Providers"
  ) {
    return raw;
  }
  if (raw === "Fleet" && fleetEnabled) return "Fleet";
  return null;
}

export type EntryTab = typeof DEFAULT_ORDER_UP_TAB;

/** Clicking the `order up` sidebar row always lands on `Now`. */
export function resolveOrderUpEntryTab(_attentionCount = 0): EntryTab {
  return DEFAULT_ORDER_UP_TAB;
}

/**
 * Compact label for Paseo's `order up` sidebar header row.
 * Always keeps `order up` visible so the row stays clearly identified under Paseo's
 * Plugins section; in multi-host / aliased sessions, includes the host alias before any
 * live attention or coding/gating counts (`order up · <alias> · 2 at the pass · 3 coding`).
 */
export function orderUpRowLabel(
  attentionCount: number,
  pulse: BuilderPulse | null,
  hostAlias?: string | null,
): string {
  const details: string[] = [];
  if (attentionCount > 0) {
    details.push(`${attentionCount} at the pass`);
  }
  if (pulse) {
    const gatingWord = pulse.exclusive && pulse.gating > 0 ? "whole" : "gating";
    if (pulse.coding > 0) {
      details.push(`${pulse.coding} coding`);
      if (attentionCount === 0 && pulse.gating > 0) {
        details.push(`${pulse.gating} ${gatingWord}`);
      }
    } else if (pulse.gating > 0) {
      details.push(`${pulse.gating} ${gatingWord}`);
    } else if (pulse.queued > 0) {
      details.push(`${pulse.blocked ? "⊘ " : ""}${pulse.queued} queued`);
    } else if (pulse.provisioning) {
      details.push(`${pulse.provisioning} provisioning`);
    } else if (pulse.other) {
      details.push(`${pulse.other} other running`);
    }
  }
  const alias = normalizeHostAlias(hostAlias);
  return alias
    ? ["order up", alias, ...details].join(" · ")
    : ["order up", ...details].join(" · ");
}

/** Format an ISO controller timestamp as concise local HH:MM for footers. */
export function formatObservedTime(raw: string | null | undefined): string | null {
  if (!raw) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const parsed = Date.parse(trimmed);
  if (!Number.isFinite(parsed)) return trimmed;
  return new Date(parsed).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

export type SidebarTicketSummary = {
  signal: AndonSignal;
  symbol: string;
  stageLabel: string | null;
  activeCount: number;
  rank: number;
};

const SIGNAL_RANK: Record<AndonSignal, number> = {
  stopped: 0,
  decision: 1,
  moving: 2,
  waiting: 3,
  idle: 4,
};

/** Summarize a ticket's live threads + board row into a single sidebar Andon lamp + sort rank. */
export function summarizeSidebarTicket(
  threads: readonly Agent[],
  row: (Row & { status?: string | null }) | null,
): SidebarTicketSummary {
  let best: AndonSignal = "idle";
  let activeCount = 0;

  const promote = (next: AndonSignal) => {
    if (SIGNAL_RANK[next] < SIGNAL_RANK[best]) best = next;
  };

  for (const agent of threads) {
    if (agent.status === "error") {
      promote("stopped");
      activeCount += 1;
    } else if (agent.requiresAttention) {
      promote("decision");
      activeCount += 1;
    } else if (activeTurn(agent)) {
      promote("moving");
      activeCount += 1;
    } else if (working(agent)) {
      promote("waiting");
      activeCount += 1;
    }
  }

  let stageLabel: string | null = null;
  if (row) {
    const shown = rowSignal(row);
    stageLabel = shown.label;
    if (row.needsYou) {
      promote("decision");
    } else if (row.track.stage === "coding" || row.track.stage === "verifying" || row.track.stage === "review") {
      promote("moving");
    } else if (row.track.stage === "shaping") {
      promote("waiting");
    }
  }

  return {
    signal: best,
    symbol: signalSpec(best).symbol,
    stageLabel,
    activeCount,
    rank: SIGNAL_RANK[best],
  };
}

export type AgentBuilderActivity =
  | {
      kind: "running";
      slotLabel: string;
      exclusive: boolean;
      item: BuilderGateItem;
    }
  | {
      kind: "queued";
      position: number;
      blocked: boolean;
      summary: string | null;
      item: BuilderGateItem;
    };

function matchesGate(
  item: BuilderGateItem,
  agentId: string,
  issueRef: string | null,
  runId: string | null,
): boolean {
  if (item.agentId && item.agentId === agentId) return true;
  if (runId && item.run && item.run === runId) return true;
  if (issueRef && item.issueRef && item.issueRef === issueRef) return true;
  return false;
}

/** Match an agent chat (by agentId, runId, or issueRef) against live builder gate state. */
export function findAgentBuilderActivity(
  builder: BuilderSummary | undefined,
  agentId: string,
  issueRef: string | null,
  runId: string | null,
): AgentBuilderActivity | null {
  if (!builder || !builder.reachable) return null;

  if (builder.layout?.mode === "exclusive") {
    for (const item of builder.layout.items) {
      if (matchesGate(item, agentId, issueRef, runId)) {
        return { kind: "running", slotLabel: "Whole builder", exclusive: true, item };
      }
    }
  } else if (builder.layout?.mode === "shared") {
    for (let i = 0; i < builder.layout.slots.length; i += 1) {
      const slot = builder.layout.slots[i];
      if (slot && matchesGate(slot, agentId, issueRef, runId)) {
        return { kind: "running", slotLabel: `Slot ${i + 1}`, exclusive: false, item: slot };
      }
    }
  }

  for (let i = 0; i < builder.waitingGates.length; i += 1) {
    const item = builder.waitingGates[i];
    if (matchesGate(item, agentId, issueRef, runId)) {
      const pos = item.queuePosition ?? i + 1;
      return {
        kind: "queued",
        position: pos,
        blocked: pos === 1 && builder.gateBlocked,
        summary: item.displayReason ?? (pos === 1 ? builder.nextWaitSummary : null) ?? item.reason,
        item,
      };
    }
  }

  return null;
}

export type WorkInMotionRow = {
  key: string;
  issueRef: string | null;
  project: string | null;
  place: string | null;
  title: string;
  signal: AndonSignal;
  inCoding: boolean;
  codingMinutes: number | null;
  queuePosition: number | null;
  queueBlocked: boolean;
  queueMinutes: number | null;
  gateLabel: string | null;
  gateMinutes: number | null;
  exclusive: boolean;
  phases: readonly BuilderPhase[];
  agentId: string | null;
  provider: string | null;
  model: string | null;
  refiredFromGate: boolean;
  lastFailedGateOutcome: string | null;
};

function findRecentGateFailure(
  builder: BuilderSummary,
  agentId: string | null,
  project: string | null,
  phases: readonly BuilderPhase[],
): { refiredFromGate: boolean; lastFailedGateOutcome: string | null } {
  const latestFinishedPhase = [...phases]
    .reverse()
    .find((p) => p.state === "done" || p.state === "failed" || p.state === "stopped");
  if (latestFinishedPhase?.state === "failed") {
    return { refiredFromGate: true, lastFailedGateOutcome: `${latestFinishedPhase.title} failed` };
  }
  const byAgent = agentId
    ? builder.recentGates.find((g) => g.agentId && g.agentId === agentId)
    : undefined;
  const latestMatching =
    byAgent ??
    (project
      ? builder.recentGates.find(
          (g) => g.project === project && (!agentId || !g.agentId || g.agentId === agentId),
        )
      : undefined);
  if (latestMatching && !latestMatching.ok) {
    return {
      refiredFromGate: true,
      lastFailedGateOutcome: latestMatching.outcome || "gate failed",
    };
  }
  return { refiredFromGate: false, lastFailedGateOutcome: null };
}

/** Build a deduplicated, tap-to-open-chat list of live work items across Coding -> Queue -> Gate. */
export function buildWorkInMotion(builder: BuilderSummary | undefined): WorkInMotionRow[] {
  if (!builder || !builder.reachable) return [];

  const codingIssues = new Set(
    builder.codingUnits.map((u) => u.issueRef).filter((x): x is string => Boolean(x)),
  );
  const codingProjects = new Set(
    builder.codingUnits.map((u) => u.project).filter((x): x is string => Boolean(x)),
  );
  const codingAgentByIssue = new Map<string, string>();
  const codingAgentByProject = new Map<string, string>();
  const codingProviderByAgent = new Map<string, { provider: string | null; model: string | null }>();
  const codingMinutesByAgent = new Map<string, number>();
  const codingMinutesByIssue = new Map<string, number>();
  const codingMinutesByProject = new Map<string, number>();
  for (const unit of builder.codingUnits) {
    for (const a of unit.agents) {
      if (!codingProviderByAgent.has(a.id)) {
        codingProviderByAgent.set(a.id, { provider: a.provider ?? null, model: a.model ?? null });
      }
      if (unit.minutes !== null && !codingMinutesByAgent.has(a.id)) {
        codingMinutesByAgent.set(a.id, unit.minutes);
      }
    }
    if (unit.minutes !== null) {
      if (unit.issueRef && !codingMinutesByIssue.has(unit.issueRef)) {
        codingMinutesByIssue.set(unit.issueRef, unit.minutes);
      }
      if (unit.project && !codingMinutesByProject.has(unit.project)) {
        codingMinutesByProject.set(unit.project, unit.minutes);
      }
    }
    const firstAgent = unit.agents[0]?.id;
    if (!firstAgent) continue;
    if (unit.issueRef && !codingAgentByIssue.has(unit.issueRef)) {
      codingAgentByIssue.set(unit.issueRef, firstAgent);
    }
    if (unit.project && !codingAgentByProject.has(unit.project)) {
      codingAgentByProject.set(unit.project, firstAgent);
    }
  }

  const resolveCodingMinutes = (item: BuilderGateItem, agentId: string | null): number | null => {
    if (agentId && codingMinutesByAgent.has(agentId)) return codingMinutesByAgent.get(agentId) ?? null;
    if (item.issueRef) return codingMinutesByIssue.get(item.issueRef) ?? null;
    return codingMinutesByProject.get(item.project) ?? null;
  };

  const resolveGateAgentMeta = (
    item: BuilderGateItem,
    agentId: string | null,
  ): { provider: string | null; model: string | null } => {
    const linked = agentId ? codingProviderByAgent.get(agentId) : undefined;
    return {
      provider: item.agentProvider ?? linked?.provider ?? null,
      model: item.agentModel ?? linked?.model ?? null,
    };
  };

  const rows: WorkInMotionRow[] = [];

  const pushGate = (item: BuilderGateItem, gateLabel: string, exclusive: boolean, idx: number) => {
    const inCoding = Boolean(
      (item.issueRef && codingIssues.has(item.issueRef)) ||
        (!item.issueRef && codingProjects.has(item.project)),
    );
    const agentId =
      item.agentId ??
      (item.issueRef ? codingAgentByIssue.get(item.issueRef) ?? null : null) ??
      (!item.issueRef ? codingAgentByProject.get(item.project) ?? null : null);
    const codingMinutes = resolveCodingMinutes(item, agentId);
    const meta = resolveGateAgentMeta(item, agentId);
    const refire = findRecentGateFailure(builder, agentId, item.project, item.phases);
    rows.push({
      key: `gate:${exclusive ? "excl" : idx}:${item.project}:${item.title}`,
      issueRef: item.issueRef,
      project: item.project,
      place: item.place,
      title: item.title,
      signal: item.signal,
      inCoding,
      codingMinutes,
      queuePosition: null,
      queueBlocked: false,
      queueMinutes: item.queuedMinutes ?? null,
      gateLabel,
      gateMinutes: item.minutes,
      exclusive,
      phases: item.phases,
      agentId,
      provider: meta.provider,
      model: meta.model,
      ...refire,
    });
  };

  if (builder.layout?.mode === "exclusive") {
    builder.layout.items.forEach((item, idx) => pushGate(item, "Whole builder", true, idx));
  } else if (builder.layout?.mode === "shared") {
    builder.layout.slots.forEach((slot, idx) => {
      if (slot) pushGate(slot, `Slot ${idx + 1}`, false, idx);
    });
  }

  builder.waitingGates.forEach((item, idx) => {
    const pos = item.queuePosition ?? idx + 1;
    const inCoding = Boolean(
      (item.issueRef && codingIssues.has(item.issueRef)) ||
        (!item.issueRef && codingProjects.has(item.project)),
    );
    const agentId =
      item.agentId ??
      (item.issueRef ? codingAgentByIssue.get(item.issueRef) ?? null : null) ??
      (!item.issueRef ? codingAgentByProject.get(item.project) ?? null : null);
    const codingMinutes = resolveCodingMinutes(item, agentId);
    const meta = resolveGateAgentMeta(item, agentId);
    const refire = findRecentGateFailure(builder, agentId, item.project, item.phases);
    rows.push({
      key: `wait:${pos}:${item.project}:${item.title}`,
      issueRef: item.issueRef,
      project: item.project,
      place: item.place,
      title: item.title,
      signal: item.signal,
      inCoding,
      codingMinutes,
      queuePosition: pos,
      queueBlocked: pos === 1 && builder.gateBlocked,
      queueMinutes: item.minutes,
      gateLabel: null,
      gateMinutes: null,
      exclusive: item.lane === "exclusive",
      phases: item.phases,
      agentId,
      provider: meta.provider,
      model: meta.model,
      ...refire,
    });
  });

  for (const unit of builder.codingUnits) {
    const alreadyShown = rows.some(
      (r) =>
        (unit.issueRef && r.issueRef === unit.issueRef) ||
        (!unit.issueRef && unit.project && r.project === unit.project),
    );
    if (alreadyShown) continue;
    const firstAgent = unit.agents[0];
    const agentId = firstAgent?.id ?? null;
    const refire = findRecentGateFailure(builder, agentId, unit.project, unit.phases);
    rows.push({
      key: `coding:${unit.key}`,
      issueRef: unit.issueRef,
      project: unit.project,
      place: unit.place,
      title: unit.title,
      signal: unit.signal,
      inCoding: true,
      codingMinutes: unit.minutes,
      queuePosition: null,
      queueBlocked: false,
      queueMinutes: null,
      gateLabel: null,
      gateMinutes: null,
      exclusive: false,
      phases: unit.phases,
      agentId,
      provider: firstAgent?.provider ?? null,
      model: firstAgent?.model ?? null,
      ...refire,
    });
  }

  return rows;
}
