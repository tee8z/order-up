// Pure Japanese-manufacturing (Andon / Mieruka) view model for the Paseo order up screen.
// Keeps all classification, project unification, builder correlation, deduplication, and
// priority sorting free of SDK/React imports so every behavior is unit-testable in Node.

import type {
  BuilderRecentGate,
  BuilderSummary,
  BuilderWitnessAlert,
  BuilderWorkUnit,
} from "../shared/builder-board";
import type { Attention, Workstream, OrderUpBoard } from "../shared/workstreams";
import {
  extractActorMetadata,
  extractChannelLabelMetadata,
  type CatchupActor,
} from "../shared/catchup";
import { attempts, filedUnder, FORMER_RUN_LABEL, RUN_LABEL } from "./board-view";
import {visiblePassRows,needsApproval,normalizeProjectKey,type GitQueueEntry} from "./catchup-view";
import { formatProviderModel } from "./provider-format";

export type AndonSignal = "stopped" | "decision" | "moving" | "waiting" | "idle";
export type AndonTone = "danger" | "warning" | "accent" | "success" | "muted";

export type SignalSpec = {
  readonly signal: AndonSignal;
  readonly symbol: string;
  readonly word: string;
  readonly tone: AndonTone;
};

export const SIGNAL_SPECS: Readonly<Record<AndonSignal, SignalSpec>> = {
  stopped: { signal: "stopped", symbol: "■", word: "Stopped", tone: "danger" },
  decision: { signal: "decision", symbol: "!", word: "Your call", tone: "warning" },
  moving: { signal: "moving", symbol: "▶", word: "Moving", tone: "accent" },
  waiting: { signal: "waiting", symbol: "▽", word: "Queued", tone: "muted" },
  idle: { signal: "idle", symbol: "✓", word: "Clear", tone: "success" },
};

const SIGNAL_RANK: Readonly<Record<AndonSignal, number>> = {
  stopped: 0,
  decision: 1,
  moving: 2,
  waiting: 3,
  idle: 4,
};

export function signalRank(signal: AndonSignal): number {
  return SIGNAL_RANK[signal];
}

export function signalSpec(signal: AndonSignal): SignalSpec {
  return SIGNAL_SPECS[signal];
}

export type AndonProjectInput = {
  readonly id: string;
  readonly displayName: string;
  readonly rootPath: string;
};

export type AndonWorkspaceInput = {
  readonly id: string;
  readonly projectId: string | null;
  /** Null when the workspace belongs to no project (Paseo 0.22 and later). */
  readonly projectDisplayName: string | null;
  readonly directory: string;
  readonly name: string;
  readonly title: string | null;
  readonly branch: string | null;
  readonly indicator: string;
};

export type AndonAgentInput = {
  readonly id: string;
  readonly workspaceId: string;
  readonly provider: string;
  readonly model: string | null;
  readonly status: string;
  readonly requiresAttention: boolean;
  readonly attentionReason: string | null;
  readonly backgroundWorkCount: number;
  readonly title: string | null;
  readonly cwd: string;
  readonly lastActivityAt: string | null;
  readonly runId: string | null;
  readonly issueRef: string | null;
  readonly projectLabel: string | null;
  readonly orderUpTitle: string | null;
  readonly isRunWorker: boolean;
  /** Optional persona/actor metadata stamped by Ghost Kitchen or companion plugins. */
  readonly actor?: CatchupActor | null;
  /** Optional channel display label stamped by Ghost Kitchen (e.g. `#ops`). */
  readonly channelLabel?: string | null;
};

export type VerificationConfidence = {
  readonly tone: "success" | "warning" | "danger";
  readonly label: string;
};

export type AttentionCard = {
  readonly section?: Attention["section"];
  readonly key: string;
  readonly kind: "agent" | "run" | "stale_gate" | "witness";
  readonly signal: "stopped" | "decision";
  readonly badgeLabel: string;
  readonly priority: number;
  readonly projectKey: string;
  readonly projectLabel: string;
  readonly healthProject?: string | null;
  readonly context: string | null;
  readonly title: string;
  readonly subtitle: string | null;
  readonly reason: string;
  readonly meta: string | null;
  readonly confidence?: VerificationConfidence | null;
  readonly ageText: string | null;
  readonly sortTimeMs: number;
  readonly agentId: string | null;
  readonly runId: string | null;
  readonly issueRef: string | null;
  readonly issueId: number | null;
  readonly action: Attention["action"] | null;
  readonly hasHistory: boolean;
  readonly watcherFingerprint?: string | null;
};

export type InFlightRow = {
  readonly key: string;
  readonly signal: "moving" | "waiting";
  readonly station?: "working" | "queued" | "verifying";
  readonly sortOrder: number;
  readonly queuePosition: number | null;
  readonly projectKey: string;
  readonly projectLabel: string;
  readonly title: string;
  readonly context: string | null;
  readonly statusLabel: string;
  readonly providerLabel?: string | null;
  readonly detail: string | null;
  readonly witness?: { readonly tone: "danger" | "warning"; readonly label: string } | null;
  readonly ageText: string | null;
  readonly agentId: string | null;
  readonly issueRef: string | null;
  readonly runId: string | null;
};

export type ProjectTile = {
  readonly key: string;
  readonly label: string;
  readonly signal: AndonSignal;
  readonly stoppedCount: number;
  readonly decisionCount: number;
  readonly movingCount: number;
  readonly waitingCount: number;
  readonly attentionCount: number;
  readonly activeCount: number;
};

export type AndonBoardModel = {
  readonly overallSignal: AndonSignal;
  readonly stoppedCount: number;
  readonly decisionCount: number;
  readonly needsYouCount: number;
  readonly movingCount: number;
  readonly waitingCount: number;
  readonly projects: readonly ProjectTile[];
  readonly activeProjects: readonly ProjectTile[];
  readonly clearProjects: readonly ProjectTile[];
  readonly attention: readonly AttentionCard[];
  readonly inFlight: readonly InFlightRow[];
};

// Compact deterministic JSON projections for Paseo's useProjects/useWorkspaces/useAgents groupBy.
export function encodeProjectGroup(project: {
  readonly ref: { readonly id: string };
  readonly displayName: string;
  readonly rootPath: string;
}): string {
  return JSON.stringify([project.ref.id, project.displayName, project.rootPath]);
}

export function decodeProjects(groups: readonly { readonly key: string }[]): AndonProjectInput[] {
  const out: AndonProjectInput[] = [];
  for (const group of groups) {
    try {
      const [id, displayName, rootPath] = JSON.parse(group.key) as [string, string, string];
      out.push({ id, displayName, rootPath });
    } catch {
      // Ignore malformed group keys.
    }
  }
  return out;
}

export function encodeWorkspaceGroup(workspace: {
  readonly id: string;
  readonly projectId: string | null;
  readonly projectDisplayName: string | null;
  readonly directory: string;
  readonly name: string;
  readonly title: string | null;
  readonly branch: string | null;
  readonly indicator: string;
}): string {
  return JSON.stringify([
    workspace.id,
    workspace.projectId,
    workspace.projectDisplayName,
    workspace.directory,
    workspace.name,
    workspace.title,
    workspace.branch,
    workspace.indicator,
  ]);
}

export function decodeWorkspaces(groups: readonly { readonly key: string }[]): AndonWorkspaceInput[] {
  const out: AndonWorkspaceInput[] = [];
  for (const group of groups) {
    try {
      const [id, projectId, projectDisplayName, directory, name, title, branch, indicator] =
        JSON.parse(group.key) as [
          string,
          string | null,
          string | null,
          string,
          string,
          string | null,
          string | null,
          string,
        ];
      out.push({ id, projectId, projectDisplayName, directory, name, title, branch, indicator });
    } catch {
      // Ignore malformed group keys.
    }
  }
  return out;
}

function decodeLabel(value: string | undefined): string | null {
  if (!value) return null;
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

export function encodeAgentGroup(agent: {
  readonly id: string;
  readonly workspaceId: string;
  readonly provider: string;
  readonly model: string | null;
  readonly status: string;
  readonly requiresAttention: boolean;
  readonly attentionReason: string | null;
  readonly backgroundWork?: { readonly count: number };
  readonly title: string | null;
  readonly cwd: string;
  readonly lastActivityAt: string;
  readonly labels: Readonly<Record<string, string>>;
  readonly metadata?: Readonly<Record<string, unknown>>;
}): string {
  const runId = agent.labels[RUN_LABEL] || agent.labels[FORMER_RUN_LABEL] || null;
  const issueRef = agent.labels["order-up.workstream"] || filedUnder(agent) || null;
  const projectLabel = decodeLabel(agent.labels["order-up.project"]);
  const orderUpTitle = decodeLabel(agent.labels["order-up.title"]);
  const role = agent.labels["order-up.role"] || agent.labels["kitchen.role"];
  const isRunWorker = Boolean(
    runId &&
      (agent.labels["order-up.session"] || agent.labels["kitchen.session"]) &&
      role &&
      role !== "builder-watcher",
  );
  // Omit ticking lastActivityAt while actively streaming so token output does not churn the board.
  const stableActivity =
    agent.status === "running" || agent.status === "initializing" ? null : agent.lastActivityAt;
  const actor = extractActorMetadata(agent.metadata);
  const channelLabel = extractChannelLabelMetadata(agent.metadata);
  return JSON.stringify([
    agent.id,
    agent.workspaceId,
    agent.provider,
    agent.model,
    agent.status,
    agent.requiresAttention,
    agent.attentionReason,
    agent.backgroundWork?.count ?? 0,
    agent.title,
    agent.cwd,
    stableActivity,
    runId,
    issueRef,
    projectLabel,
    orderUpTitle,
    isRunWorker,
    actor,
    channelLabel,
  ]);
}

export function decodeAgents(groups: readonly { readonly key: string }[]): AndonAgentInput[] {
  const out: AndonAgentInput[] = [];
  for (const group of groups) {
    try {
      const [
        id,
        workspaceId,
        provider,
        model,
        status,
        requiresAttention,
        attentionReason,
        backgroundWorkCount,
        title,
        cwd,
        lastActivityAt,
        runId,
        issueRef,
        projectLabel,
        orderUpTitle,
        isRunWorker,
        actor,
        channelLabel,
      ] = JSON.parse(group.key) as [
        string,
        string,
        string,
        string | null,
        string,
        boolean,
        string | null,
        number,
        string | null,
        string,
        string | null,
        string | null,
        string | null,
        string | null,
        string | null,
        boolean,
        CatchupActor | null | undefined,
        string | null | undefined,
      ];
      out.push({
        id,
        workspaceId,
        provider,
        model,
        status,
        requiresAttention,
        attentionReason,
        backgroundWorkCount,
        title,
        cwd,
        lastActivityAt,
        runId,
        issueRef,
        projectLabel,
        orderUpTitle,
        isRunWorker: Boolean(isRunWorker),
        ...(actor ? { actor } : {}),
        ...(channelLabel ? { channelLabel } : {}),
      });
    } catch {
      // Ignore malformed group keys.
    }
  }
  return out;
}

export function activeBuilderAgentIds(
  builder: Pick<BuilderSummary, "reachable" | "activeUnits"> | null | undefined,
): Set<string> {
  const ids = new Set<string>();
  if (!builder?.reachable) return ids;
  for (const unit of builder.activeUnits ?? []) {
    if (unit.station !== "verifying" && unit.station !== "queued") continue;
    for (const id of unit.agentIds) {
      ids.add(id);
    }
  }
  return ids;
}

// Keep the last successful snapshot on transport errors, just as Now does.
export function liveBoardData<T>(query: {
  readonly data?: T | null;
  readonly isError?: boolean;
}): T | null {
  return query.data ?? null;
}

// Whether a live Paseo agent genuinely needs a person right now.
// Agents that launch a lab-job/lab-gate and end their turn to await its completion
// notification are marked idle + attentionReason="finished" by Paseo while their gate is
// actively verifying or queued on builder; those are waiting on the builder, not on you.
export function isAgentWaitingOnOwner(
  agent: Pick<AndonAgentInput, "id" | "status" | "requiresAttention" | "attentionReason" | "isRunWorker">,
  builderAgents: ReadonlySet<string>,
  board?: Pick<OrderUpBoard, "pending"> | null,
): boolean {
  if (agent.status === "closed") return false;
  if (agent.status === "error" || (agent.requiresAttention && agent.attentionReason === "error")) {
    return true;
  }
  if (!agent.requiresAttention) return false;
  // Paseo marks each worker turn finished. The run card carries any question
  // or decision, even when several attempts and reviewers share the run.
  // Keep the thread visible when the controller board is unavailable.
  if (agent.attentionReason === "finished") {
    if (builderAgents.has(agent.id)) return false;
    if (agent.isRunWorker && board && !board.pending) return false;
  }
  return true;
}

export function formatMinutes(minutes: number | null | undefined): string | null {
  if (minutes == null || !Number.isFinite(minutes) || minutes < 0) return null;
  if (minutes < 1) return "<1m";
  if (minutes < 60) return `${Math.round(minutes)}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return `${hours}h`;
  return `${Math.floor(hours / 24)}d`;
}

export function formatAge(iso: string | null | undefined, nowMs: number): string | null {
  if (!iso) return null;
  const parsed = Date.parse(iso);
  if (!Number.isFinite(parsed)) return null;
  const minutes = Math.max(0, (nowMs - parsed) / 60_000);
  return formatMinutes(minutes);
}

function normKey(raw: string): string {
  return raw.trim().toLowerCase().replace(/[^a-z0-9]+/g, "");
}

function pathBasename(path: string | null | undefined): string | null {
  if (!path) return null;
  const parts = path.split(/[\\/]+/).filter(Boolean);
  if (!parts.length) return null;
  // Walk past `.worktrees/<name>` to recover the project folder when possible.
  const wtIndex = parts.lastIndexOf(".worktrees");
  if (wtIndex > 0) return parts[wtIndex - 1] ?? null;
  return parts[parts.length - 1] ?? null;
}

function shortRepoName(repo: string): string {
  const parts = repo.split("/").filter(Boolean);
  return parts.length >= 2 ? parts[parts.length - 1] : repo;
}

function repoOwner(repo: string): string | null {
  const parts = repo.split("/").filter(Boolean);
  return parts.length >= 2 ? parts[0] : null;
}

function cleanProvider(provider: string, model: string | null): string | null {
  return formatProviderModel(provider, model);
}

type ProjectRegistry = {
  readonly labels: Map<string, string>;
  readonly aliases: Map<string, string>;
  readonly orderUpProjectKeys: Map<string, string>;
  readonly issueRefToProject: Map<string, string>;
  readonly runIdToProject: Map<string, string>;
  readonly paseoKeys: Set<string>;
};

function createProjectRegistry(
  projects: readonly AndonProjectInput[],
  workspaces: readonly AndonWorkspaceInput[],
  board: OrderUpBoard | null | undefined,
): ProjectRegistry {
  const labels = new Map<string, string>();
  const aliases = new Map<string, string>();
  const orderUpProjectKeys = new Map<string, string>();
  const issueRefToProject = new Map<string, string>();
  const runIdToProject = new Map<string, string>();
  const paseoKeys = new Set<string>();

  const registerBucket = (key: string, label: string, fromPaseo: boolean) => {
    if (!key) return;
    if (!labels.has(key)) labels.set(key, label);
    aliases.set(key, key);
    if (fromPaseo) paseoKeys.add(key);
  };

  for (const project of projects) {
    const base = pathBasename(project.rootPath);
    const display = project.displayName.trim() || base || project.id;
    const key = normKey(display) || normKey(base ?? "") || project.id;
    registerBucket(key, display, true);
    if (base) {
      const baseKey = normKey(base);
      if (baseKey && !aliases.has(baseKey)) aliases.set(baseKey, key);
    }
  }

  for (const ws of workspaces) {
    if (ws.projectDisplayName === null) continue;
    const display = ws.projectDisplayName.trim() || ws.name.trim();
    const key = normKey(display);
    if (key) {
      registerBucket(key, display, true);
      const dirBase = pathBasename(ws.directory);
      if (dirBase) {
        const dirKey = normKey(dirBase);
        if (dirKey && !aliases.has(dirKey)) aliases.set(dirKey, key);
      }
    }
  }

  if (board && !board.pending) {
    for (const bp of board.projects) {
      // Try matching an enrolled order-up project to an existing Paseo project first.
      let matched: string | null = null;
      const candidates: string[] = [normKey(bp.label), normKey(bp.key)];
      for (const repo of bp.repositories) {
        candidates.push(normKey(shortRepoName(repo)));
        const owner = repoOwner(repo);
        if (owner) candidates.push(normKey(owner));
      }
      for (const candidate of candidates) {
        if (candidate && aliases.has(candidate)) {
          matched = aliases.get(candidate)!;
          break;
        }
      }
      const key = matched ?? (normKey(bp.label) || normKey(bp.key) || bp.key.toLowerCase());
      if (!labels.has(key)) labels.set(key, bp.label);
      orderUpProjectKeys.set(bp.key, key);
      if (!aliases.has(normKey(bp.label))) aliases.set(normKey(bp.label), key);
      if (!aliases.has(normKey(bp.key))) aliases.set(normKey(bp.key), key);
      for (const repo of bp.repositories) {
        const repoKey = normKey(repo);
        if (repoKey && !aliases.has(repoKey)) aliases.set(repoKey, key);
        const shortKey = normKey(shortRepoName(repo));
        if (shortKey && !aliases.has(shortKey)) aliases.set(shortKey, key);
      }
      for (const row of bp.workstreams) {
        if (row.issueRef) issueRefToProject.set(row.issueRef, key);
        if (row.runId) runIdToProject.set(row.runId, key);
        for (const laneRun of row.laneRuns ?? []) {
          runIdToProject.set(laneRun, key);
        }
      }
    }
  }

  return { labels, aliases, orderUpProjectKeys, issueRefToProject, runIdToProject, paseoKeys };
}

function resolveProject(
  registry: ProjectRegistry,
  hints: {
    workspace?: AndonWorkspaceInput | null;
    projectLabel?: string | null;
    repo?: string | null;
    issueRef?: string | null;
    runId?: string | null;
    cwd?: string | null;
  },
): { key: string; label: string } {
  const ensure = (key: string, fallbackLabel: string) => {
    if (!registry.labels.has(key)) {
      registry.labels.set(key, fallbackLabel);
      registry.aliases.set(key, key);
    }
    return { key, label: registry.labels.get(key)! };
  };

  if (hints.workspace?.projectDisplayName?.trim()) {
    const raw = hints.workspace.projectDisplayName.trim();
    const k = normKey(raw);
    if (k) {
      const target = registry.aliases.get(k) ?? k;
      return ensure(target, raw);
    }
  }
  if (hints.runId && registry.runIdToProject.has(hints.runId)) {
    const k = registry.runIdToProject.get(hints.runId)!;
    return ensure(k, k);
  }
  if (hints.issueRef && registry.issueRefToProject.has(hints.issueRef)) {
    const k = registry.issueRefToProject.get(hints.issueRef)!;
    return ensure(k, k);
  }
  if (hints.issueRef) {
    const prefix = hints.issueRef.split("-")[0];
    if (prefix && registry.orderUpProjectKeys.has(prefix)) {
      const k = registry.orderUpProjectKeys.get(prefix)!;
      return ensure(k, prefix);
    }
    const prefixKey = normKey(prefix);
    if (prefixKey && registry.aliases.has(prefixKey)) {
      const k = registry.aliases.get(prefixKey)!;
      return ensure(k, prefix);
    }
  }
  if (hints.repo?.trim()) {
    const raw = hints.repo.trim();
    const short = shortRepoName(raw);
    const owner = repoOwner(raw);
    // Prefer an exact Paseo project match on repo short-name first, then owner, then full repo alias.
    for (const candidate of [short, owner, raw]) {
      if (!candidate) continue;
      const k = normKey(candidate);
      if (k && registry.aliases.has(k)) {
        const target = registry.aliases.get(k)!;
        return ensure(target, candidate);
      }
    }
    const fallbackKey = normKey(short) || normKey(raw) || "other";
    return ensure(fallbackKey, short);
  }
  if (hints.projectLabel?.trim()) {
    const raw = hints.projectLabel.trim();
    const k = normKey(raw);
    if (k) {
      const target = registry.aliases.get(k) ?? k;
      return ensure(target, raw);
    }
  }
  const cwdBase = pathBasename(hints.cwd);
  if (cwdBase) {
    const k = normKey(cwdBase);
    if (k) {
      const target = registry.aliases.get(k) ?? k;
      return ensure(target, cwdBase);
    }
  }
  return ensure("other", "Other");
}

// Older controllers put fresh failures in Now. A retry affordance alone
// doesn't mean that a person has been asked to make a decision.
function runSection(item: Attention): NonNullable<Attention["section"]> {
  if (item.action === "decide" || item.action === "publish" ||
      item.stage === "publication_attention") return "now";
  return item.section && item.section !== "now" ? item.section : "stopped";
}

function classifyKitchenAttention(item: Attention): {
  signal: "stopped" | "decision";
  badgeLabel: string;
  priority: number;
} {
  const stage = item.stage ?? "";
  if (item.action === "decide" && stage !== "watcher_escalation") {
    return { signal: "decision", badgeLabel: "YOUR CALL", priority: 0 };
  }
  if (stage === "watcher_escalation") {
    return { signal: "stopped", badgeLabel: "WATCHER · ESCALATION", priority: 1 };
  }
  if (
    (stage === "ready" && item.action === "open") ||
    stage === "needs_you" ||
    stage === "failed" ||
    stage === "interrupted" ||
    item.action === "retry" ||
    item.action === "queue"
  ) {
    return { signal: "stopped", badgeLabel: "STOPPED", priority: 2 };
  }
  if (stage === "ready" || item.action === "publish") {
    return { signal: "decision", badgeLabel: "READY FOR PR", priority: 3 };
  }
  return { signal: "decision", badgeLabel: "YOUR CALL", priority: 3 };
}

function isAgentActive(agent: AndonAgentInput): boolean {
  if (agent.status === "running" || agent.status === "initializing") return true;
  return agent.status === "idle" && agent.backgroundWorkCount > 0;
}

export function computeVerificationConfidence(input: {
  readonly agentId: string | null;
  readonly signal?: "stopped" | "decision" | null;
  readonly attempt?: number | null;
  readonly stage?: string | null;
  readonly action?: Attention["action"] | null;
  readonly recentGates: readonly BuilderRecentGate[];
  readonly witnessAlerts: readonly BuilderWitnessAlert[];
}): VerificationConfidence | null {
  const { agentId, signal, attempt, stage, action, recentGates, witnessAlerts } = input;
  const witness = agentId ? witnessAlerts.find((w) => w.agentId === agentId) ?? null : null;
  if (witness) {
    if (witness.failStreak >= 3) {
      return { tone: "danger", label: `■ ${witness.failStreak} fails in a row` };
    }
    if (witness.kind === "hung") {
      return { tone: "danger", label: "■ Hung gate (124)" };
    }
  }

  const agentGates = agentId ? recentGates.filter((g) => g.agentId === agentId) : [];
  let leadingFailStreak = 0;
  for (const gate of agentGates) {
    if (!gate.ok) leadingFailStreak += 1;
    else break;
  }
  if (leadingFailStreak >= 3) {
    return { tone: "danger", label: `■ ${leadingFailStreak} fails in a row` };
  }

  let failedCount = 0;
  let passedCount = 0;
  for (const gate of agentGates) {
    if (gate.ok) passedCount += 1;
    else failedCount += 1;
  }
  const priorAttempts = attempt != null && attempt > 1 ? attempt - 1 : 0;
  const refires = Math.max(failedCount, priorAttempts);
  const stoppedOrRetry =
    signal === "stopped" ||
    action === "retry" ||
    action === "queue" ||
    stage === "failed" ||
    stage === "interrupted" ||
    stage === "needs_you";
  if (refires > 0) {
    const noun = refires === 1 ? "refire" : "refires";
    if (!stoppedOrRetry && agentGates[0]?.ok) {
      return { tone: "warning", label: `⚠ Passed after ${refires} ${noun}` };
    }
    return { tone: "warning", label: `⚠ ${refires} ${noun}` };
  }

  if (stoppedOrRetry) {
    return null;
  }

  const readyStage =
    stage === "ready" ||
    stage === "review" ||
    stage === "pr" ||
    stage === "merged" ||
    action === "publish";
  if (passedCount > 0 || (attempt === 1 && readyStage)) {
    return { tone: "success", label: "✓ Clean first pass" };
  }
  return null;
}

function witnessInFlightBadge(
  alert: BuilderWitnessAlert | undefined,
): { readonly tone: "danger" | "warning"; readonly label: string } | null {
  if (!alert) return null;
  if (alert.kind === "thrashing") {
    return {
      tone: "danger",
      label: alert.failStreak > 0 ? `■ ${alert.failStreak} fails in a row` : "■ Thrashing",
    };
  }
  if (alert.kind === "hung") {
    return { tone: "danger", label: "■ Hung (124)" };
  }
  const dur = formatMinutes(alert.minutes);
  return { tone: "warning", label: `! ${dur ?? "25m+"} no gate` };
}

export function buildAndonBoard(input: {
  readonly gitQueue?: readonly GitQueueEntry[] | null;
  readonly projects: readonly AndonProjectInput[];
  readonly workspaces: readonly AndonWorkspaceInput[];
  readonly agents: readonly AndonAgentInput[];
  readonly board: OrderUpBoard | null | undefined;
  readonly builder: BuilderSummary | null | undefined;
  readonly nowMs: number;
}): AndonBoardModel {
  const { projects, workspaces, agents, board, builder, nowMs } = input;
  const registry = createProjectRegistry(projects, workspaces, board);

  const workspaceById = new Map<string, AndonWorkspaceInput>();
  for (const ws of workspaces) {
    workspaceById.set(ws.id, ws);
  }

  const liveAgentsPerWorkspace = new Map<string, number>();
  for (const agent of agents) {
    if (agent.status === "closed") continue;
    liveAgentsPerWorkspace.set(
      agent.workspaceId,
      (liveAgentsPerWorkspace.get(agent.workspaceId) ?? 0) + 1,
    );
  }

  const builderUnitByAgent = new Map<string, BuilderWorkUnit>();
  const activeBuilderUnits: BuilderWorkUnit[] = [];
  if (builder?.reachable) {
    const benchAgentIds = new Set<string>();
    for (const unit of builder.codingUnits ?? []) {
      for (const agent of unit.agents) {
        benchAgentIds.add(agent.id);
      }
    }
    for (const unit of builder.activeUnits ?? []) {
      if (unit.station !== "verifying" && unit.station !== "queued") continue;
      activeBuilderUnits.push(unit);
      for (const id of unit.agentIds) {
        // Dual-station bench companions live in `codingUnits` and are not driving this gate.
        if (benchAgentIds.has(id)) continue;
        if (!builderUnitByAgent.has(id)) {
          builderUnitByAgent.set(id, unit);
        }
      }
    }
  }
  const builderAgentSet = new Set(builderUnitByAgent.keys());

  // Map kitchen workstreams so we know which attention items have attempt history.
  const historyRows = new Set<string>();
  if (board && !board.pending) {
    const allRows: readonly Workstream[] = [
      ...board.projects.flatMap((p) => p.workstreams),
      ...board.unfiled,
    ];
    for (const row of allRows) {
      if (!row.issueRef) continue;
      if (row.runId) historyRows.add(row.runId);
      for (const laneRun of row.laneRuns ?? []) historyRows.add(laneRun);
    }
  }

  // Index live agents by runId / issueRef to link them with kitchen runs and avoid duplicates.
  const agentsByRunId = new Map<string, AndonAgentInput[]>();
  const agentsByIssueRef = new Map<string, AndonAgentInput[]>();
  for (const agent of agents) {
    if (agent.status === "closed") continue;
    if (agent.runId) {
      const list = agentsByRunId.get(agent.runId) ?? [];
      list.push(agent);
      agentsByRunId.set(agent.runId, list);
    }
    if (agent.issueRef) {
      const list = agentsByIssueRef.get(agent.issueRef) ?? [];
      list.push(agent);
      agentsByIssueRef.set(agent.issueRef, list);
    }
  }

  const attention: AttentionCard[] = [];
  const inFlight: InFlightRow[] = [];
  const consumedAgentIds = new Set<string>();
  const attentionAgentIds = new Set<string>();
  const consumedBuilderUnitKeys = new Set<string>();
  const recentGates = builder?.reachable ? builder.recentGates ?? [] : [];
  const witnessAlerts = builder?.reachable ? builder.witnessAlerts ?? [] : [];
  const witnessByAgent = new Map<string, BuilderWitnessAlert>();
  for (const alert of witnessAlerts) {
    if (!witnessByAgent.has(alert.agentId)) {
      witnessByAgent.set(alert.agentId, alert);
    }
  }
  const codingMinutesByAgent = new Map<string, number>();
  if (input.builder?.reachable) {
    for (const unit of input.builder.codingUnits ?? []) {
      if (unit.minutes == null) continue;
      for (const agent of unit.agents) {
        if (!codingMinutesByAgent.has(agent.id)) {
          codingMinutesByAgent.set(agent.id, unit.minutes);
        }
      }
    }
  }

  // 1. Kitchen runs / tracker decisions from order-up-server (when built).
  if (board && !board.pending) {
    for (const item of board.needsYou) {
      const section = runSection(item);
      const candidates = [
        ...(item.runId ? agentsByRunId.get(item.runId) ?? [] : []),
        ...(item.issueRef ? agentsByIssueRef.get(item.issueRef) ?? [] : []),
      ];
      // A live permission request or error is a separate owner action, even
      // when the same run also has an older or maintenance stop.
      for (const candidate of candidates) {
        if (candidate.status === "error" || (candidate.requiresAttention &&
          (candidate.attentionReason === "permission" || candidate.attentionReason === "error"))) continue;
        consumedAgentIds.add(candidate.id);
        if (section === "now" || section === "stopped") attentionAgentIds.add(candidate.id);
      }
      const linkedAgent =
        candidates.find((a) => isAgentWaitingOnOwner(a, builderAgentSet, board)) ??
        candidates[0] ??
        null;
      const linkedWs = linkedAgent ? workspaceById.get(linkedAgent.workspaceId) ?? null : null;
      const isWatcherEscalation = item.stage === "watcher_escalation";
      const watcherFingerprint = isWatcherEscalation
        ? item.key.replace(/^watcher:/, "")
        : null;
      const proj = resolveProject(registry, {
        workspace: isWatcherEscalation && item.issueRef ? null : linkedWs,
        issueRef: item.issueRef,
        runId: item.runId ?? null,
        projectLabel: linkedAgent?.projectLabel ?? null,
      });
      const kindInfo = classifyKitchenAttention(item);
      const spent = attempts(item);
      const sortTimeMs = item.movedAt ? Date.parse(item.movedAt) || 0 : 0;
      const confidence = computeVerificationConfidence({
        agentId: linkedAgent?.id ?? null,
        signal: kindInfo.signal,
        attempt: item.attempt ?? null,
        stage: item.stage ?? null,
        action: item.action,
        recentGates,
        witnessAlerts,
      });
      attention.push({
        key: `run:${item.key}`,
        kind: "run",
        section,
        signal: kindInfo.signal,
        badgeLabel: kindInfo.badgeLabel,
        priority: kindInfo.priority,
        projectKey: proj.key,
        projectLabel: proj.label,
        context: item.issueRef ?? linkedWs?.branch ?? null,
        title: item.title,
        subtitle: spent,
        reason: item.reason,
        meta: linkedAgent ? cleanProvider(linkedAgent.provider, linkedAgent.model) : null,
        confidence,
        ageText: formatAge(item.movedAt, nowMs),
        sortTimeMs,
        agentId: linkedAgent?.id ?? null,
        runId: item.runId ?? null,
        issueRef: item.issueRef,
        issueId: item.issueId ?? null,
        action: item.action,
        hasHistory: Boolean(item.runId && historyRows.has(item.runId)),
        watcherFingerprint,
      });
    }
  }

  // 2. Stale/stopped builder gates that have not been cleared yet.
  if (builder?.reachable) {
    const seenStaleKeys = new Set<string>();
    for (const [staleIdx, stale] of (builder.staleGates ?? []).entries()) {
      if (stale.agentId) attentionAgentIds.add(stale.agentId);
      const staleAgent = stale.agentId
        ? agents.find((a) => a.id === stale.agentId && a.status !== "closed") ?? null
        : null;
      const staleWs = staleAgent ? workspaceById.get(staleAgent.workspaceId) ?? null : null;
      const proj = resolveProject(registry, {
        workspace: staleWs,
        repo: stale.project,
      });
      const staleMs = stale.minutes != null ? nowMs - stale.minutes * 60_000 : 0;
      const baseKey = `stale:${stale.owner ?? stale.project}:${stale.title}`;
      const uniqueKey = seenStaleKeys.has(baseKey)
        ? `${baseKey}:${stale.agentId ?? staleIdx}`
        : baseKey;
      seenStaleKeys.add(uniqueKey);
      attention.push({
        key: uniqueKey,
        kind: "stale_gate",
        section: "stopped",
        signal: "stopped",
        badgeLabel: "STALE GATE",
        priority: 2,
        projectKey: proj.key,
        projectLabel: proj.label,
        context: stale.place ?? staleWs?.branch ?? null,
        title: staleWs?.title || stale.title,
        subtitle: stale.owner,
        reason: "Builder gate stopped unexpectedly and is not yet cleared.",
        meta: staleAgent ? cleanProvider(staleAgent.provider, staleAgent.model) : null,
        confidence: null,
        ageText: formatMinutes(stale.minutes),
        sortTimeMs: staleMs,
        // Only link an agent ID that is still live in Paseo; otherwise fall back to the native Builder lanes tab.
        agentId: staleAgent?.id ?? null,
        runId: null,
        issueRef: null,
        issueId: null,
        action: null,
        hasHistory: false,
      });
    }
  }

  // 3. Live Paseo agents (both needing owner AND actively coding/verifying/queued).
  for (const agent of agents) {
    if (agent.status === "closed") continue;
    const ws = workspaceById.get(agent.workspaceId) ?? null;
    const gateUnit = builderUnitByAgent.get(agent.id) ?? null;
    const proj = resolveProject(registry, {
      workspace: ws,
      repo: gateUnit?.project ?? null,
      projectLabel: agent.projectLabel,
      issueRef: agent.issueRef ?? gateUnit?.issueRef ?? null,
      runId: agent.runId,
      cwd: agent.cwd,
    });

    const headline =
      ws?.title?.trim() ||
      agent.orderUpTitle?.trim() ||
      agent.title?.trim() ||
      gateUnit?.title?.trim() ||
      ws?.name?.trim() ||
      "Untitled thread";
    const multiInWorkspace = (liveAgentsPerWorkspace.get(agent.workspaceId) ?? 0) > 1;
    const agentTitleTrim = agent.title?.trim() || null;
    const distinctSubtitle =
      multiInWorkspace && agentTitleTrim && agentTitleTrim !== headline ? agentTitleTrim : null;
    const context = agent.issueRef ?? ws?.branch ?? gateUnit?.place ?? null;
    const meta = cleanProvider(agent.provider, agent.model);

    if (!consumedAgentIds.has(agent.id) && isAgentWaitingOnOwner(agent, builderAgentSet, board)) {
      attentionAgentIds.add(agent.id);
      const isPermission = agent.requiresAttention && agent.attentionReason === "permission";
      const isError = !isPermission && (agent.status === "error" || agent.attentionReason === "error");
      const signal: "stopped" | "decision" = isError ? "stopped" : "decision";
      const isFinished = !isError && agent.attentionReason === "finished";
      const badgeLabel = isError ? "STOPPED" : isPermission ? "PERMISSION" : isFinished ? "FINISHED" : "YOUR CALL";
      const priority = isError ? 0 : isPermission ? 1 : 4;
      const reason = isError
        ? "Stopped with an error"
        : isPermission
          ? "Waiting for tool permission"
          : isFinished
            ? "Review the latest response"
            : "Needs your attention";
      const sortTimeMs = agent.lastActivityAt ? Date.parse(agent.lastActivityAt) || 0 : 0;
      const confidence = computeVerificationConfidence({
        agentId: agent.id,
        signal,
        recentGates,
        witnessAlerts,
      });

      attention.push({
        key: `agent:${agent.id}`,
        kind: "agent",
        section: isPermission || isFinished ? "now" : "stopped",
        signal,
        badgeLabel,
        priority,
        projectKey: proj.key,
        projectLabel: proj.label,
        context,
        title: headline,
        subtitle: distinctSubtitle,
        reason,
        meta,
        confidence,
        ageText: formatAge(agent.lastActivityAt, nowMs),
        sortTimeMs,
        agentId: agent.id,
        runId: agent.runId,
        issueRef: agent.issueRef,
        issueId: null,
        action: null,
        hasHistory: Boolean(agent.runId && historyRows.has(agent.runId)),
      });
      if (gateUnit) consumedBuilderUnitKeys.add(gateUnit.key);
      continue;
    }

    // Not needing owner: check whether it is actively moving or queued on the builder.
    const rowWitness = witnessInFlightBadge(witnessByAgent.get(agent.id));
    const activeWord = agent.isRunWorker || agent.runId || agent.issueRef ? "Coding" : "Working";
    if (gateUnit) {
      consumedBuilderUnitKeys.add(gateUnit.key);
      const verifying = gateUnit.station === "verifying";
      const runningAgent = agent.status === "running" || agent.status === "initializing";
      const statusLabel = verifying
        ? "Verifying"
        : runningAgent
          ? gateUnit.queuePosition
            ? `${activeWord} · Queued #${gateUnit.queuePosition}`
            : `${activeWord} · Queued`
          : gateUnit.queuePosition
            ? `Queued #${gateUnit.queuePosition}`
            : "Queued";
      inFlight.push({
        key: `agent:${agent.id}`,
        signal: verifying || runningAgent ? "moving" : "waiting",
        station: verifying ? "verifying" : "queued",
        sortOrder: verifying ? 0 : runningAgent ? 1 : 3,
        queuePosition: gateUnit.queuePosition,
        projectKey: proj.key,
        projectLabel: proj.label,
        title: headline,
        context,
        statusLabel,
        providerLabel: meta,
        detail: !verifying
          ? gateUnit.waitReason === "An older gate request is waiting for capacity"
            ? "Behind #1 in queue"
            : gateUnit.waitReason
          : null,
        witness: rowWitness,
        ageText: formatMinutes(gateUnit.minutes),
        agentId: agent.id,
        issueRef: agent.issueRef ?? gateUnit.issueRef,
        runId: agent.runId,
      });
    } else if (isAgentActive(agent)) {
      const runningTurn = agent.status === "running" || agent.status === "initializing";
      const statusLabel = runningTurn
        ? activeWord
        : agent.backgroundWorkCount === 1
          ? "1 background job"
          : `${agent.backgroundWorkCount} background jobs`;
      inFlight.push({
        key: `agent:${agent.id}`,
        signal: "moving",
        station: "working",
        sortOrder: runningTurn ? 1 : 2,
        queuePosition: null,
        projectKey: proj.key,
        projectLabel: proj.label,
        title: headline,
        context,
        statusLabel,
        providerLabel: meta,
        detail: null,
        witness: rowWitness,
        ageText: formatAge(agent.lastActivityAt, nowMs) ?? formatMinutes(codingMinutesByAgent.get(agent.id)),
        agentId: agent.id,
        issueRef: agent.issueRef,
        runId: agent.runId,
      });
    }
  }

  // 3.5. Live Witness alerts (thrashing / hung agents) not already holding an AttentionCard.
  // Long coding turns surface quietly on the In-Flight row and Builder Witness strip to avoid badge fatigue.
  if (witnessAlerts.length > 0) {
    const liveById = new Map<string, AndonAgentInput>();
    for (const agent of agents) {
      if (agent.status !== "closed") liveById.set(agent.id, agent);
    }
    const seenWitness = new Set<string>();
    for (const alert of witnessAlerts) {
      if (alert.kind !== "thrashing" && alert.kind !== "hung") continue;
      if (attentionAgentIds.has(alert.agentId) || seenWitness.has(alert.agentId)) continue;
      seenWitness.add(alert.agentId);
      const liveAgent = liveById.get(alert.agentId) ?? null;
      const ws = liveAgent ? workspaceById.get(liveAgent.workspaceId) ?? null : null;
      const proj = resolveProject(registry, {
        workspace: ws,
        repo: alert.project,
        projectLabel: liveAgent?.projectLabel ?? null,
        issueRef: liveAgent?.issueRef ?? null,
        runId: liveAgent?.runId ?? null,
        cwd: liveAgent?.cwd ?? null,
      });
      const headline =
        ws?.title?.trim() ||
        liveAgent?.orderUpTitle?.trim() ||
        liveAgent?.title?.trim() ||
        alert.title;
      const sortTimeMs =
        alert.minutes != null
          ? nowMs - alert.minutes * 60_000
          : liveAgent?.lastActivityAt
            ? Date.parse(liveAgent.lastActivityAt) || 0
            : 0;
      attention.push({
        key: `witness:${alert.agentId}`,
        kind: "witness",
        section: "stopped",
        signal: "stopped",
        badgeLabel: alert.kind === "hung" ? "WITNESS · HUNG" : "WITNESS · THRASHING",
        priority: 1,
        projectKey: proj.key,
        projectLabel: proj.label,
        healthProject: alert.project ?? proj.label,
        context: liveAgent?.issueRef ?? ws?.branch ?? null,
        title: headline,
        subtitle: null,
        reason: alert.summary,
        meta:
          liveAgent
            ? cleanProvider(liveAgent.provider, liveAgent.model)
            : alert.model,
        confidence: null,
        ageText: formatMinutes(alert.minutes),
        sortTimeMs,
        agentId: liveAgent?.id ?? null,
        runId: liveAgent?.runId ?? null,
        issueRef: liveAgent?.issueRef ?? null,
        issueId: null,
        action: null,
        hasHistory: Boolean(liveAgent?.runId && historyRows.has(liveAgent.runId)),
      });
    }
  }

  // 4. Standalone builder gates (e.g. lab-nixos-deploy or CLI gates not owned by a live Paseo agent).
  for (const unit of activeBuilderUnits) {
    if (consumedBuilderUnitKeys.has(unit.key)) continue;
    const proj = resolveProject(registry, {
      repo: unit.project,
      issueRef: unit.issueRef,
    });
    const verifying = unit.station === "verifying";
    inFlight.push({
      key: `builder:${unit.key}`,
      signal: verifying ? "moving" : "waiting",
      station: verifying ? "verifying" : "queued",
      sortOrder: verifying ? 0 : 3,
      queuePosition: unit.queuePosition,
      projectKey: proj.key,
      projectLabel: proj.label,
      title: unit.title,
      context: unit.issueRef ?? unit.place,
      statusLabel: verifying
        ? "Verifying"
        : unit.queuePosition
          ? `Queued #${unit.queuePosition}`
          : "Queued",
      detail: verifying ? unit.gateLane : unit.waitReason,
      ageText: formatMinutes(unit.minutes),
      agentId: null,
      issueRef: unit.issueRef,
      runId: null,
    });
  }

  // Sort Pull Queue: urgency first, then most recently updated so active work stays on top.
  attention.sort(
    (left, right) =>
      left.priority - right.priority ||
      right.sortTimeMs - left.sortTimeMs ||
      left.projectLabel.localeCompare(right.projectLabel) ||
      left.title.localeCompare(right.title),
  );

  // Sort In Flight: Verifying -> Coding -> Background -> Queued (by admission position).
  inFlight.sort(
    (left, right) =>
      left.sortOrder - right.sortOrder ||
      (left.queuePosition ?? 9999) - (right.queuePosition ?? 9999) ||
      left.projectLabel.localeCompare(right.projectLabel) ||
      left.title.localeCompare(right.title),
  );

  // Aggregate per-project Andon tiles across every known Paseo project + any project with activity.
  const tileKeys = new Set<string>(registry.paseoKeys);
  for (const card of attention) tileKeys.add(card.projectKey);
  for (const row of inFlight) tileKeys.add(row.projectKey);

  const approvals = visiblePassRows(input.gitQueue, attention)
    .filter(needsApproval);
  const approvalProjects = approvals.map(row => {
    const project = row.run_id && board?.projects.find(p => p.workstreams.some(w =>
      w.runId === row.run_id || w.laneRuns?.includes(row.run_id!)));
    return project ? project.key : normalizeProjectKey(row.target);
  });
  for (const key of approvalProjects) tileKeys.add(key);
  const counts = new Map<
    string,
    { stopped: number; decision: number; moving: number; waiting: number }
  >();
  for (const key of tileKeys) {
    counts.set(key, { stopped: 0, decision: 0, moving: 0, waiting: 0 });
  }
  for (const key of approvalProjects) counts.get(key)!.decision++;
  const actionable = attention.filter(card => (!card.section || card.section === "now") &&
    !(card.kind === "agent" && card.badgeLabel === "FINISHED"));
  for (const card of actionable) {
    const c = counts.get(card.projectKey)!;
    if (card.signal === "stopped") c.stopped += 1;
    else c.decision += 1;
  }
  for (const row of inFlight) {
    const c = counts.get(row.projectKey)!;
    if (row.signal === "moving") c.moving += 1;
    else c.waiting += 1;
  }

  const projectTiles: ProjectTile[] = [...counts.entries()].map(([key, c]) => {
    const signal: AndonSignal =
      c.stopped > 0
        ? "stopped"
        : c.decision > 0
          ? "decision"
          : c.moving > 0
            ? "moving"
            : c.waiting > 0
              ? "waiting"
              : "idle";
    return {
      key,
      label: registry.labels.get(key) ?? key,
      signal,
      stoppedCount: c.stopped,
      decisionCount: c.decision,
      movingCount: c.moving,
      waitingCount: c.waiting,
      attentionCount: c.stopped + c.decision,
      activeCount: c.moving + c.waiting,
    };
  });

  projectTiles.sort(
    (left, right) =>
      signalRank(left.signal) - signalRank(right.signal) ||
      right.attentionCount - left.attentionCount ||
      right.activeCount - left.activeCount ||
      left.label.localeCompare(right.label),
  );

  const stoppedCount = actionable.filter((c) => c.signal === "stopped").length;
  const decisionCount = approvals.length + actionable.filter((c) => c.signal === "decision").length;
  const movingCount = inFlight.filter((r) => r.signal === "moving").length;
  const waitingCount = inFlight.filter((r) => r.signal === "waiting").length;
  const overallSignal: AndonSignal =
    stoppedCount > 0
      ? "stopped"
      : decisionCount > 0
        ? "decision"
        : movingCount > 0
          ? "moving"
          : waitingCount > 0
            ? "waiting"
            : "idle";

  return {
    overallSignal,
    stoppedCount,
    decisionCount,
    needsYouCount: stoppedCount + decisionCount,
    movingCount,
    waitingCount,
    projects: projectTiles,
    activeProjects: projectTiles.filter((p) => p.signal !== "idle"),
    clearProjects: projectTiles.filter((p) => p.signal === "idle"),
    attention,
    inFlight,
  };
}

// Reuse the tile projection, including queue deduplication and live ownership.
export function sidebarAttentionCount(input: Pick<Parameters<typeof buildAndonBoard>[0],
    "board" | "builder" | "agents" | "gitQueue">): number {
  return buildAndonBoard({projects:[],workspaces:[],nowMs:Date.now(),...input}).needsYouCount;
}
