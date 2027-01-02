import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { PersonalProvider } from "../shared/personal-assistant";
import { accountUsageReport, providerConnectionSnapshot } from "../shared/ops-api";

// Only providers whose stock session usage source checks the native login route.
// Each server-side enrollment pins a native chat as well as an account and model.
export type Subscription = { provider: PersonalProvider; model: string; reportHash: string; agentId: string };

export function subscriptionPool(raw: string | undefined): Subscription[] {
  const pool: Subscription[] = [];
  for (const item of raw?.split(",") ?? []) {
    const match = /^(codex|claude)\/([a-zA-Z0-9][a-zA-Z0-9._-]{0,95})@([a-f0-9]{64}):([a-f0-9-]+)$/.exec(item.trim());
    if (!match || !z.uuid().safeParse(match[4]).success ||
        pool.some(r => r.provider === match[1] || r.agentId === match[4])) return [];
    pool.push({ provider: match[1] as PersonalProvider, model: match[2], reportHash: match[3], agentId: match[4] });
  }
  return pool;
}

export function digest(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

// Stock usage sources fall back to a hash of the credential locator. Require
// the ChatGPT account UUID or Claude account UUID + organization UUID first.
function matchesAccount(route: Subscription, id: string): boolean {
  const prefix = route.provider + ":";
  if (!id.startsWith(prefix)) return false;
  const keys = id.slice(prefix.length).split(".");
  return keys.length === (route.provider === "codex" ? 1 : 2) &&
    keys.every(k => z.uuid().safeParse(k).success) && digest(id) === route.reportHash;
}

const timestamp = z.iso.datetime({ offset: true });
const maxAge = 5 * 60 * 1000;
function fresh(value: string | null | undefined, now: number) {
  if (!value || !timestamp.safeParse(value).success) return false;
  const age = now - Date.parse(value);
  return age >= 0 && age < maxAge;
}

const pct = z.number().min(0).max(100);
const windowSchema = z.object({
  id: z.string().min(1), usedPct: pct, remainingPct: pct,
  resetsAt: timestamp, summary: z.boolean().optional(),
});

function hasQuota(input: unknown, now: number) {
  const parsed = z.array(windowSchema).min(1).max(32).safeParse(input);
  if (!parsed.success) return false;
  const windows = parsed.data;
  return new Set(windows.map(w => w.id)).size === windows.length &&
    windows.some(w => w.summary && (w.id === "five_hour" || w.id === "weekly")) &&
    windows.every(w => w.usedPct < 100 && w.remainingPct > 0 &&
      Math.abs(w.usedPct + w.remainingPct - 100) <= 1 && Date.parse(w.resetsAt) > now);
}

function paidPlan(provider: PersonalProvider, label: string | null | undefined) {
  if (!label) return false;
  return provider === "codex"
    ? /^(plus|pro|team|business|enterprise|edu)$/i.test(label)
    : /^(pro|max( (5|20)x)?|team|enterprise)$/i.test(label);
}

function conflictingEvidence(details: { id: string; value: string }[]) {
  return details.some(d => (d.id === "extra_usage" && d.value !== "Disabled") ||
    (d.id === "subscription_status" && d.value.toLowerCase() !== "active"));
}

const snapshot = z.object({
  host_mode: z.literal("local_builder"), read_only: z.literal(false),
  health: z.object({ controller_live: z.literal(true) }),
  observed_at: timestamp, usage_stale: z.literal(false),
  interactive_cooldowns: z.record(z.string(), z.string()),
  agents: z.object({
    disabled: z.array(z.string()), cooldowns: z.record(z.string(), z.unknown()),
    builder_providers: z.array(z.object({
      provider: z.string(), available: z.boolean(),
      status: z.string(), error_detail: z.string().nullable(),
    })),
  }),
  connections: z.array(providerConnectionSnapshot),
  usage_reports: z.array(accountUsageReport),
});

export type Candidate = Subscription & { plan: string };

export function selectSubscription(pool: Subscription[], raw: unknown, now: number): Candidate | null {
  const { agents, observed_at, connections, usage_reports, interactive_cooldowns } = snapshot.parse(raw);
  if (!fresh(observed_at, now)) return null;
  for (const route of pool) {
    const { provider } = route;
    if (interactive_cooldowns[provider] !== "clear" ||
        agents.disabled.includes(provider) || Object.hasOwn(agents.cooldowns, provider)) continue;
    const live = agents.builder_providers.filter(p => p.provider === provider);
    // "isolated" also covers every policy-listed worker. The connection
    // determines interactive ownership. Only scoped evidence can confirm auth.
    if (live.length !== 1 || !live[0].available ||
        live[0].status !== "available" || live[0].error_detail != null) continue;
    const matching = connections.filter(c => c.provider_id === provider);
    if (matching.length !== 1) continue;
    const c = matching[0];
    if (c.owner !== "operator" || c.host_mode !== "local_builder" ||
        !c.supported_uses.includes("interactive_sessions") || c.install.state !== "ready" ||
        c.auth.state !== "connected" || (c.auth.auth_method != null &&
          !["oauth", "browser_callback", "device_code"].includes(c.auth.auth_method)) ||
        c.verification.state === "failed" || !fresh(c.last_observed_at, now)) continue;
    const usage = c.usage;
    if (usage.state !== "fresh" || usage.is_stale || usage.billing_scope !== "subscription" ||
        usage.source_id !== provider || usage.provider !== provider ||
        usage.billing_evidence.kind !== "verified_provider_identity" ||
        usage.report_id !== provider + ":" + usage.billing_evidence.provider_account_id ||
        !matchesAccount(route, usage.report_id) || !usage.plan_label ||
        !paidPlan(provider, usage.plan_label) || !fresh(usage.successful_at, now) ||
        !fresh(usage.fetched_at, now) || (usage.observed_at != null && !fresh(usage.observed_at, now))) continue;
    // Stored connections can outlive a meter. Require this refresh to independently
    // contain the same unique reading, without choosing between ambiguous accounts.
    const reports = usage_reports.filter(r => r.source_id === provider);
    if (reports.length !== 1 ||
        !isDeepStrictEqual(reports[0], accountUsageReport.parse(usage))) continue;
    if (conflictingEvidence(usage.details) ||
        !hasQuota(usage.windows.map(w => ({
          id: w.id, summary: w.summary, usedPct: w.used_pct,
          remainingPct: w.remaining_pct, resetsAt: w.resets_at,
        })), now)) continue;
    return { ...route, plan: usage.plan_label };
  }
  return null;
}

// Stock Paseo resolves --agent against the actual session's provider, launch
// and environment. Global discovery alone can include unrelated logins.
const scopedReading = z.object({
  id: z.string(), sourceId: z.string(), fetchedAt: timestamp, successfulAt: timestamp,
  provider: z.string().optional(), defaultEnabled: z.literal(true).optional(),
  refreshDeferred: z.null().optional(),
  report: z.object({
    status: z.literal("available"), planLabel: z.string(), observedAt: timestamp.nullish(),
    windows: z.array(windowSchema), problem: z.null().optional(),
    error: z.null().optional(), retryAt: z.null().optional(),
    details: z.array(z.object({ id: z.string(), value: z.string() })).optional(),
  }),
});

export function matchesSession(route: Candidate, input: unknown, now: number): boolean {
  const list = z.array(z.object({ sourceId: z.string() }).passthrough()).safeParse(input);
  if (!list.success) return false;
  const rows = list.data.filter(row => row.sourceId === route.provider);
  if (rows.length !== 1) return false;
  const parsed = scopedReading.safeParse(rows[0]);
  if (!parsed.success) return false;
  const { id, fetchedAt, successfulAt, report, provider } = parsed.data;
  return (provider == null || provider === route.provider) &&
    matchesAccount(route, id) && report.planLabel === route.plan &&
    fresh(fetchedAt, now) && fresh(successfulAt, now) &&
    (report.observedAt == null || fresh(report.observedAt, now)) &&
    !conflictingEvidence(report.details ?? []) &&
    hasQuota(report.windows, now);
}
