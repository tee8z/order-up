// Hardened Paseo usage source for OpenRouter (`id: "openrouter-key"`).
//
// Improvements over the legacy standalone `nixos_setup` plugin:
// - Stays discoverable when OpenRouter is configured on the host (key directory
//   present, key path explicitly configured, or an active OpenRouter session),
//   reporting `unavailable` when signed out instead of silently disappearing.
// - Supports both `global` and `session` (`provider === "openrouter"`) scopes.
// - Hardens HTTP requests with `redirect: "error"`, 15s timeout, 1 MiB bounded
//   JSON reads, sanitized fixed errors, and hashed-key 429 `retryAt` backoff
//   (clamped 5m..24h, cleared immediately if the key is rotated).
// - Preserves both the key's budget limit and the account's prepaid credits,
//   highlighting the tighter of the two as the summary window.

import { createHash } from "node:crypto";
import { readFile, stat } from "node:fs/promises";
import { dirname } from "node:path";
import { z } from "zod";
import {
  clampPct,
  DEFAULT_MAX_RESPONSE_BYTES,
  parseRetryAfterMs,
  RateLimitTracker,
  readBoundedJson,
  toneFromUsedPct,
  type UsageAccount,
  type UsageBalance,
  type UsageDetail,
  type UsageReport,
  type UsageScope,
  type UsageSourceRegistration,
  type UsageWindow,
} from "./shared";

export const DEFAULT_OPENROUTER_KEY_FILE = "/var/lib/paseo-openrouter/api-key";
const OPENROUTER_API = "https://openrouter.ai/api/v1";

type ResetPeriod = "daily" | "weekly" | "monthly" | null;

export interface OpenRouterKeyInfo {
  limit: number | null;
  limit_remaining: number | null;
  limit_reset: ResetPeriod;
  usage: number;
  usage_daily: number;
  usage_weekly: number;
  usage_monthly: number;
}

export interface OpenRouterCredits {
  total_credits: number;
  total_usage: number;
}

export type OpenRouterUsageInput = {
  meter: "key";
};

export interface OpenRouterUsageSourceOptions {
  keyFile?: string;
  env?: NodeJS.ProcessEnv;
  fetchApi?: typeof fetch;
  now?: () => number;
  readKey?: () => Promise<string | null>;
  isConfigured?: () => Promise<boolean>;
}

const openRouterInputValidator: z.ZodType<OpenRouterUsageInput> = z
  .object({
    meter: z.literal("key"),
  })
  .strict();

function requireFiniteNumber(value: unknown, field: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new Error(`OpenRouter API: bad ${field}`);
  }
  return value;
}

export function parseOpenRouterKeyInfo(body: unknown): OpenRouterKeyInfo {
  const data = (body as { data?: Record<string, unknown> } | null)?.data;
  if (!data || typeof data !== "object") {
    throw new Error("OpenRouter key API: missing data");
  }
  const reset = data.limit_reset ?? null;
  if (reset !== null && reset !== "daily" && reset !== "weekly" && reset !== "monthly") {
    throw new Error("OpenRouter key API: invalid limit_reset");
  }
  return {
    limit: data.limit == null ? null : requireFiniteNumber(data.limit, "limit"),
    limit_remaining:
      data.limit_remaining == null ? null : requireFiniteNumber(data.limit_remaining, "limit_remaining"),
    limit_reset: reset,
    usage: requireFiniteNumber(data.usage, "usage"),
    usage_daily: requireFiniteNumber(data.usage_daily, "usage_daily"),
    usage_weekly: requireFiniteNumber(data.usage_weekly, "usage_weekly"),
    usage_monthly: requireFiniteNumber(data.usage_monthly, "usage_monthly"),
  };
}

export function parseOpenRouterCredits(body: unknown): OpenRouterCredits {
  const data = (body as { data?: Record<string, unknown> } | null)?.data;
  if (!data || typeof data !== "object") {
    throw new Error("OpenRouter credits API: missing data");
  }
  return {
    total_credits: requireFiniteNumber(data.total_credits, "total_credits"),
    total_usage: requireFiniteNumber(data.total_usage, "total_usage"),
  };
}

const formatUsd = (value: number): string =>
  new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    minimumFractionDigits: 2,
    maximumFractionDigits: Math.abs(value) < 1 ? 4 : 2,
  }).format(value);

const roundDollars = (value: number): number => Math.round(value * 1e6) / 1e6;

function nextResetIso(reset: ResetPeriod, now: Date): string | null {
  const y = now.getUTCFullYear();
  const m = now.getUTCMonth();
  const d = now.getUTCDate();
  switch (reset) {
    case "daily":
      return new Date(Date.UTC(y, m, d + 1)).toISOString();
    case "weekly":
      return new Date(Date.UTC(y, m, d + 7 - ((now.getUTCDay() + 6) % 7))).toISOString();
    case "monthly":
      return new Date(Date.UTC(y, m + 1, 1)).toISOString();
    default:
      return null;
  }
}

const PERIOD_SPECS = {
  daily: { id: "daily", label: "Daily limit", shortLabel: "day", durationSeconds: 86400, spent: "usage_daily" },
  weekly: { id: "weekly", label: "Weekly limit", shortLabel: "wk", durationSeconds: 604800, spent: "usage_weekly" },
  monthly: { id: "monthly", label: "Monthly limit", shortLabel: "mo", durationSeconds: undefined, spent: "usage_monthly" },
  none: { id: "limit", label: "Key limit", shortLabel: "", durationSeconds: undefined, spent: "usage" },
} as const;

export function formatOpenRouterReport(
  key: OpenRouterKeyInfo,
  credits: OpenRouterCredits | null,
  now: Date = new Date(),
): UsageReport {
  const details: UsageDetail[] = [
    { id: "spend_daily", label: "Spent today (UTC)", value: formatUsd(key.usage_daily) },
    { id: "spend_weekly", label: "Spent this week (UTC)", value: formatUsd(key.usage_weekly) },
    { id: "spend_monthly", label: "Spent this month (UTC)", value: formatUsd(key.usage_monthly) },
    { id: "spend_total", label: "Spent in total", value: formatUsd(key.usage) },
  ];
  const windows: UsageWindow[] = [];
  const balances: UsageBalance[] = [];
  const planParts: string[] = [];

  if (key.limit !== null && key.limit > 0) {
    const period = PERIOD_SPECS[key.limit_reset ?? "none"];
    const used = roundDollars(
      Math.max(0, key.limit_remaining === null ? key[period.spent] : key.limit - key.limit_remaining),
    );
    const usedPct = clampPct((used / key.limit) * 100);
    const remainingPct = clampPct(100 - usedPct);
    const resetsAt = nextResetIso(key.limit_reset, now);
    const tone = toneFromUsedPct(usedPct);
    windows.push({
      id: period.id,
      label: period.label,
      shortLabel: period.shortLabel,
      usedPct,
      remainingPct,
      resetsAt,
      ...(period.durationSeconds ? { durationSeconds: period.durationSeconds } : {}),
      tone,
    });
    balances.push({
      id: "limit",
      label: period.label,
      used,
      remaining: roundDollars(Math.max(0, key.limit - used)),
      limit: key.limit,
      unit: "usd",
      resetsAt,
      tone,
    });
    planParts.push(`${formatUsd(key.limit)} ${key.limit_reset ?? "total"} limit`);
  } else {
    planParts.push("No key limit");
  }

  if (credits && credits.total_credits > 0) {
    const used = roundDollars(Math.max(0, credits.total_usage));
    const remaining = roundDollars(Math.max(0, credits.total_credits - used));
    const usedPct = clampPct((used / credits.total_credits) * 100);
    const remainingPct = clampPct(100 - usedPct);
    const tone = toneFromUsedPct(usedPct);
    windows.push({
      id: "credits",
      label: "Account credits",
      shortLabel: "credits",
      usedPct,
      remainingPct,
      resetsAt: null,
      tone,
    });
    balances.push({
      id: "credits",
      label: "Account credits",
      used,
      remaining,
      limit: credits.total_credits,
      unit: "usd",
      resetsAt: null,
      tone,
    });
    planParts.push(`${formatUsd(remaining)} credits left`);
  }

  // Highlight whichever budget runs out first beside Claude/Codex meters.
  const tightest = windows.reduce<UsageWindow | null>(
    (best, w) => (best === null || (w.usedPct ?? -1) > (best.usedPct ?? -1) ? w : best),
    null,
  );
  for (const w of windows) {
    w.summary = w === tightest;
  }

  return {
    status: "available",
    planLabel: planParts.join(" · "),
    observedAt: now.toISOString(),
    windows,
    ...(balances.length > 0 ? { balances } : {}),
    details,
  };
}

function keyFingerprint(key: string): string {
  return createHash("sha256").update(key).digest("hex");
}

async function defaultReadKey(keyFile: string): Promise<string | null> {
  try {
    const raw = (await readFile(keyFile, "utf8")).trim();
    return raw || null;
  } catch (err) {
    if ((err as { code?: string }).code === "ENOENT") return null;
    throw err;
  }
}

async function defaultIsConfigured(keyFile: string, explicitEnv: boolean): Promise<boolean> {
  if (explicitEnv) return true;
  try {
    await stat(keyFile);
    return true;
  } catch {
    // Keep OpenRouter discoverable when the provisioned key directory exists on the host
    // even if no key has been stored yet.
    try {
      const dirInfo = await stat(dirname(keyFile));
      return dirInfo.isDirectory();
    } catch {
      return false;
    }
  }
}

export function createOpenRouterUsageSource(
  options: OpenRouterUsageSourceOptions = {},
): UsageSourceRegistration {
  const env = options.env ?? process.env;
  const explicitKeyEnv = Boolean(env.ORDER_UP_OPENROUTER_KEY_FILE?.trim());
  const keyFile = options.keyFile ?? env.ORDER_UP_OPENROUTER_KEY_FILE?.trim() ?? DEFAULT_OPENROUTER_KEY_FILE;
  const fetchApi = options.fetchApi ?? fetch;
  const now = options.now ?? Date.now;
  const readKey = options.readKey ?? (() => defaultReadKey(keyFile));
  const isConfigured = options.isConfigured ?? (() => defaultIsConfigured(keyFile, explicitKeyEnv));
  const rateLimits = new RateLimitTracker();

  const fetchEndpoint = async (path: string, key: string): Promise<Response> => {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 15_000);
    timer.unref?.();
    try {
      return await fetchApi(`${OPENROUTER_API}/${path}`, {
        headers: { Authorization: `Bearer ${key}`, Accept: "application/json" },
        redirect: "error",
        signal: controller.signal,
      });
    } finally {
      clearTimeout(timer);
    }
  };

  return {
    id: "openrouter-key",
    label: "OpenRouter",
    icon: "assets/openrouter.svg",
    providers: ["openrouter"],
    input: openRouterInputValidator,
    async discover(scope: UsageScope): Promise<UsageAccount[]> {
      if (scope.kind !== "global" && (scope.kind !== "session" || scope.provider !== "openrouter")) {
        return [];
      }
      let hasKey = false;
      try {
        hasKey = Boolean(await readKey());
      } catch {
        hasKey = false;
      }
      if (!hasKey && scope.kind !== "session" && !(await isConfigured())) {
        return [];
      }
      return [
        {
          key: "paseo",
          label: hasKey ? "API key" : "API key required",
          provider: "openrouter",
          input: { meter: "key" },
        },
      ];
    },
    async fetch(value: unknown): Promise<UsageReport> {
      await openRouterInputValidator.parseAsync(value);
      let key: string | null;
      try {
        key = await readKey();
      } catch {
        return {
          status: "error",
          error: "OpenRouter API key file could not be read. Check permissions on the host.",
        };
      }
      if (!key) {
        return {
          status: "unavailable",
          problem: {
            kind: "no_quota",
            detail: "No OpenRouter API key stored. Connect OpenRouter in Order Up Providers.",
          },
        };
      }

      const fp = keyFingerprint(key);
      const nowMs = now();
      const activeLimit = rateLimits.getActive(fp, nowMs);
      if (activeLimit) {
        return activeLimit;
      }

      let keyResponse: Response;
      let creditsResponse: Response | null = null;
      try {
        [keyResponse, creditsResponse] = await Promise.all([
          fetchEndpoint("key", key),
          fetchEndpoint("credits", key).catch(() => null),
        ]);
      } catch {
        return {
          status: "error",
          error: "OpenRouter usage service could not be reached. Retry Refresh later.",
        };
      }

      try {
        if (keyResponse.status === 401 || keyResponse.status === 403) {
          return {
            status: "unavailable",
            problem: {
              kind: "rejected",
              status: keyResponse.status,
              refreshedBy: "paseo-openrouter-key",
            },
          };
        }
        if (keyResponse.status === 429) {
          const waitMs = parseRetryAfterMs(keyResponse.headers.get("retry-after"), nowMs);
          const retryAtMs = nowMs + waitMs;
          const report: UsageReport = {
            status: "error",
            error: "429 · OpenRouter usage API rate limited. Wait for retry.",
            retryAt: new Date(retryAtMs).toISOString(),
          };
          rateLimits.record(fp, retryAtMs, report);
          return report;
        }
        if (keyResponse.status >= 500) {
          return {
            status: "error",
            error: `OpenRouter usage service is temporarily unavailable (HTTP ${keyResponse.status}). Retry Refresh later.`,
          };
        }
        if (!keyResponse.ok) {
          return {
            status: "error",
            error: `OpenRouter rejected the usage request (HTTP ${keyResponse.status}).`,
          };
        }

        const keyPayload = await readBoundedJson(keyResponse, DEFAULT_MAX_RESPONSE_BYTES);
        const keyInfo = parseOpenRouterKeyInfo(keyPayload);

        // Account credits are supplementary: a scoped key without credits access still
        // reports its own budget limit cleanly.
        let credits: OpenRouterCredits | null = null;
        if (creditsResponse?.ok) {
          try {
            const creditsPayload = await readBoundedJson(
              creditsResponse,
              DEFAULT_MAX_RESPONSE_BYTES,
            );
            credits = parseOpenRouterCredits(creditsPayload);
          } catch {
            credits = null;
          }
        }

        rateLimits.clear(fp);
        return formatOpenRouterReport(keyInfo, credits, new Date(nowMs));
      } catch {
        return {
          status: "error",
          error: "OpenRouter returned an unreadable usage response. Retry Refresh later.",
        };
      } finally {
        await keyResponse.body?.cancel().catch(() => {});
        await creditsResponse?.body?.cancel().catch(() => {});
      }
    },
  };
}
