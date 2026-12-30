// Hardened Paseo usage source for Maple (`id: "maple"`).
//
// Improvements over the legacy standalone `nixos_setup` plugin:
// - Remains discoverable when Maple is installed on the host even if signed out
//   or temporarily unreachable (surfaces `unavailable` / `error` instead of vanishing).
// - Emits strictly Paseo-schema-compliant `UsageReport` payloads (`problem` on
//   `unavailable`, bounded `retryAt` backoff on `429`).
// - Supports both `global` and `session` (`provider === "maple"`) scopes.
// - Enforces post-fetch account-swap protection so switching Maple accounts never
//   displays another account's credits under an outdated identity.
// - Runs `paseo-maple usage --json` with a strict allowlisted child environment
//   and never leaks raw subprocess stderr or credentials into user-facing reports.

import { execFile } from "node:child_process";
import { stat } from "node:fs/promises";
import { promisify } from "node:util";
import { z } from "zod";
import {
  clampPct,
  MIN_RATE_LIMIT_WAIT_MS,
  normalizeUsageUnit,
  RateLimitTracker,
  selectSafeChildEnv,
  toneFromUsedPct,
  type UsageAccount,
  type UsageBalance,
  type UsageDetail,
  type UsageReport,
  type UsageScope,
  type UsageSourceRegistration,
  type UsageTone,
  type UsageWindow,
} from "./shared";

const execFileAsync = promisify(execFile);

export const DEFAULT_MAPLE_BIN = "/run/current-system/sw/bin/paseo-maple";
const PLACEHOLDER_SIGNED_OUT_KEY = "signed-out";
const PLACEHOLDER_DEFAULT_KEY = "default";
const SAFE_KEY_RE = /^[A-Za-z0-9._-]{1,128}$/;

export interface MapleUsageWindowInput {
  id: string;
  label: string;
  short_label?: string;
  used_pct: number;
  remaining_pct: number;
  period_start?: string;
  resets_at?: string;
  duration_seconds?: number;
}

export type MapleUsageBalanceInput =
  | {
      id: "plan_credits";
      label: string;
      used: number;
      remaining: number;
      limit: number;
      unit: string;
      resets_at?: string;
    }
  | {
      id: "extra_credits";
      label: string;
      remaining: number;
      unit: string;
      credits_per_usd?: number;
      remaining_usd?: number;
      in_use?: boolean;
    };

export interface MapleUsageOutput {
  account: { id: string; email?: string };
  plan: {
    name?: string;
    product_name?: string;
    key?: string;
    group?: string;
    is_subscribed: boolean;
    subscription_status?: string;
    payment_provider?: string;
  };
  observed_at?: string;
  windows?: MapleUsageWindowInput[];
  balances?: MapleUsageBalanceInput[];
  can_chat?: boolean;
  chats_remaining?: number;
}

export type MapleProbeOutcome =
  | { kind: "ok"; usage: MapleUsageOutput }
  | { kind: "not_signed_in" }
  | { kind: "rejected"; status: number }
  | { kind: "rate_limited" }
  | { kind: "incompatible" }
  | { kind: "error" };

export type MapleUsageInput = {
  accountId: string;
};

export interface MapleUsageSourceOptions {
  binPath?: string;
  env?: NodeJS.ProcessEnv;
  now?: () => number;
  isInstalled?: (binPath: string) => Promise<boolean>;
  probeUsage?: (binPath: string, env: Record<string, string>) => Promise<MapleProbeOutcome>;
}

const mapleInputValidator: z.ZodType<MapleUsageInput> = z
  .object({
    accountId: z.string().regex(SAFE_KEY_RE),
  })
  .strict();

function sanitizeAccountKey(raw: string): string {
  const cleaned = raw.trim().replace(/[^A-Za-z0-9._-]/g, "_").slice(0, 128);
  return cleaned || PLACEHOLDER_DEFAULT_KEY;
}

export function classifyMapleExecFailure(stderr: string, stdout: string, code?: string): MapleProbeOutcome {
  const combined = `${stderr}\n${stdout}`.toLowerCase();
  if (code === "ENOENT") {
    return { kind: "incompatible" };
  }
  if (
    combined.includes("not logged in") ||
    combined.includes("not signed in") ||
    combined.includes("sign in") ||
    combined.includes("no active session") ||
    combined.includes("missing session") ||
    combined.includes("unauthenticated")
  ) {
    return { kind: "not_signed_in" };
  }
  if (combined.includes("401") || combined.includes("unauthorized")) {
    return { kind: "rejected", status: 401 };
  }
  if (combined.includes("403") || combined.includes("forbidden")) {
    return { kind: "rejected", status: 403 };
  }
  if (combined.includes("429") || combined.includes("rate limit") || combined.includes("too many requests")) {
    return { kind: "rate_limited" };
  }
  if (combined.includes("unknown command") || combined.includes("unrecognized") || combined.includes("incompatible")) {
    return { kind: "incompatible" };
  }
  return { kind: "error" };
}

async function defaultIsInstalled(binPath: string): Promise<boolean> {
  try {
    const info = await stat(binPath);
    return info.isFile();
  } catch {
    return false;
  }
}

async function defaultProbeMapleUsage(
  binPath: string,
  childEnv: Record<string, string>,
): Promise<MapleProbeOutcome> {
  try {
    const { stdout } = await execFileAsync(binPath, ["usage", "--json"], {
      timeout: 20_000,
      maxBuffer: 256 * 1024,
      env: childEnv,
    });
    const parsed = JSON.parse(stdout) as MapleUsageOutput;
    if (!parsed?.account?.id || !parsed?.plan) {
      return { kind: "not_signed_in" };
    }
    return { kind: "ok", usage: parsed };
  } catch (err) {
    const execErr = err as { code?: string; stderr?: string; stdout?: string };
    return classifyMapleExecFailure(
      typeof execErr?.stderr === "string" ? execErr.stderr : "",
      typeof execErr?.stdout === "string" ? execErr.stdout : "",
      typeof execErr?.code === "string" ? execErr.code : undefined,
    );
  }
}

export function formatMapleReport(usage: MapleUsageOutput, nowMs: number = Date.now()): UsageReport {
  const windows: UsageWindow[] = (usage.windows ?? []).map((w, index) => {
    const usedPct = clampPct(w.used_pct);
    const remainingPct = clampPct(
      typeof w.remaining_pct === "number" && Number.isFinite(w.remaining_pct)
        ? w.remaining_pct
        : 100 - usedPct,
    );
    return {
      id: w.id,
      label: w.label,
      ...(w.short_label ? { shortLabel: w.short_label } : {}),
      usedPct,
      remainingPct,
      resetsAt: w.resets_at ?? null,
      ...(typeof w.duration_seconds === "number" && Number.isFinite(w.duration_seconds)
        ? { durationSeconds: w.duration_seconds }
        : {}),
      tone: toneFromUsedPct(usedPct),
      summary: index === 0,
    };
  });

  const balances: UsageBalance[] = (usage.balances ?? []).map((b) => {
    if (b.id === "plan_credits") {
      const usedPct = b.limit > 0 ? (b.used / b.limit) * 100 : 0;
      return {
        id: b.id,
        label: b.label,
        used: b.used,
        remaining: b.remaining,
        limit: b.limit,
        unit: normalizeUsageUnit(b.unit),
        resetsAt: b.resets_at ?? null,
        tone: toneFromUsedPct(usedPct),
      };
    }
    const tone: UsageTone = b.in_use ? "warning" : "default";
    return {
      id: b.id,
      label: b.label,
      remaining: typeof b.remaining_usd === "number" ? b.remaining_usd : b.remaining,
      unit: typeof b.remaining_usd === "number" ? "usd" : normalizeUsageUnit(b.unit),
      resetsAt: null,
      tone,
    };
  });

  const details: UsageDetail[] = [];
  if (usage.plan.subscription_status) {
    details.push({
      id: "subscription_status",
      label: "Subscription",
      value: usage.plan.subscription_status,
    });
  }
  if (typeof usage.chats_remaining === "number" && Number.isFinite(usage.chats_remaining)) {
    details.push({
      id: "chats_remaining",
      label: "Chats remaining",
      value: String(usage.chats_remaining),
    });
  }

  const planLabel =
    usage.plan.name ||
    usage.plan.product_name ||
    (usage.plan.is_subscribed ? "Subscribed" : "Free");

  return {
    status: "available",
    planLabel,
    observedAt: usage.observed_at || new Date(nowMs).toISOString(),
    windows,
    ...(balances.length > 0 ? { balances } : {}),
    ...(details.length > 0 ? { details } : {}),
  };
}

function outcomeToNonOkReport(
  outcome: Exclude<MapleProbeOutcome, { kind: "ok" }>,
  nowMs: number,
  rateLimits: RateLimitTracker,
  rateLimitKey: string,
): UsageReport {
  switch (outcome.kind) {
    case "not_signed_in":
      return {
        status: "unavailable",
        problem: {
          kind: "no_quota",
          detail: "Maple is not signed in. Sign in via Order Up Providers or run paseo-maple-login.",
        },
      };
    case "rejected":
      return {
        status: "unavailable",
        problem: {
          kind: "rejected",
          status: outcome.status,
          refreshedBy: "paseo-maple-login",
        },
      };
    case "rate_limited": {
      const retryAtMs = nowMs + MIN_RATE_LIMIT_WAIT_MS;
      const report: UsageReport = {
        status: "error",
        error: "429 · Maple usage API rate limited. Wait for retry.",
        retryAt: new Date(retryAtMs).toISOString(),
      };
      rateLimits.record(rateLimitKey, retryAtMs, report);
      return report;
    }
    case "incompatible":
      return {
        status: "unavailable",
        problem: {
          kind: "no_quota",
          detail: "Installed paseo-maple CLI does not support structured usage reporting.",
        },
      };
    case "error":
      return {
        status: "error",
        error: "Maple usage service is temporarily unreachable. Retry Refresh later.",
      };
  }
}

export function createMapleUsageSource(
  options: MapleUsageSourceOptions = {},
): UsageSourceRegistration {
  const env = options.env ?? process.env;
  const binPath = options.binPath ?? env.ORDER_UP_MAPLE_BIN ?? DEFAULT_MAPLE_BIN;
  const now = options.now ?? Date.now;
  const isInstalled = options.isInstalled ?? defaultIsInstalled;
  const probeUsage = options.probeUsage ?? defaultProbeMapleUsage;
  const rateLimits = new RateLimitTracker();

  return {
    id: "maple",
    label: "Maple",
    icon: "assets/maple.svg",
    providers: ["maple"],
    input: mapleInputValidator,
    async discover(scope: UsageScope): Promise<UsageAccount[]> {
      if (scope.kind !== "global" && (scope.kind !== "session" || scope.provider !== "maple")) {
        return [];
      }
      if (!(await isInstalled(binPath))) {
        return [];
      }
      const outcome = await probeUsage(binPath, selectSafeChildEnv(env));
      if (outcome.kind === "ok") {
        const key = sanitizeAccountKey(outcome.usage.account.id);
        return [
          {
            key,
            label: outcome.usage.account.email ?? outcome.usage.account.id,
            provider: "maple",
            input: { accountId: key },
          },
        ];
      }
      // Keep Maple visible when installed so signed-out or transient failures show
      // an actionable status instead of disappearing from Paseo's usage view.
      const fallbackKey =
        outcome.kind === "not_signed_in" || outcome.kind === "rejected"
          ? PLACEHOLDER_SIGNED_OUT_KEY
          : PLACEHOLDER_DEFAULT_KEY;
      return [
        {
          key: fallbackKey,
          label: outcome.kind === "not_signed_in" ? "Sign in required" : "Maple",
          provider: "maple",
          input: { accountId: fallbackKey },
        },
      ];
    },
    async fetch(value: unknown): Promise<UsageReport> {
      const { accountId } = await mapleInputValidator.parseAsync(value);
      const nowMs = now();
      const activeLimit = rateLimits.getActive(accountId, nowMs);
      if (activeLimit) {
        return activeLimit;
      }
      if (!(await isInstalled(binPath))) {
        return {
          status: "unavailable",
          problem: {
            kind: "no_quota",
            detail: "Maple CLI is not installed on this host.",
          },
        };
      }
      const outcome = await probeUsage(binPath, selectSafeChildEnv(env));
      if (outcome.kind !== "ok") {
        return outcomeToNonOkReport(outcome, nowMs, rateLimits, accountId);
      }
      rateLimits.clear(accountId);
      const observedKey = sanitizeAccountKey(outcome.usage.account.id);
      const isPlaceholder =
        accountId === PLACEHOLDER_SIGNED_OUT_KEY || accountId === PLACEHOLDER_DEFAULT_KEY;
      if (!isPlaceholder && observedKey !== accountId) {
        return {
          status: "unavailable",
          problem: {
            kind: "no_quota",
            detail: "Signed-in Maple account changed; refresh usage discovery.",
          },
        };
      }
      return formatMapleReport(outcome.usage, nowMs);
    },
  };
}
