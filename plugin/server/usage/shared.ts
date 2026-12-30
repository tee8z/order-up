// Shared Paseo 0.19+ usage-source contract, bounded HTTP/JSON decoding, and
// rate-limit backoff helpers (modeled on Ghost Kitchen's hosted usage rigor).
//
// Invariants:
// - Never include raw credentials, API keys, OAuth tokens, or unredacted upstream
//   response bodies in returned reports, logs, or thrown errors.
// - Every returned report conforms strictly to Paseo's `UsageReportSchema`:
//   `available`, `unavailable` (with typed `problem`), or `error` (with optional `retryAt`).

import type { PluginServerContext } from "@getpaseo/plugin/server";
import type {
  UsageAccount,
  UsageBalance,
  UsageDetail,
  UsageProblem,
  UsageReport as BaseUsageReport,
  UsageScope,
  UsageSourceRegistration,
  UsageWindow,
} from "@getpaseo/plugin/server/usage";

export type {
  UsageAccount,
  UsageBalance,
  UsageDetail,
  UsageProblem,
  UsageScope,
  UsageSourceRegistration,
  UsageWindow,
};

export type UsageTone = NonNullable<UsageWindow["tone"]>;
export type UsageBalanceUnit = UsageBalance["unit"];

/**
 * Extends `@getpaseo/plugin@0.17.3`'s `UsageReport` error branch with the optional
 * `retryAt` ISO timestamp supported by Paseo >= 0.19.1 (`UsageErrorReportSchema`).
 */
export type UsageReport =
  | BaseUsageReport
  | {
      status: "error";
      error: string;
      retryAt?: string;
    };

export type UsageCapableServer = Partial<Pick<PluginServerContext, "registerUsageSource">>;

export function normalizeUsageUnit(raw: string | undefined): UsageBalanceUnit {
  switch (raw?.trim().toLowerCase()) {
    case "usd":
      return "usd";
    case "requests":
      return "requests";
    case "tokens":
      return "tokens";
    default:
      return "credits";
  }
}

export const MIN_RATE_LIMIT_WAIT_MS = 5 * 60 * 1000;
export const MAX_RATE_LIMIT_WAIT_MS = 24 * 60 * 60 * 1000;
export const DEFAULT_MAX_RESPONSE_BYTES = 1024 * 1024;

export function toneFromUsedPct(usedPct: number): UsageTone {
  return usedPct >= 90 ? "danger" : usedPct >= 75 ? "warning" : "default";
}

export function clampPct(value: number): number {
  if (!Number.isFinite(value)) return 0;
  return Math.min(100, Math.max(0, Math.round(value * 10) / 10));
}

/**
 * Parses an HTTP `Retry-After` header (seconds or HTTP date) into a clamped
 * backoff delay (`[5m, 24h]`), matching Paseo and Ghost Kitchen collectors so
 * untrusted upstream headers can never park a meter indefinitely or cause hot loops.
 */
export function parseRetryAfterMs(header: string | null | undefined, nowMs: number): number {
  const trimmed = header?.trim() ?? "";
  let requested = 0;
  if (trimmed) {
    const seconds = Number(trimmed);
    if (Number.isFinite(seconds) && seconds >= 0) {
      requested = seconds * 1000;
    } else {
      const parsedDate = Date.parse(trimmed);
      if (Number.isFinite(parsedDate)) {
        requested = parsedDate - nowMs;
      }
    }
  }
  return Math.min(MAX_RATE_LIMIT_WAIT_MS, Math.max(MIN_RATE_LIMIT_WAIT_MS, requested));
}

/**
 * Reads a JSON HTTP response body with a strict upper byte cap so an oversized
 * or malformed upstream body can never exhaust daemon memory.
 */
export async function readBoundedJson(
  response: Response,
  maxBytes: number = DEFAULT_MAX_RESPONSE_BYTES,
): Promise<unknown> {
  if (!response.body) {
    const text = await response.text();
    if (Buffer.byteLength(text, "utf8") > maxBytes) {
      throw new Error("Usage response exceeded size limit.");
    }
    return JSON.parse(text);
  }
  const reader = response.body.getReader();
  const chunks: Buffer[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {
        throw new Error("Usage response exceeded size limit.");
      }
      chunks.push(Buffer.from(value));
    }
  } finally {
    reader.releaseLock();
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

/**
 * Tracks per-identity 429 cooldown windows so repeated Refreshes honor upstream
 * rate limits while immediately clearing backoff if the credential changes.
 */
export class RateLimitTracker {
  private readonly windows = new Map<string, { retryAtMs: number; report: UsageReport }>();

  getActive(key: string, nowMs: number): UsageReport | null {
    for (const [id, entry] of this.windows) {
      if (entry.retryAtMs <= nowMs) {
        this.windows.delete(id);
      }
    }
    const current = this.windows.get(key);
    return current && current.retryAtMs > nowMs ? current.report : null;
  }

  record(key: string, retryAtMs: number, report: UsageReport): void {
    this.windows.set(key, { retryAtMs, report });
  }

  clear(key: string): void {
    this.windows.delete(key);
  }
}

/**
 * Copies only safe, non-secret environment variables for invoking local usage
 * CLIs so unrelated provider credentials never cross subprocess boundaries.
 */
export function selectSafeChildEnv(env: NodeJS.ProcessEnv): Record<string, string> {
  const allowlist = [
    "HOME",
    "PATH",
    "LANG",
    "LC_ALL",
    "TZ",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "XDG_STATE_HOME",
  ];
  const out: Record<string, string> = {};
  for (const key of allowlist) {
    const value = env[key];
    if (typeof value === "string") {
      out[key] = value;
    }
  }
  return out;
}
