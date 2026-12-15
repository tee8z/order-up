import {
  testHealthReport,
  testHealthStatus,
  type TestHealthEntry,
  type TestHealthReport,
  type TestHealthStatus,
} from "../shared/test-health";
import { extractErrorMessage, orderUpGet } from "./order-up-http";

const FETCH_TIMEOUT_MS = 4000;
const MAX_RESPONSE_BYTES = 256 * 1024;
const MAX_TESTS = 200;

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

function parseStatus(value: unknown): TestHealthStatus | null {
  const parsed = testHealthStatus.safeParse(typeof value === "string" ? value.trim() : value);
  return parsed.success ? parsed.data : null;
}

function unreachableTestHealth(
  windowDays: number,
  errorMessage: string | null = null,
): TestHealthReport {
  return {
    reachable: false,
    errorMessage,
    windowDays,
    repository: null,
    query: null,
    counts: {
      healthy: 0,
      flaky: 0,
      broken: 0,
      unknown: 0,
    },
    tests: [],
  };
}

function parseTests(raw: unknown): TestHealthEntry[] {
  if (!Array.isArray(raw)) return [];
  const out: TestHealthEntry[] = [];
  for (const item of raw) {
    if (out.length >= MAX_TESTS) break;
    if (!isRecord(item)) continue;
    const repository = optionalString(item.repository);
    const testName = optionalString(item.test_name);
    const healthStatus = parseStatus(item.health_status);
    if (!repository || !testName || !healthStatus) continue;
    out.push({
      repository,
      testName,
      healthStatus,
      passCount: nonNegInt(item.pass_count),
      failCount: nonNegInt(item.fail_count),
      flakeCount: nonNegInt(item.flake_count),
      hungCount: nonNegInt(item.hung_count),
      distinctHeadsFailed: nonNegInt(item.distinct_heads_failed),
      lastOutcome: optionalString(item.last_outcome) ?? "unknown",
      lastObserved: stringOrEmpty(item.last_observed),
      lastHead: optionalString(item.last_head),
      lastUrl: optionalString(item.last_url),
      openFlakeIssue: optionalString(item.open_flake_issue),
    });
  }
  return out;
}

export function parseTestHealthPayload(raw: unknown, fallbackDays = 14): TestHealthReport {
  if (!isRecord(raw) || typeof raw.window_days !== "number" || !Array.isArray(raw.tests)) {
    return unreachableTestHealth(fallbackDays, "Unexpected test-health payload from order-up-server.");
  }
  const countsRaw = isRecord(raw.counts) ? raw.counts : {};
  return testHealthReport.parse({
    reachable: true,
    errorMessage: null,
    windowDays: nonNegInt(raw.window_days, fallbackDays) || fallbackDays,
    repository: optionalString(raw.repository),
    query: optionalString(raw.query),
    counts: {
      healthy: nonNegInt(countsRaw.healthy),
      flaky: nonNegInt(countsRaw.flaky),
      broken: nonNegInt(countsRaw.broken),
      unknown: nonNegInt(countsRaw.unknown),
    },
    tests: parseTests(raw.tests),
  });
}

export async function readTestHealth(
  input: { repo?: string; status?: TestHealthStatus; days?: number; limit?: number } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<TestHealthReport> {
  const days =
    typeof input.days === "number" && Number.isSafeInteger(input.days) && input.days >= 1
      ? Math.min(90, input.days)
      : 14;
  const params = new URLSearchParams();
  params.set("days", String(days));
  const repo = input.repo?.trim();
  if (repo) params.set("repo", repo);
  if (input.status) params.set("status", input.status);
  if (typeof input.limit === "number" && Number.isSafeInteger(input.limit) && input.limit > 0) {
    params.set("limit", String(Math.min(200, input.limit)));
  }
  const path = `/api/v1/tests?${params.toString()}`;
  try {
    const reply = await orderUpGet(path, {
      timeoutMs: FETCH_TIMEOUT_MS,
      maxBytes: MAX_RESPONSE_BYTES,
      env,
    });
    if (reply.status < 200 || reply.status >= 300) {
      return unreachableTestHealth(
        days,
        extractErrorMessage(reply.body, `order-up-server returned HTTP ${reply.status}`),
      );
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(reply.body);
    } catch {
      return unreachableTestHealth(days, "order-up-server returned invalid JSON for test health.");
    }
    return parseTestHealthPayload(parsed, days);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return unreachableTestHealth(days, message);
  }
}

export async function testHealthHandler(
  input: { repo?: string; status?: TestHealthStatus; days?: number; limit?: number } = {},
): Promise<TestHealthReport> {
  return readTestHealth(input);
}
