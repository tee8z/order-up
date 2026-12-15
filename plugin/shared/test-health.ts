import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

export const testHealthStatus = z.enum(["flaky", "broken", "healthy", "unknown"]);
export type TestHealthStatus = z.infer<typeof testHealthStatus>;

export const testHealthEntry = z.object({
  repository: z.string(),
  testName: z.string(),
  healthStatus: testHealthStatus,
  passCount: z.number().int().nonnegative(),
  failCount: z.number().int().nonnegative(),
  flakeCount: z.number().int().nonnegative(),
  hungCount: z.number().int().nonnegative(),
  distinctHeadsFailed: z.number().int().nonnegative(),
  lastOutcome: z.string(),
  lastObserved: z.string(),
  lastHead: z.string().nullable(),
  lastUrl: z.string().nullable(),
  openFlakeIssue: z.string().nullable(),
});
export type TestHealthEntry = z.infer<typeof testHealthEntry>;

export const testHealthCounts = z.object({
  healthy: z.number().int().nonnegative(),
  flaky: z.number().int().nonnegative(),
  broken: z.number().int().nonnegative(),
  unknown: z.number().int().nonnegative(),
});
export type TestHealthCounts = z.infer<typeof testHealthCounts>;

export const testHealthReport = z.object({
  reachable: z.boolean(),
  errorMessage: z.string().nullable().default(null),
  windowDays: z.number().int().positive(),
  repository: z.string().nullable(),
  query: z.string().nullable(),
  counts: testHealthCounts,
  tests: z.array(testHealthEntry),
});
export type TestHealthReport = z.infer<typeof testHealthReport>;

export const orderUpTestsHealth = defineRpc({
  name: "order-up.tests",
  input: z.object({
    repo: z.string().optional(),
    status: testHealthStatus.optional(),
    days: z.number().int().min(1).max(90).optional(),
    limit: z.number().int().min(1).max(200).optional(),
  }),
  output: testHealthReport,
});

/**
 * Returns broken and flaky tests ordered by severity (`broken` before `flaky`),
 * then total failure/flake incidents descending, then test name.
 */
export function unhealthyTests(
  tests: readonly TestHealthEntry[],
): TestHealthEntry[] {
  return tests
    .filter((t) => t.healthStatus === "broken" || t.healthStatus === "flaky")
    .sort((a, b) => {
      if (a.healthStatus !== b.healthStatus) {
        return a.healthStatus === "broken" ? -1 : 1;
      }
      const aIncidents = a.failCount + a.hungCount + a.flakeCount;
      const bIncidents = b.failCount + b.hungCount + b.flakeCount;
      if (aIncidents !== bIncidents) {
        return bIncidents - aIncidents;
      }
      return a.testName.localeCompare(b.testName);
    });
}
