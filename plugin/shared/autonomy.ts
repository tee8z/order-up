import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

export const verifiedAutonomyMetricsSchema = z.object({
  terminal_runs: z.number().int().nonnegative().default(0),
  cancelled_runs: z.number().int().nonnegative().default(0),
  verified_merged_runs: z.number().int().nonnegative().default(0),
  unverified_merged_runs: z.number().int().nonnegative().default(0),
  first_pass_merged_runs: z.number().int().nonnegative().default(0),
  assisted_verified_runs: z.number().int().nonnegative().default(0),
  total_retry_cycles: z.number().int().nonnegative().default(0),
  verified_files_changed: z.number().int().nonnegative().default(0),
  verified_insertions: z.number().int().nonnegative().default(0),
  verified_deletions: z.number().int().nonnegative().default(0),
  verified_loc: z.number().int().nonnegative().default(0),
  runs_with_loc: z.number().int().nonnegative().default(0),
  total_tokens: z.number().int().nonnegative().default(0),
  merged_prs: z.number().int().nonnegative().optional(),
  runs_with_reported_cost: z.number().int().nonnegative().optional(),
  reported_cost_per_merged_pr_usd: z.number().nonnegative().nullable().optional(),
  total_cost_usd: z.number().nonnegative().default(0),
  total_sandbox_minutes: z.number().nonnegative().default(0),
  runs_with_sandbox_time: z.number().int().nonnegative().default(0),
  verified_merge_rate: z.number().nullable().optional(),
  first_pass_merge_rate: z.number().nullable().optional(),
  first_pass_yield: z.number().nullable().optional(),
  call_rate: z.number().nullable().optional(),
  unassisted_rate: z.number().nullable().optional(),
  verified_autonomy_score: z.number().nullable().optional(),
  verified_loc_per_sandbox_minute: z.number().nullable().optional(),
  verified_loc_per_1k_tokens: z.number().nullable().optional(),
  verified_loc_per_usd: z.number().nullable().optional(),
});

export const repoAutonomyRowSchema = z.object({
  target_id: z.string(),
  repository: z.string(),
  metrics: verifiedAutonomyMetricsSchema,
});

export const modelFamilyAutonomyRowSchema = z.object({
  family: z.string(),
  metrics: verifiedAutonomyMetricsSchema,
});

export const modelPairingAutonomyRowSchema = z.object({
  line_cook_provider: z.string(),
  line_cook_model: z.string(),
  line_cook_family: z.string(),
  sous_chef_provider: z.string().nullable().optional(),
  sous_chef_model: z.string().nullable().optional(),
  sous_chef_family: z.string().nullable().optional(),
  cross_model: z.boolean().default(false),
  metrics: verifiedAutonomyMetricsSchema,
});

export const verifiedAutonomyReportSchema = z.object({
  schema_version: z.number().int().positive().default(1),
  observed_at: z.string().default(""),
  window_days: z.number().int().positive().default(30),
  target_filter: z.string().nullable().optional(),
  repository_filter: z.string().nullable().optional(),
  overall: verifiedAutonomyMetricsSchema,
  interruption_weeks: z.array(z.object({
    start: z.string(),
    end_exclusive: z.string(),
    completed: z.number().int().nonnegative(),
    interruptions: z.number().int().nonnegative(),
    completed_per_interruption: z.number().nonnegative().nullable(),
  })).optional(),
  by_repository: z.array(repoAutonomyRowSchema).default([]),
  by_line_cook_family: z.array(modelFamilyAutonomyRowSchema).default([]),
  by_pairing: z.array(modelPairingAutonomyRowSchema).default([]),
});

export const verifiedAutonomyResultSchema = verifiedAutonomyReportSchema.extend({
  reachable: z.boolean().default(true),
  errorMessage: z.string().nullable().optional(),
});

export type VerifiedAutonomyMetrics = z.infer<typeof verifiedAutonomyMetricsSchema>;
export type RepoAutonomyRow = z.infer<typeof repoAutonomyRowSchema>;
export type ModelFamilyAutonomyRow = z.infer<typeof modelFamilyAutonomyRowSchema>;
export type ModelPairingAutonomyRow = z.infer<typeof modelPairingAutonomyRowSchema>;
export type VerifiedAutonomyReport = z.infer<typeof verifiedAutonomyReportSchema>;
export type VerifiedAutonomyResult = z.infer<typeof verifiedAutonomyResultSchema>;

export const orderUpAutonomy = defineRpc({
  name: "order-up.autonomy",
  input: z.object({
    window_days: z.number().int().min(1).max(365).optional(),
    target: z.string().optional(),
  }),
  output: verifiedAutonomyResultSchema,
});
