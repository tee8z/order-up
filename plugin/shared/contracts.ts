import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";
import { runShareSchema } from "./paseo-threads";
const marker = z.object({ read: z.boolean(), archived: z.boolean(), until: z.number().int().nullable() });
const cursor = z.tuple([z.string(), z.string()]).nullable();
const digest = z.object({
  next: cursor,
  server_id: z.string().min(1),
  items: z.array(z.object({ event_id: z.string(), parent_unavailable: z.boolean(), share: runShareSchema, marker: marker.nullable() })),
});
export type Digest = z.infer<typeof digest>;
export type DigestItem = Digest["items"][number];

export const issue = z.object({
  id: z.number(), identifier: z.string(), project_id: z.number(), title: z.string(),
  description: z.string().nullish().transform(value => value ?? ""), status: z.string(), seq: z.number(),
  fleet_target: z.string().nullish(),
  // When the tracker last touched the issue. The Tasks tab orders and dates by it.
  created_at: z.string().nullish(), updated_at: z.string().nullish(),
  needs_owner: z.boolean().optional(), needs_human: z.boolean().default(false), labels: z.array(z.string()).default([]),
  assignees: z.array(z.object({username: z.string()})).default([]),
  waits: z.array(z.object({
    id: z.number().optional(),
    kind: z.string().nullish().transform(value => value ?? "user"),
    note: z.string().nullish().transform(value => value ?? ""),
    can_clear: z.boolean().optional(),
    created_at: z.string().nullish().catch(null),
    created_by: z.string().nullish().catch(null),
    owner_wait: z.boolean().optional(),
    decision_question: z.string().optional(),
    paseo_decision: z.boolean().optional(),
    paseo_decision_closed: z.boolean().optional(),
    paseo_agent_id: z.string().uuid().nullish(),
    username: z.string().nullish(),
    state: z.string().nullish().transform(value => value ?? "holding"),
  })).default([]),
});
export type Issue = z.infer<typeof issue>;
export const run = z.object({
  id: z.string(), issue_id: z.number(), identifier: z.string(), title: z.string(),
  stage: z.string(), attempt: z.number(), fixRound: z.number().int().optional(), canRetry:z.boolean().optional(), attemptLabel:z.string().optional(), created: z.string(), updated: z.string(),
  head: z.string().nullable(), tree: z.string().nullable(), agent_id: z.string().nullable(),
  target_id: z.string(), stage_id: z.string().default(""),
  inbox_question: z.object({
    parent_unavailable: z.boolean().optional(),
    question_id: z.string(), server_id: z.string(), conversation_agent_id: z.string(),
    worker_agent_id: z.string().nullable(), created: z.string(),
  }).optional(),
  task_kind:z.string().optional(),
  ci_environment:z.object({observed:z.string(),total:z.number(),checks:z.array(z.object({name:z.string(),url:z.string(),message:z.string()}))}).optional(),
  owner_feedback:z.object({observed:z.string(), total:z.number(), reviews:z.array(z.object({
    id:z.number(), state:z.string(), body:z.string(), submitted_at:z.string(),
    comments:z.array(z.object({id:z.number(),body:z.string(),path:z.string(),line:z.number().nullable(),
      side:z.string().nullish(),original_line:z.number().nullish()})),
  }))}).optional(),
  feedback_parent:z.string().nullish(), published_head:z.string().nullish(),
  coder_provider:z.string().nullish(), coder_model:z.string().nullish(),
  reviewer_provider:z.string().nullish(), reviewer_model:z.string().nullish(),
  summary: z.string(), pr_url: z.string().nullable(), cancel: z.number(),
});
export type Run = z.infer<typeof run>;
export const providerInfoEntry = z.object({
  label: z.string().nullish(),
  adapter: z.string().nullish(),
  family: z.string().nullish(),
  model_families: z.record(z.string(), z.string()).optional(),
  coding_model: z.string().nullish(),
  review_model: z.string().nullish(),
  advisor_model: z.string().nullish(),
  recon_model: z.string().nullish(),
  allow_coder: z.boolean().optional(),
  allow_review: z.boolean().optional(),
  allow_advisor: z.boolean().optional(),
  allow_recon: z.boolean().optional(),
  status: z.string().nullish(),
  available: z.boolean().optional(),
  error_detail: z.string().nullish(),
});
export type ProviderInfoEntry = z.infer<typeof providerInfoEntry>;
export const effectiveActor = z.object({
  provider: z.string(),
  model: z.string(),
  family: z.string().nullish(),
  label: z.string().nullish(),
  independence: z.string().nullish(),
});
export type EffectiveActor = z.infer<typeof effectiveActor>;
export const builderProviderEntry = z.object({
  provider: z.string(),
  label: z.string().nullish(),
  status: z.string(),
  available: z.boolean(),
  isolated: z.boolean().default(false),
  error_detail: z.string().nullish(),
});
export type BuilderProviderEntry = z.infer<typeof builderProviderEntry>;
export const advisorPolicyEntry = z.object({
  enabled: z.boolean().default(false),
  max_calls: z.number().int().nonnegative().default(0),
  require_other_family: z.boolean().default(true),
  checkpoints: z.array(z.string()).default([]),
});
export type AdvisorPolicyEntry = z.infer<typeof advisorPolicyEntry>;
export const reconPolicyEntry = z.object({
  enabled: z.boolean().default(false),
});
export type ReconPolicyEntry = z.infer<typeof reconPolicyEntry>;
export const agentPreferences = z.object({
  revision: z.number().int().nonnegative(), order: z.array(z.string()), disabled: z.array(z.string()),
  coder: z.string().nullable(), reviewer: z.string().nullable(),
  advisor: z.string().nullish(), recon: z.string().nullish(),
  enrolled: z.array(z.string()).optional(),
  cooldowns: z.record(z.string(), z.object({reason:z.enum(['authentication','quota']), until:z.number()})).optional(),
  models: z.record(z.string(), z.string()).optional(),
  review_models: z.record(z.string(), z.string()).optional(),
  catalog_providers: z.array(z.string()).optional(),
  pinned_models: z.record(z.string(), z.array(z.string())).optional(),
  catalog_models: z.record(z.string(), z.array(z.object({id:z.string(), label:z.string()}))).optional(),
  provider_info: z.record(z.string(), providerInfoEntry).optional(),
  effective_coder: effectiveActor.nullish(),
  effective_coder_error: z.string().nullish(),
  effective_reviewer: effectiveActor.nullish(),
  effective_reviewer_error: z.string().nullish(),
  effective_advisor: effectiveActor.nullish(),
  effective_advisor_error: z.string().nullish(),
  advisor_policy: advisorPolicyEntry.nullish(),
  effective_recon: effectiveActor.nullish(),
  effective_recon_error: z.string().nullish(),
  recon_policy: reconPolicyEntry.nullish(),
  builder_providers: z.array(builderProviderEntry).optional(),
});
export type AgentPreferences = z.infer<typeof agentPreferences>;
const builderWatcherActionRecord = z.object({
  action: z.string(),
  target: z.string(),
  session: z.string().nullish(),
  reason: z.string(),
  outcome: z.string(),
  detail: z.string().nullish(),
});
const builderWatcherRunRecord = z.object({
  run_id: z.string(),
  at: z.string(),
  trigger: z.string(),
  mode: z.enum(["shadow", "remediate"]),
  status: z.string(),
  provider: z.string().nullish(),
  model: z.string().nullish(),
  summary: z.string(),
  tripwire_codes: z.array(z.string()).default([]),
  actions: z.array(builderWatcherActionRecord).default([]),
  issues_filed: z.array(z.string()).default([]),
  escalations_raised: z.array(z.string()).default([]),
  paseo_agent_id: z.string().nullish(),
});
const builderWatcherEscalation = z.object({
  id: z.string(),
  fingerprint: z.string(),
  title: z.string(),
  reason: z.string(),
  recommended_action: z.string(),
  severity: z.string(),
  issue_ref: z.string().nullish(),
  issue_id: z.number().int().nullish(),
  watcher_run_id: z.string().nullish(),
  paseo_agent_id: z.string().nullish(),
  created_at: z.string(),
  dismissed: z.boolean().default(false),
  dismissed_at: z.string().nullish(),
});
// Defaults mirror `BuilderWatcherConfig::default()` in
// `crates/order-up-controller/src/builder_watcher.rs`, so a settings row persisted before a
// field existed still parses instead of invalidating the whole snapshot.
const builderWatcherConfig = z.object({
  enabled: z.boolean().default(false),
  mode: z.enum(["shadow", "remediate"]).default("shadow"),
  tripwire_interval_secs: z.number().int().positive().default(300),
  audit_interval_secs: z.number().int().positive().default(14_400),
  anomaly_cooldown_secs: z.number().int().positive().default(1_800),
  provider: z.string().nullish(),
  model: z.string().nullish(),
  max_remediations_per_hour: z.number().int().positive().default(3),
  max_issues_per_day: z.number().int().positive().default(4),
});
export const builderWatcherState = z.object({
  config: builderWatcherConfig,
  last_tripwire_at: z.string().nullish(),
  last_ai_run_at: z.string().nullish(),
  last_audit_at: z.string().nullish(),
  last_trigger: z.string().nullish(),
  last_status: z.string().nullish(),
  last_summary: z.string().nullish(),
  last_error: z.string().nullish(),
  recent_runs: z.array(builderWatcherRunRecord).default([]),
  active_escalations: z.array(builderWatcherEscalation).default([]),
});
export type BuilderWatcherState = z.infer<typeof builderWatcherState>;
const maintenanceKind = z.enum(["dependency-update","flaky-test"]);
const maintenanceTask = z.discriminatedUnion("kind",[
  z.object({kind:z.literal("dependency-update"), workspace:z.string().min(1).max(200),
    crate:z.string().min(1).max(64),version:z.string().min(1).max(128)}),
  z.object({kind:z.literal("flaky-test"), workspace:z.string().min(1).max(200),
    test:z.string().min(1).max(256),failure:z.string().min(1).max(8192)}),
]);
export type MaintenanceTask = z.infer<typeof maintenanceTask>;
const action = z.discriminatedUnion("action", [
  z.object({action: z.literal("snapshot")}),
  z.object({ action: z.literal("share_digest"), before: cursor }),
  z.object({ action: z.literal("mark_share"), event_id: z.string().min(1),
    expected: marker.nullable(), mark: z.enum(["read", "archive", "snooze", "restore"]) }),
  z.object({action:z.literal("queue_status")}),
  z.object({action:z.literal("enqueue"),run_id:z.string().uuid(),head:z.string().regex(/^[a-f0-9]{40}$/)}),
  z.object({action:z.literal("dequeue"),id:z.number().int().positive()}),
  z.object({action: z.literal("detail"), issue_id: z.number().int().positive()}),
  z.object({action: z.literal("enqueue_run"), target_id:z.string().trim().min(1).max(48),
    title:z.string().trim().min(1).max(200), instructions:z.string().trim().min(20).max(20000)}),
  z.object({action: z.literal("create"), project_id:z.number().int().positive().optional(), project: z.string().min(1).max(32),
    title: z.string().trim().min(1).max(200), description: z.string().max(20000)}),
  z.object({action: z.literal("reply"), issue_id: z.number().int().positive(),
    content: z.string().trim().min(1).max(12000), context_only: z.boolean().optional()}),
  z.object({action: z.literal("edit"), issue_id: z.number().int().positive(), seq: z.number().int(), title:z.string().trim().min(1).max(200), description:z.string().max(20000)}),
  z.object({action: z.literal("update"), issue_id: z.number().int().positive(), seq: z.number().int(),
    status: z.enum(["backlog", "todo", "done", "cancelled"])}),
  z.object({action: z.literal("clear_wait"), issue_id: z.number().int().positive(), wait_id: z.number().int().positive()}),
  z.object({action: z.literal("queue_fleet"), issue_id: z.number().int().positive(), seq: z.number().int(),
    child_ids:z.array(z.number().int().positive()).min(1)}),
  z.object({action: z.literal("queue"), issue_id: z.number().int().positive(), seq: z.number().int(), target_id: z.string().max(48).optional(),
    task:maintenanceTask.optional(), stage_id: z.string().regex(/^[a-z][a-z0-9-]{0,31}$/).optional()}),
  z.object({action: z.literal("cancel"), run_id: z.string().uuid()}),
  z.object({action: z.literal("retry"), run_id: z.string().uuid()}),
  z.object({action: z.literal("publish"), run_id: z.string().uuid(), head: z.string().regex(/^[a-f0-9]{40}$/)}),
  z.object({action: z.literal("agents"), revision: z.number().int().nonnegative(),
    operation: z.enum(["enable","disable","prefer","coder","reviewer","advisor","recon","model","review_model"]), provider: z.string().max(48).nullable(),
    model: z.string().max(100).nullable().optional()}),
  z.object({action: z.literal("consolidate_skills"), target_id: z.string().min(1).max(64),
    limit: z.number().int().min(1).max(500).optional(),
    min_lessons: z.number().int().min(1).max(500).optional(),
    dry_run: z.boolean().optional()}),
  z.object({action: z.literal("schedule"), enabled: z.boolean(), hour: z.number().int().min(0).max(23),
    minute: z.number().int().min(0).max(59)}),
  z.object({
    action: z.literal("builder_watcher"),
    operation: z.enum(["status", "configure", "run_now", "dismiss_escalation"]),
    enabled: z.boolean().optional(),
    mode: z.enum(["shadow", "remediate"]).optional(),
    tripwire_interval_secs: z.number().int().min(60).max(3600).optional(),
    audit_interval_secs: z.number().int().min(1800).max(604800).optional(),
    anomaly_cooldown_secs: z.number().int().min(300).max(86400).optional(),
    provider: z.string().max(48).nullable().optional(),
    model: z.string().max(100).nullable().optional(),
    max_remediations_per_hour: z.number().int().min(1).max(20).optional(),
    max_issues_per_day: z.number().int().min(1).max(20).optional(),
    fingerprint: z.string().max(128).optional(),
    id: z.string().max(128).optional(),
    sync: z.boolean().optional(),
  }),
]);
export const result = z.object({
  git_queue:z.array(z.object({
    id:z.number().int().optional(), run_id:z.string().optional(), target:z.string(), target_ref:z.string(),
    source_ref:z.string(), source_head:z.string(), candidate:z.string().nullish(), state:z.string(),
    position:z.number().int().nullish(), can_approve:z.boolean().optional(), can_enqueue:z.boolean().optional(), message:z.string().nullish(),
  })).optional(),
  digest: digest.optional(),
  inbox: z.object({default_project_id:z.number().int().positive().nullable()}).optional(),
  identifier: z.string().optional(),
  message: z.string().optional(), issues: z.array(issue).optional(), runs: z.array(run).optional(),
  projects: z.array(z.object({id: z.number(), identifier: z.string(), name: z.string()})).optional(),
  fleet_queue_available:z.boolean().optional(),
  maintenance_tasks:z.array(maintenanceKind).optional(),
  fleet_children: z.array(z.object({target:z.string(),issue:z.string().nullable(),issue_id:z.number().nullable(),
    preparation:z.string(),run_stage:z.string().nullable()})).optional(),
  issue: issue.optional(), comments: z.array(z.object({id: z.number(), content: z.string(),
    username: z.string().nullable().optional(), created_at: z.string()})).optional(),
  agents: agentPreferences.optional(),
  schedule: z.object({enabled: z.boolean(), hour: z.number(), minute: z.number(),
    timezone: z.literal("America/New_York"), last: z.string().nullable()}).optional(),
  builder_watcher: builderWatcherState.optional(),
  health: z.object({worker_ready: z.boolean(), controller_live: z.boolean(), message: z.string()}).optional(),
  targets: z.array(z.object({id:z.string(),name:z.string(),project:z.string(),repository:z.string(),deployment:z.string(),
    stages:z.array(z.object({id:z.string(),name:z.string(),trigger:z.string(),runnable:z.boolean()})).default([]),
    stage_error:z.string().optional()})).optional(),
  log: z.string().optional(),
});
export type Result = z.infer<typeof result>;
export const kitchenRpc = defineRpc({name: "kitchen.request", input: action, output: result});
