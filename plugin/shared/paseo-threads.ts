import { defineRpc, defineSubscription } from "@getpaseo/plugin";
import { z } from "zod";

export const RUN_CARD_KIND = "order-up-run-card";
export const RUN_CARD_VERSION = 1;
export const RUN_NOTICE_KIND = "order-up-run-notice";
export const RUN_NOTICE_VERSION = 1;

export const runCardItemDataSchema = z.object({
  runId: z.string().min(1).max(128),
  identifier: z.string().max(128).default(""),
  targetId: z.string().max(128).default(""),
  title: z.string().max(240).default("Order Up task"),
  submissionId: z.string().max(128).optional(),
  readOnly: z.boolean().optional(),
  hostedChatReplies: z.boolean().optional(),
});

export type RunCardItemData = z.infer<typeof runCardItemDataSchema>;

export const runNoticeItemDataSchema = z.object({
  runId: z.string().min(1).max(128),
  eventId: z.string().min(1).max(200),
  seq: z.number().int().positive(),
  attempt: z.number().int().positive(),
  kind: z.string().min(1).max(64),
  stage: z.string().min(1).max(64),
  title: z.string().max(240),
  targetId: z.string().max(128),
  summary: z.string().max(2000),
  questionId: z.string().max(128).nullable().optional(),
  prUrl: z.string().max(512).nullable().optional(),
  prIsDraft: z.boolean().optional(),
  checksStatus: z.string().max(64).nullable().optional(),
  reviewStatus: z.string().max(64).nullable().optional(),
});

export type RunNoticeItemData = z.infer<typeof runNoticeItemDataSchema>;

export const runPaseoBindingSchema = z.object({
  run_id: z.string(),
  owner: z.string(),
  paseo_server_id: z.string(),
  conversation_agent_id: z.string(),
  workspace_id: z.string().nullable(),
  submission_id: z.string(),
  mode: z.string(),
  background_workspace_id: z.string().nullable(),
  background_workspace_cwd: z.string().nullable(),
  card_message_id: z.string().nullable(),
  parent_unavailable: z.boolean(),
  parent_unavailable_reason: z.string().nullable(),
  created: z.string(),
  updated: z.string(),
});

export const runWorkerSessionSchema = z.object({
  run_id: z.string(),
  attempt: z.number().int(),
  role: z.string(),
  session_uuid: z.string(),
  agent_id: z.string().nullable(),
  workspace_id: z.string().nullable(),
  provider: z.string(),
  model: z.string(),
  status: z.string(),
  outcome: z.string().nullable(),
  started: z.string(),
  finished: z.string().nullable(),
});

export const runQuestionSchema = z.object({
  question_id: z.string(),
  run_id: z.string(),
  attempt: z.number().int(),
  worker_agent_id: z.string().nullable(),
  prompt: z.string(),
  options: z.array(z.string()).optional(),
  recommendation: z.string().optional(),
  rationale: z.string().optional(),
  decision_kind: z.string().optional(),
  status: z.string(),
  answer: z.string().nullable(),
  answered_by: z.string().nullable(),
  answered_at: z.string().nullable(),
  reply_id: z.string().nullable(),
  created: z.string(),
  updated: z.string(),
});

export const runThreadEventSchema = z.object({
  run_id: z.string(),
  seq: z.number().int(),
  event_id: z.string(),
  attempt: z.number().int(),
  kind: z.string(),
  stage: z.string(),
  summary: z.string(),
  payload_json: z.string(),
  record_in_history: z.boolean(),
  delivered_to_chat: z.boolean(),
  created: z.string(),
});

export const runShareSchema = z.object({
  run_id: z.string(),
  item_id: z.string(),
  revision: z.number().int().positive(),
  attempt: z.number().int(),
  recipient: z.string(),
  conversation_agent_id: z.string(),
  author_agent_id: z.string(),
  summary: z.string(),
  question: z.string().optional(),
  recommendation: z.string().optional(),
  options: z.array(z.string()),
  artifact_ref: z.string().optional(),
  answer: z.string().optional(),
  created: z.string(),
});
export type RunShare = z.infer<typeof runShareSchema>;

const safeNonNegInt = z.number().int().min(0).max(Number.MAX_SAFE_INTEGER);

export const runtimeMarkSchema = z.object({
  level: z.enum(["error", "warn"]),
  at: z.string().max(128),
  target: z.string().max(128),
  message: z.null().optional(),
});

export const runtimeFoldedGroupSchema = z.object({
  kind: z.literal("folded"),
  name: z.string().max(128),
  target: z.string().max(128),
  count: safeNonNegInt,
  total_us: safeNonNegInt,
  max_us: safeNonNegInt,
  errors: safeNonNegInt.default(0),
});

export type RuntimeMark = z.infer<typeof runtimeMarkSchema>;
export type RuntimeFoldedGroup = z.infer<typeof runtimeFoldedGroupSchema>;

export interface RuntimeSpanNode {
  name: string;
  target: string;
  at?: string | null;
  dur_us: number;
  fields?: Record<string, string>;
  marks?: RuntimeMark[];
  children?: RuntimeSpanChild[];
}

export type RuntimeSpanChild =
  | ({ kind: "span" } & RuntimeSpanNode)
  | RuntimeFoldedGroup;

export const runtimeSpanNodeSchema: z.ZodType<RuntimeSpanNode> = z.lazy(() =>
  z.object({
    name: z.string().max(128),
    target: z.string().max(128),
    at: z.string().max(128).nullable().optional(),
    dur_us: safeNonNegInt,
    fields: z.record(z.string().max(64), z.string().max(64)).default({}),
    marks: z.array(runtimeMarkSchema).max(16).default([]),
    children: z
      .array(
        z.union([
          z.object({
            kind: z.literal("span"),
            name: z.string().max(128),
            target: z.string().max(128),
            at: z.string().max(128).nullable().optional(),
            dur_us: safeNonNegInt,
            fields: z.record(z.string().max(64), z.string().max(64)).default({}),
            marks: z.array(runtimeMarkSchema).max(16).default([]),
            children: z.array(z.lazy(() => runtimeSpanChildSchema)).default([]),
          }),
          runtimeFoldedGroupSchema,
        ]),
      )
      .default([]),
  }),
);

export const runtimeSpanChildSchema: z.ZodType<RuntimeSpanChild> = z.lazy(() =>
  z.union([
    z.object({
      kind: z.literal("span"),
      name: z.string().max(128),
      target: z.string().max(128),
      at: z.string().max(128).nullable().optional(),
      dur_us: safeNonNegInt,
      fields: z.record(z.string().max(64), z.string().max(64)).default({}),
      marks: z.array(runtimeMarkSchema).max(16).default([]),
      children: z.array(runtimeSpanChildSchema).default([]),
    }),
    runtimeFoldedGroupSchema,
  ]),
);

export const runtimeTraceRecordSchema = z.object({
  v: z.literal(1),
  root: runtimeSpanNodeSchema,
});

export const runtimeTraceDivergenceSchema = z.object({
  path: z.string().max(512),
  before: z.string().max(160).nullable().optional(),
  after: z.string().max(160).nullable().optional(),
});

export const runtimeTraceChangeSchema = z.discriminatedUnion("kind", [
  z.object({
    kind: z.literal("errors"),
    path: z.string().max(512),
    before: safeNonNegInt,
    after: safeNonNegInt,
    new_sites: z.array(z.string().max(128)).max(16).default([]),
    gone_sites: z.array(z.string().max(128)).max(16).default([]),
  }),
  z.object({
    kind: z.literal("added"),
    path: z.string().max(512),
    calls: safeNonNegInt,
  }),
  z.object({
    kind: z.literal("removed"),
    path: z.string().max(512),
    calls: safeNonNegInt,
  }),
  z.object({
    kind: z.literal("calls"),
    path: z.string().max(512),
    before: safeNonNegInt,
    after: safeNonNegInt,
  }),
  z.object({
    kind: z.literal("duration"),
    path: z.string().max(512),
    before_mean_us: safeNonNegInt,
    after_mean_us: safeNonNegInt,
  }),
]);

export const runtimeTraceDiffSchema = z.object({
  before_traces: safeNonNegInt,
  after_traces: safeNonNegInt,
  first_divergence: runtimeTraceDivergenceSchema.nullable().optional(),
  changes: z.array(runtimeTraceChangeSchema).max(48).default([]),
  hidden_by_folding: safeNonNegInt.default(0),
});

export const runtimeTraceSummarySchema = z.object({
  test: z.string().min(1).max(256),
  before_traces: safeNonNegInt,
  after_traces: safeNonNegInt,
  first_divergence: runtimeTraceDivergenceSchema.nullable().optional(),
  resolved_errors: safeNonNegInt.default(0),
  new_errors: safeNonNegInt.default(0),
  moved_errors: safeNonNegInt.default(0),
  change_count: safeNonNegInt.default(0),
  hidden_by_folding: safeNonNegInt.default(0),
  headline: z.string().max(512),
  top_changes: z.array(z.string().max(256)).max(6).default([]),
});

export const runtimeTraceDiffEvidenceSchema = z.object({
  summary: runtimeTraceSummarySchema,
  diff: runtimeTraceDiffSchema,
  before: z.array(runtimeTraceRecordSchema).max(16).default([]),
  after: z.array(runtimeTraceRecordSchema).max(16).default([]),
  truncated: z.boolean().default(false),
});

export const runRuntimeTraceSchema = z.object({
  round_id: safeNonNegInt,
  run_id: z.string(),
  attempt: safeNonNegInt,
  head: z.string().nullable().optional(),
  outcome: z.string().nullable().optional(),
  started: z.string().nullable().optional(),
  finished: z.string().nullable().optional(),
  trace_diff: runtimeTraceDiffEvidenceSchema,
});

export type RuntimeTraceRecord = z.infer<typeof runtimeTraceRecordSchema>;
export type RuntimeTraceDivergence = z.infer<typeof runtimeTraceDivergenceSchema>;
export type RuntimeTraceChange = z.infer<typeof runtimeTraceChangeSchema>;
export type RuntimeTraceDiff = z.infer<typeof runtimeTraceDiffSchema>;
export type RuntimeTraceSummary = z.infer<typeof runtimeTraceSummarySchema>;
export type RuntimeTraceDiffEvidence = z.infer<typeof runtimeTraceDiffEvidenceSchema>;
export type RunRuntimeTrace = z.infer<typeof runRuntimeTraceSchema>;

export const browserVisualArtifactRefSchema = z.object({
  artifact_id: z.string().regex(/^vis-[a-f0-9]{24}$/),
  criterion: z.string().min(1).max(32),
  step: safeNonNegInt,
  kind: z.enum(["final", "failure", "keyframe"]),
  outcome: z.enum(["pass", "fail"]),
  mime: z.enum(["image/jpeg", "image/png"]),
  sha256: z.string().regex(/^[a-f0-9]{64}$/),
  byte_len: safeNonNegInt,
  width: safeNonNegInt.nullable().optional(),
  height: safeNonNegInt.nullable().optional(),
});

export const browserVisualArtifactPreviewSchema = browserVisualArtifactRefSchema.extend({
  data_url: z.string().regex(/^data:image\/(jpeg|png);base64,[A-Za-z0-9+/=]+$/),
});

export const browserVisualSummarySchema = z.object({
  criterion_count: safeNonNegInt,
  passed_count: safeNonNegInt,
  failed_count: safeNonNegInt,
  artifact_count: safeNonNegInt,
  artifacts: z.array(browserVisualArtifactRefSchema).max(12),
});

export const runVisualArtifactsSchema = z.object({
  run_id: z.string().min(1).max(128),
  summary: browserVisualSummarySchema.nullable().optional(),
  artifacts: z.array(browserVisualArtifactPreviewSchema).max(12),
});

export type BrowserVisualArtifactRef = z.infer<typeof browserVisualArtifactRefSchema>;
export type BrowserVisualArtifactPreview = z.infer<typeof browserVisualArtifactPreviewSchema>;
export type BrowserVisualSummary = z.infer<typeof browserVisualSummarySchema>;
export type RunVisualArtifacts = z.infer<typeof runVisualArtifactsSchema>;

export const runThreadSnapshotSchema = z.object({
  binding: runPaseoBindingSchema,
  run_id: z.string(),
  identifier: z.string(),
  target_id: z.string(),
  title: z.string(),
  stage: z.string(),
  attempt: z.number().int(),
  summary: z.string(),
  pr_url: z.string().nullable(),
  pr_is_draft: z.boolean(),
  superseded_by: z.string().optional(),
  published_branch: z.string().nullable(),
  checks_status: z.string().nullable(),
  review_status: z.string().nullable(),
  next_actions: z.array(z.string()),
  pending_question: runQuestionSchema.nullable(),
  shares: z.array(runShareSchema).default([]),
  history: z.object({
    created: z.string(),
    milestones: z.array(z.object({
      attempt: z.number().int(), stage: z.string(), stamp: z.string().nullable(),
    })),
    rounds: z.array(z.object({
      attempt: z.number().int(), kind: z.string(), outcome: z.string().nullable(),
      started: z.string().nullable(), finished: z.string().nullable(),
    })),
  }).optional(),
  runtime_trace: runtimeTraceSummarySchema.nullable().optional(),
  runtime_trace_round_id: safeNonNegInt.nullable().optional(),
  visual_evidence: browserVisualSummarySchema.nullable().optional(),
  attempts: z.array(runWorkerSessionSchema),
  events: z.array(runThreadEventSchema),
  latest_seq: z.number().int(),
  updated: z.string(),
});

export type RunThreadSnapshot = z.infer<typeof runThreadSnapshotSchema>;
export type RunWorkerSession = z.infer<typeof runWorkerSessionSchema>;
export type RunThreadEvent = z.infer<typeof runThreadEventSchema>;
export type RunQuestion = z.infer<typeof runQuestionSchema>;

export const attemptTranscriptEntrySchema = z.object({
  type: z.string(),
  text: z.string(),
  timestamp: z.union([z.string(), z.number()]).nullable().optional(),
});

export const attemptTranscriptSchema = z.object({
  run_id: z.string(),
  agent_id: z.string(),
  read_only: z.boolean(),
  entries: z.array(attemptTranscriptEntrySchema),
});

export type AttemptTranscript = z.infer<typeof attemptTranscriptSchema>;

export type RunCardReplyUi = "inline" | "hosted_guidance" | "none";

/**
 * Decide which reply UI a run card should render for a pending question:
 * - read-only cards and cards without a pending question render neither controls nor guidance;
 * - hosted mode shows read-only chat guidance when a question is pending;
 * - local mode shows the inline reply button and composer.
 */
export function resolveRunCardReplyUi(input: {
  readOnly?: boolean;
  hostedChatReplies?: boolean;
  pendingQuestion: RunQuestion | null;
}): RunCardReplyUi {
  if (input.readOnly || !input.pendingQuestion) return "none";
  if (input.hostedChatReplies) {
    return input.pendingQuestion.status === "pending" ? "hosted_guidance" : "none";
  }
  return "inline";
}

/**
 * Card controls come only from the server's `next_actions`. The server omits
 * `retry` when the controller runtime cannot start another attempt, so the
 * card never infers retry eligibility from the stage or attempt.
 */
export function resolveRunCardActions(
  snapshot: Pick<RunThreadSnapshot, "next_actions"> | null | undefined,
  readOnly?: boolean,
): { canRetry: boolean; canCancel: boolean } {
  const actions = readOnly ? [] : (snapshot?.next_actions ?? []);
  return { canRetry: actions.includes("retry"), canCancel: actions.includes("cancel") };
}

export const orderUpThreadRunSnapshot = defineRpc({
  name: "order-up.thread.run.snapshot",
  input: z.object({
    feedbackOnly: z.boolean().optional(),
    runId: z.string().min(1).max(128),
  }),
  output: z.object({
    snapshot: runThreadSnapshotSchema.nullable(),
    error: z.string().nullable().optional(),
    hostedChatReplies: z.boolean().optional(),
  }),
});

export const orderUpThreadRunSubscribe = defineSubscription({
  name: "order-up.thread.run.subscribe",
  input: z.object({
    runId: z.string().min(1).max(128),
  }),
  event: z.object({
    snapshot: runThreadSnapshotSchema.nullable(),
    error: z.string().nullable().optional(),
    hostedChatReplies: z.boolean().optional(),
  }),
});

const replyScope = z.object({
  runId: z.string().min(1).max(128),
  attempt: z.number().int().positive(),
  serverId: z.string().min(1),
  conversation: z.string().min(1),
  recipient: z.string().min(1),
});

export const feedbackTarget = z.discriminatedUnion("kind", [
  replyScope.extend({ kind: z.literal("question"), questionId: z.string().min(1).max(128) }),
  replyScope.extend({ kind: z.literal("share"), itemId: z.string().min(1).max(96), revision: z.number().int().positive() }),
]);
export type FeedbackTarget = z.infer<typeof feedbackTarget>;

export const orderUpThreadRunReply = defineRpc({
  name: "order-up.thread.run.reply",
  input: z.object({
    target: feedbackTarget,
    answer: z.string().trim().min(1).max(12_000),
  }),
  output: z.object({ status: z.enum(["accepted", "stale"]) }),
});

// A selectable reference for the existing hosted chat composer. It carries
// no answer, owner credentials or instructions to invoke a second writer.
export function discussionReference(target: FeedbackTarget) {
  const run = `run_id=${target.runId} attempt=${target.attempt}`;
  return target.kind === "share"
    ? `${run} item_id=${target.itemId} revision=${target.revision}`
    : `${run} question_id=${target.questionId}`;
}

export function matchesShare(i: RunShare, t: Extract<FeedbackTarget, { kind: "share" }>) {
  return i.run_id === t.runId && i.attempt === t.attempt && i.recipient === t.recipient &&
    i.conversation_agent_id === t.conversation && i.item_id === t.itemId && i.revision === t.revision;
}

// Both surfaces and the write handler use the same current-item predicate.
export function currentFeedback(s: RunThreadSnapshot, t: FeedbackTarget) {
  const b = s.binding;
  if (s.superseded_by || b.parent_unavailable || b.run_id !== t.runId || s.run_id !== t.runId ||
      s.attempt !== t.attempt || b.owner !== t.recipient || b.paseo_server_id !== t.serverId ||
      b.conversation_agent_id !== t.conversation) return;
  if (t.kind === "share") {
    return s.shares.find(i => matchesShare(i, t));
  }
  const q = s.pending_question;
  if (s.stage === "needs_you" && q && q.run_id === t.runId && q.attempt === t.attempt &&
      q.status === "pending" && q.question_id === t.questionId) return q;
}

export function protectedQuestion(q: RunQuestion) {
  return q.decision_kind !== undefined && q.decision_kind !== "ordinary";
}

export const orderUpThreadRunCancel = defineRpc({
  name: "order-up.thread.run.cancel",
  input: z.object({
    runId: z.string().min(1).max(128),
  }),
  output: z.object({
    message: z.string(),
  }),
});

export const orderUpThreadRunRetry = defineRpc({
  name: "order-up.thread.run.retry",
  input: z.object({
    runId: z.string().min(1).max(128),
  }),
  output: z.object({
    message: z.string(),
  }),
});

export const orderUpThreadAttemptTranscript = defineRpc({
  name: "order-up.thread.attempt.transcript",
  input: z.object({
    runId: z.string().min(1).max(128),
    agentId: z.string().uuid(),
    tail: z.number().int().min(1).max(200).optional(),
  }),
  output: attemptTranscriptSchema,
});

export const orderUpThreadRunRuntimeTrace = defineRpc({
  name: "order-up.thread.run.runtime-trace",
  input: z.object({
    runId: z.string().min(1).max(128),
  }),
  output: runRuntimeTraceSchema,
});

export const orderUpThreadRunVisualArtifacts = defineRpc({
  name: "order-up.thread.run.visual-artifacts",
  input: z.object({
    runId: z.string().min(1).max(128),
  }),
  output: runVisualArtifactsSchema,
});

export type CardTone = "active" | "warning" | "success" | "danger" | "muted";

export interface CardPresentation {
  statusLabel: string;
  tone: CardTone;
  subtitle: string;
  headline: string;
  prBadge: string | null;
}

export function presentRunSnapshot(snapshot: RunThreadSnapshot): CardPresentation {
  const attemptTag = `Attempt ${snapshot.attempt}`;
  if (snapshot.pending_question && snapshot.stage === "needs_you") {
    return {
      statusLabel: "Needs your input",
      tone: "warning",
      subtitle: attemptTag,
      headline: snapshot.pending_question.prompt,
      prBadge: null,
    };
  }
  const checksLabel = snapshot.checks_status === "pass"
    ? "Checks passed"
    : snapshot.checks_status === "fail"
      ? "Checks failed"
      : null;
  const reviewLabel = snapshot.review_status === "pass"
    ? "Independent review passed"
    : snapshot.review_status === "changes"
      ? "Review requested changes"
      : snapshot.review_status === "escalate"
        ? "Review escalated"
        : null;
  const statusParts = [checksLabel, reviewLabel].filter(Boolean).join(" · ");

  switch (snapshot.stage) {
    case "queued":
    case "claiming":
    case "preparing":
      return {
        statusLabel: "Queued",
        tone: "active",
        subtitle: attemptTag,
        headline: snapshot.summary || "Queued for Order Up.",
        prBadge: null,
      };
    case "coding":
    case "packaging":
      return {
        statusLabel: snapshot.stage === "packaging" ? "Packaging" : "Coding",
        tone: "active",
        subtitle: attemptTag,
        headline: snapshot.summary || "Worker is implementing the task.",
        prBadge: null,
      };
    case "verification_queued":
    case "verifying":
      return {
        statusLabel: "Verifying",
        tone: "active",
        subtitle: attemptTag,
        headline: snapshot.summary || "Running repository verification checks.",
        prBadge: null,
      };
    case "checking":
      return {
        statusLabel: "Checking",
        tone: "active",
        subtitle: attemptTag,
        headline: snapshot.summary || "Running verification and independent review.",
        prBadge: snapshot.pr_is_draft ? "Draft PR" : null,
      };
    case "review_queued":
    case "reviewing":
      return {
        statusLabel: "Reviewing",
        tone: "active",
        subtitle: [attemptTag, checksLabel].filter(Boolean).join(" · "),
        headline: snapshot.summary || "Running independent review.",
        prBadge: null,
      };
    case "publish_queued":
    case "publishing":
    case "publication_retry":
      return {
        statusLabel: "Publishing draft PR",
        tone: "active",
        subtitle: [attemptTag, statusParts].filter(Boolean).join(" · "),
        headline: snapshot.summary || "Opening draft pull request.",
        prBadge: null,
      };
    case "ready":
    case "pr_open":
      return {
        statusLabel: "Ready for review",
        tone: "success",
        subtitle: statusParts || attemptTag,
        headline: snapshot.summary || (
          !snapshot.pr_url ? "Ready to open a draft PR."
            : snapshot.pr_is_draft ? "The draft PR is open for review."
            : "The PR is open for review."
        ),
        prBadge: snapshot.pr_url ? (snapshot.pr_is_draft ? "Draft PR" : "Open PR") : null,
      };
    case "closed":
      return {
        statusLabel: snapshot.superseded_by ? "Superseded" : "Closed",
        tone: "muted",
        subtitle: attemptTag,
        headline: snapshot.summary || "This run is closed.",
        prBadge: null,
      };
    case "merged":
    case "done":
      return {
        statusLabel: snapshot.stage === "merged" ? "Merged" : "Done",
        tone: "success",
        subtitle: statusParts || attemptTag,
        headline: snapshot.summary || "Completed.",
        prBadge: snapshot.pr_url ? "Merged PR" : null,
      };
    case "cancelled":
      return {
        statusLabel: "Cancelled",
        tone: "muted",
        subtitle: attemptTag,
        headline: snapshot.summary || "Cancelled.",
        prBadge: null,
      };
    case "needs_you":
    case "failed":
    case "interrupted":
    case "publication_attention":
      return {
        statusLabel: snapshot.stage === "needs_you" ? "Needs attention" : "Failed",
        tone: snapshot.stage === "needs_you" ? "warning" : "danger",
        subtitle: [attemptTag, statusParts].filter(Boolean).join(" · "),
        headline: snapshot.summary || "Run stopped and needs attention.",
        prBadge: snapshot.pr_url ? (snapshot.pr_is_draft ? "Draft PR" : "Open PR") : null,
      };
    default:
      return {
        statusLabel: snapshot.stage,
        tone: "muted",
        subtitle: attemptTag,
        headline: snapshot.summary || "",
        prBadge: null,
      };
  }
}

/** A second chat follows the PR without copying worker output or owner questions. */
export function presentResumedPr(snapshot: RunThreadSnapshot): CardPresentation {
  const view = presentRunSnapshot({ ...snapshot, pending_question: null, summary: "" });
  if (snapshot.stage === "needs_you" && snapshot.review_status === "changes") {
    return { ...view, headline: "The reviewer requested changes. Address the findings before merging." };
  }
  if (snapshot.stage === "merged") {
    return { ...view, headline: "The pull request merged." };
  }
  if (snapshot.stage === "closed" || snapshot.stage === "done") {
    return { ...view, headline: "Order Up finished this run.", prBadge: null };
  }
  return view;
}

/**
 * Guard snapshot updates against out-of-order / replayed older events:
 * never regress `latest_seq` or `attempt` for the same run.
 */
export function acceptOrderedSnapshot(
  current: RunThreadSnapshot | null,
  incoming: RunThreadSnapshot | null,
): RunThreadSnapshot | null {
  if (!incoming) return current;
  if (!current || current.run_id !== incoming.run_id) return incoming;
  if (incoming.attempt < current.attempt) return current;
  if (incoming.attempt === current.attempt && incoming.latest_seq < current.latest_seq) {
    return current;
  }
  return incoming;
}

/**
 * Disambiguate a plain chat reply when zero, one, or multiple runs in the same
 * conversation currently have a pending worker question.
 */
export function resolvePlainReplyTarget(
  snapshots: readonly RunThreadSnapshot[],
):
  | { kind: "none" }
  | { kind: "unique"; snapshot: RunThreadSnapshot; question: RunQuestion }
  | { kind: "ambiguous"; candidates: Array<{ runId: string; title: string; attempt: number; questionId: string }> } {
  const pending = snapshots.filter(
    (s) => s.stage === "needs_you" && s.pending_question && s.pending_question.status === "pending",
  );
  if (pending.length === 0) return { kind: "none" };
  if (pending.length === 1 && pending[0].pending_question) {
    return { kind: "unique", snapshot: pending[0], question: pending[0].pending_question };
  }
  return {
    kind: "ambiguous",
    candidates: pending.map((s) => ({
      runId: s.run_id,
      title: s.title,
      attempt: s.attempt,
      questionId: s.pending_question!.question_id,
    })),
  };
}
