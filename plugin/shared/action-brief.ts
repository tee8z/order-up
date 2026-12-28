// Shared contract, sanitization, and RPC definitions for agent-authored Action Briefs.
// Used by both in-chat timeline cards (`action-brief-card.tsx`) and the Now Catch-up board
// (`catchup-board.tsx`) so agent updates stay concise, scannable, and one-click actionable.

import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";
import { sanitizeNonLoopbackExternalUrl } from "./host";

export const ACTION_BRIEF_KIND = "order-up-action-brief";
export const ACTION_BRIEF_VERSION = 1;

export const MAX_BRIEF_ID_LEN = 96;
export const MAX_BRIEF_LEAD_LEN = 220;
export const MAX_BRIEF_PROPOSAL_LEN = 260;
export const MAX_BRIEF_ROWS = 6;
export const MAX_BRIEF_PRIMARY_LEN = 64;
export const MAX_BRIEF_SECONDARY_LEN = 80;
export const MAX_BRIEF_ACTOR_LEN = 48;
export const MAX_BRIEF_LINK_LABEL_LEN = 48;
export const MAX_BRIEF_ACTION_LABEL_LEN = 36;
export const MAX_BRIEF_MESSAGE_LEN = 1000;

export const ACTION_BRIEF_TONES = ["danger", "warning", "accent", "success", "muted"] as const;
export type ActionBriefTone = (typeof ACTION_BRIEF_TONES)[number];

export const ACTION_BRIEF_ACTION_TONES = ["success", "primary", "warning"] as const;
export type ActionBriefActionTone = (typeof ACTION_BRIEF_ACTION_TONES)[number];

export const actionBriefToneSchema = z.enum(ACTION_BRIEF_TONES);
export const actionBriefActionToneSchema = z.enum(ACTION_BRIEF_ACTION_TONES);

export const actionBriefLinkSchema = z.object({
  label: z.string().min(1).max(MAX_BRIEF_LINK_LABEL_LEN),
  url: z.string().min(1).max(512),
});
export type ActionBriefLink = z.infer<typeof actionBriefLinkSchema>;

export const actionBriefRowSchema = z.object({
  primary: z.string().min(1).max(MAX_BRIEF_PRIMARY_LEN),
  secondary: z.string().max(MAX_BRIEF_SECONDARY_LEN).nullable().optional(),
  actor: z.string().max(MAX_BRIEF_ACTOR_LEN).nullable().optional(),
  url: z.string().max(512).nullable().optional(),
  tone: actionBriefToneSchema.optional(),
});
export type ActionBriefRow = z.infer<typeof actionBriefRowSchema>;

export const actionBriefActionSchema = z.discriminatedUnion("kind", [
  z.object({
    kind: z.literal("reply"),
    label: z.string().min(1).max(MAX_BRIEF_ACTION_LABEL_LEN),
    message: z.string().min(1).max(MAX_BRIEF_MESSAGE_LEN),
    tone: actionBriefActionToneSchema.optional(),
  }),
  z.object({
    kind: z.literal("open_url"),
    label: z.string().min(1).max(MAX_BRIEF_ACTION_LABEL_LEN),
    url: z.string().min(1).max(512),
    tone: actionBriefActionToneSchema.optional(),
  }),
]);
export type ActionBriefAction = z.infer<typeof actionBriefActionSchema>;

export const actionBriefDataSchema = z.object({
  briefId: z.string().min(1).max(MAX_BRIEF_ID_LEN),
  lead: z.string().min(1).max(MAX_BRIEF_LEAD_LEN),
  leadLink: actionBriefLinkSchema.nullable().optional(),
  rows: z.array(actionBriefRowSchema).max(MAX_BRIEF_ROWS).default([]),
  proposal: z.string().max(MAX_BRIEF_PROPOSAL_LEN).nullable().optional(),
  primaryAction: actionBriefActionSchema.nullable().optional(),
  secondaryAction: actionBriefActionSchema.nullable().optional(),
  createdAtMs: z.number().int().nonnegative(),
});
export type ActionBriefData = z.infer<typeof actionBriefDataSchema>;

export const actionBriefSummarySchema = actionBriefDataSchema.extend({
  turnId: z.string().max(128).nullable().optional(),
  actedSlot: z.enum(["primary", "secondary"]).nullable().optional(),
  actedLabel: z.string().max(MAX_BRIEF_ACTION_LABEL_LEN).nullable().optional(),
  actedAtMs: z.number().int().nonnegative().nullable().optional(),
});
export type ActionBriefSummary = z.infer<typeof actionBriefSummarySchema>;

export const orderUpBriefState = defineRpc({
  name: "order-up.brief.state",
  input: z.object({
    agentId: z.string().min(1).max(128),
    briefId: z.string().min(1).max(MAX_BRIEF_ID_LEN),
  }),
  output: z.object({
    actedSlot: z.enum(["primary", "secondary"]).nullable(),
    actedLabel: z.string().nullable(),
    actedAtMs: z.number().int().nonnegative().nullable(),
  }),
});

export const orderUpBriefAct = defineRpc({
  name: "order-up.brief.act",
  input: z.object({
    agentId: z.string().min(1).max(128),
    briefId: z.string().min(1).max(MAX_BRIEF_ID_LEN),
    slot: z.enum(["primary", "secondary"]),
  }),
  output: z.object({
    status: z.enum(["sent", "already_acted", "not_found", "unavailable"]),
    actedSlot: z.enum(["primary", "secondary"]).nullable().optional(),
    actedLabel: z.string().nullable().optional(),
    actedAtMs: z.number().int().nonnegative().nullable().optional(),
  }),
});

// Control chars (excluding spaces) and Unicode bidi/format overrides.
const BRIEF_CONTROL_RE = /[\u0000-\u001f\u007f-\u009f\p{Cf}]/gu;
const BRIEF_ID_CLEAN_RE = /[^A-Za-z0-9_.:-]/g;

// Protected owner-approval patterns that must never be triggered via a one-click brief button.
// Production releases, rollbacks, admin merges, and formal Decision: replies stay on their
// dedicated approval flows.
const PROTECTED_REPLY_PATTERNS: readonly RegExp[] = [
  /^\s*decision\s*:/i,
  /\b(?:approve|confirm|authorize)\s+(?:the\s+)?(?:prod(?:uction)?\s+)?(?:release|deploy(?:ment)?|rollback)\b/i,
  /\b(?:push|create|cut)\s+(?:a\s+)?(?:signed\s+)?(?:release\s+)?tag\s+v?\d+\.\d+\.\d+/i,
  /\brollback\s+(?:prod(?:uction)?|release|deployment)\b/i,
  /\bgh\s+pr\s+merge\b[^\n]*--admin\b/i,
];

export function isProtectedBriefReplyMessage(message: string): boolean {
  const normalized = message.replace(BRIEF_CONTROL_RE, " ").trim();
  if (!normalized) return true;
  return PROTECTED_REPLY_PATTERNS.some((re) => re.test(normalized));
}

export type InlineEmphasisSpan = {
  readonly text: string;
  readonly bold: boolean;
};

/**
 * Safe plain-text parser for inline `**bold**` spans used in brief leads and proposals.
 * Never interprets HTML, links, or nested syntax; unclosed `**` degrades to plain text.
 */
export function parseInlineEmphasis(raw: string): readonly InlineEmphasisSpan[] {
  if (!raw) return [];
  const spans: InlineEmphasisSpan[] = [];
  let cursor = 0;
  while (cursor < raw.length) {
    const start = raw.indexOf("**", cursor);
    if (start === -1) {
      const tail = raw.slice(cursor);
      if (tail) spans.push({ text: tail, bold: false });
      break;
    }
    const end = raw.indexOf("**", start + 2);
    if (end === -1) {
      const rest = raw.slice(cursor);
      if (rest) spans.push({ text: rest, bold: false });
      break;
    }
    if (start > cursor) {
      spans.push({ text: raw.slice(cursor, start), bold: false });
    }
    const inner = raw.slice(start + 2, end);
    if (inner.length > 0) {
      spans.push({ text: inner, bold: true });
    }
    cursor = end + 2;
  }
  return spans;
}

/** Strips `**` emphasis markers for plain-text receipts and accessibility labels. */
export function stripInlineEmphasis(raw: string): string {
  return parseInlineEmphasis(raw)
    .map((span) => span.text)
    .join("");
}

export function cleanBriefId(raw: unknown): string | null {
  if (typeof raw !== "string") return null;
  const cleaned = raw
    .replace(BRIEF_CONTROL_RE, "")
    .replace(BRIEF_ID_CLEAN_RE, "-")
    .replace(/-+/g, "-")
    .replace(/^-|-$/g, "")
    .slice(0, MAX_BRIEF_ID_LEN);
  return cleaned.length > 0 ? cleaned : null;
}

function cleanSingleLine(
  raw: unknown,
  maxLen: number,
  scrub: (text: string) => string,
  preserveBold = false,
): string | null {
  if (typeof raw !== "string") return null;
  const withoutControls = scrub(raw.replace(BRIEF_CONTROL_RE, " ")).trim();
  if (!withoutControls) return null;
  const withoutFences = withoutControls.replace(/```[\s\S]*?```/g, " ");
  const withoutLinks = withoutFences
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, "$1")
    .replace(/\[([^\]]+)\]\([^)]*\)/g, "$1");
  const stripped = withoutLinks
    .replace(/^\s{0,3}#{1,6}\s+/g, "")
    .replace(preserveBold ? /[_~`]/g : /[*_~`]/g, "")
    .replace(/\s+/g, " ")
    .trim();
  if (!stripped) return null;
  if (stripped.length <= maxLen) return stripped;
  const sliced = `${stripped.slice(0, Math.max(1, maxLen - 1)).trimEnd()}…`;
  // Avoid leaving an unclosed `**` when truncating emphasized text.
  if (preserveBold && (sliced.match(/\*\*/g)?.length ?? 0) % 2 === 1) {
    return `${sliced.replace(/\*\*([^*]*)$/, "$1").slice(0, Math.max(1, maxLen - 1)).trimEnd()}…`;
  }
  return sliced;
}

const VALID_TONES = new Set<string>(ACTION_BRIEF_TONES);
const VALID_ACTION_TONES = new Set<string>(ACTION_BRIEF_ACTION_TONES);

export type RawActionBriefInput = {
  readonly briefId?: unknown;
  readonly lead?: unknown;
  readonly leadLink?: { readonly label?: unknown; readonly url?: unknown } | null;
  readonly rows?: readonly {
    readonly primary?: unknown;
    readonly secondary?: unknown;
    readonly actor?: unknown;
    readonly url?: unknown;
    readonly tone?: unknown;
  }[] | null;
  readonly proposal?: unknown;
  readonly primaryAction?: {
    readonly kind?: unknown;
    readonly label?: unknown;
    readonly message?: unknown;
    readonly url?: unknown;
    readonly tone?: unknown;
  } | null;
  readonly secondaryAction?: {
    readonly kind?: unknown;
    readonly label?: unknown;
    readonly message?: unknown;
    readonly url?: unknown;
    readonly tone?: unknown;
  } | null;
  readonly createdAtMs?: unknown;
};

export type SanitizeActionBriefResult =
  | { readonly ok: true; readonly brief: ActionBriefData }
  | { readonly ok: false; readonly error: string };

function sanitizeBriefAction(
  raw: RawActionBriefInput["primaryAction"],
  defaultTone: ActionBriefActionTone | undefined,
  scrub: (text: string) => string,
  slotName: string,
): { readonly ok: true; readonly action: ActionBriefAction | null } | { readonly ok: false; readonly error: string } {
  if (raw === null || raw === undefined) return { ok: true, action: null };
  if (typeof raw !== "object") return { ok: false, error: `${slotName} must be an object.` };
  const label = cleanSingleLine(raw.label, MAX_BRIEF_ACTION_LABEL_LEN, scrub, false);
  if (!label) return { ok: false, error: `${slotName}.label must be non-empty.` };
  const tone =
    typeof raw.tone === "string" && VALID_ACTION_TONES.has(raw.tone)
      ? (raw.tone as ActionBriefActionTone)
      : defaultTone;
  if (raw.kind === "reply") {
    const rawMsg = typeof raw.message === "string" ? scrub(raw.message.replace(BRIEF_CONTROL_RE, " ")).trim() : "";
    if (!rawMsg) return { ok: false, error: `${slotName}.message is required for reply actions.` };
    if (isProtectedBriefReplyMessage(rawMsg)) {
      return {
        ok: false,
        error: `${slotName} cannot automate production release, rollback, admin merge, or formal Decision: approvals.`,
      };
    }
    const message = rawMsg.length > MAX_BRIEF_MESSAGE_LEN ? rawMsg.slice(0, MAX_BRIEF_MESSAGE_LEN).trimEnd() : rawMsg;
    return {
      ok: true,
      action: tone ? { kind: "reply", label, message, tone } : { kind: "reply", label, message },
    };
  }
  if (raw.kind === "open_url") {
    const url = sanitizeNonLoopbackExternalUrl(typeof raw.url === "string" ? raw.url : null);
    if (!url) {
      return {
        ok: false,
        error: `${slotName}.url must be a safe non-loopback http(s) URL without embedded credentials.`,
      };
    }
    return {
      ok: true,
      action: tone ? { kind: "open_url", label, url, tone } : { kind: "open_url", label, url },
    };
  }
  return { ok: false, error: `${slotName}.kind must be "reply" or "open_url".` };
}

/**
 * Validates and sanitizes an agent-authored Action Brief into a safe plain-data payload.
 * Requires a `scrub` function (e.g. `scrubCatchupText`) so secret redaction stays unified.
 */
export function sanitizeActionBrief(
  raw: RawActionBriefInput,
  scrub: (text: string) => string,
  options: { fallbackBriefId?: string; nowMs?: number } = {},
): SanitizeActionBriefResult {
  const briefId = cleanBriefId(raw.briefId) ?? cleanBriefId(options.fallbackBriefId);
  if (!briefId) return { ok: false, error: "briefId must be a non-empty identifier." };

  const lead = cleanSingleLine(raw.lead, MAX_BRIEF_LEAD_LEN, scrub, true);
  if (!lead) return { ok: false, error: "lead must be a non-empty summary sentence." };

  let leadLink: ActionBriefLink | null = null;
  if (raw.leadLink && typeof raw.leadLink === "object") {
    const linkLabel = cleanSingleLine(raw.leadLink.label, MAX_BRIEF_LINK_LABEL_LEN, scrub, false);
    const linkUrl = sanitizeNonLoopbackExternalUrl(
      typeof raw.leadLink.url === "string" ? raw.leadLink.url : null,
    );
    if (linkLabel && linkUrl) {
      leadLink = { label: linkLabel, url: linkUrl };
    }
  }

  const rows: ActionBriefRow[] = [];
  if (Array.isArray(raw.rows)) {
    for (const item of raw.rows) {
      if (rows.length >= MAX_BRIEF_ROWS) break;
      if (!item || typeof item !== "object") continue;
      const primary = cleanSingleLine(item.primary, MAX_BRIEF_PRIMARY_LEN, scrub, false);
      if (!primary) continue;
      const secondary = cleanSingleLine(item.secondary, MAX_BRIEF_SECONDARY_LEN, scrub, false);
      const actor = cleanSingleLine(item.actor, MAX_BRIEF_ACTOR_LEN, scrub, false);
      const url = sanitizeNonLoopbackExternalUrl(typeof item.url === "string" ? item.url : null);
      const tone =
        typeof item.tone === "string" && VALID_TONES.has(item.tone)
          ? (item.tone as ActionBriefTone)
          : undefined;
      rows.push({
        primary,
        ...(secondary ? { secondary } : {}),
        ...(actor ? { actor } : {}),
        ...(url ? { url } : {}),
        ...(tone ? { tone } : {}),
      });
    }
  }

  const proposal = cleanSingleLine(raw.proposal, MAX_BRIEF_PROPOSAL_LEN, scrub, true);

  const primaryRes = sanitizeBriefAction(raw.primaryAction, "success", scrub, "primaryAction");
  if (!primaryRes.ok) return primaryRes;

  const secondaryRes = sanitizeBriefAction(raw.secondaryAction, undefined, scrub, "secondaryAction");
  if (!secondaryRes.ok) return secondaryRes;

  const createdAtMs =
    typeof raw.createdAtMs === "number" && Number.isFinite(raw.createdAtMs) && raw.createdAtMs >= 0
      ? Math.floor(raw.createdAtMs)
      : Math.max(0, Math.floor(options.nowMs ?? Date.now()));

  return {
    ok: true,
    brief: {
      briefId,
      lead,
      ...(leadLink ? { leadLink } : {}),
      rows,
      ...(proposal ? { proposal } : {}),
      ...(primaryRes.action ? { primaryAction: primaryRes.action } : {}),
      ...(secondaryRes.action ? { secondaryAction: secondaryRes.action } : {}),
      createdAtMs,
    },
  };
}
