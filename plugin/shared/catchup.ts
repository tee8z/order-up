import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";
import { sanitizeExternalUrl, sanitizeNonLoopbackExternalUrl } from "./host";

export const CATCHUP_BUCKETS = [
  "needs_you",
  "ready_to_check",
  "in_progress",
  "done_today",
] as const;
export type CatchupBucket = (typeof CATCHUP_BUCKETS)[number];

export const CATCHUP_LAYOUTS = ["board", "list"] as const;
export type CatchupLayout = (typeof CATCHUP_LAYOUTS)[number];

export const CATCHUP_GROUP_BY = ["priority", "container", "actor"] as const;
export type CatchupGroupBy = (typeof CATCHUP_GROUP_BY)[number];

export const CATCHUP_RECEIPT_SOURCES = ["llm", "summary", "excerpt", "status"] as const;
export type CatchupReceiptSource = (typeof CATCHUP_RECEIPT_SOURCES)[number];

export const CATCHUP_SOURCE_KINDS = [
  "thread",
  "issue",
  "pr",
  "review",
  "email",
  "slack",
  "check",
  "event",
] as const;
export type CatchupSourceKind = (typeof CATCHUP_SOURCE_KINDS)[number];

export const CATCHUP_BLOCK_TONES = ["danger", "warning", "accent", "success", "muted"] as const;
export type CatchupBlockTone = (typeof CATCHUP_BLOCK_TONES)[number];

export const MAX_RECEIPT_LEN = 220;
export const MAX_KEY_LEN = 180;
export const MAX_WATERMARK_LEN = 160;
export const MAX_SOURCE_EXCERPT_LEN = 240;
export const MAX_BLOCK_TEXT_LEN = 160;
export const MAX_BLOCK_ID_LEN = 64;
export const MAX_BLOCKS_PER_CARD = 4;
export const MAX_SHOW_ROWS_PER_BLOCK = 4;
export const MAX_WATERMARK_SEGMENT_LEN = 96;

export const catchupReceiptSchema = z.object({
  text: z.string().min(1).max(MAX_RECEIPT_LEN + 8),
  at: z.number().int().nonnegative(),
  source: z.enum(CATCHUP_RECEIPT_SOURCES),
  turnId: z.string().max(128).nullable().optional(),
});
export type CatchupReceipt = z.infer<typeof catchupReceiptSchema>;

export const catchupStateSchema = z.object({
  checked: z.record(z.string().max(MAX_KEY_LEN), z.number().int().nonnegative()),
  /** Optional server-stamped acknowledgment wall-clock (when the operator clicked Checked). */
  checkedAck: z.record(z.string().max(MAX_KEY_LEN), z.number().int().nonnegative()).optional(),
  /** Optional deterministic per-key watermarks so same-second turn/block updates resurface. */
  watermarks: z.record(z.string().max(MAX_KEY_LEN), z.string().max(MAX_WATERMARK_LEN)).optional(),
  receipts: z.record(z.string().max(MAX_KEY_LEN), catchupReceiptSchema),
  updatedAt: z.number().int().nonnegative(),
});
export type CatchupState = z.infer<typeof catchupStateSchema>;

export const orderUpCatchupState = defineRpc({
  name: "order-up.catchup.state",
  input: z.object({
    agentIds: z.array(z.string().min(1).max(128)).max(64).optional(),
  }),
  output: catchupStateSchema,
});

export const orderUpCatchupCheck = defineRpc({
  name: "order-up.catchup.check",
  input: z.object({
    key: z.string().min(1).max(MAX_KEY_LEN),
    checkedAtMs: z.number().int().nonnegative().optional(),
    watermarkId: z.string().max(MAX_WATERMARK_LEN).nullable().optional(),
  }),
  output: z.object({
    key: z.string(),
    checkedAtMs: z.number().int().nonnegative(),
    acknowledgedAtMs: z.number().int().nonnegative().optional(),
    watermarkId: z.string().max(MAX_WATERMARK_LEN).nullable().optional(),
  }),
});

export const orderUpCatchupUncheck = defineRpc({
  name: "order-up.catchup.uncheck",
  input: z.object({
    key: z.string().min(1).max(MAX_KEY_LEN),
  }),
  output: z.object({
    key: z.string(),
  }),
});

export type CatchupActor = {
  readonly name: string;
  readonly role?: string | null;
  readonly badge?: string | null;
  readonly avatarUrl?: string | null;
  readonly kind: "persona" | "station" | "runtime";
};

export type CatchupCardAction = "retry" | "queue" | "publish" | "decide" | "open" | "approve_pass";

/**
 * Plain-data inline "source of truth" excerpt shown right beside a decision or draft
 * so the operator can verify what the agent is responding to without hopping apps.
 */
export type CatchupSourceContext = {
  readonly kind: CatchupSourceKind;
  readonly label: string;
  readonly author?: string | null;
  readonly timestamp?: string | null;
  readonly excerpt: string;
  readonly url?: string | null;
};

export type CatchupBlockBase = {
  /** Stable identifier within the card (<= 64 chars) for watermark folding. */
  readonly id: string;
  /** Monotonic integer revision (>= 1) so same-second updates resurface cleanly. */
  readonly revision: number;
  readonly updatedAtMs?: number | null;
};

export type CatchupShowRow = {
  readonly label: string;
  readonly value: string;
  readonly secondary?: string | null;
  readonly actor?: string | null;
  readonly url?: string | null;
  readonly tone?: CatchupBlockTone;
};

/** Visual context block (diff/metric/schedule/evidence/note) shown before acting. */
export type CatchupShowBlock = CatchupBlockBase & {
  readonly type: "show";
  readonly variant: "diff" | "metric" | "schedule" | "evidence" | "note";
  readonly title?: string | null;
  readonly rows: readonly CatchupShowRow[];
};

/** Single-action decision/confirmation block (strictly at most one per card). */
export type CatchupAskBlock = CatchupBlockBase & {
  readonly type: "ask";
  readonly prompt: string;
  readonly actionLabel: string;
  readonly actionKind: CatchupCardAction;
  readonly tone?: "commit" | "primary" | "warning" | "subtle";
};

/** Targeted unstick prompt (permission, credential, decision, or missing access). */
export type CatchupUnstickBlock = CatchupBlockBase & {
  readonly type: "unstick";
  readonly kind: "permission" | "credential" | "decision" | "access";
  readonly prompt: string;
  readonly actionLabel: string;
  readonly url?: string | null;
};

export type CatchupBlock = CatchupShowBlock | CatchupAskBlock | CatchupUnstickBlock;

export type CatchupCard = {
  readonly viewerMarked?: boolean;
  readonly section?: "now" | "stopped" | "waiting" | "maintenance" | "earlier";
  readonly revision?: string;
  readonly key: string;
  readonly bucket: CatchupBucket;
  readonly priority: number;
  readonly containerKey: string;
  readonly containerLabel: string;
  readonly actor: CatchupActor | null;
  readonly title: string;
  readonly subtitle: string | null;
  readonly context: string | null;
  readonly statusLine: string;
  readonly statusTone: "danger" | "warning" | "accent" | "success" | "muted";
  readonly receipt: string | null;
  readonly receiptSource: CatchupReceiptSource | null;
  readonly activityMs: number;
  /** Optional bounded deterministic watermark ID for same-second resurface parity. */
  readonly watermarkId?: string | null;
  /** Optional timestamp (epoch ms) when agent/run work started for Process-vs-Wait timing. */
  readonly workStartedAtMs?: number | null;
  /** Optional timestamp (epoch ms) when item entered human wait (`needs_you` / `ready_to_check`). */
  readonly waitingSinceMs?: number | null;
  readonly ageText: string | null;
  readonly unseen: boolean;
  readonly canCheck: boolean;
  readonly checkedAtMs: number | null;
  readonly agentId: string | null;
  readonly runId: string | null;
  readonly issueRef: string | null;
  readonly issueId: number | null;
  readonly prUrl: string | null;
  readonly artifactUrl: string | null;
  readonly action: CatchupCardAction | null;
  readonly passHead: string | null;
  readonly hasHistory: boolean;
  readonly openBuilder?: boolean;
  readonly openHealth?: boolean;
  readonly healthProject?: string | null;
  readonly watcherFingerprint?: string | null;
  readonly confidence?: { readonly tone: "success" | "warning" | "danger"; readonly label: string } | null;
  readonly sourceOfTruth?: CatchupSourceContext | null;
  readonly blocks?: readonly CatchupBlock[] | null;
};

// Strip C0/C1 controls (except \t, \n, \r needed for line parsing) and Unicode format/bidi overrides (`\p{Cf}`).
const CONTROL_CHARS = /[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f-\u009f\p{Cf}]/gu;
const HEX64 = /^[0-9a-f]{64}$/i;

/**
 * Normalizes raw assistant/summary text into a clean 1-2 line plain-text receipt.
 * Strips fenced code blocks, markdown decoration, and excessive whitespace.
 */
export function cleanReceiptText(raw: string | null | undefined, maxLen = MAX_RECEIPT_LEN): string | null {
  if (typeof raw !== "string") return null;
  const withoutControls = scrubCatchupText(raw.replace(CONTROL_CHARS, " ")).trim();
  if (!withoutControls) return null;

  // Replace fenced code blocks with a concise marker so raw code doesn't flood mobile cards.
  const withoutFences = withoutControls.replace(/```[\s\S]*?```/g, " [code] ");
  // Convert markdown links `[label](url)` -> `label`, drop images `![alt](url)` -> `alt`.
  const withoutLinks = withoutFences
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, "$1")
    .replace(/\[([^\]]+)\]\([^)]*\)/g, "$1");

  const lines = withoutLinks
    .split(/\r?\n/)
    .map((line) =>
      line
        .replace(/^\s{0,3}#{1,6}\s+/, "")
        .replace(/^\s*>\s?/, "")
        .replace(/^\s*[-*+]\s+/, "")
        .replace(/^\s*\d+\.\s+/, "")
        .replace(/[*_~]/g, "")
        .replace(/\s+/g, " ")
        .trim(),
    )
    .filter((line) => line.length > 0 && !/^[-=|:\s]+$/.test(line));

  if (lines.length === 0) return null;

  // Keep backticks as value delimiters until the normalized labels have
  // been checked. The initial scrub protects tokens containing underscores.
  const normalized = scrubCatchupText(lines.slice(0, 3).join(" · "));
  // Removing inline code marks can expose a new token on the display surface.
  const joined = scrubCatchupText(normalized.replace(/`/g, "")).trim();
  if (!joined) return null;
  if (joined.length <= maxLen) return joined;

  const slice = joined.slice(0, Math.max(1, maxLen - 1));
  const lastSpace = slice.lastIndexOf(" ");
  const clipped = lastSpace > Math.floor(maxLen * 0.55) ? slice.slice(0, lastSpace) : slice;
  return `${clipped.trimEnd()}…`;
}

function cleanShortString(value: unknown, maxLen: number): string | null {
  if (typeof value !== "string") return null;
  const cleaned = value.replace(/[\u0000-\u001f\u007f]/g, " ").replace(/\s+/g, " ").trim();
  if (!cleaned) return null;
  return cleaned.slice(0, maxLen).trim() || null;
}

function readRecord(value: unknown): Record<string, unknown> | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  return value as Record<string, unknown>;
}

/**
 * Reads optional persona/actor metadata stamped by Ghost Kitchen or another companion plugin
 * onto a Paseo agent (`metadata["order-up.actor"]`, `metadata["buzz-channels.persona"]`, or
 * `metadata["buzz-channels.actor"]`). Returns null when absent so standalone Order Up stays
 * persona-free.
 */
export function extractActorMetadata(
  metadata: Readonly<Record<string, unknown>> | null | undefined,
): CatchupActor | null {
  if (!metadata) return null;
  const candidate =
    readRecord(metadata["order-up.actor"]) ??
    readRecord(metadata["buzz-channels.persona"]) ??
    readRecord(metadata["buzz-channels.actor"]);
  if (!candidate) return null;

  const name =
    cleanShortString(candidate.display_name, 48) ??
    cleanShortString(candidate.displayName, 48) ??
    cleanShortString(candidate.name, 48);
  if (!name) return null;

  const role = cleanShortString(candidate.role, 40);
  const badge = cleanShortString(candidate.badge ?? candidate.harness, 32);
  const rawAvatar =
    typeof candidate.avatarUrl === "string"
      ? candidate.avatarUrl
      : typeof candidate.avatar === "string"
        ? candidate.avatar
        : null;
  const avatarUrl = sanitizeExternalUrl(rawAvatar);
  const kind =
    candidate.kind === "station" || candidate.kind === "runtime" ? candidate.kind : "persona";

  return { name, role, badge, avatarUrl, kind };
}

/** Extracts an optional channel label stamped by Ghost Kitchen (`buzz-channels.channelName` etc.). */
export function extractChannelLabelMetadata(
  metadata: Readonly<Record<string, unknown>> | null | undefined,
): string | null {
  if (!metadata) return null;
  const raw =
    cleanShortString(metadata["buzz-channels.channelName"], 48) ??
    cleanShortString(metadata["buzz-channels.channel_name"], 48);
  if (!raw) return null;
  return raw.startsWith("#") ? raw : `#${raw}`;
}

function backtickEnd(text: string, start: number): number {
  let end = start;
  while (text[end] === "`") end++;
  return end;
}

type ValueSpan = { end: number; complete: boolean };

// Start at the first content character, which may itself be the closer.
// Backslashes toggle escape parity for the next character or whole code
// run. A missing closer masks the remainder without proving completeness.
function delimitedSpan(text: string, start: number, close: string): ValueSpan {
  let escaped = false;
  for (let i = start; i < text.length;) {
    if (text[i] === "\\") {
      escaped = !escaped;
      i++;
      continue;
    }
    const end = close[0] === "`" && text[i] === "`" ? backtickEnd(text, i) : i + 1;
    if (!escaped && text[i] === close[0] && end - i === close.length) return { end, complete: true };
    escaped = false;
    i = end;
  }
  return { end: text.length, complete: false };
}

function quoteContentStart(text: string, start: number): number {
  if (text[start] === "`") return backtickEnd(text, start);
  return /["'“‘’]/.test(text[start]) ? start + 1 : start;
}

function quotedSpan(text: string, start: number): ValueSpan | null {
  const content = quoteContentStart(text, start);
  if (content === start) return null;
  const open = text.slice(start, content);
  const close = open === "“" ? "”" : open === "‘" ? "’" : open;
  return delimitedSpan(text, content, close);
}

function quotedValueEnd(text: string, start: number): number | null {
  return quotedSpan(text, start)?.end ?? null;
}

const PLAIN_FRAGMENT = /(?:\[redacted\]|[a-z0-9._~+/*=-])+/iy;

// Each fragment advances the cursor. Lookahead reads only contiguous
// fragments, never re-entering field recognition or apostrophe resolution.
function valueFragment(text: string, start: number): ValueSpan | null {
  PLAIN_FRAGMENT.lastIndex = start;
  if (PLAIN_FRAGMENT.test(text)) return { end: PLAIN_FRAGMENT.lastIndex, complete: true };
  return quotedSpan(text, start);
}

function flatValueSpan(text: string, start: number): ValueSpan {
  let end = start;
  while (end < text.length) {
    const part = valueFragment(text, end);
    if (!part) break;
    if (!part.complete) return part;
    end = part.end;
  }
  return { end, complete: end > start };
}

// Consume paired closing decoration without swallowing the next word.
function decorationEnd(text: string, end: number, decoration: string): number {
  const marks = decoration.replace(/\s/g, "");
  for (let i = marks.length - 1; i >= 0; i--) {
    let next = end;
    while (next < text.length && /\s/.test(text[next])) next++;
    if (text[next] !== marks[i]) break;
    end = next + 1;
  }
  return end;
}

const CREDENTIAL_NAME = /(?:password|passwd|secret|token|api[_-]?key|access[_-]?token|refresh[_-]?token|private[_-]?key)/;
const FIELD_NAME = new RegExp(CREDENTIAL_NAME.source + "|(?:proxy-)?authorization");

function fieldPattern(name: RegExp): string {
  return /(^|[\s{,(;?&])([*_~`]*)/.source
    + `((?:--?)?["'“‘]?(?:${name.source})["'”’]?)`
    + /([*_~`\s]*)([:=])/.source;
}

const ASSIGNMENT = new RegExp(fieldPattern(CREDENTIAL_NAME));
const EXPLICIT_FIELD = new RegExp(fieldPattern(FIELD_NAME), "iy");
const INNER_LABEL = new RegExp(EXPLICIT_FIELD.source + "|\\b(Bearer)(?=\\s)", "iy");
const SCHEME_WORD = new RegExp([..."bearer"].join("[*_~`]*"), "gi");
const ASSIGNED_SCHEME = new RegExp(ASSIGNMENT.source + "([*_~`\\s]*)" + SCHEME_WORD.source + "[*_~`]*\\s+", "gi");
const SCHEME_PAIRS: Readonly<Record<string, string>> = {
  "*": "*", "_": "_", "~": "~", "`": "`", "'": "'", '"': '"', "“": "”", "‘": "’",
};

// Parse the assignment through the scheme's separating whitespace as one
// unit. Formatting may open on any component and close on a later one.
// Carry an open code span forward so its entire value stays quoted.
function normalizeAssignedSchemes(text: string): string {
  let result = "";
  let cursor = 0;
  for (const match of text.matchAll(ASSIGNED_SCHEME)) {
    const [header, boundary, , key, , separator, gap] = match;
    let code = "";
    for (const run of header.match(/`+/g) ?? []) {
      if (!code) code = run;
      else if (run === code) code = "";
    }
    result += text.slice(cursor, match.index) + boundary + key + separator;
    cursor = match.index + header.length;
    // A code span can end just after the gap but before the value.
    if (code && backtickEnd(text, cursor) - cursor === code.length) {
      cursor += code.length;
      code = "";
    }
    result += (/^\s/.test(gap) ? " " : "") + code + "Bearer ";
  }
  return result + text.slice(cursor);
}

// Project only the six scheme letters and their wrappers to plain text. The
// value must retain its original quotes, code runs and query boundaries.
function normalizeBearerSchemes(text: string): string {
  let result = "";
  let cursor = 0;
  for (const match of text.matchAll(SCHEME_WORD)) {
    const word = match[0];
    let start = match.index;
    let end = start + word.length;
    // A span can wrap just the first or last letters, e.g. **Be**arer.
    // Complete spans inside the word must not take an enclosing delimiter.
    const unpaired = new Set<string>();
    for (const run of word.match(/\*+|_+|~+|`+/g) ?? []) {
      if (!unpaired.delete(run)) unpaired.add(run);
    }
    while (unpaired.size && start > cursor) {
      let left = start;
      while (left > cursor && text[left - 1] === text[start - 1]) left--;
      if (!unpaired.delete(text.slice(left, start))) break;
      start = left;
    }
    while (unpaired.size && end < text.length) {
      let right = end;
      while (right < text.length && text[right] === text[end]) right++;
      if (!unpaired.delete(text.slice(end, right))) break;
      end = right;
    }

    // Peel paired wrappers from the inside out. A quote around the entire
    // credential stays in place because it does not close at the scheme.
    let separated = false;
    while (start > cursor) {
      let left = start;
      let right = end;
      while (left > cursor && /\s/.test(text[left - 1])) left--;
      while (right < text.length && /\s/.test(text[right])) right++;
      if (left === cursor || right === text.length || SCHEME_PAIRS[text[left - 1]] !== text[right]) break;
      const padded = right > end;
      if (text[right] === "`") {
        const next = backtickEnd(text, right);
        let first = left;
        while (first > cursor && text[first - 1] === "`") first--;
        if (left - first !== next - right) break;
        start = first;
        end = next;
      } else {
        start = left - 1;
        end = right + 1;
      }
      separated ||= padded;
    }
    if (start > 0 && /\w/.test(text[start - 1])) continue;
    while (end < text.length && /\s/.test(text[end])) {
      separated = true;
      end++;
    }
    if (!separated) continue;
    if (isBearerProse(text, start, end)) continue;
    result += text.slice(cursor, start) + "Bearer ";
    cursor = end;
  }
  return result + text.slice(cursor);
}

// Recognize prose only in standalone scheme descriptions. Length alone
// cannot distinguish an ordinary word from a short alphabetic credential.
const BEARER_PROSE = /^(?:(?:is|was|not)\s+[a-z]|(?:authentication|authorization|tokens?)\s+(?:is|was|not|missing|required|optional|invalid)\b)/i;
const NEGATIVE_AUXILIARY = /^(?:is|are|was|were|do|does|did|have|has|had|ca|could|wo|would|should|must|need|might)n(['’])t(?=\s+[a-z])/i;
const WORD_SUFFIX = /^(?:s|t|re|ve|ll|d|m)(?=\s|$|[.,;:!?&#])/i;

// Only a credential field forces the scheme into credential context. A
// colon in an introductory remark has no authority over the next word.
const EXPLICIT_NAME = new RegExp("^(?:--?)?(?:" + FIELD_NAME.source + ")$", "i");
function hasCredentialField(text: string, schemeStart: number): boolean {
  let before = schemeStart;
  while (before > 0 && /[\s*_~`"'“‘]/.test(text[before - 1])) before--;
  if (!before || !/[:=]/.test(text[before - 1])) return false;
  before--;
  while (before > 0 && /[\s*_~`"'”’]/.test(text[before - 1])) before--;
  let start = before;
  while (start > 0 && /[a-z0-9_-]/i.test(text[start - 1])) start--;
  return EXPLICIT_NAME.test(text.slice(start, before).replace(/^_+/, ""));
}

// A quote paired on the key belongs to the key. An opener still pending
// after the separator encloses the assignment and bounds its fragments.
function assignmentValue(text: string, field: RegExpExecArray): { start: number; outer: string } {
  const [prefix, , opening, key, closing] = field;
  let start = field.index + prefix.length;
  const ticks = opening.match(/`+/)?.[0] ?? "";
  const code = closing.includes("`") ? "" : ticks;
  // In `password:` `value` the first run after ':' closes the label.
  const labelClosed = code.length > 0 && backtickEnd(text, start) - start === code.length;
  if (labelClosed) start += code.length;
  const quote = /^(?:--?)?(["'“‘])/.exec(key)?.[1];
  if (quote && !key.endsWith(SCHEME_PAIRS[quote])) return { start, outer: SCHEME_PAIRS[quote] };
  return { start, outer: labelClosed ? "" : code };
}

function bearerOuter(text: string, schemeStart: number): string {
  const open = text[schemeStart - 1];
  if (!/["'“‘`]/.test(open)) return "";
  if (open !== "`") return SCHEME_PAIRS[open];
  let first = schemeStart - 1;
  while (text[first - 1] === open) first--;
  return text.slice(first, schemeStart);
}

// Keep the scheme's exact position separate from the start of its payload.
function fieldPayload(text: string, start: number): { from: number; schemeAt: number | null } {
  let value = start;
  while (value < text.length && /[\s*_~]/.test(text[value])) value++;
  const scheme = /^Bearer\s[\s*_~]*/i.exec(text.slice(value));
  return { from: value + (scheme?.[0].length ?? 0), schemeAt: scheme ? value : null };
}

// A marker and any attached suffix form one value. Preserve query separators.
const QUERY_VALUE = /^(?:\[redacted\]|[^\s&#'"“”‘’`}\])])+/i;
const TEXT_VALUE = /^(?:\[redacted\]|[^\s,;'"“”‘’`}\])])+/i;

function bareValue(text: string, start: number, boundary: string): string {
  const pattern = boundary === "?" || boundary === "&" ? QUERY_VALUE : TEXT_VALUE;
  return pattern.exec(text.slice(start))?.[0] ?? "";
}

// Compare inner and outer masks at the same sentence boundary. A lone
// period can itself be the value and must stay inside the mask.
function valueEndBeforeSentencePeriod(text: string, start: number, end: number): number {
  return end > start + 1 && text[end - 1] === "." && /\s/.test(text[end]) ? end - 1 : end;
}

// Probe the entire original field, including any part past a proposed
// mask. This lexer never calls the masking or overlap logic.
function fieldSpan(text: string, field: RegExpExecArray): ValueSpan & { schemeAt: number | null } {
  const { start, outer } = field[6]
    ? { start: field.index, outer: bearerOuter(text, field.index) }
    : assignmentValue(text, field);
  const { from, schemeAt } = fieldPayload(text, start);
  if (outer) return { ...delimitedSpan(text, start, outer), schemeAt };
  let value = from;
  if (schemeAt === null) {
    // An ordinary assignment can contain characters outside the Bearer
    // alphabet. Use the same prefix boundary as the final redaction.
    const prefix = bareValue(text, value, field[1]);
    if (prefix) {
      value += prefix.length;
      if (!/['"“‘’`]/.test(text[value])) {
        return { end: valueEndBeforeSentencePeriod(text, from, value), complete: true, schemeAt };
      }
    }
  }
  return { ...flatValueSpan(text, value), schemeAt };
}

// Rebase at the payload so ^ matches its first position even with a sticky
// regex. Keep the full suffix: a key or value can cross the proposed end.
function crossesMask(text: string, from: number, end: number): boolean {
  if (from >= end || end >= text.length) return false;
  const input = text.slice(from);
  const limit = end - from;
  let covered = 0;
  let ownedScheme: number | null = null;
  for (let i = 0; i < limit; i++) {
    INNER_LABEL.lastIndex = i;
    const field = INNER_LABEL.exec(input);
    if (!field) continue;
    // Only this field's leading Bearer is already accounted for. Continue
    // probing every position inside its span for independent labels.
    if (field[6] && i === ownedScheme) continue;
    if (i < covered || INNER_LABEL.lastIndex > limit) return true;
    const span = fieldSpan(input, field);
    if (!span.complete || span.end > limit) return true;
    ownedScheme = span.schemeAt;
    covered = span.end;
  }
  return false;
}

// Only a complete field spanning the candidate quote can claim it. An
// incomplete overlap must mask both interpretations, including the text
// before the field. A field entirely inside a quoted fragment is just data.
function attachedQuoteEnd(text: string, start: number, context: "contraction" | "credential"): number | null {
  const { end, complete } = delimitedSpan(text, start + 1, text[start]);
  if (!complete) return null;
  for (let i = start + 1; i < end - 1; i++) {
    EXPLICIT_FIELD.lastIndex = i;
    const field = EXPLICIT_FIELD.exec(text);
    if (!field) continue;
    const span = fieldSpan(text, field);
    if (span.end < end) {
      i = span.end - 1;
      continue;
    }
    if (!span.complete) return text.length;
    // Only a recognized standalone contraction can introduce explanatory
    // words between a sentence or line break and the independent field.
    if (context === "contraction" && /[.!?]\s|[\r\n]/.test(text.slice(start + 1, i + 1))) return null;
    // Within the same clause even a complete assignment can be part of
    // the fragment. Only split at a fresh sentence or line. Otherwise
    // the mask must cover the preceding text and the overlapping value.
    let boundary = i;
    while (boundary > start && /[ \t]/.test(text[boundary])) boundary--;
    const separate = /\s/.test(text[i]) && /[.!?\r\n]/.test(text[boundary]);
    return separate ? null : span.end;
  }
  return end;
}

function isBearerProse(text: string, schemeStart: number, tokenStart: number): boolean {
  if (hasCredentialField(text, schemeStart)) return false;
  const tail = text.slice(tokenStart);
  if (BEARER_PROSE.test(tail)) return true;
  const contraction = NEGATIVE_AUXILIARY.exec(tail);
  if (!contraction) return false;
  const apostrophe = tokenStart + contraction[0].indexOf(contraction[1]);
  return attachedQuoteEnd(text, apostrophe, "contraction") === null;
}

// Give a following assignment its own pass through the ordinary label parser.
// A separator inside a quoted value belongs to the value, except for a code
// span around just the label and separator, as in Bearer `token:` value.
function followsWithAssignment(text: string, start: number, adjacent: RegExp): boolean {
  adjacent.lastIndex = start - 1;
  if (!adjacent.test(text)) return false;
  const separatorEnd = adjacent.lastIndex;
  const quoteStart = start + (/^[*_~]+/.exec(text.slice(start))?.[0].length ?? 0);
  const quoteEnd = quotedValueEnd(text, quoteStart);
  if (quoteEnd === null || separatorEnd >= quoteEnd) return true;
  return text[quoteStart] === "`" && text[separatorEnd] === "`" && backtickEnd(text, separatorEnd) === quoteEnd;
}

// Bearer values can alternate between plain, emphasized, quoted and already
// masked fragments. A marker or closing code span need not end the token.
function bearerValueEnd(text: string, schemeStart: number, start: number): number {
  const outer = bearerOuter(text, schemeStart);
  if (outer) {
    const span = delimitedSpan(text, start, outer);
    return span.complete ? span.end - outer.length : span.end;
  }
  // Spaces between emphasis and an opening quote belong to the wrapper.
  const wrapper = /^[*_~\s]+(?=["'`“‘])/.exec(text.slice(start))?.[0] ?? "";
  let end = start + wrapper.length;
  while (end < text.length) {
    if (end > start + wrapper.length && /['’]/.test(text[end])) {
      // An attached quoted span wins even when it begins like a suffix.
      // A lone suffix stays inside the mask. Other openers hide the rest.
      const close = attachedQuoteEnd(text, end, "credential");
      if (close !== null) {
        end = close;
      } else {
        if (!/[a-z]/i.test(text[end - 1]) || !WORD_SUFFIX.test(text.slice(end + 1))) return text.length;
        end++;
      }
      continue;
    }
    const part = valueFragment(text, end);
    if (!part) break;
    end = end === start + wrapper.length ? decorationEnd(text, part.end, wrapper) : part.end;
  }
  return end;
}

function redactCredentials(text: string): string {
  // Parse the label separately. Emphasis can wrap the key, separator or
  // entire assignment. Never let an unquoted match take just the emphasis.
  const labels = new RegExp(ASSIGNMENT.source + "|\\b(Bearer)(?=\\s)", "gim");
  const adjacent = new RegExp(labels.source, "iy");
  let output = "";
  let cursor = 0;
  let match: RegExpExecArray | null;
  while ((match = labels.exec(text)) !== null) {
    const [, boundary = "", , key, , separator, standaloneBearer] = match;
    const { start: valueStart, outer } = standaloneBearer
      ? { start: match.index, outer: "" }
      : assignmentValue(text, match);
    if (outer) {
      const span = delimitedSpan(text, valueStart, outer);
      // Quotes remain in the key and its surrounding text. Code marks
      // were stripped from the label, so consume the matching run too.
      const keepClose = span.complete && outer[0] !== "`";
      const space = /\s/.test(text[valueStart]) ? " " : "";
      output += text.slice(cursor, match.index) + boundary + key + separator + space + "[redacted]";
      if (crossesMask(text, fieldPayload(text, valueStart).from, span.end)) return output;
      cursor = keepClose ? span.end - outer.length : span.end;
      labels.lastIndex = cursor;
      continue;
    }
    let start = valueStart;
    const decoration = /^[*_~\s]+/.exec(text.slice(start))?.[0] ?? "";
    start += decoration.length;
    // Recognize the scheme before a bare assignment can consume just "Bearer".
    const scheme = /^Bearer\s+/i.exec(text.slice(start));
    let quotedEnd: number | null;
    if (scheme) {
      const tokenStart = start + scheme[0].length;
      if (followsWithAssignment(text, tokenStart, adjacent)) {
        if (standaloneBearer) continue;
        quotedEnd = start + "Bearer".length;
      } else {
        if (standaloneBearer && isBearerProse(text, start, tokenStart)) continue;
        quotedEnd = bearerValueEnd(text, start, tokenStart);
      }
    } else {
      quotedEnd = quotedValueEnd(text, start);
    }
    let end: number;
    if (quotedEnd === null) {
      const value = bareValue(text, start, boundary);
      if (!value && !decoration.trim()) continue;
      end = start + value.length;
    } else {
      end = decorationEnd(text, quotedEnd, decoration);
    }
    // A mask can look like emphasis, and a bare value can include '&'. Stop
    // only at another assignment, never inside quotes or at a literal '&def'.
    const limit = quotedEnd === null ? end : start;
    for (let i = valueStart; i < limit; i++) {
      adjacent.lastIndex = i;
      // A separator inside a quoted value belongs to that value. A quoted
      // *key* on the other hand has its separator after the closing quote.
      if (adjacent.test(text) && (quotedEnd === null || adjacent.lastIndex > quotedEnd)) {
        end = i;
        break;
      }
    }
    // Consume attached fragments just as in lookahead, whether the
    // independent assignment starts with a plain prefix or a quote.
    if (!scheme && end > start && end < text.length) {
      const continuation = /['"“‘’`]/.test(text[end]) || (quotedEnd !== null && text[end] !== ".");
      if (continuation) end = flatValueSpan(text, end).end;
    }
    end = valueEndBeforeSentencePeriod(text, start, end);
    const space = /\s/.test(text.slice(valueStart, Math.min(start, end))) ? " " : "";
    const label = standaloneBearer ? "Bearer " : key + separator + space;
    output += text.slice(cursor, match.index) + boundary + label + "[redacted]";
    // The value quote may enclose the scheme or just its payload. Consume
    // one leading scheme in either case, leaving any second one visible.
    const from = scheme
      ? quoteContentStart(text, fieldPayload(text, start).from)
      : fieldPayload(text, quoteContentStart(text, start)).from;
    if (crossesMask(text, from, end)) return output;
    cursor = end;
    labels.lastIndex = end;
  }
  return output + text.slice(cursor);
}

/**
 * Redacts common secret tokens (`Bearer`, `gh*`, `github_pat_*`, `sk-*`, `nsec1*`, `xox*`),
 * quoted/unquoted/JSON key-value credentials, host filesystem paths, control/bidi characters,
 * and long raw hex hashes from catch-up text (parity with Ghost Kitchen `scrubCatchupText`).
 */
export function scrubCatchupText(raw: string): string {
  if (typeof raw !== "string") return "";
  // Replacing a recognizable token prefix first can leave its formatted tail.
  const schemes = normalizeBearerSchemes(raw.replace(CONTROL_CHARS, " "));
  return redactCredentials(normalizeAssignedSchemes(schemes))
    .replace(
      /\b(?:gh[pousr]_[A-Za-z0-9_]{12,}|github_pat_[A-Za-z0-9_]{16,}|sk-(?:ant-)?[A-Za-z0-9_-]{16,}|nsec1[0-9a-z]{20,}|xox[baprs]-[A-Za-z0-9-]{10,})(?![A-Za-z0-9_-])/g,
      "[redacted]",
    )
    .replace(
      /(^|[\s(`"'=:,])(?:\/(?:Users|home|var|tmp|etc|opt|srv|root|private|nix|run\/secrets)\/[^\s)`"',;]+|[A-Za-z]:\\[^\s)`"',;]+)/g,
      "$1[path]",
    )
    .replace(/\b[0-9a-f]{20,}\b/gi, (hash) => `${hash.slice(0, 8)}…`);
}

function cleanBlockId(raw: unknown): string | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw
    .replace(/[\u0000-\u001f\u007f]/g, "")
    .replace(/[^A-Za-z0-9_.:/-]/g, "-")
    .replace(/-+/g, "-")
    .replace(/^-|-$/g, "")
    .slice(0, MAX_BLOCK_ID_LEN);
  return trimmed.length > 0 ? trimmed : null;
}

function cleanRevision(raw: unknown): number {
  if (typeof raw === "number" && Number.isFinite(raw) && raw >= 1) {
    return Math.min(999_999, Math.floor(raw));
  }
  return 1;
}

function cleanOptionalTimestampMs(raw: unknown): number | null {
  if (typeof raw === "number" && Number.isFinite(raw) && raw > 0) {
    return Math.floor(raw);
  }
  return null;
}

const VALID_SOURCE_KINDS = new Set<string>(CATCHUP_SOURCE_KINDS);
const VALID_BLOCK_TONES = new Set<string>(CATCHUP_BLOCK_TONES);
const VALID_SHOW_VARIANTS = new Set<string>(["diff", "metric", "schedule", "evidence", "note"]);
const VALID_ASK_ACTIONS = new Set<string>(["retry", "queue", "publish", "decide", "open", "approve_pass"]);
const VALID_UNSTICK_KINDS = new Set<string>(["permission", "credential", "decision", "access"]);

const SENSITIVE_URL_PARAM_RE =
  /^(?:access_?token|refresh_?token|id_?token|token|auth|authorization|api[_-]?key|key|secret|client_?secret|password|passwd|pwd|sig|signature|x-amz-signature|x-amz-credential|x-amz-security-token|x-goog-signature|session|session_?id|cookie|jwt|bearer|private_?key|credential)$|(?:[_-]token|[_-]secret|[_-]key|[_-]password)$/i;
const MALFORMED_PERCENT_RE = /%(?![0-9A-Fa-f]{2})/;
const VALID_PERCENT_SEQ_RE = /%[0-9A-Fa-f]{2}/;

function hasSensitiveUrlText(raw: string): boolean {
  if (!raw) return false;
  if (scrubCatchupText(raw) !== raw) return true;
  const formDecoded = raw.replace(/\+/g, " ");
  return formDecoded !== raw && scrubCatchupText(formDecoded) !== formDecoded;
}

function hasSensitiveKeyValueList(rawSegment: string): boolean {
  if (!rawSegment) return false;
  for (const part of rawSegment.split(/[&;?#]/)) {
    if (!part) continue;
    const eq = part.indexOf("=");
    const rawKey = (eq >= 0 ? part.slice(0, eq) : part).trim();
    const rawVal = eq >= 0 ? part.slice(eq + 1) : "";
    if (rawKey) {
      const formKey = rawKey.replace(/\+/g, " ").trim();
      if (SENSITIVE_URL_PARAM_RE.test(rawKey) || SENSITIVE_URL_PARAM_RE.test(formKey)) {
        return true;
      }
    }
    if (rawVal && hasSensitiveUrlText(rawVal)) {
      return true;
    }
  }
  return false;
}

function isUnsafeUrlComponent(rawComponent: string, checkKeyValues: boolean): boolean {
  if (!rawComponent) return false;
  let current = rawComponent;
  for (let round = 0; round <= 2; round += 1) {
    if (hasSensitiveUrlText(current)) return true;
    if (checkKeyValues && hasSensitiveKeyValueList(current)) return true;
    if (round === 2) break;
    if (round > 0 && !VALID_PERCENT_SEQ_RE.test(current)) break;
    let decoded: string;
    try {
      decoded = decodeURIComponent(current);
    } catch {
      return true;
    }
    if (decoded === current) break;
    current = decoded;
  }
  return false;
}

/**
 * Validates an external link URL for card rows: enforces non-loopback http(s) without userinfo
 * AND rejects malformed percent-encoding or URLs whose pathname, query, or hash-routed fragment
 * components carry credentials or secret tokens (raw, form-encoded, or double-percent-encoded)
 * so sensitive values never reach external URL openers.
 */
export function sanitizeSafeExternalLinkUrl(raw: string | null | undefined): string | null {
  const safe = sanitizeNonLoopbackExternalUrl(raw);
  if (!safe) return null;
  if (MALFORMED_PERCENT_RE.test(safe)) return null;
  let parsed: URL;
  try {
    parsed = new URL(safe);
  } catch {
    return null;
  }
  if (isUnsafeUrlComponent(parsed.pathname, false)) return null;
  if (parsed.search && isUnsafeUrlComponent(parsed.search.slice(1), true)) return null;
  if (parsed.hash && isUnsafeUrlComponent(parsed.hash.slice(1), true)) return null;
  return safe;
}

/**
 * Sanitizes and bounds an inline "source of truth" context excerpt.
 * Rejects non-http(s) / credentialed URLs and scrubs tokens/secrets/host paths.
 */
export function sanitizeCatchupSourceContext(
  raw: CatchupSourceContext | null | undefined,
): CatchupSourceContext | null {
  if (!raw || typeof raw !== "object") return null;
  const kind: CatchupSourceKind = VALID_SOURCE_KINDS.has(raw.kind) ? raw.kind : "event";
  const label = cleanShortString(scrubCatchupText(raw.label ?? ""), 48);
  const excerpt = cleanReceiptText(raw.excerpt ?? "", MAX_SOURCE_EXCERPT_LEN);
  if (!label || !excerpt) return null;
  const author =
    typeof raw.author === "string" && !HEX64.test(raw.author.trim())
      ? cleanShortString(scrubCatchupText(raw.author), 48)
      : null;
  const timestamp =
    typeof raw.timestamp === "string"
      ? cleanShortString(scrubCatchupText(raw.timestamp), 32)
      : null;
  const url = sanitizeNonLoopbackExternalUrl(raw.url);
  return { kind, label, author, timestamp, excerpt, url };
}

/**
 * Sanitizes a card's typed visual block list and enforces the core UX invariants:
 * - Plain-data JSON-safe values only, scrubbed and length-capped.
 * - Strictly at most ONE `ask` block per card (extra `ask` blocks are dropped).
 * - At most `MAX_BLOCKS_PER_CARD` blocks total; every URL passes `sanitizeExternalUrl`.
 */
export function sanitizeCatchupBlocks(
  raw: readonly CatchupBlock[] | null | undefined,
): readonly CatchupBlock[] {
  if (!Array.isArray(raw) || raw.length === 0) return [];
  const out: CatchupBlock[] = [];
  const seenIds = new Set<string>();
  let hasAsk = false;

  for (const item of raw) {
    if (out.length >= MAX_BLOCKS_PER_CARD) break;
    if (!item || typeof item !== "object") continue;
    const id = cleanBlockId(item.id);
    if (!id || seenIds.has(id)) continue;
    const revision = cleanRevision(item.revision);
    const updatedAtMs = cleanOptionalTimestampMs(item.updatedAtMs);

    if (item.type === "show") {
      const variant = VALID_SHOW_VARIANTS.has(item.variant) ? item.variant : "note";
      const title =
        typeof item.title === "string" ? cleanShortString(scrubCatchupText(item.title), 64) : null;
      const rows: CatchupShowRow[] = [];
      for (const r of Array.isArray(item.rows) ? item.rows : []) {
        if (rows.length >= MAX_SHOW_ROWS_PER_BLOCK) break;
        if (!r || typeof r !== "object") continue;
        const label = cleanShortString(scrubCatchupText(r.label ?? ""), 64);
        const value = cleanShortString(scrubCatchupText(r.value ?? ""), MAX_BLOCK_TEXT_LEN);
        if (!label || !value) continue;
        const secondary =
          typeof r.secondary === "string"
            ? cleanShortString(scrubCatchupText(r.secondary), 80)
            : null;
        const actor =
          typeof r.actor === "string" && !HEX64.test(r.actor.trim())
            ? cleanShortString(scrubCatchupText(r.actor), 48)
            : null;
        const url = sanitizeSafeExternalLinkUrl(typeof r.url === "string" ? r.url : null);
        const tone = r.tone && VALID_BLOCK_TONES.has(r.tone) ? r.tone : undefined;
        rows.push({
          label,
          value,
          ...(secondary ? { secondary } : {}),
          ...(actor ? { actor } : {}),
          ...(url ? { url } : {}),
          ...(tone ? { tone } : {}),
        });
      }
      if (rows.length === 0) continue;
      seenIds.add(id);
      out.push({ id, revision, updatedAtMs, type: "show", variant, title, rows });
    } else if (item.type === "ask") {
      // Enforce strictly one Ask block per card so users never face competing asks.
      if (hasAsk) continue;
      const prompt = cleanReceiptText(item.prompt ?? "", MAX_BLOCK_TEXT_LEN);
      const actionLabel = cleanShortString(scrubCatchupText(item.actionLabel ?? ""), 36);
      const actionKind = VALID_ASK_ACTIONS.has(item.actionKind) ? item.actionKind : null;
      if (!prompt || !actionLabel || !actionKind) continue;
      const tone =
        item.tone === "commit" ||
        item.tone === "primary" ||
        item.tone === "warning" ||
        item.tone === "subtle"
          ? item.tone
          : "primary";
      hasAsk = true;
      seenIds.add(id);
      out.push({ id, revision, updatedAtMs, type: "ask", prompt, actionLabel, actionKind, tone });
    } else if (item.type === "unstick") {
      const kind = VALID_UNSTICK_KINDS.has(item.kind) ? item.kind : "decision";
      const prompt = cleanReceiptText(item.prompt ?? "", MAX_BLOCK_TEXT_LEN);
      const actionLabel = cleanShortString(scrubCatchupText(item.actionLabel ?? ""), 32);
      if (!prompt || !actionLabel) continue;
      const url = sanitizeNonLoopbackExternalUrl(item.url);
      seenIds.add(id);
      out.push({ id, revision, updatedAtMs, type: "unstick", kind, prompt, actionLabel, url });
    }
  }
  return out;
}

/**
 * True when any `ask` or `unstick` block is present on the card.
 * Cards with blocking blocks must stay non-dismissable (`canCheck: false`).
 */
export function hasBlockingBlock(blocks: readonly CatchupBlock[] | null | undefined): boolean {
  if (!Array.isArray(blocks) || blocks.length === 0) return false;
  return blocks.some((b) => b.type === "ask" || b.type === "unstick");
}

/**
 * Builds a bounded deterministic watermark segment (`id@rev,...`, <= `maxLen` chars)
 * from sanitized blocks so same-second block updates resurface in watermark trackers
 * (including Ghost Kitchen's `observeThreadWatermark`, which bounds `watermarkId <= 160`).
 */
export function blockWatermarkSegment(
  blocks: readonly CatchupBlock[] | null | undefined,
  maxLen = MAX_WATERMARK_SEGMENT_LEN,
): string | null {
  if (!Array.isArray(blocks) || blocks.length === 0) return null;
  const parts: string[] = [];
  let total = 0;
  for (const b of blocks) {
    const id = cleanBlockId(b.id);
    if (!id) continue;
    const piece = `${id}@${cleanRevision(b.revision)}`;
    const sep = parts.length > 0 ? 1 : 0;
    if (total + sep + piece.length > maxLen) break;
    parts.push(piece);
    total += sep + piece.length;
  }
  return parts.length > 0 ? parts.join(",") : null;
}

const SAFE_WATERMARK_TOKEN_RE = /^[A-Za-z0-9_.:/-]+$/;

function encodeWatermarkPart(raw: string | null | undefined, maxLen: number): string | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  if (trimmed.length <= maxLen && SAFE_WATERMARK_TOKEN_RE.test(trimmed)) {
    return trimmed;
  }
  // Lossless deterministic digest when raw input contains reserved characters or exceeds length.
  return `h:${deterministicHash16(trimmed)}`;
}

function deterministicHash16(text: string): string {
  // Two independent 32-bit FNV-1a lanes (pure JS, Node + React Native + Web) -> 16 hex chars.
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text.charCodeAt(i);
    h1 ^= ch;
    h1 = Math.imul(h1, 0x01000193);
    h2 ^= ch ^ (i & 0xff);
    h2 = Math.imul(h2, 0x85ebca6b);
  }
  return `${(h1 >>> 0).toString(16).padStart(8, "0")}${(h2 >>> 0).toString(16).padStart(8, "0")}`;
}

/**
 * Builds a bounded deterministic card watermark (`<= MAX_WATERMARK_LEN`) from stable
 * turn/stage/PR/block identities so same-second transitions resurface cleanly even when
 * timestamps fall in the same second or turn IDs are up to 128 characters.
 */
export function buildCardWatermarkId(input: {
  readonly activityMs: number;
  readonly turnId?: string | null;
  readonly stage?: string | null;
  readonly prTag?: string | null;
  readonly blocks?: readonly CatchupBlock[] | null;
}): string | null {
  const parts: string[] = [];
  const rawParts: string[] = [];
  const secs = Number.isFinite(input.activityMs) && input.activityMs > 0 ? Math.floor(input.activityMs / 1000) : 0;
  if (secs > 0) {
    parts.push(`t:${secs}`);
    rawParts.push(`t:${secs}`);
  }
  const turn = encodeWatermarkPart(input.turnId, 128);
  if (turn) {
    parts.push(`turn:${turn}`);
    rawParts.push(`turn:${input.turnId!.trim()}`);
  }
  const stage = encodeWatermarkPart(input.stage, 24);
  if (stage) {
    parts.push(`s:${stage}`);
    rawParts.push(`s:${input.stage!.trim()}`);
  }
  const pr = encodeWatermarkPart(input.prTag, 24);
  if (pr) {
    parts.push(`pr:${pr}`);
    rawParts.push(`pr:${input.prTag!.trim()}`);
  }
  const blockSeg = blockWatermarkSegment(input.blocks, 64);
  if (blockSeg) {
    parts.push(`b:${blockSeg}`);
    rawParts.push(`b:${blockSeg}`);
  }
  if (parts.length === 0) return null;
  const joined = parts.join("|");
  if (joined.length <= MAX_WATERMARK_LEN) return joined;
  const digest = deterministicHash16(rawParts.join("\u001f"));
  return secs > 0 ? `t:${secs}|h:${digest}` : `h:${digest}`;
}

/**
 * Evaluates whether a card remains checked under timestamp + composite `watermarkId` parity.
 * Backward compatible with legacy timestamp-only entries (`checkedWatermarkId == null`).
 */
export function isWatermarkChecked(params: {
  readonly activityMs: number;
  readonly checkedAtMs: number | null;
  readonly watermarkId?: string | null;
  readonly checkedWatermarkId?: string | null;
}): boolean {
  const { activityMs, checkedAtMs, watermarkId, checkedWatermarkId } = params;
  if (checkedAtMs === null) return false;
  if (activityMs === 0) {
    if (watermarkId && checkedWatermarkId && watermarkId !== checkedWatermarkId) {
      return false;
    }
    return true;
  }
  if (activityMs > checkedAtMs) return false;
  if (
    activityMs === checkedAtMs &&
    watermarkId &&
    checkedWatermarkId &&
    watermarkId !== checkedWatermarkId
  ) {
    return false;
  }
  return true;
}

export type CatchupAskActionTarget = "approve_pass" | "retry" | "open_agent" | null;
export type CatchupUnstickActionTarget = "open_url" | "open_agent" | null;

export type CatchupActionCapabilities = {
  readonly canOpenAgent: boolean;
  readonly canApprovePass: boolean;
  readonly canRetry: boolean;
  readonly canOpenUrl: boolean;
};

/**
 * Resolves the concrete interactive handler for an `ask` block given the card's
 * available callbacks. Only `decide` and `open` map to `open_agent`; `publish`
 * and `queue` have no dedicated inline RPC handler on CatchupBoardCallbacks and
 * must not fall back to `open_agent` with a misleading button label.
 */
export function resolveAskBlockActionTarget(
  block: CatchupAskBlock,
  caps: CatchupActionCapabilities,
): CatchupAskActionTarget {
  if (block.actionKind === "approve_pass") {
    return caps.canApprovePass ? "approve_pass" : null;
  }
  if (block.actionKind === "retry") {
    return caps.canRetry ? "retry" : null;
  }
  if (block.actionKind === "decide" || block.actionKind === "open") {
    return caps.canOpenAgent ? "open_agent" : null;
  }
  return null;
}

/**
 * Resolves the concrete interactive handler for an `unstick` block: prefers
 * opening its sanitized external URL when `canOpenUrl` is available, otherwise
 * falls back to opening the agent thread when `canOpenAgent` is available.
 */
export function resolveUnstickBlockActionTarget(
  block: CatchupUnstickBlock,
  caps: CatchupActionCapabilities,
): CatchupUnstickActionTarget {
  if (block.url && caps.canOpenUrl) return "open_url";
  if (caps.canOpenAgent) return "open_agent";
  return null;
}

/**
 * Computes which Row-5 card actions are already handled by sanitized `blocks`
 * so the card never renders duplicate buttons (e.g. duplicate "Open thread"
 * when an `unstick` block lacks a URL or lacks an `onOpenUrl` callback).
 */
export function resolveBlockActionOwnership(
  blocks: readonly CatchupBlock[],
  caps: CatchupActionCapabilities,
): {
  readonly handlesOpenAgent: boolean;
  readonly handlesApprovePass: boolean;
  readonly handlesRetry: boolean;
} {
  let handlesOpenAgent = false;
  let handlesApprovePass = false;
  let handlesRetry = false;
  for (const block of blocks) {
    if (block.type === "ask") {
      const target = resolveAskBlockActionTarget(block, caps);
      if (target === "open_agent") handlesOpenAgent = true;
      else if (target === "approve_pass") handlesApprovePass = true;
      else if (target === "retry") handlesRetry = true;
    } else if (block.type === "unstick") {
      if (resolveUnstickBlockActionTarget(block, caps) === "open_agent") {
        handlesOpenAgent = true;
      }
    }
  }
  return { handlesOpenAgent, handlesApprovePass, handlesRetry };
}

/**
 * True when any sanitized `ask` (non-subtle) or `unstick` block resolves to an actionable
 * filled CTA under `caps`, so footer controls demote to subtle and never compete with it.
 */
export function hasActionableBlockPrimary(
  blocks: readonly CatchupBlock[],
  caps: CatchupActionCapabilities,
): boolean {
  let openAgentRendered = false;
  for (const block of blocks) {
    if (block.type === "ask") {
      const target = resolveAskBlockActionTarget(block, caps);
      if (target === "open_agent") {
        if (!openAgentRendered) {
          openAgentRendered = true;
          if ((block.tone ?? "primary") !== "subtle") return true;
        }
      } else if (target === "approve_pass" || target === "retry") {
        if ((block.tone ?? "primary") !== "subtle") return true;
      }
    } else if (block.type === "unstick") {
      const target = resolveUnstickBlockActionTarget(block, caps);
      if (target === "open_url") return true;
      if (target === "open_agent" && !openAgentRendered) return true;
    }
  }
  return false;
}

export type CatchupAgingTier = "fresh" | "warming" | "overdue" | "stalled" | "quiet";

export type CatchupCardTiming = {
  readonly workMs: number | null;
  readonly waitMs: number | null;
  readonly activeMs: number | null;
  readonly silenceMs: number | null;
  readonly agingTier: CatchupAgingTier;
  readonly label: string | null;
  /** Ratio `waitMs / (workMs + waitMs)` in (0.5, 1) when waiting exceeds work on waiting cards. */
  readonly waitRatio: number | null;
  readonly isStalled: boolean;
};

/** Standard-work (takt) thresholds for progressive Andon aging and Jidoka stall detection. */
export const CATCHUP_AGING_THRESHOLDS = {
  needsYouWarmingMs: 30 * 60_000,
  needsYouOverdueMs: 4 * 60 * 60_000,
  readyWarmingMs: 2 * 60 * 60_000,
  readyOverdueMs: 12 * 60 * 60_000,
  inProgressStalledMs: 20 * 60_000,
} as const;

export function formatDurationCompact(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return "<1m";
  const mins = Math.floor(ms / 60_000);
  if (mins < 1) return "<1m";
  if (mins < 60) return `${mins}m`;
  const hours = Math.floor(mins / 60);
  if (hours < 24) return `${hours}h`;
  return `${Math.floor(hours / 24)}d`;
}

function validPositiveMs(ts: number | null | undefined): number | null {
  return typeof ts === "number" && Number.isFinite(ts) && ts > 0 ? ts : null;
}

/**
 * Pure Toyota Value-Stream (Process Time vs. Wait Time) and Andon aging derivation.
 * Keeps normal work quiet, makes waiting waste legible in one phrase, and flags
 * silent in-progress work (Jidoka) without adding extra rows or charts.
 */
export function deriveCardTiming(
  card: Pick<
    CatchupCard,
    "bucket" | "activityMs" | "workStartedAtMs" | "waitingSinceMs" | "checkedAtMs" | "ageText"
  > & {
    readonly statusLine?: string | null;
    readonly statusTone?: CatchupCard["statusTone"];
  },
  nowMs: number,
): CatchupCardTiming {
  const safeNow = Number.isFinite(nowMs) && nowMs > 0 ? nowMs : 0;
  const activity = validPositiveMs(card.activityMs);
  const workStart = validPositiveMs(card.workStartedAtMs);
  const waitStart = validPositiveMs(card.waitingSinceMs) ?? activity;
  const checkedAt = validPositiveMs(card.checkedAtMs);

  if (card.bucket === "needs_you" || card.bucket === "ready_to_check") {
    const waitMs = waitStart !== null && safeNow >= waitStart ? safeNow - waitStart : null;
    const workMs =
      workStart !== null && waitStart !== null && waitStart > workStart
        ? waitStart - workStart
        : null;

    let agingTier: CatchupAgingTier = "fresh";
    if (waitMs !== null) {
      if (card.bucket === "needs_you") {
        if (waitMs >= CATCHUP_AGING_THRESHOLDS.needsYouOverdueMs) agingTier = "overdue";
        else if (waitMs >= CATCHUP_AGING_THRESHOLDS.needsYouWarmingMs) agingTier = "warming";
      } else {
        if (waitMs >= CATCHUP_AGING_THRESHOLDS.readyOverdueMs) agingTier = "overdue";
        else if (waitMs >= CATCHUP_AGING_THRESHOLDS.readyWarmingMs) agingTier = "warming";
      }
    }

    const waitText =
      waitMs === null
        ? null
        : waitMs < 60_000
          ? "waiting now"
          : `waiting ${formatDurationCompact(waitMs)}`;
    let label: string | null;
    if (workMs !== null && workMs >= 60_000 && waitText) {
      label = `${formatDurationCompact(workMs)} work · ${waitText}`;
    } else if (waitText) {
      label = waitText;
    } else {
      label = card.ageText && card.ageText !== "Pass" ? card.ageText : null;
    }

    const waitRatio =
      workMs !== null && workMs > 0 && waitMs !== null && waitMs > workMs
        ? waitMs / (workMs + waitMs)
        : null;

    return {
      workMs,
      waitMs,
      activeMs: null,
      silenceMs: null,
      agingTier,
      label,
      waitRatio,
      isStalled: false,
    };
  }

  if (card.bucket === "in_progress") {
    const isQueuedOnly =
      workStart === null &&
      (card.statusTone === "muted" || /\b(?:queued|waiting)\b/i.test(card.statusLine ?? ""));
    const activeMs =
      !isQueuedOnly && workStart !== null && safeNow >= workStart ? safeNow - workStart : null;
    const silenceMs = activity !== null && safeNow >= activity ? safeNow - activity : null;
    const isStalled =
      !isQueuedOnly &&
      silenceMs !== null &&
      silenceMs >= CATCHUP_AGING_THRESHOLDS.inProgressStalledMs;
    const agingTier: CatchupAgingTier = isStalled ? "stalled" : "quiet";

    let label: string | null = null;
    if (isQueuedOnly) {
      if (card.ageText) {
        const cleaned = card.ageText.replace(/\s+ago$/i, "").trim();
        label = cleaned && cleaned !== "now" ? (cleaned.startsWith("queued") ? cleaned : `queued ${cleaned}`) : "queued";
      } else if (silenceMs !== null) {
        label = silenceMs < 60_000 ? "queued now" : `queued ${formatDurationCompact(silenceMs)}`;
      }
    } else if (isStalled && silenceMs !== null) {
      label =
        activeMs !== null && activeMs > silenceMs + 60_000
          ? `running ${formatDurationCompact(activeMs)} · quiet ${formatDurationCompact(silenceMs)}`
          : `quiet ${formatDurationCompact(silenceMs)}`;
    } else if (activeMs !== null) {
      label = `running ${formatDurationCompact(activeMs)}`;
    } else if (card.ageText) {
      const cleaned = card.ageText.replace(/\s+ago$/i, "").trim();
      if (cleaned && cleaned !== "now") {
        label = cleaned.startsWith("running") ? cleaned : `running ${cleaned}`;
      } else {
        label = cleaned || null;
      }
    }

    return {
      workMs: null,
      waitMs: null,
      activeMs,
      silenceMs,
      agingTier,
      label,
      waitRatio: null,
      isStalled,
    };
  }

  // `done_today` stays calm and quiet.
  const endTs = waitStart ?? activity;
  const workMs =
    workStart !== null && endTs !== null && endTs > workStart ? endTs - workStart : null;
  const waitMs =
    validPositiveMs(card.waitingSinceMs) !== null &&
    checkedAt !== null &&
    checkedAt > card.waitingSinceMs!
      ? checkedAt - card.waitingSinceMs!
      : null;

  let label: string | null = null;
  if (workMs !== null && workMs >= 60_000 && waitMs !== null && waitMs >= 60_000) {
    label = `done · ${formatDurationCompact(workMs)} work, waited ${formatDurationCompact(waitMs)}`;
  } else if (workMs !== null && workMs >= 60_000) {
    label = `done · ${formatDurationCompact(workMs)} work`;
  } else {
    const refTs = checkedAt ?? activity;
    if (refTs !== null && safeNow >= refTs) {
      const age = safeNow - refTs;
      label = age < 60_000 ? "done now" : `done ${formatDurationCompact(age)} ago`;
    } else {
      label = card.ageText ?? null;
    }
  }

  return {
    workMs,
    waitMs,
    activeMs: null,
    silenceMs: null,
    agingTier: "quiet",
    label,
    waitRatio: null,
    isStalled: false,
  };
}
