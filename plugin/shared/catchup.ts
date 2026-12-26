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
  readonly tone?: "primary" | "warning" | "subtle";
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
        .replace(/[*_`~]/g, "")
        .replace(/\s+/g, " ")
        .trim(),
    )
    .filter((line) => line.length > 0 && !/^[-=|:\s]+$/.test(line));

  if (lines.length === 0) return null;

  // Join the first few meaningful lines into one crisp summary string.
  const joined = lines.slice(0, 3).join(" · ").replace(/\s+/g, " ").trim();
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

/**
 * Redacts common secret tokens (`Bearer`, `gh*`, `github_pat_*`, `sk-*`, `nsec1*`, `xox*`),
 * quoted/unquoted/JSON key-value credentials, host filesystem paths, control/bidi characters,
 * and long raw hex hashes from catch-up text (parity with Ghost Kitchen `scrubCatchupText`).
 */
export function scrubCatchupText(raw: string): string {
  if (typeof raw !== "string") return "";
  return raw
    .replace(CONTROL_CHARS, " ")
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gi, "Bearer [redacted]")
    .replace(
      /\b(?:gh[pousr]_[A-Za-z0-9_]{12,}|github_pat_[A-Za-z0-9_]{16,}|sk-(?:ant-)?[A-Za-z0-9_-]{16,}|nsec1[0-9a-z]{20,}|xox[baprs]-[A-Za-z0-9-]{10,})(?![A-Za-z0-9_-])/g,
      "[redacted]",
    )
    .replace(
      /([?&])((?:password|passwd|secret|token|api[_-]?key|apikey|access[_-]?token|refresh[_-]?token|private[_-]?key)=)(?:"[^"\r\n]*(?:"|(?=\r?\n|$))|'[^'\r\n]*(?:'|(?=\r?\n|$))|`[^`\r\n]*(?:`|(?=\r?\n|$))|[^\s&#'"`}\])]+)/gi,
      "$1$2[redacted]",
    )
    .replace(
      /(^|[\s{,(;])((?:--?)?["']?(?:password|passwd|secret|token|api[_-]?key|apikey|access[_-]?token|refresh[_-]?token|private[_-]?key)["']?\s*[:=]\s*)(?:"[^"\r\n]*(?:"|(?=\r?\n|$))|'[^'\r\n]*(?:'|(?=\r?\n|$))|`[^`\r\n]*(?:`|(?=\r?\n|$))|[^\s,;'"`}\])]+)/gi,
      "$1$2[redacted]",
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
        const label = cleanShortString(scrubCatchupText(r.label ?? ""), 36);
        const value = cleanShortString(scrubCatchupText(r.value ?? ""), MAX_BLOCK_TEXT_LEN);
        if (!label || !value) continue;
        const tone = r.tone && VALID_BLOCK_TONES.has(r.tone) ? r.tone : undefined;
        rows.push(tone ? { label, value, tone } : { label, value });
      }
      if (rows.length === 0) continue;
      seenIds.add(id);
      out.push({ id, revision, updatedAtMs, type: "show", variant, title, rows });
    } else if (item.type === "ask") {
      // Enforce strictly one Ask block per card so users never face competing asks.
      if (hasAsk) continue;
      const prompt = cleanReceiptText(item.prompt ?? "", MAX_BLOCK_TEXT_LEN);
      const actionLabel = cleanShortString(scrubCatchupText(item.actionLabel ?? ""), 32);
      const actionKind = VALID_ASK_ACTIONS.has(item.actionKind) ? item.actionKind : null;
      if (!prompt || !actionLabel || !actionKind) continue;
      const tone =
        item.tone === "primary" || item.tone === "warning" || item.tone === "subtle"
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
