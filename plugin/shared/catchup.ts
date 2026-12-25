import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";
import { sanitizeExternalUrl } from "./host";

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

export const MAX_RECEIPT_LEN = 220;
export const MAX_KEY_LEN = 180;

export const catchupReceiptSchema = z.object({
  text: z.string().min(1).max(MAX_RECEIPT_LEN + 8),
  at: z.number().int().nonnegative(),
  source: z.enum(CATCHUP_RECEIPT_SOURCES),
  turnId: z.string().max(128).nullable().optional(),
});
export type CatchupReceipt = z.infer<typeof catchupReceiptSchema>;

export const catchupStateSchema = z.object({
  checked: z.record(z.string().max(MAX_KEY_LEN), z.number().int().nonnegative()),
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
  }),
  output: z.object({
    key: z.string(),
    checkedAtMs: z.number().int().nonnegative(),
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
  readonly healthProject?: string | null;
  readonly watcherFingerprint?: string | null;
  readonly confidence?: { readonly tone: "success" | "warning" | "danger"; readonly label: string } | null;
};

const CONTROL_CHARS = /[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g;

/**
 * Normalizes raw assistant/summary text into a clean 1-2 line plain-text receipt.
 * Strips fenced code blocks, markdown decoration, and excessive whitespace.
 */
export function cleanReceiptText(raw: string | null | undefined, maxLen = MAX_RECEIPT_LEN): string | null {
  if (typeof raw !== "string") return null;
  const withoutControls = raw.replace(CONTROL_CHARS, " ").trim();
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
