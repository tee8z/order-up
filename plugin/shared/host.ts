import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

export const MAX_HOST_ALIAS_LEN = 32;

const CONTROL_CHARS = /[\u0000-\u001f\u007f]/;

/**
 * Normalizes a short host display alias (e.g. `"lab"`, `"work"`).
 * Rejects control characters, trims and collapses internal whitespace, and caps length.
 */
export function normalizeHostAlias(raw: string | null | undefined): string | null {
  if (typeof raw !== "string") return null;
  if (CONTROL_CHARS.test(raw)) return null;
  const collapsed = raw.trim().replace(/\s+/g, " ");
  if (!collapsed) return null;
  const clipped = collapsed.slice(0, MAX_HOST_ALIAS_LEN).trim();
  return clipped || null;
}

/** True when a hostname refers to a loopback / unspecified local address. */
export function isLoopbackHost(hostname: string | null | undefined): boolean {
  if (typeof hostname !== "string" || !hostname) return false;
  const lower = hostname.toLowerCase().replace(/^\[|\]$/g, "").replace(/\.+$/, "");
  return (
    lower === "localhost" ||
    lower.endsWith(".localhost") ||
    lower === "::1" ||
    lower === "0:0:0:0:0:0:0:1" ||
    lower === "0.0.0.0" ||
    lower === "::" ||
    /^127\.(?:\d{1,3}\.){2}\d{1,3}$/.test(lower) ||
    /^::ffff:127\.(?:\d{1,3}\.){2}\d{1,3}$/.test(lower) ||
    /^::ffff:7f[0-9a-f]{2}:[0-9a-f]{1,4}$/.test(lower) ||
    /^::ffff:0(?:\.0){3}$/.test(lower) ||
    /^::ffff:0:0$/.test(lower)
  );
}

/** Accepts only credential-free `http:` / `https:` URLs; returns normalized string or `null`. */
export function sanitizeExternalUrl(raw: string | null | undefined): string | null {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  try {
    const parsed = new URL(trimmed);
    if (
      (parsed.protocol !== "https:" && parsed.protocol !== "http:") ||
      parsed.username ||
      parsed.password
    ) {
      return null;
    }
    return parsed.toString();
  } catch {
    return null;
  }
}

/** Accepts only credential-free, non-loopback `http:` / `https:` URLs for untrusted card links. */
export function sanitizeNonLoopbackExternalUrl(raw: string | null | undefined): string | null {
  const safe = sanitizeExternalUrl(raw);
  if (!safe) return null;
  try {
    const parsed = new URL(safe);
    if (isLoopbackHost(parsed.hostname)) return null;
    return parsed.toString();
  } catch {
    return null;
  }
}

/** Normalizes a web dashboard root URL to a credential-free `http(s)` URL ending with `/`. */
export function normalizeWebRootUrl(raw: string | null | undefined): string | null {
  const safe = sanitizeExternalUrl(raw);
  if (!safe) return null;
  const parsed = new URL(safe);
  parsed.pathname = parsed.pathname.endsWith("/") ? parsed.pathname : `${parsed.pathname}/`;
  parsed.search = "";
  parsed.hash = "";
  return parsed.toString();
}

const externalUrlSchema = z
  .string()
  .url()
  .refine((value) => sanitizeExternalUrl(value) !== null, "Expected an http(s) URL without credentials");

export const hostInfoSchema = z.object({
  serverId: z.string().optional(),
  alias: z.string().nullable(),
  webUrl: externalUrlSchema.nullable(),
  boardUrl: externalUrlSchema.nullable(),
  fleetEnabled: z.boolean().default(false),
  /** True when hosted alongside Ghost Kitchen, which owns the single top-level sidebar entry. */
  embeddedInGhostKitchen: z.boolean().default(false),
  personalAssistant: z.literal(true).optional(),
});

export type HostInfo = z.infer<typeof hostInfoSchema>;

export const orderUpHostInfo = defineRpc({
  name: "order-up.host",
  input: z.object({}),
  output: hostInfoSchema,
});

/**
 * Picks the short display alias for a connected host.
 * Explicit `ORDER_UP_HOST_ALIAS` / `host_alias` wins over Paseo's host label, then serverId.
 */
export function resolveHostDisplayAlias(input: {
  configuredAlias?: string | null;
  hostLabel?: string | null;
  serverId?: string | null;
}): string {
  return (
    normalizeHostAlias(input.configuredAlias) ??
    normalizeHostAlias(input.hostLabel) ??
    normalizeHostAlias(input.serverId) ??
    "host"
  );
}

/**
 * Show the host alias in the sidebar whenever 2+ hosts are connected OR the host has an
 * explicit alias configured (so temporarily disconnecting a second host keeps clarity).
 */
export function shouldShowHostAlias(
  hostCount: number,
  configuredAlias?: string | null,
): boolean {
  return Boolean(normalizeHostAlias(configuredAlias)) || hostCount > 1;
}

/** Deterministic 32-bit FNV-1a hex hash for collision-free, case-sensitive serverId scoping. */
function fnv1aHex(value: string): string {
  let hash = 0x811c9dc5;
  for (let i = 0; i < value.length; i += 1) {
    hash ^= value.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16).padStart(8, "0");
}

/**
 * Produces a deterministic, Paseo-valid contribution ID (`/^[a-z][a-z0-9-]*$/`) scoped to a
 * specific Paseo host `serverId`, so multiple connected hosts each mount their own live
 * sidebar row simultaneously instead of collapsing into one deduplicated row.
 */
export function hostContributionId(
  prefix: "order-up" | "builder-board",
  serverId: string | null | undefined,
): string {
  const raw = typeof serverId === "string" ? serverId.trim() : "";
  if (!raw) return prefix;
  const slug = raw
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 20)
    .replace(/-+$/g, "");
  const hash = fnv1aHex(raw);
  return slug ? `${prefix}-${slug}-${hash}` : `${prefix}-${hash}`;
}

/** Title shown in Paseo's Settings → Sidebar picker for a host-scoped sidebar row. */
export function hostSidebarTitle(
  base: "order up" | "Builder",
  alias: string | null | undefined,
): string {
  const clean = normalizeHostAlias(alias);
  return clean ? `${base} · ${clean}` : base;
}
