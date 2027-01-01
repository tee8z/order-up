import {
  hostInfoSchema,
  normalizeHostAlias,
  normalizeWebRootUrl,
  type HostInfo,
} from "../shared/host";
import { orderUpWebUrl } from "../shared/builder-board";
import { resolveBoardUrl } from "./builder-board";
import { isHostedChatRepliesEnabled, readLocalServerId } from "./paseo-threads";
import { orderUpGet } from "./order-up-http";

const SUMMARY_TIMEOUT_MS = 1_500;
const SUMMARY_MAX_BYTES = 64 * 1024;

export function resolveHostAlias(env: NodeJS.ProcessEnv = process.env): string | null {
  const raw = env.ORDER_UP_HOST_ALIAS ?? env.ORDERUP_HOST_ALIAS;
  return normalizeHostAlias(raw);
}

export function resolveEmbeddedInGhostKitchen(
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  const raw = (
    env.ORDER_UP_EMBEDDED_IN_GHOST_KITCHEN ??
    env.ORDERUP_EMBEDDED_IN_GHOST_KITCHEN ??
    ""
  )
    .trim()
    .toLowerCase();
  return raw === "1" || raw === "true" || raw === "yes";
}

export function resolveWebUrl(env: NodeJS.ProcessEnv = process.env): string | null {
  const explicit = normalizeWebRootUrl(env.ORDER_UP_URL ?? env.ORDERUP_URL);
  if (explicit) return explicit;
  return orderUpWebUrl(resolveBoardUrl(env));
}

async function readServerHostFields(
  env: NodeJS.ProcessEnv,
): Promise<{ hostAlias: string | null; publicUrl: string | null; fleetEnabled: boolean }> {
  try {
    const reply = await orderUpGet("/api/v1/summary", {
      timeoutMs: SUMMARY_TIMEOUT_MS,
      maxBytes: SUMMARY_MAX_BYTES,
      env,
    });
    if (reply.status !== 200) {
      return { hostAlias: null, publicUrl: null, fleetEnabled: false };
    }
    const parsed: unknown = JSON.parse(reply.body);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      return { hostAlias: null, publicUrl: null, fleetEnabled: false };
    }
    const rec = parsed as Record<string, unknown>;
    return {
      hostAlias: normalizeHostAlias(typeof rec.hostAlias === "string" ? rec.hostAlias : null),
      publicUrl: normalizeWebRootUrl(typeof rec.publicUrl === "string" ? rec.publicUrl : null),
      fleetEnabled: rec.fleetEnabled === true,
    };
  } catch {
    return { hostAlias: null, publicUrl: null, fleetEnabled: false };
  }
}

/**
 * Resolves this host's display alias, optional public web/board URLs, and optional
 * Fleet availability. Reads Paseo daemon env vars first (`ORDER_UP_HOST_ALIAS`,
 * `ORDER_UP_URL`, `ORDER_UP_BOARD_URL`), consulting `order-up-server`'s
 * `/api/v1/summary` (fail-open) for missing fields and `fleetEnabled`.
 * Never falls back to another host's hardcoded domain.
 */
export async function readHostInfo(
  env: NodeJS.ProcessEnv = process.env,
  options: { consultServer?: boolean } = {},
): Promise<HostInfo> {
  let alias = resolveHostAlias(env);
  let boardUrl = resolveBoardUrl(env);
  let webUrl = normalizeWebRootUrl(env.ORDER_UP_URL ?? env.ORDERUP_URL) ?? orderUpWebUrl(boardUrl);
  let fleetEnabled = false;

  if (options.consultServer !== false) {
    const server = await readServerHostFields(env);
    if (alias === null && server.hostAlias !== null) {
      alias = server.hostAlias;
    }
    if (webUrl === null && server.publicUrl !== null) {
      webUrl = server.publicUrl;
    }
    fleetEnabled = server.fleetEnabled;
  }

  if (boardUrl === null && webUrl !== null) {
    boardUrl = `${webUrl}builder/`;
  }

  const embeddedInGhostKitchen = resolveEmbeddedInGhostKitchen(env);

  return hostInfoSchema.parse({
    alias, webUrl, boardUrl, fleetEnabled, embeddedInGhostKitchen,
    ...(!embeddedInGhostKitchen && !isHostedChatRepliesEnabled(env) && env.ORDER_UP_PERSONAL_SUBSCRIPTIONS?.trim()
      ? { personalAssistant: true } : {}),
  });
}

export async function hostInfoHandler(): Promise<HostInfo> {
  const [info, serverId] = await Promise.all([readHostInfo(), readLocalServerId()]);
  return serverId ? { ...info, serverId } : info;
}
