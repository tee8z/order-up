import type { PluginSubscriptionContext } from "@getpaseo/plugin/server";
import {
  FLEET_TODAY_HOURS,
  fleetAnalyticsSchema,
  fleetDeliveryQuerySchema,
  fleetDeliverySchema,
  fleetSnapshotSchema,
  type FleetAnalytics,
  type FleetAnalyticsWindow,
  type FleetDelivery,
  type FleetDeliveryQuery,
  type FleetSnapshot,
} from "../shared/fleet";
import {
  extractErrorMessage,
  orderUpGet,
  resolveServerApi,
} from "./order-up-http";

const FLEET_FETCH_TIMEOUT_MS = 10_000;
const FLEET_SSE_CONNECT_TIMEOUT_MS = 5_000;
// Fleet sends a keepalive every 15 seconds even when no runs change.
const FLEET_SSE_IDLE_TIMEOUT_MS = 35_000;
const FLEET_SSE_RETRY_MS = 2_000;
const FLEET_FALLBACK_POLL_MS = 5_000;
const MAX_SSE_BUFFER_CHARS = 512 * 1024;

function unreachableSnapshot(errorMessage: string): FleetSnapshot {
  return fleetSnapshotSchema.parse({
    reachable: false,
    errorMessage,
    digest: null,
    land_queue: [],
    test_health: null,
    replicas: [],
  });
}

function unreachableAnalytics(
  window: FleetAnalyticsWindow,
  errorMessage: string,
): FleetAnalytics {
  return fleetAnalyticsSchema.parse({
    reachable: false,
    errorMessage,
    window,
  });
}

export function parseFleetSnapshotJson(raw: string): FleetSnapshot {
  const parsed: unknown = JSON.parse(raw);
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error("Unexpected Fleet snapshot payload.");
  }
  return fleetSnapshotSchema.parse({
    ...(parsed as Record<string, unknown>),
    reachable: true,
    polling: false,
    errorMessage: null,
  });
}

export function parseFleetAnalyticsJson(
  raw: string,
  fallbackWindow: FleetAnalyticsWindow = "24h",
): FleetAnalytics {
  const parsed: unknown = JSON.parse(raw);
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error("Unexpected Fleet analytics payload.");
  }
  const obj = parsed as Record<string, unknown>;
  return fleetAnalyticsSchema.parse({
    window: fallbackWindow,
    ...obj,
    reachable: true,
    errorMessage: null,
  });
}

export async function readFleetDigest(
  input: { hours?: number } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<FleetSnapshot> {
  try {
    const qs = input.hours ? `?hours=${encodeURIComponent(String(input.hours))}` : "";
    const reply = await orderUpGet(`/api/v1/fleet/digest${qs}`, {
      timeoutMs: FLEET_FETCH_TIMEOUT_MS,
      env,
    });
    if (reply.status !== 200) {
      return unreachableSnapshot(
        extractErrorMessage(reply.body, `Fleet digest failed (HTTP ${reply.status}).`),
      );
    }
    return { ...parseFleetSnapshotJson(reply.body), polling: true };
  } catch (err) {
    return unreachableSnapshot(err instanceof Error ? err.message : "Fleet digest unavailable.");
  }
}

export async function readFleetDelivery(
  input: FleetDeliveryQuery,
  env: NodeJS.ProcessEnv = process.env,
): Promise<FleetDelivery> {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(fleetDeliveryQuerySchema.parse(input))) {
    if (value !== undefined) params.set(key, String(value));
  }
  const reply = await orderUpGet(`/api/v1/fleet/delivery?${params}`, {
    timeoutMs: FLEET_FETCH_TIMEOUT_MS,
    env,
  });
  if (reply.status !== 200) {
    throw new Error(`Fleet delivery failed (HTTP ${reply.status}).`);
  }
  try {
    return fleetDeliverySchema.parse(JSON.parse(reply.body));
  } catch {
    throw new Error("Unexpected Fleet delivery payload.");
  }
}

async function readFleetAnalyticsEndpoint(
  path: "/api/v1/fleet/analytics" | "/api/v1/fleet/evals",
  input: { window?: FleetAnalyticsWindow; repo?: string; dev?: string } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<FleetAnalytics> {
  const window: FleetAnalyticsWindow = input.window ?? "24h";
  try {
    const params = new URLSearchParams();
    params.set("window", window);
    if (input.repo?.trim()) params.set("repo", input.repo.trim());
    if (input.dev?.trim()) params.set("dev", input.dev.trim());
    const reply = await orderUpGet(`${path}?${params.toString()}`, {
      timeoutMs: FLEET_FETCH_TIMEOUT_MS,
      env,
    });
    if (reply.status !== 200) {
      return unreachableAnalytics(
        window,
        extractErrorMessage(reply.body, `Fleet analytics failed (HTTP ${reply.status}).`),
      );
    }
    return parseFleetAnalyticsJson(reply.body, window);
  } catch (err) {
    return unreachableAnalytics(
      window,
      err instanceof Error ? err.message : "Fleet analytics unavailable.",
    );
  }
}

export async function readFleetAnalytics(
  input: { window?: FleetAnalyticsWindow; repo?: string; dev?: string } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<FleetAnalytics> {
  return readFleetAnalyticsEndpoint("/api/v1/fleet/analytics", input, env);
}

export async function readFleetEvals(
  input: { window?: FleetAnalyticsWindow; repo?: string; dev?: string } = {},
  env: NodeJS.ProcessEnv = process.env,
): Promise<FleetAnalytics> {
  return readFleetAnalyticsEndpoint("/api/v1/fleet/evals", input, env);
}

function waitAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

type FleetSubscriber = Pick<PluginSubscriptionContext<FleetSnapshot>, "push" | "signal">;

function startFleetStream(
  ctx: FleetSubscriber,
  env: NodeJS.ProcessEnv = process.env,
): void {
  const { signal } = ctx;
  let lastSerialized = "";

  async function pushIfChanged(snapshot: FleetSnapshot): Promise<void> {
    if (signal.aborted) return;
    const serialized = JSON.stringify(snapshot);
    if (serialized === lastSerialized) return;
    lastSerialized = serialized;
    await ctx.push(snapshot);
  }

  async function pushFromHttp(): Promise<void> {
    const next = await readFleetDigest({ hours: FLEET_TODAY_HOURS }, env);
    await pushIfChanged(next);
  }

  async function consumeSse(streamUrl: string): Promise<"connected" | "not_found" | "denied" | "error"> {
    let receivedSnapshot = false;
    const reqController = new AbortController();
    const onAbort = () => reqController.abort();
    signal.addEventListener("abort", onAbort, { once: true });
    // Headers alone do not prove the stream can deliver its initial snapshot.
    let deadline = setTimeout(onAbort, FLEET_SSE_CONNECT_TIMEOUT_MS);
    try {
      const response = await fetch(streamUrl, {
        method: "GET",
        headers: { accept: "text/event-stream" },
        redirect: "error",
        signal: reqController.signal,
      });
      if (response.status === 404) {
        await response.body?.cancel().catch(() => {});
        return "not_found";
      }
      if (!response.ok || !response.body) {
        await response.body?.cancel().catch(() => {});
        return response.status === 401 || response.status === 403 ? "denied" : "error";
      }
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      try {
        while (!signal.aborted) {
          const { done, value } = await reader.read();
          if (done) break;
          buffer = (buffer + decoder.decode(value, { stream: true })).replace(/\r\n/g, "\n");
          if (buffer.length > MAX_SSE_BUFFER_CHARS) {
            // The bounded HTTP reader can accept larger fleet snapshots.
            return "error";
          }
          let sepIdx = buffer.indexOf("\n\n");
          while (sepIdx !== -1) {
            const frame = buffer.slice(0, sepIdx);
            buffer = buffer.slice(sepIdx + 2);
            const dataLines: string[] = [];
            for (const line of frame.split("\n")) {
              if (line.startsWith("data:")) {
                dataLines.push(line.slice(5).trimStart());
              }
            }
            if (dataLines.length > 0) {
              try {
                const snap = parseFleetSnapshotJson(dataLines.join("\n"));
                receivedSnapshot = true;
                await pushIfChanged(snap);
              } catch {
                return "error";
              }
            }
            if (receivedSnapshot) {
              clearTimeout(deadline);
              deadline = setTimeout(onAbort, FLEET_SSE_IDLE_TIMEOUT_MS);
            }
            sepIdx = buffer.indexOf("\n\n");
          }
        }
      } finally {
        reqController.abort();
        await reader.cancel().catch(() => {});
        reader.releaseLock();
      }
      return receivedSnapshot ? "connected" : "error";
    } catch {
      return "error";
    } finally {
      clearTimeout(deadline);
      reqController.abort();
      signal.removeEventListener("abort", onAbort);
      // A clean EOF can mean access was revoked. Invalidate the hub replay
      // and mounted clients before reconnecting or trying the HTTP fallback.
      if (receivedSnapshot) await pushIfChanged(unreachableSnapshot("Fleet stream disconnected."));
    }
  }

  void (async () => {
    try {
      const base = resolveServerApi(env);
      const streamUrl = `${base}/api/v1/fleet/stream?hours=${FLEET_TODAY_HOURS}`;
      while (!signal.aborted) {
        const status = await consumeSse(streamUrl);
        if (signal.aborted) break;
        if (status === "not_found") {
          await pushIfChanged(unreachableSnapshot("Fleet is not configured on this host."));
          return;
        }
        if (status === "denied") {
          await pushIfChanged(unreachableSnapshot("Fleet access denied."));
          await waitAbortable(FLEET_FALLBACK_POLL_MS, signal);
          continue;
        }
        if (status === "connected") {
          await waitAbortable(FLEET_SSE_RETRY_MS, signal);
          continue;
        }
        await pushFromHttp();
        await waitAbortable(FLEET_FALLBACK_POLL_MS, signal);
      }
    } catch {
      await pushIfChanged(unreachableSnapshot("Fleet connection unavailable."));
    }
  })();
}

/**
 * Multiplexes Paseo client Fleet SSE subscriptions onto a single loopback
 * `/api/v1/fleet/stream` connection on the plugin host.
 */
export function createFleetStreamHub(env: NodeJS.ProcessEnv = process.env) {
  const subscribers = new Set<FleetSubscriber>();
  let latest: FleetSnapshot | null = null;
  let upstream: AbortController | null = null;

  function ensureUpstream(): void {
    if (upstream) return;
    const controller = new AbortController();
    upstream = controller;
    startFleetStream(
      {
        signal: controller.signal,
        async push(next: FleetSnapshot) {
          latest = next;
          const targets = [...subscribers];
          await Promise.allSettled(
            targets.map((sub) => (sub.signal.aborted ? Promise.resolve() : sub.push(next))),
          );
        },
      },
      env,
    );
  }

  function stopIfIdle(): void {
    if (subscribers.size > 0 || !upstream) return;
    upstream.abort();
    upstream = null;
    latest = null;
  }

  return {
    subscribe(ctx: FleetSubscriber): void {
      if (ctx.signal.aborted) return;
      subscribers.add(ctx);
      ctx.signal.addEventListener(
        "abort",
        () => {
          subscribers.delete(ctx);
          stopIfIdle();
        },
        { once: true },
      );
      if (latest) {
        void Promise.resolve(ctx.push(latest)).catch(() => {});
      }
      ensureUpstream();
    },
    subscriberCount(): number {
      return subscribers.size;
    },
  };
}

let defaultFleetHub: ReturnType<typeof createFleetStreamHub> | null = null;

export async function fleetDigestHandler(input: { hours?: number }): Promise<FleetSnapshot> {
  return readFleetDigest(input);
}

export async function fleetDeliveryHandler(input: FleetDeliveryQuery): Promise<FleetDelivery> {
  return readFleetDelivery(input);
}

export async function fleetAnalyticsHandler(input: {
  window?: FleetAnalyticsWindow;
  repo?: string;
  dev?: string;
}): Promise<FleetAnalytics> {
  return readFleetAnalytics(input);
}

export function fleetStreamHandler(
  _input: Record<string, never>,
  ctx: PluginSubscriptionContext<FleetSnapshot>,
): void {
  if (!defaultFleetHub) {
    defaultFleetHub = createFleetStreamHub(process.env);
  }
  defaultFleetHub.subscribe(ctx);
}
