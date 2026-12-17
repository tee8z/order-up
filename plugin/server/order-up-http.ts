// Loopback-only HTTP client for talking to `order-up-server` (default http://127.0.0.1:8741).
// Enforces the same SSRF guard, redirect refusal, timeout, and bounded body cap as builder-board.ts.

export const DEFAULT_SERVER_API = "http://127.0.0.1:8741";
export const MAX_RESPONSE_BYTES = 4 * 1024 * 1024;
export const LOCAL_API_HEADER = "x-order-up-local";
export const LOCAL_API_TOKEN_HEADER = "x-order-up-token";

function isLoopbackHost(hostname: string): boolean {
  return hostname === "127.0.0.1" || hostname === "localhost" || hostname === "[::1]";
}

export function resolveServerApi(env: NodeJS.ProcessEnv = process.env): string {
  const raw =
    env.ORDER_UP_SERVER_API?.trim() ||
    env.ORDERUP_SERVER_API?.trim() ||
    DEFAULT_SERVER_API;
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error("Invalid ORDER_UP_SERVER_API URL.");
  }
  if (
    parsed.protocol !== "http:" ||
    !isLoopbackHost(parsed.hostname) ||
    parsed.username ||
    parsed.password
  ) {
    throw new Error("ORDER_UP_SERVER_API must be a credential-free loopback http:// URL.");
  }
  return parsed.origin + parsed.pathname.replace(/\/+$/, "");
}

export function isExplicitServerApi(env: NodeJS.ProcessEnv = process.env): boolean {
  return Boolean(
    env.ORDER_UP_SERVER_API?.trim() ||
      env.ORDERUP_SERVER_API?.trim(),
  );
}

async function readBoundedText(response: Response, maxBytes: number): Promise<string> {
  const contentLength = response.headers.get("content-length");
  if (contentLength !== null) {
    const length = Number(contentLength);
    if (Number.isFinite(length) && length > maxBytes) {
      await response.body?.cancel().catch(() => {});
      throw new Error("order up server response exceeded size limit.");
    }
  }
  if (!response.body) return "";
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => {});
        throw new Error("order up server response exceeded size limit.");
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  return Buffer.concat(chunks, total).toString("utf8");
}

export type HttpReply = {
  status: number;
  body: string;
};

function localHeaders(env: NodeJS.ProcessEnv): Record<string, string> {
  const headers: Record<string, string> = {
    accept: "application/json",
    [LOCAL_API_HEADER]: "1",
  };
  const token =
    env.ORDER_UP_API_TOKEN?.trim() ||
    env.ORDERUP_API_TOKEN?.trim();
  if (token) {
    headers[LOCAL_API_TOKEN_HEADER] = token;
  }
  return headers;
}

export async function orderUpGet(
  path: string,
  options: { timeoutMs?: number; maxBytes?: number; env?: NodeJS.ProcessEnv } = {},
): Promise<HttpReply> {
  const env = options.env ?? process.env;
  const base = resolveServerApi(env);
  const timeoutMs = options.timeoutMs ?? 10_000;
  const maxBytes = options.maxBytes ?? MAX_RESPONSE_BYTES;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(`${base}${path}`, {
      method: "GET",
      // Preflight checks the launch credentials but cannot reserve a slot.
      headers: path === "/api/v1/evals/preflight" ? localHeaders(env) : { accept: "application/json" },
      redirect: "error",
      signal: controller.signal,
    });
    const body = await readBoundedText(response, maxBytes);
    return { status: response.status, body };
  } finally {
    clearTimeout(timer);
  }
}

export async function orderUpPost(
  path: string,
  payload: unknown,
  options: { timeoutMs?: number; maxBytes?: number; env?: NodeJS.ProcessEnv } = {},
): Promise<HttpReply> {
  const env = options.env ?? process.env;
  const base = resolveServerApi(env);
  const timeoutMs = options.timeoutMs ?? 30_000;
  const maxBytes = options.maxBytes ?? MAX_RESPONSE_BYTES;
  const headers = { ...localHeaders(env), "content-type": "application/json" };
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(`${base}${path}`, {
      method: "POST",
      headers,
      body: JSON.stringify(payload),
      redirect: "error",
      signal: controller.signal,
    });
    const body = await readBoundedText(response, maxBytes);
    return { status: response.status, body };
  } finally {
    clearTimeout(timer);
  }
}

export const orderupGet = orderUpGet;
export const orderupPost = orderUpPost;

export function extractErrorMessage(body: string, fallback: string): string {
  try {
    const parsed = JSON.parse(body) as { error?: unknown };
    if (typeof parsed.error === "string" && parsed.error.trim()) {
      return parsed.error.trim();
    }
  } catch {
    // non-JSON error body
  }
  const trimmed = body.trim();
  return trimmed ? trimmed.slice(0, 500) : fallback;
}
