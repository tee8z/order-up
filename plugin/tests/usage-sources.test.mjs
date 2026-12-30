import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  classifyMapleExecFailure,
  createMapleUsageSource,
  formatMapleReport,
} = await import("../server/usage/maple.ts");
const {
  createOpenRouterUsageSource,
  formatOpenRouterReport,
} = await import("../server/usage/openrouter.ts");
const {
  LEGACY_MAPLE_PLUGIN_MANIFEST,
  LEGACY_OPENROUTER_PLUGIN_MANIFEST,
  registerBundledUsageSources,
} = await import("../server/usage/index.ts");
const { parseRetryAfterMs } = await import("../server/usage/shared.ts");

function jsonResponse(status, body, headers = {}) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...headers },
  });
}

test("Maple usage source stays discoverable when signed out, guards account swaps, and honors 429 backoff", async () => {
  // 1. Host without paseo-maple returns [] without noise.
  const absent = createMapleUsageSource({
    isInstalled: async () => false,
    probeUsage: async () => {
      throw new Error("should not probe when uninstalled");
    },
  });
  assert.deepEqual(await absent.discover({ kind: "global" }), []);

  // 2. Installed but signed out -> remains discoverable and returns schema-valid unavailable problem.
  let probeCalls = 0;
  let mode = "signed_out";
  let currentNow = Date.parse("2026-12-29T23:00:00Z");

  const maple = createMapleUsageSource({
    isInstalled: async () => true,
    now: () => currentNow,
    probeUsage: async () => {
      probeCalls += 1;
      if (mode === "signed_out") return { kind: "not_signed_in" };
      if (mode === "rate_limited") return { kind: "rate_limited" };
      if (mode === "account_a") {
        return {
          kind: "ok",
          usage: {
            account: { id: "acct_a", email: "user@example.com" },
            plan: { name: "Max", is_subscribed: true, subscription_status: "active" },
            observed_at: "2026-12-29T23:00:00Z",
            windows: [
              { id: "monthly", label: "Monthly credits", short_label: "mo", used_pct: 12.5, remaining_pct: 87.5, resets_at: "2027-01-29T00:00:00Z" },
            ],
            balances: [
              { id: "plan_credits", label: "Plan credits", used: 25000, remaining: 175000, limit: 200000, unit: "credits", resets_at: "2027-01-29T00:00:00Z" },
            ],
            chats_remaining: 42,
          },
        };
      }
      return {
        kind: "ok",
        usage: {
          account: { id: "acct_b", email: "other@example.com" },
          plan: { name: "Pro", is_subscribed: true },
          observed_at: "2026-12-29T23:01:00Z",
          windows: [],
          balances: [],
        },
      };
    },
  });

  const signedOutDiscovered = await maple.discover({ kind: "global" });
  assert.equal(signedOutDiscovered.length, 1);
  assert.equal(signedOutDiscovered[0].key, "signed-out");
  assert.equal(signedOutDiscovered[0].provider, "maple");

  // Session scope only matches maple sessions.
  assert.deepEqual(await maple.discover({ kind: "session", provider: "codex" }), []);
  assert.equal((await maple.discover({ kind: "session", provider: "maple" })).length, 1);

  const signedOutReport = await maple.fetch(signedOutDiscovered[0].input);
  assert.equal(signedOutReport.status, "unavailable");
  assert.equal(signedOutReport.problem.kind, "no_quota");
  assert.match(signedOutReport.problem.detail, /not signed in/i);

  // 3. Signed in -> discovers real account and fetches credits cleanly.
  mode = "account_a";
  const activeDiscovered = await maple.discover({ kind: "global" });
  assert.equal(activeDiscovered.length, 1);
  assert.equal(activeDiscovered[0].key, "acct_a");
  const activeReport = await maple.fetch(activeDiscovered[0].input);
  assert.equal(activeReport.status, "available");
  assert.equal(activeReport.planLabel, "Max");
  assert.equal(activeReport.balances?.[0]?.remaining, 175000);
  assert.equal(activeReport.balances?.[0]?.unit, "credits");

  // 4. Account swap guard rejects stale account identity without showing acct_b credits under acct_a.
  mode = "account_b";
  const swapped = await maple.fetch({ accountId: "acct_a" });
  assert.equal(swapped.status, "unavailable");
  assert.equal(swapped.problem.kind, "no_quota");
  assert.match(swapped.problem.detail, /account changed/i);

  // 5. Rate limit caches retryAt and avoids hammering Maple before backoff expires.
  mode = "rate_limited";
  const beforeCalls = probeCalls;
  const limited = await maple.fetch({ accountId: "acct_a" });
  assert.equal(limited.status, "error");
  assert.ok(limited.retryAt);
  assert.equal(probeCalls, beforeCalls + 1);

  const cachedLimited = await maple.fetch({ accountId: "acct_a" });
  assert.equal(cachedLimited.status, "error");
  assert.equal(cachedLimited.retryAt, limited.retryAt);
  assert.equal(probeCalls, beforeCalls + 1, "must not re-probe during active retryAt window");

  // 6. Failure classification handles 401/403/429/not-signed-in without echoing stderr.
  assert.deepEqual(classifyMapleExecFailure("HTTP 401 unauthorized token=secret", ""), { kind: "rejected", status: 401 });
  assert.deepEqual(classifyMapleExecFailure("429 Too Many Requests", ""), { kind: "rate_limited" });
  assert.deepEqual(classifyMapleExecFailure("not logged in", ""), { kind: "not_signed_in" });
  assert.equal(formatMapleReport({ account: { id: "a" }, plan: { is_subscribed: false } }).planLabel, "Free");
});

test("OpenRouter usage source picks tightest window, stays discoverable without key, and isolates 429 per rotated key", async () => {
  let currentKey = null;
  let nowMs = Date.parse("2026-12-29T23:00:00Z");
  let fetchCalls = 0;
  let statusToReturn = 200;
  let retryAfter = "600";

  const source = createOpenRouterUsageSource({
    isConfigured: async () => true,
    readKey: async () => currentKey,
    now: () => nowMs,
    fetchApi: async (url) => {
      fetchCalls += 1;
      const u = String(url);
      if (statusToReturn !== 200) {
        return jsonResponse(statusToReturn, { error: "upstream private details" }, statusToReturn === 429 ? { "retry-after": retryAfter } : {});
      }
      if (u.endsWith("/key")) {
        return jsonResponse(200, {
          data: {
            limit: 100,
            limit_remaining: 95,
            limit_reset: "monthly",
            usage: 5,
            usage_daily: 1,
            usage_weekly: 3,
            usage_monthly: 5,
          },
        });
      }
      return jsonResponse(200, {
        data: { total_credits: 200, total_usage: 182 },
      });
    },
  });

  // 1. Configured host without a stored key still stays discoverable and reports unavailable.
  const discovered = await source.discover({ kind: "global" });
  assert.equal(discovered.length, 1);
  assert.equal(discovered[0].key, "paseo");
  const missingKeyReport = await source.fetch({ meter: "key" });
  assert.equal(missingKeyReport.status, "unavailable");
  assert.equal(missingKeyReport.problem.kind, "no_quota");

  // 2. Active key + credits: account credits (91% used) wins summary over key limit (5% used).
  currentKey = "openrouter_fixture_key_alpha_001";
  const okReport = await source.fetch({ meter: "key" });
  assert.equal(okReport.status, "available");
  const creditsWin = okReport.windows.find((w) => w.id === "credits");
  const monthlyWin = okReport.windows.find((w) => w.id === "monthly");
  assert.equal(creditsWin?.summary, true);
  assert.equal(creditsWin?.tone, "danger");
  assert.equal(monthlyWin?.summary, false);

  // 3. HTTP 401 returns schema-valid rejected problem without echoing body.
  statusToReturn = 401;
  const rejected = await source.fetch({ meter: "key" });
  assert.equal(rejected.status, "unavailable");
  assert.equal(rejected.problem.kind, "rejected");
  assert.equal(rejected.problem.status, 401);

  // 4. HTTP 429 caches retryAt (600s) and skips network on repeat fetch, but key rotation clears backoff.
  statusToReturn = 429;
  const before429 = fetchCalls;
  const rateLimited = await source.fetch({ meter: "key" });
  assert.equal(rateLimited.status, "error");
  assert.equal(rateLimited.retryAt, new Date(nowMs + 600_000).toISOString());
  assert.ok(fetchCalls > before429);

  const after429 = fetchCalls;
  const cached429 = await source.fetch({ meter: "key" });
  assert.equal(cached429.retryAt, rateLimited.retryAt);
  assert.equal(fetchCalls, after429, "must not re-fetch during active 429 window");

  // Rotating to a new key bypasses old key's 429 backoff cleanly.
  currentKey = "openrouter_fixture_key_beta_002";
  statusToReturn = 200;
  const rotatedOk = await source.fetch({ meter: "key" });
  assert.equal(rotatedOk.status, "available");

  // Retry-After clamps into [5m, 24h].
  assert.equal(parseRetryAfterMs("10", nowMs), 300_000);
  assert.equal(parseRetryAfterMs("9999999", nowMs), 86_400_000);
  assert.equal(
    formatOpenRouterReport(
      { limit: null, limit_remaining: null, limit_reset: null, usage: 0, usage_daily: 0, usage_weekly: 0, usage_monthly: 0 },
      null,
      new Date(nowMs),
    ).planLabel,
    "No key limit",
  );
});

test("registerBundledUsageSources avoids legacy standalone collisions and respects overrides", () => {
  // Older Paseo without registerUsageSource is a safe no-op.
  assert.deepEqual(registerBundledUsageSources({}).registered, []);

  // When both legacy /etc/paseo-plugins manifests exist, skips both by default.
  const seen1 = [];
  const res1 = registerBundledUsageSources(
    { registerUsageSource: (s) => seen1.push(s.id) },
    {
      env: {},
      fileExists: (p) => p === LEGACY_MAPLE_PLUGIN_MANIFEST || p === LEGACY_OPENROUTER_PLUGIN_MANIFEST,
    },
  );
  assert.deepEqual(res1.registered, []);
  assert.deepEqual(seen1, []);

  // When legacy manifests are absent (fresh host or post-cutover), registers both automatically.
  const seen2 = [];
  const res2 = registerBundledUsageSources(
    { registerUsageSource: (s) => seen2.push(s.id) },
    { env: {}, fileExists: () => false },
  );
  assert.deepEqual(res2.registered, ["maple", "openrouter-key"]);
  assert.deepEqual(seen2, ["maple", "openrouter-key"]);

  // ORDER_UP_BUNDLED_USAGE=1 forces registration; =0 disables both.
  const seen3 = [];
  registerBundledUsageSources(
    { registerUsageSource: (s) => seen3.push(s.id) },
    { env: { ORDER_UP_BUNDLED_USAGE: "1" }, fileExists: () => true },
  );
  assert.deepEqual(seen3, ["maple", "openrouter-key"]);

  const seen4 = [];
  registerBundledUsageSources(
    { registerUsageSource: (s) => seen4.push(s.id) },
    { env: { ORDER_UP_BUNDLED_USAGE: "0" }, fileExists: () => false },
  );
  assert.deepEqual(seen4, []);
});
