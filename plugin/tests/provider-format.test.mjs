import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  bareProviderName,
  billingScopeLabel,
  cleanActiveSessionTitle,
  connectionAuthBadge,
  connectionUsageSummary,
  connectionVerificationBadge,
  formatProviderModel,
  formatUsageBalance,
  independenceLabel,
  isGeminiProvider,
  normalizedProviderDisplayName,
  providerDisplayName,
  providerFamilyLabel,
  providerHeaderFamilyLabel,
  interactiveProviderStatus,
  providerLiveStatusSpec,
  providerModelSummary,
  providerOnboardingPlan,
} = await import("../client/provider-format.ts");

test("providerDisplayName prefers explicit label and formats bare/isolated names", () => {
  assert.equal(bareProviderName("kitchen-antigravity"), "antigravity");
  assert.equal(providerDisplayName("kitchen-antigravity", "order up Antigravity"), "order up Antigravity");
  assert.equal(providerDisplayName("kitchen-antigravity"), "Antigravity");
  assert.equal(providerDisplayName("kitchen-claude"), "Claude");
  assert.equal(providerDisplayName("kitchen-codex"), "Codex");
  assert.equal(providerDisplayName("kitchen-openrouter"), "OpenRouter");
  assert.equal(providerDisplayName("kitchen-gemini"), "Gemini");
});

test("isGeminiProvider and providerFamilyLabel surface Google Gemini clearly", () => {
  assert.equal(isGeminiProvider("kitchen-antigravity", "antigravity", "google", ["gemini-4-neon"]), true);
  assert.equal(isGeminiProvider("kitchen-gemini", "gemini", "google", ["gemini-2.5-pro"]), true);
  assert.equal(isGeminiProvider("kitchen-claude", "claude", "anthropic", ["claude-opus-5"]), false);

  assert.equal(providerFamilyLabel("google", "antigravity", ["gemini-4-neon"]), "Google · Gemini");
  assert.equal(providerFamilyLabel("google", "gemini", ["gemini-2.5-pro"]), "Google · Gemini");
  assert.equal(providerFamilyLabel("anthropic", "claude"), "Anthropic");
  assert.equal(providerFamilyLabel("openai", "codex"), "OpenAI");
  assert.equal(providerFamilyLabel("moonshotai", "opencode"), "Moonshot AI");
  assert.equal(providerFamilyLabel("x-ai", "grok"), "xAI");
  assert.equal(providerFamilyLabel("xai", "grok"), "xAI");
  assert.equal(providerDisplayName("kitchen-grok"), "Grok");

  const grokCookPlan = providerOnboardingPlan({
    providerSlug: "kitchen-grok",
    hostMode: "local_builder",
    uses: ["autonomous_coding"],
  });
  assert.equal(grokCookPlan.targetProviderId, "kitchen-grok");
  assert.equal(grokCookPlan.mechanism, "device_code");
  assert.equal(grokCookPlan.desktopCommand, "order-up-cook-login grok");
  assert.equal(grokCookPlan.allowVerifyAfterSave, true);

  const grokInteractivePlan = providerOnboardingPlan({
    providerSlug: "grok",
    hostMode: "local_builder",
    uses: ["interactive_sessions", "usage_reporting"],
  });
  assert.equal(grokInteractivePlan.targetProviderId, "grok");
  assert.equal(grokInteractivePlan.mechanism, "device_code");
  assert.equal(grokInteractivePlan.desktopCommand, "paseo-grok-login");
  assert.equal(grokInteractivePlan.allowVerifyAfterSave, false);
});

test("formatProviderModel preserves both provider and model without redundancy", () => {
  assert.equal(formatProviderModel("antigravity", "gemini-4-neon"), "Antigravity · gemini-4-neon");
  assert.equal(formatProviderModel("kitchen-antigravity", "claude-opus-5-5"), "Antigravity · claude-opus-5-5");
  assert.equal(formatProviderModel("kitchen-claude", "claude-opus-5"), "Claude · claude-opus-5");
  assert.equal(
    formatProviderModel("kitchen-openrouter", "openrouter/kimi-k3-fireworks-us"),
    "OpenRouter · kimi-k3-fireworks-us",
  );
  assert.equal(formatProviderModel("gemini", "gemini"), "Gemini");
  assert.equal(formatProviderModel("codex", null), "Codex");
  assert.equal(formatProviderModel(null, "gemini-4-neon"), "gemini-4-neon");
  assert.equal(formatProviderModel(null, null), null);
});

test("providerLiveStatusSpec and independenceLabel classify live builder states", () => {
  assert.deepEqual(providerLiveStatusSpec("available", true), {
    label: "● Ready on builder",
    tone: "success",
  });
  assert.deepEqual(providerLiveStatusSpec("unavailable", true), {
    label: "○ Unavailable on builder",
    tone: "warning",
  });
  assert.deepEqual(providerLiveStatusSpec("error", true), {
    label: "! Error on builder",
    tone: "danger",
  });
  assert.deepEqual(providerLiveStatusSpec("available", false), {
    label: "Not enrolled",
    tone: "muted",
  });
  assert.equal(independenceLabel("other-provider"), "independent family");
  assert.equal(independenceLabel("other-model"), "different model");
  assert.equal(independenceLabel("fresh-session"), "fresh session");
});

const genericHint = "Provider reported status=error in Paseo; inspect `paseo provider ls` or credentials.";

test("inactive interactive providers with no diagnostic are muted", () => {
  for (const error_detail of [null, " ", genericHint]) {
    assert.deepEqual(interactiveProviderStatus({ status: "error", error_detail }, false), {
      label: "○ Unavailable",
      tone: "muted",
    });
  }
  assert.deepEqual(interactiveProviderStatus({ status: "error", error_detail: "Not configured" }, false), {
    label: "○ Not set up",
    tone: "muted",
  });
});

test("interactive provider diagnostics and active session failures remain visible", () => {
  const failure = { status: "error", error_detail: "Connection timed out" };
  assert.deepEqual(interactiveProviderStatus(failure, false), {
    label: "! Error on builder",
    tone: "danger",
    detail: failure.error_detail,
  });
  for (const error_detail of [genericHint, "Provider not configured."]) {
    assert.deepEqual(interactiveProviderStatus({ status: "error", error_detail }, true), {
      label: "! Error on builder",
      tone: "danger",
      detail: error_detail,
    });
  }
  assert.equal(interactiveProviderStatus({ status: "available" }, false).tone, "success");
});

test("normalizedProviderDisplayName, providerHeaderFamilyLabel, and cleanActiveSessionTitle fix mixed branding and multi-vendor badges", () => {
  assert.equal(normalizedProviderDisplayName("kitchen-claude", "Kitchen Claude"), "Claude");
  assert.equal(normalizedProviderDisplayName("kitchen-openrouter", "order up OpenRouter"), "OpenRouter");
  assert.equal(normalizedProviderDisplayName("muse", "Muse Code"), "Muse Code");

  assert.equal(
    providerHeaderFamilyLabel({
      provider: "kitchen-openrouter",
      family: "moonshotai",
      adapter: "opencode",
      models: ["openrouter/moonshotai/kimi-k2.5", "openrouter/deepseek/deepseek-r1"],
      isCatalog: true,
    }),
    "Multi-vendor",
  );
  assert.equal(
    providerHeaderFamilyLabel({
      provider: "kitchen-claude",
      family: "anthropic",
      adapter: "claude",
      models: ["claude-sonnet-4-6"],
      isCatalog: false,
    }),
    "Anthropic",
  );

  assert.equal(
    cleanActiveSessionTitle(null, "<paseo-system>hello</paseo-system>\n# Fix   the bug", "LAB-144", "abcdef123456"),
    "hello Fix the bug",
  );
  assert.equal(
    cleanActiveSessionTitle("Run eval suite", "raw prompt", "LAB-145", "abcdef123456"),
    "Run eval suite",
  );
});

test("providerModelSummary shows only eligible roles even with a shared model", () => {
  assert.deepEqual(providerModelSummary({ allow_coder: false }, "buzz", "buzz"), ["Review: buzz"]);
  assert.deepEqual(providerModelSummary({ allow_review: false }, "a", "b"), ["Coding: a"]);
  assert.deepEqual(providerModelSummary(undefined, "a", "a"), ["Coding: a"]);
  assert.deepEqual(providerModelSummary(undefined, "a", "b"), ["Coding: a", "Review: b"]);
});

test("Stage 5 onboarding plans, five-dimension badges, and honest usage formatters handle local and Ghost Kitchen modes", () => {
  assert.equal(providerDisplayName("kitchen-maple"), "Maple");
  assert.equal(normalizedProviderDisplayName("kitchen-maple", "Kitchen Maple"), "Maple");
  assert.equal(billingScopeLabel("prepaid_credits"), "Prepaid credits");
  assert.equal(billingScopeLabel("unknown"), "Billing relationship unknown");

  assert.equal(
    formatUsageBalance({ label: "Plan credits", unit: "credits", remaining: 199500, limit: 200000 }),
    "Plan credits: 199,500 / 200,000 credits left",
  );
  assert.equal(
    formatUsageBalance({ label: "Account credits", unit: "usd", remaining: 6.25, limit: 200 }),
    "Account credits: $6.25 / $200.00 left",
  );

  // Saved credential + non-auth failure offers retry, NOT reconnect.
  const proxyFail = connectionVerificationBadge({
    state: "failed",
    credential_saved: true,
    category: "proxy_outage",
    message: "Credential saved; proxy unreachable.",
  });
  assert.equal(proxyFail.label, "Credential saved; verification failed");
  assert.equal(proxyFail.canRetry, true);
  assert.equal(proxyFail.suggestsReconnect, false);

  // Auth expired suggests reconnect.
  const authFail = connectionVerificationBadge({
    state: "failed",
    credential_saved: true,
    category: "auth_expired",
    message: "Credential saved; 401 unauthorized.",
  });
  assert.equal(authFail.canRetry, false);
  assert.equal(authFail.suggestsReconnect, true);

  assert.equal(connectionAuthBadge({ state: "connected", account_label: "Personal", auth_method: "api_key" }).tone, "success");
  assert.equal(connectionAuthBadge({ state: "expired", reason: "token expired" }).label, "Reconnect required");

  // Honest usage states never drop to zero.
  const stale = connectionUsageSummary({
    state: "stale",
    reason: "temporarily unreachable",
    report: {
      billing_scope: "subscription",
      plan_label: "Max",
      balances: [{ label: "Plan credits", unit: "credits", remaining: 199500, limit: 200000 }],
    },
  });
  assert.equal(stale.stale, true);
  assert.equal(stale.scopeLabel, "Subscription");
  assert.match(stale.lines[0], /199,500/);

  const needsAuth = connectionUsageSummary({ state: "needs_authorization", reason: "Sign in" });
  assert.equal(needsAuth.label, "Connect usage");

  // Local Maple usage-only chooses desktop SSH browser flow without API key or inference.
  const mapleUsage = providerOnboardingPlan({
    providerSlug: "maple",
    hostMode: "local_builder",
    uses: ["usage_reporting"],
  });
  assert.equal(mapleUsage.mode, "desktop_cli");
  assert.equal(mapleUsage.mechanism, "browser_callback");
  assert.equal(mapleUsage.allowVerifyAfterSave, false);
  assert.match(mapleUsage.desktopCommand ?? "", /order-up provider connect maple --use usage/);

  // Local Maple coding uses hidden API key flow on isolated kitchen-maple.
  const mapleCoding = providerOnboardingPlan({
    providerSlug: "maple",
    hostMode: "local_builder",
    uses: ["autonomous_coding"],
  });
  assert.equal(mapleCoding.mode, "inline_secret");
  assert.equal(mapleCoding.targetProviderId, "kitchen-maple");
  assert.equal(mapleCoding.allowVerifyAfterSave, true);

  // Grok adapter resolves xAI family even without an explicit family field.
  assert.equal(providerFamilyLabel(null, "grok"), "xAI");
  assert.equal(providerFamilyLabel("xai", "grok"), "xAI");

  // Ghost Kitchen remote mode delegates to Ghost Kitchen Setup.
  const remotePlan = providerOnboardingPlan({
    providerSlug: "codex",
    hostMode: "ghost_kitchen_remote",
    uses: ["autonomous_coding"],
  });
  assert.equal(remotePlan.mode, "ghost_kitchen");
  assert.match(remotePlan.title, /Ghost Kitchen/);
});
