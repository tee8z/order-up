import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  bareProviderName,
  billingScopeLabel,
  canAcceptInlineSecretInput,
  cleanActiveSessionTitle,
  connectDrawerControlState,
  connectionAuthBadge,
  connectionUsageSummary,
  connectionVerificationBadge,
  executeInlineSecretOnboarding,
  formatProviderModel,
  formatUsageBalance,
  independenceLabel,
  inlineSecretWorkflowGuidance,
  isGeminiProvider,
  mergeHostInteractiveProviders,
  normalizedProviderDisplayName,
  providerDisplayName,
  providerFamilyLabel,
  providerHeaderFamilyLabel,
  interactiveProviderStatus,
  providerLiveStatusSpec,
  providerModelSummary,
  providerOnboardingPlan,
  safeVerificationFailureMessage,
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

  // Saved credential + non-auth failure offers retry, NOT reconnect, and projects
  // a fixed trusted-category message instead of echoing raw untrusted failure text.
  const opaqueEcho = "opaqueSyntheticBadgeLeak554433";
  const proxyFail = connectionVerificationBadge({
    state: "failed",
    credential_saved: true,
    category: "proxy_outage",
    message: `raw probe echoed ${opaqueEcho}`,
  });
  assert.equal(proxyFail.label, "Credential saved; verification failed");
  assert.equal(proxyFail.canRetry, true);
  assert.equal(proxyFail.suggestsReconnect, false);
  assert.equal(proxyFail.detail, safeVerificationFailureMessage("proxy_outage", true));
  assert.equal((proxyFail.detail ?? "").includes(opaqueEcho), false);

  // Auth expired suggests reconnect (and works for credential_saved=false too).
  const authFail = connectionVerificationBadge({
    state: "failed",
    credential_saved: false,
    category: "auth_expired",
    message: `raw 401 echoed ${opaqueEcho}`,
  });
  assert.equal(authFail.label, "Verification failed");
  assert.equal(authFail.canRetry, false);
  assert.equal(authFail.suggestsReconnect, true);
  assert.equal(authFail.detail, safeVerificationFailureMessage("auth_expired", false));
  assert.equal((authFail.detail ?? "").includes(opaqueEcho), false);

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

  // Ghost Kitchen remote mode delegates to Ghost Kitchen Setup.
  const remotePlan = providerOnboardingPlan({
    providerSlug: "codex",
    hostMode: "ghost_kitchen_remote",
    uses: ["autonomous_coding"],
  });
  assert.equal(remotePlan.mode, "ghost_kitchen");
  assert.match(remotePlan.title, /Ghost Kitchen/);

  // Persisted operator connections omitted from `prefs.builder_providers` (e.g. a
  // disconnected OpenRouter usage source) MUST still appear in hostInteractiveProviders
  // so UI Reconnect/Disconnect actions remain reachable without duplicating catalog entries.
  const mergedInteractive = mergeHostInteractiveProviders(
    [
      { provider: "codex", label: "Codex", status: "ready", available: true, isolated: false },
      { provider: "kitchen-maple", label: "Kitchen Maple", status: "ready", available: true, isolated: true },
    ],
    [
      { provider_id: "codex", display_name: "Codex", owner: "operator", auth: { state: "connected" } },
      { provider_id: "openrouter", display_name: "OpenRouter", owner: "operator", auth: { state: "missing" } },
      { provider_id: "kitchen-maple", display_name: "Kitchen Maple", owner: "isolated_cook", auth: { state: "missing" } },
    ],
  );
  assert.deepEqual(
    mergedInteractive.map((e) => ({ provider: e.provider, available: e.available })),
    [
      { provider: "codex", available: true },
      { provider: "openrouter", available: false },
    ],
  );

  // Inline secret workflow must fail closed when credential_writer_available is false
  // or unknown/omitted (stale server response), directing operators to local workflows.
  const cookNoWriter = inlineSecretWorkflowGuidance({ targetProviderId: "kitchen-maple" }, false);
  assert.equal(cookNoWriter.kind, "local_workflow_required");
  assert.equal(cookNoWriter.canReconnectFromPaseo, false);
  assert.match(cookNoWriter.command, /order-up-cook-login maple/);
  assert.match(cookNoWriter.command, /order-up provider verify kitchen-maple/);

  const opUnknownWriter = inlineSecretWorkflowGuidance({ targetProviderId: "openrouter" }, undefined);
  assert.equal(opUnknownWriter.kind, "local_workflow_required");
  assert.equal(opUnknownWriter.canReconnectFromPaseo, true);
  assert.equal(opUnknownWriter.command, "order-up provider verify openrouter");

  const withWriter = inlineSecretWorkflowGuidance({ targetProviderId: "kitchen-maple" }, true);
  assert.equal(withWriter.kind, "allow_inline_secret");
});

test("executeInlineSecretOnboarding revalidates writer capability before sending secrets and preserves secret-free retries", async () => {
  const plan = providerOnboardingPlan({
    providerSlug: "maple",
    hostMode: "local_builder",
    uses: ["autonomous_coding"],
  });
  const fixtureSecret = "fixture_secret_must_never_leak_42";

  // Simulate actual order-up-server behavior where `/onboarding/start` returns 200 OK
  // even when no credential writer is configured: client revalidation must block
  // BEFORE calling `startOnboarding` or `submitOnboarding`.
  const blockedScenarios = [
    {
      label: "writer removed after cached true",
      revalidate: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: false,
        health: { controller_live: true },
      }),
      expectInvalidate: false,
    },
    {
      label: "omitted/unknown writer capability",
      revalidate: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        health: { controller_live: true },
      }),
      expectInvalidate: false,
    },
    {
      label: "failed refresh throws",
      revalidate: async () => {
        throw new Error("socket hang up");
      },
      expectInvalidate: true,
    },
    {
      label: "unreachable server snapshot",
      revalidate: async () => ({
        reachable: false,
        errorMessage: "order-up-server offline.",
      }),
      expectInvalidate: false,
    },
    {
      label: "read-only mode",
      revalidate: async () => ({
        reachable: true,
        read_only: true,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: true },
      }),
      expectInvalidate: false,
    },
    {
      label: "controller not live",
      revalidate: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: false },
      }),
      expectInvalidate: false,
    },
    {
      label: "switched to ghost_kitchen_remote",
      revalidate: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "ghost_kitchen_remote",
        credential_writer_available: true,
        health: { controller_live: true },
      }),
      expectInvalidate: false,
    },
  ];

  for (const scenario of blockedScenarios) {
    let startCalls = 0;
    let submitCalls = 0;
    const res = await executeInlineSecretOnboarding({
      plan,
      retryOnly: false,
      secret: fixtureSecret,
      uses: ["autonomous_coding"],
      verifyCoding: true,
      activeSession: null,
      revalidateProviders: scenario.revalidate,
      startOnboarding: async () => {
        startCalls += 1;
        return { ok: true, session: { session_id: "onb_should_not_start", state: "awaiting_user" } };
      },
      submitOnboarding: async () => {
        submitCalls += 1;
        return { ok: true, session: { session_id: "onb_should_not_start", state: "ready" } };
      },
    });
    assert.equal(res.ok, false, `expected blocked result for ${scenario.label}`);
    assert.equal(startCalls, 0, `must not call startOnboarding for ${scenario.label}`);
    assert.equal(submitCalls, 0, `must not call submitOnboarding for ${scenario.label}`);
    assert.equal(res.invalidateProviders, scenario.expectInvalidate, scenario.label);
    assert.match(res.notice ?? "", /no secret was sent/i, scenario.label);
    assert.equal((res.notice ?? "").includes(fixtureSecret), false, scenario.label);
  }

  // Secret-free verification retry (`retryOnly: true`) MUST bypass writer revalidation
  // and submit ONLY `retry_verification: true` with no `api_key`, even when refresh
  // would fail or writer is unavailable.
  let retryRevalidateCalls = 0;
  let retryStartCalls = 0;
  const retryPayloads = [];
  const retryRes = await executeInlineSecretOnboarding({
    plan,
    retryOnly: true,
    secret: fixtureSecret,
    uses: ["autonomous_coding"],
    verifyCoding: true,
    activeSession: {
      session_id: "onb_saved_retry",
      state: "credential_saved_failed_verify",
    },
    revalidateProviders: async () => {
      retryRevalidateCalls += 1;
      throw new Error("should not be called for secret-free retry");
    },
    startOnboarding: async () => {
      retryStartCalls += 1;
      throw new Error("should not start a new session for retry");
    },
    submitOnboarding: async (payload) => {
      retryPayloads.push(payload);
      return { ok: true, session: { session_id: payload.session_id, state: "ready" } };
    },
  });
  assert.equal(retryRes.ok, true);
  assert.equal(retryRevalidateCalls, 0);
  assert.equal(retryStartCalls, 0);
  assert.equal(retryPayloads.length, 1);
  assert.deepEqual(retryPayloads[0], {
    session_id: "onb_saved_retry",
    retry_verification: true,
    verify_coding: false,
  });
  assert.equal("api_key" in retryPayloads[0], false);
  assert.equal(retryRes.notice, "Maple API key connected.");

  // Positive control: live writer capability confirmed -> starts session and submits secret.
  let liveRevalidateCalls = 0;
  let liveStartCalls = 0;
  const liveSubmits = [];
  const liveRes = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: fixtureSecret,
    uses: ["autonomous_coding"],
    verifyCoding: true,
    activeSession: null,
    revalidateProviders: async () => {
      liveRevalidateCalls += 1;
      return {
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: true },
      };
    },
    startOnboarding: async () => {
      liveStartCalls += 1;
      return { ok: true, session: { session_id: "onb_live_1", state: "awaiting_user" } };
    },
    submitOnboarding: async (payload) => {
      liveSubmits.push(payload);
      return { ok: true, session: { session_id: payload.session_id, state: "ready" } };
    },
  });
  assert.equal(liveRes.ok, true);
  assert.equal(liveRevalidateCalls, 1);
  assert.equal(liveStartCalls, 1);
  assert.deepEqual(liveSubmits, [
    {
      session_id: "onb_live_1",
      api_key: fixtureSecret,
      verify_coding: true,
    },
  ]);
  assert.equal(liveRes.notice, "Maple API key connected.");
  assert.equal(liveRes.invalidateProviders, true);

  // Mid-flight cancellation during pending revalidation must never call start or submit,
  // AND must cancel any existing reusable `awaiting_user` session best-effort.
  let cancelledStartCalls = 0;
  let cancelledSubmitCalls = 0;
  const cancelledRevalSessionIds = [];
  let staleFlag = false;
  const cancelledDuringReval = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: fixtureSecret,
    uses: ["autonomous_coding"],
    verifyCoding: true,
    activeSession: {
      session_id: "onb_existing_await_reval",
      state: "awaiting_user",
      provider_id: plan.targetProviderId,
      mechanism: plan.mechanism,
      uses: ["autonomous_coding"],
      expires_at: 2000,
    },
    isCancelled: () => staleFlag,
    revalidateProviders: async () => {
      staleFlag = true; // User closed drawer, unmounted, or switched provider while revalidation was pending.
      return {
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: true },
      };
    },
    startOnboarding: async () => {
      cancelledStartCalls += 1;
      return { ok: true, session: { session_id: "onb_never", state: "awaiting_user" } };
    },
    submitOnboarding: async () => {
      cancelledSubmitCalls += 1;
      return { ok: true, session: { session_id: "onb_never", state: "ready" } };
    },
    cancelOnboarding: async (sid) => {
      cancelledRevalSessionIds.push(sid);
    },
    nowUnixSecs: () => 1000,
  });
  assert.equal(cancelledDuringReval.ok, false);
  assert.equal(cancelledDuringReval.cancelled, true);
  assert.equal(cancelledStartCalls, 0);
  assert.equal(cancelledSubmitCalls, 0);
  assert.deepEqual(cancelledRevalSessionIds, ["onb_existing_await_reval"]);

  // Mid-flight cancellation while `startOnboarding` is pending must cancel the started
  // session best-effort and MUST NOT transmit the secret to `submitOnboarding`.
  let cancelAfterStartSubmitCalls = 0;
  const cancelledAfterStartIds = [];
  let startStaleFlag = false;
  const cancelledDuringStart = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: fixtureSecret,
    uses: ["autonomous_coding"],
    verifyCoding: true,
    activeSession: null,
    isCancelled: () => startStaleFlag,
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: true,
      health: { controller_live: true },
    }),
    startOnboarding: async () => {
      startStaleFlag = true; // Closed/switched while start RPC was in flight.
      return {
        ok: true,
        session: {
          session_id: "onb_started_then_cancelled",
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      };
    },
    submitOnboarding: async () => {
      cancelAfterStartSubmitCalls += 1;
      return { ok: true, session: { session_id: "onb_started_then_cancelled", state: "ready" } };
    },
    cancelOnboarding: async (sid) => {
      cancelledAfterStartIds.push(sid);
    },
    nowUnixSecs: () => 1000,
  });
  assert.equal(cancelledDuringStart.ok, false);
  assert.equal(cancelledDuringStart.cancelled, true);
  assert.equal(cancelAfterStartSubmitCalls, 0);
  assert.deepEqual(cancelledAfterStartIds, ["onb_started_then_cancelled"]);

  // After a successful start followed by a rejected submit, reconcile via `getOnboarding`:
  // only when the server confirms the session is STILL `awaiting_user` (and writer is
  // still live) should the next ordinary save reuse it instead of triggering a 409.
  let reuseStartCalls = 0;
  const reuseSubmits = [];
  const reuseCancelled = [];
  const awaitingReuseSession = {
    session_id: "onb_reuse_1",
    state: "awaiting_user",
    provider_id: plan.targetProviderId,
    mechanism: plan.mechanism,
    uses: ["autonomous_coding"],
    expires_at: 2000,
  };
  const firstFail = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: "bad_secret_1",
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: null,
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: true,
      health: { controller_live: true },
    }),
    startOnboarding: async () => {
      reuseStartCalls += 1;
      return { ok: true, session: awaitingReuseSession };
    },
    getOnboarding: async () => ({ ok: true, session: awaitingReuseSession }),
    submitOnboarding: async (payload) => {
      reuseSubmits.push(payload);
      return { ok: false, errorMessage: "Invalid API key syntax.", session: null };
    },
    cancelOnboarding: async (sid) => {
      reuseCancelled.push(sid);
    },
    nowUnixSecs: () => 1000,
  });
  assert.equal(firstFail.ok, false);
  assert.equal(reuseStartCalls, 1);
  assert.equal(firstFail.session?.session_id, "onb_reuse_1");

  const secondOk = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: "valid_secret_2",
    uses: ["autonomous_coding"],
    verifyCoding: true,
    activeSession: firstFail.session,
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: true,
      health: { controller_live: true },
    }),
    startOnboarding: async () => {
      reuseStartCalls += 1;
      throw new Error("should reuse matching awaiting_user session instead of starting duplicate");
    },
    getOnboarding: async () => ({ ok: true, session: awaitingReuseSession }),
    submitOnboarding: async (payload) => {
      reuseSubmits.push(payload);
      return { ok: true, session: { session_id: payload.session_id, state: "ready" } };
    },
    cancelOnboarding: async (sid) => {
      reuseCancelled.push(sid);
    },
    nowUnixSecs: () => 1050,
  });
  assert.equal(secondOk.ok, true);
  assert.equal(reuseStartCalls, 1);
  assert.deepEqual(reuseCancelled, []);
  assert.equal(reuseSubmits.length, 2);
  assert.equal(reuseSubmits[1].session_id, "onb_reuse_1");
  assert.equal(reuseSubmits[1].api_key, "valid_secret_2");

  // If the server committed terminal `failed` on an unsuccessful submit (e.g.,
  // credential installation error), `getOnboarding` reconciliation MUST clear the
  // stateful UI holder (`null -> awaiting_user -> null`) via `onSessionChange` so
  // the next ordinary save starts a fresh session instead of retaining the stale
  // `awaiting_user` session started mid-attempt.
  let termStartCalls = 0;
  const termCancelled = [];
  let simulatedReactSession = null;
  let simulatedAwaitingRef = null;
  const applySimulatedSession = (next) => {
    simulatedReactSession = next;
    simulatedAwaitingRef = next?.state === "awaiting_user" ? next.session_id : null;
  };
  const observedTransitions = [];
  const terminalFail = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: "fixture_install_fail",
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: simulatedReactSession,
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: true,
      health: { controller_live: true },
    }),
    startOnboarding: async () => {
      termStartCalls += 1;
      return {
        ok: true,
        session: {
          session_id: `onb_term_${termStartCalls}`,
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      };
    },
    getOnboarding: async (sid) => ({
      ok: true,
      session: { session_id: sid, state: "failed" },
    }),
    submitOnboarding: async () => ({
      ok: false,
      errorMessage: "Credential broker failed.",
      session: null,
    }),
    cancelOnboarding: async (sid) => {
      termCancelled.push(sid);
    },
    onSessionChange: (next) => {
      observedTransitions.push(next ? `${next.session_id}:${next.state}` : "null");
      applySimulatedSession(next);
    },
    nowUnixSecs: () => 1000,
  });
  assert.equal(terminalFail.ok, false);
  assert.equal(terminalFail.session, null);
  assert.equal(simulatedReactSession, null);
  assert.equal(simulatedAwaitingRef, null);
  assert.deepEqual(observedTransitions, ["onb_term_1:awaiting_user", "null"]);
  assert.deepEqual(termCancelled, []);

  // Next ordinary save reads the cleared stateful holder and starts a fresh session.
  const afterTerminal = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: "fixture_install_ok",
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: simulatedReactSession,
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: true,
      health: { controller_live: true },
    }),
    startOnboarding: async () => {
      termStartCalls += 1;
      return {
        ok: true,
        session: {
          session_id: `onb_term_${termStartCalls}`,
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      };
    },
    submitOnboarding: async (payload) => ({
      ok: true,
      session: { session_id: payload.session_id, state: "ready" },
    }),
    onSessionChange: applySimulatedSession,
    nowUnixSecs: () => 1010,
  });
  assert.equal(afterTerminal.ok, true);
  assert.equal(termStartCalls, 2);
  assert.equal(afterTerminal.session?.session_id, "onb_term_2");
  assert.equal(simulatedReactSession?.session_id, "onb_term_2");
  assert.equal(simulatedAwaitingRef, null);

  // Rejected (thrown) `submitOnboarding` promises MUST route through the same safe
  // `getOnboarding` reconciliation with a fixed safe error message and zero secret
  // resubmission across terminal, still-awaiting, capability-loss, and secret-free
  // retry outcomes.
  const rawThrownLeak = "socket error leaking fixture_raw_throw_999";
  {
    let throwSubmitCalls = 0;
    let stateSession = null;
    const thrownToTerminal = await executeInlineSecretOnboarding({
      plan,
      retryOnly: false,
      secret: fixtureSecret,
      uses: ["autonomous_coding"],
      verifyCoding: false,
      activeSession: stateSession,
      revalidateProviders: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: true },
      }),
      startOnboarding: async () => ({
        ok: true,
        session: {
          session_id: "onb_throw_term",
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      }),
      submitOnboarding: async () => {
        throwSubmitCalls += 1;
        throw new Error(rawThrownLeak);
      },
      getOnboarding: async (sid) => ({
        ok: true,
        session: { session_id: sid, state: "failed" },
      }),
      onSessionChange: (next) => {
        stateSession = next;
      },
      nowUnixSecs: () => 1000,
    });
    assert.equal(thrownToTerminal.ok, false);
    assert.equal(throwSubmitCalls, 1);
    assert.equal(thrownToTerminal.session, null);
    assert.equal(stateSession, null);
    assert.equal(
      thrownToTerminal.notice,
      "Could not reach order-up-server to save provider credential.",
    );
    assert.equal((thrownToTerminal.notice ?? "").includes("fixture_raw_throw_999"), false);
  }

  {
    let throwSubmitCalls = 0;
    let stateSession = null;
    const thrownStillAwaiting = await executeInlineSecretOnboarding({
      plan,
      retryOnly: false,
      secret: fixtureSecret,
      uses: ["autonomous_coding"],
      verifyCoding: false,
      activeSession: stateSession,
      revalidateProviders: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: true },
      }),
      startOnboarding: async () => ({
        ok: true,
        session: {
          session_id: "onb_throw_await",
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      }),
      submitOnboarding: async () => {
        throwSubmitCalls += 1;
        throw new Error(rawThrownLeak);
      },
      getOnboarding: async (sid) => ({
        ok: true,
        session: {
          session_id: sid,
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      }),
      onSessionChange: (next) => {
        stateSession = next;
      },
      nowUnixSecs: () => 1000,
    });
    assert.equal(thrownStillAwaiting.ok, false);
    assert.equal(throwSubmitCalls, 1);
    assert.equal(thrownStillAwaiting.session?.session_id, "onb_throw_await");
    assert.equal(stateSession?.session_id, "onb_throw_await");
  }

  {
    let throwCapChecks = 0;
    let throwSubmitCalls = 0;
    const throwCapCancelled = [];
    let stateSession = null;
    const thrownCapLoss = await executeInlineSecretOnboarding({
      plan,
      retryOnly: false,
      secret: fixtureSecret,
      uses: ["autonomous_coding"],
      verifyCoding: false,
      activeSession: stateSession,
      revalidateProviders: async () => {
        throwCapChecks += 1;
        return {
          reachable: true,
          read_only: false,
          host_mode: "local_builder",
          credential_writer_available: throwCapChecks === 1,
          health: { controller_live: true },
        };
      },
      startOnboarding: async () => ({
        ok: true,
        session: {
          session_id: "onb_throw_cap_loss",
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      }),
      submitOnboarding: async () => {
        throwSubmitCalls += 1;
        throw new Error(rawThrownLeak);
      },
      getOnboarding: async (sid) => ({
        ok: true,
        session: {
          session_id: sid,
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      }),
      cancelOnboarding: async (sid) => {
        throwCapCancelled.push(sid);
      },
      onSessionChange: (next) => {
        stateSession = next;
      },
      nowUnixSecs: () => 1000,
    });
    assert.equal(thrownCapLoss.ok, false);
    assert.equal(throwSubmitCalls, 1);
    assert.equal(thrownCapLoss.session, null);
    assert.equal(stateSession, null);
    assert.deepEqual(throwCapCancelled, ["onb_throw_cap_loss"]);
  }

  {
    // Secret-free retry rejection preserves saved-credential retry state when server
    // still reports `credential_saved_failed_verify`, uses trusted category guidance
    // (never echoing arbitrary opaque strings from `failure.message`), and clears if
    // server reports terminal `expired`.
    const opaqueEcho = "opaqueSecretVal99887766";
    const savedSession = {
      session_id: "onb_retry_throw",
      state: "credential_saved_failed_verify",
      failure: { category: "proxy_outage", message: `proxy failed with ${opaqueEcho}` },
    };
    let stateSession = savedSession;
    const retryThrownStillSaved = await executeInlineSecretOnboarding({
      plan,
      retryOnly: true,
      secret: "",
      uses: ["autonomous_coding"],
      verifyCoding: false,
      activeSession: stateSession,
      revalidateProviders: async () => {
        throw new Error("must not revalidate on retryOnly");
      },
      startOnboarding: async () => {
        throw new Error("must not start on retryOnly");
      },
      submitOnboarding: async () => {
        throw new Error(rawThrownLeak);
      },
      getOnboarding: async () => ({ ok: true, session: savedSession }),
      onSessionChange: (next) => {
        stateSession = next;
      },
    });
    assert.equal(retryThrownStillSaved.ok, true);
    assert.equal(retryThrownStillSaved.session?.session_id, "onb_retry_throw");
    assert.equal(stateSession?.session_id, "onb_retry_throw");
    assert.equal(
      retryThrownStillSaved.notice,
      safeVerificationFailureMessage("proxy_outage"),
    );
    assert.equal((retryThrownStillSaved.notice ?? "").includes(opaqueEcho), false);

    // Resolved unsuccessful submit AND direct `credential_saved_failed_verify` MUST
    // ignore arbitrary server text (`errorMessage` / `failure.message`) so an opaque
    // credential without any recognizable prefix can never leak into notices.
    const resolvedOpaqueErr = await executeInlineSecretOnboarding({
      plan,
      retryOnly: false,
      secret: opaqueEcho,
      uses: ["autonomous_coding"],
      verifyCoding: false,
      activeSession: null,
      revalidateProviders: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: true },
      }),
      startOnboarding: async () => ({
        ok: true,
        session: {
          session_id: "onb_opaque_err",
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      }),
      submitOnboarding: async () => ({
        ok: false,
        errorMessage: `provider rejected ${opaqueEcho}`,
        session: null,
      }),
      getOnboarding: async (sid) => ({
        ok: true,
        session: { session_id: sid, state: "failed" },
      }),
      nowUnixSecs: () => 1000,
    });
    assert.equal(resolvedOpaqueErr.ok, false);
    assert.equal(resolvedOpaqueErr.session, null);
    assert.equal(
      resolvedOpaqueErr.notice,
      "Could not save provider credential. Check the credential and try again.",
    );
    assert.equal((resolvedOpaqueErr.notice ?? "").includes(opaqueEcho), false);

    const directFailedVerifyOpaque = await executeInlineSecretOnboarding({
      plan,
      retryOnly: false,
      secret: opaqueEcho,
      uses: ["autonomous_coding"],
      verifyCoding: true,
      activeSession: null,
      revalidateProviders: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: true },
      }),
      startOnboarding: async () => ({
        ok: true,
        session: {
          session_id: "onb_direct_fail_verify",
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      }),
      submitOnboarding: async () => ({
        ok: true,
        session: {
          session_id: "onb_direct_fail_verify",
          state: "credential_saved_failed_verify",
          failure: { category: "auth_expired", message: `bad credential ${opaqueEcho}` },
        },
      }),
      nowUnixSecs: () => 1000,
    });
    assert.equal(directFailedVerifyOpaque.ok, true);
    assert.equal(directFailedVerifyOpaque.session?.state, "credential_saved_failed_verify");
    assert.equal(
      directFailedVerifyOpaque.notice,
      safeVerificationFailureMessage("auth_expired"),
    );
    assert.equal((directFailedVerifyOpaque.notice ?? "").includes(opaqueEcho), false);

    // Interrupted submit reconciling while server is still `verifying` MUST retain
    // the session and perform bounded, cancellable polling without resubmitting
    // the secret, observing eventual `credential_saved_failed_verify`, `ready`,
    // or retaining `verifying` if still running after the poll bound.
    {
      let pollCount = 0;
      let submitCount = 0;
      const transitions = [];
      const interruptedToFailedVerify = await executeInlineSecretOnboarding({
        plan,
        retryOnly: false,
        secret: opaqueEcho,
        uses: ["autonomous_coding"],
        verifyCoding: true,
        activeSession: null,
        revalidateProviders: async () => ({
          reachable: true,
          read_only: false,
          host_mode: "local_builder",
          credential_writer_available: true,
          health: { controller_live: true },
        }),
        startOnboarding: async () => ({
          ok: true,
          session: {
            session_id: "onb_verifying_1",
            state: "awaiting_user",
            provider_id: plan.targetProviderId,
            mechanism: plan.mechanism,
            uses: ["autonomous_coding"],
            expires_at: 2000,
          },
        }),
        submitOnboarding: async () => {
          submitCount += 1;
          throw new Error("connection reset while verifying");
        },
        getOnboarding: async (sid) => {
          pollCount += 1;
          if (pollCount < 3) {
            return { ok: true, session: { session_id: sid, state: "verifying" } };
          }
          return {
            ok: true,
            session: {
              session_id: sid,
              state: "credential_saved_failed_verify",
              failure: { category: "probe_timeout", message: `echo ${opaqueEcho}` },
            },
          };
        },
        maxVerifyingPolls: 5,
        verifyingPollDelayMs: 0,
        sleep: async () => {},
        onSessionChange: (next) => {
          transitions.push(next?.state ?? "null");
        },
        nowUnixSecs: () => 1000,
      });
      assert.equal(submitCount, 1, "must never resubmit secret while reconciling verifying");
      assert.equal(pollCount, 3);
      assert.equal(interruptedToFailedVerify.ok, true);
      assert.equal(
        interruptedToFailedVerify.session?.state,
        "credential_saved_failed_verify",
      );
      assert.equal(
        interruptedToFailedVerify.notice,
        safeVerificationFailureMessage("probe_timeout"),
      );
      assert.equal((interruptedToFailedVerify.notice ?? "").includes(opaqueEcho), false);
      assert.deepEqual(transitions, [
        "awaiting_user",
        "verifying",
        "credential_saved_failed_verify",
      ]);
    }

    {
      // Still `verifying` after bounded poll cap -> retain `verifying` session;
      // a subsequent secret-free status check (`retryOnly: true`) polls without
      // calling `submitOnboarding` and observes `ready`.
      let capPolls = 0;
      let retrySubmits = 0;
      const stillVerifying = await executeInlineSecretOnboarding({
        plan,
        retryOnly: false,
        secret: opaqueEcho,
        uses: ["autonomous_coding"],
        verifyCoding: true,
        activeSession: null,
        revalidateProviders: async () => ({
          reachable: true,
          read_only: false,
          host_mode: "local_builder",
          credential_writer_available: true,
          health: { controller_live: true },
        }),
        startOnboarding: async () => ({
          ok: true,
          session: {
            session_id: "onb_verifying_cap",
            state: "awaiting_user",
            provider_id: plan.targetProviderId,
            mechanism: plan.mechanism,
            uses: ["autonomous_coding"],
            expires_at: 2000,
          },
        }),
        submitOnboarding: async () => {
          throw new Error("timeout");
        },
        getOnboarding: async (sid) => {
          capPolls += 1;
          return { ok: true, session: { session_id: sid, state: "verifying" } };
        },
        maxVerifyingPolls: 2,
        verifyingPollDelayMs: 0,
        sleep: async () => {},
        nowUnixSecs: () => 1000,
      });
      assert.equal(capPolls, 3); // 1 initial GET + 2 bounded polls
      assert.equal(stillVerifying.ok, false);
      assert.equal(stillVerifying.session?.state, "verifying");
      assert.equal(stillVerifying.session?.session_id, "onb_verifying_cap");

      const followUpCheck = await executeInlineSecretOnboarding({
        plan,
        retryOnly: true,
        secret: "",
        uses: ["autonomous_coding"],
        verifyCoding: false,
        activeSession: stillVerifying.session,
        revalidateProviders: async () => {
          throw new Error("must not revalidate on secret-free verifying status check");
        },
        startOnboarding: async () => {
          throw new Error("must not start on verifying status check");
        },
        submitOnboarding: async () => {
          retrySubmits += 1;
          throw new Error("must not call submitOnboarding while reconciling verifying");
        },
        getOnboarding: async (sid) => ({
          ok: true,
          session: { session_id: sid, state: "ready" },
        }),
        maxVerifyingPolls: 2,
        verifyingPollDelayMs: 0,
        sleep: async () => {},
      });
      assert.equal(retrySubmits, 0);
      assert.equal(followUpCheck.ok, true);
      assert.equal(followUpCheck.session?.state, "ready");
      assert.equal(followUpCheck.notice, "Maple API key connected.");
    }

    {
      // Cancelling mid-way through bounded `verifying` polling aborts immediately.
      let cancelFlag = false;
      let cancelPolls = 0;
      const cancelledPoll = await executeInlineSecretOnboarding({
        plan,
        retryOnly: true,
        secret: "",
        uses: ["autonomous_coding"],
        verifyCoding: false,
        activeSession: { session_id: "onb_verifying_cancel", state: "verifying" },
        revalidateProviders: async () => {
          throw new Error("unused");
        },
        startOnboarding: async () => {
          throw new Error("unused");
        },
        submitOnboarding: async () => {
          throw new Error("unused");
        },
        getOnboarding: async (sid) => {
          cancelPolls += 1;
          cancelFlag = true;
          return { ok: true, session: { session_id: sid, state: "verifying" } };
        },
        isCancelled: () => cancelFlag,
        maxVerifyingPolls: 5,
        verifyingPollDelayMs: 0,
        sleep: async () => {},
      });
      assert.equal(cancelPolls, 1);
      assert.equal(cancelledPoll.cancelled, true);
      assert.equal(cancelledPoll.ok, false);
    }

    const retryThrownExpired = await executeInlineSecretOnboarding({
      plan,
      retryOnly: true,
      secret: "",
      uses: ["autonomous_coding"],
      verifyCoding: false,
      activeSession: savedSession,
      revalidateProviders: async () => {
        throw new Error("must not revalidate on retryOnly");
      },
      startOnboarding: async () => {
        throw new Error("must not start on retryOnly");
      },
      submitOnboarding: async () => {
        throw new Error(rawThrownLeak);
      },
      getOnboarding: async () => ({
        ok: true,
        session: { session_id: "onb_retry_throw", state: "expired" },
      }),
      onSessionChange: (next) => {
        stateSession = next;
      },
    });
    assert.equal(retryThrownExpired.ok, false);
    assert.equal(retryThrownExpired.session, null);
    assert.equal(stateSession, null);
    assert.equal(
      retryThrownExpired.notice,
      "Could not reach order-up-server to retry provider verification.",
    );
  }

  // If the final submit RPC rejects because writer capability dropped after start
  // (and the session is still `awaiting_user`), reconciliation rechecks capability,
  // cancels the awaiting session best-effort, and returns `session: null`.
  let capDropChecks = 0;
  const capDropCancelled = [];
  const capDropAtSubmit = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: fixtureSecret,
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: null,
    revalidateProviders: async () => {
      capDropChecks += 1;
      return {
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: capDropChecks === 1,
        health: { controller_live: true },
      };
    },
    startOnboarding: async () => ({
      ok: true,
      session: {
        session_id: "onb_cap_drop_submit",
        state: "awaiting_user",
        provider_id: plan.targetProviderId,
        mechanism: plan.mechanism,
        uses: ["autonomous_coding"],
        expires_at: 2000,
      },
    }),
    submitOnboarding: async () => ({
      ok: false,
      errorMessage: "No authorized credential writer is configured on this host; no secret was sent.",
      session: null,
    }),
    getOnboarding: async (sid) => ({
      ok: true,
      session: {
        session_id: sid,
        state: "awaiting_user",
        provider_id: plan.targetProviderId,
        mechanism: plan.mechanism,
        uses: ["autonomous_coding"],
        expires_at: 2000,
      },
    }),
    cancelOnboarding: async (sid) => {
      capDropCancelled.push(sid);
    },
    nowUnixSecs: () => 1000,
  });
  assert.equal(capDropAtSubmit.ok, false);
  assert.equal(capDropAtSubmit.session, null);
  assert.deepEqual(capDropCancelled, ["onb_cap_drop_submit"]);

  // If `getOnboarding` fails after an unsuccessful ordinary submit, cancel best-effort
  // and clear `session` rather than retaining an unverified `awaiting_user` snapshot.
  const getFailCancelled = [];
  const getFailRes = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: fixtureSecret,
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: null,
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: true,
      health: { controller_live: true },
    }),
    startOnboarding: async () => ({
      ok: true,
      session: {
        session_id: "onb_get_fail",
        state: "awaiting_user",
        provider_id: plan.targetProviderId,
        mechanism: plan.mechanism,
        uses: ["autonomous_coding"],
        expires_at: 2000,
      },
    }),
    submitOnboarding: async () => ({
      ok: false,
      errorMessage: "Submit failed.",
      session: null,
    }),
    getOnboarding: async () => ({ ok: false, errorMessage: "network error", session: null }),
    cancelOnboarding: async (sid) => {
      getFailCancelled.push(sid);
    },
    nowUnixSecs: () => 1000,
  });
  assert.equal(getFailRes.ok, false);
  assert.equal(getFailRes.session, null);
  assert.deepEqual(getFailCancelled, ["onb_get_fail"]);

  // An expired awaiting session or a writer removal before retrying ordinary save
  // MUST cancel the stale awaiting session cleanly.
  const staleCancelled = [];
  let freshStartCalls = 0;
  const expiredRetry = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: "valid_secret_3",
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: {
      session_id: "onb_expired_await",
      state: "awaiting_user",
      provider_id: plan.targetProviderId,
      mechanism: plan.mechanism,
      uses: ["autonomous_coding"],
      expires_at: 1005,
    },
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: true,
      health: { controller_live: true },
    }),
    startOnboarding: async () => {
      freshStartCalls += 1;
      return {
        ok: true,
        session: {
          session_id: "onb_fresh_after_exp",
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      };
    },
    submitOnboarding: async (payload) => ({
      ok: true,
      session: { session_id: payload.session_id, state: "ready" },
    }),
    cancelOnboarding: async (sid) => {
      staleCancelled.push(sid);
    },
    nowUnixSecs: () => 1000,
  });
  assert.equal(expiredRetry.ok, true);
  assert.equal(freshStartCalls, 1);
  assert.deepEqual(staleCancelled, ["onb_expired_await"]);

  const removedWriterCancelled = [];
  const blockedWithAwaiting = await executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: fixtureSecret,
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: firstFail.session,
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: false,
      health: { controller_live: true },
    }),
    startOnboarding: async () => {
      throw new Error("must not start");
    },
    submitOnboarding: async () => {
      throw new Error("must not submit");
    },
    cancelOnboarding: async (sid) => {
      removedWriterCancelled.push(sid);
    },
    nowUnixSecs: () => 1050,
  });
  assert.equal(blockedWithAwaiting.ok, false);
  assert.equal(blockedWithAwaiting.session, null);
  assert.deepEqual(removedWriterCancelled, ["onb_reuse_1"]);
});

test("canAcceptInlineSecretInput flips false whenever snapshot, refresh health, or drawer no longer permits secret entry", () => {
  const readySnapshot = {
    reachable: true,
    read_only: false,
    host_mode: "local_builder",
    credential_writer_available: true,
    health: { controller_live: true },
  };
  const base = {
    connectOpen: true,
    data: readySnapshot,
    hasPrefs: true,
    queryError: false,
    planMode: "inline_secret",
    activeOnboardingState: null,
  };
  assert.equal(canAcceptInlineSecretInput(base), true);
  // Background refresh removes writer capability -> clears secret
  assert.equal(
    canAcceptInlineSecretInput({ ...base, data: { ...readySnapshot, credential_writer_available: false } }),
    false,
  );
  // Background refresh fails (TanStack Query retains stale data while isError=true) -> clears secret
  assert.equal(canAcceptInlineSecretInput({ ...base, queryError: true }), false);
  // Background refresh switches to read-only or controller offline -> clears secret
  assert.equal(
    canAcceptInlineSecretInput({ ...base, data: { ...readySnapshot, read_only: true } }),
    false,
  );
  assert.equal(
    canAcceptInlineSecretInput({
      ...base,
      data: { ...readySnapshot, health: { controller_live: false } },
    }),
    false,
  );
  // Background refresh loses server reachability or prefs -> clears secret
  assert.equal(
    canAcceptInlineSecretInput({ ...base, data: { ...readySnapshot, reachable: false } }),
    false,
  );
  assert.equal(canAcceptInlineSecretInput({ ...base, hasPrefs: false }), false);
  // Host switches to remote mode, drawer closes, or plan leaves inline_secret -> clears secret
  assert.equal(
    canAcceptInlineSecretInput({
      ...base,
      data: { ...readySnapshot, host_mode: "ghost_kitchen_remote" },
    }),
    false,
  );
  assert.equal(canAcceptInlineSecretInput({ ...base, connectOpen: false }), false);
  assert.equal(canAcceptInlineSecretInput({ ...base, planMode: "desktop_cli" }), false);
  assert.equal(
    canAcceptInlineSecretInput({ ...base, activeOnboardingState: "credential_saved_failed_verify" }),
    false,
  );
  assert.equal(
    canAcceptInlineSecretInput({ ...base, activeOnboardingState: "verifying" }),
    false,
  );
});

test("connectDrawerControlState enables local cancellation during verifying polling while keeping secret controls locked", async () => {
  // During bounded `verifying` polling with the connect drawer open, BOTH the
  // verifying drawer `Close` button and toolbar `Close connect` stay enabled.
  const verifyingBusy = connectDrawerControlState({
    connectOpen: true,
    connectBusy: true,
    activeOnboardingState: "verifying",
  });
  assert.equal(verifyingBusy.closeVerifyingDisabled, false);
  assert.equal(verifyingBusy.toggleConnectDisabled, false);
  assert.equal(verifyingBusy.checkVerifyingDisabled, true);
  assert.equal(verifyingBusy.selectorDisabled, true);
  assert.equal(verifyingBusy.secretInputEditable, false);

  // During secret submission (`awaiting_user` / `null`), toolbar toggle stays disabled.
  const submittingBusy = connectDrawerControlState({
    connectOpen: true,
    connectBusy: true,
    activeOnboardingState: "awaiting_user",
  });
  assert.equal(submittingBusy.toggleConnectDisabled, true);
  assert.equal(submittingBusy.saveDisabled, true);
  assert.equal(submittingBusy.cancelInputDisabled, true);

  // Aborting via `AbortSignal` wakes default polling sleep immediately without
  // waiting for the full delay window or issuing another status poll.
  const controller = new AbortController();
  const plan = providerOnboardingPlan({
    providerSlug: "maple",
    hostMode: "local_builder",
    uses: ["autonomous_coding"],
  });
  let polls = 0;
  const startMs = Date.now();
  const promise = executeInlineSecretOnboarding({
    plan,
    retryOnly: true,
    secret: "",
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: { session_id: "onb_abort_sleep", state: "verifying" },
    revalidateProviders: async () => {
      throw new Error("unused");
    },
    startOnboarding: async () => {
      throw new Error("unused");
    },
    submitOnboarding: async () => {
      throw new Error("unused");
    },
    getOnboarding: async (sid) => {
      polls += 1;
      return { ok: true, session: { session_id: sid, state: "verifying" } };
    },
    signal: controller.signal,
    maxVerifyingPolls: 15,
    verifyingPollDelayMs: 60_000,
  });
  setTimeout(() => controller.abort(), 15);
  const res = await promise;
  const elapsedMs = Date.now() - startMs;
  assert.equal(res.cancelled, true);
  assert.equal(polls, 0);
  assert.ok(elapsedMs < 1000, `expected immediate abort wakeup, took ${elapsedMs}ms`);

  // Aborting while a status GET is IN-FLIGHT AND UNRESOLVED must complete the
  // onboarding operation immediately without awaiting the hung GET or issuing
  // any server cancellation call.
  const inflightAbort = new AbortController();
  let inflightGets = 0;
  let inflightCancels = 0;
  let markGetStarted;
  const getStarted = new Promise((resolve) => {
    markGetStarted = resolve;
  });
  const inflightPromise = executeInlineSecretOnboarding({
    plan,
    retryOnly: true,
    secret: "",
    uses: ["autonomous_coding"],
    verifyCoding: false,
    activeSession: { session_id: "onb_abort_inflight_get", state: "verifying" },
    revalidateProviders: async () => {
      throw new Error("unused");
    },
    startOnboarding: async () => {
      throw new Error("unused");
    },
    submitOnboarding: async () => {
      throw new Error("unused");
    },
    getOnboarding: () => {
      inflightGets += 1;
      markGetStarted();
      return new Promise(() => {});
    },
    cancelOnboarding: async () => {
      inflightCancels += 1;
    },
    signal: inflightAbort.signal,
    maxVerifyingPolls: 15,
    verifyingPollDelayMs: 0,
    sleep: async () => {},
  });
  await getStarted;
  const inflightCancelStartMs = Date.now();
  inflightAbort.abort();
  const inflightRes = await inflightPromise;
  const inflightElapsedMs = Date.now() - inflightCancelStartMs;
  assert.equal(inflightGets, 1);
  assert.equal(inflightRes.cancelled, true);
  assert.equal(inflightRes.ok, false);
  assert.equal(inflightCancels, 0, "verifying local abort must not issue server /cancel");
  assert.ok(
    inflightElapsedMs < 500,
    `expected immediate completion while status GET unresolved, took ${inflightElapsedMs}ms`,
  );

  // Aborting during post-submit reconciliation GET after an ordinary failed/thrown
  // submit (`retryOnly: false`) MUST return immediate local cancellation without
  // awaiting or issuing `/cancel` (server state may already be `verifying` and an
  // unresolved `/cancel` RPC must never stall completion).
  const reconcileAbort = new AbortController();
  let reconcileGets = 0;
  let reconcileCancels = 0;
  let markReconcileGetStarted;
  const reconcileGetStarted = new Promise((resolve) => {
    markReconcileGetStarted = resolve;
  });
  const reconcilePromise = executeInlineSecretOnboarding({
    plan,
    retryOnly: false,
    secret: "fixtureSecretReconcileAbort123",
    uses: ["autonomous_coding"],
    verifyCoding: true,
    activeSession: null,
    revalidateProviders: async () => ({
      reachable: true,
      read_only: false,
      host_mode: "local_builder",
      credential_writer_available: true,
      health: { controller_live: true },
    }),
    startOnboarding: async () => ({
      ok: true,
      session: {
        session_id: "onb_reconcile_abort",
        state: "awaiting_user",
        provider_id: plan.targetProviderId,
        mechanism: plan.mechanism,
        uses: ["autonomous_coding"],
        expires_at: 2000,
      },
    }),
    submitOnboarding: async () => {
      throw new Error("socket closed mid-submit");
    },
    getOnboarding: () => {
      reconcileGets += 1;
      markReconcileGetStarted();
      return new Promise(() => {});
    },
    cancelOnboarding: () => {
      reconcileCancels += 1;
      return new Promise(() => {});
    },
    signal: reconcileAbort.signal,
    nowUnixSecs: () => 1000,
  });
  await reconcileGetStarted;
  const reconcileCancelStartMs = Date.now();
  reconcileAbort.abort();
  const reconcileRes = await reconcilePromise;
  const reconcileElapsedMs = Date.now() - reconcileCancelStartMs;
  assert.equal(reconcileGets, 1);
  assert.equal(reconcileRes.cancelled, true);
  assert.equal(reconcileRes.ok, false);
  assert.equal(reconcileRes.invalidateProviders, true);
  assert.equal(
    reconcileCancels,
    0,
    "aborting post-submit reconciliation GET must cancel locally without calling /cancel",
  );
  assert.ok(
    reconcileElapsedMs < 500,
    `expected immediate completion when aborting post-submit reconciliation GET, took ${reconcileElapsedMs}ms`,
  );

  // Aborting while `submitOnboarding` is pending (whether it stays unresolved or
  // subsequently throws/fails) MUST also cancel locally without calling `/cancel`.
  for (const mode of ["reject_after_abort", "unresolved_submit"]) {
    const submitAbort = new AbortController();
    let submitCancels = 0;
    let rejectSubmit;
    let markSubmitStarted;
    const submitStarted = new Promise((resolve) => {
      markSubmitStarted = resolve;
    });
    const submitPromise = executeInlineSecretOnboarding({
      plan,
      retryOnly: false,
      secret: "fixtureSecretSubmitAbort123",
      uses: ["autonomous_coding"],
      verifyCoding: true,
      activeSession: null,
      revalidateProviders: async () => ({
        reachable: true,
        read_only: false,
        host_mode: "local_builder",
        credential_writer_available: true,
        health: { controller_live: true },
      }),
      startOnboarding: async () => ({
        ok: true,
        session: {
          session_id: `onb_submit_abort_${mode}`,
          state: "awaiting_user",
          provider_id: plan.targetProviderId,
          mechanism: plan.mechanism,
          uses: ["autonomous_coding"],
          expires_at: 2000,
        },
      }),
      submitOnboarding: () => {
        markSubmitStarted();
        return new Promise((_, reject) => {
          rejectSubmit = reject;
        });
      },
      cancelOnboarding: () => {
        submitCancels += 1;
        return new Promise(() => {});
      },
      signal: submitAbort.signal,
      nowUnixSecs: () => 1000,
    });
    await submitStarted;
    const t0 = Date.now();
    submitAbort.abort();
    if (mode === "reject_after_abort") {
      rejectSubmit(new Error("connection dropped after abort"));
    }
    const submitRes = await submitPromise;
    const dt = Date.now() - t0;
    assert.equal(submitRes.cancelled, true, `expected cancelled=true for ${mode}`);
    assert.equal(submitRes.ok, false, `expected ok=false for ${mode}`);
    assert.equal(submitRes.invalidateProviders, true);
    assert.equal(
      submitCancels,
      0,
      `aborting pending submit (${mode}) must cancel locally without calling /cancel`,
    );
    assert.ok(dt < 500, `expected immediate completion for ${mode}, took ${dt}ms`);
  }
});
