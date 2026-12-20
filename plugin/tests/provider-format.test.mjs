import assert from "node:assert/strict";
import { register } from "node:module";
import test from "node:test";

register("./ts-resolve.mjs", import.meta.url);

const {
  bareProviderName,
  cleanActiveSessionTitle,
  formatProviderModel,
  independenceLabel,
  isGeminiProvider,
  normalizedProviderDisplayName,
  providerDisplayName,
  providerFamilyLabel,
  providerHeaderFamilyLabel,
  interactiveProviderStatus,
  providerLiveStatusSpec,
  providerModelSummary,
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
