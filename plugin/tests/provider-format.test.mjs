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
  providerLiveStatusSpec,
} = await import("../client/provider-format.ts");

test("providerDisplayName prefers explicit label and formats bare/isolated names", () => {
  assert.equal(bareProviderName("factory-antigravity"), "antigravity");
  assert.equal(providerDisplayName("factory-antigravity", "order up Antigravity"), "order up Antigravity");
  assert.equal(providerDisplayName("factory-antigravity"), "Antigravity");
  assert.equal(providerDisplayName("factory-claude"), "Claude");
  assert.equal(providerDisplayName("factory-codex"), "Codex");
  assert.equal(providerDisplayName("factory-openrouter"), "OpenRouter");
  assert.equal(providerDisplayName("factory-gemini"), "Gemini");
});

test("isGeminiProvider and providerFamilyLabel surface Google Gemini clearly", () => {
  assert.equal(isGeminiProvider("factory-antigravity", "antigravity", "google", ["gemini-4-neon"]), true);
  assert.equal(isGeminiProvider("factory-gemini", "gemini", "google", ["gemini-2.5-pro"]), true);
  assert.equal(isGeminiProvider("factory-claude", "claude", "anthropic", ["claude-opus-5"]), false);

  assert.equal(providerFamilyLabel("google", "antigravity", ["gemini-4-neon"]), "Google · Gemini");
  assert.equal(providerFamilyLabel("google", "gemini", ["gemini-2.5-pro"]), "Google · Gemini");
  assert.equal(providerFamilyLabel("anthropic", "claude"), "Anthropic");
  assert.equal(providerFamilyLabel("openai", "codex"), "OpenAI");
  assert.equal(providerFamilyLabel("moonshotai", "opencode"), "Moonshot AI");
});

test("formatProviderModel preserves both provider and model without redundancy", () => {
  assert.equal(formatProviderModel("antigravity", "gemini-4-neon"), "Antigravity · gemini-4-neon");
  assert.equal(formatProviderModel("factory-antigravity", "claude-opus-5-5"), "Antigravity · claude-opus-5-5");
  assert.equal(formatProviderModel("factory-claude", "claude-opus-5"), "Claude · claude-opus-5");
  assert.equal(
    formatProviderModel("factory-openrouter", "openrouter/kimi-k3-fireworks-us"),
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

test("normalizedProviderDisplayName, providerHeaderFamilyLabel, and cleanActiveSessionTitle fix mixed branding and multi-vendor badges", () => {
  assert.equal(normalizedProviderDisplayName("factory-claude", "Factory Claude"), "Claude");
  assert.equal(normalizedProviderDisplayName("factory-openrouter", "order up OpenRouter"), "OpenRouter");
  assert.equal(normalizedProviderDisplayName("muse", "Muse Code"), "Muse Code");

  assert.equal(
    providerHeaderFamilyLabel({
      provider: "factory-openrouter",
      family: "moonshotai",
      adapter: "opencode",
      models: ["openrouter/moonshotai/kimi-k2.5", "openrouter/deepseek/deepseek-r1"],
      isCatalog: true,
    }),
    "Multi-vendor",
  );
  assert.equal(
    providerHeaderFamilyLabel({
      provider: "factory-claude",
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
