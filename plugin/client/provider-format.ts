// Pure formatting helpers for provider names, models, families, and live builder status.
// Zero SDK imports so every plugin screen and unit test can share one canonical format.

const KNOWN_PROVIDER_NAMES: Readonly<Record<string, string>> = {
  antigravity: "Antigravity",
  claude: "Claude",
  codex: "Codex",
  gemini: "Gemini",
  opencode: "OpenCode",
  openrouter: "OpenRouter",
};

const KNOWN_FAMILY_NAMES: Readonly<Record<string, string>> = {
  anthropic: "Anthropic",
  google: "Google",
  moonshotai: "Moonshot AI",
  openai: "OpenAI",
};

export function providerModelSummary(
  info: { allow_coder?: boolean; allow_review?: boolean } | undefined,
  coding: string | null,
  review: string | null,
): string[] {
  const parts: string[] = [];
  if (info?.allow_coder !== false && coding) parts.push(`Coding: ${coding}`);
  if (info?.allow_review !== false && review && (parts.length === 0 || review !== coding)) {
    parts.push(`Review: ${review}`);
  }
  return parts;
}

export function bareProviderName(provider: string): string {
  return provider.trim().replace(/^kitchen-/, "");
}

export function isIsolatedProvider(provider: string): boolean {
  return provider.trim().startsWith("kitchen-");
}

export function providerDisplayName(provider: string, label?: string | null): string {
  const custom = label?.trim();
  if (custom) return custom;
  const bare = bareProviderName(provider);
  if (!bare) return provider.trim();
  const known = KNOWN_PROVIDER_NAMES[bare.toLowerCase()];
  if (known) return known;
  return bare;
}

/**
 * Normalize inconsistent isolated Paseo labels (`"Kitchen Claude"`, `"order up OpenRouter"`)
 * into one consistent short display name (`"Claude"`, `"OpenRouter"`) while preserving
 * meaningful host custom labels (`"Muse Code"`, `"Grok"`).
 */
export function normalizedProviderDisplayName(
  provider: string,
  label?: string | null,
): string {
  const custom = label?.trim();
  if (custom) {
    const stripped = custom.replace(/^(?:kitchen|order[\s-]?up)\s+/i, "").trim();
    if (stripped) {
      const known = KNOWN_PROVIDER_NAMES[stripped.toLowerCase()];
      return known ?? stripped;
    }
  }
  return providerDisplayName(provider, null);
}

export function isGeminiProvider(
  provider: string | null | undefined,
  adapter?: string | null,
  family?: string | null,
  models?: readonly string[],
): boolean {
  const bare = provider ? bareProviderName(provider).toLowerCase() : "";
  const normAdapter = adapter?.trim().toLowerCase() ?? "";
  const normFamily = family?.trim().toLowerCase() ?? "";
  if (bare === "gemini" || bare === "antigravity") return true;
  if (normAdapter === "gemini" || normAdapter === "antigravity") return true;
  if (normFamily === "google") return true;
  return Boolean(models?.some((m) => m.toLowerCase().includes("gemini")));
}

export function providerFamilyLabel(
  family: string | null | undefined,
  adapter?: string | null,
  models?: readonly string[],
): string | null {
  const norm = family?.trim().toLowerCase() ?? "";
  const normAdapter = adapter?.trim().toLowerCase() ?? "";
  const hasGeminiModel = Boolean(models?.some((m) => m.toLowerCase().includes("gemini")));
  if (norm === "google" || normAdapter === "gemini" || (normAdapter === "antigravity" && !norm)) {
    return hasGeminiModel || normAdapter === "antigravity" || normAdapter === "gemini"
      ? "Google · Gemini"
      : "Google";
  }
  if (!norm) return null;
  return KNOWN_FAMILY_NAMES[norm] ?? family!.trim();
}

/**
 * Resolve a provider-header family badge without mislabeling multi-vendor catalog
 * gateways (like OpenRouter / OpenCode routing across Moonshot, DeepSeek, Meta, etc.)
 * as a single vendor family.
 */
export function providerHeaderFamilyLabel(options: {
  provider: string;
  family?: string | null;
  adapter?: string | null;
  models?: readonly string[];
  modelFamilies?: Readonly<Record<string, string>>;
  isCatalog?: boolean;
}): string | null {
  const bare = bareProviderName(options.provider).toLowerCase();
  const normAdapter = options.adapter?.trim().toLowerCase() ?? "";
  const distinctFamilies = new Set<string>();
  if (options.modelFamilies) {
    for (const fam of Object.values(options.modelFamilies)) {
      const trimmed = fam.trim().toLowerCase();
      if (trimmed) distinctFamilies.add(trimmed);
    }
  }
  if (options.models) {
    for (const model of options.models) {
      const m = model.toLowerCase();
      if (m.includes("openrouter/") || m.includes("/")) {
        const parts = m.replace(/^openrouter\//, "").split("/");
        if (parts.length > 1 && parts[0]) distinctFamilies.add(parts[0]);
      }
    }
  }
  if (
    bare === "openrouter" ||
    (options.isCatalog && distinctFamilies.size > 1) ||
    (normAdapter === "opencode" && distinctFamilies.size > 1)
  ) {
    return "Multi-vendor";
  }
  return providerFamilyLabel(options.family, options.adapter, options.models);
}

/**
 * Clean raw prompt text / multiline system preambles in Paseo agent titles into
 * a crisp single-line label for Active Sessions lists.
 */
export function cleanActiveSessionTitle(
  orderUpTitle: string | null | undefined,
  rawTitle: string | null | undefined,
  issueRef: string | null | undefined,
  id: string,
): string {
  const preferred = orderUpTitle?.trim();
  if (preferred) return preferred;
  const cleaned = (rawTitle ?? "")
    .replace(/<[^>]+>/g, " ")
    .replace(/^#+\s*/gm, "")
    .replace(/\s+/g, " ")
    .trim();
  if (cleaned) {
    return cleaned.length > 96 ? `${cleaned.slice(0, 93).trimEnd()}…` : cleaned;
  }
  if (issueRef?.trim()) return issueRef.trim();
  return id.slice(0, 8);
}

/**
 * Format a `(provider, model)` pair for work cards, tickets, and chips so the user can
 * always see WHICH provider is running a model (e.g. `Antigravity · gemini-4-neon`,
 * `Claude · claude-opus-5`, `OpenRouter · kimi-k3-fireworks-us`).
 */
export function formatProviderModel(
  provider: string | null | undefined,
  model: string | null | undefined,
  label?: string | null,
): string | null {
  const rawProvider = provider?.trim() ?? "";
  const rawModel = model?.trim() ?? "";
  if (!rawProvider && !rawModel) return null;
  if (!rawProvider) return rawModel;

  const bare = bareProviderName(rawProvider);
  const display = providerDisplayName(rawProvider, label);
  if (!rawModel) return display;

  const lowerModel = rawModel.toLowerCase();
  if (
    lowerModel === bare.toLowerCase() ||
    lowerModel === rawProvider.toLowerCase() ||
    lowerModel === display.toLowerCase()
  ) {
    return display;
  }

  const routePrefix = `${bare.toLowerCase()}/`;
  const cleanModel = lowerModel.startsWith(routePrefix) && rawModel.length > routePrefix.length
    ? rawModel.slice(routePrefix.length)
    : rawModel;

  return `${display} · ${cleanModel}`;
}

export type LiveStatusTone = "success" | "warning" | "danger" | "muted";

export function providerLiveStatusSpec(
  status: string | null | undefined,
  enrolled: boolean,
): { label: string; tone: LiveStatusTone } {
  if (!enrolled) {
    return { label: "Not enrolled", tone: "muted" };
  }
  switch (status) {
    case "available":
      return { label: "● Ready on builder", tone: "success" };
    case "error":
      return { label: "! Error on builder", tone: "danger" };
    case "disabled":
      return { label: "○ Disabled in Paseo", tone: "warning" };
    case "unavailable":
      return { label: "○ Unavailable on builder", tone: "warning" };
    case "not_registered":
      return { label: "○ Not registered in Paseo", tone: "warning" };
    default:
      return { label: "Enrolled", tone: "muted" };
  }
}

// Paseo can report an unconfigured interactive provider as an error with no
// reason. The controller fills in this generic hint when no diagnostic exists.
const GENERIC_PROVIDER_ERROR =
  "Provider reported status=error in Paseo; inspect `paseo provider ls` or credentials.";

export function interactiveProviderStatus(
  entry: { status: string; error_detail?: string | null },
  active: boolean,
): { label: string; tone: LiveStatusTone; detail?: string } {
  const detail = entry.error_detail?.trim();
  if (!active && entry.status === "error") {
    if (!detail || detail === GENERIC_PROVIDER_ERROR) {
      return { label: "○ Unavailable", tone: "muted" };
    }
    if (/^(?:provider )?not (?:configured|set up)\.?$/i.test(detail)) {
      return { label: "○ Not set up", tone: "muted" };
    }
  }
  return { ...providerLiveStatusSpec(entry.status, true), detail };
}

export function independenceLabel(tier: string | null | undefined): string | null {
  switch (tier) {
    case "other-provider":
      return "independent family";
    case "other-model":
      return "different model";
    case "fresh-session":
      return "fresh session";
    default:
      return null;
  }
}
