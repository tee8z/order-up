// Pure formatting helpers for provider names, models, families, and live builder status.
// Zero SDK imports so every plugin screen and unit test can share one canonical format.

const KNOWN_PROVIDER_NAMES: Readonly<Record<string, string>> = {
  antigravity: "Antigravity",
  claude: "Claude",
  codex: "Codex",
  copilot: "GitHub Copilot",
  gemini: "Gemini",
  grok: "Grok",
  maple: "Maple",
  opencode: "OpenCode",
  openrouter: "OpenRouter",
};

const KNOWN_FAMILY_NAMES: Readonly<Record<string, string>> = {
  anthropic: "Anthropic",
  google: "Google",
  maple: "Maple",
  moonshotai: "Moonshot AI",
  openai: "OpenAI",
  "x-ai": "xAI",
  xai: "xAI",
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
  if (norm === "xai" || norm === "x-ai" || (normAdapter === "grok" && !norm)) {
    return "xAI";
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

export interface ConnectionBadge {
  label: string;
  tone: LiveStatusTone;
  detail?: string;
}

export interface UsagePresentation {
  label: string;
  tone: LiveStatusTone;
  scopeLabel: string;
  stale: boolean;
  lines: string[];
  detail?: string;
}

export function billingScopeLabel(scope: string | null | undefined): string {
  switch (scope) {
    case "subscription":
      return "Subscription";
    case "api_key_limit":
      return "API key limit";
    case "prepaid_credits":
      return "Prepaid credits";
    case "rate_limit":
      return "Rate limit";
    case "estimated_spend":
      return "Estimated spend";
    default:
      return "Billing relationship unknown";
  }
}

export function formatUsageBalance(balance: {
  label: string;
  unit: string;
  used?: number | null;
  remaining?: number | null;
  limit?: number | null;
  resets_at?: string | null;
}): string {
  const fmtVal = (v: number): string => {
    if (balance.unit === "usd") {
      return new Intl.NumberFormat("en-US", {
        style: "currency",
        currency: "USD",
        minimumFractionDigits: 2,
        maximumFractionDigits: Math.abs(v) < 1 ? 4 : 2,
      }).format(v);
    }
    return new Intl.NumberFormat("en-US", { maximumFractionDigits: 1 }).format(v);
  };
  const unitSuffix = balance.unit === "usd" ? "" : ` ${balance.unit}`;
  let core: string;
  if (balance.remaining != null && balance.limit != null) {
    core = `${fmtVal(balance.remaining)} / ${fmtVal(balance.limit)}${unitSuffix} left`;
  } else if (balance.remaining != null) {
    core = `${fmtVal(balance.remaining)}${unitSuffix} left`;
  } else if (balance.used != null && balance.limit != null) {
    core = `${fmtVal(balance.used)} / ${fmtVal(balance.limit)}${unitSuffix} used`;
  } else if (balance.used != null) {
    core = `${fmtVal(balance.used)}${unitSuffix} used`;
  } else {
    core = "Reported";
  }
  return `${balance.label}: ${core}`;
}

export function connectionAuthBadge(auth: {
  state: string;
  account_label?: string | null;
  auth_method?: string | null;
  unlock_hint?: string;
  reason?: string;
}): ConnectionBadge {
  switch (auth.state) {
    case "connected": {
      const parts = [auth.account_label, auth.auth_method].filter(Boolean);
      return {
        label: parts.length ? `Connected · ${parts.join(" · ")}` : "Connected",
        tone: "success",
      };
    }
    case "awaiting_user":
      return { label: "Awaiting sign-in", tone: "warning" };
    case "locked":
      return { label: "Store locked", tone: "warning", detail: auth.unlock_hint };
    case "expired":
      return { label: "Reconnect required", tone: "danger", detail: auth.reason };
    default:
      return { label: "Not connected", tone: "muted" };
  }
}

export function connectionVerificationBadge(verification: {
  state: string;
  model?: string | null;
  credential_saved?: boolean;
  category?: string;
  message?: string;
}): ConnectionBadge & { canRetry: boolean; suggestsReconnect: boolean } {
  switch (verification.state) {
    case "passed":
      return {
        label: verification.model ? `Verified · ${verification.model}` : "Verified",
        tone: "success",
        canRetry: false,
        suggestsReconnect: false,
      };
    case "running":
      return {
        label: "Verifying…",
        tone: "warning",
        canRetry: false,
        suggestsReconnect: false,
      };
    case "failed": {
      const suggestsReconnect = verification.category === "auth_expired";
      const saved = verification.credential_saved !== false;
      return {
        label: saved
          ? "Credential saved; verification failed"
          : "Verification failed",
        tone: suggestsReconnect ? "danger" : "warning",
        detail: verification.message,
        canRetry: saved && !suggestsReconnect,
        suggestsReconnect,
      };
    }
    default:
      return {
        label: "Unverified",
        tone: "muted",
        canRetry: false,
        suggestsReconnect: false,
      };
  }
}

function summarizeUsageReportLines(report: {
  plan_label?: string | null;
  balances?: ReadonlyArray<{
    label: string;
    unit: string;
    used?: number | null;
    remaining?: number | null;
    limit?: number | null;
    resets_at?: string | null;
  }>;
  windows?: ReadonlyArray<{
    label: string;
    used_pct?: number | null;
    remaining_pct?: number | null;
    resets_at?: string | null;
  }>;
}): string[] {
  const lines: string[] = [];
  if (report.balances?.length) {
    for (const bal of report.balances.slice(0, 2)) {
      lines.push(formatUsageBalance(bal));
    }
  } else if (report.windows?.length) {
    for (const win of report.windows.slice(0, 2)) {
      if (win.remaining_pct != null) {
        lines.push(`${win.label}: ${Math.round(win.remaining_pct)}% left`);
      } else if (win.used_pct != null) {
        lines.push(`${win.label}: ${Math.round(win.used_pct)}% used`);
      }
    }
  }
  return lines;
}

export function connectionUsageSummary(usage: {
  state: string;
  reason?: string | null;
  detail?: string;
  retry_at?: string | null;
  billing_scope?: string;
  plan_label?: string | null;
  is_stale?: boolean;
  balances?: ReadonlyArray<{
    label: string;
    unit: string;
    used?: number | null;
    remaining?: number | null;
    limit?: number | null;
    resets_at?: string | null;
  }>;
  windows?: ReadonlyArray<{
    label: string;
    used_pct?: number | null;
    remaining_pct?: number | null;
    resets_at?: string | null;
  }>;
  report?: {
    billing_scope?: string;
    plan_label?: string | null;
    balances?: ReadonlyArray<{
      label: string;
      unit: string;
      used?: number | null;
      remaining?: number | null;
      limit?: number | null;
      resets_at?: string | null;
    }>;
    windows?: ReadonlyArray<{
      label: string;
      used_pct?: number | null;
      remaining_pct?: number | null;
      resets_at?: string | null;
    }>;
  };
  cached?: {
    billing_scope?: string;
    plan_label?: string | null;
    balances?: ReadonlyArray<{
      label: string;
      unit: string;
      used?: number | null;
      remaining?: number | null;
      limit?: number | null;
      resets_at?: string | null;
    }>;
    windows?: ReadonlyArray<{
      label: string;
      used_pct?: number | null;
      remaining_pct?: number | null;
      resets_at?: string | null;
    }>;
  } | null;
}): UsagePresentation {
  switch (usage.state) {
    case "fresh":
      return {
        label: usage.plan_label ? `Usage · ${usage.plan_label}` : "Usage connected",
        tone: "success",
        scopeLabel: billingScopeLabel(usage.billing_scope),
        stale: Boolean(usage.is_stale),
        lines: summarizeUsageReportLines(usage),
      };
    case "stale":
      return {
        label: usage.report?.plan_label
          ? `Usage stale · ${usage.report.plan_label}`
          : "Usage stale",
        tone: "warning",
        scopeLabel: billingScopeLabel(usage.report?.billing_scope),
        stale: true,
        lines: usage.report ? summarizeUsageReportLines(usage.report) : [],
        detail: usage.reason ?? undefined,
      };
    case "rate_limited":
      return {
        label: usage.retry_at ? `Rate limited until ${usage.retry_at}` : "Usage rate limited",
        tone: "warning",
        scopeLabel: billingScopeLabel(usage.cached?.billing_scope),
        stale: Boolean(usage.cached),
        lines: usage.cached ? summarizeUsageReportLines(usage.cached) : [],
      };
    case "needs_authorization":
      return {
        label: "Connect usage",
        tone: "warning",
        scopeLabel: "Authorization needed",
        stale: false,
        lines: [],
        detail: usage.reason ?? undefined,
      };
    case "insufficient_scope":
      return {
        label: "Insufficient billing scope",
        tone: "warning",
        scopeLabel: "Scope required",
        stale: false,
        lines: [],
        detail: usage.detail,
      };
    case "unavailable":
      return {
        label: "Temporarily unavailable",
        tone: "warning",
        scopeLabel: "Usage unavailable",
        stale: false,
        lines: [],
        detail: usage.reason ?? undefined,
      };
    default:
      return {
        label: "Usage unsupported",
        tone: "muted",
        scopeLabel: "Billing relationship unknown",
        stale: false,
        lines: [],
        detail: usage.reason ?? undefined,
      };
  }
}

export interface ProviderOnboardingPlan {
  mode: "ghost_kitchen" | "inline_secret" | "desktop_cli";
  targetProviderId: string;
  mechanism: "api_key" | "setup_token" | "browser_callback" | "device_code";
  title: string;
  detail: string;
  desktopCommand?: string;
  secretLabel?: string;
  allowVerifyAfterSave: boolean;
}

export function providerOnboardingPlan(options: {
  providerSlug: string;
  hostMode: "local_builder" | "ghost_kitchen_remote";
  uses: ReadonlyArray<"autonomous_coding" | "interactive_sessions" | "usage_reporting">;
}): ProviderOnboardingPlan {
  const slug = bareProviderName(options.providerSlug).toLowerCase() || "maple";
  const wantsCoding = options.uses.includes("autonomous_coding");
  const wantsInteractiveOrUsage =
    options.uses.includes("interactive_sessions") || options.uses.includes("usage_reporting");

  if (options.hostMode === "ghost_kitchen_remote") {
    return {
      mode: "ghost_kitchen",
      targetProviderId: wantsCoding ? `hosted:${slug}` : slug,
      mechanism: "browser_callback",
      title: "Manage in Ghost Kitchen Setup",
      detail:
        "This host runs in Ghost Kitchen remote mode. Connect or renew hosted work accounts through Ghost Kitchen Setup rather than local builder helpers.",
      allowVerifyAfterSave: false,
    };
  }

  if (slug === "maple" && wantsInteractiveOrUsage && !wantsCoding) {
    const useArg = options.uses.includes("interactive_sessions") ? "interactive,usage" : "usage";
    return {
      mode: "desktop_cli",
      targetProviderId: "maple",
      mechanism: "browser_callback",
      title: "Maple browser sign-in (desktop SSH loopback)",
      detail:
        "Connects Maple usage and interactive access using your existing desktop browser over SSH loopback forwarding. No API key or model turn is needed. Mobile/remote-only browsers require a separately qualified relay.",
      desktopCommand: `order-up provider connect maple --use ${useArg} --oauth-provider google`,
      allowVerifyAfterSave: false,
    };
  }

  if (slug === "codex") {
    return {
      mode: "desktop_cli",
      targetProviderId: wantsCoding ? "kitchen-codex" : "codex",
      mechanism: "device_code",
      title: "Codex native device authorization",
      detail:
        "Signs in via Codex's native device code flow while keeping the session in Codex's own credential store.",
      desktopCommand: wantsCoding
        ? "order-up-cook-login codex"
        : "codex login --device-auth",
      allowVerifyAfterSave: wantsCoding,
    };
  }

  if (slug === "antigravity") {
    return {
      mode: "desktop_cli",
      targetProviderId: wantsCoding ? "kitchen-antigravity" : "antigravity",
      mechanism: "browser_callback",
      title: "Antigravity Google browser sign-in",
      detail:
        "Completes Antigravity's native Google sign-in under the intended account owner without copying interactive credentials into the isolated cook home.",
      desktopCommand: wantsCoding
        ? "order-up-cook-login antigravity"
        : "paseo provider login antigravity",
      allowVerifyAfterSave: wantsCoding,
    };
  }

  if (slug === "grok") {
    return {
      mode: "desktop_cli",
      targetProviderId: wantsCoding ? "kitchen-grok" : "grok",
      mechanism: "device_code",
      title: "Grok native device authorization",
      detail:
        "Signs in via Grok Build's native device code flow while keeping the session in Grok's own credential store.",
      desktopCommand: wantsCoding
        ? "order-up-cook-login grok"
        : "paseo-grok-login",
      allowVerifyAfterSave: wantsCoding,
    };
  }

  if (slug === "claude" && wantsCoding) {
    return {
      mode: "inline_secret",
      targetProviderId: "kitchen-claude",
      mechanism: "setup_token",
      title: "Claude setup token (isolated cook)",
      detail:
        "Paste a hidden Claude setup token for autonomous coding. Interactive Claude sessions and usage telemetry remain separate.",
      secretLabel: "Claude setup token",
      allowVerifyAfterSave: true,
    };
  }

  return {
    mode: "inline_secret",
    targetProviderId: wantsCoding ? `kitchen-${slug}` : slug,
    mechanism: "api_key",
    title: `${providerDisplayName(slug)} API key`,
    detail: wantsCoding
      ? "Validates the key independently of locale, preserves saved credentials if coding verification fails, and never enables autonomous jobs automatically."
      : "Validates and connects the API key for usage reporting without invoking a model turn.",
    secretLabel: `${providerDisplayName(slug)} API key`,
    allowVerifyAfterSave: wantsCoding,
  };
}
