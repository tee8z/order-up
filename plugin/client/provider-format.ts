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
        detail: safeVerificationFailureMessage(verification.category, saved),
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

export type HostInteractiveProviderInput = {
  provider: string;
  label?: string | null;
  status: string;
  available: boolean;
  isolated: boolean;
  error_detail?: string | null;
};

export type PersistedOperatorConnectionInput = {
  provider_id: string;
  display_name: string;
  owner: "operator" | "isolated_cook" | "hosted_runner";
  auth: { state: string };
};

/**
 * Merges live non-isolated catalog entries from `prefs.builder_providers` with
 * persisted operator connections omitted from the live catalog (such as a
 * disconnected OpenRouter usage-source connection) so operator reconnect and
 * disconnect actions remain accessible in the UI.
 */
export function mergeHostInteractiveProviders(
  builderProviders: readonly HostInteractiveProviderInput[] | null | undefined,
  connections: readonly PersistedOperatorConnectionInput[] | null | undefined,
): HostInteractiveProviderInput[] {
  const catalog = (builderProviders ?? []).filter((entry) => !entry.isolated);
  const seen = new Set(catalog.map((entry) => entry.provider));
  const extra: HostInteractiveProviderInput[] = [];
  for (const conn of connections ?? []) {
    if (conn.owner !== "operator" || seen.has(conn.provider_id)) continue;
    seen.add(conn.provider_id);
    const connected = conn.auth.state === "connected";
    extra.push({
      provider: conn.provider_id,
      label: conn.display_name,
      available: connected,
      isolated: false,
      status: connected ? "available" : "unavailable",
    });
  }
  return [...catalog, ...extra];
}

export type InlineSecretWorkflowGuidance =
  | { kind: "allow_inline_secret" }
  | {
      kind: "local_workflow_required";
      message: string;
      command: string;
      canReconnectFromPaseo: boolean;
      targetProviderId: string;
    };

/**
 * Checks whether the server advertises an authorized in-band credential writer
 * (independently of `replacement_behavior`) before collecting any raw secret in
 * the UI. Absent or unknown capability fails closed to the local host workflow.
 */
export function inlineSecretWorkflowGuidance(
  plan: { targetProviderId: string },
  credentialWriterAvailable: boolean | null | undefined,
): InlineSecretWorkflowGuidance {
  if (credentialWriterAvailable === true) {
    return { kind: "allow_inline_secret" };
  }
  const target = plan.targetProviderId;
  if (target.startsWith("kitchen-")) {
    const slug = target.slice("kitchen-".length);
    return {
      kind: "local_workflow_required",
      message:
        "No authorized credential writer is configured on this host. Install or rotate this isolated cook credential on the builder host, then verify it.",
      command: `order-up-cook-login ${slug} && order-up provider verify ${target}`,
      canReconnectFromPaseo: false,
      targetProviderId: target,
    };
  }
  return {
    kind: "local_workflow_required",
    message:
      "No authorized credential writer is configured on this host. Update your local operator key file or environment variable, then reconnect from live Paseo status.",
    command: `order-up provider verify ${target}`,
    canReconnectFromPaseo: true,
    targetProviderId: target,
  };
}

export interface InlineSecretCapabilitySnapshot {
  reachable: boolean;
  read_only?: boolean | null;
  host_mode?: "local_builder" | "ghost_kitchen_remote" | null;
  credential_writer_available?: boolean | null;
  errorMessage?: string | null;
  health?: { controller_live?: boolean | null } | null;
}

/**
 * Maps trusted `VerificationFailureCategory` enum values to fixed, secret-free
 * guidance so raw server failure strings can never echo an opaque credential
 * into notices, provider cards, or the connect drawer.
 */
export function safeVerificationFailureMessage(
  category: string | null | undefined,
  credentialSaved = true,
): string {
  if (!credentialSaved) {
    switch (category) {
      case "auth_expired":
        return "Coding verification failed: the provider rejected or expired the session. Reconnect or replace the credential.";
      case "quota_exhausted":
        return "Coding verification failed: the provider reported exhausted quota. Retry verification when quota resets.";
      case "model_unavailable":
        return "Coding verification failed: the selected verification model was unavailable. Retry verification with another configured model.";
      case "proxy_outage":
        return "Coding verification failed: the isolated cook proxy could not be reached. Retry verification once connectivity recovers.";
      case "incompatible_client":
        return "Coding verification failed: the provider CLI version on this host was incompatible.";
      case "sandbox_config_error":
        return "Coding verification failed: the isolated cook sandbox configuration failed.";
      case "probe_timeout":
        return "Coding verification failed: coding verification timed out before completing. Retry verification.";
      default:
        return "Coding verification failed. Check provider authentication and host configuration, then retry.";
    }
  }
  switch (category) {
    case "auth_expired":
      return "Credential saved, but the provider rejected or expired the session during verification. Replace the credential or retry verification.";
    case "quota_exhausted":
      return "Credential saved, but the provider reported exhausted quota during verification. Retry verification when quota resets.";
    case "model_unavailable":
      return "Credential saved, but the selected verification model was unavailable. Retry verification with another configured model.";
    case "proxy_outage":
      return "Credential saved, but the isolated cook proxy could not be reached during verification. Retry verification once connectivity recovers.";
    case "incompatible_client":
      return "Credential saved, but the provider CLI version on this host was incompatible during verification.";
    case "sandbox_config_error":
      return "Credential saved, but the isolated cook sandbox configuration failed during verification.";
    case "probe_timeout":
      return "Credential saved, but coding verification timed out before completing. Retry verification without re-entering credentials.";
    default:
      return "Credential saved, but coding verification failed. Retry verification or replace the credential.";
  }
}

export interface ConnectDrawerControlState {
  toggleConnectDisabled: boolean;
  closeVerifyingDisabled: boolean;
  checkVerifyingDisabled: boolean;
  selectorDisabled: boolean;
  retryActionsDisabled: boolean;
  secretInputEditable: boolean;
  verifyToggleDisabled: boolean;
  saveDisabled: boolean;
  cancelInputDisabled: boolean;
  desktopCloseDisabled: boolean;
  cardConnectDisabled: boolean;
}

/**
 * Computes control enablement for the provider connect toolbar and drawer.
 *
 * While bounded `verifying` status reconciliation is polling (`connectBusy`
 * with `activeOnboardingState === "verifying"`), both the verifying drawer
 * `Close` button and toolbar `Close connect` button stay enabled so users can
 * cancel local polling immediately without waiting for all attempts to end.
 */
export function connectDrawerControlState(options: {
  connectOpen: boolean;
  connectBusy: boolean;
  activeOnboardingState: string | null | undefined;
}): ConnectDrawerControlState {
  const canCancelVerifyingLocally =
    options.connectOpen && options.activeOnboardingState === "verifying";
  return {
    toggleConnectDisabled: options.connectBusy && !canCancelVerifyingLocally,
    closeVerifyingDisabled: false,
    checkVerifyingDisabled: options.connectBusy,
    selectorDisabled: options.connectBusy,
    retryActionsDisabled: options.connectBusy,
    secretInputEditable: !options.connectBusy,
    verifyToggleDisabled: options.connectBusy,
    saveDisabled: options.connectBusy,
    cancelInputDisabled: options.connectBusy,
    desktopCloseDisabled: options.connectBusy,
    cardConnectDisabled: options.connectBusy,
  };
}

/**
 * Returns `true` ONLY while the current provider snapshot, query health, and
 * drawer selection actively permit inline secret entry. Any transition to
 * `false` (writer removal, read-only mode, unreachable server, background
 * refresh error, host mode switch, verifying/retryable session, or drawer
 * close) must immediately clear any typed secret from client state.
 */
export function canAcceptInlineSecretInput(options: {
  connectOpen: boolean;
  data: InlineSecretCapabilitySnapshot | null | undefined;
  hasPrefs: boolean;
  queryError: boolean;
  planMode: "ghost_kitchen" | "inline_secret" | "desktop_cli";
  activeOnboardingState?: string | null;
}): boolean {
  if (!options.connectOpen) return false;
  if (options.queryError) return false;
  if (!options.data || options.data.reachable !== true || !options.hasPrefs) return false;
  if (options.data.read_only !== false || options.data.health?.controller_live !== true) {
    return false;
  }
  if (options.data.host_mode === "ghost_kitchen_remote") return false;
  if (options.data.credential_writer_available !== true) return false;
  if (options.planMode !== "inline_secret") return false;
  if (
    options.activeOnboardingState === "credential_saved_failed_verify" ||
    options.activeOnboardingState === "verifying"
  ) {
    return false;
  }
  return true;
}

export interface InlineSecretOnboardingSession {
  session_id: string;
  state: string;
  provider_id?: string;
  mechanism?: string;
  uses?: readonly string[];
  expires_at?: number;
}

export interface InlineSecretOnboardingRpcResult<
  TSession extends InlineSecretOnboardingSession = InlineSecretOnboardingSession,
> {
  ok: boolean;
  errorMessage?: string | null;
  session: TSession | null;
}

export interface ExecuteInlineSecretOnboardingResult<
  TSession extends InlineSecretOnboardingSession = InlineSecretOnboardingSession,
> {
  ok: boolean;
  cancelled?: boolean;
  notice: string | null;
  session: TSession | null;
  invalidateProviders: boolean;
}

function sameStringSet(
  left: readonly string[] | undefined,
  right: readonly string[],
): boolean {
  if (!left || left.length !== right.length) return false;
  const sortedLeft = [...left].sort();
  const sortedRight = [...right].sort();
  return sortedLeft.every((val, idx) => val === sortedRight[idx]);
}

function isReusableAwaitingSession(
  session: InlineSecretOnboardingSession | null,
  plan: { targetProviderId: string; mechanism: string },
  uses: readonly string[],
  nowUnixSecs: number,
): boolean {
  if (!session || session.state !== "awaiting_user") return false;
  if (session.provider_id !== plan.targetProviderId) return false;
  if (session.mechanism !== plan.mechanism) return false;
  if (!sameStringSet(session.uses, uses)) return false;
  if (typeof session.expires_at === "number" && session.expires_at <= nowUnixSecs + 10) {
    return false;
  }
  return true;
}

/**
 * Orchestrates inline secret onboarding and secret-free verification retries.
 *
 * - When `retryOnly` is `true`, submits only `retry_verification: true` without
 *   revalidating writer capability or transmitting any secret, preserving
 *   secret-free retries even if writer availability later changes or refresh fails.
 * - When `retryOnly` is `false`, revalidates live provider capability BEFORE
 *   calling `startOnboarding` or `submitOnboarding` (because `order-up-server`
 *   permits starting onboarding sessions even without a credential writer). Any
 *   refresh error, unreachable snapshot, read-only/remote host state, or
 *   non-`true` `credential_writer_available` fails closed without starting a
 *   session or transmitting the secret (and cleans up any dangling awaiting
 *   session).
 * - If an earlier submit failed on a matching unexpired `awaiting_user` session,
 *   reuses that session instead of triggering a duplicate-session 409; expired
 *   or mismatched awaiting sessions are cancelled before starting a new one.
 * - Checks `isCancelled()` after async boundaries so closing the drawer or
 *   switching provider/purpose mid-flight never submits a stale captured secret.
 */
export async function executeInlineSecretOnboarding<
  TSession extends InlineSecretOnboardingSession,
  TUse extends string,
  TMechanism extends string,
>(options: {
  plan: {
    targetProviderId: string;
    mechanism: TMechanism;
    title: string;
    allowVerifyAfterSave: boolean;
  };
  retryOnly: boolean;
  secret: string;
  uses: TUse[];
  verifyCoding: boolean;
  activeSession: TSession | null;
  revalidateProviders: () => Promise<InlineSecretCapabilitySnapshot>;
  startOnboarding: (input: {
    provider_id: string;
    uses: TUse[];
    mechanism: TMechanism;
  }) => Promise<InlineSecretOnboardingRpcResult<TSession>>;
  submitOnboarding: (input: {
    session_id: string;
    api_key?: string;
    retry_verification?: boolean;
    verify_coding: boolean;
  }) => Promise<InlineSecretOnboardingRpcResult<TSession>>;
  getOnboarding?: (sessionId: string) => Promise<InlineSecretOnboardingRpcResult<TSession>>;
  cancelOnboarding?: (sessionId: string) => Promise<unknown>;
  isCancelled?: () => boolean;
  signal?: AbortSignal;
  nowUnixSecs?: () => number;
  maxVerifyingPolls?: number;
  verifyingPollDelayMs?: number;
  sleep?: (ms: number) => Promise<void>;
  onSessionStarted?: (session: TSession) => void;
  onSessionChange?: (session: TSession | null) => void;
  onSubmitStart?: (session: TSession) => void;
}): Promise<ExecuteInlineSecretOnboardingResult<TSession>> {
  const cancelledNow = (): boolean =>
    Boolean(options.isCancelled?.() || options.signal?.aborted);

  const cancelBestEffort = async (sessionId: string) => {
    if (!options.cancelOnboarding) return;
    try {
      await options.cancelOnboarding(sessionId);
    } catch {
      // Session may already be terminal or unreachable.
    }
  };

  const finish = (
    result: ExecuteInlineSecretOnboardingResult<TSession>,
  ): ExecuteInlineSecretOnboardingResult<TSession> => {
    if (!cancelledNow()) {
      options.onSessionChange?.(result.session);
    }
    return result;
  };

  const abortCancelled = async (
    danglingSession: InlineSecretOnboardingSession | null,
    invalidateProviders: boolean,
  ): Promise<ExecuteInlineSecretOnboardingResult<TSession>> => {
    if (danglingSession?.state === "awaiting_user") {
      await cancelBestEffort(danglingSession.session_id);
    }
    return {
      ok: false,
      cancelled: true,
      notice: null,
      session: null,
      invalidateProviders,
    };
  };

  const capabilityAllowsSecretSubmit = (
    latest: InlineSecretCapabilitySnapshot | null | undefined,
  ): boolean =>
    Boolean(
      latest &&
        latest.reachable === true &&
        latest.read_only === false &&
        latest.health?.controller_live === true &&
        latest.host_mode !== "ghost_kitchen_remote" &&
        latest.credential_writer_available === true,
    );

  const sessionFailureCategory = (s: TSession): string | null | undefined =>
    (s as { failure?: { category?: string | null } }).failure?.category;

  const fixedSubmitFailureNotice = options.retryOnly
    ? "Verification retry failed. Check provider status or try again."
    : "Could not save provider credential. Check the credential and try again.";

  const awaitWithAbort = <T,>(
    promise: Promise<T>,
  ): Promise<{ aborted: true } | { aborted: false; value: T }> => {
    if (cancelledNow()) {
      void promise.catch(() => {});
      return Promise.resolve({ aborted: true });
    }
    const signal = options.signal;
    if (!signal) {
      return promise.then((value) => ({ aborted: false as const, value }));
    }
    return new Promise((resolve, reject) => {
      let settled = false;
      const onAbort = () => {
        if (settled) return;
        settled = true;
        resolve({ aborted: true });
      };
      signal.addEventListener("abort", onAbort, { once: true });
      promise.then(
        (value) => {
          if (settled) return;
          settled = true;
          signal.removeEventListener("abort", onAbort);
          resolve({ aborted: false, value });
        },
        (err) => {
          if (settled) return;
          settled = true;
          signal.removeEventListener("abort", onAbort);
          reject(err);
        },
      );
    });
  };

  const pollVerifyingOutcome = async (
    initialVerifying: TSession,
  ): Promise<
    | { kind: "cancelled" }
    | { kind: "settled"; session: TSession }
  > => {
    let current = initialVerifying;
    if (!cancelledNow()) {
      options.onSessionChange?.(current);
    }
    if (!options.getOnboarding) {
      return { kind: "settled", session: current };
    }
    const maxPolls = options.maxVerifyingPolls ?? 15;
    const delayMs = options.verifyingPollDelayMs ?? 2000;
    const sleepFn =
      options.sleep ??
      ((ms: number) =>
        new Promise<void>((resolve) => {
          if (cancelledNow()) {
            resolve();
            return;
          }
          const signal = options.signal;
          const onAbort = () => {
            clearTimeout(timer);
            resolve();
          };
          const timer = setTimeout(() => {
            signal?.removeEventListener("abort", onAbort);
            resolve();
          }, ms);
          signal?.addEventListener("abort", onAbort, { once: true });
        }));

    for (let attempt = 0; attempt < maxPolls; attempt++) {
      if (cancelledNow()) {
        return { kind: "cancelled" };
      }
      if (delayMs > 0) {
        await sleepFn(delayMs);
      } else {
        await sleepFn(0);
      }
      if (cancelledNow()) {
        return { kind: "cancelled" };
      }
      try {
        const fetchedRes = await awaitWithAbort(options.getOnboarding(current.session_id));
        if (fetchedRes.aborted || cancelledNow()) {
          return { kind: "cancelled" };
        }
        const fetched = fetchedRes.value;
        if (fetched.ok && fetched.session) {
          current = fetched.session;
          if (current.state !== "verifying") {
            return { kind: "settled", session: current };
          }
        }
      } catch {
        if (cancelledNow()) {
          return { kind: "cancelled" };
        }
      }
    }
    return { kind: "settled", session: current };
  };

  const resolveReconciledSession = async (
    reconciled: TSession | null,
    originSession: TSession,
    failureNotice: string,
  ): Promise<ExecuteInlineSecretOnboardingResult<TSession>> => {
    let settled = reconciled;
    if (settled?.state === "verifying") {
      const polled = await pollVerifyingOutcome(settled);
      if (polled.kind === "cancelled") {
        return abortCancelled(null, true);
      }
      settled = polled.session;
    }

    if (settled?.state === "ready") {
      return finish({
        ok: true,
        notice: `${options.plan.title} connected.`,
        session: settled,
        invalidateProviders: true,
      });
    }
    if (settled?.state === "credential_saved_failed_verify") {
      return finish({
        ok: true,
        notice: safeVerificationFailureMessage(sessionFailureCategory(settled)),
        session: settled,
        invalidateProviders: true,
      });
    }
    if (settled?.state === "verifying") {
      return finish({
        ok: false,
        notice:
          "Verification is still running on order-up-server. Check verification status again without re-entering credentials.",
        session: settled,
        invalidateProviders: true,
      });
    }

    if (options.retryOnly) {
      return finish({
        ok: false,
        notice: failureNotice,
        session: settled ? null : originSession,
        invalidateProviders: true,
      });
    }

    if (settled?.state === "awaiting_user") {
      let writerStillPermitted = false;
      try {
        const refreshed = await options.revalidateProviders();
        if (cancelledNow()) {
          return abortCancelled(settled, true);
        }
        writerStillPermitted = capabilityAllowsSecretSubmit(refreshed);
      } catch {
        if (cancelledNow()) {
          return abortCancelled(settled, true);
        }
        writerStillPermitted = false;
      }
      if (!writerStillPermitted) {
        await cancelBestEffort(settled.session_id);
        const guidance = inlineSecretWorkflowGuidance(options.plan, false);
        const blockedNotice =
          guidance.kind === "local_workflow_required"
            ? `${guidance.message} No secret was sent.`
            : "No authorized credential writer is configured on this host; no secret was sent.";
        return finish({
          ok: false,
          notice: blockedNotice,
          session: null,
          invalidateProviders: true,
        });
      }
      return finish({
        ok: false,
        notice: failureNotice,
        session: settled,
        invalidateProviders: true,
      });
    }

    if (!settled && originSession.state === "awaiting_user") {
      await cancelBestEffort(originSession.session_id);
    }
    return finish({
      ok: false,
      notice: failureNotice,
      session: null,
      invalidateProviders: true,
    });
  };

  let session = options.activeSession;
  if (!options.retryOnly) {
    let latest: InlineSecretCapabilitySnapshot;
    try {
      latest = await options.revalidateProviders();
    } catch {
      if (cancelledNow()) {
        return abortCancelled(session, false);
      }
      if (session?.state === "awaiting_user") {
        await cancelBestEffort(session.session_id);
        session = null;
      }
      return finish({
        ok: false,
        notice:
          "Could not confirm credential writer availability; no secret was sent. Refresh provider status and try again.",
        session,
        invalidateProviders: true,
      });
    }
    if (cancelledNow()) {
      return abortCancelled(session, false);
    }
    if (!latest || latest.reachable !== true) {
      if (session?.state === "awaiting_user") {
        await cancelBestEffort(session.session_id);
        session = null;
      }
      return finish({
        ok: false,
        notice: latest?.errorMessage
          ? `${latest.errorMessage} No secret was sent.`
          : "Could not confirm credential writer availability; no secret was sent.",
        session,
        invalidateProviders: false,
      });
    }
    if (latest.read_only !== false || latest.health?.controller_live !== true) {
      if (session?.state === "awaiting_user") {
        await cancelBestEffort(session.session_id);
        session = null;
      }
      return finish({
        ok: false,
        notice: "Provider settings are currently read-only; no secret was sent.",
        session,
        invalidateProviders: false,
      });
    }
    if (latest.host_mode === "ghost_kitchen_remote") {
      if (session?.state === "awaiting_user") {
        await cancelBestEffort(session.session_id);
        session = null;
      }
      return finish({
        ok: false,
        notice:
          "This host runs in Ghost Kitchen remote mode; connect hosted accounts through Ghost Kitchen Setup. No secret was sent.",
        session,
        invalidateProviders: false,
      });
    }
    if (latest.credential_writer_available !== true) {
      if (session?.state === "awaiting_user") {
        await cancelBestEffort(session.session_id);
        session = null;
      }
      const guidance = inlineSecretWorkflowGuidance(options.plan, false);
      const message =
        guidance.kind === "local_workflow_required"
          ? `${guidance.message} No secret was sent.`
          : "No authorized credential writer is configured on this host; no secret was sent.";
      return finish({
        ok: false,
        notice: message,
        session,
        invalidateProviders: false,
      });
    }

    const nowSecs = (options.nowUnixSecs ?? (() => Math.floor(Date.now() / 1000)))();
    if (!isReusableAwaitingSession(session, options.plan, options.uses, nowSecs)) {
      if (session?.state === "awaiting_user") {
        await cancelBestEffort(session.session_id);
        session = null;
      }
      if (cancelledNow()) {
        return abortCancelled(session, false);
      }
      let started: InlineSecretOnboardingRpcResult<TSession>;
      try {
        started = await options.startOnboarding({
          provider_id: options.plan.targetProviderId,
          uses: options.uses,
          mechanism: options.plan.mechanism,
        });
      } catch {
        if (cancelledNow()) {
          return abortCancelled(session, false);
        }
        return finish({
          ok: false,
          notice: "Could not reach order-up-server to start provider connection; no secret was sent.",
          session: null,
          invalidateProviders: true,
        });
      }
      if (cancelledNow()) {
        return abortCancelled(started.ok && started.session ? started.session : session, false);
      }
      if (!started.ok || !started.session) {
        return finish({
          ok: false,
          notice: started.errorMessage ?? "Could not start provider connection.",
          session: null,
          invalidateProviders: true,
        });
      }
      session = started.session;
      options.onSessionStarted?.(session);
      options.onSessionChange?.(session);
    }
  }

  if (cancelledNow()) {
    return abortCancelled(session, false);
  }
  if (!session) {
    return finish({ ok: false, notice: null, session: null, invalidateProviders: false });
  }

  // Secret-free status check on an already-`verifying` session: poll bounded
  // status without calling `submitOnboarding` or resubmitting any secret.
  if (options.retryOnly && session.state === "verifying") {
    return resolveReconciledSession(session, session, fixedSubmitFailureNotice);
  }

  let submitted: InlineSecretOnboardingRpcResult<TSession>;
  let submitThrew = false;
  options.onSubmitStart?.(session);
  try {
    const submittedRes = await awaitWithAbort(
      options.submitOnboarding({
        session_id: session.session_id,
        ...(options.retryOnly ? { retry_verification: true } : { api_key: options.secret }),
        verify_coding: !options.retryOnly && options.plan.allowVerifyAfterSave && options.verifyCoding,
      }),
    );
    if (submittedRes.aborted || cancelledNow()) {
      // Once submission has begun, server state is unknown (and may already be
      // `verifying`), so cancel locally without awaiting or issuing `/cancel`.
      return abortCancelled(null, true);
    }
    submitted = submittedRes.value;
  } catch {
    submitThrew = true;
    submitted = {
      ok: false,
      errorMessage: null,
      session: null,
    };
  }
  if (cancelledNow()) {
    return abortCancelled(null, true);
  }
  if (!submitted.ok || !submitted.session) {
    const safeFailureNotice = submitThrew
      ? options.retryOnly
        ? "Could not reach order-up-server to retry provider verification."
        : "Could not reach order-up-server to save provider credential."
      : fixedSubmitFailureNotice;
    // Reconcile server-side session state after an unsuccessful or rejected
    // submit: the server may have transitioned to `verifying`, `ready`,
    // `credential_saved_failed_verify`, `failed`, `expired`, or `cancelled`.
    // Never surface arbitrary server error text (which could echo an opaque
    // credential without a recognizable prefix) and never resubmit the secret.
    let reconciled: TSession | null = null;
    if (options.getOnboarding) {
      try {
        const fetchedRes = await awaitWithAbort(options.getOnboarding(session.session_id));
        if (fetchedRes.aborted || cancelledNow()) {
          // Return immediate local cancellation without awaiting `/cancel`:
          // after an unsuccessful submit, server state is unknown (and may
          // already be `verifying`), so calling `/cancel` could block completion
          // or attempt to cancel a verifying session.
          return abortCancelled(null, true);
        }
        const fetched = fetchedRes.value;
        if (fetched.ok && fetched.session) {
          reconciled = fetched.session;
        }
      } catch {
        if (cancelledNow()) {
          return abortCancelled(null, true);
        }
      }
    }

    return resolveReconciledSession(reconciled, session, safeFailureNotice);
  }

  if (submitted.session.state === "verifying") {
    return resolveReconciledSession(submitted.session, session, fixedSubmitFailureNotice);
  }

  let notice: string | null = null;
  if (submitted.session.state === "ready") {
    notice = `${options.plan.title} connected.`;
  } else if (submitted.session.state === "credential_saved_failed_verify") {
    notice = safeVerificationFailureMessage(sessionFailureCategory(submitted.session));
  }
  return finish({
    ok: true,
    notice,
    session: submitted.session,
    invalidateProviders: true,
  });
}
