import { type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { Pressable, Text, TextInput, View } from "react-native";
import {
  useAgents,
  useRpc,
  type PluginScreenProps,
} from "@getpaseo/plugin/client";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  kitchenRpc,
  type AgentPreferences,
  type BuilderProviderEntry,
  type EffectiveActor,
} from "../shared/contracts";
import {
  findModelPerformance,
  formatPctValue,
  orderUpModelsPerformance,
  orderUpProviderDisconnect,
  orderUpProviderOnboardingCancel,
  orderUpProviderOnboardingGet,
  orderUpProviderOnboardingStart,
  orderUpProviderOnboardingSubmit,
  orderUpProviderVerify,
  orderUpProviders,
  type ConnectionUse,
  type ModelPerformanceRow,
  type PersistedOnboardingSession,
  type ProviderConnectionSnapshot,
} from "../shared/ops-api";
import { decodeAgents, encodeAgentGroup } from "./andon-view";
import { rank, working } from "./board-view";
import { ChitDivider, HEAT_LAMP_TINT, passBrassText } from "./pass-ui";
import { AutomationSchedulePanel } from "./self-correction-panel";
import {
  billingScopeLabel,
  canAcceptInlineSecretInput,
  connectDrawerControlState,
  connectionAuthBadge,
  connectionUsageSummary,
  connectionVerificationBadge,
  executeInlineSecretOnboarding,
  formatProviderModel,
  formatUsageBalance,
  independenceLabel,
  inlineSecretWorkflowGuidance,
  interactiveProviderStatus,
  mergeHostInteractiveProviders,
  normalizedProviderDisplayName,
  providerFamilyLabel,
  providerHeaderFamilyLabel,
  providerLiveStatusSpec,
  providerModelSummary,
  providerOnboardingPlan,
  safeVerificationFailureMessage,
  type LiveStatusTone,
} from "./provider-format";

type Colors = PluginScreenProps["theme"]["colors"];

function cleanRpcError(raw: string): string {
  return raw
    .replace(/^Request failed:\s*/i, "")
    .replace(/\s+requestType=\S+/g, "")
    .replace(/\s+code=\S+/g, "")
    .trim();
}

function liveToneColor(tone: LiveStatusTone, c: Colors): string {
  switch (tone) {
    case "success":
      return c.statusSuccess;
    case "warning":
      return c.statusWarning;
    case "danger":
      return c.statusDanger;
    default:
      return c.foregroundMuted;
  }
}

function slugFamily(modelId: string): string | null {
  const lower = modelId.trim().toLowerCase();
  if (!lower) return null;
  if (lower.startsWith("claude")) return "anthropic";
  if (lower.startsWith("gpt-") || lower.startsWith("o1") || lower.startsWith("o3") || lower.startsWith("o4")) {
    return "openai";
  }
  if (lower.startsWith("gemini")) return "google";
  if (lower.includes("/")) {
    const clean = lower.replace(/^openrouter\//, "");
    const vendor = clean.split("/")[0]?.trim();
    if (vendor) return vendor;
  }
  return null;
}

function StatusPill({
  label,
  color,
  c,
}: {
  label: string;
  color: string;
  c: Colors;
}) {
  return (
    <View
      style={{
        paddingHorizontal: 7,
        paddingVertical: 2,
        borderRadius: 6,
        borderWidth: 1,
        borderColor: color,
        backgroundColor: c.surface2,
        marginRight: 6,
        marginBottom: 4,
        maxWidth: "100%",
        flexShrink: 1,
      }}
    >
      <Text numberOfLines={1} style={{ color, fontSize: 11, fontWeight: "700" }}>
        {label}
      </Text>
    </View>
  );
}

function ActionChip({
  label,
  onPress,
  disabled = false,
  selected = false,
  expanded,
  tone = "subtle",
  c,
}: {
  label: string;
  onPress: () => void;
  disabled?: boolean;
  selected?: boolean;
  expanded?: boolean;
  tone?: "primary" | "subtle" | "ghost";
  c: Colors;
}) {
  const bg =
    tone === "primary"
      ? c.accent
      : selected
        ? c.surface2
        : tone === "ghost"
          ? "transparent"
          : c.surface2;
  const fg = tone === "primary" ? c.accentForeground : c.foreground;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityState={{
        disabled,
        selected: selected || undefined,
        ...(expanded !== undefined ? { expanded } : {}),
      }}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => ({
        minHeight: 44,
        minWidth: 44,
        justifyContent: "center",
        paddingHorizontal: 11,
        paddingVertical: 6,
        borderRadius: 7,
        marginRight: 6,
        marginTop: 5,
        maxWidth: "100%",
        flexShrink: 1,
        backgroundColor: bg,
        borderWidth: 1,
        borderColor: selected || tone === "primary" ? c.accent : c.border,
        opacity: disabled ? 0.52 : pressed ? 0.72 : 1,
      })}
    >
      <Text
        numberOfLines={1}
        style={{
          color: fg,
          fontSize: 12.5,
          fontWeight: selected || tone === "primary" ? "700" : "600",
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
}

function AssignmentTile({
  eyebrow,
  actor,
  error,
  overrideProvider,
  policyNote,
  onClearOverride,
  disabled,
  readOnly = false,
  compact,
  c,
}: {
  eyebrow: string;
  actor: EffectiveActor | null | undefined;
  error: string | null | undefined;
  overrideProvider: string | null | undefined;
  policyNote?: string | null;
  onClearOverride?: () => void;
  disabled: boolean;
  readOnly?: boolean;
  compact: boolean;
  c: Colors;
}) {
  const borderAccent = error
    ? c.statusDanger
    : actor
      ? c.accent
      : c.border;
  const displayName = actor
    ? normalizedProviderDisplayName(actor.provider, actor.label)
    : null;
  const ind = independenceLabel(actor?.independence);

  return (
    <View
      style={{
        flex: 1,
        minWidth: compact ? "100%" : 220,
        backgroundColor: error ? HEAT_LAMP_TINT : c.surface1,
        borderRadius: 10,
        padding: 11,
        marginRight: compact ? 0 : 8,
        marginBottom: 8,
        borderWidth: 1,
        borderTopWidth: 3,
        borderColor: error ? c.statusDanger : c.border,
        borderTopColor: borderAccent,
      }}
    >
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
        <Text
          style={{
            color: c.foregroundMuted,
            fontSize: 10.5,
            fontWeight: "700",
            letterSpacing: 0.6,
          }}
        >
          {eyebrow}
        </Text>
        {overrideProvider && (
          <Text style={{ color: passBrassText(c), fontSize: 10.5, fontWeight: "700" }}>PINNED</Text>
        )}
      </View>

      {actor ? (
        <>
          <Text
            numberOfLines={1}
            style={{ color: c.foreground, fontSize: 15, fontWeight: "700", marginTop: 4 }}
          >
            {displayName}
          </Text>
          <Text
            numberOfLines={1}
            style={{ color: c.accent, fontSize: 12.5, fontWeight: "600", marginTop: 1 }}
          >
            {actor.model}
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 3 }}>
            {[
              actor.family ? `family ${actor.family}` : null,
              ind,
              policyNote,
            ]
              .filter(Boolean)
              .join(" · ") || "Active route"}
          </Text>
        </>
      ) : (
        <>
          <Text
            style={{
              color: error ? c.statusDanger : c.foregroundMuted,
              fontSize: 13.5,
              fontWeight: "700",
              marginTop: 4,
            }}
          >
            {error ? "Unavailable" : "Not configured"}
          </Text>
          <Text
            numberOfLines={3}
            style={{
              color: error ? c.statusDanger : c.foregroundMuted,
              fontSize: 11.5,
              marginTop: 2,
            }}
          >
            {error ?? policyNote ?? (readOnly
              ? "Read-only host — start order-up-server with --read-write and confirm /ready."
              : "Enable an eligible provider below.")}
          </Text>
        </>
      )}

      {overrideProvider && onClearOverride && (
        <View style={{ marginTop: 4 }}>
          <ActionChip
            label="Use automatic order"
            tone="ghost"
            disabled={disabled}
            onPress={onClearOverride}
            c={c}
          />
        </View>
      )}
    </View>
  );
}

function InlinePerfStrip({
  perf,
  onOpenEvals,
  c,
}: {
  perf: ModelPerformanceRow | null;
  onOpenEvals?: () => void;
  c: Colors;
}) {
  if (!perf) return null;
  const pills: Array<{ label: string; color: string }> = [];
  if (perf.coding_runs > 0) {
    const rate = perf.coding_pass_rate_pct;
    pills.push({
      label: `Coding ${formatPctValue(rate)} (${perf.coding_verified}/${perf.coding_runs})`,
      color:
        rate == null
          ? c.foregroundMuted
          : rate >= 80
            ? c.statusSuccess
            : rate >= 60
              ? c.statusWarning
              : c.statusDanger,
    });
  }
  if (perf.gates > 0) {
    const rate = perf.gate_pass_rate_pct;
    pills.push({
      label: `Gates ${formatPctValue(rate)} (${perf.gates})`,
      color:
        rate == null
          ? c.foregroundMuted
          : rate >= 80
            ? c.statusSuccess
            : rate >= 60
              ? c.statusWarning
              : c.statusDanger,
    });
  }
  if (perf.latest_review_eval) {
    const rev = perf.latest_review_eval;
    const clean = rev.false_holds === 0 && rev.defects_passed === 0 && rev.errors === 0;
    pills.push({
      label: `RevEval ${rev.false_holds} FH · ${rev.defects_passed} miss`,
      color: clean ? c.statusSuccess : rev.defects_passed > 0 ? c.statusDanger : c.statusWarning,
    });
  }
  if (perf.latest_benchmark) {
    const b = perf.latest_benchmark;
    pills.push({
      label: `Bench ${formatPctValue(b.pass_rate_pct)} (${b.passed}/${b.trials})`,
      color:
        b.pass_rate_pct >= 80
          ? c.statusSuccess
          : b.pass_rate_pct >= 50
            ? c.statusWarning
            : c.statusDanger,
    });
  }
  if (pills.length === 0) return null;

  return (
    <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 6 }}>
      {pills.map((pill) => (
        <StatusPill key={pill.label} label={pill.label} color={pill.color} c={c} />
      ))}
      {onOpenEvals && (
        <Pressable
          accessibilityRole="button"
          onPress={onOpenEvals}
          style={({ pressed }) => ({
            minHeight: 44,
            justifyContent: "center",
            paddingHorizontal: 8,
            marginBottom: 4,
            opacity: pressed ? 0.65 : 1,
          })}
        >
          <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
            Full scorecard →
          </Text>
        </Pressable>
      )}
    </View>
  );
}

export function ProvidersView({
  hostId,
  compact,
  openAgent,
  openEvals,
  openWebProviders,
  c,
}: {
  hostId: string;
  compact: boolean;
  openAgent?: (id: string) => void;
  openEvals?: () => void;
  openWebProviders?: () => void;
  c: Colors;
}) {
  const askProviders = useRpc(orderUpProviders);
  const askPerf = useRpc(orderUpModelsPerformance);
  const verifyProviderRpc = useRpc(orderUpProviderVerify);
  const disconnectProviderRpc = useRpc(orderUpProviderDisconnect);
  const startOnboardingRpc = useRpc(orderUpProviderOnboardingStart);
  const getOnboardingRpc = useRpc(orderUpProviderOnboardingGet);
  const submitOnboardingRpc = useRpc(orderUpProviderOnboardingSubmit);
  const cancelOnboardingRpc = useRpc(orderUpProviderOnboardingCancel);
  const kitchen = useRpc(kitchenRpc);
  const cache = useQueryClient();

  const [notice, setNotice] = useState("");
  const [refreshingCatalogs, setRefreshingCatalogs] = useState(false);
  const [verifyingProvider, setVerifyingProvider] = useState<string | null>(null);
  const [disconnectingProvider, setDisconnectingProvider] = useState<string | null>(null);
  const [forceDisconnectConfirm, setForceDisconnectConfirm] = useState<string | null>(null);
  const [connectOpen, setConnectOpen] = useState(false);
  const [connectProviderSlug, setConnectProviderSlug] = useState("maple");
  const [connectUses, setConnectUses] = useState<ConnectionUse[]>(["usage_reporting"]);
  const [connectSecret, setConnectSecret] = useState("");
  const [connectVerifyCoding, setConnectVerifyCoding] = useState(false);
  const [connectBusy, setConnectBusy] = useState(false);
  const [activeOnboarding, setActiveOnboarding] = useState<PersistedOnboardingSession | null>(null);
  const connectAttemptSeqRef = useRef(0);
  const connectAbortRef = useRef<AbortController | null>(null);
  const inFlightRetryOnlyRef = useRef(false);
  // Session ID fenced from automatic `/cancel` once submission has begun until
  // reconciliation confirms the session is still `awaiting_user`.
  const fencedSessionIdRef = useRef<string | null>(null);
  const activeAwaitingSessionIdRef = useRef<string | null>(null);
  const cancelOnboardingRpcRef = useRef(cancelOnboardingRpc);
  cancelOnboardingRpcRef.current = cancelOnboardingRpc;
  activeAwaitingSessionIdRef.current =
    activeOnboarding?.state === "awaiting_user" &&
    activeOnboarding.session_id !== fencedSessionIdRef.current
      ? activeOnboarding.session_id
      : null;
  const [expandedProviders, setExpandedProviders] = useState<Record<string, boolean>>({});
  const [pickerRole, setPickerRole] = useState<Record<string, "coding" | "review">>({});
  const [modelQuery, setModelQuery] = useState<Record<string, string>>({});

  const providersKey = ["order-up.providers", hostId];
  const providersQuery = useQuery({
    queryKey: providersKey,
    queryFn: () => askProviders({ refresh: false }),
    refetchInterval: 30_000,
  });

  const perfQuery = useQuery({
    queryKey: ["order-up.models.performance", hostId, 14, 48],
    queryFn: () => askPerf({ days: 14, hours: 48 }),
    refetchInterval: 60_000,
  });

  const liveAgentGroups = useAgents({
    hosts: [hostId],
    where: (agent) => agent.status !== "closed" && working(agent),
    orderBy: (left, right) => rank(left) - rank(right),
    groupBy: encodeAgentGroup,
  });
  const liveActiveAgents = useMemo(() => decodeAgents(liveAgentGroups), [liveAgentGroups]);

  const mutateAgent = useMutation({
    mutationFn: (input: {
      operation:
        | "enable"
        | "disable"
        | "prefer"
        | "coder"
        | "reviewer"
        | "advisor"
        | "recon"
        | "model"
        | "review_model";
      provider: string | null;
      model?: string | null;
      revision: number;
    }) =>
      kitchen({
        action: "agents",
        revision: input.revision,
        operation: input.operation,
        provider: input.provider,
        model: input.model,
      }),
    onSuccess: (res) => {
      if (res.message) setNotice(res.message);
      void cache.invalidateQueries({ queryKey: providersKey });
    },
    onError: (err: Error) => {
      setNotice(cleanRpcError(err.message));
      void cache.invalidateQueries({ queryKey: providersKey });
    },
  });

  const refreshLiveCatalogs = async () => {
    setRefreshingCatalogs(true);
    setNotice("");
    try {
      const fresh = await askProviders({ refresh: true });
      cache.setQueryData(providersKey, fresh);
      setNotice(fresh.reachable ? "Refreshed live provider statuses, usage & model catalogs (zero model turns)." : fresh.errorMessage ?? "Refresh failed.");
    } catch (err) {
      setNotice(cleanRpcError(err instanceof Error ? err.message : String(err)));
    } finally {
      setRefreshingCatalogs(false);
    }
  };

  const runTargetedVerify = async (providerId: string) => {
    setVerifyingProvider(providerId);
    setNotice("");
    try {
      const res = await verifyProviderRpc({ provider_id: providerId });
      if (!res.ok || !res.connection) {
        setNotice(res.errorMessage ?? `Verification failed for ${providerId}.`);
      } else if (res.connection.verification.state === "passed") {
        setNotice(`${res.connection.display_name} coding verification passed.`);
      } else if (res.connection.verification.state === "failed") {
        setNotice(
          safeVerificationFailureMessage(
            res.connection.verification.category,
            res.connection.verification.credential_saved,
          ),
        );
      } else if (res.connection.auth.state === "connected") {
        setNotice(`${res.connection.display_name} reconnected from live Paseo status.`);
      }
      void cache.invalidateQueries({ queryKey: providersKey });
    } catch (err) {
      setNotice(cleanRpcError(err instanceof Error ? err.message : String(err)));
    } finally {
      setVerifyingProvider(null);
    }
  };

  const runDisconnect = async (providerId: string, force: boolean) => {
    setDisconnectingProvider(providerId);
    setNotice("");
    try {
      const res = await disconnectProviderRpc({ provider_id: providerId, force });
      if (!res.ok || !res.outcome) {
        if (res.conflict && !force) {
          setForceDisconnectConfirm(providerId);
        }
        setNotice(res.errorMessage ?? `Could not disconnect ${providerId}.`);
      } else {
        setForceDisconnectConfirm(null);
        setNotice(res.outcome.effect.disclosure);
      }
    } catch (err) {
      setNotice(
        `${cleanRpcError(err instanceof Error ? err.message : String(err))} Refreshing provider status to confirm current state.`,
      );
    } finally {
      setDisconnectingProvider(null);
      void cache.invalidateQueries({ queryKey: providersKey });
    }
  };

  const toggleConnectUse = (use: ConnectionUse) => {
    setConnectUses((prev) => {
      const exists = prev.includes(use);
      if (exists) {
        const next = prev.filter((item) => item !== use);
        return next.length > 0 ? next : prev;
      }
      return [...prev, use];
    });
  };

  const invalidateConnectAttempt = (cancelExisting: boolean) => {
    connectAttemptSeqRef.current += 1;
    connectAbortRef.current?.abort();
    connectAbortRef.current = null;
    inFlightRetryOnlyRef.current = false;
    setConnectBusy(false);
    setConnectSecret("");
    const awaitingId = activeAwaitingSessionIdRef.current;
    activeAwaitingSessionIdRef.current = null;
    if (cancelExisting && awaitingId) {
      void cancelOnboardingRpcRef.current({ session_id: awaitingId }).catch(() => {});
    }
    setActiveOnboarding(null);
  };

  const openConnectFor = (slug: string, uses: ConnectionUse[]) => {
    if (connectBusy) return;
    invalidateConnectAttempt(true);
    setConnectProviderSlug(slug);
    setConnectUses(uses);
    setConnectOpen(true);
  };

  const applyActiveSession = (next: PersistedOnboardingSession | null) => {
    activeAwaitingSessionIdRef.current =
      next?.state === "awaiting_user" && next.session_id !== fencedSessionIdRef.current
        ? next.session_id
        : null;
    setActiveOnboarding(next);
  };

  const submitInlineSecretOnboarding = async (
    plan: ReturnType<typeof providerOnboardingPlan>,
    retryOnly: boolean,
  ) => {
    connectAbortRef.current?.abort();
    const controller = new AbortController();
    connectAbortRef.current = controller;
    const attemptSeq = ++connectAttemptSeqRef.current;
    const isCancelled = () => connectAttemptSeqRef.current !== attemptSeq || controller.signal.aborted;
    inFlightRetryOnlyRef.current = retryOnly;
    setConnectBusy(true);
    setNotice("");
    const submittedSecret = connectSecret;
    setConnectSecret("");
    let latestRevalidated: typeof providersQuery.data | undefined;
    let revalidationFailed = false;
    try {
      const result = await executeInlineSecretOnboarding({
        plan,
        retryOnly,
        secret: submittedSecret,
        uses: connectUses,
        verifyCoding: connectVerifyCoding,
        activeSession: activeOnboarding,
        revalidateProviders: async () => {
          try {
            const latest = await askProviders({ refresh: false });
            latestRevalidated = latest;
            revalidationFailed = false;
            return latest;
          } catch (err) {
            revalidationFailed = true;
            throw err;
          }
        },
        startOnboarding: (input) => startOnboardingRpc(input),
        getOnboarding: (sessionId) => getOnboardingRpc({ session_id: sessionId }),
        submitOnboarding: (input) => submitOnboardingRpc(input),
        cancelOnboarding: (sessionId) => cancelOnboardingRpcRef.current({ session_id: sessionId }),
        isCancelled,
        signal: controller.signal,
        onSessionChange: (nextSession) => {
          if (!isCancelled()) {
            applyActiveSession(nextSession);
          }
        },
        onSubmitStart: (submittingSession) => {
          fencedSessionIdRef.current = submittingSession.session_id;
          activeAwaitingSessionIdRef.current = null;
        },
      });
      if (isCancelled() || result.cancelled) {
        if (result.invalidateProviders) {
          void cache.invalidateQueries({ queryKey: providersKey });
        }
        return;
      }
      if (
        latestRevalidated !== undefined &&
        (!latestRevalidated.reachable ||
          latestRevalidated.read_only !== false ||
          latestRevalidated.health?.controller_live !== true ||
          latestRevalidated.host_mode === "ghost_kitchen_remote" ||
          latestRevalidated.credential_writer_available !== true)
      ) {
        cache.setQueryData(providersKey, latestRevalidated);
      } else if (revalidationFailed) {
        cache.setQueryData(
          providersKey,
          (prev: typeof providersQuery.data) =>
            prev ? { ...prev, credential_writer_available: false } : prev,
        );
      }
      // Restore cancellable state ONLY when reconciliation confirmed the session
      // is still `awaiting_user` on the server.
      if (
        result.session?.state === "awaiting_user" &&
        fencedSessionIdRef.current === result.session.session_id
      ) {
        fencedSessionIdRef.current = null;
      }
      // Apply unconditionally (never compare against the stale `activeOnboarding`
      // captured at invocation start, which may be `null` before `onSessionChange`
      // wrote an intermediate `awaiting_user` session).
      applyActiveSession(result.session);
      if (result.notice) {
        setNotice(result.notice);
      }
      if (result.invalidateProviders) {
        void cache.invalidateQueries({ queryKey: providersKey });
      }
    } catch {
      if (!isCancelled()) {
        setNotice(
          retryOnly
            ? "Could not reach order-up-server to retry provider verification."
            : "Could not reach order-up-server to save provider credential.",
        );
      }
    } finally {
      if (!isCancelled()) {
        if (connectAbortRef.current === controller) {
          connectAbortRef.current = null;
        }
        setConnectSecret("");
        inFlightRetryOnlyRef.current = false;
        setConnectBusy(false);
      }
    }
  };

  const cancelActiveOnboarding = async () => {
    const current = activeOnboarding;
    const awaitingId = activeAwaitingSessionIdRef.current;
    connectAttemptSeqRef.current += 1;
    connectAbortRef.current?.abort();
    connectAbortRef.current = null;
    inFlightRetryOnlyRef.current = false;
    setConnectBusy(false);
    setConnectSecret("");
    activeAwaitingSessionIdRef.current = null;
    setActiveOnboarding(null);
    setConnectOpen(false);
    const sessionIdToCancel =
      current?.state === "starting" ||
      (current?.state === "awaiting_user" &&
        current.session_id !== fencedSessionIdRef.current)
        ? current.session_id
        : awaitingId;
    if (!sessionIdToCancel) {
      return;
    }
    try {
      await cancelOnboardingRpcRef.current({ session_id: sessionIdToCancel });
    } catch {
      // Session may already be terminal.
    }
  };

  const data = providersQuery.data;
  const prefs: AgentPreferences | null = data?.agents ?? null;
  const perfRows = perfQuery.data?.models ?? [];

  const currentOnboardingPlan = useMemo(
    () =>
      providerOnboardingPlan({
        providerSlug: connectProviderSlug,
        hostMode: data?.host_mode ?? "local_builder",
        uses: connectUses,
      }),
    [connectProviderSlug, data?.host_mode, connectUses],
  );

  const capabilityPermitsInlineEntry = canAcceptInlineSecretInput({
    connectOpen,
    data,
    hasPrefs: Boolean(prefs),
    queryError: providersQuery.isError,
    planMode: currentOnboardingPlan.mode,
    activeOnboardingState: null,
  });

  const inlineSecretInputPermitted = canAcceptInlineSecretInput({
    connectOpen,
    data,
    hasPrefs: Boolean(prefs),
    queryError: providersQuery.isError,
    planMode: currentOnboardingPlan.mode,
    activeOnboardingState: activeOnboarding?.state ?? null,
  });

  useEffect(() => {
    if (!inlineSecretInputPermitted && connectSecret !== "") {
      setConnectSecret("");
    }
  }, [inlineSecretInputPermitted, connectSecret]);

  useEffect(() => {
    if (capabilityPermitsInlineEntry) return;
    // Preserve secret-free retries (`credential_saved_failed_verify`) and active
    // `verifying` status reconciliation when writer availability drops; cancel
    // and clear any capability-blocked `awaiting_user` session and invalidate
    // any in-flight secret submission.
    if (
      inFlightRetryOnlyRef.current ||
      activeOnboarding?.state === "credential_saved_failed_verify" ||
      activeOnboarding?.state === "verifying"
    ) {
      return;
    }
    const awaitingId = activeAwaitingSessionIdRef.current;
    if (awaitingId || connectBusy) {
      connectAttemptSeqRef.current += 1;
      connectAbortRef.current?.abort();
      connectAbortRef.current = null;
      activeAwaitingSessionIdRef.current = null;
      if (connectBusy) {
        setConnectBusy(false);
      }
      if (awaitingId) {
        setActiveOnboarding(null);
        void cancelOnboardingRpcRef.current({ session_id: awaitingId }).catch(() => {});
      } else if (activeOnboarding?.state === "awaiting_user") {
        // Session is fenced (submission already started / outcome unknown):
        // clear UI state locally without issuing `/cancel`.
        setActiveOnboarding(null);
      }
    }
  }, [capabilityPermitsInlineEntry, connectBusy, activeOnboarding?.state]);

  useEffect(
    () => () => {
      connectAttemptSeqRef.current += 1;
      connectAbortRef.current?.abort();
      connectAbortRef.current = null;
      inFlightRetryOnlyRef.current = false;
      const awaitingId = activeAwaitingSessionIdRef.current;
      activeAwaitingSessionIdRef.current = null;
      if (awaitingId) {
        void cancelOnboardingRpcRef.current({ session_id: awaitingId }).catch(() => {});
      }
    },
    [],
  );

  const drawerControls = connectDrawerControlState({
    connectOpen,
    connectBusy,
    activeOnboardingState: activeOnboarding?.state ?? null,
  });

  const activeByProvider = useMemo(() => {
    const map = new Map<string, { count: number; models: string[] }>();
    for (const ag of liveActiveAgents) {
      const key = ag.provider?.trim();
      if (!key) continue;
      const entry = map.get(key) ?? { count: 0, models: [] };
      entry.count += 1;
      if (ag.model && !entry.models.includes(ag.model)) {
        entry.models.push(ag.model);
      }
      map.set(key, entry);
    }
    return map;
  }, [liveActiveAgents]);

  let providersBody: ReactNode;
  if (providersQuery.isLoading && !data) {
    providersBody = (
      <Text style={{ color: c.foregroundMuted, fontSize: 14, marginBottom: 16 }}>
        Loading providers & routing assignments…
      </Text>
    );
  } else if (!data || !data.reachable || !prefs) {
    providersBody = (
      <View
        style={{
          backgroundColor: c.surface1,
          borderRadius: 10,
          padding: 14,
          marginBottom: 16,
          borderWidth: 1,
          borderColor: c.statusWarning,
          borderLeftWidth: 4,
          borderLeftColor: c.statusWarning,
        }}
      >
        <Text style={{ color: c.foreground, fontSize: 15, fontWeight: "700" }}>
          Provider settings unavailable
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 13, marginTop: 4 }}>
          {notice || data?.errorMessage || "Could not reach /api/v1/providers on order-up-server."}
        </Text>
        <ActionChip
          label="Retry"
          onPress={() => {
            void providersQuery.refetch();
          }}
          c={c}
        />
      </View>
    );
  } else {
    const readOnly = data.read_only !== false || data.health?.controller_live !== true;
    const hostMode = data.host_mode ?? "local_builder";
    const usageStale = Boolean(data.usage_stale);
    const credentialWriterAvailable =
      !providersQuery.isError && data.credential_writer_available === true;
    const connections = data.connections ?? [];
    const usageReports = data.usage_reports ?? [];
    const connectionById = new Map<string, ProviderConnectionSnapshot>(
      connections.map((conn) => [conn.provider_id, conn]),
    );
    const onboardingPlan = currentOnboardingPlan;
    const inlineSecretGuidance = inlineSecretWorkflowGuidance(
      onboardingPlan,
      credentialWriterAvailable,
    );
    const disabledSet = new Set(prefs.disabled);
    const enrolledSet = new Set(prefs.enrolled ?? prefs.order);
    const catalogSet = new Set(prefs.catalog_providers ?? []);
    const hostInteractiveProviders: BuilderProviderEntry[] = mergeHostInteractiveProviders(
      prefs.builder_providers,
      connections,
    );
    const readyHostCount = hostInteractiveProviders.filter((e) => e.available).length;
    const nowUnix = Date.now() / 1000;

    const advisorPolicyNote = prefs.advisor_policy
      ? prefs.advisor_policy.enabled
        ? `max ${prefs.advisor_policy.max_calls} calls${prefs.advisor_policy.checkpoints.length ? ` · ${prefs.advisor_policy.checkpoints.join(", ")}` : ""}`
        : "Disabled in policy"
      : null;
    const reconPolicyNote = prefs.recon_policy
      ? prefs.recon_policy.enabled
        ? "Recon active before planning"
        : "Disabled in policy"
      : null;

    const sendOp = (
      operation:
        | "enable"
        | "disable"
        | "prefer"
        | "coder"
        | "reviewer"
        | "advisor"
        | "recon"
        | "model"
        | "review_model",
      provider: string | null,
      model?: string | null,
    ) => {
      setNotice("");
      mutateAgent.mutate({ operation, provider, model, revision: prefs.revision });
    };

    providersBody = (
      <View>
      {/* Toolbar */}
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "center",
          marginBottom: 12,
        }}
      >
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
          <ActionChip
            label={connectOpen ? "Close connect" : "+ Connect provider"}
            tone={connectOpen ? "ghost" : "primary"}
            disabled={drawerControls.toggleConnectDisabled}
            onPress={() => {
              if (connectOpen) {
                void cancelActiveOnboarding();
              } else {
                invalidateConnectAttempt(true);
                setConnectOpen(true);
              }
            }}
            c={c}
          />
          <ActionChip
            label={refreshingCatalogs ? "Refreshing…" : "↻ Refresh status & usage"}
            disabled={refreshingCatalogs}
            onPress={() => {
              void refreshLiveCatalogs();
            }}
            c={c}
          />
          {openEvals && (
            <ActionChip label="Open Evals scorecard →" tone="ghost" onPress={openEvals} c={c} />
          )}
          {hostMode === "ghost_kitchen_remote" && (
            <StatusPill label="Ghost Kitchen remote" color={passBrassText(c)} c={c} />
          )}
          {usageStale && (
            <StatusPill label="Usage stale" color={c.statusWarning} c={c} />
          )}
          {readOnly && (
            <StatusPill
              label={data.read_only !== false ? "Read-only" : "Head Chef offline — view only"}
              color={c.foregroundMuted}
              c={c}
            />
          )}
        </View>
        {openWebProviders && (
          <Pressable
            accessibilityRole="button"
            hitSlop={8}
            onPress={openWebProviders}
            style={({ pressed }) => ({ minHeight: 44, justifyContent: "center", paddingHorizontal: 6, opacity: pressed ? 0.65 : 1 })}
          >
            <Text style={{ color: c.accent, fontSize: 12.5, fontWeight: "600" }}>
              Open web /providers ↗
            </Text>
          </Pressable>
        )}
      </View>

      {!!notice && (
        <View
          style={{
            backgroundColor: c.surface1,
            borderRadius: 8,
            padding: 10,
            marginBottom: 12,
            borderWidth: 1,
            borderColor: c.accent,
            borderLeftWidth: 4,
            borderLeftColor: c.accent,
            flexDirection: "row",
            flexWrap: "wrap",
            justifyContent: "space-between",
            alignItems: "center",
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 12.5, flex: 1, marginRight: 8 }}>
            {notice}
          </Text>
          <Pressable
            accessibilityRole="button"
            onPress={() => setNotice("")}
            style={({ pressed }) => ({ minHeight: 44, minWidth: 44, justifyContent: "center", paddingHorizontal: 8, opacity: pressed ? 0.65 : 1 })}
          >
            <Text style={{ color: c.accent, fontSize: 12.5, fontWeight: "700" }}>Dismiss</Text>
          </Pressable>
        </View>
      )}

      {connectOpen && (
        <View
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 13,
            marginBottom: 14,
            borderWidth: 1,
            borderColor: c.accent,
            borderLeftWidth: 4,
            borderLeftColor: c.accent,
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 14.5, fontWeight: "700" }}>
            Connect provider
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 3 }}>
            Choose a provider and purpose. Only missing sign-in steps are requested; connecting an account never automatically enables autonomous jobs.
          </Text>

          <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700", marginTop: 10 }}>
            1 · PROVIDER
          </Text>
          <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
            {["maple", "codex", "antigravity", "openrouter", "gemini", "claude"].map((slug) => (
              <ActionChip
                key={slug}
                label={normalizedProviderDisplayName(slug, null)}
                selected={connectProviderSlug === slug}
                disabled={drawerControls.selectorDisabled}
                onPress={() => {
                  invalidateConnectAttempt(true);
                  setConnectProviderSlug(slug);
                }}
                c={c}
              />
            ))}
          </View>

          <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "700", marginTop: 10 }}>
            2 · PURPOSE
          </Text>
          <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
            {(
              [
                ["autonomous_coding", "Autonomous coding"],
                ["interactive_sessions", "Interactive sessions"],
                ["usage_reporting", "Usage reporting"],
              ] as const
            ).map(([useId, label]) => (
              <ActionChip
                key={useId}
                label={label}
                selected={connectUses.includes(useId)}
                disabled={drawerControls.selectorDisabled}
                onPress={() => {
                  invalidateConnectAttempt(true);
                  toggleConnectUse(useId);
                }}
                c={c}
              />
            ))}
          </View>

          <View
            style={{
              marginTop: 10,
              padding: 10,
              borderRadius: 8,
              backgroundColor: c.surface0,
              borderWidth: 1,
              borderColor: c.border,
            }}
          >
            <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700" }}>
              {onboardingPlan.title}
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 3 }}>
              {onboardingPlan.detail}
            </Text>

            {(() => {
              const targetConn = connectionById.get(onboardingPlan.targetProviderId);
              if (
                targetConn?.auth.state === "connected" &&
                targetConn.replacement_behavior?.mode === "in_place_replacement_required"
              ) {
                return (
                  <View
                    style={{
                      marginTop: 8,
                      padding: 8,
                      borderRadius: 6,
                      backgroundColor: c.surface1,
                      borderWidth: 1,
                      borderColor: c.statusWarning,
                    }}
                  >
                    <Text style={{ color: c.statusWarning, fontSize: 11.5, fontWeight: "700" }}>
                      In-place replacement notice
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
                      {targetConn.replacement_behavior.disclosure}
                    </Text>
                  </View>
                );
              }
              return null;
            })()}

            {onboardingPlan.desktopCommand && (
              <View
                style={{
                  marginTop: 8,
                  padding: 8,
                  borderRadius: 6,
                  backgroundColor: c.surface1,
                  borderWidth: 1,
                  borderColor: c.border,
                }}
              >
                <Text selectable style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                  {onboardingPlan.desktopCommand}
                </Text>
              </View>
            )}

            {onboardingPlan.mode === "inline_secret" && !readOnly && (
              <View style={{ marginTop: 8 }}>
                {activeOnboarding?.state === "verifying" ? (
                  <View>
                    <Text style={{ color: c.accent, fontSize: 12, fontWeight: "700" }}>
                      Verification in progress
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 2 }}>
                      Your credential is being verified on order-up-server. Check status without re-entering credentials.
                    </Text>
                    <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 6 }}>
                      <ActionChip
                        label={connectBusy ? "Checking…" : "Check verification status"}
                        tone="primary"
                        disabled={drawerControls.checkVerifyingDisabled}
                        onPress={() => {
                          void submitInlineSecretOnboarding(onboardingPlan, true);
                        }}
                        c={c}
                      />
                      <ActionChip
                        label="Close"
                        tone="ghost"
                        disabled={drawerControls.closeVerifyingDisabled}
                        onPress={() => {
                          void cancelActiveOnboarding();
                        }}
                        c={c}
                      />
                    </View>
                  </View>
                ) : activeOnboarding?.state === "credential_saved_failed_verify" ? (
                  <View>
                    <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "700" }}>
                      Credential saved; verification failed ({activeOnboarding.failure.category})
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 2 }}>
                      {safeVerificationFailureMessage(activeOnboarding.failure.category)}
                    </Text>
                    <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 6 }}>
                      <ActionChip
                        label={connectBusy ? "Retrying…" : "Retry verification"}
                        tone="primary"
                        disabled={drawerControls.retryActionsDisabled}
                        onPress={() => {
                          void submitInlineSecretOnboarding(onboardingPlan, true);
                        }}
                        c={c}
                      />
                      <ActionChip
                        label="Replace credential"
                        tone="ghost"
                        disabled={drawerControls.retryActionsDisabled}
                        onPress={() => {
                          invalidateConnectAttempt(true);
                        }}
                        c={c}
                      />
                    </View>
                  </View>
                ) : inlineSecretGuidance.kind === "local_workflow_required" ? (
                  <View>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
                      {inlineSecretGuidance.message}
                    </Text>
                    <View
                      style={{
                        marginTop: 6,
                        padding: 8,
                        borderRadius: 6,
                        backgroundColor: c.surface1,
                        borderWidth: 1,
                        borderColor: c.border,
                      }}
                    >
                      <Text selectable style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                        {inlineSecretGuidance.command}
                      </Text>
                    </View>
                    <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 6 }}>
                      {inlineSecretGuidance.canReconnectFromPaseo && (
                        <ActionChip
                          label={
                            verifyingProvider === inlineSecretGuidance.targetProviderId
                              ? "Reconnecting…"
                              : "Reconnect from Paseo"
                          }
                          tone="primary"
                          disabled={verifyingProvider === inlineSecretGuidance.targetProviderId}
                          onPress={() => {
                            void runTargetedVerify(inlineSecretGuidance.targetProviderId);
                          }}
                          c={c}
                        />
                      )}
                      <ActionChip
                        label="Close"
                        tone="ghost"
                        onPress={() => {
                          void cancelActiveOnboarding();
                        }}
                        c={c}
                      />
                    </View>
                  </View>
                ) : (
                  <View>
                    <TextInput
                      accessibilityLabel={onboardingPlan.secretLabel ?? "Provider credential"}
                      placeholder={`Paste ${onboardingPlan.secretLabel ?? "credential"} (hidden)`}
                      placeholderTextColor={c.foregroundMuted}
                      secureTextEntry
                      autoCapitalize="none"
                      autoCorrect={false}
                      editable={drawerControls.secretInputEditable}
                      value={connectSecret}
                      onChangeText={setConnectSecret}
                      style={{
                        color: c.foreground,
                        backgroundColor: c.surface1,
                        borderWidth: 1,
                        borderColor: c.border,
                        borderRadius: 7,
                        paddingHorizontal: 10,
                        paddingVertical: 8,
                        fontSize: 13,
                      }}
                    />
                    <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 6 }}>
                      {onboardingPlan.allowVerifyAfterSave && (
                        <ActionChip
                          label={connectVerifyCoding ? "✓ Verify coding (small model turn)" : "Verify coding after save"}
                          selected={connectVerifyCoding}
                          disabled={drawerControls.verifyToggleDisabled}
                          onPress={() => setConnectVerifyCoding((prev) => !prev)}
                          c={c}
                        />
                      )}
                      <ActionChip
                        label={connectBusy ? "Saving…" : "Save connection"}
                        tone="primary"
                        disabled={drawerControls.saveDisabled || connectSecret.trim().length < 8}
                        onPress={() => {
                          void submitInlineSecretOnboarding(onboardingPlan, false);
                        }}
                        c={c}
                      />
                      <ActionChip
                        label="Cancel"
                        tone="ghost"
                        disabled={drawerControls.cancelInputDisabled}
                        onPress={() => {
                          void cancelActiveOnboarding();
                        }}
                        c={c}
                      />
                    </View>
                  </View>
                )}
              </View>
            )}

            {onboardingPlan.mode === "desktop_cli" && (
              <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 6 }}>
                <ActionChip
                  label="I completed sign-in · Refresh"
                  tone="primary"
                  disabled={refreshingCatalogs}
                  onPress={() => {
                    void refreshLiveCatalogs();
                  }}
                  c={c}
                />
                <ActionChip
                  label="Close"
                  tone="ghost"
                  disabled={drawerControls.desktopCloseDisabled}
                  onPress={() => {
                    void cancelActiveOnboarding();
                  }}
                  c={c}
                />
              </View>
            )}
          </View>
        </View>
      )}

      {/* 01 Active Assignments */}
      <Text
        accessibilityRole="header"
        style={{
          color: c.foregroundMuted,
          fontSize: 11,
          fontWeight: "700",
          letterSpacing: 0.8,
          marginBottom: 8,
        }}
      >
        01 · <Text style={{ color: passBrassText(c) }}>ROUTING</Text> · ACTIVE ASSIGNMENTS
      </Text>
      <View style={{ flexDirection: "row", flexWrap: "wrap", marginRight: compact ? 0 : -8, marginBottom: 12 }}>
        <AssignmentTile
          eyebrow="LINE COOK"
          actor={prefs.effective_coder}
          error={prefs.effective_coder_error}
          overrideProvider={prefs.coder}
          onClearOverride={
            !readOnly && prefs.coder ? () => sendOp("coder", null) : undefined
          }
          disabled={mutateAgent.isPending}
          readOnly={readOnly}
          compact={compact}
          c={c}
        />
        <AssignmentTile
          eyebrow="SOUS CHEF"
          actor={prefs.effective_reviewer}
          error={prefs.effective_reviewer_error}
          overrideProvider={prefs.reviewer}
          onClearOverride={
            !readOnly && prefs.reviewer ? () => sendOp("reviewer", null) : undefined
          }
          disabled={mutateAgent.isPending}
          readOnly={readOnly}
          compact={compact}
          c={c}
        />
        <AssignmentTile
          eyebrow="CROSS-PROVIDER ADVISOR"
          actor={prefs.effective_advisor}
          error={prefs.effective_advisor_error}
          overrideProvider={prefs.advisor}
          policyNote={advisorPolicyNote}
          onClearOverride={
            !readOnly && prefs.advisor ? () => sendOp("advisor", null) : undefined
          }
          disabled={mutateAgent.isPending}
          readOnly={readOnly}
          compact={compact}
          c={c}
        />
        <AssignmentTile
          eyebrow="CODEBASE RECON"
          actor={prefs.effective_recon}
          error={prefs.effective_recon_error}
          overrideProvider={prefs.recon}
          policyNote={reconPolicyNote}
          onClearOverride={
            !readOnly && prefs.recon ? () => sendOp("recon", null) : undefined
          }
          disabled={mutateAgent.isPending}
          readOnly={readOnly}
          compact={compact}
          c={c}
        />
      </View>

      {/* 02 Enrolled Order Up Providers (compact, model pickers collapsed by default) */}
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "center",
          marginBottom: 8,
        }}
      >
        <Text
          accessibilityRole="header"
          style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.8 }}
        >
          02 · <Text style={{ color: passBrassText(c) }}>ORDER UP</Text> · PROVIDERS ({prefs.order.length})
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
          Fallback priority order · expand a card to change models
        </Text>
      </View>

      {prefs.order.map((provider, index) => {
        const info = prefs.provider_info?.[provider];
        const enabled = !disabledSet.has(provider);
        const enrolled = enrolledSet.has(provider);
        const isCatalog = catalogSet.has(provider);
        const pinned = prefs.pinned_models?.[provider] ?? [];
        const catalog = prefs.catalog_models?.[provider] ?? [];
        const codingModel = info?.coding_model ?? prefs.models?.[provider] ?? pinned[0] ?? null;
        const reviewModel = info?.review_model ?? prefs.review_models?.[provider] ?? codingModel;
        const displayName = normalizedProviderDisplayName(provider, info?.label);
        const familyBadge = providerHeaderFamilyLabel({
          provider,
          family: info?.family,
          adapter: info?.adapter,
          models: [...pinned, ...catalog.map((m) => m.id)],
          modelFamilies: info?.model_families,
          isCatalog,
        });
        const liveSpec = providerLiveStatusSpec(info?.status, enrolled);
        const cooldown = prefs.cooldowns?.[provider];
        const cooldownMins =
          cooldown && cooldown.until > nowUnix
            ? Math.max(1, Math.ceil((cooldown.until - nowUnix) / 60))
            : null;

        const isCoder = prefs.effective_coder?.provider === provider || prefs.coder === provider;
        const isReviewer =
          prefs.effective_reviewer?.provider === provider || prefs.reviewer === provider;
        const isAdvisor =
          prefs.effective_advisor?.provider === provider || prefs.advisor === provider;
        const isRecon = prefs.effective_recon?.provider === provider || prefs.recon === provider;

        const perf = findModelPerformance(perfRows, provider, codingModel);
        const isOpen = Boolean(expandedProviders[provider]);
        const reviewOnly = info?.allow_coder === false && info?.allow_review !== false;
        const roleTab = reviewOnly ? "review" : pickerRole[provider] ?? "coding";
        const query = (modelQuery[provider] ?? "").trim();
        const modelCount = isCatalog ? Math.max(catalog.length, pinned.length) : pinned.length;

        const allChoices = isCatalog
          ? catalog.length > 0
            ? catalog
            : pinned.map((id) => ({ id, label: id }))
          : pinned.map((id) => ({ id, label: id }));
        const filteredChoices = query
          ? allChoices.filter(
              (entry) =>
                entry.id.toLowerCase().includes(query.toLowerCase()) ||
                entry.label.toLowerCase().includes(query.toLowerCase()),
            )
          : allChoices;
        const directValid =
          isCatalog &&
          query.length > 0 &&
          /^[A-Za-z0-9._:/@-]{1,100}$/.test(query) &&
          !allChoices.some((entry) => entry.id === query);

        const activeSelectedModel =
          roleTab === "review" ? prefs.review_models?.[provider] ?? null : prefs.models?.[provider] ?? null;

        return (
          <View
            key={provider}
            style={{
              backgroundColor: info?.status === "error" ? HEAT_LAMP_TINT : c.surface1,
              borderRadius: 10,
              padding: 12,
              marginBottom: 10,
              borderWidth: 1,
              borderColor:
                info?.status === "error"
                  ? c.statusDanger
                  : enabled
                    ? c.border
                    : c.surface2,
              borderLeftWidth: 4,
              borderLeftColor:
                info?.status === "error"
                  ? c.statusDanger
                  : !enabled
                    ? c.foregroundMuted
                    : isCoder
                      ? c.accent
                      : c.statusSuccess,
              opacity: enabled ? 1 : 0.72,
            }}
          >
            <View
              style={{
                flexDirection: "row",
                flexWrap: "wrap",
                justifyContent: "space-between",
                alignItems: "center",
              }}
            >
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", flex: 1, marginRight: 8 }}>
                <Text
                  style={{
                    color: passBrassText(c),
                    fontSize: 12,
                    fontWeight: "800",
                    marginRight: 7,
                  }}
                >
                  #{index + 1}
                </Text>
                <Text
                  style={{
                    color: c.foreground,
                    fontSize: 15.5,
                    fontWeight: "700",
                    marginRight: 8,
                  }}
                >
                  {displayName}
                </Text>
                {familyBadge && <StatusPill label={familyBadge} color={passBrassText(c)} c={c} />}
                {isCoder && <StatusPill label="Line Cook" color={c.accent} c={c} />}
                {isReviewer && <StatusPill label="Sous Chef" color={c.statusSuccess} c={c} />}
                {isAdvisor && <StatusPill label="Advisor" color={passBrassText(c)} c={c} />}
                {isRecon && <StatusPill label="Recon" color={c.foregroundMuted} c={c} />}
                {!enabled && <StatusPill label="Disabled" color={c.foregroundMuted} c={c} />}
              </View>
              <StatusPill
                label={liveSpec.label}
                color={liveToneColor(liveSpec.tone, c)}
                c={c}
              />
            </View>

            {/* Concise active model line */}
            <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 4 }}>
              {[
                `id: ${provider}`,
                ...providerModelSummary(info, codingModel, reviewModel),
                info?.advisor_model && info.advisor_model !== codingModel
                  ? `Advisor: ${info.advisor_model}`
                  : null,
              ]
                .filter(Boolean)
                .join(" · ")}
            </Text>

            {cooldownMins !== null && cooldown && (
              <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "600", marginTop: 4 }}>
                ! Cooldown ({cooldown.reason}) · ~{cooldownMins}m remaining
              </Text>
            )}

            {!!info?.error_detail && (
              <Text style={{ color: c.statusDanger, fontSize: 12, marginTop: 4 }}>
                {info.error_detail}
              </Text>
            )}

            {(!info?.available || info?.status === "error" || info?.status === "unavailable") && (
              <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 4 }}>
                Sign in or rotate credentials on the builder host (order-up-cook-login or Paseo host provider settings), then refresh to use this provider.
              </Text>
            )}

            {/* Five-dimension connection, verification & usage strip */}
            {(() => {
              const conn = connectionById.get(provider);
              if (!conn) return null;
              const authBadge = connectionAuthBadge(conn.auth);
              const verBadge = connectionVerificationBadge(conn.verification);
              const usageInfo = connectionUsageSummary(conn.usage);
              return (
                <View style={{ marginTop: 6 }}>
                  <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                    <StatusPill label={authBadge.label} color={liveToneColor(authBadge.tone, c)} c={c} />
                    <StatusPill label={verBadge.label} color={liveToneColor(verBadge.tone, c)} c={c} />
                    <StatusPill label={usageInfo.label} color={liveToneColor(usageInfo.tone, c)} c={c} />
                  </View>
                  {!!verBadge.detail && (
                    <Text style={{ color: c.statusWarning, fontSize: 11.5, marginTop: 2 }}>
                      {verBadge.detail}
                    </Text>
                  )}
                  {usageInfo.lines.length > 0 && (
                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
                      {usageInfo.scopeLabel} · {usageInfo.lines.join(" · ")}
                    </Text>
                  )}
                </View>
              );
            })()}

            {/* Inline model performance & eval badges (LAB-145) */}
            <InlinePerfStrip perf={perf} onOpenEvals={openEvals} c={c} />

            {/* Action strip + collapsible model drawer toggle */}
            <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 4 }}>
              {!readOnly && hostMode === "local_builder" && (() => {
                const conn = connectionById.get(provider);
                const verBadge = conn ? connectionVerificationBadge(conn.verification) : null;
                const isVerifying = verifyingProvider === provider;
                return (
                  <>
                    <ActionChip
                      label={
                        isVerifying
                          ? "Verifying coding…"
                          : verBadge?.canRetry
                            ? "Retry verification"
                            : "Verify coding"
                      }
                      tone={verBadge?.canRetry ? "primary" : "subtle"}
                      disabled={isVerifying || mutateAgent.isPending}
                      onPress={() => {
                        void runTargetedVerify(provider);
                      }}
                      c={c}
                    />
                    {verBadge?.suggestsReconnect && (
                      <ActionChip
                        label="Reconnect"
                        tone="primary"
                        disabled={drawerControls.cardConnectDisabled}
                        onPress={() => openConnectFor(provider, ["autonomous_coding"])}
                        c={c}
                      />
                    )}
                    {conn && conn.auth.state === "connected" && (
                      forceDisconnectConfirm === provider ? (
                        <ActionChip
                          label={disconnectingProvider === provider ? "Disconnecting…" : "Confirm force disconnect"}
                          tone="primary"
                          disabled={disconnectingProvider === provider}
                          onPress={() => {
                            void runDisconnect(provider, true);
                          }}
                          c={c}
                        />
                      ) : (
                        <ActionChip
                          label={disconnectingProvider === provider ? "Disconnecting…" : "Disconnect"}
                          tone="ghost"
                          disabled={disconnectingProvider === provider || mutateAgent.isPending}
                          onPress={() => {
                            void runDisconnect(provider, false);
                          }}
                          c={c}
                        />
                      )
                    )}
                  </>
                );
              })()}
              {!readOnly && (
                <>
                  <ActionChip
                    label={enabled ? "Disable" : "Enable"}
                    tone={enabled ? "ghost" : "primary"}
                    disabled={mutateAgent.isPending}
                    onPress={() => sendOp(enabled ? "disable" : "enable", provider)}
                    c={c}
                  />
                  {index > 0 && (
                    <ActionChip
                      label="Prefer #1"
                      disabled={mutateAgent.isPending}
                      onPress={() => sendOp("prefer", provider)}
                      c={c}
                    />
                  )}
                  {enabled && info?.allow_coder !== false && prefs.coder !== provider && (
                    <ActionChip
                      label="Pin Coding"
                      disabled={mutateAgent.isPending}
                      onPress={() => sendOp("coder", provider)}
                      c={c}
                    />
                  )}
                  {enabled && info?.allow_review !== false && prefs.reviewer !== provider && (
                    <ActionChip
                      label="Pin Review"
                      disabled={mutateAgent.isPending}
                      onPress={() => sendOp("reviewer", provider)}
                      c={c}
                    />
                  )}
                  {enabled && info?.allow_advisor !== false && prefs.advisor !== provider && (
                    <ActionChip
                      label="Pin Advisor"
                      disabled={mutateAgent.isPending}
                      onPress={() => sendOp("advisor", provider)}
                      c={c}
                    />
                  )}
                  {enabled && info?.allow_recon !== false && prefs.recon !== provider && (
                    <ActionChip
                      label="Pin Recon"
                      disabled={mutateAgent.isPending}
                      onPress={() => sendOp("recon", provider)}
                      c={c}
                    />
                  )}
                </>
              )}
              {(modelCount > 0 || isCatalog) && (
                <ActionChip
                  label={
                    isOpen
                      ? `▾ Hide models (${modelCount})`
                      : `▸ Models (${modelCount})`
                  }
                  tone="ghost"
                  selected={isOpen}
                  expanded={isOpen}
                  onPress={() =>
                    setExpandedProviders((prev) => ({ ...prev, [provider]: !prev[provider] }))
                  }
                  c={c}
                />
              )}
            </View>

            {/* Collapsible model picker drawer */}
            {isOpen && (
              <View
                style={{
                  marginTop: 10,
                  padding: 10,
                  borderRadius: 8,
                  backgroundColor: c.surface0,
                  borderWidth: 1,
                  borderColor: c.border,
                }}
              >
                <View
                  style={{
                    flexDirection: "row",
                    flexWrap: "wrap",
                    justifyContent: "space-between",
                    alignItems: "center",
                    marginBottom: 6,
                  }}
                >
                  <View style={{ flexDirection: "row", alignItems: "center" }}>
                    {!reviewOnly && (
                      <ActionChip
                        label={info?.allow_coder === false ? "Default model" : "Coding model"}
                        selected={roleTab === "coding"}
                        onPress={() => setPickerRole((prev) => ({ ...prev, [provider]: "coding" }))}
                        c={c}
                      />
                    )}
                    {info?.allow_review !== false && (
                      <ActionChip
                        label="Review model"
                        selected={roleTab === "review"}
                        onPress={() =>
                          setPickerRole((prev) => ({ ...prev, [provider]: "review" }))
                        }
                        c={c}
                      />
                    )}
                  </View>
                  <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 4 }}>
                    Current:{" "}
                    <Text style={{ color: c.foreground, fontWeight: "700" }}>
                      {roleTab === "review" ? reviewModel ?? "default" : codingModel ?? "default"}
                    </Text>
                  </Text>
                </View>

                {isCatalog && (
                  <TextInput
                    accessibilityLabel={`Filter models for ${displayName}`}
                    placeholder="Filter catalog models or enter exact model ID"
                    placeholderTextColor={c.foregroundMuted}
                    value={modelQuery[provider] ?? ""}
                    onChangeText={(val) =>
                      setModelQuery((prev) => ({ ...prev, [provider]: val }))
                    }
                    maxLength={100}
                    style={{
                      color: c.foreground,
                      backgroundColor: c.surface1,
                      borderWidth: 1,
                      borderColor: c.border,
                      borderRadius: 7,
                      minHeight: 44,
                      paddingHorizontal: 10,
                      paddingVertical: 8,
                      fontSize: 13,
                      marginBottom: 6,
                    }}
                  />
                )}

                <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                  {!readOnly && activeSelectedModel && (
                    <ActionChip
                      label="Use default"
                      tone="ghost"
                      disabled={mutateAgent.isPending}
                      onPress={() =>
                        sendOp(roleTab === "review" ? "review_model" : "model", provider, null)
                      }
                      c={c}
                    />
                  )}
                  {!readOnly && directValid && (
                    <ActionChip
                      label={`Use ${query}`}
                      tone="primary"
                      disabled={mutateAgent.isPending}
                      onPress={() =>
                        sendOp(roleTab === "review" ? "review_model" : "model", provider, query)
                      }
                      c={c}
                    />
                  )}
                  {filteredChoices.slice(0, 40).map((entry) => {
                    const effective = roleTab === "review" ? reviewModel : codingModel;
                    const active = effective === entry.id;
                    const fam =
                      info?.model_families?.[entry.id] ??
                      slugFamily(entry.id) ??
                      (!isCatalog ? info?.family : null);
                    const modelPerf = findModelPerformance(perfRows, provider, entry.id);
                    const rateTag =
                      modelPerf?.coding_pass_rate_pct != null
                        ? ` · ${Math.round(modelPerf.coding_pass_rate_pct)}%`
                        : modelPerf?.latest_benchmark
                          ? ` · bench ${Math.round(modelPerf.latest_benchmark.pass_rate_pct)}%`
                          : "";
                    const shortLabel =
                      entry.label !== entry.id ? `${entry.label} (${entry.id})` : entry.id;
                    return (
                      <ActionChip
                        key={entry.id}
                        label={`${active ? "• " : ""}${shortLabel}${fam ? ` · ${fam}` : ""}${rateTag}`}
                        selected={active}
                        disabled={readOnly || mutateAgent.isPending}
                        onPress={() =>
                          sendOp(
                            roleTab === "review" ? "review_model" : "model",
                            provider,
                            entry.id,
                          )
                        }
                        c={c}
                      />
                    );
                  })}
                  {filteredChoices.length === 0 && (
                    <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 4 }}>
                      No matching models.
                    </Text>
                  )}
                  {filteredChoices.length > 40 && (
                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 6 }}>
                      Showing 40 of {filteredChoices.length} models — type above to filter.
                    </Text>
                  )}
                </View>
              </View>
            )}
          </View>
        );
      })}

      <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginBottom: 12 }}>
        Adding another provider or account later? Configure and sign it in on the builder host (order-up-cook-login or Paseo Settings → Providers), then tap Refresh to enroll and route it here.
      </Text>

      {/* 03 Builder Paseo Host Providers (Setup only; live sessions belong on Now/Builder) */}
      {hostInteractiveProviders.length > 0 && (
        <View style={{ marginTop: 8 }}>
          <View
            style={{
              flexDirection: "row",
              flexWrap: "wrap",
              justifyContent: "space-between",
              alignItems: "center",
              marginBottom: 8,
            }}
          >
            <Text
              accessibilityRole="header"
              style={{
                color: c.foregroundMuted,
                fontSize: 11,
                fontWeight: "700",
                letterSpacing: 0.8,
              }}
            >
              03 · <Text style={{ color: passBrassText(c) }}>BUILDER PASEO</Text> · HOST PROVIDERS
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
              {readyHostCount}/{hostInteractiveProviders.length} ready
            </Text>
          </View>

          <View
            style={{
              backgroundColor: c.surface1,
              borderRadius: 10,
              paddingHorizontal: 14,
              paddingVertical: 10,
              borderWidth: 1,
              borderColor: c.border,
            }}
          >
            <View>
              <Text
                style={{
                  color: c.foregroundMuted,
                  fontSize: 10.5,
                  fontWeight: "700",
                  letterSpacing: 0.6,
                  marginBottom: 6,
                }}
              >
                INTERACTIVE PASEO PROVIDERS ON THIS HOST
              </Text>
                {hostInteractiveProviders.map((entry, idx) => {
                  const name = normalizedProviderDisplayName(entry.provider, entry.label);
                  const fam = providerFamilyLabel(
                    entry.provider === "antigravity" || entry.provider === "gemini"
                      ? "google"
                      : entry.provider === "claude"
                        ? "anthropic"
                        : entry.provider === "codex"
                          ? "openai"
                          : null,
                    entry.provider,
                  );
                  const usage = activeByProvider.get(entry.provider);
                  const spec = interactiveProviderStatus(entry, !!usage);
                  const muted = spec.tone === "muted";
                  return (
                    <View
                      key={entry.provider}
                      style={{
                        borderTopWidth: idx === 0 ? 0 : 1,
                        borderTopColor: c.border,
                        paddingVertical: 8,
                      }}
                    >
                      <View
                        style={{
                          flexDirection: "row",
                          flexWrap: "wrap",
                          justifyContent: "space-between",
                          alignItems: "center",
                        }}
                      >
                        <View
                          style={{
                            flexDirection: "row",
                            flexWrap: "wrap",
                            alignItems: "center",
                            flexShrink: 1,
                            maxWidth: "100%",
                            marginRight: 8,
                          }}
                        >
                          <Text
                            numberOfLines={1}
                            style={{
                              color: muted ? c.foregroundMuted : c.foreground,
                              fontSize: 13.5,
                              fontWeight: "700",
                              marginRight: 6,
                              flexShrink: 1,
                            }}
                          >
                            {name}
                          </Text>
                          {fam && <StatusPill label={fam} color={muted ? c.foregroundMuted : passBrassText(c)} c={c} />}
                          {usage && (
                            <StatusPill
                              label={`${usage.count} active${usage.models.length ? ` · ${usage.models.join(", ")}` : ""}`}
                              color={c.accent}
                              c={c}
                            />
                          )}
                        </View>
                        <StatusPill
                          label={spec.label}
                          color={liveToneColor(spec.tone, c)}
                          c={c}
                        />
                      </View>
                      {(() => {
                        const conn = connectionById.get(entry.provider);
                        if (!conn) return null;
                        const usageInfo = connectionUsageSummary(conn.usage);
                        return (
                          <View style={{ marginTop: 4 }}>
                            <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                              <StatusPill
                                label={usageInfo.label}
                                color={liveToneColor(usageInfo.tone, c)}
                                c={c}
                              />
                              <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginBottom: 4 }}>
                                {usageInfo.scopeLabel}
                                {usageInfo.lines.length > 0 ? ` · ${usageInfo.lines.join(" · ")}` : ""}
                              </Text>
                            </View>
                            <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                              {(conn.usage.state === "needs_authorization" ||
                                conn.usage.state === "insufficient_scope") && (
                                <ActionChip
                                  label="Connect usage"
                                  tone="subtle"
                                  disabled={drawerControls.cardConnectDisabled}
                                  onPress={() => openConnectFor(entry.provider, ["usage_reporting"])}
                                  c={c}
                                />
                              )}
                              {!readOnly && conn.auth.state !== "connected" && (
                                <ActionChip
                                  label={
                                    verifyingProvider === conn.provider_id
                                      ? "Reconnecting…"
                                      : "Reconnect from Paseo"
                                  }
                                  tone="primary"
                                  disabled={verifyingProvider === conn.provider_id}
                                  onPress={() => {
                                    void runTargetedVerify(conn.provider_id);
                                  }}
                                  c={c}
                                />
                              )}
                              {!readOnly && conn.auth.state === "connected" && (
                                forceDisconnectConfirm === conn.provider_id ? (
                                  <ActionChip
                                    label={
                                      disconnectingProvider === conn.provider_id
                                        ? "Disconnecting…"
                                        : "Confirm force disconnect"
                                    }
                                    tone="primary"
                                    disabled={disconnectingProvider === conn.provider_id}
                                    onPress={() => {
                                      void runDisconnect(conn.provider_id, true);
                                    }}
                                    c={c}
                                  />
                                ) : (
                                  <ActionChip
                                    label={
                                      disconnectingProvider === conn.provider_id
                                        ? "Disconnecting…"
                                        : "Disconnect"
                                    }
                                    tone="ghost"
                                    disabled={disconnectingProvider === conn.provider_id}
                                    onPress={() => {
                                      void runDisconnect(conn.provider_id, false);
                                    }}
                                    c={c}
                                  />
                                )
                              )}
                            </View>
                          </View>
                        );
                      })()}
                      {!!spec.detail && (
                        <Text style={{ color: c.statusDanger, fontSize: 11.5, marginTop: 3 }}>
                          {spec.detail}
                        </Text>
                      )}
                    </View>
                  );
                })}
            </View>
            {usageReports.length > 0 && (
              <View style={{ marginTop: 6 }}>
                <ChitDivider marginVertical={8} />
                <Text
                  style={{
                    color: c.foregroundMuted,
                    fontSize: 10.5,
                    fontWeight: "700",
                    letterSpacing: 0.6,
                    marginBottom: 6,
                  }}
                >
                  ACCOUNT USAGE & BILLING METERS ({usageReports.length}){usageStale ? " · STALE" : ""}
                </Text>
                {usageReports.map((report, idx) => (
                  <View
                    key={report.report_id}
                    style={{
                      borderTopWidth: idx === 0 ? 0 : 1,
                      borderTopColor: c.border,
                      paddingVertical: 7,
                    }}
                  >
                    <View
                      style={{
                        flexDirection: "row",
                        flexWrap: "wrap",
                        alignItems: "center",
                        justifyContent: "space-between",
                      }}
                    >
                      <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700" }}>
                        {report.source_label}
                        {report.plan_label ? ` · ${report.plan_label}` : ""}
                      </Text>
                      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                        <StatusPill
                          label={billingScopeLabel(report.billing_scope)}
                          color={passBrassText(c)}
                          c={c}
                        />
                        {report.is_stale && (
                          <StatusPill label="Stale" color={c.statusWarning} c={c} />
                        )}
                      </View>
                    </View>
                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
                      {[
                        report.account_label ? `Account: ${report.account_label}` : null,
                        ...report.balances.slice(0, 2).map((b) => formatUsageBalance(b)),
                      ]
                        .filter(Boolean)
                        .join(" · ") || "Connected"}
                    </Text>
                  </View>
                ))}
              </View>
            )}
          </View>
        </View>
      )}
      </View>
    );
  }

  return (
    <View>
      {providersBody}
      {/* Stable sibling slot so AutomationSchedulePanel never unmounts across provider failure/recovery */}
      <AutomationSchedulePanel
        key="automation-schedule"
        hostId={hostId}
        compact={compact}
        sectionNum={data && data.reachable && prefs ? "04" : "02"}
        c={c}
      />
    </View>
  );
}
