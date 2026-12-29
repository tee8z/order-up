// Pure client state coordinator for the Catch-up Board (zero React Native/SDK imports).
//
// Guarantees consistent catch-up state across failed reads, concurrent cards, and rapid
// same-key check/uncheck toggles:
// - Stale-render & clock-skew safety: sends `card.activityMs` (never `Date.now()`) when
//   observed activity exists, and omits `checkedAtMs` for timeless (`activityMs <= 0`) rows
//   so the server stamps its authoritative clock.
// - Per-key FIFO serialization: same-key check/uncheck operations run strictly in order while
//   distinct keys execute concurrently without blocking each other.
// - Scoped optimistic overlay & per-key rollback: a failed mutation rolls back ONLY its own
//   key (and only if no newer op is queued for that key), retaining independent successes.
// - Stale-poll fencing: out-of-order or pre-mutation `order-up.catchup.state` polls never
//   clobber newer committed or in-flight keys, and transient poll failures preserve the last
//   committed state read-only until a valid refresh succeeds.

import {
  catchupStateSchema,
  hasBlockingBlock,
  type CatchupCard,
  type CatchupState,
} from "../shared/catchup";

export type CatchupCheckInput = {
  readonly key: string;
  readonly checkedAtMs?: number;
  readonly watermarkId?: string | null;
};

export type CatchupCheckOutput = {
  readonly key: string;
  readonly checkedAtMs: number;
  readonly acknowledgedAtMs?: number;
  readonly watermarkId?: string | null;
};

export type CatchupUncheckInput = {
  readonly key: string;
};

export type CatchupUncheckOutput = {
  readonly key: string;
};

export type CatchupStoreSnapshot = {
  readonly state: CatchupState | null;
  readonly hasLoaded: boolean;
  readonly loading: boolean;
  readonly loadError: string | null;
  readonly busyKeys: ReadonlySet<string>;
};

export type CatchupStoreOptions = {
  readonly fetchState: () => Promise<CatchupState>;
  readonly checkRpc: (input: CatchupCheckInput) => Promise<CatchupCheckOutput>;
  readonly uncheckRpc: (input: CatchupUncheckInput) => Promise<CatchupUncheckOutput>;
  readonly now?: () => number;
  readonly formatError?: (error: unknown) => string;
  readonly onMutationError?: (message: string, key: string, op: "check" | "uncheck") => void;
};

type OpenAgent = (agentId: string) => void | PromiseLike<void>;
type CurrentCard = (key: string, agentId: string) => CatchupCard | undefined;
type OpenIntent = {
  readonly key: string;
  readonly eligible: (opId?: number) => boolean;
  readonly synchronous: boolean;
};

export type CatchupStore = {
  readonly subscribe: (listener: () => void) => () => void;
  readonly getSnapshot: () => CatchupStoreSnapshot;
  readonly refresh: () => Promise<boolean>;
  readonly open: (
    agentId: string, card: CatchupCard | null, navigate: OpenAgent, getCurrentCard?: CurrentCard,
    acknowledge?: (card: CatchupCard) => Promise<void>,
  ) => Promise<void>;
  readonly check: (
    card: Pick<CatchupCard, "key" | "activityMs" | "blocks" | "watermarkId">,
  ) => Promise<boolean>;
  readonly uncheck: (card: Pick<CatchupCard, "key">) => Promise<boolean>;
  readonly activate: () => void;
  readonly dispose: () => void;
};

type OptimisticEntry =
  | {
      readonly opId: number;
      readonly kind: "check";
      readonly checkedAtMs: number;
      readonly ackAtMs: number;
      readonly watermarkId: string | null;
    }
  | { readonly opId: number; readonly kind: "uncheck" };

const FALLBACK_ERROR_MESSAGE = "Unexpected catch-up state error.";

function defaultFormatError(error: unknown): string {
  const raw =
    error instanceof Error
      ? error.message
      : typeof error === "string"
        ? error
        : FALLBACK_ERROR_MESSAGE;
  const cleaned = raw
    .replace(/^Request failed:\s*/i, "")
    .replace(/\s+requestType=\S+/g, "")
    .replace(/\s+code=\S+/g, "")
    .trim();
  return cleaned || FALLBACK_ERROR_MESSAGE;
}

/**
 * Computes the `checkedAtMs` payload sent to `order-up.catchup.check` for a card.
 *
 * - Observed activity (`activityMs > 0`): sends that exact timestamp so checking a stale
 *   render never masks newer unseen replies, and client clock skew cannot mask future events.
 * - Timeless rows (`activityMs <= 0`, e.g. null-`movedAt` workstreams): returns `undefined`
 *   so the server stamps its authoritative `nowMs`.
 */
export function resolveCheckTimestamp(
  card: Pick<CatchupCard, "activityMs">,
): number | undefined {
  if (
    typeof card.activityMs === "number" &&
    Number.isFinite(card.activityMs) &&
    card.activityMs > 0
  ) {
    return Math.floor(card.activityMs);
  }
  return undefined;
}

export function createCatchupStore(options: CatchupStoreOptions): CatchupStore {
  const now = options.now ?? (() => Date.now());
  const formatError = (error: unknown): string => {
    const formatted = options.formatError ? options.formatError(error) : defaultFormatError(error);
    const trimmed = typeof formatted === "string" ? formatted.trim() : "";
    return trimmed || FALLBACK_ERROR_MESSAGE;
  };

  const listeners = new Set<() => void>();
  const optimisticByKey = new Map<string, OptimisticEntry>();
  const pendingCountByKey = new Map<string, number>();
  const queueByKey = new Map<string, Promise<unknown>>();
  const committedGenByKey = new Map<string, number>();
  const inFlightPollIds = new Set<number>();

  let active = true;
  let committed: CatchupState | null = null;
  let hasLoaded = false;
  let loadError: string | null = null;
  let globalGen = 0;
  let nextOpId = 0;
  let nextPollId = 0;
  let latestSettledPollId = 0;
  // Navigation is shared across cards. Keep the latest intent on the host store across renders.
  let pendingOpen: OpenIntent | null = null;

  let snapshot: CatchupStoreSnapshot = {
    state: null,
    hasLoaded: false,
    loading: false,
    loadError: null,
    busyKeys: new Set<string>(),
  };

  function buildEffectiveState(): CatchupState | null {
    if (committed === null && optimisticByKey.size === 0) {
      return null;
    }
    const checked: Record<string, number> = { ...(committed?.checked ?? {}) };
    const checkedAck: Record<string, number> = { ...(committed?.checkedAck ?? {}) };
    const watermarks: Record<string, string> = { ...(committed?.watermarks ?? {}) };
    let updatedAt = committed?.updatedAt ?? 0;
    for (const [key, entry] of optimisticByKey.entries()) {
      if (entry.kind === "check") {
        const prevTs = checked[key] ?? 0;
        const nextTs = Math.max(prevTs, entry.checkedAtMs);
        checked[key] = nextTs;
        checkedAck[key] = Math.max(checkedAck[key] ?? 0, entry.ackAtMs);
        if (entry.checkedAtMs > prevTs) {
          if (entry.watermarkId) watermarks[key] = entry.watermarkId;
          else delete watermarks[key];
        } else if (entry.checkedAtMs === prevTs && entry.watermarkId) {
          watermarks[key] = entry.watermarkId;
        }
        if (entry.ackAtMs > updatedAt) updatedAt = entry.ackAtMs;
      } else {
        delete checked[key];
        delete checkedAck[key];
        delete watermarks[key];
      }
    }
    return {
      checked,
      ...(Object.keys(checkedAck).length > 0 ? { checkedAck } : {}),
      ...(Object.keys(watermarks).length > 0 ? { watermarks } : {}),
      receipts: committed?.receipts ?? {},
      updatedAt,
    };
  }

  function hasActivePoll(): boolean {
    for (const id of inFlightPollIds) {
      if (id > latestSettledPollId) return true;
    }
    return false;
  }

  function emit(): void {
    const busyKeys = new Set<string>();
    for (const [key, count] of pendingCountByKey.entries()) {
      if (count > 0) busyKeys.add(key);
    }
    snapshot = {
      state: buildEffectiveState(),
      hasLoaded,
      loading: hasActivePoll(),
      loadError,
      busyKeys,
    };
    if (!active) return;
    for (const listener of listeners) {
      listener();
    }
  }

  function incrementPending(key: string, open?: OpenIntent): void {
    if (!open && pendingOpen?.key === key) pendingOpen = null;
    pendingCountByKey.set(key, (pendingCountByKey.get(key) ?? 0) + 1);
  }

  function decrementPending(key: string): void {
    const next = (pendingCountByKey.get(key) ?? 0) - 1;
    if (next <= 0) pendingCountByKey.delete(key);
    else pendingCountByKey.set(key, next);
  }

  function canWrite(): boolean {
    return active && loadError === null;
  }

  async function enqueueKey(
    key: string,
    opId: number,
    work: () => Promise<boolean>,
    open?: OpenIntent,
  ): Promise<boolean> {
    const prev = queueByKey.get(key);
    // Both optimistic listeners and the RPC can enqueue another write to this card.
    let release!: () => void;
    const tail = new Promise<void>((resolve) => { release = resolve; });
    queueByKey.set(key, tail);
    try {
      emit();
      // An idle, synchronously dispatched Open must start before navigation unmounts the board.
      if (prev || !open?.synchronous) await (prev ?? Promise.resolve()).catch(() => undefined);
      // Recheck after the optimistic render and any wait. Hold the reservation through settlement.
      if (canWrite() && (!open || (open === pendingOpen && open.eligible(opId)))) return await work();
      if (optimisticByKey.get(key)?.opId === opId) optimisticByKey.delete(key);
      decrementPending(key);
      emit();
      return false;
    } finally {
      if (queueByKey.get(key) === tail) queueByKey.delete(key);
      release();
    }
  }

  async function refresh(): Promise<boolean> {
    if (!active) return false;
    const pollId = ++nextPollId;
    const startGen = globalGen;
    inFlightPollIds.add(pollId);
    emit();

    try {
      const result = await options.fetchState();
      inFlightPollIds.delete(pollId);
      if (!active) return false;

      // Drop out-of-order responses from earlier polls so older snapshots never rewind state
      // or clear a newer poll's error.
      if (pollId < latestSettledPollId) {
        emit();
        return false;
      }
      const parsed = catchupStateSchema.safeParse(result);
      if (!parsed.success) throw new Error("Invalid catch-up state.");
      const polled = parsed.data;
      latestSettledPollId = pollId;

      const mergedChecked: Record<string, number> = { ...polled.checked };
      const mergedAck: Record<string, number> = { ...(polled.checkedAck ?? {}) };
      const mergedWatermarks: Record<string, string> = { ...(polled.watermarks ?? {}) };
      for (const [key, gen] of committedGenByKey.entries()) {
        if (gen <= startGen) continue;
        if (committed && key in committed.checked) {
          mergedChecked[key] = committed.checked[key];
          if (committed.checkedAck && key in committed.checkedAck) {
            mergedAck[key] = committed.checkedAck[key];
          } else {
            delete mergedAck[key];
          }
          if (committed.watermarks && key in committed.watermarks) {
            mergedWatermarks[key] = committed.watermarks[key];
          } else {
            delete mergedWatermarks[key];
          }
        } else {
          delete mergedChecked[key];
          delete mergedAck[key];
          delete mergedWatermarks[key];
        }
      }

      // A different client may have checked or reopened this card during navigation.
      if (pendingOpen) {
        const { key } = pendingOpen;
        if (
          committed?.checked[key] !== mergedChecked[key] ||
          committed?.checkedAck?.[key] !== mergedAck[key] ||
          committed?.watermarks?.[key] !== mergedWatermarks[key]
        ) pendingOpen = null;
      }
      committed = {
        checked: mergedChecked,
        ...(Object.keys(mergedAck).length > 0 ? { checkedAck: mergedAck } : {}),
        ...(Object.keys(mergedWatermarks).length > 0 ? { watermarks: mergedWatermarks } : {}),
        receipts: { ...polled.receipts },
        updatedAt: Math.max(polled.updatedAt, committed?.updatedAt ?? 0),
      };
      hasLoaded = true;
      loadError = null;
      emit();
      return true;
    } catch (error) {
      inFlightPollIds.delete(pollId);
      if (!active) return false;

      // Advance the settled poll watermark on newer failures so an older in-flight poll
      // resolving later cannot clear this error, restore stale data, or keep Retry disabled.
      if (pollId > latestSettledPollId) {
        latestSettledPollId = pollId;
        pendingOpen = null;
        loadError = formatError(error);
      }
      emit();
      return false;
    }
  }

  async function open(
    agentId: string, card: CatchupCard | null, navigate: OpenAgent, getCurrentCard?: CurrentCard,
    acknowledge?: (card: CatchupCard) => Promise<void>,
  ): Promise<void> {
    // Only manual Checked may fall back to server time, which can cover replies received during Open.
    const opened = card && {...card};
    const observedAt = card ? resolveCheckTimestamp(card) : undefined;
    const evidence = card && observedAt !== undefined && observedAt > 0 &&
      card.agentId === agentId && card.canCheck && !hasBlockingBlock(card.blocks) &&
      hasLoaded && canWrite() && !pendingCountByKey.has(card.key)
      ? { key: card.key, activityMs: card.activityMs, watermarkId: card.watermarkId }
      : null;
    const eligible = (opId?: number) => {
      if (!evidence) return false;
      const current = getCurrentCard ? getCurrentCard(evidence.key, agentId) : card;
      if (!current || current.key !== evidence.key || current.agentId !== agentId ||
          hasBlockingBlock(current.blocks)) return false;
      if (current.canCheck) return true;
      // Our own optimistic emit can move this exact turn to Done before the FIFO dispatches.
      const pending = optimisticByKey.get(evidence.key);
      return pending?.kind === "check" && pending.opId === opId &&
        current.bucket === "done_today" && current.checkedAtMs === pending.checkedAtMs &&
        current.activityMs === evidence.activityMs && current.watermarkId === evidence.watermarkId;
    };
    const intent = evidence && eligible() ? { key: evidence.key, eligible, synchronous: false } : null;
    pendingOpen = intent;
    try {
      // Paseo returns void on dispatch. It cannot confirm rendering. Also honor async adapters.
      const navigation = navigate(agentId);
      if (navigation && typeof navigation.then === "function") await navigation;
      else if (intent) intent.synchronous = true;
      if (evidence && intent && pendingOpen === intent && eligible() && canWrite()) {
        if (acknowledge && opened) await acknowledge(opened);
        else await check(evidence, intent);
      }
    } catch {
      // Never expose host errors or reject into a fire-and-forget press handler.
    } finally {
      if (pendingOpen === intent) pendingOpen = null;
    }
  }

  function check(
    card: Pick<CatchupCard, "key" | "activityMs" | "blocks" | "watermarkId">,
    open?: OpenIntent,
  ): Promise<boolean> {
    if (!canWrite() || !card.key || hasBlockingBlock(card.blocks)) {
      return Promise.resolve(false);
    }
    const key = card.key;
    const requestedTs = resolveCheckTimestamp(card);
    const requestedWm =
      typeof card.watermarkId === "string" && card.watermarkId.trim().length > 0
        ? card.watermarkId.trim()
        : null;
    const ackAtMs = Math.max(1, Math.floor(now()));
    const optimisticTs = requestedTs ?? ackAtMs;
    const opId = ++nextOpId;

    incrementPending(key, open);
    optimisticByKey.set(key, {
      opId,
      kind: "check",
      checkedAtMs: optimisticTs,
      ackAtMs,
      watermarkId: requestedWm,
    });
    return enqueueKey(key, opId, async () => {
      try {
        const payload: CatchupCheckInput = {
          key,
          ...(requestedTs !== undefined ? { checkedAtMs: requestedTs } : {}),
          ...(requestedWm !== null ? { watermarkId: requestedWm } : {}),
        };
        const result = await options.checkRpc(payload);
        const gen = ++globalGen;
        committedGenByKey.set(key, gen);
        const effectiveTs = Math.max(0, Math.floor(result.checkedAtMs));
        const effectiveAck = Math.max(
          0,
          Math.floor(result.acknowledgedAtMs ?? Math.max(effectiveTs, now())),
        );
        const nextWatermarks: Record<string, string> = { ...(committed?.watermarks ?? {}) };
        const effectiveWm =
          typeof result.watermarkId === "string" && result.watermarkId.trim().length > 0
            ? result.watermarkId.trim()
            : null;
        if (effectiveWm) nextWatermarks[key] = effectiveWm;
        else if (result.watermarkId === null) delete nextWatermarks[key];
        committed = {
          checked: { ...(committed?.checked ?? {}), [key]: effectiveTs },
          checkedAck: { ...(committed?.checkedAck ?? {}), [key]: effectiveAck },
          ...(Object.keys(nextWatermarks).length > 0 ? { watermarks: nextWatermarks } : {}),
          receipts: committed?.receipts ?? {},
          updatedAt: Math.max(committed?.updatedAt ?? 0, effectiveAck),
        };
        if (optimisticByKey.get(key)?.opId === opId) {
          optimisticByKey.delete(key);
        }
        decrementPending(key);
        emit();
        return true;
      } catch (error) {
        if (optimisticByKey.get(key)?.opId === opId) {
          optimisticByKey.delete(key);
        }
        decrementPending(key);
        emit();
        if (active) {
          options.onMutationError?.(formatError(error), key, "check");
        }
        return false;
      }
    }, open);
  }

  function uncheck(card: Pick<CatchupCard, "key">): Promise<boolean> {
    if (!canWrite() || !card.key) {
      return Promise.resolve(false);
    }
    const key = card.key;
    const opId = ++nextOpId;

    incrementPending(key);
    optimisticByKey.set(key, { opId, kind: "uncheck" });
    return enqueueKey(key, opId, async () => {
      try {
        await options.uncheckRpc({ key });
        const gen = ++globalGen;
        committedGenByKey.set(key, gen);
        const nextChecked = { ...(committed?.checked ?? {}) };
        delete nextChecked[key];
        const nextAck = { ...(committed?.checkedAck ?? {}) };
        delete nextAck[key];
        const nextWatermarks = { ...(committed?.watermarks ?? {}) };
        delete nextWatermarks[key];
        committed = {
          checked: nextChecked,
          ...(Object.keys(nextAck).length > 0 ? { checkedAck: nextAck } : {}),
          ...(Object.keys(nextWatermarks).length > 0 ? { watermarks: nextWatermarks } : {}),
          receipts: committed?.receipts ?? {},
          updatedAt: Math.max(committed?.updatedAt ?? 0, Math.max(0, Math.floor(now()))),
        };
        if (optimisticByKey.get(key)?.opId === opId) {
          optimisticByKey.delete(key);
        }
        decrementPending(key);
        emit();
        return true;
      } catch (error) {
        if (optimisticByKey.get(key)?.opId === opId) {
          optimisticByKey.delete(key);
        }
        decrementPending(key);
        emit();
        if (active) {
          options.onMutationError?.(formatError(error), key, "uncheck");
        }
        return false;
      }
    });
  }

  return {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    getSnapshot() {
      return snapshot;
    },
    refresh,
    open,
    check,
    uncheck,
    activate() {
      active = true;
    },
    dispose() {
      active = false;
      pendingOpen = null;
    },
  };
}

/**
 * Builds the production Catch-up Board store callbacks so `board.tsx` and tests share
 * the exact same `catchupUnavailable` and blocking-block auto-check guards.
 */
export function createCatchupBoardActions(params: {
  readonly store: CatchupStore;
  readonly catchupUnavailable: boolean;
  readonly openAgent?: OpenAgent;
  readonly getCurrentCard?: CurrentCard;
}): {
  readonly onOpenAgent?: (agentId: string, card: CatchupCard) => Promise<void>;
  readonly onCheck: (card: CatchupCard) => void;
  readonly onUncheck: (card: CatchupCard) => void;
  readonly onRetryCatchup: () => void;
} {
  const { openAgent } = params;
  return {
    onOpenAgent: openAgent
      ? (agentId, card) => params.store.open(
          agentId, params.catchupUnavailable ? null : card, openAgent, params.getCurrentCard,
        )
      : undefined,
    onCheck: (card) => {
      if (!params.catchupUnavailable) void params.store.check(card);
    },
    onUncheck: (card) => {
      if (!params.catchupUnavailable) void params.store.uncheck(card);
    },
    onRetryCatchup: () => {
      void params.store.refresh();
    },
  };
}
