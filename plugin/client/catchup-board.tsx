// Reusable mobile-first Catch-up & desktop 4-column Swim-lane Board component.
// Consumes the domain-agnostic CatchupBoardModel so both Order Up (`Now`) and
// Ghost Kitchen (top-level Board with personas + non-software channels) render
// the exact same layout and interaction model.

import { memo, useDeferredValue, useMemo, useState } from "react";
import {attentionLabel,updateLabel} from "./focus";
import { Pressable, Text, View } from "react-native";
import type { PluginScreenProps } from "@getpaseo/plugin/client";
import {
  CATCHUP_BUCKETS,
  deriveCardTiming,
  hasActionableBlockPrimary,
  hasBlockingBlock,
  resolveAskBlockActionTarget,
  resolveBlockActionOwnership,
  resolveUnstickBlockActionTarget,
  sanitizeCatchupBlocks,
  sanitizeCatchupSourceContext,
  type CatchupActionCapabilities,
  type CatchupAgingTier,
  type CatchupBlock,
  type CatchupBucket,
  type CatchupCard,
  type CatchupGroupBy,
  type CatchupLayout,
  type CatchupSourceContext,
} from "../shared/catchup";
import {
  BUCKET_META,
  groupCatchupCards,
  type CatchupBoardModel,
  type CatchupLane,
} from "./catchup-view";
import { HEAT_LAMP_TINT, passBrassText } from "./pass-ui";

type Colors = PluginScreenProps["theme"]["colors"];
type PhoneFilter = "catchup" | CatchupBucket;

function bucketLabel(bucket: CatchupBucket, section: CatchupBoardCallbacks["section"]) {
  if (section === "history") return "History";
  if (bucket === "needs_you" && section && section !== "now") return "Stopped";
  return BUCKET_META[bucket].label;
}

export type CatchupBoardCallbacks = {
  readonly section?: import("./focus").Section;
  readonly onOpenAgent?: (agentId: string, card: CatchupCard) => void;
  readonly onOpenTask?: (issueId: number) => void;
  readonly onOpenHistory?: (runId: string) => void;
  readonly onOpenUrl?: (url: string) => void;
  readonly viewerWritable?: (card:CatchupCard) => boolean;
  readonly onSnooze?: (card: CatchupCard) => void;
  readonly onCheck?: (card: CatchupCard) => void;
  readonly onUncheck?: (card: CatchupCard) => void;
  readonly onRetry?: (runId: string) => void;
  readonly onApprovePass?: (runId: string, head: string) => void;
  readonly onDismissEscalation?: (fingerprint: string) => void;
  readonly onOpenBuilder?: () => void;
  readonly onOpenHealth?: (project?: string) => void;
  readonly onRetryCatchup?: () => void;
  readonly checkingKey?: string | null;
  readonly checkingKeys?: ReadonlySet<string> | null;
  readonly retryingRunId?: string | null;
  readonly approvingRunIds?: ReadonlySet<string>;
  readonly dismissingFingerprint?: string | null;
};

function toneColor(
  tone: "danger" | "warning" | "accent" | "success" | "muted",
  c: Colors,
): string {
  switch (tone) {
    case "danger":
      return c.statusDanger;
    case "warning":
      return c.statusWarning;
    case "accent":
      return c.accent;
    case "success":
      return c.statusSuccess;
    default:
      return c.foregroundMuted;
  }
}

function CardActionButton({
  label,
  onPress,
  c,
  tone = "subtle",
  disabled = false,
  a11y,
}: {
  label: string;
  onPress: () => void;
  c: Colors;
  tone?: "commit" | "primary" | "subtle" | "success" | "warning";
  disabled?: boolean;
  a11y?: string;
}) {
  const bg =
    tone === "commit"
      ? c.statusSuccess
      : tone === "primary"
        ? c.accent
        : tone === "success"
          ? c.surface2
          : tone === "warning"
            ? c.statusWarning
            : "transparent";
  const fg =
    tone === "commit" || tone === "primary" || tone === "warning"
      ? c.accentForeground
      : tone === "success"
        ? c.statusSuccess
        : c.foreground;
  const borderColor =
    tone === "commit"
      ? c.statusSuccess
      : tone === "primary"
        ? c.accent
        : tone === "warning"
          ? c.statusWarning
          : tone === "success"
            ? c.statusSuccess
            : c.border;

  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={a11y ?? label}
      accessibilityState={{ disabled }}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => ({
        minHeight: 44,
        minWidth: 44,
        justifyContent: "center",
        alignItems: "center",
        paddingHorizontal: 11,
        borderRadius: 8,
        borderWidth: 1,
        borderColor,
        backgroundColor: bg,
        marginRight: 6,
        marginTop: 6,
        opacity: disabled ? 0.48 : pressed ? 0.72 : 1,
      })}
    >
      <Text
        accessible={false}
        style={{
          color: fg,
          fontSize: 12,
          fontWeight:
            tone === "commit" || tone === "primary" || tone === "warning" || tone === "success"
              ? "700"
              : "600",
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
}

function ActorChip({ card, c }: { card: CatchupCard; c: Colors }) {
  if (!card.actor) return null;
  const isPersona = card.actor.kind === "persona";
  const parts = [card.actor.name, card.actor.role, card.actor.badge].filter(Boolean);
  return (
    <View
      style={{
        flexDirection: "row",
        alignItems: "center",
        backgroundColor: isPersona ? c.surface2 : "transparent",
        borderWidth: isPersona ? 1 : 0,
        borderColor: isPersona ? c.border : "transparent",
        borderRadius: 6,
        paddingHorizontal: isPersona ? 6 : 0,
        paddingVertical: isPersona ? 1 : 0,
        marginRight: 6,
        maxWidth: "100%",
      }}
    >
      <Text
        numberOfLines={1}
        style={{
          color: isPersona ? c.foreground : c.foregroundMuted,
          fontSize: 11.5,
          fontWeight: isPersona ? "700" : "600",
          flexShrink: 1,
        }}
      >
        {parts.join(" · ")}
      </Text>
    </View>
  );
}

function SourceOfTruthBox({
  source,
  card,
  timingLabel,
  c,
  onOpenUrl,
}: {
  source: CatchupSourceContext;
  card: CatchupCard;
  timingLabel: string | null;
  c: Colors;
  onOpenUrl?: (url: string) => void;
}) {
  const norm = (s: string | null | undefined) => (s ?? "").trim().toLowerCase();
  const labelDup =
    norm(source.label) === norm(card.statusLine) || norm(source.label) === norm(card.actor?.name);
  const authorDup =
    norm(source.author) === norm(card.actor?.name) ||
    norm(source.author) === norm(card.containerLabel);
  const tsDup =
    !source.timestamp ||
    source.timestamp === "Pass" ||
    norm(source.timestamp) === norm(card.ageText) ||
    norm(source.timestamp) === norm(timingLabel);
  const metaParts = [
    labelDup ? null : source.label,
    authorDup ? null : source.author,
    tsDup ? null : source.timestamp,
  ].filter(Boolean);
  const showSourceLink = Boolean(source.url && source.url !== card.prUrl && onOpenUrl);
  return (
    <View
      testID="catchup-source-of-truth"
      style={{
        marginTop: 6,
        paddingHorizontal: 9,
        paddingVertical: 7,
        borderRadius: 8,
        borderWidth: 1,
        borderColor: c.border,
        borderLeftWidth: 3,
        borderLeftColor: c.foregroundMuted,
        backgroundColor: c.surface2,
      }}
    >
      {metaParts.length > 0 && (
        <View
          style={{
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
            marginBottom: 2,
          }}
        >
          <Text
            numberOfLines={1}
            style={{
              color: c.foregroundMuted,
              fontSize: 10.5,
              fontWeight: "700",
              flexShrink: 1,
            }}
          >
            {metaParts.join(" · ")}
          </Text>
        </View>
      )}
      <Text
        numberOfLines={3}
        style={{
          color: c.foreground,
          fontSize: 12,
          lineHeight: 16.5,
        }}
      >
        {source.excerpt}
      </Text>
      {showSourceLink && (
        <View style={{ flexDirection: "row", marginTop: 2 }}>
          <CardActionButton
            label="Source ↗"
            tone="subtle"
            c={c}
            a11y={`Open source context: ${source.label}`}
            onPress={() => onOpenUrl!(source.url!)}
          />
        </View>
      )}
    </View>
  );
}

function CatchupBlockList({
  blocks,
  card,
  c,
  callbacks,
  caps,
  isRetrying,
  isApproving,
}: {
  blocks: readonly CatchupBlock[];
  card: CatchupCard;
  c: Colors;
  callbacks: CatchupBoardCallbacks;
  caps: CatchupActionCapabilities;
  isRetrying: boolean;
  isApproving: boolean;
}) {
  if (blocks.length === 0) return null;
  let openAgentRendered = false;
  let primaryClaimed = false;
  return (
    <View testID="catchup-blocks" style={{ marginTop: 6 }}>
      {blocks.map((block) => {
        if (block.type === "show") {
          return (
            <View
              key={`${block.id}@${block.revision}`}
              style={{
                backgroundColor: c.surface2,
                borderRadius: 8,
                borderWidth: 1,
                borderColor: c.border,
                paddingHorizontal: 9,
                paddingVertical: 6,
                marginBottom: 5,
              }}
            >
              {!!block.title && (
                <Text
                  numberOfLines={1}
                  style={{
                    color: c.foregroundMuted,
                    fontSize: 10.5,
                    fontWeight: "700",
                    marginBottom: 3,
                  }}
                >
                  {block.title}
                </Text>
              )}
              {block.rows.map((row, idx) => {
                const isRichRow = Boolean(row.actor || row.secondary);
                return (
                  <View
                    key={`${row.label}-${idx}`}
                    style={{
                      flexDirection: "row",
                      flexWrap: "wrap",
                      alignItems: "center",
                      justifyContent: isRichRow ? "flex-start" : "space-between",
                      paddingVertical: 2,
                    }}
                  >
                    {isRichRow ? (
                      <>
                        {!row.actor && (
                          <Text
                            testID="catchup-show-label"
                            numberOfLines={1}
                            style={{
                              color: c.foregroundMuted,
                              fontSize: 11,
                              fontWeight: "600",
                              marginRight: 5,
                              flexShrink: 1,
                              minWidth: 0,
                            }}
                          >
                            • {row.label}:
                          </Text>
                        )}
                        <Text
                          numberOfLines={1}
                          style={{
                            color: row.tone ? toneColor(row.tone, c) : c.foreground,
                            fontSize: 11.5,
                            fontWeight: "700",
                            fontVariant: ["tabular-nums"],
                            flexShrink: 1,
                            minWidth: 0,
                          }}
                        >
                          {row.actor ? `• ${row.value}` : row.value}
                        </Text>
                        {!!row.secondary && (
                          <Text
                            numberOfLines={1}
                            style={{
                              color: c.foregroundMuted,
                              fontSize: 11.5,
                              fontVariant: ["tabular-nums"],
                              flexShrink: 1,
                              minWidth: 0,
                            }}
                          >
                            , {row.secondary}
                          </Text>
                        )}
                        {!!row.actor && (
                          <View
                            testID="catchup-show-actor"
                            style={{
                              backgroundColor: c.surface1,
                              borderWidth: 1,
                              borderColor: c.border,
                              borderRadius: 5,
                              paddingHorizontal: 5,
                              paddingVertical: 1,
                              marginLeft: 6,
                              maxWidth: "100%",
                            }}
                          >
                            <Text
                              numberOfLines={1}
                              style={{
                                color: c.accent,
                                fontSize: 11,
                                fontWeight: "600",
                                flexShrink: 1,
                              }}
                            >
                              {row.actor}
                            </Text>
                          </View>
                        )}
                      </>
                    ) : (
                      <>
                        <Text
                          numberOfLines={1}
                          style={{
                            color: c.foregroundMuted,
                            fontSize: 11,
                            fontWeight: "600",
                            marginRight: 8,
                            flexShrink: 1,
                            minWidth: 0,
                          }}
                        >
                          {row.label}
                        </Text>
                        <Text
                          numberOfLines={1}
                          style={{
                            color: row.tone ? toneColor(row.tone, c) : c.foreground,
                            fontSize: 11.5,
                            fontWeight: "700",
                            fontVariant: ["tabular-nums"],
                            flexShrink: 1,
                            minWidth: 0,
                          }}
                        >
                          {row.value}
                        </Text>
                      </>
                    )}
                    {!!row.url && callbacks.onOpenUrl && (
                      <CardActionButton
                        label="↗"
                        tone="subtle"
                        c={c}
                        a11y={`Open link for ${row.value}`}
                        onPress={() => callbacks.onOpenUrl!(row.url!)}
                      />
                    )}
                  </View>
                );
              })}
            </View>
          );
        }

        if (block.type === "ask") {
          const askTarget = resolveAskBlockActionTarget(block, caps);
          let onAskPress: (() => void) | null = null;
          if (askTarget === "approve_pass") {
            onAskPress = () => callbacks.onApprovePass!(card.runId!, card.passHead!);
          } else if (askTarget === "retry") {
            onAskPress = () => callbacks.onRetry!(card.runId!);
          } else if (askTarget === "open_agent" && !openAgentRendered) {
            openAgentRendered = true;
            onAskPress = () => callbacks.onOpenAgent!(card.agentId!, card);
          }
          const busy =
            (block.actionKind === "approve_pass" && isApproving) ||
            (block.actionKind === "retry" && isRetrying);
          const label =
            block.actionKind === "approve_pass" && isApproving
              ? "Submitting…"
              : block.actionKind === "retry" && isRetrying
                ? "Retrying…"
                : block.actionLabel;
          const desiredTone = block.tone ?? "primary";
          const effectiveTone =
            onAskPress && !primaryClaimed && desiredTone !== "subtle" ? desiredTone : "subtle";
          if (onAskPress && effectiveTone !== "subtle") {
            primaryClaimed = true;
          }
          const borderAccent =
            effectiveTone === "commit"
              ? c.statusSuccess
              : effectiveTone === "warning"
                ? c.statusWarning
                : effectiveTone === "primary"
                  ? c.accent
                  : c.border;
          return (
            <View
              key={`${block.id}@${block.revision}`}
              testID={`catchup-ask-${block.id}`}
              style={{
                backgroundColor: c.surface2,
                borderRadius: 8,
                borderWidth: 1,
                borderColor: borderAccent,
                paddingHorizontal: 9,
                paddingVertical: 7,
                marginBottom: 5,
              }}
            >
              <Text
                numberOfLines={3}
                style={{ color: c.foreground, fontSize: 12, lineHeight: 16.5, fontWeight: "600" }}
              >
                {block.prompt}
              </Text>
              {onAskPress && (
                <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 2 }}>
                  <CardActionButton
                    label={label}
                    tone={effectiveTone}
                    disabled={busy}
                    c={c}
                    a11y={`${block.actionLabel} for ${card.title}`}
                    onPress={onAskPress}
                  />
                </View>
              )}
            </View>
          );
        }

        const unstickTarget = resolveUnstickBlockActionTarget(block, caps);
        let onUnstickPress: (() => void) | null = null;
        if (unstickTarget === "open_url") {
          onUnstickPress = () => callbacks.onOpenUrl!(block.url!);
        } else if (unstickTarget === "open_agent" && !openAgentRendered) {
          openAgentRendered = true;
          onUnstickPress = () => callbacks.onOpenAgent!(card.agentId!, card);
        }
        const unstickTone = onUnstickPress && !primaryClaimed ? "warning" : "subtle";
        if (onUnstickPress && unstickTone !== "subtle") {
          primaryClaimed = true;
        }
        return (
          <View
            key={`${block.id}@${block.revision}`}
            testID={`catchup-unstick-${block.id}`}
            style={{
              backgroundColor: c.surface2,
              borderRadius: 8,
              borderWidth: 1,
              borderColor: unstickTone === "warning" ? c.statusWarning : c.border,
              paddingHorizontal: 9,
              paddingVertical: 7,
              marginBottom: 5,
            }}
          >
            <Text
              numberOfLines={3}
              style={{ color: c.foreground, fontSize: 12, lineHeight: 16.5, fontWeight: "600" }}
            >
              {block.prompt}
            </Text>
            {onUnstickPress && (
              <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 2 }}>
                <CardActionButton
                  label={block.actionLabel}
                  tone={unstickTone}
                  c={c}
                  a11y={`${block.actionLabel} to unstick ${card.title}`}
                  onPress={onUnstickPress}
                />
              </View>
            )}
          </View>
        );
      })}
    </View>
  );
}

function agingLabelColor(
  tier: CatchupAgingTier,
  bucket: CatchupBucket,
  c: Colors,
): string {
  if (tier === "overdue") {
    return bucket === "needs_you" ? c.statusDanger : c.statusWarning;
  }
  if (tier === "warming" || tier === "stalled") {
    return passBrassText(c);
  }
  return c.foregroundMuted;
}

const INITIAL_BUCKET_CARD_LIMIT = 40;

const CatchupCardView = memo(function CatchupCardView({
  card,
  nowMs,
  compact,
  showContainer,
  catchupUnavailable,
  c,
  callbacks,
}: {
  card: CatchupCard;
  nowMs: number;
  compact: boolean;
  showContainer: boolean;
  catchupUnavailable: boolean;
  c: Colors;
  callbacks: CatchupBoardCallbacks;
}) {
  const accent = toneColor(card.statusTone, c);
  const timing = deriveCardTiming(card, nowMs);
  const borderLeftColor =
    card.bucket === "needs_you"
      ? accent
      : card.bucket === "ready_to_check"
        ? c.statusWarning
        : card.bucket === "in_progress"
          ? timing.isStalled
            ? c.statusWarning
            : c.accent
          : c.statusSuccess;
  // Progressive Andon heat lamp: fresh waiting cards stay calm; warming/overdue/stalled
  // or stopped lines step up visibly without adding noise to healthy items.
  const isStopped = card.bucket === "needs_you" && card.statusTone === "danger";
  const cardBg =
    isStopped ||
    timing.agingTier === "warming" ||
    timing.agingTier === "overdue" ||
    timing.agingTier === "stalled"
      ? HEAT_LAMP_TINT
      : c.surface1;
  const cardBorderColor =
    timing.agingTier === "overdue"
      ? card.bucket === "needs_you"
        ? c.statusDanger
        : c.statusWarning
      : c.border;

  const isChecking = Boolean(
    callbacks.checkingKeys?.has(card.key) || callbacks.checkingKey === card.key,
  );
  const checkDisabled = isChecking || catchupUnavailable || callbacks.viewerWritable?.(card) === false;
  const isRetrying = Boolean(card.runId && callbacks.retryingRunId === card.runId);
  const isApproving = Boolean(card.runId && callbacks.approvingRunIds?.has(card.runId));
  const isDismissing = Boolean(
    card.watcherFingerprint && callbacks.dismissingFingerprint === card.watcherFingerprint,
  );

  const canOpenAgent = Boolean(card.agentId && callbacks.onOpenAgent);
  const canOpenTask = Boolean(card.issueId && callbacks.onOpenTask);
  const canOpenHistory = Boolean(card.hasHistory && card.runId && callbacks.onOpenHistory);
  const actionCaps: CatchupActionCapabilities = {
    canOpenAgent,
    canApprovePass: Boolean(card.runId && card.passHead && callbacks.onApprovePass),
    canRetry: Boolean(card.runId && callbacks.onRetry),
    canOpenUrl: Boolean(callbacks.onOpenUrl),
  };

  const sourceOfTruth = sanitizeCatchupSourceContext(card.sourceOfTruth);
  const blocks = sanitizeCatchupBlocks(card.blocks);
  const hasBlocking = hasBlockingBlock(blocks);
  const {
    handlesOpenAgent: blockHandlesOpenAgent,
    handlesApprovePass: blockHandlesApprovePass,
    handlesRetry: blockHandlesRetry,
  } = resolveBlockActionOwnership(blocks, actionCaps);
  const blockClaimsPrimaryCta = hasActionableBlockPrimary(blocks, actionCaps);
  const allowCheck = card.canCheck && !hasBlocking;

  // Enforce strictly at most ONE filled primary/commit/warning CTA across blocks + footer.
  const showFooterOpenAgent = canOpenAgent && !blockHandlesOpenAgent;
  const showFooterApprovePass = Boolean(
    card.action === "approve_pass" &&
      !blockHandlesApprovePass &&
      card.runId &&
      card.passHead &&
      callbacks.onApprovePass,
  );
  const showFooterRetry = Boolean(
    card.action === "retry" && !blockHandlesRetry && card.runId && callbacks.onRetry,
  );
  const showFooterBuilder = Boolean(card.openBuilder && callbacks.onOpenBuilder);
  const showFooterHealth = Boolean((card.openHealth || Boolean(card.healthProject)) && callbacks.onOpenHealth);

  let footerPrimaryClaimed = blockClaimsPrimaryCta;
  const claimFooterTone = (
    eligible: boolean,
    tone: "commit" | "primary" | "warning",
  ): "commit" | "primary" | "warning" | "subtle" => {
    if (!eligible || footerPrimaryClaimed) return "subtle";
    footerPrimaryClaimed = true;
    return tone;
  };
  const approvePassTone = claimFooterTone(showFooterApprovePass, "commit");
  const retryTone = claimFooterTone(showFooterRetry, "warning");
  const openAgentTone = claimFooterTone(showFooterOpenAgent && card.bucket === "needs_you", "primary");
  const builderTone = claimFooterTone(showFooterBuilder && !canOpenAgent, "primary");
  const healthTone = claimFooterTone(showFooterHealth && !canOpenAgent, "primary");

  return (
    <View
      testID={`catchup-card-${card.key}`}
      style={{
        backgroundColor: cardBg,
        borderRadius: 10,
        borderWidth: 1,
        borderColor: cardBorderColor,
        borderLeftWidth: 4,
        borderLeftColor,
        padding: compact ? 12 : 11,
        marginBottom: 8,
      }}
    >
      {/* Row 1: Unseen dot + Persona/Station + Container + Age */}
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          alignItems: "center",
          justifyContent: "space-between",
          marginBottom: 4,
        }}
      >
        <View
          style={{
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            flexShrink: 1,
            marginRight: 6,
          }}
        >
          {card.unseen && (
            <Text
              accessibilityLabel="Unseen update"
              style={{ color: borderLeftColor, fontSize: 11, fontWeight: "800", marginRight: 5 }}
            >
              ●
            </Text>
          )}
          <ActorChip card={card} c={c} />
          {showContainer && (
            <Text
              numberOfLines={1}
              style={{ color: c.foregroundMuted, fontSize: 11.5, fontWeight: "600", marginRight: 6 }}
            >
              {card.containerLabel}
            </Text>
          )}
          {!!card.context && (
            <Text
              numberOfLines={1}
              style={{ color: c.foregroundMuted, fontSize: 11, flexShrink: 1 }}
            >
              {card.context}
            </Text>
          )}
        </View>
        {!!timing.label && (
          <Text
            testID="catchup-card-timing"
            style={{
              color: agingLabelColor(timing.agingTier, card.bucket, c),
              fontSize: 11,
              fontWeight:
                timing.agingTier === "overdue" ||
                timing.agingTier === "warming" ||
                timing.agingTier === "stalled"
                  ? "700"
                  : "500",
              fontVariant: ["tabular-nums"],
            }}
          >
            {timing.label}
          </Text>
        )}
      </View>

      {/* Row 2: Title */}
      <Text
        numberOfLines={2}
        style={{
          color: c.foreground,
          fontSize: compact ? 14.5 : 13.5,
          fontWeight: "700",
          lineHeight: compact ? 19 : 18,
        }}
      >
        {card.title}
      </Text>
      {!!card.subtitle && (
        <Text numberOfLines={1} style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 1 }}>
          {card.subtitle}
        </Text>
      )}

      {/* Row 3: Structured status micro-line */}
      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 4 }}>
        <Text
          numberOfLines={1}
          style={{
            color: accent,
            fontSize: 11.5,
            fontWeight: "700",
            marginRight: 8,
          }}
        >
          {card.statusLine}
        </Text>
        {!!card.confidence && (
          <Text
            numberOfLines={1}
            style={{
              color: toneColor(card.confidence.tone, c),
              fontSize: 11,
              fontWeight: "600",
            }}
          >
            {card.confidence.label}
          </Text>
        )}
      </View>

      {/* Row 4: Inline Source of Truth OR 1-2 line plain-text receipt */}
      {sourceOfTruth ? (
        <SourceOfTruthBox
          source={sourceOfTruth}
          card={card}
          timingLabel={timing.label}
          c={c}
          onOpenUrl={callbacks.onOpenUrl}
        />
      ) : (
        !!card.receipt && (
          <Text
            numberOfLines={2}
            style={{
              color: card.bucket === "done_today" ? c.foregroundMuted : c.foreground,
              fontSize: 12.5,
              lineHeight: 17,
              marginTop: 4,
              opacity: card.bucket === "done_today" ? 0.85 : 0.92,
            }}
          >
            {card.receipt}
          </Text>
        )
      )}

      {/* Typed visual blocks: Show / Ask (max 1) / Unstick */}
      {blocks.length > 0 && (
        <CatchupBlockList
          blocks={blocks}
          card={card}
          c={c}
          callbacks={callbacks}
          caps={actionCaps}
          isRetrying={isRetrying}
          isApproving={isApproving}
        />
      )}

      {/* Row 5: Thumb-friendly actions (strictly at most one filled primary CTA across card) */}
      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 2 }}>
        {showFooterOpenAgent && (
          <CardActionButton
            label={card.bucket === "needs_you" ? "Open thread" : "Open"}
            tone={openAgentTone}
            c={c}
            a11y={`Open thread for ${card.title}`}
            onPress={() => callbacks.onOpenAgent!(card.agentId!, card)}
          />
        )}
        {showFooterApprovePass && (
          <CardActionButton
            label={isApproving ? "Submitting…" : "Approve head"}
            tone={approvePassTone}
            disabled={isApproving}
            c={c}
            a11y={`Approve ${card.title}`}
            onPress={() => callbacks.onApprovePass!(card.runId!, card.passHead!)}
          />
        )}
        {showFooterRetry && (
          <CardActionButton
            label={isRetrying ? "Retrying…" : "Retry"}
            tone={retryTone}
            disabled={isRetrying}
            c={c}
            a11y={`Retry ${card.title}`}
            onPress={() => callbacks.onRetry!(card.runId!)}
          />
        )}
        {allowCheck && callbacks.onSnooze && (
          <CardActionButton label="Snooze 1h" disabled={checkDisabled} c={c}
            a11y={`Snooze ${card.title} for one hour`} onPress={() => callbacks.onSnooze!(card)}/>
        )}
        {allowCheck && callbacks.onCheck && (
          <CardActionButton
            label={isChecking ? "Saving…" : callbacks.onSnooze ? "Acknowledge" : "✓ Checked"}
            tone="success"
            disabled={checkDisabled}
            c={c}
            a11y={
              catchupUnavailable
                ? `Cannot mark ${card.title} checked while catch-up state is unavailable`
                : `Mark ${card.title} checked`
            }
            onPress={() => callbacks.onCheck!(card)}
          />
        )}
        {(card.viewerMarked || (card.bucket === "done_today" && card.checkedAtMs !== null)) && callbacks.onUncheck && (
          <CardActionButton
            label={isChecking ? "Saving…" : "Reopen"}
            tone="subtle"
            disabled={checkDisabled}
            c={c}
            a11y={
              catchupUnavailable
                ? `Cannot reopen ${card.title} while catch-up state is unavailable`
                : `Move ${card.title} back to Ready to check`
            }
            onPress={() => callbacks.onUncheck!(card)}
          />
        )}
        {showFooterBuilder && (
          <CardActionButton
            label="Open Builder"
            tone={builderTone}
            c={c}
            a11y={`Open Builder for ${card.title}`}
            onPress={() => callbacks.onOpenBuilder!()}
          />
        )}
        {showFooterHealth && (
          <CardActionButton
            label="Inspect in Health"
            tone={healthTone}
            c={c}
            a11y={`Inspect ${card.title} in Health`}
            onPress={() => callbacks.onOpenHealth!(card.healthProject ?? undefined)}
          />
        )}
        {card.prUrl && callbacks.onOpenUrl && (
          <CardActionButton
            label="PR ↗"
            tone="subtle"
            c={c}
            a11y={`Open pull request for ${card.title}`}
            onPress={() => callbacks.onOpenUrl!(card.prUrl!)}
          />
        )}
        {card.artifactUrl && callbacks.onOpenUrl && (
          <CardActionButton
            label="Open link ↗"
            tone="subtle"
            c={c}
            a11y={`Open artifact for ${card.title}`}
            onPress={() => callbacks.onOpenUrl!(card.artifactUrl!)}
          />
        )}
        {!canOpenAgent && canOpenTask && (
          <CardActionButton
            label="View task"
            tone="subtle"
            c={c}
            a11y={`Open task for ${card.title}`}
            onPress={() => callbacks.onOpenTask!(card.issueId!)}
          />
        )}
        {!canOpenAgent && !canOpenTask && canOpenHistory && (
          <CardActionButton
            label="History"
            tone="subtle"
            c={c}
            a11y={`Open run history for ${card.title}`}
            onPress={() => callbacks.onOpenHistory!(card.runId!)}
          />
        )}
        {card.watcherFingerprint && callbacks.onDismissEscalation && (
          <CardActionButton
            label={isDismissing ? "Dismissing…" : "Dismiss"}
            tone="subtle"
            disabled={isDismissing}
            c={c}
            a11y={`Dismiss escalation for ${card.title}`}
            onPress={() => callbacks.onDismissEscalation!(card.watcherFingerprint!)}
          />
        )}
      </View>

      {/* Optional 2px Process-vs-Wait hairline (rendered only when waiting exceeds work). */}
      {timing.waitRatio !== null && (
        <View
          testID="catchup-timing-bar"
          accessibilityLabel={`Work versus wait split: ${timing.label ?? "waiting exceeds work"}`}
          style={{
            flexDirection: "row",
            height: 2,
            borderRadius: 1,
            overflow: "hidden",
            marginTop: 8,
            backgroundColor: c.surface2,
          }}
        >
          <View
            style={{
              flex: Math.max(0.05, 1 - timing.waitRatio),
              backgroundColor: c.accent,
              opacity: 0.7,
            }}
          />
          <View
            style={{
              flex: timing.waitRatio,
              backgroundColor:
                timing.agingTier === "overdue" && card.bucket === "needs_you"
                  ? c.statusDanger
                  : c.statusWarning,
            }}
          />
        </View>
      )}
    </View>
  );
});

const BucketCardList = memo(function BucketCardList({
  items,
  nowMs,
  compact,
  showContainer,
  catchupUnavailable,
  c,
  callbacks,
  resetKey,
}: {
  items: readonly CatchupCard[];
  nowMs: number;
  compact: boolean;
  showContainer: boolean;
  catchupUnavailable: boolean;
  c: Colors;
  callbacks: CatchupBoardCallbacks;
  resetKey?: string;
}) {
  const [limitState, setLimitState] = useState({
    key: resetKey,
    limit: INITIAL_BUCKET_CARD_LIMIT,
  });
  const limit = limitState.key === resetKey ? limitState.limit : INITIAL_BUCKET_CARD_LIMIT;
  const visible = items.length > limit ? items.slice(0, limit) : items;
  const remaining = items.length - visible.length;
  return (
    <>
      {visible.map((card) => (
        <CatchupCardView
          key={card.key}
          card={card}
          nowMs={nowMs}
          compact={compact}
          showContainer={showContainer}
          catchupUnavailable={catchupUnavailable}
          c={c}
          callbacks={callbacks}
        />
      ))}
      {remaining > 0 && (
        <Pressable
          accessibilityRole="button"
          accessibilityLabel={`Show ${Math.min(remaining, INITIAL_BUCKET_CARD_LIMIT)} more cards`}
          onPress={() =>
            setLimitState((prev) => ({
              key: resetKey,
              limit:
                (prev.key === resetKey ? prev.limit : INITIAL_BUCKET_CARD_LIMIT) +
                INITIAL_BUCKET_CARD_LIMIT,
            }))
          }
          style={({ pressed }) => ({
            minHeight: 44,
            justifyContent: "center",
            alignItems: "center",
            paddingHorizontal: 12,
            borderRadius: 8,
            borderWidth: 1,
            borderColor: c.border,
            backgroundColor: c.surface1,
            marginBottom: 8,
            opacity: pressed ? 0.72 : 1,
          })}
        >
          <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "700" }}>
            Show {Math.min(remaining, INITIAL_BUCKET_CARD_LIMIT)} more ({remaining} remaining)
          </Text>
        </Pressable>
      )}
    </>
  );
});

const DesktopColumns = memo(function DesktopColumns({
  byBucket,
  nowMs,
  showContainer,
  catchupUnavailable,
  c,
  callbacks,
  resetKey,
}: {
  byBucket: Readonly<Record<CatchupBucket, readonly CatchupCard[]>>;
  nowMs: number;
  showContainer: boolean;
  catchupUnavailable: boolean;
  c: Colors;
  callbacks: CatchupBoardCallbacks;
  resetKey?: string;
}) {
  return (
    <View style={{ flexDirection: "row", alignItems: "flex-start" }}>
      {CATCHUP_BUCKETS.filter(bucket=>!callbacks.section || byBucket[bucket].length>0).map((bucket, idx) => {
        const meta = BUCKET_META[bucket];
        const items = byBucket[bucket];
        const tone = toneColor(meta.tone, c);
        return (
          <View
            key={bucket}
            style={{
              flex: 1,
              minWidth: 0,
              marginLeft: idx === 0 ? 0 : 10,
              backgroundColor: c.surface0,
              borderRadius: 10,
              borderWidth: 1,
              borderColor: c.border,
              padding: 8,
            }}
          >
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                paddingHorizontal: 4,
                paddingBottom: 8,
                marginBottom: 6,
                borderBottomWidth: 2,
                borderBottomColor: tone,
              }}
            >
              <Text
                accessibilityRole="header"
                style={{ color: c.foreground, fontSize: 12, fontWeight: "800", letterSpacing: 0.4 }}
              >
                {bucketLabel(bucket, callbacks.section).toUpperCase()}
              </Text>
              <Text
                style={{
                  color: items.length > 0 ? tone : c.foregroundMuted,
                  fontSize: 12,
                  fontWeight: "800",
                  fontVariant: ["tabular-nums"],
                }}
              >
                {items.length}
              </Text>
            </View>
            {items.length === 0 ? (
              <Text style={{ color: c.foregroundMuted, fontSize: 12, padding: 6 }}>
                {meta.emptyText}
              </Text>
            ) : (
              <BucketCardList
                items={items}
                nowMs={nowMs}
                compact={false}
                showContainer={showContainer}
                catchupUnavailable={catchupUnavailable}
                c={c}
                callbacks={callbacks}
                resetKey={resetKey}
              />
            )}
          </View>
        );
      })}
    </View>
  );
});

const ListSections = memo(function ListSections({
  byBucket,
  nowMs,
  showContainer,
  catchupUnavailable,
  c,
  callbacks,
  resetKey,
}: {
  byBucket: Readonly<Record<CatchupBucket, readonly CatchupCard[]>>;
  nowMs: number;
  showContainer: boolean;
  catchupUnavailable: boolean;
  c: Colors;
  callbacks: CatchupBoardCallbacks;
  resetKey?: string;
}) {
  const [doneState, setDoneState] = useState({
    section: callbacks.section,
    showDone: callbacks.section === "history",
  });
  const showDone =
    doneState.section === callbacks.section
      ? doneState.showDone
      : callbacks.section === "history";
  const toggleShowDone = () =>
    setDoneState((prev) => {
      const current =
        prev.section === callbacks.section
          ? prev.showDone
          : callbacks.section === "history";
      return { section: callbacks.section, showDone: !current };
    });
  const activeBuckets = (["needs_you", "ready_to_check", "in_progress"] as const).filter(
    (bucket) => byBucket[bucket].length > 0,
  );
  const doneItems = byBucket.done_today;

  return (
    <View testID="catchup-list-sections">
      {activeBuckets.map((bucket) => {
        const items = byBucket[bucket];
        const meta = BUCKET_META[bucket];
        const tone = toneColor(meta.tone, c);
        return (
          <View key={bucket} style={{ marginBottom: 14 }}>
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                justifyContent: "space-between",
                marginBottom: 6,
              }}
            >
              <Text
                accessibilityRole="header"
                style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "800", letterSpacing: 0.7 }}
              >
                <Text style={{ color: tone }}>● </Text>
                {bucketLabel(bucket, callbacks.section).toUpperCase()}
              </Text>
              <Text style={{ color: tone, fontSize: 12, fontWeight: "800", fontVariant: ["tabular-nums"] }}>
                {items.length}
              </Text>
            </View>
            <BucketCardList
              items={items}
              nowMs={nowMs}
              compact
              showContainer={showContainer}
              catchupUnavailable={catchupUnavailable}
              c={c}
              callbacks={callbacks}
              resetKey={resetKey}
            />
          </View>
        );
      })}
      {doneItems.length > 0 && (
        <View style={{ marginBottom: 8 }}>
          <Pressable
            accessibilityRole="button"
            accessibilityState={{ expanded: showDone }}
            accessibilityLabel={`${showDone ? "Hide" : "Show"} ${doneItems.length} done today`}
            onPress={toggleShowDone}
            style={({ pressed }) => ({
              minHeight: 44,
              flexDirection: "row",
              alignItems: "center",
              justifyContent: "space-between",
              paddingHorizontal: 10,
              borderRadius: 8,
              borderWidth: 1,
              borderColor: c.border,
              backgroundColor: c.surface1,
              marginBottom: showDone ? 8 : 0,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "700" }}>
              {showDone ? "▾" : "▸"} {callbacks.section==="history" ? "History" : "Done today"} ({doneItems.length})
            </Text>
            <Text style={{ color: c.statusSuccess, fontSize: 11.5, fontWeight: "600" }}>
              {showDone ? "Hide" : "Show"}
            </Text>
          </Pressable>
          {showDone && (
            <BucketCardList
              items={doneItems}
              nowMs={nowMs}
              compact
              showContainer={showContainer}
              catchupUnavailable={catchupUnavailable}
              c={c}
              callbacks={callbacks}
              resetKey={resetKey}
            />
          )}
        </View>
      )}
    </View>
  );
});

const LaneBlock = memo(function LaneBlock({
  lane,
  nowMs,
  layout,
  compact,
  phoneFilter,
  catchupUnavailable,
  c,
  callbacks,
  resetKey,
}: {
  lane: CatchupLane;
  nowMs: number;
  layout: CatchupLayout;
  compact: boolean;
  phoneFilter: PhoneFilter;
  catchupUnavailable: boolean;
  c: Colors;
  callbacks: CatchupBoardCallbacks;
  resetKey?: string;
}) {
  const [collapsed, setCollapsed] = useState(false);
  const showHeader = lane.kind !== "priority";
  const showContainerOnCard = lane.kind !== "container";
  const brass = passBrassText(c);

  const phoneCards =
    phoneFilter === "catchup"
      ? [
          ...lane.byBucket.needs_you,
          ...lane.byBucket.ready_to_check,
          ...lane.byBucket.in_progress,
        ]
      : lane.byBucket[phoneFilter];

  if (compact && phoneCards.length === 0 && showHeader) {
    return null;
  }

  return (
    <View style={{ marginBottom: 16 }}>
      {showHeader && (
        <Pressable
          accessibilityRole="button"
          accessibilityState={{ expanded: !collapsed }}
          accessibilityLabel={`${collapsed ? "Expand" : "Collapse"} ${lane.label} swim lane`}
          onPress={() => setCollapsed((prev) => !prev)}
          style={({ pressed }) => ({
            minHeight: 44,
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
            paddingHorizontal: 10,
            paddingVertical: 6,
            marginBottom: collapsed ? 0 : 8,
            borderRadius: 8,
            backgroundColor: c.surface1,
            borderWidth: 1,
            borderColor: c.border,
            opacity: pressed ? 0.72 : 1,
          })}
        >
          <View style={{ flexDirection: "row", alignItems: "center", flexShrink: 1, marginRight: 8 }}>
            <Text style={{ color: brass, fontSize: 12, fontWeight: "800", marginRight: 6 }}>
              {collapsed ? "▸" : "▾"}
            </Text>
            <Text numberOfLines={1} style={{ color: c.foreground, fontSize: 13.5, fontWeight: "700" }}>
              {lane.label}
            </Text>
          </View>
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
            {lane.counts.needs_you > 0 && (
              <Text style={{ color: c.statusDanger, fontSize: 11.5, fontWeight: "700", marginLeft: 8, fontVariant: ["tabular-nums"] }}>
                {lane.counts.needs_you} {callbacks.section && callbacks.section !== "now" ? "stopped" : lane.counts.needs_you === 1 ? "needs you" : "need you"}
              </Text>
            )}
            {lane.counts.ready_to_check > 0 && (
              <Text style={{ color: c.statusWarning, fontSize: 11.5, fontWeight: "700", marginLeft: 8, fontVariant: ["tabular-nums"] }}>
                {lane.counts.ready_to_check} check
              </Text>
            )}
            {lane.counts.in_progress > 0 && (
              <Text style={{ color: c.accent, fontSize: 11.5, fontWeight: "700", marginLeft: 8, fontVariant: ["tabular-nums"] }}>
                {lane.counts.in_progress} active
              </Text>
            )}
            {lane.counts.done_today > 0 && (
              <Text style={{ color: c.foregroundMuted, fontSize: 11.5, fontWeight: "600", marginLeft: 8, fontVariant: ["tabular-nums"] }}>
                {lane.counts.done_today} done
              </Text>
            )}
          </View>
        </Pressable>
      )}

      {!collapsed &&
        (compact ? (
          phoneFilter === "catchup" && !showHeader ? (
            <>
              {(["needs_you", "ready_to_check", "in_progress"] as const).map((bucket) => {
                const items = lane.byBucket[bucket];
                if (items.length === 0) return null;
                const meta = BUCKET_META[bucket];
                const tone = toneColor(meta.tone, c);
                return (
                  <View key={bucket} style={{ marginBottom: 14 }}>
                    <View
                      style={{
                        flexDirection: "row",
                        alignItems: "center",
                        justifyContent: "space-between",
                        marginBottom: 6,
                      }}
                    >
                      <Text
                        accessibilityRole="header"
                        style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "800", letterSpacing: 0.7 }}
                      >
                        <Text style={{ color: tone }}>● </Text>
                        {bucketLabel(bucket, callbacks.section).toUpperCase()}
                      </Text>
                      <Text style={{ color: tone, fontSize: 12, fontWeight: "800", fontVariant: ["tabular-nums"] }}>
                        {items.length}
                      </Text>
                    </View>
                    <BucketCardList
                      items={items}
                      nowMs={nowMs}
                      compact
                      showContainer={showContainerOnCard}
                      catchupUnavailable={catchupUnavailable}
                      c={c}
                      callbacks={callbacks}
                      resetKey={resetKey}
                    />
                  </View>
                );
              })}
            </>
          ) : (
            <BucketCardList
              items={phoneCards}
              nowMs={nowMs}
              compact
              showContainer={showContainerOnCard}
              catchupUnavailable={catchupUnavailable}
              c={c}
              callbacks={callbacks}
              resetKey={resetKey}
            />
          )
        ) : layout === "list" ? (
          <ListSections
            byBucket={lane.byBucket}
            nowMs={nowMs}
            showContainer={showContainerOnCard}
            catchupUnavailable={catchupUnavailable}
            c={c}
            callbacks={callbacks}
            resetKey={resetKey}
          />
        ) : (
          <DesktopColumns
            byBucket={lane.byBucket}
            nowMs={nowMs}
            showContainer={showContainerOnCard}
            catchupUnavailable={catchupUnavailable}
            c={c}
            callbacks={callbacks}
            resetKey={resetKey}
          />
        ))}
    </View>
  );
});

export function CatchupBoard({
  model,
  compact,
  layout = "board",
  onLayoutChange,
  loading,
  errorText,
  catchupErrorText,
  catchupHasLoaded = false,
  catchupLoading = false,
  c,
  callbacks,
  containerGroupLabel = "By project",
  resetKey,
}: {
  model: CatchupBoardModel;
  compact: boolean;
  layout?: CatchupLayout;
  onLayoutChange?: (next: CatchupLayout) => void;
  loading?: boolean;
  errorText?: string | null;
  catchupErrorText?: string | null;
  catchupHasLoaded?: boolean;
  catchupLoading?: boolean;
  c: Colors;
  callbacks: CatchupBoardCallbacks;
  containerGroupLabel?: string;
  resetKey?: string;
}) {
  const defaultPhoneFilter: PhoneFilter = callbacks.section === "history" ? "done_today" : "catchup";
  const [viewState, setViewState] = useState<{
    key: string | undefined;
    phoneFilter: PhoneFilter;
    userGroupBy: CatchupGroupBy | null;
  }>({
    key: resetKey,
    phoneFilter: defaultPhoneFilter,
    userGroupBy: null,
  });
  const phoneFilter = viewState.key === resetKey ? viewState.phoneFilter : defaultPhoneFilter;
  const userGroupBy = viewState.key === resetKey ? viewState.userGroupBy : null;
  const setPhoneFilter = (next: PhoneFilter) =>
    setViewState((prev) => ({
      key: resetKey,
      phoneFilter: next,
      userGroupBy: prev.key === resetKey ? prev.userGroupBy : null,
    }));
  const setUserGroupBy = (next: CatchupGroupBy | null) =>
    setViewState((prev) => ({
      key: resetKey,
      phoneFilter: prev.key === resetKey ? prev.phoneFilter : defaultPhoneFilter,
      userGroupBy: next,
    }));

  const defaultGroupBy: CatchupGroupBy = compact || layout === "list" || callbacks.section === "now" ? "priority" : "container";
  const effectiveGroupBy: CatchupGroupBy =
    userGroupBy === null
      ? defaultGroupBy
      : userGroupBy === "actor" && !model.hasPersonaActors
        ? defaultGroupBy
        : userGroupBy;

  const deferredModel = useDeferredValue(model);
  const deferredGroupBy = useDeferredValue(effectiveGroupBy);
  const deferredLayout = useDeferredValue(layout);

  const lanes = useMemo(
    () => groupCatchupCards(deferredModel.cards, deferredGroupBy),
    [deferredModel.cards, deferredGroupBy],
  );

  const groupChoices: ReadonlyArray<{ readonly id: CatchupGroupBy; readonly label: string }> = [
    { id: "priority", label: compact ? "Priority" : "Flat" },
    { id: "container", label: containerGroupLabel },
    ...(model.hasPersonaActors ? [{ id: "actor" as const, label: "By persona" }] : []),
  ];

  const phonePills: ReadonlyArray<{
    readonly id: PhoneFilter;
    readonly label: string;
    readonly count: number;
    readonly tone: "danger" | "warning" | "accent" | "success" | "muted";
  }> = [
    { id: "catchup", label: callbacks.section ? "All cards" : "Catch up", count: model.catchupCount, tone: "accent" },
    { id: "needs_you", label: bucketLabel("needs_you", callbacks.section), count: model.counts.needs_you, tone: "danger" },
    { id: "ready_to_check", label: callbacks.section==="now" ? "Updates" : "Check", count: model.counts.ready_to_check, tone: "warning" },
    { id: "in_progress", label: "Active", count: model.counts.in_progress, tone: "accent" },
    { id: "done_today", label: "Done", count: model.counts.done_today, tone: "success" },
  ];

  const visibleCount = compact
    ? phoneFilter === "catchup"
      ? model.catchupCount
      : model.counts[phoneFilter]
    : model.cards.length;

  const showMobilePulse =
    compact &&
    ((model.oldestWaiting !== null && model.oldestWaiting.agingTier !== "fresh") ||
      model.stalledActiveCount > 0);
  const oldestColor = model.oldestWaiting
    ? agingLabelColor(model.oldestWaiting.agingTier, model.oldestWaiting.bucket, c)
    : c.foregroundMuted;

  return (
    <View testID="catchup-board">
      {/* Control strip: mobile bucket pills or desktop Andon pulse + grouping & Board|List toggle */}
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          alignItems: "center",
          justifyContent: "space-between",
          marginBottom: 10,
        }}
      >
        {compact ? (
          <View style={{ flexShrink: 1 }}>
            <View
              accessibilityRole="tablist"
              style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginBottom: 4 }}
            >
              {phonePills.filter(pill=>!callbacks.section || (callbacks.section!=="history" && (pill.id==="catchup" || pill.id===phoneFilter || (pill.count>0 && pill.count!==model.cards.length)))).map((pill) => {
                const selected = phoneFilter === pill.id;
                const pillTone = pill.count > 0 ? toneColor(pill.tone, c) : c.foregroundMuted;
                return (
                  <Pressable
                    key={pill.id}
                    accessibilityRole="tab"
                    accessibilityState={{ selected }}
                    aria-selected={selected}
                    accessibilityLabel={`${pill.label}, ${pill.count}`}
                    onPress={() => setPhoneFilter(pill.id)}
                    style={({ pressed }) => ({
                      minHeight: 44,
                      justifyContent: "center",
                      paddingHorizontal: 11,
                      borderRadius: 8,
                      borderWidth: 1,
                      borderColor: selected ? c.accent : c.border,
                      backgroundColor: selected ? c.surface2 : c.surface1,
                      marginRight: 6,
                      marginBottom: 6,
                      opacity: pressed ? 0.72 : 1,
                    })}
                  >
                    <Text
                      accessible={false}
                      style={{
                        color: selected ? c.foreground : c.foregroundMuted,
                        fontSize: 12.5,
                        fontWeight: selected ? "700" : "600",
                        fontVariant: ["tabular-nums"],
                      }}
                    >
                      {pill.label}{" "}
                      <Text style={{ color: selected ? pillTone : c.foregroundMuted }}>
                        {pill.count}
                      </Text>
                    </Text>
                  </Pressable>
                );
              })}
            </View>
            {showMobilePulse && (
              <Text
                testID="catchup-mobile-pulse"
                style={{
                  color: c.foregroundMuted,
                  fontSize: 11.5,
                  marginBottom: 4,
                  fontVariant: ["tabular-nums"],
                }}
              >
                {model.oldestWaiting && model.oldestWaiting.agingTier !== "fresh" && (
                  <Text style={{ color: oldestColor, fontWeight: "700" }}>
                    Oldest waiting: {model.oldestWaiting.label}
                  </Text>
                )}
                {model.oldestWaiting &&
                  model.oldestWaiting.agingTier !== "fresh" &&
                  model.stalledActiveCount > 0 &&
                  " · "}
                {model.stalledActiveCount > 0 && (
                  <Text style={{ color: passBrassText(c), fontWeight: "700" }}>
                    {model.stalledActiveCount} stalled active
                  </Text>
                )}
              </Text>
            )}
          </View>
        ) : (
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginBottom: 4 }}>
            <Text
              testID="catchup-andon-pulse"
              style={{
                color: c.foregroundMuted,
                fontSize: 12,
                fontWeight: "600",
                marginRight: 10,
                fontVariant: ["tabular-nums"],
              }}
            >
              {model.waitingCount > 0 ? (
                <>
                  <Text
                    style={{
                      color: model.counts.needs_you > 0 ? c.statusDanger : c.statusWarning,
                      fontWeight: "700",
                    }}
                  >
                    {callbacks.section === "now" ? `${attentionLabel(model.counts.needs_you)} · ${updateLabel(model.counts.ready_to_check)}`
                      : callbacks.section ? `${model.cards.length} cards` : `Pass: ${model.waitingCount} waiting`}
                  </Text>
                  {model.oldestWaiting && (
                    <>
                      {" · "}
                      <Text
                        style={{
                          color: oldestColor,
                          fontWeight: model.oldestWaiting.agingTier === "fresh" ? "600" : "700",
                        }}
                      >
                        oldest {model.oldestWaiting.label}
                      </Text>
                    </>
                  )}
                  {model.counts.in_progress > 0 && ` · ${model.counts.in_progress} moving`}
                  {model.stalledActiveCount > 0 && (
                    <>
                      {" · "}
                      <Text style={{ color: passBrassText(c), fontWeight: "700" }}>
                        {model.stalledActiveCount} quiet
                      </Text>
                    </>
                  )}
                </>
              ) : loading ? (
                <Text style={{ color: c.foregroundMuted, fontWeight: "600" }}>Loading…</Text>
              ) : errorText ? (
                <Text style={{ color: c.statusDanger, fontWeight: "700" }}>{errorText}</Text>
              ) : (
                <>
                  <Text style={{ color: c.statusSuccess, fontWeight: "700" }}>{callbacks.section ? "No decisions here" : "✓ Pass clear"}</Text>
                  {model.counts.in_progress > 0 && ` · ${model.counts.in_progress} moving`}
                  {model.stalledActiveCount > 0 && (
                    <>
                      {" · "}
                      <Text style={{ color: passBrassText(c), fontWeight: "700" }}>
                        {model.stalledActiveCount} quiet
                      </Text>
                    </>
                  )}
                  {model.counts.done_today > 0 && ` · ${model.counts.done_today} done today`}
                </>
              )}
            </Text>
          </View>
        )}

        {/* Group-by swim lane + optional Board | List toggle */}
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginBottom: 4 }}>
          {groupChoices.map((choice) => {
            const selected = effectiveGroupBy === choice.id;
            return (
              <Pressable
                key={choice.id}
                accessibilityRole="button"
                accessibilityState={{ selected }}
                accessibilityLabel={`Group board ${choice.label}`}
                onPress={() => setUserGroupBy(choice.id)}
                style={({ pressed }) => ({
                  minHeight: 44,
                  justifyContent: "center",
                  paddingHorizontal: 10,
                  borderRadius: 8,
                  borderWidth: 1,
                  borderColor: selected ? c.accent : c.border,
                  backgroundColor: selected ? c.surface2 : "transparent",
                  marginRight: 6,
                  marginBottom: 4,
                  opacity: pressed ? 0.72 : 1,
                })}
              >
                <Text
                  accessible={false}
                  style={{
                    color: selected ? c.foreground : c.foregroundMuted,
                    fontSize: 12,
                    fontWeight: selected ? "700" : "500",
                  }}
                >
                  {choice.label}
                </Text>
              </Pressable>
            );
          })}
          {onLayoutChange && !compact && (
            <View style={{ flexDirection: "row", alignItems: "center", marginLeft: 4 }}>
              {(
                [
                  ["board", "Board"],
                  ["list", "List"],
                ] as const
              ).map(([mode, label]) => {
                const selected = layout === mode;
                return (
                  <Pressable
                    key={mode}
                    accessibilityRole="button"
                    accessibilityState={{ selected }}
                    accessibilityLabel={`${label} layout`}
                    onPress={() => onLayoutChange(mode)}
                    style={({ pressed }) => ({
                      minHeight: 44,
                      minWidth: 44,
                      justifyContent: "center",
                      alignItems: "center",
                      paddingHorizontal: 10,
                      borderRadius: 8,
                      borderWidth: 1,
                      borderColor: selected ? c.accent : c.border,
                      backgroundColor: selected ? c.surface2 : "transparent",
                      marginRight: 6,
                      marginBottom: 4,
                      opacity: pressed ? 0.72 : 1,
                    })}
                  >
                    <Text
                      accessible={false}
                      style={{
                        color: selected ? c.foreground : c.foregroundMuted,
                        fontSize: 12,
                        fontWeight: selected ? "700" : "500",
                      }}
                    >
                      {label}
                    </Text>
                  </Pressable>
                );
              })}
            </View>
          )}
        </View>
      </View>

      {!!catchupErrorText && (
        <View
          testID="catchup-error-banner"
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 12,
            marginBottom: 10,
            borderWidth: 1,
            borderColor: c.statusWarning,
            borderLeftWidth: 4,
            borderLeftColor: c.statusWarning,
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
          }}
        >
          <View style={{ flex: 1, flexShrink: 1, minWidth: 0, marginRight: 8 }}>
            <Text
              accessibilityRole="alert"
              style={{ color: c.foreground, fontSize: 12.5, fontWeight: "700" }}
            >
              {catchupHasLoaded
                ? "Catch-up refresh failed (showing last saved state)"
                : "Catch-up state unavailable"}
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 2 }}>
              {catchupErrorText}
            </Text>
          </View>
          {callbacks.onRetryCatchup && (
            <CardActionButton
              label={catchupLoading ? "Retrying…" : "Retry"}
              tone="warning"
              disabled={catchupLoading}
              c={c}
              a11y="Retry loading catch-up state"
              onPress={() => callbacks.onRetryCatchup!()}
            />
          )}
        </View>
      )}

      {!!errorText && model.cards.length > 0 && (
        <View
          testID="catchup-board-error-banner"
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 12,
            marginBottom: 10,
            borderWidth: 1,
            borderColor: c.statusDanger,
            borderLeftWidth: 4,
            borderLeftColor: c.statusDanger,
          }}
        >
          <Text accessibilityRole="alert" style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
            {errorText}
          </Text>
        </View>
      )}

      {loading && model.cards.length === 0 ? (
        <View
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 14,
            borderWidth: 1,
            borderColor: c.border,
          }}
        >
          <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>Loading catch-up board…</Text>
        </View>
      ) : errorText && model.cards.length === 0 ? (
        <View
          testID="catchup-board-error-empty"
          style={{
            backgroundColor: c.surface1,
            borderRadius: 10,
            padding: 14,
            borderWidth: 1,
            borderColor: c.border,
          }}
        >
          <Text accessibilityRole="alert" style={{ color: c.foregroundMuted, fontSize: 13 }}>
            {errorText}
          </Text>
        </View>
      ) : visibleCount === 0 ? (
        catchupErrorText || errorText ? (
          <View
            testID="catchup-empty-unavailable"
            style={{
              backgroundColor: c.surface1,
              borderRadius: 10,
              padding: 16,
              borderWidth: 1,
              borderColor: c.border,
              borderLeftWidth: 4,
              borderLeftColor: c.statusWarning,
            }}
          >
            <Text style={{ color: c.statusWarning, fontSize: 14, fontWeight: "700" }}>
              Unable to confirm catch-up status
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 13, marginTop: 3 }}>
              {catchupErrorText
                ? "Retry above to reload checked state and receipts before clearing this board."
                : "Reconnect to order-up-server to confirm whether any workstreams need attention."}
            </Text>
          </View>
        ) : (
          <View
            testID="catchup-all-caught-up"
            style={{
              backgroundColor: c.surface1,
              borderRadius: 10,
              padding: 16,
              borderWidth: 1,
              borderColor: c.border,
              borderLeftWidth: 4,
              borderLeftColor: c.statusSuccess,
            }}
          >
            <Text style={{ color: c.statusSuccess, fontSize: 15, fontWeight: "700" }}>
              {callbacks.section ? "No cards in this view" : "✓ All caught up"}
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 13, marginTop: 3 }}>
              {callbacks.section && (!compact || phoneFilter==="catchup" || callbacks.section==="history") ? "Choose another section to see other work." : compact && phoneFilter === "catchup" && model.counts.done_today > 0
                ? `Nothing waiting or active. ${model.counts.done_today} wrapped up today under Done.`
                : compact && phoneFilter !== "catchup"
                  ? BUCKET_META[phoneFilter].emptyText
                  : "No active threads, unseen completions, or changes today."}
            </Text>
          </View>
        )
      ) : (
        lanes.map((lane) => (
          <LaneBlock
            key={lane.key}
            lane={lane}
            nowMs={deferredModel.nowMs}
            layout={deferredLayout}
            compact={compact}
            phoneFilter={phoneFilter}
            catchupUnavailable={catchupErrorText != null}
            c={c}
            callbacks={callbacks}
            resetKey={resetKey}
          />
        ))
      )}
    </View>
  );
}
