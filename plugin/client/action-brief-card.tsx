// Native Paseo timeline renderer for agent-authored Action Briefs (`order-up-action-brief`).
// Renders a compact, scannable response card:
//   1. One-line lead with optional inline bold tokens and clickable link
//   2. Up to 6 uniform scannable rows (bold primary count/metric, muted secondary, @actor chip)
//   3. One-sentence concrete proposal
//   4. Two-tier CTA bar: strictly at most 1 prominent primary button + 1 subtle drill-down button

import { useEffect, useRef, useState } from "react";
import { Platform, Pressable, StyleSheet, Text, View, type TextStyle } from "react-native";
import {
  openExternalUrl,
  useRpc,
  type PluginClientContext,
  type PluginTimelineItemProps,
} from "@getpaseo/plugin/client";
import {
  ACTION_BRIEF_KIND,
  ACTION_BRIEF_VERSION,
  actionBriefDataSchema,
  orderUpBriefAct,
  orderUpBriefState,
  parseInlineEmphasis,
  stripInlineEmphasis,
  type ActionBriefAction,
  type ActionBriefData,
  type ActionBriefRow,
  type ActionBriefTone,
} from "../shared/action-brief";
import { sanitizeNonLoopbackExternalUrl } from "../shared/host";

type Colors = PluginTimelineItemProps<unknown>["theme"]["colors"];

function rowToneColor(tone: ActionBriefTone | undefined, c: Colors): string {
  switch (tone) {
    case "danger":
      return c.statusDanger;
    case "warning":
      return c.statusWarning;
    case "accent":
      return c.accent;
    case "success":
      return c.statusSuccess;
    case "muted":
      return c.foregroundMuted;
    default:
      return c.foreground;
  }
}

function primaryFillColor(action: ActionBriefAction, c: Colors): string {
  switch (action.tone) {
    case "primary":
      return c.accent;
    case "warning":
      return c.statusWarning;
    case "success":
    default:
      return c.statusSuccess;
  }
}

function EmphasizedText({
  text,
  style,
  boldStyle,
  selectable = false,
}: {
  text: string;
  style: TextStyle;
  boldStyle: TextStyle;
  selectable?: boolean;
}) {
  const spans = parseInlineEmphasis(text);
  return (
    <Text selectable={selectable} style={style}>
      {spans.map((span, idx) =>
        span.bold ? (
          <Text key={idx} style={boldStyle}>
            {span.text}
          </Text>
        ) : (
          <Text key={idx}>{span.text}</Text>
        ),
      )}
    </Text>
  );
}

function BriefRowView({
  row,
  colors,
  baseSize,
  onOpenUrl,
}: {
  row: ActionBriefRow;
  colors: Colors;
  baseSize: number;
  onOpenUrl: (url: string) => void;
}) {
  const safeUrl = sanitizeNonLoopbackExternalUrl(row.url);
  const primaryColor = rowToneColor(row.tone, colors);
  return (
    <View testID="action-brief-row" style={styles.row}>
      <Text accessible={false} style={[styles.bullet, { color: colors.foregroundMuted, fontSize: baseSize }]}>
        •
      </Text>
      <View style={styles.rowContent}>
        <Text
          selectable
          style={[
            styles.rowPrimary,
            { color: primaryColor, fontSize: baseSize, fontVariant: ["tabular-nums"] },
          ]}
        >
          {row.primary}
        </Text>
        {row.secondary ? (
          <Text
            selectable
            style={[
              styles.rowSecondary,
              { color: colors.foregroundMuted, fontSize: baseSize, fontVariant: ["tabular-nums"] },
            ]}
          >
            , {row.secondary}
          </Text>
        ) : null}
        {row.actor ? (
          <>
            <Text accessible={false} style={[styles.dash, { color: colors.foregroundMuted, fontSize: baseSize }]}>
              {" - "}
            </Text>
            <View
              testID="action-brief-actor"
              style={[
                styles.actorPill,
                { backgroundColor: colors.surface2, borderColor: colors.border },
              ]}
            >
              <Text
                numberOfLines={1}
                style={[styles.actorText, { color: colors.accent, fontSize: Math.max(12, baseSize - 1) }]}
              >
                {row.actor}
              </Text>
            </View>
          </>
        ) : null}
        {safeUrl ? (
          <Pressable
            accessibilityRole="link"
            accessibilityLabel={`Open link for ${row.primary}`}
            {...Platform.select({ web: { href: safeUrl } })}
            onPress={(event) => {
              event?.preventDefault?.();
              onOpenUrl(safeUrl);
            }}
            style={({ pressed }) => [
              styles.inlineLinkChip,
              { borderColor: colors.border, opacity: pressed ? 0.7 : 1 },
            ]}
          >
            <Text style={[styles.inlineLinkText, { color: colors.accent, fontSize: Math.max(11, baseSize - 2) }]}>
              ↗
            </Text>
          </Pressable>
        ) : null}
      </View>
    </View>
  );
}

export function ActionBriefCard({
  item,
  theme,
  agentId,
}: PluginTimelineItemProps<ActionBriefData>) {
  const brief = item.data;
  const { colors } = theme;
  const fontScale = (theme as { fontSize?: { base?: number; sm?: number } }).fontSize;
  const baseSize = fontScale?.base ?? 14;
  const smSize = fontScale?.sm ?? 12.5;
  const readState = useRpc(orderUpBriefState);
  const actBrief = useRpc(orderUpBriefAct);

  const [acted, setActed] = useState<{
    slot: "primary" | "secondary";
    label: string;
  } | null>(null);
  const [busySlot, setBusySlot] = useState<"primary" | "secondary" | null>(null);
  const [errorText, setErrorText] = useState<string | null>(null);
  const actingRef = useRef(false);

  useEffect(() => {
    let active = true;
    if (!agentId || !brief.briefId) return () => { active = false; };
    void readState({ agentId, briefId: brief.briefId })
      .then((res) => {
        if (!active || !res.actedSlot) return;
        setActed({
          slot: res.actedSlot,
          label:
            res.actedLabel ||
            (res.actedSlot === "primary"
              ? brief.primaryAction?.label
              : brief.secondaryAction?.label) ||
            "Done",
        });
      })
      .catch(() => {
        // Non-fatal: card remains usable even if state lookup fails.
      });
    return () => {
      active = false;
    };
  }, [agentId, brief.briefId, brief.primaryAction?.label, brief.secondaryAction?.label, readState]);

  const handleOpenUrl = (url: string) => {
    setErrorText(null);
    void openExternalUrl(url).catch(() => {
      setErrorText(`Could not open ${url}`);
    });
  };

  const handleAction = async (slot: "primary" | "secondary", action: ActionBriefAction) => {
    if (action.kind === "open_url") {
      const safe = sanitizeNonLoopbackExternalUrl(action.url);
      if (safe) handleOpenUrl(safe);
      return;
    }
    if (actingRef.current || acted) return;
    actingRef.current = true;
    setBusySlot(slot);
    setErrorText(null);
    try {
      const res = await actBrief({ agentId, briefId: brief.briefId, slot });
      if (res.status === "sent" || res.status === "already_acted") {
        setActed({
          slot: res.actedSlot ?? slot,
          label: res.actedLabel ?? action.label,
        });
      } else if (res.status === "not_found") {
        setErrorText("This brief action is no longer available on this host.");
      } else {
        setErrorText("Action unavailable for this brief.");
      }
    } catch {
      setErrorText("Could not send action. Try again.");
    } finally {
      actingRef.current = false;
      setBusySlot(null);
    }
  };

  const leadLinkUrl = brief.leadLink ? sanitizeNonLoopbackExternalUrl(brief.leadLink.url) : null;
  const primary = brief.primaryAction ?? null;
  const secondary = brief.secondaryAction ?? null;
  const hasActions = Boolean(primary || secondary);

  const renderActionButton = (slot: "primary" | "secondary", action: ActionBriefAction) => {
    const isPrimary = slot === "primary";
    const isThisActed = acted?.slot === slot;
    const replyLocked = action.kind === "reply" && Boolean(acted);
    const isBusy = busySlot === slot;
    const disabled = isBusy || replyLocked;

    const fill = isThisActed
      ? colors.surface2
      : isPrimary
        ? primaryFillColor(action, colors)
        : colors.surface2;
    const border = isThisActed
      ? colors.statusSuccess
      : isPrimary
        ? primaryFillColor(action, colors)
        : colors.border;
    const fg = isThisActed
      ? colors.statusSuccess
      : isPrimary
        ? colors.accentForeground
        : colors.foreground;

    const label = isBusy
      ? "Sending…"
      : isThisActed
        ? `✓ ${acted?.label ?? action.label}`
        : action.label;

    const safeHref = action.kind === "open_url" ? sanitizeNonLoopbackExternalUrl(action.url) : null;
    if (action.kind === "open_url" && !safeHref) return null;

    return (
      <Pressable
        key={slot}
        testID={`action-brief-${slot}`}
        accessibilityRole={action.kind === "open_url" ? "link" : "button"}
        accessibilityLabel={
          isThisActed ? `${action.label}, completed` : action.label
        }
        accessibilityState={{ disabled }}
        disabled={disabled}
        {...(safeHref ? (Platform.select({ web: { href: safeHref } }) ?? {}) : {})}
        onPress={(event) => {
          event?.preventDefault?.();
          void handleAction(slot, action);
        }}
        style={({ pressed }) => [
          styles.actionButton,
          {
            backgroundColor: fill,
            borderColor: border,
            opacity: disabled ? (isThisActed ? 0.92 : 0.48) : pressed ? 0.76 : 1,
          },
        ]}
      >
        <Text
          accessible={false}
          style={[
            styles.actionLabel,
            {
              color: fg,
              fontSize: smSize + 0.5,
              fontWeight: isPrimary || isThisActed ? "700" : "600",
            },
          ]}
        >
          {label}
        </Text>
      </Pressable>
    );
  };

  return (
    <View
      testID={`action-brief-card-${brief.briefId}`}
      accessibilityLabel={stripInlineEmphasis(brief.lead)}
      style={[
        styles.card,
        { backgroundColor: colors.surface1, borderColor: colors.border },
      ]}
    >
      {/* 1. Single-sentence lead + optional clickable link */}
      <View style={styles.leadRow}>
        <EmphasizedText
          selectable
          text={brief.lead}
          style={{
            color: colors.foreground,
            fontSize: baseSize,
            lineHeight: Math.round(baseSize * 1.45),
            fontWeight: "500",
            flexShrink: 1,
          }}
          boldStyle={{ fontWeight: "700", color: colors.foreground }}
        />
        {brief.leadLink && leadLinkUrl ? (
          <Pressable
            testID="action-brief-lead-link"
            accessibilityRole="link"
            accessibilityLabel={brief.leadLink.label}
            {...Platform.select({ web: { href: leadLinkUrl } })}
            onPress={(event) => {
              event?.preventDefault?.();
              handleOpenUrl(leadLinkUrl);
            }}
            style={({ pressed }) => [
              styles.leadLinkBtn,
              { borderColor: colors.border, backgroundColor: colors.surface2, opacity: pressed ? 0.72 : 1 },
            ]}
          >
            <Text style={[styles.leadLinkText, { color: colors.accent, fontSize: smSize }]}>
              {brief.leadLink.label} ↗
            </Text>
          </Pressable>
        ) : null}
      </View>

      {/* 2. Uniform scannable breakdown rows */}
      {brief.rows.length > 0 ? (
        <View testID="action-brief-rows" style={styles.rowsContainer}>
          {brief.rows.map((row, idx) => (
            <BriefRowView
              key={`${idx}:${row.primary}`}
              row={row}
              colors={colors}
              baseSize={baseSize}
              onOpenUrl={handleOpenUrl}
            />
          ))}
        </View>
      ) : null}

      {/* 3. Concrete one-sentence proposal */}
      {brief.proposal ? (
        <View testID="action-brief-proposal" style={styles.proposalBox}>
          <EmphasizedText
            selectable
            text={brief.proposal}
            style={{
              color: colors.foreground,
              fontSize: baseSize,
              lineHeight: Math.round(baseSize * 1.45),
              fontWeight: "400",
            }}
            boldStyle={{ fontWeight: "700", color: colors.foreground }}
          />
        </View>
      ) : null}

      {/* 4. Two-tier CTA bar (strictly <= 1 primary + <= 1 secondary) */}
      {hasActions ? (
        <View testID="action-brief-actions" style={styles.actionsRow}>
          {primary ? renderActionButton("primary", primary) : null}
          {secondary ? renderActionButton("secondary", secondary) : null}
        </View>
      ) : null}

      {errorText ? (
        <Text
          accessibilityRole="alert"
          testID="action-brief-error"
          style={[styles.errorText, { color: colors.statusDanger, fontSize: smSize }]}
        >
          {errorText}
        </Text>
      ) : null}
    </View>
  );
}

export function contributeActionBriefCards(client: PluginClientContext) {
  if (typeof client.addTimelineRenderer !== "function") return () => {};
  return client.addTimelineRenderer({
    kind: ACTION_BRIEF_KIND,
    version: ACTION_BRIEF_VERSION,
    schema: actionBriefDataSchema,
    Component: (props: PluginTimelineItemProps<ActionBriefData>) => (
      <ActionBriefCard key={props.item.data.briefId} {...props} />
    ),
  });
}

const styles = StyleSheet.create({
  card: {
    borderWidth: 1,
    borderRadius: 12,
    paddingHorizontal: 14,
    paddingVertical: 12,
    marginVertical: 4,
    gap: 8,
  },
  leadRow: {
    flexDirection: "row",
    flexWrap: "wrap",
    alignItems: "center",
    gap: 8,
  },
  leadLinkBtn: {
    minHeight: 44,
    minWidth: 44,
    justifyContent: "center",
    paddingHorizontal: 10,
    borderRadius: 8,
    borderWidth: 1,
  },
  leadLinkText: {
    fontWeight: "600",
  },
  rowsContainer: {
    gap: 5,
    paddingLeft: 2,
  },
  row: {
    flexDirection: "row",
    alignItems: "flex-start",
    gap: 6,
  },
  bullet: {
    fontWeight: "700",
    lineHeight: 21,
  },
  rowContent: {
    flex: 1,
    minWidth: 0,
    flexDirection: "row",
    flexWrap: "wrap",
    alignItems: "center",
  },
  rowPrimary: {
    fontWeight: "700",
    lineHeight: 21,
  },
  rowSecondary: {
    fontWeight: "400",
    lineHeight: 21,
  },
  dash: {
    lineHeight: 21,
  },
  actorPill: {
    borderWidth: 1,
    borderRadius: 6,
    paddingHorizontal: 6,
    paddingVertical: 1,
    maxWidth: "100%",
  },
  actorText: {
    fontWeight: "600",
  },
  inlineLinkChip: {
    minHeight: 44,
    minWidth: 44,
    justifyContent: "center",
    alignItems: "center",
    borderRadius: 6,
    borderWidth: 1,
    marginLeft: 6,
  },
  inlineLinkText: {
    fontWeight: "700",
  },
  proposalBox: {
    marginTop: 2,
  },
  actionsRow: {
    flexDirection: "row",
    flexWrap: "wrap",
    alignItems: "center",
    gap: 8,
    marginTop: 4,
  },
  actionButton: {
    minHeight: 44,
    minWidth: 44,
    justifyContent: "center",
    alignItems: "center",
    paddingHorizontal: 14,
    borderRadius: 8,
    borderWidth: 1,
  },
  actionLabel: {
    letterSpacing: 0.1,
  },
  errorText: {
    marginTop: 2,
    fontWeight: "600",
  },
});
