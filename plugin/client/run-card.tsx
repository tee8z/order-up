import { useCallback, useEffect, useState } from "react";
import { noticeLabel, noticeTone } from "./run-notice-label";
import { Platform, Pressable, StyleSheet, Text, View } from "react-native";
import type { PluginClientContext, PluginTimelineItemProps } from "@getpaseo/plugin/client";
import { openExternalUrl, useRpc, useSubscription } from "@getpaseo/plugin/client";
import { Icon, TextInput } from "@getpaseo/plugin/client/ui";
import {
  RUN_CARD_KIND,
  RUN_CARD_VERSION,
  RUN_NOTICE_KIND,
  RUN_NOTICE_VERSION,
  acceptOrderedSnapshot,
  orderUpThreadAttemptTranscript,
  orderUpThreadRunCancel,
  orderUpThreadRunReply,
  orderUpThreadRunRetry,
  orderUpThreadRunSnapshot,
  orderUpThreadRunSubscribe,
  presentRunSnapshot,
  presentResumedPr,
  resolveRunCardReplyUi,
  runCardItemDataSchema,
  runNoticeItemDataSchema,
  type AttemptTranscript,
  type CardTone,
  type RunCardItemData,
  type RunNoticeItemData,
  type RunThreadSnapshot,
  type RunWorkerSession,
} from "../shared/paseo-threads";

function toneColor(tone: CardTone, colors: PluginTimelineItemProps<unknown>["theme"]["colors"]): string {
  switch (tone) {
    case "active":
      return colors.accent;
    case "warning":
      return colors.statusWarning;
    case "success":
      return colors.statusSuccess;
    case "danger":
      return colors.statusDanger;
    default:
      return colors.foregroundMuted;
  }
}

function AttemptRow({
  runId,
  session,
  colors,
}: {
  runId: string;
  session: RunWorkerSession;
  colors: PluginTimelineItemProps<unknown>["theme"]["colors"];
}) {
  const readTranscript = useRpc(orderUpThreadAttemptTranscript);
  const [open, setOpen] = useState(false);
  const [loading, setLoading] = useState(false);
  const [transcript, setTranscript] = useState<AttemptTranscript | null>(null);
  const [error, setError] = useState<string | null>(null);

  const toggle = () => {
    const next = !open;
    setOpen(next);
    if (!next || !session.agent_id || loading) return;
    setLoading(true);
    setError(null);
    void readTranscript({ runId, agentId: session.agent_id, tail: 80 })
      .then((res) => setTranscript(res))
      .catch((err) => setError(err instanceof Error ? err.message : "Could not read transcript."))
      .finally(() => setLoading(false));
  };

  const label = `Attempt ${session.attempt} · ${session.role} · ${session.provider || "worker"}`;
  const statusText = [session.status, session.outcome].filter(Boolean).join(" · ");

  return (
    <View style={[styles.attemptRow, { borderColor: colors.border, backgroundColor: colors.surface0 }]}>
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ expanded: open }}
        disabled={!session.agent_id}
        onPress={toggle}
        style={({ pressed }) => [styles.attemptHeader, { opacity: pressed ? 0.7 : 1 }]}
      >
        <View style={styles.identity}>
          <Text style={[styles.attemptTitle, { color: colors.foreground }]} numberOfLines={1}>
            {label}
          </Text>
          <Text style={[styles.secondary, { color: colors.foregroundMuted }]} numberOfLines={1}>
            {statusText || "recorded"}
            {session.model ? ` · ${session.model}` : ""}
          </Text>
        </View>
        {session.agent_id ? (
          <Icon name={open ? "ChevronUp" : "ChevronDown"} size={15} color={colors.foregroundMuted} />
        ) : null}
      </Pressable>
      {open ? (
        <View style={[styles.transcriptBox, { borderTopColor: colors.border }]}>
          <Text style={[styles.readOnlyTag, { color: colors.foregroundMuted }]}>
            Read-only transcript
          </Text>
          {loading ? (
            <Text style={[styles.secondary, { color: colors.foregroundMuted }]}>Loading transcript…</Text>
          ) : error ? (
            <Text style={[styles.secondary, { color: colors.statusDanger }]}>{error}</Text>
          ) : transcript && transcript.entries.length > 0 ? (
            transcript.entries.map((entry, idx) => (
              <Text
                key={`${idx}:${entry.type}`}
                style={[styles.transcriptLine, { color: colors.foreground }]}
                selectable
              >
                [{entry.type}] {entry.text}
              </Text>
            ))
          ) : (
            <Text style={[styles.secondary, { color: colors.foregroundMuted }]}>
              No transcript entries recorded yet.
            </Text>
          )}
        </View>
      ) : null}
    </View>
  );
}

function RunCard({ item, theme }: PluginTimelineItemProps<RunCardItemData>) {
  const { runId, targetId, title, readOnly, hostedChatReplies: initialHostedChatReplies } = item.data;
  const fetchSnapshot = useRpc(orderUpThreadRunSnapshot);
  const submitReply = useRpc(orderUpThreadRunReply);
  const cancelRun = useRpc(orderUpThreadRunCancel);
  const retryRun = useRpc(orderUpThreadRunRetry);

  const [snapshot, setSnapshot] = useState<RunThreadSnapshot | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [hostedChatReplies, setHostedChatReplies] = useState(Boolean(initialHostedChatReplies));
  const onSubEvent = useCallback(
    (event: { snapshot: RunThreadSnapshot | null; error?: string | null; hostedChatReplies?: boolean }) => {
      if (event.snapshot) {
        setSnapshot((prev) => acceptOrderedSnapshot(prev, event.snapshot));
      }
      if (event.error !== undefined) {
        setLoadError(event.error ?? null);
      }
      if (event.hostedChatReplies !== undefined) {
        setHostedChatReplies(event.hostedChatReplies);
      }
    },
    [],
  );
  useSubscription(orderUpThreadRunSubscribe, { runId }, onSubEvent);
  const [showAttempts, setShowAttempts] = useState(false);
  const [replyOpen, setReplyOpen] = useState(false);
  const [replyText, setReplyText] = useState("");
  const [actionBusy, setActionBusy] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);
  const [actionNotice, setActionNotice] = useState<string | null>(null);
  const [failedLink, setFailedLink] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    void fetchSnapshot({ runId })
      .then((res) => {
        if (!active) return;
        setSnapshot((prev) => acceptOrderedSnapshot(prev, res.snapshot));
        setLoadError(res.error ?? null);
        if (res.hostedChatReplies !== undefined) {
          setHostedChatReplies(res.hostedChatReplies);
        }
      })
      .catch((err) => {
        if (active) setLoadError(err instanceof Error ? err.message : "Could not load run status.");
      });
    return () => {
      active = false;
    };
  }, [fetchSnapshot, runId]);

  const { colors } = theme;
  const muted = { color: colors.foregroundMuted };
  const text = { color: colors.foreground };
  const view = snapshot ? (readOnly ? presentResumedPr(snapshot) : presentRunSnapshot(snapshot)) : null;
  const color = toneColor(view?.tone ?? "active", colors);
  const displayTitle = readOnly ? title : snapshot?.title || title || "Order Up task";
  const displayTarget = snapshot?.target_id || targetId || "Order Up";
  const pendingQ = !readOnly && snapshot?.pending_question && snapshot.stage === "needs_you" ? snapshot.pending_question : null;
  const replyUi = resolveRunCardReplyUi({ readOnly, hostedChatReplies, pendingQuestion: pendingQ });
  const prUrl = snapshot?.pr_url ?? null;
  const canRetry = !readOnly && (snapshot?.next_actions.includes("retry") ?? false);
  const canCancel = !readOnly && (snapshot?.next_actions.includes("cancel") ?? false);

  const sendReply = () => {
    if (!snapshot || !pendingQ || actionBusy) return;
    const trimmed = replyText.trim();
    if (!trimmed) return;
    setActionBusy(true);
    setActionError(null);
    setActionNotice(null);
    void submitReply({
      runId: snapshot.run_id,
      attempt: pendingQ.attempt,
      questionId: pendingQ.question_id,
      answer: trimmed,
    })
      .then((res) => {
        setReplyText("");
        setReplyOpen(false);
        setActionNotice(res.message);
      })
      .catch((err) => setActionError(err instanceof Error ? err.message : "Could not submit reply."))
      .finally(() => setActionBusy(false));
  };

  const handleCancel = () => {
    if (!snapshot || actionBusy) return;
    setActionBusy(true);
    setActionError(null);
    setActionNotice(null);
    void cancelRun({ runId: snapshot.run_id })
      .then((res) => setActionNotice(res.message))
      .catch((err) => setActionError(err instanceof Error ? err.message : "Could not cancel run."))
      .finally(() => setActionBusy(false));
  };

  const handleRetry = () => {
    if (!snapshot || actionBusy) return;
    setActionBusy(true);
    setActionError(null);
    setActionNotice(null);
    void retryRun({ runId: snapshot.run_id })
      .then((res) => setActionNotice(res.message))
      .catch((err) => setActionError(err instanceof Error ? err.message : "Could not queue retry."))
      .finally(() => setActionBusy(false));
  };

  return (
    <View
      testID="order-up-run-card"
      style={[
        styles.card,
        { borderColor: colors.border, backgroundColor: colors.surface1, borderLeftColor: color },
      ]}
    >
      <View style={styles.header}>
        <View style={styles.identity}>
          <Text accessibilityRole="header" style={[styles.title, text]} numberOfLines={2}>
            {displayTitle}
          </Text>
          <View style={styles.metadata}>
            <Text style={[styles.secondary, muted]} numberOfLines={1}>
              {displayTarget}
            </Text>
            {view?.subtitle ? (
              <Text style={[styles.secondary, muted]} numberOfLines={1}>
                · {view.subtitle}
              </Text>
            ) : null}
            {view?.prBadge ? (
              <Text style={[styles.secondary, { color }]} numberOfLines={1}>
                · {view.prBadge}
              </Text>
            ) : null}
          </View>
        </View>
        <View style={[styles.status, { backgroundColor: colors.surface0 }]}>
          <View accessible={false} style={[styles.dot, { backgroundColor: color }]} />
          <Text accessibilityLiveRegion="polite" style={[styles.statusText, { color }]}>
            {view?.statusLabel ?? "Queued"}
          </Text>
        </View>
      </View>

      {view?.headline ? (
        <Text style={[styles.detail, text]}>{view.headline}</Text>
      ) : null}

      {!readOnly && snapshot?.binding.parent_unavailable ? (
        <Text style={[styles.secondary, muted]}>
          {snapshot.binding.parent_unavailable_reason || "Retained in Order Up and Inbox."}
        </Text>
      ) : null}

      {loadError ? (
        <Text style={[styles.secondary, { color: colors.statusWarning }]}>{loadError}</Text>
      ) : null}
      {actionError ? (
        <Text accessibilityRole="alert" style={[styles.secondary, { color: colors.statusDanger }]}>
          {actionError}
        </Text>
      ) : null}
      {actionNotice ? (
        <Text style={[styles.secondary, muted]}>{actionNotice}</Text>
      ) : null}

      {replyUi === "hosted_guidance" ? (
        <Text style={[styles.secondary, muted]}>
          Answer in chat below. If several tasks are waiting, include the task name.
        </Text>
      ) : null}

      {replyUi === "inline" && replyOpen ? (
        <View style={[styles.replyBox, { borderColor: colors.border, backgroundColor: colors.surface0 }]}>
          <TextInput
            accessibilityLabel="Answer to worker question"
            value={replyText}
            onChangeText={setReplyText}
            placeholder="Answer this worker question…"
            placeholderTextColor={colors.foregroundMuted}
            multiline
            editable={!actionBusy}
            style={[styles.replyInput, { color: colors.foreground, borderColor: colors.border }]}
          />
          <View style={styles.replyActions}>
            <Pressable
              accessibilityRole="button"
              accessibilityLabel="Send answer"
              accessibilityState={{ disabled: actionBusy || !replyText.trim(), busy: actionBusy }}
              disabled={actionBusy || !replyText.trim()}
              onPress={sendReply}
              style={({ pressed }) => [
                styles.action,
                styles.primary,
                {
                  backgroundColor: colors.accent,
                  borderColor: colors.accent,
                  opacity: pressed || actionBusy || !replyText.trim() ? 0.6 : 1,
                },
              ]}
            >
              <Text accessible={false} style={[styles.actionText, { color: colors.accentForeground, fontWeight: "700" }]}>Send answer</Text>
            </Pressable>
            <Pressable
              accessibilityRole="button"
              onPress={() => setReplyOpen(false)}
              style={({ pressed }) => [styles.action, { opacity: pressed ? 0.65 : 1 }]}
            >
              <Text style={[styles.actionText, muted]}>Close</Text>
            </Pressable>
          </View>
        </View>
      ) : null}

      <View style={[styles.footer, { borderTopColor: colors.border }]}>
        {replyUi === "inline" ? (
          <Pressable
            accessibilityRole="button"
            onPress={() => setReplyOpen((prev) => !prev)}
            style={({ pressed }) => [
              styles.action,
              styles.primary,
              { backgroundColor: colors.surface2, borderColor: colors.border, opacity: pressed ? 0.65 : 1 },
            ]}
          >
            <Icon name="MessageSquare" size={14} color={colors.foreground} />
            <Text style={[styles.actionText, text]}>Reply</Text>
          </Pressable>
        ) : null}

        {prUrl ? (
          <Pressable
            accessibilityRole="link"
            accessibilityLabel={snapshot?.pr_is_draft ? "Open draft PR" : "Open PR"}
            {...Platform.select({ web: { href: prUrl } })}
            onPress={(event) => {
              event.preventDefault();
              void openExternalUrl(prUrl).catch(() => setFailedLink(prUrl));
            }}
            style={({ pressed }) => [
              styles.action,
              styles.primary,
              { backgroundColor: colors.surface2, borderColor: colors.border, opacity: pressed ? 0.65 : 1 },
            ]}
          >
            <Text style={[styles.actionText, text]}>
              {snapshot?.pr_is_draft ? "Open draft PR" : "Open PR"}
            </Text>
            <Icon name="ExternalLink" size={14} color={colors.foregroundMuted} />
          </Pressable>
        ) : null}

        {canRetry ? (
          <Pressable
            accessibilityRole="button"
            disabled={actionBusy}
            onPress={handleRetry}
            style={({ pressed }) => [
              styles.action,
              styles.primary,
              { backgroundColor: colors.surface2, borderColor: colors.border, opacity: pressed || actionBusy ? 0.6 : 1 },
            ]}
          >
            <Icon name="RefreshCw" size={14} color={colors.foreground} />
            <Text style={[styles.actionText, text]}>Retry</Text>
          </Pressable>
        ) : null}

        {!readOnly ? (
          <Pressable
            accessibilityRole="button"
            accessibilityState={{ expanded: showAttempts }}
            onPress={() => setShowAttempts((prev) => !prev)}
            style={({ pressed }) => [styles.action, { opacity: pressed ? 0.65 : 1 }]}
          >
            <Text style={[styles.actionText, muted]}>
              View attempts{snapshot?.attempts.length ? ` (${snapshot.attempts.length})` : ""}
            </Text>
            <Icon
              name={showAttempts ? "ChevronUp" : "ChevronDown"}
              size={15}
              color={colors.foregroundMuted}
            />
          </Pressable>
        ) : null}

        {canCancel ? (
          <Pressable
            accessibilityRole="button"
            disabled={actionBusy}
            onPress={handleCancel}
            style={({ pressed }) => [styles.action, { opacity: pressed || actionBusy ? 0.6 : 1 }]}
          >
            <Text style={[styles.actionText, { color: colors.statusDanger }]}>Cancel</Text>
          </Pressable>
        ) : null}
      </View>

      {failedLink === prUrl && prUrl ? (
        <Text style={[styles.secondary, muted]} selectable>
          Copy PR link: {prUrl}
        </Text>
      ) : null}

      {!readOnly && showAttempts ? (
        <View style={styles.attemptsList}>
          {snapshot && snapshot.attempts.length > 0 ? (
            snapshot.attempts.map((session) => (
              <AttemptRow
                key={`${session.attempt}:${session.role}:${session.session_uuid}`}
                runId={snapshot.run_id}
                session={session}
                colors={colors}
              />
            ))
          ) : (
            <Text style={[styles.secondary, muted]}>No worker attempts recorded yet.</Text>
          )}
        </View>
      ) : null}
    </View>
  );
}

function RunNoticeCard({ item, theme }: PluginTimelineItemProps<RunNoticeItemData>) {
  const { title, targetId, attempt, kind, summary, prUrl, prIsDraft, checksStatus, reviewStatus } =
    item.data;
  const { colors } = theme;
  const label = noticeLabel(kind, prIsDraft);
  const tone = noticeTone(kind);
  const color =
    tone === "success"
      ? colors.statusSuccess
      : tone === "warning"
        ? colors.statusWarning
        : tone === "danger"
          ? colors.statusDanger
          : colors.foregroundMuted;
  const evidence = [
    checksStatus === "pass" ? "Checks passed" : checksStatus === "fail" ? "Checks failed" : null,
    reviewStatus === "pass" ? "Independent review passed" : reviewStatus === "changes" ? "Review requested changes" : null,
  ]
    .filter(Boolean)
    .join(" · ");

  return (
    <View
      testID="order-up-run-notice"
      style={[
        styles.noticeCard,
        { borderColor: colors.border, backgroundColor: colors.surface0, borderLeftColor: color },
      ]}
    >
      <Text style={[styles.noticeHeader, { color }]}>
        {label} · {title} · {targetId} · Attempt {attempt}
      </Text>
      {evidence ? <Text style={[styles.secondary, { color: colors.foregroundMuted }]}>{evidence}</Text> : null}
      <Text style={[styles.detail, { color: colors.foreground }]}>{summary}</Text>
      {prUrl ? (
        <Pressable
          accessibilityRole="link"
          {...Platform.select({ web: { href: prUrl } })}
          onPress={(event) => {
            event.preventDefault();
            void openExternalUrl(prUrl).catch(() => {});
          }}
          style={styles.action}
        >
          <Text style={[styles.actionText, { color: colors.accent }]}>
            {prIsDraft ? "Open draft PR" : "Open PR"}
          </Text>
          <Icon name="ExternalLink" size={14} color={colors.accent} />
        </Pressable>
      ) : null}
    </View>
  );
}

export function contributeRunCards(client: PluginClientContext) {
  if (typeof client.addTimelineRenderer !== "function") return () => {};
  const stopCard = client.addTimelineRenderer({
    kind: RUN_CARD_KIND,
    version: RUN_CARD_VERSION,
    schema: runCardItemDataSchema,
    Component: (props: PluginTimelineItemProps<RunCardItemData>) => (
      <RunCard key={props.item.data.runId} {...props} />
    ),
  });
  const stopNotice = client.addTimelineRenderer({
    kind: RUN_NOTICE_KIND,
    version: RUN_NOTICE_VERSION,
    schema: runNoticeItemDataSchema,
    Component: (props: PluginTimelineItemProps<RunNoticeItemData>) => (
      <RunNoticeCard key={props.item.data.eventId} {...props} />
    ),
  });
  return () => {
    stopCard();
    stopNotice();
  };
}

const styles = StyleSheet.create({
  card: { borderWidth: 1, borderLeftWidth: 3, borderRadius: 12, padding: 12, gap: 10 },
  noticeCard: { borderWidth: 1, borderLeftWidth: 3, borderRadius: 10, padding: 10, gap: 6 },
  noticeHeader: { fontSize: 12, lineHeight: 16, fontWeight: "600" },
  header: { flexDirection: "row", alignItems: "flex-start", gap: 10 },
  identity: { flex: 1, minWidth: 0, gap: 3 },
  title: { fontSize: 15, lineHeight: 20, fontWeight: "600" },
  metadata: { flexDirection: "row", flexWrap: "wrap", gap: 6 },
  secondary: { fontSize: 12, lineHeight: 17 },
  status: { flexDirection: "row", alignItems: "center", gap: 6, borderRadius: 12, paddingHorizontal: 8, paddingVertical: 4 },
  dot: { width: 6, height: 6, borderRadius: 3 },
  statusText: { fontSize: 12, lineHeight: 16, fontWeight: "600" },
  detail: { fontSize: 14, lineHeight: 20 },
  replyBox: { borderWidth: 1, borderRadius: 8, padding: 8, gap: 8 },
  replyInput: { minHeight: 56, borderWidth: 1, borderRadius: 6, padding: 8, fontSize: 13, lineHeight: 18 },
  replyActions: { flexDirection: "row", alignItems: "center", gap: 8 },
  footer: { flexDirection: "row", flexWrap: "wrap", alignItems: "center", gap: 6, borderTopWidth: 1, paddingTop: 8 },
  action: { minHeight: 44, minWidth: 44, flexDirection: "row", alignItems: "center", justifyContent: "center", gap: 6, paddingHorizontal: 11, borderRadius: 7 },
  primary: { borderWidth: 1 },
  actionText: { fontSize: 13, lineHeight: 18, fontWeight: "500" },
  attemptsList: { gap: 6 },
  attemptRow: { borderWidth: 1, borderRadius: 8, overflow: "hidden" },
  attemptHeader: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", minHeight: 44, paddingHorizontal: 10, paddingVertical: 8, gap: 8 },
  attemptTitle: { fontSize: 13, lineHeight: 18, fontWeight: "600" },
  transcriptBox: { borderTopWidth: 1, padding: 8, gap: 4 },
  readOnlyTag: { fontSize: 11, lineHeight: 14, fontWeight: "600", textTransform: "uppercase" },
  transcriptLine: { fontSize: 12, lineHeight: 16 },
});
