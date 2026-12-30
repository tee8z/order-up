import { useEffect, useRef, useState } from "react";
import { Pressable, Text, View } from "react-native";
import { useRpc, type PluginScreenProps } from "@getpaseo/plugin/client";
import { TextInput } from "@getpaseo/plugin/client/ui";
import type { Run } from "../shared/contracts";
import {
  currentFeedback, discussionReference, orderUpThreadRunReply, orderUpThreadRunSnapshot, protectedQuestion,
  type FeedbackTarget, type RunQuestion, type RunShare, type RunThreadSnapshot,
} from "../shared/paseo-threads";

type Colors = PluginScreenProps["theme"]["colors"];
export type InboxFeedbackProps = {
  run: Run;
  colors: Colors;
  openDiscussion: (agentId: string) => void;
};
export type ShareFeedbackProps = InboxFeedbackProps & { share: RunShare };

export function InboxFeedback(props: InboxFeedbackProps) {
  const { run } = props;
  if (!run.inbox_question || run.stage !== "needs_you") return null;
  return <BoundFeedback key={JSON.stringify([run.id, run.attempt, run.inbox_question])} {...props} />;
}

export function ShareFeedback(props: ShareFeedbackProps) {
  const { share, run } = props;
  if (share.run_id !== run.id || share.attempt !== run.attempt) return null;
  return <BoundFeedback key={JSON.stringify([run.id, run.attempt, share.item_id, share.revision,
    share.recipient, share.conversation_agent_id, share.answer])} {...props} />;
}

function BoundFeedback({ run, colors, openDiscussion, share }: InboxFeedbackProps & { share?: RunShare }) {
  const fetchRun = useRpc(orderUpThreadRunSnapshot);
  const [live, setLive] = useState<{ snapshot: RunThreadSnapshot; hosted: boolean } | null>();
  useEffect(() => {
    let active = true;
    void fetchRun({ runId: run.id, feedbackOnly: true }).then(result => {
      if (active) setLive(result.snapshot && !result.error
        ? { snapshot: result.snapshot, hosted: result.hostedChatReplies !== false } : null);
    }).catch(() => { if (active) setLive(null); });
    return () => { active = false; };
  }, [fetchRun, run.id]);
  if (!live) return <Text style={{ color: colors.foregroundMuted }}>
    {live === null ? "Cannot verify this item. Refresh the inbox." : "Checking discussion…"}
  </Text>;
  const q = run.inbox_question;
  const s = live.snapshot;
  const current = s.run_id === run.id && s.attempt === run.attempt && (share
    ? share.recipient === s.binding.owner && share.conversation_agent_id === s.binding.conversation_agent_id
    : q && q.server_id === s.binding.paseo_server_id && q.conversation_agent_id === s.binding.conversation_agent_id &&
      q.question_id === s.pending_question?.question_id && q.created === s.pending_question.created &&
      q.worker_agent_id === s.pending_question.worker_agent_id);
  if (!current) return <Text style={{ color: colors.foregroundMuted }}>Item changed. Refresh the inbox.</Text>;
  return <RunFeedback snapshot={s} share={share} colors={colors} hosted={live.hosted} openDiscussion={openDiscussion} />;
}

type FeedbackProps = {
  snapshot: RunThreadSnapshot;
  colors: Colors;
  hosted: boolean;
  share?: RunShare;
  openDiscussion?: InboxFeedbackProps["openDiscussion"];
};

export function RunFeedback(props: FeedbackProps) {
  const { snapshot: s, share } = props;
  const scope = { runId: s.run_id, attempt: s.attempt, recipient: s.binding.owner,
    serverId: s.binding.paseo_server_id, conversation: s.binding.conversation_agent_id };
  const target: FeedbackTarget = share
    ? { ...scope, kind: "share", itemId: share.item_id, revision: share.revision }
    : { ...scope, kind: "question", questionId: s.pending_question?.question_id ?? "" };
  const item = currentFeedback(s, target);
  if (!item) return props.openDiscussion
    ? <Text style={{ color: props.colors.foregroundMuted }}>Item changed. Refresh the inbox.</Text> : null;
  return <FeedbackForm key={JSON.stringify(target)} {...props} target={target} item={item} />;
}

export function recommendationButtonLabel(recommendation: string): string {
  const trimmed = recommendation.trim();
  return trimmed.length <= 36 ? trimmed : "Use recommendation";
}

function FeedbackForm({ target, item, colors, hosted, openDiscussion, snapshot }: FeedbackProps & {
  target: FeedbackTarget;
  item: RunQuestion | RunShare;
}) {
  const reply = useRpc(orderUpThreadRunReply);
  const [draft, setDraft] = useState("");
  const [status, setStatus] = useState<"idle" | "pending" | "accepted" | "stale" | "unknown">("idle");
  const [sentAnswer, setSentAnswer] = useState<string | null>(null);
  const sending = useRef(false);
  const input = useRef<React.ElementRef<typeof TextInput>>(null);
  const worker = "prompt" in item;
  const prompt = worker ? item.prompt : item.question;
  const protectedAction = worker && protectedQuestion(item);
  const limit = worker ? 12000 : 1600;
  const recommendation = item.recommendation?.trim() || null;
  const canQuickRecommend = Boolean(recommendation && recommendation.length <= limit);
  const alternateOptions = (item.options ?? []).filter(
    (option) => !recommendation || option.trim() !== recommendation,
  );
  const hasStructuredChoices = canQuickRecommend || alternateOptions.length > 0;
  const [composerOpen, setComposerOpen] = useState(!hasStructuredChoices);
  const [focusSeq, setFocusSeq] = useState(0);
  useEffect(() => {
    if (composerOpen && focusSeq > 0) {
      input.current?.focus();
    }
  }, [composerOpen, focusSeq]);
  const answer = draft.trim();
  const editable = status === "idle" || status === "unknown";

  const sendValue = async (rawValue: string) => {
    const value = rawValue.trim();
    if (sending.current || !editable || !value || value.length > limit) return;
    sending.current = true;
    setStatus("pending");
    try {
      const receipt = await reply({ target, answer: value });
      setStatus(receipt.status);
      if (receipt.status === "accepted") {
        setSentAnswer(value);
      }
    } catch {
      setStatus("unknown");
      sending.current = false;
    }
  };

  const text = { color: colors.foreground, flexShrink: 1 };
  const muted = { color: colors.foregroundMuted };
  const button = (
    label: string,
    onPress: () => void,
    options?: {
      disabled?: boolean;
      selected?: boolean;
      tone?: "commit" | "subtle";
      a11y?: string;
      testID?: string;
    },
  ) => {
    const disabled = options?.disabled ?? false;
    const selected = options?.selected;
    const isCommit = options?.tone === "commit";
    return (
      <Pressable
        testID={options?.testID}
        accessibilityRole="button"
        accessibilityLabel={options?.a11y ?? label}
        accessibilityState={{ disabled, ...(selected !== undefined ? { selected } : {}) }}
        disabled={disabled}
        onPress={onPress}
        style={({ pressed }) => ({
          minHeight: 44,
          minWidth: 44,
          paddingHorizontal: 13,
          paddingVertical: 10,
          justifyContent: "center",
          alignItems: "center",
          borderRadius: 8,
          borderWidth: 1,
          borderColor: isCommit
            ? colors.statusSuccess
            : selected
              ? colors.accent
              : colors.border,
          backgroundColor: isCommit
            ? colors.statusSuccess
            : selected
              ? colors.surface2
              : colors.surface0,
          opacity: disabled || pressed ? 0.65 : 1,
        })}
      >
        <Text
          style={{
            color: isCommit ? colors.accentForeground : colors.foreground,
            fontWeight: isCommit ? "700" : "600",
          }}
        >
          {label}
        </Text>
      </Pressable>
    );
  };

  const primaryRecLabel = recommendation ? recommendationButtonLabel(recommendation) : null;
  const showRecTextLine = Boolean(
    recommendation &&
      (hosted || protectedAction || !canQuickRecommend || primaryRecLabel === "Use recommendation"),
  );
  const deliveredLabel = worker ? "Answer sent" : "Feedback recorded";

  return (
    <View style={{ gap: 8, minWidth: 0, paddingVertical: 8 }}>
      <Text style={muted}>{snapshot.identifier} · Attempt {target.attempt} · {worker
        ? "Worker waiting" : `Shared result · ${item.item_id} · Revision ${item.revision}`}</Text>
      {!worker && <Text selectable style={text}>{item.summary}</Text>}
      {prompt && (!worker || openDiscussion) && <Text selectable style={[text, { fontWeight: "600" }]}>{prompt}</Text>}
      {showRecTextLine && recommendation && (
        <Text testID="feedback-recommended-text" selectable style={text}>
          Recommended · {recommendation}
        </Text>
      )}
      {worker && item.rationale && <Text style={muted}>{item.rationale}</Text>}
      {prompt && <Text style={muted}>{worker ? "An answer can resume this task." : "Feedback is optional. Work continues."}
        {" "}Use the dedicated workflow for merge, deployment or release approval.</Text>}
      {item.answer != null ? (
        <Text testID="feedback-accepted" selectable style={{ color: colors.statusSuccess, fontWeight: "600" }}>
          Accepted · {item.answer}
        </Text>
      ) : sentAnswer != null ? (
        <Text testID="feedback-sent" selectable style={{ color: colors.statusSuccess, fontWeight: "600" }}>
          {deliveredLabel} · {sentAnswer}
        </Text>
      ) : !prompt || protectedAction ? null : hosted ? (
        <>
          {item.options?.map((option, i) => <Text key={i} style={text}>{option}</Text>)}
          <Text style={muted}>In the original chat, send your answer with this reference.</Text>
          <Text selectable style={text}>{discussionReference(target)}</Text>
        </>
      ) : (
        <>
          {editable && (
            <>
              {/* Two-tier action hierarchy: 1 prominent 1-click recommended action + secondary controls */}
              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", gap: 8 }}>
                {canQuickRecommend && recommendation && primaryRecLabel && button(
                  primaryRecLabel,
                  () => { void sendValue(recommendation); },
                  {
                    tone: "commit",
                    a11y: `Send recommended answer: ${recommendation}`,
                    testID: "feedback-primary-recommend",
                  },
                )}
                {hasStructuredChoices && button(
                  composerOpen ? "Hide custom reply" : "Custom reply",
                  () => {
                    const nextOpen = !composerOpen;
                    setComposerOpen(nextOpen);
                    if (nextOpen) setFocusSeq((seq) => seq + 1);
                  },
                  {
                    tone: "subtle",
                    testID: "feedback-toggle-custom",
                  },
                )}
                {openDiscussion && button(
                  "Open discussion",
                  () => openDiscussion(target.conversation),
                  { tone: "subtle", testID: "feedback-open-discussion" },
                )}
              </View>

              {alternateOptions.length > 0 && (
                <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 6 }}>
                  {alternateOptions.map((option, i) => (
                    <View key={i}>
                      {button(
                        option,
                        () => {
                          setDraft(option);
                          setComposerOpen(true);
                          setFocusSeq((seq) => seq + 1);
                        },
                        {
                          disabled: option.length > limit,
                          selected: draft === option,
                          tone: "subtle",
                        },
                      )}
                    </View>
                  ))}
                </View>
              )}

              {composerOpen && (
                <View style={{ gap: 8 }}>
                  <TextInput
                    ref={input}
                    accessibilityLabel={worker ? "Answer to worker question" : "Optional feedback"}
                    placeholder={item.options?.length ? "Choose an option or write a response" : "Write a response"}
                    placeholderTextColor={colors.foregroundMuted}
                    value={draft}
                    onChangeText={setDraft}
                    multiline
                    maxLength={limit}
                    style={{
                      ...text,
                      minHeight: 64,
                      padding: 10,
                      borderWidth: 1,
                      borderColor: colors.border,
                      borderRadius: 8,
                    }}
                  />
                  <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 8 }}>
                    {button(
                      worker ? "Send answer" : "Send feedback",
                      () => { void sendValue(draft); },
                      {
                        disabled: !answer || answer.length > limit,
                        tone: canQuickRecommend ? "subtle" : "commit",
                        testID: "feedback-send-custom",
                      },
                    )}
                  </View>
                </View>
              )}
            </>
          )}
          {status !== "idle" && status !== "accepted" && (
            <Text accessibilityLiveRegion="polite" style={text}>
              {status === "pending"
                ? "Sending…"
                : status === "stale"
                  ? "Already answered or changed. Refresh to check the discussion."
                  : "Delivery unconfirmed. Check the discussion before retrying."}
            </Text>
          )}
        </>
      )}
      {openDiscussion && (!editable || hosted || !prompt || protectedAction || item.answer != null || sentAnswer != null) && (
        <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 8 }}>
          {button("Open full discussion", () => openDiscussion(target.conversation))}
        </View>
      )}
    </View>
  );
}
