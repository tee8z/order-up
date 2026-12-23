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

function FeedbackForm({ target, item, colors, hosted, openDiscussion, snapshot }: FeedbackProps & {
  target: FeedbackTarget;
  item: RunQuestion | RunShare;
}) {
  const reply = useRpc(orderUpThreadRunReply);
  const [draft, setDraft] = useState("");
  const [status, setStatus] = useState<"idle" | "pending" | "accepted" | "stale" | "unknown">("idle");
  const sending = useRef(false);
  const input = useRef<React.ElementRef<typeof TextInput>>(null);
  const worker = "prompt" in item;
  const prompt = worker ? item.prompt : item.question;
  const protectedAction = worker && protectedQuestion(item);
  const answer = draft.trim();
  const limit = worker ? 12000 : 1600;
  const editable = status === "idle" || status === "unknown";
  const send = async () => {
    if (sending.current || !editable || !answer || answer.length > limit) return;
    sending.current = true;
    setStatus("pending");
    try {
      const receipt = await reply({ target, answer });
      setStatus(receipt.status);
    } catch {
      setStatus("unknown");
      sending.current = false;
    }
  };
  const text = { color: colors.foreground, flexShrink: 1 };
  const muted = { color: colors.foregroundMuted };
  const button = (label: string, onPress: () => void, disabled = false, selected?: boolean) => (
    <Pressable accessibilityRole="button" accessibilityLabel={label}
      accessibilityState={{ disabled, selected }} disabled={disabled} onPress={onPress}
      style={({ pressed }) => ({ minHeight: 44, padding: 10, justifyContent: "center",
        borderRadius: 8, borderWidth: 1, borderColor: selected ? colors.accent : colors.border,
        backgroundColor: selected ? colors.surface2 : colors.surface0, opacity: disabled || pressed ? 0.6 : 1 })}>
      <Text style={text}>{label}</Text>
    </Pressable>
  );
  return (
    <View style={{ gap: 8, minWidth: 0, paddingVertical: 8 }}>
      <Text style={muted}>{snapshot.identifier} · Attempt {target.attempt} · {worker
        ? "Worker waiting" : `Shared result · ${item.item_id} · Revision ${item.revision}`}</Text>
      {!worker && <Text selectable style={text}>{item.summary}</Text>}
      {prompt && (!worker || openDiscussion) && <Text selectable style={text}>{prompt}</Text>}
      {item.recommendation && <Text style={text}>Suggested answer · {item.recommendation}</Text>}
      {worker && item.rationale && <Text style={muted}>{item.rationale}</Text>}
      {prompt && <Text style={muted}>{worker ? "An answer can resume this task." : "Feedback is optional. Work continues."}
        {" "}Use the dedicated workflow for merge, deployment or release approval.</Text>}
      {item.answer != null ? <Text selectable style={text}>Accepted · {item.answer}</Text>
        : !prompt || protectedAction ? null
        : hosted ? <>
          {item.options?.map((option, i) => <Text key={i} style={text}>{option}</Text>)}
          <Text style={muted}>In the original chat, send your answer with this reference.</Text>
          <Text selectable style={text}>{discussionReference(target)}</Text>
        </> : <>
          {editable && <>
            {item.options?.map((option, i) => <View key={i}>
              {button(option, () => {
                setDraft(option);
                input.current?.focus();
              }, option.length > limit, draft === option)}
            </View>)}
            <TextInput ref={input} accessibilityLabel={worker ? "Answer to worker question" : "Optional feedback"}
              placeholder={item.options?.length ? "Choose an option or write a response" : "Write a response"} placeholderTextColor={colors.foregroundMuted}
              value={draft} onChangeText={setDraft} multiline maxLength={limit}
              style={{ ...text, minHeight: 64, padding: 10, borderWidth: 1, borderColor: colors.border, borderRadius: 8 }} />
            {button(worker ? "Send answer" : "Send feedback", send, !answer || answer.length > limit)}
          </>}
          {status !== "idle" && <Text accessibilityLiveRegion="polite" style={text}>
            {status === "pending" ? "Sending…" : status === "accepted" ? "Accepted"
              : status === "stale" ? "Already answered or changed. Refresh to check the discussion."
              : "Delivery unconfirmed. Check the discussion before retrying."}
          </Text>}
        </>}
      {openDiscussion && button("Open full discussion", () => openDiscussion(target.conversation))}
    </View>
  );
}
