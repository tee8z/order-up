import { useEffect, useRef, useState } from "react";
import { Text, View } from "react-native";
import { useRpc, type PluginScreenProps } from "@getpaseo/plugin/client";
import { TextInput } from "@getpaseo/plugin/client/ui";
import type { Attention } from "../shared/workstreams";
import { expediterAdvice, expediterAnswer, expediterQuestion, type QuestionSlide } from "../shared/expediter";
import { orderUpThreadRunReply } from "../shared/paseo-threads";
import { scrubCatchupText } from "../shared/catchup";
import { PassButton, passBrassText } from "./pass-ui";

type Props = {
  c: PluginScreenProps["theme"]["colors"];
  items: readonly Attention[];
  visible: readonly { runId: string | null }[];
  openAgent?: (id: string) => void;
  openTask: (id: number) => void;
  openHistory: (runId: string) => void;
  refresh: () => void;
};
type Advice = { answer: string; reason: string };
const row = { flexDirection: "row", flexWrap: "wrap", alignItems: "center", gap: 8 } as const;

export function Expediter(props: Props) {
  const { c, items, visible } = props;
  const [selected, select] = useState<string | null>(null);
  const [notice, setNotice] = useState("");
  const [sent, setSent] = useState<string[]>([]);
  const drafts = useRef(new Map<string, string>());
  const questions = new Map<string, Attention>();
  for (const item of items) {
    if (item.action === "decide" && item.stage === "needs_you" && item.runId && (item.section ?? "now") === "now")
      questions.set(item.runId, item);
  }
  // Preserve the current card through reordering and use the same project filter as Now.
  const ids = [
    ...new Set(visible.map((item) => item.runId).filter((id): id is string => !!id && questions.has(id))),
  ];
  const remaining = ids.filter((id) => !sent.includes(id));
  const index = selected ? Math.max(0, remaining.indexOf(selected)) : 0;
  const runId = selected && remaining[index];
  const item = runId && questions.get(runId);
  if (!ids.length && !notice) return null;
  return (
    <View
      style={{
        marginBottom: 12,
        padding: 14,
        gap: 10,
        borderWidth: 1,
        borderColor: c.border,
        borderRadius: 12,
        backgroundColor: c.surface1,
      }}
    >
      <View style={{ ...row, justifyContent: "space-between" }}>
        <Text style={{ color: passBrassText(c), fontWeight: "700" }}>Expediter</Text>
        {runId ? (
          <Text style={{ color: c.foreground }}>
            Question {index + 1} of {remaining.length}
          </Text>
        ) : (
          ids.length > 0 && (
            <PassButton
              c={c}
              variant="primary"
              label={`Review ${ids.length} question${ids.length === 1 ? "" : "s"}`}
              onPress={() => {
                setSent([]);
                setNotice("");
                select(ids[0]);
              }}
            />
          )
        )}
      </View>
      {!!notice && (
        <Text accessibilityLiveRegion="polite" style={{ color: c.foregroundMuted }}>
          {notice}
        </Text>
      )}
      {runId && item && (
        <Slide
          {...props}
          key={JSON.stringify([runId, item.attempt, item.movedAt])}
          runId={runId}
          item={item}
          next={remaining[index + 1]}
          drafts={drafts.current}
          back={
            remaining.length > 1
              ? () => select(remaining[(index + remaining.length - 1) % remaining.length])
              : undefined
          }
          skip={remaining.length > 1 ? () => select(remaining[(index + 1) % remaining.length]) : undefined}
          close={() => {
            select(null);
            setNotice("");
          }}
          delivered={(message) => {
            setSent((prev) => [...prev, runId]);
            select(remaining.length > 1 ? remaining[(index + 1) % remaining.length] : null);
            setNotice(message);
            props.refresh();
          }}
        />
      )}
    </View>
  );
}

function Slide({
  c,
  runId,
  item,
  next,
  openAgent,
  openTask,
  openHistory,
  refresh,
  drafts,
  back,
  skip,
  close,
  delivered,
}: Props & {
  runId: string;
  next?: string;
  item: Attention;
  drafts: Map<string, string>;
  back?: () => void;
  skip?: () => void;
  close: () => void;
  delivered: (message: string) => void;
}) {
  const read = useRpc(expediterQuestion);
  const advise = useRpc(expediterAdvice);
  const send = useRpc(expediterAnswer);
  const reply = useRpc(orderUpThreadRunReply);
  const [slide, setSlide] = useState<QuestionSlide | null>();
  const [advice, setAdvice] = useState<Advice | null>();
  const [draft, setDraft] = useState("");
  const [editing, edit] = useState(false);
  const [loading, reload] = useState(0);
  const [error, setError] = useState("");
  const [pending, setPending] = useState(false);
  const locked = useRef(false);
  useEffect(() => {
    let active = true;
    setSlide(undefined);
    setAdvice(undefined);
    setError("");
    void read({ runId })
      .then(async (current) => {
        if (!active) return;
        setSlide(current);
        if (!current) return;
        const saved = drafts.get(current.revision) ?? "";
        setDraft(saved);
        edit(!!saved);
        if (current.recommendation) {
          setAdvice({ answer: current.recommendation, reason: current.rationale ?? "" });
        } else if (current.mode === "inspect" && current.conversation) {
          setAdvice(null);
        } else {
          const suggestion = await advise({ runId, revision: current.revision }).catch(() => null);
          if (active) setAdvice(suggestion);
        }
      })
      .catch(() => {
        if (active) setSlide(null);
      });
    return () => {
      active = false;
    };
  }, [runId, loading]);
  // Warm only the following slide while the owner considers this one.
  useEffect(() => {
    if (!next || !slide || advice === undefined) return;
    let active = true;
    void read({ runId: next })
      .then((current) => {
        if (active && current && !current.recommendation && current.mode !== "inspect") {
          return advise({ runId: next, revision: current.revision });
        }
      })
      .catch(() => {
        /* The foreground request handles failures. */
      });
    return () => {
      active = false;
    };
  }, [next, slide, advice]);
  const submit = async (answer: string) => {
    answer = answer.trim();
    if (locked.current || !slide || slide.mode === "inspect" || !answer || answer.length > 2000 || error) return;
    locked.current = true;
    setPending(true);
    try {
      const status = slide.direct
        ? (await reply({ target: slide.direct, answer })).status
        : await send({ runId, revision: slide.revision, answer });
      if (status === "accepted" || status === "sent") {
        drafts.delete(slide.revision);
        delivered(
          status === "sent"
            ? "Sent to the original chat. The question stays on Now until the worker receives it."
            : "The worker received your answer.",
        );
        return;
      }
      setError(
        status === "busy"
          ? "Chat unavailable or busy. Check the original chat before retrying."
          : "This question changed. Reload to review it again.",
      );
    } catch {
      setError("Delivery uncertain. Check the original discussion before retrying.");
    }
    locked.current = false;
    setPending(false);
  };
  const text = { color: c.foreground };
  const muted = { color: c.foregroundMuted };
  const writable = slide && slide.mode !== "inspect";
  return (
    <>
      <Text style={muted}>
        {item.issueRef ? item.issueRef + " · " : ""}
        {scrubCatchupText(item.title)}
      </Text>
      {!slide ? (
        <Text style={muted}>{slide === null ? "Could not verify this question." : "Checking question…"}</Text>
      ) : (
        <>
          <Text selectable style={{ ...text, fontWeight: "700", fontSize: 17 }}>
            {slide.prompt}
          </Text>
          {advice ? (
            <View style={{ gap: 5, backgroundColor: c.surface2, padding: 12, borderRadius: 8 }}>
              <Text style={{ color: passBrassText(c), fontWeight: "700" }}>Model recommendation</Text>
              <Text selectable style={text}>
                {advice.answer}
              </Text>
              {!!advice.reason && (
                <Text selectable style={muted}>
                  {advice.reason}
                </Text>
              )}
            </View>
          ) : advice === undefined ? (
            <Text style={muted}>Getting a model recommendation…</Text>
          ) : (
            writable && <Text style={muted}>Recommendation unavailable. You can still answer.</Text>
          )}
          {!writable && (
            <Text style={muted}>
              {slide.conversation
                ? "Decide in the original discussion."
                : "No linked chat. Review the task history before acting."}
            </Text>
          )}
          {writable && !error && (
            <>
              {slide.mode === "chat" && <Text style={muted}>Your answer goes through the original chat.</Text>}
              <View style={row}>
                {advice && !editing && advice.answer.length <= 2000 && (
                  <PassButton
                    c={c}
                    label="Send recommendation"
                    variant="primary"
                    disabled={pending}
                    onPress={() => void submit(advice.answer)}
                  />
                )}
                {!editing &&
                  [...new Set(slide.options)]
                    .filter((o) => o !== advice?.answer && o.length <= 2000)
                    .map((o) => (
                      <PassButton
                        key={o}
                        c={c}
                        label={o}
                        accessibilityLabel={"Send answer " + o}
                        disabled={pending}
                        onPress={() => void submit(o)}
                      />
                    ))}
                <PassButton
                  c={c}
                  label={editing ? "Cancel" : "Write my own"}
                  disabled={pending}
                  onPress={() => edit(!editing)}
                />
              </View>
              {editing && (
                <>
                  <TextInput
                    accessibilityLabel="Your answer"
                    value={draft}
                    multiline
                    editable={!pending}
                    maxLength={2000}
                    onChangeText={(value) => {
                      setDraft(value);
                      drafts.set(slide.revision, value);
                    }}
                    style={{
                      ...text,
                      borderWidth: 1,
                      borderColor: c.border,
                      padding: 10,
                      borderRadius: 8,
                      minHeight: 70,
                    }}
                  />
                  <PassButton
                    c={c}
                    label="Send answer"
                    variant="primary"
                    disabled={pending || !draft.trim()}
                    onPress={() => void submit(draft)}
                  />
                </>
              )}
              {pending && <Text style={muted}>Sending…</Text>}
            </>
          )}
        </>
      )}
      {!!error && (
        <Text accessibilityRole="alert" style={{ color: c.statusWarning }}>
          {error}
        </Text>
      )}
      <View style={row}>
        {(slide === null || !!error) && (
          <PassButton
            c={c}
            label="Reload"
            onPress={() => {
              refresh();
              reload((n) => n + 1);
            }}
          />
        )}
        {back && <PassButton c={c} label="Previous" disabled={pending} onPress={back} />}
        {skip && <PassButton c={c} label="Skip" disabled={pending} onPress={skip} />}
        {slide?.conversation && openAgent ? (
          <PassButton
            c={c}
            label="Open chat"
            variant="subtle"
            disabled={pending}
            onPress={() => openAgent(slide.conversation!)}
          />
        ) : item.issueId != null ? (
          <PassButton c={c} label="Open task" disabled={pending} onPress={() => openTask(item.issueId!)} />
        ) : (
          item.issueRef && (
            <PassButton c={c} label="Open history" disabled={pending} onPress={() => openHistory(runId)} />
          )
        )}
        <PassButton c={c} label="Close" variant="subtle" disabled={pending} onPress={close} />
      </View>
    </>
  );
}
