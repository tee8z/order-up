import { attemptLabel, retryAllowed } from "./flow-view";
import { InboxFeedback, ShareFeedback } from "./feedback";
import { combinePages, currentShareChat, previewKey, shareControls, shareGroups, type Preview } from "./share-digest";
import { DeliveryPanel } from "./delivery";
import { useAgents, useRpc, type AgentRef, type PluginScreenProps } from "@getpaseo/plugin/client";
import { ExternalLink, Markdown } from "@getpaseo/plugin/client/ui";
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState, type ReactNode } from "react";
import { Pressable, ScrollView, Text, TextInput, View } from "react-native";
import { kitchenRpc, type Digest, type Issue, type Run } from "../shared/contracts";
import { orderUpSnapshot } from "../shared/decisions";
import { MaintenanceForm } from "./maintenance";
import { AgentChip } from "./agent-chip";
import { decodeAgents, encodeAgentGroup } from "./andon-view";
import { agentsOf, rank, runOf, working, type Grouped } from "./board-view";
import {
  formatProviderModel,
  independenceLabel,
  interactiveProviderStatus,
  providerDisplayName,
  providerFamilyLabel,
  providerLiveStatusSpec,
  providerModelSummary,
  type LiveStatusTone,
} from "./provider-format";
import {
  ago,
  currentRuns,
  filterCatalogModels,
  formatScheduleTime,
  isValidScheduleTime,
  laneOf,
  MODEL_ID,
  readAt,
  runTone,
  slugFamily,
  taskGroups,
  type RunTone,
} from "./inbox-view";
import {
  ChitDivider,
  HEAT_LAMP_TINT,
  PASS_BRASS,
  PassClocheMark,
  PassRailRule,
  PassTag,
  passBrassText,
} from "./pass-ui";
import type { RpcInput } from "@getpaseo/plugin";
import { currentChat, currentRunChat, inboxStatus, ownerInbox, type OwnerCard } from "./owner-inbox";
import { openPaseoAgent } from "./web";

type Colors = PluginScreenProps["theme"]["colors"];

const stageName: Record<string, string> = {
  queued: "Queued",
  preparing: "Preparing",
  coding: "Building the change",
  packaging: "Saving candidate",
  verification_queued: "Waiting for verification",
  review_queued: "Waiting for review",
  checking: "Running checks",
  reviewing: "Sous Chef review",
  ready: "Ready for review",
  publish_queued: "Preparing pull request",
  publishing: "Publishing draft",
  publication_attention: "Checking publication",
  publication_retry: "Retrying publication",
  pr_open: "Pull request open",
  merged: "Pull request merged",
  closed: "Pull request closed",
  needs_you: "Needs you",
  failed: "Checks failed",
  interrupted: "Interrupted",
  cancelled: "Stopped",
  done: "Complete",
  claiming: "Queuing",
};
const fleetPreparation: Record<string, string> = {
  linked: "No implementation run",
  creating: "Creation unconfirmed",
  linking: "Link pending",
  rejected: "Creation rejected",
};
function toneColor(tone: RunTone, c: Colors): string {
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

function SectionEyebrow({
  num,
  accent,
  tail,
  right,
  c,
}: {
  num?: string;
  accent: string;
  tail?: string;
  right?: ReactNode;
  c: Colors;
}) {
  return (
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
          marginRight: 8,
        }}
      >
        {num ? `${num} · ` : ""}
        <Text style={{ color: passBrassText(c) }}>{accent}</Text>
        {tail ? ` · ${tail}` : ""}
      </Text>
      {right}
    </View>
  );
}

function StatusPill({
  label,
  color,
  tint,
  c,
}: {
  label: string;
  color: string;
  tint?: string;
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
        backgroundColor: tint ?? c.surface2,
        alignSelf: "flex-start",
      }}
    >
      <Text style={{ color, fontSize: 11, fontWeight: "700" }}>{label}</Text>
    </View>
  );
}

function SummaryTile({
  eyebrow,
  value,
  sub,
  toneColor: topColor,
  tint,
  compact,
  action,
  c,
}: {
  eyebrow: string;
  value: string;
  sub: string;
  toneColor: string;
  tint?: string;
  compact: boolean;
  action?: ReactNode;
  c: Colors;
}) {
  return (
    <View
      style={{
        flex: 1,
        minWidth: compact ? "92%" : 220,
        backgroundColor: tint ?? c.surface1,
        borderRadius: 10,
        padding: 12,
        marginRight: 8,
        marginBottom: 8,
        borderWidth: 1,
        borderTopWidth: 3,
        borderColor: c.border,
        borderTopColor: topColor,
        justifyContent: "space-between",
      }}
    >
      <View>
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
        <Text style={{ color: c.foreground, fontSize: 18, fontWeight: "800", marginTop: 3 }}>
          {value}
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 3 }}>{sub}</Text>
      </View>
      {action ? <View style={{ marginTop: 4 }}>{action}</View> : null}
    </View>
  );
}

function PillButton({
  label,
  onPress,
  disabled = false,
  tone = "subtle",
  selected = false,
  c,
  a11y,
}: {
  label: string;
  onPress: () => void;
  disabled?: boolean;
  tone?: "primary" | "attention" | "danger" | "subtle" | "ghost";
  selected?: boolean;
  c: Colors;
  a11y?: string;
}) {
  const borderColor = selected
    ? c.accent
    : tone === "primary"
      ? c.accent
      : tone === "attention"
        ? c.statusWarning
        : tone === "danger"
          ? c.statusDanger
          : c.border;
  const backgroundColor = selected
    ? c.surface2
    : tone === "primary"
      ? c.accent
      : tone === "attention"
        ? HEAT_LAMP_TINT
        : tone === "ghost"
          ? "transparent"
          : c.surface2;
  const textColor = selected
    ? c.foreground
    : tone === "primary"
      ? c.accentForeground
      : tone === "attention"
        ? c.statusWarning
        : tone === "danger"
          ? c.statusDanger
          : tone === "ghost"
            ? c.foregroundMuted
            : c.foreground;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={a11y ?? label}
      accessibilityState={{ disabled, selected: selected || undefined }}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => ({
        alignSelf: "flex-start",
        minHeight: 44,
        minWidth: 44,
        justifyContent: "center",
        alignItems: "center",
        paddingHorizontal: 14,
        paddingVertical: 8,
        borderRadius: 8,
        borderWidth: 1,
        borderColor,
        backgroundColor,
        opacity: disabled ? 0.5 : pressed ? 0.78 : 1,
        marginRight: 8,
        marginTop: 6,
      })}
    >
      <Text
        style={{
          color: textColor,
          fontSize: 12.5,
          fontWeight: selected || tone === "primary" || tone === "attention" ? "700" : "600",
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
}

// only: the tabs to offer, when another screen hosts these controls and supplies its
// own heading. openIssue: the task to open on arrival, so one board can hand off to it.
// embedded: render inside a parent ScrollView without duplicating screen chrome or footer.
export type InboxProps = PluginScreenProps & {
  only?: readonly string[];
  openIssue?: number | null;
  embedded?: boolean;
  backLabel?: string;
  onBack?: () => void;
};

export function InboxScreen(props: InboxProps) {
  return <HostInbox key={props.host.id} {...props} />;
}

function HostInbox({
  theme,
  layout,
  host,
  navigation,
  only,
  openIssue,
  embedded = false,
  backLabel,
  onBack,
}: InboxProps) {
  const rpc = useRpc(kitchenRpc);
  const refreshWorkstreams = useRpc(orderUpSnapshot);
  const cache = useQueryClient();
  const [tab, setTab] = useState(only ? only[0] : "Needs you");
  // Secondary actions stay shut. Ten of equal weight hid the one that mattered.
  const [more, setMore] = useState(false);
  const [selected, setSelected] = useState<number | null>(openIssue ?? null);
  const [reply, setReply] = useState("");
  const [title, setTitle] = useState("");
  const [description, setDescription] = useState("");
  const [directTarget, setDirectTarget] = useState("");
  const [chosenProject, setChosenProject] = useState<number | null>();
  const [editSeq, setEditSeq] = useState<number | null>(null);
  const [editTitle, setEditTitle] = useState("");
  const [editDescription, setEditDescription] = useState("");
  const [targetId, setTargetId] = useState("");
  const [hour, setHour] = useState("09");
  const [minute, setMinute] = useState("00");
  const [scheduleDirty, setScheduleDirty] = useState(false);
  const [modelQuery, setModelQuery] = useState<Record<string, string>>({});
  const [notice, setNotice] = useState("");
  // Tickets whose earlier runs the owner asked to see. Collapsed by default.
  const [expanded, setExpanded] = useState<ReadonlySet<string>>(new Set());
  // Scope caches to this host: never display another daemon's inbox after switching hosts.
  const key = ["lific-kitchen", host.id];
  const snapshot = useQuery({
    queryKey: key,
    queryFn: () => rpc({ action: "snapshot" }),
    refetchInterval: 15000,
  });
  const detail = useQuery({
    queryKey: [...key, "detail", selected],
    queryFn: () => rpc({ action: "detail", issue_id: selected! }),
    enabled: selected !== null,
    refetchInterval: 15000,
  });
  const decisionChat = useMutation({
    mutationFn: async (waitId: number) => {
      await refreshWorkstreams({});
      const fresh = await detail.refetch({ throwOnError: true });
      return fresh.data?.issue?.waits.some((wait) => wait.id === waitId && !wait.paseo_agent_id);
    },
    onSuccess: (pending) => setNotice(pending ? "The Paseo decision chat is still pending." : ""),
    onError: () => setNotice("Could not refresh the Paseo decision chat."),
  });
  const mutation = useMutation({
    mutationFn: (input: RpcInput<typeof kitchenRpc>) => rpc(input),
    onSuccess: async (data, input) => {
      setNotice(data.message || "Saved.");
      setReply("");
      if (input.action === "edit") setEditSeq(null);
      if (input.action === "enqueue_run") {
        setNotice(data.identifier ? `Queued ${data.identifier} on ${input.target_id}.` : "Queued direct order.");
        setDirectTarget("");
        void cache.invalidateQueries({ queryKey: ["order-up.board", host.id] });
        void cache.invalidateQueries({ queryKey: ["order-up.runs", host.id] });
      }
      if (input.action === "create" || input.action === "enqueue_run") {
        setTitle("");
        setDescription("");
        setChosenProject(undefined);
      }
      await cache.invalidateQueries({ queryKey: key });
      if (input.action === "schedule") setScheduleDirty(false);
      if (input.action === "builder_watcher") {
        await cache.invalidateQueries({ queryKey: ["order-up.board", host.id] });
      }
    },
    onError: async (error) => {
      setNotice(error.message);
      await cache.invalidateQueries({ queryKey: key });
    },
  });
  // This host's working agents, grouped the way the board groups them, so a task shows
  // the same threads on both screens.
  const agents = useAgents({
    hosts: [host.id],
    where: (agent) => !agent.background && working(agent),
    orderBy: (left, right) => rank(left) - rank(right),
    groupBy: runOf,
  }) as Grouped<AgentRef>;
  // Live non-closed active agents on this host, used by Ops -> Providers to show which
  // providers and models are actively running on the builder right now.
  const liveAgentGroups = useAgents({
    hosts: [host.id],
    where: (agent) => agent.status !== "closed" && working(agent),
    orderBy: (left, right) => rank(left) - rank(right),
    groupBy: encodeAgentGroup,
  });
  const liveActiveAgents = decodeAgents(liveAgentGroups);

  const data = snapshot.data;
  useEffect(() => {
    if (!data?.schedule || scheduleDirty) return;
    setHour(String(data.schedule.hour).padStart(2, "0"));
    setMinute(String(data.schedule.minute).padStart(2, "0"));
  }, [data?.schedule?.hour, data?.schedule?.minute, scheduleDirty]);

  const prefs = data?.agents;
  const runs = data?.runs ?? [];
  const issues = data?.issues ?? [];
  const now = Date.now();
  // One card per ticket. A superseded attempt is history, not something to act on.
  const { current, earlier } = currentRuns(runs);
  const inbox = ownerInbox(issues, current);
  const complete = !!(data?.inbox && data.issues && data.runs) && !snapshot.error && !snapshot.isPaused;
  const [questionKey, setQuestionKey] = useState<string>();
  const [preview, setPreview] = useState<string>();
  const [showHidden, setShowHidden] = useState(false);
  const digestKey = [...key, "shares"];
  const shares = useInfiniteQuery({
    queryKey: digestKey,
    enabled: complete && tab === "Needs you" && selected === null,
    initialPageParam: null as Digest["next"],
    queryFn: async ({ pageParam }) => {
      const { digest } = await rpc({ action: "share_digest", before: pageParam });
      if (!digest || digest.server_id !== host.id) throw new Error("Share digest unavailable.");
      return digest;
    },
    getNextPageParam: page => page.next,
    refetchInterval: 15000,
    retry: false,
  });
  const pages = complete && !shares.error && !shares.isPaused ? shares.data?.pages : undefined;
  const digest = shareGroups(combinePages(pages, host.id), current, host.id, now);
  const markShare = useMutation({
    mutationFn: ({ item, mark }: { item: Preview; mark: "read" | "archive" | "snooze" | "restore" }) =>
      rpc({ action: "mark_share", event_id: item.event_id, expected: item.marker, mark }),
    onError: () => setNotice("Could not update this share. Check the refreshed digest."),
    onSuccess: (_, { mark }) => {
      if (mark === "restore") setShowHidden(false);
      if (mark !== "read") setPreview(undefined);
    },
    onSettled: () => cache.invalidateQueries({ queryKey: digestKey, exact: true }),
  });
  async function navigateToDecision(agentId?: string) {
    if (!agentId) {
      void snapshot.refetch();
      if (selected !== null) void detail.refetch();
      setNotice("This decision changed. Check the refreshed inbox.");
      return;
    }
    if (navigation) await navigation.openAgent({ agentId, serverId: host.id });
    else await openPaseoAgent(host.id, agentId);
  }
  const decisionError = () => setNotice("Could not verify or open this decision. Refresh and try again.");
  const openDecision = useMutation({
    mutationFn: async (item: OwnerCard) => {
      const fresh = await rpc({ action: "detail", issue_id: item.issue.id });
      await navigateToDecision(currentChat(fresh.issue, item));
    },
    onError: decisionError,
  });
  const openShare = useMutation({
    mutationFn: async (item: Preview) => {
      const [fresh, refreshed] = await Promise.all([
        rpc({ action: "snapshot" }), shares.refetch({ throwOnError: true }),
      ]);
      const live = refreshed.isPaused ? undefined : combinePages(refreshed.data?.pages, host.id);
      const agent = currentShareChat(item, live, currentRuns(fresh.runs ?? []).current, host.id);
      if (!fresh.inbox || !fresh.issues || !agent) {
        void snapshot.refetch();
        setNotice("This share changed or the discussion is unavailable. Check the refreshed digest.");
        return;
      }
      await navigateToDecision(agent);
    },
    onError: () => setNotice("Could not verify or open this discussion. Refresh and try again."),
  });
  const openRunDecision = useMutation({
    mutationFn: async (run: Run) => {
      const fresh = await rpc({ action: "snapshot" });
      const latest = currentRuns(fresh.runs ?? []).current.find(row => row.id === run.id);
      await navigateToDecision(fresh.inbox && fresh.issues ? currentRunChat(run, latest, host.id) : undefined);
    },
    onError: decisionError,
  });
  // A task's run is its implementation line, not a check or a follow-up on it.
  const runFor = new Map(
    current.filter((run) => laneOf(run) === run.identifier).map((run) => [run.identifier, run]),
  );

  const c = theme.colors;
  const compact = layout.compact;
  const card = {
    padding: 14,
    borderWidth: 1,
    borderColor: c.border,
    borderRadius: 10,
    marginBottom: 10,
    backgroundColor: c.surface1,
  };
  const inputStyle = {
    color: c.foreground,
    backgroundColor: c.surface0,
    minHeight: 44,
    paddingHorizontal: 11,
    paddingVertical: 9,
    borderWidth: 1,
    borderColor: c.border,
    borderRadius: 8,
    marginVertical: 5,
    fontSize: 13.5,
  };

  function ActionBtn({
    label,
    onPress,
    disabled = false,
    tone = "subtle",
    selected: isSelected = false,
    a11y,
  }: {
    label: string;
    onPress: () => void;
    disabled?: boolean;
    tone?: "primary" | "attention" | "danger" | "subtle" | "ghost";
    selected?: boolean;
    a11y?: string;
  }) {
    return (
      <PillButton
        label={label}
        onPress={onPress}
        disabled={disabled || mutation.isPending}
        tone={tone}
        selected={isSelected}
        c={c}
        a11y={a11y}
      />
    );
  }

  const act = (input: RpcInput<typeof kitchenRpc>) => {
    setNotice("");
    mutation.mutate(input);
  };
  function changeProvider(
    operation: "enable" | "disable" | "prefer" | "coder" | "reviewer",
    provider: string | null,
  ) {
    if (prefs) act({ action: "agents", operation, provider, revision: prefs.revision });
  }
  function chooseModel(provider: string, model: string | null) {
    if (prefs) act({ action: "agents", operation: "model", provider, model, revision: prefs.revision });
  }

  function moved(updated: string, created: string) {
    const since = ago(updated, now);
    const started = new Date(created);
    return [
      since && "Moved " + since,
      !Number.isNaN(started.getTime()) &&
        "started " +
          started.toLocaleString([], {
            month: "short",
            day: "numeric",
            hour: "2-digit",
            minute: "2-digit",
          }),
    ]
      .filter(Boolean)
      .join(" · ");
  }

  function RunCard({ run, showHeading = true }: { run: Run; showHeading?: boolean }) {
    const tone = runTone(run.stage);
    const accent = toneColor(tone, c);
    const isWarm = tone === "warning";
    const coderBadge = formatProviderModel(run.coder_provider, run.coder_model);
    const reviewerBadge = formatProviderModel(run.reviewer_provider, run.reviewer_model);
    const stageText =
      run.feedback_parent && run.stage === "publishing"
        ? "Updating existing branch"
        : stageName[run.stage] || run.stage;
    const tagParts = [
      run.feedback_parent ? "PR follow-up" : null,
      attemptLabel(run),
      run.stage_id ? `${run.stage_id} stage` : run.task_kind ? run.task_kind : null,
    ].filter(Boolean);

    return (
      <View
        style={{
          ...card,
          backgroundColor: isWarm ? HEAT_LAMP_TINT : c.surface1,
          borderColor: tone === "danger" || tone === "warning" ? accent : c.border,
          borderLeftWidth: 4,
          borderLeftColor: accent,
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
          <View
            style={{
              flexDirection: "row",
              flexWrap: "wrap",
              alignItems: "center",
              flex: 1,
              marginRight: 8,
            }}
          >
            <View style={{ marginRight: 8, marginBottom: 2 }}>
              <StatusPill label={stageText} color={accent} c={c} />
            </View>
            {showHeading && (
              <Text
                style={{
                  color: c.foreground,
                  fontSize: 12.5,
                  fontWeight: "700",
                  marginRight: 6,
                }}
              >
                {run.identifier}
              </Text>
            )}
            <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
              {tagParts.join(" · ")}
            </Text>
          </View>
          <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
            {moved(run.updated, run.created)}
          </Text>
        </View>

        <ChitDivider marginVertical={7} />

        {showHeading && (
          <Text style={{ color: c.foreground, fontSize: 15, fontWeight: "700" }}>{run.title}</Text>
        )}
        {(coderBadge || reviewerBadge) && (
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 6 }}>
            {coderBadge && (
              <View style={{ marginRight: 6, marginBottom: 4 }}>
                <StatusPill label={`Line Cook · ${coderBadge}`} color={c.accent} c={c} />
              </View>
            )}
            {reviewerBadge && (
              <View style={{ marginRight: 6, marginBottom: 4 }}>
                <StatusPill label={`Sous Chef · ${reviewerBadge}`} color={c.statusSuccess} c={c} />
              </View>
            )}
          </View>
        )}
        {run.inbox_question && (
          <Text style={{ color: c.foregroundMuted, fontSize: 13, marginTop: 8 }}>
            {run.inbox_question.worker_agent_id ? `Worker ${run.inbox_question.worker_agent_id.slice(0, 8)}` : "Requester unavailable"}
            {" · "}{ago(run.inbox_question.created, now) || "Request time unavailable"}
            {run.inbox_question.parent_unavailable && " · Original chat unavailable"}
          </Text>
        )}
        {!!run.summary && (
          <Text
            selectable
            style={{
              color: showHeading ? c.foregroundMuted : c.foreground,
              fontSize: 13,
              marginTop: showHeading ? 4 : 0,
            }}
          >
            {run.summary}
          </Text>
        )}

        {(run.head || run.published_head || run.pr_url) && (
          <View
            style={{
              flexDirection: "row",
              flexWrap: "wrap",
              alignItems: "center",
              marginTop: 8,
              paddingTop: 8,
              borderTopWidth: 1,
              borderTopColor: c.border,
            }}
          >
            {run.head && (
              <Text
                selectable
                style={{
                  color: c.foregroundMuted,
                  fontFamily: "monospace",
                  fontSize: 11.5,
                  marginRight: 12,
                  flexShrink: 1,
                }}
              >
                {run.published_head ? "Original commit" : "Commit"} {run.head}
              </Text>
            )}
            {run.published_head && (
              <Text
                selectable
                style={{
                  color: c.foregroundMuted,
                  fontFamily: "monospace",
                  fontSize: 11.5,
                  marginRight: 12,
                  flexShrink: 1,
                }}
              >
                Published head {run.published_head}
              </Text>
            )}
            {run.pr_url && (
              <ExternalLink href={run.pr_url}>
                <Text style={{ color: c.accent, fontSize: 12.5, fontWeight: "600" }}>
                  Open draft PR ↗
                </Text>
              </ExternalLink>
            )}
          </View>
        )}

        {run.pr_url && run.ci_environment && (
          <View
            style={{
              marginTop: 10,
              padding: 10,
              borderRadius: 8,
              backgroundColor: c.surface0,
              borderWidth: 1,
              borderColor: c.border,
              borderLeftWidth: 3,
              borderLeftColor: c.statusWarning,
            }}
          >
            <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "700" }}>
              CI environment needs attention
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
              Last checked {new Date(run.ci_environment.observed).toLocaleString()}
            </Text>
            {run.ci_environment.checks.map((check) => (
              <View key={check.url} style={{ marginTop: 6 }}>
                <Text style={{ color: c.foreground, fontSize: 12.5 }}>{check.message}</Text>
                <ExternalLink href={check.url}>
                  <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                    {check.name} ↗
                  </Text>
                </ExternalLink>
              </View>
            ))}
            {run.ci_environment.total > run.ci_environment.checks.length && (
              <View style={{ marginTop: 6 }}>
                <ExternalLink href={run.pr_url + "/checks"}>
                  <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                    See all {run.ci_environment.total} affected jobs ↗
                  </Text>
                </ExternalLink>
              </View>
            )}
          </View>
        )}

        {run.pr_url && run.owner_feedback && run.owner_feedback.total > 0 && (
          <View
            style={{
              marginTop: 10,
              padding: 10,
              borderRadius: 8,
              backgroundColor: c.surface0,
              borderWidth: 1,
              borderColor: c.border,
              borderLeftWidth: 3,
              borderLeftColor: c.accent,
            }}
          >
            <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "700" }}>
              Owner review feedback
            </Text>
            <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
              Last checked {new Date(run.owner_feedback.observed).toLocaleString()}
            </Text>
            {!run.owner_feedback.reviews.length && (
              <View style={{ marginTop: 6 }}>
                <ExternalLink href={run.pr_url}>
                  <Text style={{ color: c.accent, fontSize: 12.5, fontWeight: "600" }}>
                    Read {run.owner_feedback.total} submitted reviews on GitHub ↗
                  </Text>
                </ExternalLink>
              </View>
            )}
            {run.owner_feedback.reviews.map((review) => (
              <View key={review.id} style={{ marginTop: 8 }}>
                <ExternalLink href={run.pr_url + "#pullrequestreview-" + review.id}>
                  <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                    {review.state === "CHANGES_REQUESTED" ? "Changes requested" : "Review comment"} ·{" "}
                    {new Date(review.submitted_at).toLocaleDateString()} ↗
                  </Text>
                </ExternalLink>
                {!!review.body && (
                  <Text selectable style={{ color: c.foreground, fontSize: 12.5, marginTop: 2 }}>
                    {review.body}
                  </Text>
                )}
                {review.comments.map((comment) => (
                  <View
                    key={comment.id}
                    style={{
                      marginTop: 6,
                      paddingLeft: 8,
                      borderLeftWidth: 2,
                      borderColor: c.border,
                    }}
                  >
                    <ExternalLink href={run.pr_url + "#discussion_r" + comment.id}>
                      <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                        {comment.path}
                        {comment.line
                          ? " · " +
                            (comment.side === "LEFT"
                              ? "base"
                              : comment.side === "RIGHT"
                                ? "head"
                                : "diff") +
                            " line " +
                            comment.line
                          : comment.original_line
                            ? " · original diff line " + comment.original_line
                            : ""}
                      </Text>
                    </ExternalLink>
                    <Text selectable style={{ color: c.foreground, fontSize: 12.5 }}>
                      {comment.body}
                    </Text>
                  </View>
                ))}
              </View>
            ))}
          </View>
        )}

        <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 4 }}>
          {run.inbox_question ? (
            <ActionBtn
              label={openRunDecision.isPending && openRunDecision.variables.id === run.id ? "Checking…" : "Open question"}
              a11y={`Open question for ${run.identifier} in the originating conversation`}
              disabled={!complete || openRunDecision.isPending || run.inbox_question.parent_unavailable || run.inbox_question.server_id !== host.id}
              tone="attention"
              onPress={() => openRunDecision.mutate(run)}
            />
          ) : run.agent_id && navigation && (
            <ActionBtn
              label="Open chat ↗"
              tone="primary"
              onPress={() => navigation.openAgent({ agentId: run.agent_id!, serverId: host.id })}
            />
          )}
          {!selected && <ActionBtn label="View task" onPress={() => setSelected(run.issue_id)} />}
          {run.stage === "ready" && run.head && (
            <ActionBtn
              label="Create draft PR for this commit"
              tone="attention"
              onPress={() => act({ action: "publish", run_id: run.id, head: run.head! })}
            />
          )}
          {run.stage === "publication_attention" && run.head && (
            <ActionBtn
              label={
                run.feedback_parent
                  ? "Retry this signed follow-up"
                  : "Retry publication for this commit"
              }
              tone="attention"
              onPress={() => act({ action: "publish", run_id: run.id, head: run.head! })}
            />
          )}
          {!run.feedback_parent && data?.targets?.some(t => t.id === run.target_id) &&
            ["failed", "needs_you", "interrupted"].includes(run.stage) &&
            retryAllowed(run) && (
              <ActionBtn
                label="Retry with latest replies"
                tone={run.stage === "failed" ? "danger" : "attention"}
                onPress={() => act({ action: "retry", run_id: run.id })}
              />
            )}
          {[
            "queued",
            "preparing",
            "coding",
            "packaging",
            "verification_queued",
            "checking",
            "review_queued",
            "reviewing",
            "ready",
            "publish_queued",
          ].includes(run.stage) && (
            <ActionBtn
              label={run.cancel ? "Stopping…" : "Stop run"}
              tone="ghost"
              disabled={!!run.cancel}
              onPress={() => act({ action: "cancel", run_id: run.id })}
            />
          )}
        </View>
      </View>
    );
  }

  function IssueCard({ issue, item }: { issue: Issue; item?: OwnerCard }) {
    const wait = item?.wait;
    const run = wait ? item?.run : runFor.get(issue.identifier);
    const mine = agentsOf(run?.id ?? null, agents, issue.identifier);
    const touched = ago(issue.updated_at, now);
    const needsCall = Boolean(issue.needs_owner ?? (issue.needs_human && !issue.assignees.length));
    const runAccent = run ? toneColor(runTone(run.stage), c) : null;
    const leftColor = needsCall
      ? c.statusWarning
      : runAccent ?? (issue.status === "active" ? c.accent : c.border);

    return (
      <View
        style={{
          ...card,
          backgroundColor: needsCall ? HEAT_LAMP_TINT : c.surface1,
          borderColor: needsCall ? c.statusWarning : c.border,
          borderLeftWidth: 4,
          borderLeftColor: leftColor,
        }}
      >
        <Pressable
          accessibilityRole="button"
          onPress={() => {
            setSelected(issue.id);
            setEditSeq(null);
            setNotice("");
          }}
          accessibilityLabel={[`${issue.identifier}: ${issue.title}`, wait?.decision_question || wait?.note].filter(Boolean).join(". ")}
          style={({ pressed }) => ({ opacity: pressed ? 0.78 : 1 })}
        >
          <View
            style={{
              flexDirection: "row",
              flexWrap: "wrap",
              alignItems: "center",
              justifyContent: "space-between",
            }}
          >
            <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
              <Text
                style={{
                  color: c.foreground,
                  fontSize: 12,
                  fontWeight: "700",
                  marginRight: 8,
                }}
              >
                {issue.identifier}
              </Text>
              <StatusPill
                label={issue.status}
                color={issue.status === "active" ? c.accent : c.foregroundMuted}
                c={c}
              />
              {run && (
                <View style={{ marginLeft: 6 }}>
                  <StatusPill
                    label={`${stageName[run.stage] || run.stage} · ${attemptLabel(run)}`}
                    color={runAccent ?? c.foregroundMuted}
                    c={c}
                  />
                </View>
              )}
            </View>
            {!!touched && (
              <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>updated {touched}</Text>
            )}
          </View>

          <ChitDivider marginVertical={6} />

          <Text style={{ color: c.foreground, fontSize: 15, fontWeight: "700" }}>
            {issue.title}
          </Text>
          {wait ? (
            <Text style={{ color: c.foreground, fontSize: 15, lineHeight: 22, marginTop: 8 }}>
              {wait.decision_question || wait.note || `Decision #${wait.id} awaiting your reply`}
            </Text>
          ) : issue.waits.length > 0 && (
            <Text style={{ color: c.statusWarning, fontSize: 12.5, marginTop: 4 }}>
              {issue.waits.map((w) => w.paseo_decision ? "Needs your call in Paseo" :
                w.note || `Waiting for ${w.username || "a date"}`).join(" · ")}
            </Text>
          )}
        </Pressable>
        {item && wait && (
          <View style={{ marginTop: 8 }}>
            <Text style={{ color: c.foregroundMuted, fontSize: 13, marginBottom: 8 }}>
              {run ? `${run.target_id} · ${attemptLabel(run)}` : `Lific · Request #${wait.id}`}
              {" · "}{wait.created_by || "Requester unavailable"}
              {" · "}{ago(wait.created_at, now) || "Request time unavailable"}
              {wait.paseo_decision && !wait.paseo_agent_id ? " · Chat pending" : ""}
            </Text>
            <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
              {wait.paseo_decision && wait.paseo_agent_id && (
                <ActionBtn
                  label={openDecision.isPending && openDecision.variables?.issue.id === issue.id && openDecision.variables?.wait?.id === wait.id ? "Checking…" : "Reply in Paseo"}
                  a11y={`Reply to ${issue.identifier} request ${wait.id} in Paseo`}
                  disabled={openDecision.isPending || !complete}
                  tone="attention"
                  onPress={() => openDecision.mutate(item)}
                />
              )}
              <ActionBtn label="View task" a11y={`View ${issue.identifier} task and runs`}
                onPress={() => setSelected(issue.id)} />
            </View>
          </View>
        )}
        {mine.map((agent) => (
          <AgentChip
            key={agent.key}
            agent={agent}
            c={c}
            open={
              navigation
                ? (id) => navigation.openAgent({ agentId: id, serverId: host.id })
                : undefined
            }
          />
        ))}
      </View>
    );
  }

  function EarlierRuns({ lane }: { lane: string }) {
    const older = earlier.get(lane) ?? [];
    if (!older.length) return null;
    const open = expanded.has(lane);
    const toggle = () => {
      const next = new Set(expanded);
      if (open) next.delete(lane);
      else next.add(lane);
      setExpanded(next);
    };
    return (
      <View style={{ marginTop: -4, marginBottom: 12 }}>
        <ActionBtn
          label={
            open
              ? "▾ Hide earlier runs"
              : `▸ Show ${older.length} earlier ${older.length === 1 ? "run" : "runs"}`
          }
          tone="ghost"
          onPress={toggle}
        />
        {open &&
          older.map((run) => (
            <View
              key={run.id}
              style={{
                ...card,
                marginTop: 6,
                backgroundColor: c.surface0,
                opacity: 0.85,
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
                <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600" }}>
                  Superseded · {stageName[run.stage] || run.stage} · {attemptLabel(run)}
                </Text>
                <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                  {moved(run.updated, run.created)}
                </Text>
              </View>
              {!!run.summary && (
                <Text selectable style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 6 }}>
                  {run.summary}
                </Text>
              )}
            </View>
          ))}
      </View>
    );
  }

  const selectedIssue = detail.data?.issue;
  const holds = selectedIssue?.waits.filter((w) => w.state === "holding") ?? [];
  const hasPaseoDecision = holds.some((wait) => wait.paseo_decision);
  const selectedState =
    selectedIssue &&
    ["done", "cancelled", "closed", "merged", "completed", "failed"].includes(selectedIssue.status)
      ? selectedIssue.status
      : holds.some((w) => w.can_clear) || inbox.cards.some(({ issue }) => issue.id === selectedIssue?.id)
        ? "needs_call"
        : holds.length
          ? "blocked"
          : selectedIssue?.status;
  const projects = data?.projects ?? [];
  // Backlog saves must never dispatch work. Require an explicit target selection for direct orders.
  const directTargets = data?.projects?.length === 0 && !snapshot.isError ? data.targets ?? [] : [];
  const direct = directTargets.find(t => t.id === directTarget);
  const canStart = !!direct && !!title.trim() && description.trim().length >= 20;
  const defaultId = data?.inbox
    ? data.inbox.default_project_id
    : projects.length === 1
      ? projects[0].id
      : null;
  const project = projects.find(
    (p) => p.id === (chosenProject === undefined ? defaultId : chosenProject),
  );
  function pinDraftProject() {
    if (chosenProject === undefined) setChosenProject(project?.id ?? null);
  }
  const projectKey = data?.projects?.find((p) => p.id === selectedIssue?.project_id)?.identifier;
  const fleetParent = detail.data?.fleet_children !== undefined;
  const fleet = detail.data?.fleet_children ?? [];
  const preparedIds = fleet.flatMap((child) =>
    child.preparation === "linked" && child.issue_id != null ? [child.issue_id] : [],
  );
  const remaining = fleet.filter((child) => child.run_stage == null).length;
  const choices = fleetParent
    ? []
    : (data?.targets ?? []).filter(
        (t) =>
          t.project === projectKey &&
          (selectedIssue?.fleet_target == null || t.id === selectedIssue.fleet_target),
      );
  const targetChoice =
    choices.find((t) => t.id === targetId) ?? (choices.length === 1 ? choices[0] : undefined);

  const visibleTabs = [
    "Needs you",
    "Tasks",
    "Runs",
    "Schedule",
    ...(prefs ? ["Providers"] : []),
    "New task",
  ].filter((name) => !only || only.includes(name));

  const controllerReady = Boolean(data?.health?.worker_ready && data?.health?.controller_live);
  const scheduleEnabled = Boolean(data?.schedule?.enabled);
  const configuredScheduleTime = formatScheduleTime(
    data?.schedule?.hour ?? 9,
    data?.schedule?.minute ?? 0,
  );
  const validScheduleTime = isValidScheduleTime(hour, minute);

  const enrolledCount = prefs
    ? prefs.order.filter((p) => !prefs.enrolled || prefs.enrolled.includes(p)).length
    : 0;

  const content = (
    <View>
      {!only && (
        <View
          style={{
            marginBottom: 14,
            borderBottomWidth: 1,
            borderBottomColor: c.border,
            paddingBottom: 10,
          }}
        >
          <PassRailRule marginBottom={10} />
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
            <PassClocheMark />
            <Text style={{ color: c.foreground, fontSize: 23, fontWeight: "800", marginRight: 8 }}>
              order up
            </Text>
            <PassTag label="INBOX" c={c} />
          </View>
          <Text style={{ color: c.foregroundMuted, fontSize: 13, marginTop: 6 }}>
            Decide what matters. Follow each change from task to verified pull request.
          </Text>
        </View>
      )}

      {/* Top toolbar matching HealthView: sub-tabs left, Refresh & Back right */}
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "center",
          marginBottom: 12,
        }}
      >
        <View
          accessibilityRole={selected === null ? "tablist" : undefined}
          style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}
        >
          {selected === null ? (
            visibleTabs.map((name) => {
              const isSelected = tab === name;
              const badgeCount =
                name === "Needs you"
                  ? inbox.count
                  : name === "Runs" && current.length > 0
                    ? current.length
                    : null;
              return (
                <Pressable
                  key={name}
                  accessibilityRole="tab"
                  accessibilityState={{ selected: isSelected }}
                  onPress={() => {
                    setTab(name);
                    setNotice("");
                  }}
                  style={({ pressed }) => ({
                    minHeight: 44,
                    minWidth: 44,
                    justifyContent: "center",
                    alignItems: "center",
                    paddingHorizontal: 14,
                    borderRadius: 8,
                    marginRight: 6,
                    marginBottom: 4,
                    backgroundColor: isSelected ? c.surface2 : "transparent",
                    borderWidth: 1,
                    borderColor: isSelected ? c.accent : c.border,
                    opacity: pressed ? 0.72 : 1,
                  })}
                >
                  <Text
                    style={{
                      color: isSelected ? c.foreground : c.foregroundMuted,
                      fontSize: 12.5,
                      fontWeight: isSelected ? "700" : "500",
                    }}
                  >
                    {isSelected ? "• " : ""}
                    {name}
                    {badgeCount !== null ? ` (${badgeCount})` : ""}
                  </Text>
                </Pressable>
              );
            })
          ) : (
            <Pressable
              accessibilityRole="button"
              onPress={() => {
                setSelected(null);
                setEditSeq(null);
                setTargetId("");
                setReply("");
                setNotice("");
                setMore(false);
              }}
              style={({ pressed }) => ({
                minHeight: 44,
                minWidth: 44,
                justifyContent: "center",
                paddingHorizontal: 14,
                borderRadius: 8,
                marginRight: 6,
                marginBottom: 4,
                backgroundColor: c.surface2,
                borderWidth: 1,
                borderColor: c.border,
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600" }}>
                ‹ All tasks
              </Text>
            </Pressable>
          )}
        </View>

        <View style={{ flexDirection: "row", alignItems: "center", marginBottom: 4 }}>
          <Pressable
            accessibilityRole="button"
            accessibilityLabel="Refresh operations snapshot"
            accessibilityState={{ disabled: snapshot.isFetching }}
            disabled={snapshot.isFetching}
            hitSlop={4}
            onPress={() => {
              void snapshot.refetch();
              if (selected !== null) void detail.refetch();
            }}
            style={({ pressed }) => ({
              minHeight: 44,
              minWidth: 44,
              justifyContent: "center",
              alignItems: "center",
              paddingHorizontal: 12,
              borderRadius: 7,
              borderWidth: 1,
              borderColor: c.border,
              marginRight: onBack ? 8 : 0,
              opacity: snapshot.isFetching ? 0.55 : pressed ? 0.72 : 1,
            })}
          >
            <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>
              {snapshot.isFetching ? "Refreshing…" : "Refresh"}
            </Text>
          </Pressable>
          {onBack && (
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={backLabel ?? "Back"}
              hitSlop={4}
              onPress={onBack}
              style={({ pressed }) => ({
                minHeight: 44,
                minWidth: 44,
                justifyContent: "center",
                alignItems: "center",
                paddingHorizontal: 12,
                borderRadius: 7,
                borderWidth: 1,
                borderColor: c.border,
                backgroundColor: "transparent",
                opacity: pressed ? 0.72 : 1,
              })}
            >
              <Text style={{ color: c.foregroundMuted, fontSize: 12, fontWeight: "600" }}>
                {backLabel ?? "‹ Back"}
              </Text>
            </Pressable>
          )}
        </View>
      </View>

      {/* Compact controller health bar */}
      <View
        style={{
          backgroundColor: c.surface1,
          borderRadius: 10,
          paddingHorizontal: 12,
          paddingVertical: 9,
          marginBottom: 14,
          borderWidth: 1,
          borderColor: c.border,
          borderLeftWidth: 3,
          borderLeftColor: data?.health
            ? controllerReady
              ? c.statusSuccess
              : c.statusWarning
            : c.border,
          flexDirection: "row",
          flexWrap: "wrap",
          alignItems: "center",
          justifyContent: "space-between",
        }}
      >
        <View
          style={{
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            flex: 1,
            marginRight: 8,
          }}
        >
          {data?.health ? (
            <>
              <View style={{ marginRight: 8 }}>
                <StatusPill
                  label={controllerReady ? "● Head Chef ready" : "! Degraded"}
                  color={controllerReady ? c.statusSuccess : c.statusWarning}
                  c={c}
                />
              </View>
              <Text style={{ color: c.foregroundMuted, fontSize: 12.5, flexShrink: 1 }}>
                {data.health.message}
              </Text>
            </>
          ) : (
            <Text style={{ color: c.foregroundMuted, fontSize: 12.5 }}>
              {snapshot.isLoading ? "Connecting to the Head Chef…" : "Head Chef status"}
            </Text>
          )}
        </View>
        <Text
          accessibilityLiveRegion="polite"
          style={{ color: c.foregroundMuted, fontSize: 11.5 }}
        >
          {readAt(snapshot.dataUpdatedAt, snapshot.isFetching, now)} · 15s poll
        </Text>
      </View>

      {(snapshot.error || detail.error) && (
        <View
          style={{
            ...card,
            borderColor: c.statusWarning,
            borderLeftWidth: 4,
            borderLeftColor: c.statusWarning,
            backgroundColor: HEAT_LAMP_TINT,
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
          }}
        >
          <Text
            accessibilityRole="alert"
            style={{ color: c.foreground, fontSize: 13, flex: 1, marginRight: 8 }}
          >
            {(snapshot.error || detail.error)?.message}
          </Text>
          <ActionBtn
            label="Reconnect"
            tone="attention"
            onPress={() => {
              void snapshot.refetch();
              void detail.refetch();
            }}
          />
        </View>
      )}

      {!!notice && (
        <View
          style={{
            ...card,
            borderColor: c.accent,
            borderLeftWidth: 4,
            borderLeftColor: c.accent,
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
          }}
        >
          <Text
            accessibilityRole="alert"
            selectable
            style={{ color: c.foreground, fontSize: 13, flex: 1, marginRight: 8 }}
          >
            {notice}
          </Text>
          <View style={{ flexDirection: "row", alignItems: "center" }}>
            {notice.includes("changed") && (
              <ActionBtn
                label="Refresh task"
                tone="primary"
                onPress={() => {
                  void cache.invalidateQueries({ queryKey: key });
                }}
              />
            )}
            <ActionBtn label="Dismiss" tone="ghost" onPress={() => setNotice("")} />
          </View>
        </View>
      )}

      {selected === null ? (
        <>
          {snapshot.isLoading && !snapshot.error && (
            <Text style={{ color: c.foregroundMuted, fontSize: 13.5, marginBottom: 12 }}>
              Loading operations snapshot…
            </Text>
          )}

          {tab === "Needs you" && (
            <>
              <SectionEyebrow
                num="01"
                accent="AT THE PASS"
                tail="NEEDS YOUR CALL"
                right={
                  <Text
                    style={{
                      color:
                        !complete || inbox.count > 0 ? c.statusWarning : c.statusSuccess,
                      fontSize: 12,
                      fontWeight: "700",
                    }}
                  >
                    {snapshot.isLoading ? "Loading…" : inboxStatus(inbox.count, complete)}
                  </Text>
                }
                c={c}
              />
              {inbox.cards.filter(item => item.wait).map((item) => (
                <IssueCard key={`${item.issue.id}/${item.wait?.id ?? "task"}`} issue={item.issue} item={item} />
              ))}
              {inbox.runs.filter(run => run.stage === "needs_you").map(run => {
                const q = run.inbox_question;
                const id = JSON.stringify([run.id, run.attempt, q]);
                const reviewing = questionKey === id;
                return (
                  <View key={id}>
                    <RunCard run={run} />
                    {complete && q && !q.parent_unavailable && q.server_id === host.id && (
                      <View style={{ marginBottom: 12 }}>
                        <PillButton c={c} label={reviewing ? "Close question" : "Review question"}
                          a11y={`${reviewing ? "Close" : "Review"} question for ${run.identifier || run.id}`}
                          onPress={() => setQuestionKey(reviewing ? undefined : id)} />
                        {reviewing && <InboxFeedback run={run} colors={c} openDiscussion={agent => {
                          if (agent === q.conversation_agent_id) openRunDecision.mutate(run);
                        }} />}
                      </View>
                    )}
                  </View>
                );
              })}
              {inbox.cards.filter(item => !item.wait).map((item) => (
                <IssueCard key={item.issue.id} issue={item.issue} item={item} />
              ))}
              {inbox.runs.filter(run => run.stage !== "needs_you").map((run) => (
                <RunCard key={run.id} run={run} />
              ))}
              {data && !data.inbox && (
                <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>
                  Open Tasks to see named assignments on this controller version.
                </Text>
              )}
              {complete && inbox.count === 0 && (
                  <View
                    style={{
                      ...card,
                      borderLeftWidth: 4,
                      borderLeftColor: c.statusSuccess,
                    }}
                  >
                    <Text style={{ color: c.statusSuccess, fontSize: 14, fontWeight: "700" }}>
                      ✓ All clear
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 3 }}>
                      Nothing needs your decision right now.
                    </Text>
                  </View>
                )}
              {complete && shares.error && (
                <PillButton c={c} label="Retry optional shares" onPress={() => void shares.refetch()} />
              )}
              {(digest.active.size > 0 || digest.hidden.size > 0 || (pages && shares.hasNextPage)) && (
                <View style={card}>
                  <Text style={{ color: c.foreground, fontWeight: "700", fontSize: 16 }}>Optional shares</Text>
                  <Text style={{ color: c.foregroundMuted }}>Work continues while you review.</Text>
                  {(digest.hidden.size > 0 || showHidden) && (
                    <PillButton c={c} selected={showHidden} label={showHidden ? "Back to digest" : "Snoozed & archived"}
                      onPress={() => setShowHidden(!showHidden)} />
                  )}
                  {Array.from(showHidden ? digest.hidden : digest.active, ([label, items]) => (
                    <View key={label} style={{ marginTop: 12 }}>
                      <Text style={{ color: c.foregroundMuted, fontWeight: "600" }}>{label}</Text>
                      {items.map(item => {
                        const { share, marker } = item;
                        const id = previewKey(item);
                        const open = preview === id;
                        const controls = shareControls(item, compact, open);
                        const state = showHidden ? (marker?.archived ? "Archived" : "Snoozed") :
                          marker?.read ? "Read" : "Unread";
                        return (
                          <View key={id} style={{ paddingVertical: 8 }}>
                            <Text style={{ color: c.foregroundMuted }}>
                              {state} · {share.item_id} · revision {share.revision}
                            </Text>
                            {open && !item.parent_unavailable ? (
                              <ShareFeedback run={item.run} share={share} colors={c} openDiscussion={agent => {
                                if (agent === share.conversation_agent_id) openShare.mutate(item);
                              }} />
                            ) : (
                              <Text style={{ color: c.foreground }} numberOfLines={open ? undefined : 2}>{share.summary}</Text>
                            )}
                            {open && share.artifact_ref && <Text selectable style={{ color: c.foregroundMuted }}>{share.artifact_ref}</Text>}
                            {item.parent_unavailable && (
                              <View>
                                <Text style={{ color: c.foregroundMuted }}>Original chat unavailable · Read only</Text>
                                {open && share.question && <Text style={{ color: c.foreground }}>{share.question}</Text>}
                                {open && share.answer && <Text style={{ color: c.foreground }}>{share.answer}</Text>}
                              </View>
                            )}
                            <View style={controls.style}>
                              <PillButton c={c} label={open ? "Close" : "Review share"} a11y={controls.review}
                                disabled={markShare.isPending} onPress={() => {
                                  setPreview(open ? undefined : id);
                                  if (!open && !marker?.read) markShare.mutate({ item, mark: "read" });
                                }} />
                              {showHidden ? (
                                <PillButton c={c} label="Restore" a11y={controls.restore} disabled={markShare.isPending}
                                  onPress={() => markShare.mutate({ item, mark: "restore" })} />
                              ) : (
                                <>
                                  <PillButton c={c} label="Snooze 24h" a11y={controls.snooze} disabled={markShare.isPending}
                                    onPress={() => markShare.mutate({ item, mark: "snooze" })} />
                                  <PillButton c={c} label="Archive" a11y={controls.archive} disabled={markShare.isPending}
                                    onPress={() => markShare.mutate({ item, mark: "archive" })} />
                                </>
                              )}
                            </View>
                          </View>
                        );
                      })}
                    </View>
                  ))}
                  {shares.hasNextPage && (
                    <PillButton c={c} label={shares.isFetchingNextPage ? "Loading…" : "Load older shares"}
                      disabled={shares.isFetching} onPress={() => void shares.fetchNextPage()} />
                  )}
                </View>
              )}
            </>
          )}

          {tab === "Tasks" && (
            <>
              {taskGroups(issues).map((group, idx) => (
                <View key={group.project} style={{ marginBottom: 14 }}>
                  <SectionEyebrow
                    num={String(idx + 1).padStart(2, "0")}
                    accent={(
                      projects.find((p) => p.identifier === group.project)?.name ?? group.project
                    ).toUpperCase()}
                    tail={`${group.active} ACTIVE · ${group.issues.length} OPEN`}
                    c={c}
                  />
                  {group.issues.map((issue) => (
                    <IssueCard key={issue.id} issue={issue} />
                  ))}
                </View>
              ))}
              {!snapshot.isLoading && !snapshot.error && !issues.length && (
                <View style={{ ...card, borderLeftWidth: 4, borderLeftColor: c.border }}>
                  <Text style={{ color: c.foreground, fontSize: 14, fontWeight: "700" }}>
                    No open backlog tasks
                  </Text>
                  <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 3 }}>
                    Create a task to start your backlog, or use Paseo chat to plan directly.
                  </Text>
                </View>
              )}
            </>
          )}

          {tab === "Runs" && (
            <>
              <SectionEyebrow
                num="01"
                accent="QUEUE"
                tail="MANAGED RUNS"
                right={
                  <Text
                    style={{
                      color: current.length > 0 ? c.accent : c.foregroundMuted,
                      fontSize: 12,
                      fontWeight: "600",
                    }}
                  >
                    {current.length > 0
                      ? `${current.length} ${current.length === 1 ? "run" : "runs"}`
                      : "Idle"}
                  </Text>
                }
                c={c}
              />
              {current.map((run) => (
                <View key={run.id}>
                  <RunCard run={run} />
                  <EarlierRuns lane={laneOf(run)} />
                </View>
              ))}
              {!snapshot.isLoading && !snapshot.error && !runs.length && (
                <View
                  style={{
                    ...card,
                    borderLeftWidth: 4,
                    borderLeftColor: c.statusSuccess,
                  }}
                >
                  <Text style={{ color: c.statusSuccess, fontSize: 14, fontWeight: "700" }}>
                    ✓ No managed runs in queue
                  </Text>
                  <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 3 }}>
                    Queued tasks appear here with their verification checks, candidate commits, and
                    independent review results.
                  </Text>
                </View>
              )}
            </>
          )}

          {tab === "New task" && (
            <>
              <SectionEyebrow num="01" accent="INTAKE" tail="NEW TASK" c={c} />
              <View style={card}>
                <Text
                  style={{
                    color: c.foregroundMuted,
                    fontSize: 10.5,
                    fontWeight: "700",
                    letterSpacing: 0.6,
                    marginBottom: 4,
                  }}
                >
                  {directTargets.length ? "DIRECT ORDER · SELECT REPOSITORY" : "PROJECT"}
                </Text>
                <View style={{ flexDirection: "row", flexWrap: "wrap", marginBottom: 8 }}>
                  {directTargets.map(t => (
                    <ActionBtn key={t.id} label={`${directTarget === t.id ? "• " : ""}${t.repository} (${t.id})`}
                      selected={directTarget === t.id} onPress={() => setDirectTarget(t.id)} />
                  ))}
                  {projects.map((p) => (
                    <ActionBtn
                      key={p.id}
                      label={`${project?.id === p.id ? "• " : ""}${p.name} (${p.identifier})`}
                      selected={project?.id === p.id}
                      onPress={() => setChosenProject(p.id)}
                    />
                  ))}
                </View>
                {data && !project && !directTargets.length && (
                  <View
                    accessibilityRole="alert"
                    style={{
                      backgroundColor: HEAT_LAMP_TINT,
                      borderWidth: 1,
                      borderColor: c.statusWarning,
                      borderRadius: 8,
                      padding: 10,
                      marginBottom: 8,
                    }}
                  >
                    <Text style={{ color: c.statusWarning, fontSize: 12.5, fontWeight: "700" }}>
                      {projects.length
                        ? "Choose a project for this task."
                        : "No projects or direct targets are configured on this host."}
                    </Text>
                    {!projects.length && (
                      <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 4 }}>
                        Enroll a repository in projects.toml (with a Lific tracker) or configure direct targets in order-up.json, then restart order-up-server and tap Refresh.
                      </Text>
                    )}
                  </View>
                )}

                <ChitDivider marginVertical={8} />

                <Text
                  style={{
                    color: c.foregroundMuted,
                    fontSize: 10.5,
                    fontWeight: "700",
                    letterSpacing: 0.6,
                    marginTop: 4,
                  }}
                >
                  TITLE
                </Text>
                <TextInput
                  accessibilityLabel="Task title"
                  placeholder="What should change?"
                  placeholderTextColor={c.foregroundMuted}
                  editable={!mutation.isPending}
                  value={title}
                  onChangeText={(value) => {
                    pinDraftProject();
                    setTitle(value);
                  }}
                  maxLength={200}
                  style={inputStyle}
                />

                <Text
                  style={{
                    color: c.foregroundMuted,
                    fontSize: 10.5,
                    fontWeight: "700",
                    letterSpacing: 0.6,
                    marginTop: 8,
                  }}
                >
                  ACCEPTANCE CRITERIA
                </Text>
                <TextInput
                  accessibilityLabel="Acceptance criteria"
                  placeholder="Expected behavior, acceptance criteria, constraints, and relevant context"
                  placeholderTextColor={c.foregroundMuted}
                  editable={!mutation.isPending}
                  value={description}
                  onChangeText={(value) => {
                    pinDraftProject();
                    setDescription(value);
                  }}
                  multiline
                  maxLength={20000}
                  style={{ ...inputStyle, minHeight: 150, textAlignVertical: "top" }}
                />

                {directTargets.length > 0 ? (
                  <View style={{ marginTop: 8 }}>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12, marginBottom: 8 }}>
                      This host has no backlog. Select a repository, enter a title and add at least 20 characters of acceptance criteria.
                      Starting an order queues an agent that can push a branch and open a draft PR.
                    </Text>
                    <ActionBtn tone="primary" disabled={!canStart}
                      label={direct ? `Start order on ${direct.repository}` : "Start direct order"}
                      onPress={() => {
                        if (direct && canStart) act({ action: "enqueue_run", target_id: direct.id, title, instructions: description });
                      }} />
                  </View>
                ) : (
                  <View
                    style={{
                      flexDirection: "row",
                      flexWrap: "wrap",
                      alignItems: "center",
                      justifyContent: "space-between",
                      marginTop: 8,
                    }}
                  >
                    <ActionBtn
                      label="Save to backlog"
                      tone="primary"
                      disabled={!project || !title.trim()}
                      onPress={() => {
                        if (project) {
                          act({
                            action: "create",
                            project: project.identifier,
                            project_id: project.id,
                            title,
                            description,
                          });
                        }
                      }}
                    />
                    <Text
                      style={{
                        color: c.foregroundMuted,
                        fontSize: 12,
                        flexShrink: 1,
                        marginTop: 6,
                      }}
                    >
                      Saving does not start an agent. Open the task and queue it when ready.
                    </Text>
                  </View>
                )}
              </View>
            </>
          )}

          {tab === "Providers" && prefs && (() => {
            const activeByProvider = new Map<string, { count: number; models: string[] }>();
            for (const liveAgent of liveActiveAgents) {
              const key = liveAgent.provider.trim();
              if (!key) continue;
              const bucket = activeByProvider.get(key) ?? { count: 0, models: [] };
              bucket.count += 1;
              const model = liveAgent.model?.trim();
              if (model && !bucket.models.includes(model)) {
                bucket.models.push(model);
              }
              activeByProvider.set(key, bucket);
            }

            const readyOrderUpCount = prefs.order.filter((p) => {
              const isEnrolled = !prefs.enrolled || prefs.enrolled.includes(p);
              return isEnrolled && Boolean(prefs.provider_info?.[p]?.available);
            }).length;

            const hostInteractiveProviders = (prefs.builder_providers ?? []).filter(
              (entry) => !entry.isolated,
            );
            const readyHostCount = hostInteractiveProviders.filter((entry) => entry.available).length;

            const coderTileValue = prefs.effective_coder
              ? providerDisplayName(prefs.effective_coder.provider, prefs.effective_coder.label)
              : prefs.coder
                ? providerDisplayName(prefs.coder, prefs.provider_info?.[prefs.coder]?.label)
                : "Automatic";
            const coderTileSub = prefs.effective_coder
              ? [
                  prefs.coder ? "Pinned" : "Automatic",
                  prefs.effective_coder.model,
                  prefs.effective_coder.family ? `(${prefs.effective_coder.family})` : null,
                ]
                  .filter(Boolean)
                  .join(" · ")
              : prefs.effective_coder_error
                ? prefs.effective_coder_error
                : prefs.coder
                  ? "Pinned override for implementation runs"
                  : "Uses the first available enabled provider";
            const coderTileColor = prefs.effective_coder_error
              ? c.statusWarning
              : prefs.coder
                ? PASS_BRASS
                : c.accent;

            const reviewerTileValue = prefs.effective_reviewer
              ? providerDisplayName(prefs.effective_reviewer.provider, prefs.effective_reviewer.label)
              : prefs.reviewer
                ? providerDisplayName(prefs.reviewer, prefs.provider_info?.[prefs.reviewer]?.label)
                : "Automatic";
            const reviewerInd = independenceLabel(prefs.effective_reviewer?.independence);
            const reviewerTileSub = prefs.effective_reviewer
              ? [
                  prefs.reviewer ? "Pinned" : "Automatic",
                  prefs.effective_reviewer.model,
                  reviewerInd,
                ]
                  .filter(Boolean)
                  .join(" · ")
              : prefs.effective_reviewer_error
                ? prefs.effective_reviewer_error
                : prefs.reviewer
                  ? "Pinned override for independent review"
                  : "Prefers a different provider family than the coder";
            const reviewerTileColor = prefs.effective_reviewer_error
              ? c.statusWarning
              : prefs.reviewer
                ? PASS_BRASS
                : c.statusSuccess;

            return (
              <>
                <SectionEyebrow
                  num="01"
                  accent="ROUTING"
                  tail="ACTIVE ASSIGNMENTS"
                  right={
                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                      Applies when the next run starts
                    </Text>
                  }
                  c={c}
                />
                <View style={{ flexDirection: "row", flexWrap: "wrap", marginRight: -8, marginBottom: 8 }}>
                  <SummaryTile
                    eyebrow="CODING PROVIDER"
                    value={coderTileValue}
                    sub={coderTileSub}
                    toneColor={coderTileColor}
                    tint={prefs.effective_coder_error ? HEAT_LAMP_TINT : undefined}
                    compact={compact}
                    c={c}
                    action={
                      prefs.coder ? (
                        <ActionBtn
                          label="Use automatic coder"
                          tone="subtle"
                          onPress={() => changeProvider("coder", null)}
                        />
                      ) : undefined
                    }
                  />
                  <SummaryTile
                    eyebrow="REVIEW PROVIDER"
                    value={reviewerTileValue}
                    sub={reviewerTileSub}
                    toneColor={reviewerTileColor}
                    tint={prefs.effective_reviewer_error ? HEAT_LAMP_TINT : undefined}
                    compact={compact}
                    c={c}
                    action={
                      prefs.reviewer ? (
                        <ActionBtn
                          label="Use automatic reviewer"
                          tone="subtle"
                          onPress={() => changeProvider("reviewer", null)}
                        />
                      ) : undefined
                    }
                  />
                </View>

                <SectionEyebrow
                  num="02"
                  accent="ORDER UP PROVIDERS"
                  tail="PRIORITY & ENROLLMENT"
                  right={
                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                      {enrolledCount} of {prefs.order.length} enrolled
                      {prefs.provider_info ? ` · ${readyOrderUpCount} ready on builder` : ""}
                    </Text>
                  }
                  c={c}
                />
                <View
                  style={{
                    backgroundColor: c.surface1,
                    borderRadius: 10,
                    paddingHorizontal: 14,
                    paddingVertical: 2,
                    borderWidth: 1,
                    borderColor: c.border,
                    marginBottom: 14,
                  }}
                >
                  {prefs.order.map((provider, index) => {
                    const first = index === 0;
                    const info = prefs.provider_info?.[provider];
                    const pinned = prefs.pinned_models?.[provider] ?? [];
                    const displayName = providerDisplayName(provider, info?.label);
                    const familyText = providerFamilyLabel(info?.family, info?.adapter, pinned);
                    const isEnrolled = !prefs.enrolled || prefs.enrolled.includes(provider);
                    const liveSpec = providerLiveStatusSpec(info?.status, isEnrolled);
                    const liveColor = liveToneColor(liveSpec.tone, c);
                    const activeUsage = activeByProvider.get(provider);

                    if (!isEnrolled) {
                      return (
                        <View
                          key={provider}
                          style={{
                            borderTopWidth: first ? 0 : 1,
                            borderTopColor: c.border,
                            paddingVertical: 12,
                            flexDirection: "row",
                            flexWrap: "wrap",
                            justifyContent: "space-between",
                            alignItems: "center",
                          }}
                        >
                          <View style={{ flexDirection: "row", alignItems: "center", marginRight: 8 }}>
                            <Text
                              style={{
                                color: c.foregroundMuted,
                                fontSize: 11.5,
                                fontWeight: "700",
                                width: 26,
                              }}
                            >
                              #{index + 1}
                            </Text>
                            <View>
                              <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                                <Text style={{ color: c.foreground, fontSize: 14, fontWeight: "700", marginRight: 6 }}>
                                  {displayName}
                                </Text>
                                {displayName !== provider && (
                                  <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginRight: 6 }}>
                                    {provider}
                                  </Text>
                                )}
                                {familyText && (
                                  <StatusPill label={familyText} color={c.foregroundMuted} c={c} />
                                )}
                              </View>
                              <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 1 }}>
                                No enrolled subscription on this host
                              </Text>
                            </View>
                          </View>
                          <StatusPill label="Not enrolled" color={c.foregroundMuted} c={c} />
                        </View>
                      );
                    }

                    const enabled = !prefs.disabled.includes(provider);
                    const cooldown = prefs.cooldowns?.[provider];
                    const isCatalog = Boolean(prefs.catalog_providers?.includes(provider));
                    const selectedModel = prefs.models?.[provider] ?? null;
                    const codingModel = info?.coding_model ?? selectedModel ?? pinned[0] ?? null;
                    const reviewModel = info?.review_model ?? null;
                    const query = modelQuery[provider] ?? "";
                    const trimmed = query.trim();
                    const choices = isCatalog
                      ? filterCatalogModels(pinned, prefs.catalog_models?.[provider] ?? [], query)
                      : [];
                    const directValid =
                      isCatalog &&
                      trimmed.length > 0 &&
                      MODEL_ID.test(trimmed) &&
                      !choices.some((entry) => entry.id === trimmed);
                    const fixedFamily = info?.adapter === "codex" || info?.adapter === "claude"
                      ? info.family ?? null
                      : null;
                    const selectedFamily = selectedModel
                      ? fixedFamily ??
                        info?.model_families?.[selectedModel] ??
                        slugFamily(selectedModel) ??
                        (pinned.includes(selectedModel) ? info?.family ?? null : null)
                      : null;
                    const selectedUnknown = Boolean(
                      isCatalog && selectedModel && !pinned.includes(selectedModel) && !selectedFamily,
                    );
                    const modelSummaryParts = [
                      ...providerModelSummary(info, codingModel, reviewModel),
                      info?.adapter ? `adapter: ${info.adapter}` : null,
                    ].filter(Boolean);

                    return (
                      <View
                        key={provider}
                        style={{
                          borderTopWidth: first ? 0 : 1,
                          borderTopColor: c.border,
                          paddingVertical: 12,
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
                              marginRight: 8,
                            }}
                          >
                            <Text
                              style={{
                                color: passBrassText(c),
                                fontSize: 11.5,
                                fontWeight: "800",
                                width: 26,
                              }}
                            >
                              #{index + 1}
                            </Text>
                            <Text
                              style={{
                                color: c.foreground,
                                fontSize: 14,
                                fontWeight: "700",
                                marginRight: 6,
                              }}
                            >
                              {displayName}
                            </Text>
                            {displayName !== provider && (
                              <Text
                                style={{
                                  color: c.foregroundMuted,
                                  fontSize: 11.5,
                                  marginRight: 8,
                                }}
                              >
                                {provider}
                              </Text>
                            )}
                            {familyText && (
                              <View style={{ marginRight: 6 }}>
                                <StatusPill label={familyText} color={passBrassText(c)} c={c} />
                              </View>
                            )}
                            {prefs.coder === provider && (
                              <View style={{ marginRight: 6 }}>
                                <StatusPill label="Line Cook" color={c.accent} c={c} />
                              </View>
                            )}
                            {prefs.reviewer === provider && (
                              <View style={{ marginRight: 6 }}>
                                <StatusPill label="Sous Chef" color={c.statusSuccess} c={c} />
                              </View>
                            )}
                            {activeUsage && (
                              <View style={{ marginRight: 6 }}>
                                <StatusPill
                                  label={`${activeUsage.count} active`}
                                  color={c.accent}
                                  c={c}
                                />
                              </View>
                            )}
                          </View>
                          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                            {cooldown && (
                              <View style={{ marginRight: 6 }}>
                                <StatusPill
                                  label={
                                    cooldown.reason === "quota" ? "! Quota cooldown" : "! Auth cooldown"
                                  }
                                  color={c.statusWarning}
                                  tint={HEAT_LAMP_TINT}
                                  c={c}
                                />
                              </View>
                            )}
                            {info?.status && info.status !== "unknown" && (
                              <View style={{ marginRight: 6 }}>
                                <StatusPill label={liveSpec.label} color={liveColor} c={c} />
                              </View>
                            )}
                            <StatusPill
                              label={enabled ? "● Enabled" : "○ Disabled"}
                              color={enabled ? c.statusSuccess : c.foregroundMuted}
                              c={c}
                            />
                          </View>
                        </View>

                        {modelSummaryParts.length > 0 && (
                          <Text
                            style={{
                              color: c.foregroundMuted,
                              fontSize: 12,
                              marginTop: 4,
                              paddingLeft: compact ? 0 : 26,
                            }}
                          >
                            {modelSummaryParts.join(" · ")}
                          </Text>
                        )}

                        {cooldown && (
                          <Text
                            style={{
                              color: c.statusWarning,
                              fontSize: 12,
                              marginTop: 4,
                              paddingLeft: compact ? 0 : 26,
                            }}
                          >
                            {cooldown.reason === "quota" ? "Quota" : "Authentication"} cooldown until{" "}
                            {new Date(cooldown.until * 1000).toLocaleString()}
                          </Text>
                        )}

                        <View
                          style={{
                            flexDirection: "row",
                            flexWrap: "wrap",
                            paddingLeft: compact ? 0 : 26,
                            marginTop: 4,
                          }}
                        >
                          <ActionBtn
                            label={`${enabled ? "Disable" : "Enable"} ${displayName}`}
                            tone={enabled ? "ghost" : "primary"}
                            onPress={() => changeProvider(enabled ? "disable" : "enable", provider)}
                          />
                          {index > 0 && (
                            <ActionBtn
                              label={`Prefer ${displayName} first`}
                              onPress={() => changeProvider("prefer", provider)}
                            />
                          )}
                          {enabled && info?.allow_coder !== false && prefs.coder !== provider && (
                            <ActionBtn
                              label={`Use ${displayName} for coding`}
                              onPress={() => changeProvider("coder", provider)}
                            />
                          )}
                          {enabled && info?.allow_review !== false && prefs.reviewer !== provider && (
                            <ActionBtn
                              label={`Use ${displayName} for review`}
                              onPress={() => changeProvider("reviewer", provider)}
                            />
                          )}
                        </View>

                        {!isCatalog && pinned.length > 1 && (
                          <View
                            style={{
                              marginTop: 8,
                              marginLeft: compact ? 0 : 26,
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
                                alignItems: "center",
                                justifyContent: "space-between",
                                marginBottom: 4,
                              }}
                            >
                              <Text
                                style={{
                                  color: c.foregroundMuted,
                                  fontSize: 10.5,
                                  fontWeight: "700",
                                  letterSpacing: 0.6,
                                }}
                              >
                                PINNED MODELS
                              </Text>
                              <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
                                {selectedModel
                                  ? `${selectedModel} (override)`
                                  : `${pinned[0]} (default)`}
                              </Text>
                            </View>
                            <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                              {selectedModel && (
                                <ActionBtn
                                  label="Use default"
                                  tone="ghost"
                                  onPress={() => chooseModel(provider, null)}
                                />
                              )}
                              {pinned.map((modelId) => {
                                const active =
                                  selectedModel === modelId ||
                                  (!selectedModel && pinned[0] === modelId);
                                const fam =
                                  info?.model_families?.[modelId] ??
                                  slugFamily(modelId) ??
                                  info?.family ??
                                  null;
                                return (
                                  <ActionBtn
                                    key={modelId}
                                    label={`${active ? "• " : ""}${modelId}${fam ? ` · ${fam}` : ""}`}
                                    selected={active}
                                    onPress={() =>
                                      chooseModel(provider, modelId === pinned[0] && !selectedModel ? null : modelId)
                                    }
                                  />
                                );
                              })}
                            </View>
                          </View>
                        )}

                        {isCatalog && (
                          <View
                            style={{
                              marginTop: 10,
                              marginLeft: compact ? 0 : 26,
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
                                alignItems: "center",
                                justifyContent: "space-between",
                                marginBottom: 6,
                              }}
                            >
                              <Text
                                style={{
                                  color: c.foregroundMuted,
                                  fontSize: 10.5,
                                  fontWeight: "700",
                                  letterSpacing: 0.6,
                                }}
                              >
                                MODEL
                              </Text>
                              <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
                                {selectedModel ??
                                  (pinned[0] ? `${pinned[0]} (pinned default)` : "Pinned default")}
                                {selectedFamily
                                  ? ` · family: ${selectedFamily}`
                                  : selectedUnknown
                                    ? " · family: unknown (no cross-family credit)"
                                    : ""}
                              </Text>
                            </View>
                            <TextInput
                              accessibilityLabel={`Filter models for ${provider}`}
                              placeholder="Filter catalog models or enter a model ID"
                              placeholderTextColor={c.foregroundMuted}
                              editable={!mutation.isPending}
                              value={query}
                              onChangeText={(value) =>
                                setModelQuery((prev) => ({ ...prev, [provider]: value }))
                              }
                              maxLength={100}
                              style={{ ...inputStyle, backgroundColor: c.surface1 }}
                            />
                            <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                              {selectedModel && (
                                <ActionBtn
                                  label="Use pinned default"
                                  tone="ghost"
                                  onPress={() => chooseModel(provider, null)}
                                />
                              )}
                              {directValid && (
                                <ActionBtn
                                  label={`Use ${trimmed}`}
                                  tone="primary"
                                  onPress={() => chooseModel(provider, trimmed)}
                                />
                              )}
                              {choices.map((entry) => {
                                const active =
                                  selectedModel === entry.id ||
                                  (!selectedModel && pinned[0] === entry.id);
                                const fam = fixedFamily ?? info?.model_families?.[entry.id] ??
                                  slugFamily(entry.id) ?? (pinned.includes(entry.id) ? info?.family : null);
                                const tag =
                                  entry.label !== entry.id
                                    ? `${entry.label} (${entry.id})`
                                    : entry.id;
                                return (
                                  <ActionBtn
                                    key={entry.id}
                                    label={`${active ? "• " : ""}${tag}${fam ? ` · ${fam}` : ""}`}
                                    selected={active}
                                    onPress={() => chooseModel(provider, entry.id)}
                                  />
                                );
                              })}
                            </View>
                          </View>
                        )}
                      </View>
                    );
                  })}
                </View>

                {(hostInteractiveProviders.length > 0 || liveActiveAgents.length > 0) && (
                  <>
                    <SectionEyebrow
                      num="03"
                      accent="BUILDER PASEO"
                      tail="HOOKED UP & IN USE NOW"
                      right={
                        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                          {liveActiveAgents.length} active
                          {hostInteractiveProviders.length > 0
                            ? ` · ${readyHostCount} interactive ready`
                            : ""}
                        </Text>
                      }
                      c={c}
                    />
                    <View
                      style={{
                        backgroundColor: c.surface1,
                        borderRadius: 10,
                        paddingHorizontal: 14,
                        paddingVertical: 10,
                        borderWidth: 1,
                        borderColor: c.border,
                        marginBottom: 12,
                      }}
                    >
                      {hostInteractiveProviders.length > 0 && (
                        <View style={{ marginBottom: liveActiveAgents.length > 0 ? 10 : 0 }}>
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
                            const name = providerDisplayName(entry.provider, entry.label);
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
                                  flexDirection: "row",
                                  flexWrap: "wrap",
                                  justifyContent: "space-between",
                                  alignItems: "center",
                                }}
                              >
                                <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginRight: 8 }}>
                                  <Text style={{ color: muted ? c.foregroundMuted : c.foreground, fontSize: 13.5, fontWeight: "700", marginRight: 6 }}>
                                    {name}
                                  </Text>
                                  {fam && (
                                    <View style={{ marginRight: 6 }}>
                                      <StatusPill label={fam} color={muted ? c.foregroundMuted : passBrassText(c)} c={c} />
                                    </View>
                                  )}
                                  {usage && (
                                    <View style={{ marginRight: 6 }}>
                                      <StatusPill
                                        label={`${usage.count} active${usage.models.length ? ` · ${usage.models.join(", ")}` : ""}`}
                                        color={c.accent}
                                        c={c}
                                      />
                                    </View>
                                  )}
                                </View>
                                <StatusPill
                                  label={spec.label}
                                  color={liveToneColor(spec.tone, c)}
                                  c={c}
                                />
                              </View>
                            );
                          })}
                        </View>
                      )}

                      {liveActiveAgents.length > 0 && (
                        <View
                          style={{
                            borderTopWidth: hostInteractiveProviders.length > 0 ? 1 : 0,
                            borderTopColor: c.border,
                            paddingTop: hostInteractiveProviders.length > 0 ? 10 : 0,
                          }}
                        >
                          <Text
                            style={{
                              color: c.foregroundMuted,
                              fontSize: 10.5,
                              fontWeight: "700",
                              letterSpacing: 0.6,
                              marginBottom: 6,
                            }}
                          >
                            ACTIVE WORK RIGHT NOW ({liveActiveAgents.length})
                          </Text>
                          {liveActiveAgents.map((liveAgent, idx) => {
                            const provModel = formatProviderModel(
                              liveAgent.provider,
                              liveAgent.model,
                            );
                            const label =
                              liveAgent.orderUpTitle ||
                              liveAgent.title ||
                              liveAgent.issueRef ||
                              liveAgent.id.slice(0, 8);
                            const canOpen = Boolean(navigation);
                            return (
                              <Pressable
                                key={liveAgent.id}
                                accessibilityRole={canOpen ? "button" : undefined}
                                disabled={!canOpen}
                                onPress={() =>
                                  navigation?.openAgent({ agentId: liveAgent.id, serverId: host.id })
                                }
                                style={({ pressed }) => ({
                                  borderTopWidth: idx === 0 ? 0 : 1,
                                  borderTopColor: c.border,
                                  minHeight: 44,
                                  paddingVertical: 10,
                                  flexDirection: "row",
                                  flexWrap: "wrap",
                                  justifyContent: "space-between",
                                  alignItems: "center",
                                  opacity: canOpen && pressed ? 0.72 : 1,
                                })}
                              >
                                <View style={{ flex: 1, minWidth: compact ? 0 : 180, marginRight: 8 }}>
                                  <Text
                                    numberOfLines={1}
                                    style={{ color: c.foreground, fontSize: 13, fontWeight: "600" }}
                                  >
                                    {liveAgent.projectLabel ? `${liveAgent.projectLabel} · ` : ""}
                                    {label}
                                  </Text>
                                  {liveAgent.issueRef && (
                                    <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 1 }}>
                                      {liveAgent.issueRef}
                                    </Text>
                                  )}
                                </View>
                                <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                                  {provModel && (
                                    <View style={{ marginRight: 8 }}>
                                      <StatusPill label={provModel} color={c.accent} c={c} />
                                    </View>
                                  )}
                                  {canOpen && (
                                    <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                                      Chat ↗
                                    </Text>
                                  )}
                                </View>
                              </Pressable>
                            );
                          })}
                        </View>
                      )}
                    </View>
                  </>
                )}
              </>
            );
          })()}

          {tab === "Schedule" && (
            <>
              <SectionEyebrow
                num="01"
                accent="TRIAGE"
                tail="WEEKDAY SCHEDULE"
                right={
                  <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                    America/New_York
                  </Text>
                }
                c={c}
              />
              <View
                style={{
                  ...card,
                  borderLeftWidth: 4,
                  borderLeftColor: scheduleEnabled ? c.statusSuccess : c.border,
                  marginBottom: 16,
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
                  <View style={{ flex: 1, marginRight: 8 }}>
                    <Text style={{ color: c.foreground, fontSize: 16, fontWeight: "700" }}>
                      Weekday triage
                    </Text>
                    <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 2 }}>
                      Posts a daily decision list in this inbox. Uses no agent calls.
                    </Text>
                  </View>
                  <StatusPill
                    label={
                      !data?.schedule && snapshot.isLoading
                        ? "Loading…"
                        : scheduleEnabled
                          ? `● On · ${configuredScheduleTime} ET`
                          : `○ Paused · ${configuredScheduleTime} ET`
                    }
                    color={scheduleEnabled ? c.statusSuccess : c.foregroundMuted}
                    c={c}
                  />
                </View>

                {!!data?.schedule?.last && (
                  <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 6 }}>
                    Last triage: {data.schedule.last}
                  </Text>
                )}

                <ChitDivider marginVertical={10} />

                <View
                  style={{
                    flexDirection: "row",
                    flexWrap: "wrap",
                    alignItems: "flex-end",
                    justifyContent: "space-between",
                  }}
                >
                  <View style={{ marginRight: 12, marginBottom: 4 }}>
                    <Text
                      style={{
                        color: c.foregroundMuted,
                        fontSize: 10.5,
                        fontWeight: "700",
                        letterSpacing: 0.6,
                        marginBottom: 4,
                      }}
                    >
                      RUN TIME (24H ET)
                    </Text>
                    <View style={{ flexDirection: "row", alignItems: "center" }}>
                      <TextInput
                        accessibilityLabel="Triage hour"
                        value={hour}
                        onChangeText={(value) => {
                          setScheduleDirty(true);
                          setHour(value);
                        }}
                        keyboardType="number-pad"
                        maxLength={2}
                        style={{
                          ...inputStyle,
                          width: 58,
                          textAlign: "center",
                          fontWeight: "700",
                          fontSize: 15,
                          marginVertical: 0,
                          borderColor: validScheduleTime ? c.border : c.statusDanger,
                        }}
                      />
                      <Text
                        style={{
                          color: c.foregroundMuted,
                          fontSize: 16,
                          fontWeight: "700",
                          marginHorizontal: 6,
                        }}
                      >
                        :
                      </Text>
                      <TextInput
                        accessibilityLabel="Triage minute"
                        value={minute}
                        onChangeText={(value) => {
                          setScheduleDirty(true);
                          setMinute(value);
                        }}
                        keyboardType="number-pad"
                        maxLength={2}
                        style={{
                          ...inputStyle,
                          width: 58,
                          textAlign: "center",
                          fontWeight: "700",
                          fontSize: 15,
                          marginVertical: 0,
                          borderColor: validScheduleTime ? c.border : c.statusDanger,
                        }}
                      />
                    </View>
                  </View>

                  <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginBottom: 4 }}>
                    <ActionBtn
                      label={scheduleEnabled ? "Save schedule" : "Enable weekday triage"}
                      tone="primary"
                      disabled={!validScheduleTime || (!data?.schedule && snapshot.isLoading)}
                      onPress={() =>
                        act({ action: "schedule", enabled: true, hour: +hour, minute: +minute })
                      }
                    />
                    <ActionBtn
                      label="Pause triage"
                      tone="ghost"
                      disabled={!scheduleEnabled}
                      onPress={() =>
                        act({
                          action: "schedule",
                          enabled: false,
                          hour: data?.schedule?.hour ?? 9,
                          minute: data?.schedule?.minute ?? 0,
                        })
                      }
                    />
                  </View>
                </View>
              </View>

              {(() => {
                const bw = data?.builder_watcher;
                const bwEnabled = Boolean(bw?.config.enabled);
                const bwMode = bw?.config.mode ?? "shadow";
                const openEscalations = (bw?.active_escalations ?? []).filter((e) => !e.dismissed);
                const latestRun = bw?.recent_runs?.[0] ?? null;
                const tripwireMins = Math.round((bw?.config.tripwire_interval_secs ?? 300) / 60);
                const auditHours = Math.round((bw?.config.audit_interval_secs ?? 14400) / 3600);
                return (
                  <>
                    <SectionEyebrow
                      num="02"
                      accent="WATCHER"
                      tail="OPTIONAL AI BUILDER REVIEW"
                      right={
                        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
                          {tripwireMins}m tripwire · {auditHours}h audit
                        </Text>
                      }
                      c={c}
                    />
                    <View
                      style={{
                        ...card,
                        borderLeftWidth: 4,
                        borderLeftColor:
                          openEscalations.length > 0
                            ? c.statusDanger
                            : bwEnabled
                              ? bwMode === "remediate"
                                ? c.statusSuccess
                                : PASS_BRASS
                              : c.border,
                        marginBottom: 16,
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
                        <View style={{ flex: 1, marginRight: 8 }}>
                          <Text style={{ color: c.foreground, fontSize: 16, fontWeight: "700" }}>
                            Builder watcher
                          </Text>
                          <Text style={{ color: c.foregroundMuted, fontSize: 12.5, marginTop: 2 }}>
                            Checks builder health every {tripwireMins}m (no AI calls when healthy),
                            runs an AI throughput review on anomalies or every {auditHours}h, files
                            improvement issues, and escalates blockers here in Paseo.
                          </Text>
                        </View>
                        <StatusPill
                          label={
                            !bw && snapshot.isLoading
                              ? "Loading…"
                              : bwEnabled
                                ? bwMode === "remediate"
                                  ? "● On · Active remediation"
                                  : "● On · Shadow + escalate"
                                : "○ Off"
                          }
                          color={
                            bwEnabled
                              ? bwMode === "remediate"
                                ? c.statusSuccess
                                : passBrassText(c)
                              : c.foregroundMuted
                          }
                          c={c}
                        />
                      </View>

                      {!!bw?.last_summary && (
                        <Text style={{ color: c.foreground, fontSize: 12.5, marginTop: 8 }}>
                          {bw.last_summary}
                        </Text>
                      )}
                      {!!bw?.last_error && (
                        <Text style={{ color: c.statusDanger, fontSize: 12, marginTop: 6 }}>
                          Last error: {bw.last_error}
                        </Text>
                      )}
                      {(bw?.last_tripwire_at || bw?.last_ai_run_at) && (
                        <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 6 }}>
                          {bw?.last_tripwire_at ? `Tripwire: ${bw.last_tripwire_at}` : ""}
                          {bw?.last_tripwire_at && bw?.last_ai_run_at ? "  ·  " : ""}
                          {bw?.last_ai_run_at
                            ? `Last AI review: ${bw.last_ai_run_at} (${bw.last_status ?? "ok"})`
                            : ""}
                        </Text>
                      )}

                      {openEscalations.length > 0 && (
                        <View
                          style={{
                            marginTop: 10,
                            padding: 10,
                            borderRadius: 8,
                            borderWidth: 1,
                            borderColor: c.statusDanger,
                            backgroundColor: c.surface0,
                          }}
                        >
                          <Text
                            style={{
                              color: c.statusDanger,
                              fontSize: 11,
                              fontWeight: "700",
                              letterSpacing: 0.6,
                              marginBottom: 6,
                            }}
                          >
                            ACTIVE ESCALATIONS ({openEscalations.length})
                          </Text>
                          {openEscalations.map((esc) => (
                            <View
                              key={esc.fingerprint}
                              style={{
                                marginBottom: 8,
                                paddingBottom: 8,
                                borderBottomWidth: 1,
                                borderBottomColor: c.border,
                              }}
                            >
                              <Text
                                style={{
                                  color: c.foreground,
                                  fontSize: 13,
                                  fontWeight: "700",
                                }}
                              >
                                {esc.issue_ref ? `${esc.issue_ref} · ` : ""}
                                {esc.title}
                              </Text>
                              <Text
                                style={{
                                  color: c.foregroundMuted,
                                  fontSize: 12,
                                  marginTop: 2,
                                }}
                              >
                                {esc.reason}
                              </Text>
                              <View style={{ flexDirection: "row", marginTop: 6 }}>
                                <ActionBtn
                                  label="Dismiss escalation"
                                  tone="ghost"
                                  onPress={() =>
                                    act({
                                      action: "builder_watcher",
                                      operation: "dismiss_escalation",
                                      fingerprint: esc.fingerprint,
                                    })
                                  }
                                />
                              </View>
                            </View>
                          ))}
                        </View>
                      )}

                      {latestRun && latestRun.actions.length > 0 && (
                        <View style={{ marginTop: 8 }}>
                          <Text
                            style={{
                              color: c.foregroundMuted,
                              fontSize: 11,
                              fontWeight: "700",
                              letterSpacing: 0.5,
                              marginBottom: 4,
                            }}
                          >
                            LATEST ACTIONS ({latestRun.mode})
                          </Text>
                          {latestRun.actions.slice(0, 4).map((a, idx) => (
                            <Text
                              key={`${a.action}-${a.target}-${idx}`}
                              style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 2 }}
                            >
                              • {a.outcome}: {a.action} ({a.target}) — {a.reason}
                            </Text>
                          ))}
                        </View>
                      )}

                      <ChitDivider marginVertical={10} />

                      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
                        <ActionBtn
                          label={bwEnabled ? "Pause watcher" : "Enable watcher"}
                          tone={bwEnabled ? "ghost" : "primary"}
                          onPress={() =>
                            act({
                              action: "builder_watcher",
                              operation: "configure",
                              enabled: !bwEnabled,
                            })
                          }
                        />
                        <ActionBtn
                          label={
                            bwMode === "shadow"
                              ? "Switch to active remediation"
                              : "Switch to shadow mode"
                          }
                          tone="ghost"
                          onPress={() =>
                            act({
                              action: "builder_watcher",
                              operation: "configure",
                              mode: bwMode === "shadow" ? "remediate" : "shadow",
                            })
                          }
                        />
                        <ActionBtn
                          label="Run review now"
                          tone="ghost"
                          onPress={() =>
                            act({
                              action: "builder_watcher",
                              operation: "run_now",
                            })
                          }
                        />
                      </View>
                    </View>
                  </>
                );
              })()}

              <SectionEyebrow num="03" accent="EXECUTION" tail="QUEUE POLICY" c={c} />
              <View style={{ flexDirection: "row", flexWrap: "wrap", marginRight: -8, marginBottom: 8 }}>
                <SummaryTile
                  eyebrow="CODING QUEUE"
                  value="Parallel"
                  sub="Coding sessions can start while the builder is busy."
                  toneColor={c.accent}
                  compact={compact}
                  c={c}
                />
                <SummaryTile
                  eyebrow="VERIFICATION"
                  value="Shared slot"
                  sub="Verification waits for an admitted builder slot."
                  toneColor={PASS_BRASS}
                  compact={compact}
                  c={c}
                />
                <SummaryTile
                  eyebrow="AUTO RETRIES"
                  value="2 per run"
                  sub="Failed or interrupted runs allow two retries."
                  toneColor={c.statusSuccess}
                  compact={compact}
                  c={c}
                />
              </View>
            </>
          )}
        </>
      ) : (
        <>
          {detail.isLoading && (
            <Text style={{ color: c.foregroundMuted, fontSize: 13.5, marginBottom: 10 }}>
              Loading task…
            </Text>
          )}
          {selectedIssue && (
            <>
              <View
                style={{
                  ...card,
                  borderLeftWidth: 4,
                  borderLeftColor: selectedState === "needs_call" ? c.statusWarning : c.accent,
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
                  <Text
                    style={{
                      color: c.foregroundMuted,
                      fontSize: 11,
                      fontWeight: "700",
                      letterSpacing: 0.6,
                    }}
                  >
                    <Text style={{ color: passBrassText(c) }}>TICKET</Text> · {selectedIssue.identifier}
                  </Text>
                  <StatusPill
                    label={selectedIssue.status}
                    color={selectedState === "needs_call" ? c.statusWarning : c.accent}
                    c={c}
                  />
                </View>
                <ChitDivider marginVertical={7} />
                <Text
                  style={{
                    color: c.foreground,
                    fontSize: 20,
                    fontWeight: "700",
                    marginBottom: 8,
                  }}
                >
                  {selectedIssue.title}
                </Text>

                {editSeq === null && (
                  <DeliveryPanel
                    key={selectedIssue.id}
                    kind="inbox"
                    id={String(selectedIssue.id)}
                    issueRef={selectedIssue.identifier}
                    boardState={selectedState}
                    runStage={detail.data?.runs?.[0]?.stage}
                    plan=""
                    hostId={host.id}
                    c={c}
                  />
                )}
                {editSeq === null &&
                  (detail.data?.runs ?? []).map((run) => (
                    <RunCard key={run.id} run={run} showHeading={false} />
                  ))}

                {editSeq !== null ? (
                  <>
                    <TextInput
                      accessibilityLabel="Edit title"
                      editable={!mutation.isPending}
                      value={editTitle}
                      onChangeText={setEditTitle}
                      style={inputStyle}
                    />
                    <TextInput
                      accessibilityLabel="Edit acceptance criteria"
                      editable={!mutation.isPending}
                      value={editDescription}
                      onChangeText={setEditDescription}
                      multiline
                      style={{ ...inputStyle, minHeight: 150, textAlignVertical: "top" }}
                    />
                    {editSeq !== selectedIssue.seq && (
                      <Text
                        accessibilityRole="alert"
                        style={{ color: c.statusWarning, fontSize: 12.5, marginVertical: 4 }}
                      >
                        This task changed while you were editing. Copy any text you want to keep,
                        then discard your edits to open the latest version.
                      </Text>
                    )}
                    <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                      <ActionBtn
                        label="Save task changes"
                        tone="primary"
                        disabled={!editTitle.trim() || editSeq !== selectedIssue.seq}
                        onPress={() =>
                          act({
                            action: "edit",
                            issue_id: selectedIssue.id,
                            seq: editSeq,
                            title: editTitle,
                            description: editDescription,
                          })
                        }
                      />
                      <ActionBtn
                        label="Discard edits"
                        tone="ghost"
                        onPress={() => setEditSeq(null)}
                      />
                    </View>
                  </>
                ) : (
                  <>
                    <View style={{ marginVertical: 6 }}>
                      {selectedIssue.description ? (
                        <Markdown>{selectedIssue.description}</Markdown>
                      ) : (
                        <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>
                          No description yet.
                        </Text>
                      )}
                    </View>
                    <ActionBtn
                      label="Edit task"
                      tone="ghost"
                      onPress={() => {
                        setEditTitle(selectedIssue.title);
                        setEditDescription(selectedIssue.description);
                        setEditSeq(selectedIssue.seq);
                      }}
                    />
                  </>
                )}

                {choices.length > 0 && (
                  <View style={{ marginTop: 10 }}>
                    <Text
                      style={{
                        color: c.foregroundMuted,
                        fontSize: 10.5,
                        fontWeight: "700",
                        letterSpacing: 0.6,
                        marginBottom: 2,
                      }}
                    >
                      TARGET REPOSITORY
                    </Text>
                    <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                      {choices.map((t) => (
                        <ActionBtn
                          key={t.id}
                          label={`${targetChoice?.id === t.id ? "• " : ""}${t.name}`}
                          selected={targetChoice?.id === t.id}
                          onPress={() => setTargetId(t.id)}
                        />
                      ))}
                    </View>
                  </View>
                )}
                {targetChoice && (
                  <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 8 }}>
                    {targetChoice.deployment}
                  </Text>
                )}

                <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 6 }}>
                  {!fleetParent && (
                    <ActionBtn
                      disabled={!targetChoice}
                      tone="primary"
                      label="Queue for implementation"
                      onPress={() =>
                        act({
                          action: "queue",
                          issue_id: selectedIssue.id,
                          seq: selectedIssue.seq,
                          target_id: targetChoice?.id,
                        })
                      }
                    />
                  )}
                  <ActionBtn
                    label={more ? "Fewer actions" : "More actions"}
                    tone="ghost"
                    onPress={() => setMore(!more)}
                  />
                </View>

                {more && (
                  <View
                    style={{
                      marginTop: 10,
                      paddingTop: 10,
                      borderTopWidth: 1,
                      borderTopColor: c.border,
                    }}
                  >
                    <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
                      {(targetChoice?.stages ?? [])
                        .filter((s) => s.runnable)
                        .map((s) => (
                          <ActionBtn
                            key={s.id}
                            label={`Run ${s.name}`}
                            onPress={() =>
                              act({
                                action: "queue",
                                issue_id: selectedIssue.id,
                                seq: selectedIssue.seq,
                                target_id: targetChoice?.id,
                                stage_id: s.id,
                              })
                            }
                          />
                        ))}
                      <ActionBtn
                        label="Mark ready"
                        onPress={() =>
                          act({
                            action: "update",
                            issue_id: selectedIssue.id,
                            seq: selectedIssue.seq,
                            status: "todo",
                          })
                        }
                      />
                      <ActionBtn
                        label="Mark complete"
                        onPress={() =>
                          act({
                            action: "update",
                            issue_id: selectedIssue.id,
                            seq: selectedIssue.seq,
                            status: "done",
                          })
                        }
                      />
                    </View>
                    {!fleetParent && targetChoice && !!data?.maintenance_tasks?.length && (
                      <MaintenanceForm
                        key={selectedIssue.id + ":" + targetChoice.id}
                        theme={theme}
                        available={data.maintenance_tasks}
                        pending={mutation.isPending}
                        onQueue={(task) =>
                          act({
                            action: "queue",
                            issue_id: selectedIssue.id,
                            seq: selectedIssue.seq,
                            target_id: targetChoice.id,
                            task,
                          })
                        }
                      />
                    )}
                    {targetChoice?.stage_error && (
                      <Text style={{ color: c.statusWarning, marginTop: 8, fontSize: 12 }}>
                        {targetChoice.stage_error}
                      </Text>
                    )}
                  </View>
                )}
              </View>

              {!!detail.data?.fleet_children?.length && (
                <View style={card}>
                  <SectionEyebrow accent="FLEET" tail="CHILD TASKS" c={c} />
                  {detail.data.fleet_queue_available &&
                    remaining > 0 &&
                    preparedIds.length === fleet.length && (
                      <ActionBtn
                        label={`Queue ${remaining} fleet ${remaining === 1 ? "task" : "tasks"}`}
                        tone="primary"
                        onPress={() =>
                          act({
                            action: "queue_fleet",
                            issue_id: selectedIssue.id,
                            seq: selectedIssue.seq,
                            child_ids: preparedIds,
                          })
                        }
                      />
                    )}
                  {detail.data.fleet_children.map((child) => {
                    const state = child.run_stage
                      ? stageName[child.run_stage] || child.run_stage
                      : fleetPreparation[child.preparation] || "Pending";
                    return (
                      <View
                        key={child.target}
                        style={{
                          marginTop: 8,
                          paddingTop: 8,
                          borderTopWidth: 1,
                          borderTopColor: c.border,
                          flexDirection: "row",
                          flexWrap: "wrap",
                          justifyContent: "space-between",
                          alignItems: "center",
                        }}
                      >
                        <Text style={{ color: c.foreground, fontSize: 13 }}>
                          <Text style={{ fontWeight: "700" }}>{child.target}</Text>
                          <Text style={{ color: c.foregroundMuted }}> · {state}</Text>
                        </Text>
                        {child.issue_id != null && (
                          <ActionBtn
                            label={`Open ${child.issue}`}
                            onPress={() => {
                              setSelected(child.issue_id);
                              setEditSeq(null);
                              setTargetId("");
                              setReply("");
                              setNotice("");
                            }}
                          />
                        )}
                      </View>
                    );
                  })}
                </View>
              )}

              {selectedIssue.waits.map((w, idx) => (
                <View
                  key={w.id ?? idx}
                  style={{
                    ...card,
                    backgroundColor: HEAT_LAMP_TINT,
                    borderColor: c.statusWarning,
                    borderLeftWidth: 4,
                    borderLeftColor: c.statusWarning,
                  }}
                >
                  {w.paseo_decision ? (
                    w.paseo_decision_closed ? (
                      <Text style={{ color: c.foreground, fontSize: 13 }}>Decision closed</Text>
                    ) : w.owner_wait !== true ? (
                      <Text style={{ color: c.foregroundMuted, fontSize: 13 }}>
                        This controller cannot verify the recipient. Use the original decision chat.
                      </Text>
                    ) : w.paseo_agent_id ? (
                      <ActionBtn
                        label="Reply in Paseo"
                        a11y={`Reply to ${selectedIssue.identifier} request ${w.id} in Paseo`}
                        tone="attention"
                        disabled={openDecision.isPending || detail.isError || detail.isPaused}
                        onPress={() => openDecision.mutate({ issue: selectedIssue, wait: w })}
                      />
                    ) : (
                      <ActionBtn
                        label={decisionChat.isPending ? "Refreshing Paseo chat…" : "Refresh Paseo decision chat"}
                        disabled={decisionChat.isPending}
                        onPress={() => decisionChat.mutate(w.id!)}
                      />
                    )
                  ) : (
                    <>
                      <Text style={{ color: c.foreground, fontSize: 13 }}>
                        {w.note || `Waiting for ${w.username || "a date"}`}
                      </Text>
                      {w.can_clear && w.id != null && (
                        <ActionBtn
                          label="Clear my blocker"
                          tone="attention"
                          onPress={() =>
                            act({ action: "clear_wait", issue_id: selectedIssue.id, wait_id: w.id! })
                          }
                        />
                      )}
                    </>
                  )}
                </View>
              ))}

              <View style={card}>
                <SectionEyebrow accent="REPLY" tail="ADD CONTEXT" c={c} />
                <TextInput
                  accessibilityLabel="Reply"
                  placeholder={hasPaseoDecision ? "Add context to this issue" : "Your answer or additional context"}
                  placeholderTextColor={c.foregroundMuted}
                  multiline
                  value={reply}
                  onChangeText={setReply}
                  maxLength={12000}
                  style={{ ...inputStyle, minHeight: 96, textAlignVertical: "top" }}
                />
                <View
                  style={{
                    flexDirection: "row",
                    flexWrap: "wrap",
                    alignItems: "center",
                    justifyContent: "space-between",
                    marginTop: 4,
                  }}
                >
                  <ActionBtn
                    label={hasPaseoDecision ? "Save context" : "Send reply"}
                    tone="primary"
                    disabled={!reply.trim()}
                    onPress={() =>
                      act({
                        action: "reply",
                        issue_id: selectedIssue.id,
                        content: reply,
                        context_only: hasPaseoDecision,
                      })
                    }
                  />
                  <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 6 }}>
                    A reply does not authorize a production release.
                  </Text>
                </View>
              </View>

              {(detail.data?.comments ?? []).map((comment) => (
                <View key={comment.id} style={card}>
                  <Text style={{ color: c.foregroundMuted, fontSize: 11.5, fontWeight: "600" }}>
                    {comment.username || "order up"} · {comment.created_at}
                  </Text>
                  <View style={{ marginTop: 8 }}>
                    <Markdown>{comment.content.replace(/<!-- (?:kitchen:|order-up-paseo-decision:).*?-->/g, "").trim()}</Markdown>
                  </View>
                </View>
              ))}

              {!!detail.data?.log && (
                <View style={card}>
                  <SectionEyebrow accent="LOG" tail="LATEST RUN OUTPUT" c={c} />
                  <Text
                    selectable
                    style={{
                      color: c.foreground,
                      fontFamily: "monospace",
                      fontSize: 12,
                      backgroundColor: c.surface0,
                      padding: 10,
                      borderRadius: 6,
                    }}
                  >
                    {detail.data.log}
                  </Text>
                </View>
              )}
            </>
          )}
        </>
      )}

      {!embedded && (
        <Text style={{ color: c.foregroundMuted, fontSize: 12, marginTop: 14 }}>
          Production releases always require your fresh approval of the exact tag and commit.
        </Text>
      )}
    </View>
  );

  if (embedded) {
    return content;
  }

  return (
    <ScrollView
      style={{ flex: 1, backgroundColor: c.surface0 }}
      contentContainerStyle={{
        paddingHorizontal: only ? (compact ? 14 : 24) : compact ? 16 : 28,
        paddingTop: only ? 4 : compact ? 16 : 28,
        paddingBottom: 60,
      }}
    >
      <View style={{ width: "100%", maxWidth: 1050, alignSelf: "center" }}>{content}</View>
    </ScrollView>
  );
}
