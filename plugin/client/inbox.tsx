import { InboxFeedback, ShareFeedback } from "./feedback";
import { combinePages, currentShareChat, previewKey, shareControls, shareGroups, type Preview } from "./share-digest";
import { DeliveryPanel } from "./delivery";
import { useAgents, useRpc, type AgentRef, type PluginScreenProps } from "@getpaseo/plugin/client";
import { Markdown } from "@getpaseo/plugin/client/ui";
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { Pressable, ScrollView, Text, TextInput, View } from "react-native";
import { kitchenRpc, type Digest, type Run } from "../shared/contracts";
import { orderUpSnapshot } from "../shared/decisions";
import { MaintenanceForm } from "./maintenance";
import { rank, runOf, working, type Grouped } from "./board-view";
import { ago, currentRuns, laneOf, readAt, taskGroups } from "./inbox-view";
import {
  InboxIssueCard,
  InboxRunCard,
  PillButton,
  STAGE_NAME,
  SectionEyebrow,
  StatusPill,
} from "./inbox-cards";
import { ChitDivider, HEAT_LAMP_TINT, passBrassText } from "./pass-ui";
import type { RpcInput } from "@getpaseo/plugin";
import { currentChat, currentRunChat, inboxStatus, ownerInbox, type OwnerCard } from "./owner-inbox";
import { openPaseoAgent } from "./web";

const fleetPreparation: Record<string, string> = {
  linked: "No implementation run",
  creating: "Creation unconfirmed",
  linking: "Link pending",
  rejected: "Creation rejected",
};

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
  const [notice, setNotice] = useState("");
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

  const data = snapshot.data;
  const runs = data?.runs ?? [];
  const issues = data?.issues ?? [];
  const now = Date.now();
  // One card per ticket. A superseded attempt is history, not something to act on.
  const { current } = currentRuns(runs);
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

  const act = (input: RpcInput<typeof kitchenRpc>) => {
    setNotice("");
    mutation.mutate(input);
  };
  const selectIssue = (issueId: number) => {
    setSelected(issueId);
    setEditSeq(null);
    setNotice("");
  };
  const openingDecisionKey =
    openDecision.isPending && openDecision.variables?.wait
      ? `${openDecision.variables.issue.id}/${openDecision.variables.wait.id}`
      : null;
  const openingRunId = openRunDecision.isPending ? openRunDecision.variables?.id ?? null : null;
  const renderRunCard = (run: Run, showHeading = true) => (
    <InboxRunCard
      key={run.id}
      run={run}
      showHeading={showHeading}
      selected={selected}
      now={now}
      hostId={host.id}
      complete={complete}
      busy={mutation.isPending}
      hasTarget={Boolean(data?.targets?.some((t) => t.id === run.target_id))}
      openingRunId={openingRunId}
      c={c}
      navigation={navigation}
      onSelectIssue={selectIssue}
      onOpenRunDecision={(targetRun) => openRunDecision.mutate(targetRun)}
      onAct={act}
    />
  );

  const renderIssueCard = (
    keyStr: string | number,
    issue: (typeof issues)[number],
    item?: OwnerCard,
  ) => (
    <InboxIssueCard
      key={keyStr}
      issue={issue}
      item={item}
      run={item?.wait ? item.run : runFor.get(issue.identifier)}
      agents={agents}
      now={now}
      hostId={host.id}
      complete={complete}
      busy={mutation.isPending}
      openingDecisionKey={openingDecisionKey}
      c={c}
      navigation={navigation}
      onSelectIssue={selectIssue}
      onOpenDecision={(ownerItem) => openDecision.mutate(ownerItem)}
    />
  );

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

  const visibleTabs = ["Needs you", "Tasks", "New task"].filter(
    (name) => !only || only.includes(name),
  );

  const controllerReady = Boolean(data?.health?.worker_ready && data?.health?.controller_live);

  const content = (
    <View>
      {!only && (
        <View
          style={{
            marginBottom: 12,
            borderBottomWidth: 1,
            borderBottomColor: c.border,
            paddingBottom: 10,
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 22, fontWeight: "800" }}>
            order up · Tasks
          </Text>
        </View>
      )}

      {/* Top toolbar: sub-tabs left, Refresh & Back right */}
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
              const badgeCount = name === "Needs you" ? inbox.count : null;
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
          <PillButton c={c} disabled={mutation.isPending}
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
              <PillButton c={c} disabled={mutation.isPending}
                label="Refresh task"
                tone="primary"
                onPress={() => {
                  void cache.invalidateQueries({ queryKey: key });
                }}
              />
            )}
            <PillButton c={c} disabled={mutation.isPending} label="Dismiss" tone="ghost" onPress={() => setNotice("")} />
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
              {inbox.cards.filter(item => item.wait).map((item) =>
                renderIssueCard(`${item.issue.id}/${item.wait?.id ?? "task"}`, item.issue, item),
              )}
              {inbox.runs.filter(run => run.stage === "needs_you").map(run => {
                const q = run.inbox_question;
                const id = JSON.stringify([run.id, run.attempt, q]);
                const reviewing = questionKey === id;
                return (
                  <View key={id}>
                    {renderRunCard(run)}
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
              {inbox.cards.filter(item => !item.wait).map((item) =>
                renderIssueCard(item.issue.id, item.issue, item),
              )}
              {inbox.runs.filter(run => run.stage !== "needs_you").map((run) => renderRunCard(run))}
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
                  {group.issues.map((issue) => renderIssueCard(issue.id, issue))}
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
                    <PillButton c={c} disabled={mutation.isPending} key={t.id} label={`${directTarget === t.id ? "• " : ""}${t.repository} (${t.id})`}
                      selected={directTarget === t.id} onPress={() => setDirectTarget(t.id)} />
                  ))}
                  {projects.map((p) => (
                    <PillButton c={c} disabled={mutation.isPending}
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
                    <PillButton c={c} tone="primary" disabled={mutation.isPending || (!canStart)}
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
                    <PillButton c={c}
                      label="Save to backlog"
                      tone="primary"
                      disabled={mutation.isPending || (!project || !title.trim())}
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
                  (detail.data?.runs ?? []).map((run) => renderRunCard(run, false))}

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
                      <PillButton c={c}
                        label="Save task changes"
                        tone="primary"
                        disabled={mutation.isPending || (!editTitle.trim() || editSeq !== selectedIssue.seq)}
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
                      <PillButton c={c} disabled={mutation.isPending}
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
                    <PillButton c={c} disabled={mutation.isPending}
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
                        <PillButton c={c} disabled={mutation.isPending}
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
                    <PillButton c={c}
                      disabled={mutation.isPending || (!targetChoice)}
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
                  <PillButton c={c} disabled={mutation.isPending}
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
                          <PillButton c={c} disabled={mutation.isPending}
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
                      <PillButton c={c} disabled={mutation.isPending}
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
                      <PillButton c={c} disabled={mutation.isPending}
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
                      <PillButton c={c} disabled={mutation.isPending}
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
                      ? STAGE_NAME[child.run_stage] || child.run_stage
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
                          <PillButton c={c} disabled={mutation.isPending}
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
                      <PillButton c={c}
                        label="Reply in Paseo"
                        a11y={`Reply to ${selectedIssue.identifier} request ${w.id} in Paseo`}
                        tone="attention"
                        disabled={mutation.isPending || (openDecision.isPending || detail.isError || detail.isPaused)}
                        onPress={() => openDecision.mutate({ issue: selectedIssue, wait: w })}
                      />
                    ) : (
                      <PillButton c={c}
                        label={decisionChat.isPending ? "Refreshing Paseo chat…" : "Refresh Paseo decision chat"}
                        disabled={mutation.isPending || (decisionChat.isPending)}
                        onPress={() => decisionChat.mutate(w.id!)}
                      />
                    )
                  ) : (
                    <>
                      <Text style={{ color: c.foreground, fontSize: 13 }}>
                        {w.note || `Waiting for ${w.username || "a date"}`}
                      </Text>
                      {w.can_clear && w.id != null && (
                        <PillButton c={c} disabled={mutation.isPending}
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
                  <PillButton c={c}
                    label={hasPaseoDecision ? "Save context" : "Send reply"}
                    tone="primary"
                    disabled={mutation.isPending || (!reply.trim())}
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
