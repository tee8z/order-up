import {useDeferredValue, useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore} from "react";
import {Pressable, ScrollView, Text, View} from "react-native";
import {openExternalUrl, useSettings, useAgents, useProjects, useRpc, useWorkspaces,
  type PluginClientContext, type PluginScreenProps} from "@getpaseo/plugin/client";
import {useMutation, useQuery, useQueryClient} from "@tanstack/react-query";
import {orderUpBoard, orderUpWorkstream, type Attempt, type Workstream} from "../shared/workstreams";
import {builderPulse, builderPulseA11y, builderPulseLabel, orderUpWebUrl,
  type BuilderSummary} from "../shared/builder-board";
import {resolveHostDisplayAlias} from "../shared/host";
import {kitchenRpc} from "../shared/contracts";
import {
  orderUpCatchupCheck,
  orderUpCatchupState,
  orderUpCatchupUncheck,
  type CatchupCard,
  type CatchupLayout,
} from "../shared/catchup";
import {cleanRpcError, formatCatchupError} from "./board-error";
import {everyRow, marks, runStageLabel, signal, took} from "./board-view";
import {buildAndonBoard, decodeAgents, decodeProjects, decodeWorkspaces, encodeAgentGroup,
  encodeProjectGroup, encodeWorkspaceGroup} from "./andon-view";
import {BuilderLanes} from "./builder-lanes";
import {CatchupBoard} from "./catchup-board";
import {Expediter} from "./expediter";
import {ExpediterStatusCard} from "./expediter-status";
import {PersonalAssistant} from "./personal-assistant";
import {FocusStrip} from "./focus-strip";
import {attentionSources,focusBoard,focusProjects,type Section} from "./focus";
import {applyChoice,applyPendingChoices,pruneChoices,focusSettings,openViewerCard,sourceActions,viewerState,viewerWritable,type Choice,type PendingChoice} from "./focus-settings";
import {createCatchupStore} from "./catchup-store";
import {
  buildCatchupBoard,
  filterCatchupBoardModel,
  needsApproval,
  selectReceiptBackfillAgentIds,
  type GitQueueEntry,
} from "./catchup-view";
import {EvalsView} from "./evals-view";
import {FleetView} from "./fleet-view";
import {HealthView} from "./health-view";
import {InboxScreen} from "./inbox";
import {
  ChitDivider,
  HEAT_LAMP_TINT,
  PassButton,
  exclusiveAccent,
  passBrassText,
} from "./pass-ui";
import {DEFAULT_ORDER_UP_TAB, formatObservedTime, parseOrderUpTab, visibleOrderUpTabs, type OrderUpTab} from "./plugin-views";
import {ProvidersView} from "./providers-view";
import {AttemptSwimlane} from "./role-swimlane-view";
import {useBuilderLive} from "./use-builder-live";
import {useHostInfo} from "./use-host-info";

type Colors = PluginScreenProps["theme"]["colors"];

function ActionButton({label, press, c, tone, a11y, disabled = false}:{label:string; press:()=>void; c:Colors;
    tone?:"primary"|"attention"|"danger"|"subtle"|"active"; a11y?:string; disabled?:boolean}) {
  const variant = tone === "primary" ? "primary"
    : tone === "danger" ? "danger"
    : tone === "attention" ? "warning"
    : tone === "active" ? "active"
    : tone === "subtle" ? "subtle"
    : "secondary";
  return <View style={{marginRight:8, marginTop:6}}>
    <PassButton label={label} onPress={press} c={c} variant={variant} accessibilityLabel={a11y} disabled={disabled}/>
  </View>;
}

function Track({row, c}:{row:Workstream; c:Colors}) {
  return <View accessibilityLabel={"Stage " + row.stage} style={{flexDirection:"row", alignItems:"center", marginTop:6}}>
    {marks(row.track).map((mark, index) => <View key={mark.stage} style={{flexDirection:"row", alignItems:"center"}}>
      {index > 0 && <View style={{width:10, height:1, backgroundColor:c.surface2}}/>}
      <View style={{width:mark.state === "here" ? 11 : 8, height:mark.state === "here" ? 11 : 8,
        borderRadius:6, borderWidth:mark.state === "ahead" ? 1 : 0,
        borderColor:c.foregroundMuted,
        backgroundColor:mark.state === "ahead" ? "transparent"
          : mark.state === "here" ? (row.needsYou ? c.statusWarning : c.accent) : c.foregroundMuted}}/>
    </View>)}
  </View>;
}

function AttemptCard({attempt, c, openAgent}:{attempt:Attempt;
    c:Colors; openAgent?:(id:string)=>void}) {
  const spent = took(attempt.started, attempt.updated);
  return <View style={{borderTopWidth:1, borderTopColor:c.surface2, paddingVertical:10}}>
    <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"baseline"}}>
      <Text style={{color:c.foreground, fontWeight:"600", marginRight:8}}>Attempt {attempt.attempt}</Text>
      <Text style={{color:attempt.current ? c.accent : c.foregroundMuted, fontSize:12}}>
        {runStageLabel(attempt.outcome)}{spent ? " · " + spent : ""}{attempt.current ? " · latest" : ""}</Text>
    </View>
    {!!attempt.summary && <Text selectable style={{color:c.foregroundMuted, marginTop:4}}>{attempt.summary}</Text>}
    <AttemptSwimlane attempt={attempt} c={c}/>
    {!!attempt.pr && <Text selectable style={{color:c.accent, marginTop:6}}>{attempt.pr}</Text>}
    {openAgent && attempt.agentIds.map((id, index) => <ActionButton key={id}
      label={attempt.agentIds.length === 1 ? "Open thread" : "Open thread " + (index + 1)}
      c={c} press={() => openAgent(id)}/>)}
  </View>;
}

function Detail({row, hostId, c, back, openAgent, openTask}:{row:Workstream; hostId:string;
    c:Colors; back:()=>void; openAgent?:(id:string)=>void; openTask?:(issueId:number)=>void}) {
  const ask = useRpc(orderUpWorkstream);
  const history = useQuery({queryKey:["order-up.workstream", hostId, row.issueRef],
    queryFn:() => ask({issueRef:row.issueRef!}), enabled:!!row.issueRef});
  const shown = signal(row);
  const accent = row.needsYou ? c.statusWarning : c.accent;
  return <>
    <ActionButton label="‹ Back" tone="subtle" c={c} press={back}/>
    <View style={{backgroundColor:row.needsYou ? HEAT_LAMP_TINT : c.surface1, borderRadius:10, padding:14, marginTop:10,
        borderWidth:1, borderColor:row.needsYou ? c.statusWarning : c.border,
        borderLeftWidth:4, borderLeftColor:accent}}>
      <View style={{flexDirection:"row", flexWrap:"wrap", justifyContent:"space-between", alignItems:"center"}}>
        <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.6, flexShrink:1, marginRight:8}}>
          <Text style={{color:passBrassText(c)}}>TICKET</Text>{row.issueRef ? ` · ${row.issueRef}` : ""}</Text>
        <Text style={{color:shown.attention ? c.statusWarning : c.accent, fontSize:12, fontWeight:"700", flexShrink:1}}>
          {shown.label}</Text>
      </View>
      <ChitDivider marginVertical={7}/>
      <Text style={{color:c.foreground, fontSize:20, fontWeight:"700"}}>{row.title}</Text>
      <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:4}}>
        <Track row={row} c={c}/>
      </View>
      {openTask && row.issueId != null && <View style={{marginTop:6}}>
        <ActionButton label="Open task" c={c} press={() => openTask(row.issueId!)}/>
      </View>}
    </View>
    {history.isLoading && <Text style={{color:c.foregroundMuted, marginTop:10}}>Reading what happened…</Text>}
    {history.isError && <>
      <Text accessibilityRole="alert" style={{color:c.foreground, marginTop:10}}>
        Could not load task history.</Text>
      <ActionButton c={c} label="Retry history" disabled={history.isFetching} press={() => void history.refetch()}/>
    </>}
    {history.data === null && !history.isLoading &&
      <Text style={{color:c.foregroundMuted, marginTop:10}}>order up has not run this yet.</Text>}
    {history.data && <View style={{backgroundColor:c.surface1, borderRadius:10, padding:14, marginTop:12,
        borderWidth:1, borderColor:c.border}}>
      <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.8}}>
        <Text style={{color:passBrassText(c)}}>LOGBOOK</Text> · WHAT HAPPENED</Text>
      <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:3}}>
        {history.data.attempts.length} {history.data.attempts.length === 1 ? "attempt" : "attempts"}
        {history.data.live.length ? " · live in " + history.data.live.join(", ") : ""}</Text>
      {[...history.data.attempts].reverse().map(attempt =>
        <AttemptCard key={attempt.runId + ":" + attempt.attempt} attempt={attempt}
          c={c} openAgent={openAgent}/>)}
    </View>}
  </>;
}

function ProjectFilterStrip({
  projects,
  selectedKey,
  onSelect,
  c,
}: {
  projects: ReturnType<typeof focusProjects>;
  selectedKey: string | null;
  onSelect: (key: string | null) => void;
  c: Colors;
}) {
  if (projects.length < 2) return null;
  return (
    <View
      testID="catchup-project-filter"
      style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginBottom: 10 }}
    >
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ selected: selectedKey === null }}
        accessibilityLabel="All projects"
        onPress={() => onSelect(null)}
        style={({ pressed }) => ({
          minHeight: 44,
          justifyContent: "center",
          paddingHorizontal: 10,
          borderRadius: 8,
          borderWidth: 1,
          borderColor: selectedKey === null ? c.accent : c.border,
          backgroundColor: selectedKey === null ? c.surface2 : c.surface1,
          marginRight: 6,
          marginBottom: 6,
          opacity: pressed ? 0.72 : 1,
        })}
      >
        <Text
          style={{
            color: selectedKey === null ? c.foreground : c.foregroundMuted,
            fontSize: 12,
            fontWeight: selectedKey === null ? "700" : "500",
          }}
        >
          All
        </Text>
      </Pressable>
      {projects.map((proj) => {
        const selected = selectedKey === proj.key;
        const lamp =
          proj.stoppedCount > 0
            ? c.statusDanger
            : proj.needsYouCount > 0 || proj.readyToCheckCount > 0
              ? c.statusWarning
              : c.accent;
        const countText = proj.labelCounts;
        return (
          <Pressable
            key={proj.key}
            accessibilityRole="button"
            accessibilityState={{ selected }}
            accessibilityLabel={`${proj.label}, ${countText}`}
            onPress={() => onSelect(selected ? null : proj.key)}
            style={({ pressed }) => ({
              minHeight: 44,
              justifyContent: "center",
              paddingHorizontal: 10,
              borderRadius: 8,
              borderWidth: 1,
              borderColor: selected ? lamp : c.border,
              borderLeftWidth: 3,
              borderLeftColor: lamp,
              backgroundColor: selected ? c.surface2 : c.surface1,
              marginRight: 6,
              marginBottom: 6,
              opacity: pressed ? 0.72 : 1,
            })}
          >
            <Text
              numberOfLines={1}
              style={{
                color: selected ? c.foreground : c.foregroundMuted,
                fontSize: 12,
                fontWeight: selected ? "700" : "600",
                fontVariant: ["tabular-nums"],
              }}
            >
              {proj.label}
              {countText ? (
                <Text style={{ color: proj.waitingCount > 0 ? lamp : c.foregroundMuted }}>
                  {" · "}
                  {countText}
                </Text>
              ) : null}
            </Text>
          </Pressable>
        );
      })}
    </View>
  );
}

type OrderUpScreenProps = PluginScreenProps & {
  openPluginScreen?: PluginClientContext["openScreen"];
};

export function OrderUpScreen(props:OrderUpScreenProps) {
  return <OrderUpBoardView key={props.host.id} {...props}/>;
}

function OrderUpBoardView(props:OrderUpScreenProps) {
  const {theme, layout, host, navigation} = props;
  const c = theme.colors;
  const boardRpc = useRpc(orderUpBoard);
  const kitchen = useRpc(kitchenRpc);
  const catchupStateRpc = useRpc(orderUpCatchupState);
  const catchupCheckRpc = useRpc(orderUpCatchupCheck);
  const catchupUncheckRpc = useRpc(orderUpCatchupUncheck);
  const cache = useQueryClient();
  const boardKey = ["order-up.board", host.id];
  const [tab, setTab] = useState<OrderUpTab>(() => parseOrderUpTab(props.params?.tab) ?? DEFAULT_ORDER_UP_TAB);
  const [nowLayout, setNowLayout] = useState<CatchupLayout>(() =>
    props.params?.layout === "list" ? "list" : "board",
  );
  const [taskOverlay, setTaskOverlay] = useState<{mode:"new"}|{mode:"issue"; issueId:number}|null>(null);
  const [opened, setOpened] = useState<Workstream|null>(null);
  const [section,setSection] = useState<Section>("now");
  const [selectedProject, setSelectedProject] = useState<string|null>(null);
  const [healthProject, setHealthProject] = useState<string|null>(null);
  const [notice, setNotice] = useState("");

  useEffect(() => {
    const requested = parseOrderUpTab(props.params?.tab);
    if (requested) {
      setTab(requested);
      if (requested === "Now") {
        setSection("now");
        setSelectedProject(null);
      }
      setTaskOverlay(null);
      setOpened(null);
    }
  }, [props.params?.tab, props.params?.navSeq]);

  const lastGateShape = useRef<string | null>(null);
  const builder = useBuilderLive(host.id, (next: BuilderSummary) => {
    const gateShape = `${next.running}:${next.waiting}:${next.staleGates.length}:${next.recentGates[0]?.title ?? ""}`;
    if (lastGateShape.current !== null && lastGateShape.current !== gateShape) {
      void cache.invalidateQueries({queryKey:boardKey});
      void cache.invalidateQueries({queryKey:["order-up.land-queue", host.id]});
    }
    lastGateShape.current = gateShape;
  });

  const shown = useQuery({queryKey:boardKey, queryFn:() => boardRpc({}), refetchInterval:15000});

  // Live Paseo entities on this host via memoized groupBy projections.
  const projectGroups = useProjects({hosts:[host.id], groupBy:encodeProjectGroup});
  const workspaceGroups = useWorkspaces({
    hosts:[host.id],
    where:ws => !ws.background && !ws.archivingAt,
    groupBy:encodeWorkspaceGroup,
  });
  const agentGroups = useAgents({
    hosts:[host.id],
    where:agent => !agent.background && agent.status !== "closed",
    groupBy:encodeAgentGroup,
  });

  const gitQueue = useQuery({
    queryKey:["order-up.git-queue", host.id],
    queryFn:() => kitchen({action:"queue_status"}),
    refetchInterval:15000,
    retry:false,
  });
  const approvalLocks = useRef(new Set<string>());
  const [approvingRunIds, setApprovingRunIds] = useState<ReadonlySet<string>>(new Set());
  const approve = useMutation({
    mutationFn:(entry:{run_id:string; head:string}) => kitchen({action:"enqueue", ...entry}),
    onSuccess:() => {
      setNotice("Queued for verification in The Pass.");
    },
    onError:() => setNotice("Could not confirm approval. Check the queue before trying again."),
    onSettled:async (_data, _error, entry) => {
      try {
        await gitQueue.refetch();
      } finally {
        approvalLocks.current.delete(entry.run_id);
        setApprovingRunIds(new Set(approvalLocks.current));
      }
    },
  });
  const approveHead = (runId:string, head:string) => {
    if (approvalLocks.current.has(runId)) return;
    // The phone may still display the deferred model from the previous queue read.
    const eligible = gitQueue.data?.git_queue?.some(row => row.run_id === runId &&
      row.source_head === head && row.state !== "cancelled" && row.state !== "merged" && needsApproval(row));
    if (!eligible || gitQueue.isError) {
      setNotice("This approval changed. Review the latest queue before trying again.");
      return;
    }
    approvalLocks.current.add(runId);
    setApprovingRunIds(new Set(approvalLocks.current));
    approve.mutate({run_id:runId, head});
  };
  const retry = useMutation({
    mutationFn:(runId:string) => kitchen({action:"retry", run_id:runId}),
    onSuccess:() => {
      setNotice("Queued again.");
      void cache.invalidateQueries({queryKey:boardKey});
    },
    onError:(error:Error) => setNotice(cleanRpcError(error.message)),
  });
  const dismissEscalation = useMutation({
    mutationFn:(fingerprint:string) =>
      kitchen({action:"builder_watcher", operation:"dismiss_escalation", fingerprint}),
    onSuccess:() => {
      setNotice("Escalation dismissed.");
      void cache.invalidateQueries({queryKey:boardKey});
    },
    onError:(error:Error) => setNotice(cleanRpcError(error.message)),
  });

  const openAgent = navigation ? (agentId:string) => navigation.openAgent({agentId, serverId:host.id}) : undefined;
  const openTask = (issueId:number) => {setOpened(null); setTaskOverlay({mode:"issue", issueId});};
  const openBuilderTab = () => {setOpened(null); setTaskOverlay(null); setTab("Builder");};
  const openEvalsTab = () => {setOpened(null); setTaskOverlay(null); setTab("Evals");};
  const openProvidersTab = () => {setOpened(null); setTaskOverlay(null); setTab("Providers");};
  const openHealthTab = (project?:string) => {
    setOpened(null);
    setTaskOverlay(null);
    setHealthProject(project ?? null);
    setTab("Health");
  };

  const projects = useMemo(() => decodeProjects(projectGroups), [projectGroups]);
  const workspaces = useMemo(() => decodeWorkspaces(workspaceGroups), [workspaceGroups]);
  const agents = useMemo(() => decodeAgents(agentGroups), [agentGroups]);
  const liveAgentIds = useMemo(() => new Set(agents.map(a => a.id)), [agents]);

  const boardData = shown.data;
  const settings = useSettings(focusSettings);
  const saving = useRef(false);
  const [pendingChoices, setPendingChoices] = useState<PendingChoice[]>([]);
  const pendingChoiceId = useRef(0);
  const pendingResolvers = useRef<Map<number, () => void>>(new Map());
  const flushingChoices = useRef(false);
  useEffect(() => () => {
    for (const resolve of pendingResolvers.current.values()) resolve();
    pendingResolvers.current.clear();
  }, []);
  // Bucket wall clock to 10s so clicking project filter chips hits the memoized model.
  const nowMs = Math.floor(Date.now() / 10000) * 10000;
  const hostInfo = useHostInfo(host.id);
  const fleetEnabled = hostInfo.data?.fleetEnabled === true;
  const visibleTabs = visibleOrderUpTabs(fleetEnabled);
  const activeTab: OrderUpTab = !fleetEnabled && tab === "Fleet" ? DEFAULT_ORDER_UP_TAB : tab;

  const backfillAgentIds = useMemo(() => selectReceiptBackfillAgentIds(agents, nowMs), [agents, nowMs]);
  const backfillAgentIdsRef = useRef<string[]>(backfillAgentIds);
  backfillAgentIdsRef.current = backfillAgentIds;
  const catchupRpcsRef = useRef({
    fetchState: catchupStateRpc,
    check: catchupCheckRpc,
    uncheck: catchupUncheckRpc,
  });
  catchupRpcsRef.current = {
    fetchState: catchupStateRpc,
    check: catchupCheckRpc,
    uncheck: catchupUncheckRpc,
  };
  // Keep one isolated catch-up coordinator per host so overlapping cards serialize per key,
  // independent successes survive another card's error, and stale polls never clobber updates.
  const catchupStore = useMemo(
    () =>
      createCatchupStore({
        fetchState: () => cache.fetchQuery({
          queryKey:["order-up.catchup.state",host.id],
          queryFn:() => catchupRpcsRef.current.fetchState({agentIds:backfillAgentIdsRef.current}),
          retry:false,
        }),
        checkRpc: (input) => catchupRpcsRef.current.check(input),
        uncheckRpc: (input) => catchupRpcsRef.current.uncheck(input),
        formatError: formatCatchupError,
        onMutationError: (message) => setNotice(message),
      }),
    [host.id],
  );
  useEffect(() => {
    catchupStore.activate();
    return () => catchupStore.dispose();
  }, [catchupStore]);
  const catchupSnap = useSyncExternalStore(
    catchupStore.subscribe,
    catchupStore.getSnapshot,
    catchupStore.getSnapshot,
  );
  useEffect(() => {
    void catchupStore.refresh();
    const timer = setInterval(() => {
      void catchupStore.refresh();
    }, 15_000);
    return () => clearInterval(timer);
  }, [catchupStore]);
  const model = useMemo(() => buildAndonBoard({
    projects,
    workspaces,
    agents,
    board:boardData,
    gitQueue:gitQueue.data?.git_queue,
    builder:builder.data,
    nowMs,
  }), [projects, workspaces, agents, boardData, builder.data, gitQueue.data, nowMs]);

  const rows = useMemo(() => everyRow<Workstream>(boardData), [boardData]);
  const openHistoryByRun = (runId:string) => {
    const row = rows.find(item => (item.runId === runId || item.laneRuns.includes(runId)) && item.issueRef);
    if (row) setOpened(row);
    else setNotice("Task history is unavailable. Refresh the board and try again.");
  };

  const committedPrefs = settings.status === "ready" ? settings.values : null;
  const effectivePrefs = useMemo(
    () => applyPendingChoices(committedPrefs ?? {entries:[]}, host.id, catchupSnap.state, pendingChoices),
    [committedPrefs, host.id, catchupSnap.state, pendingChoices],
  );
  const {marks:viewerMarks,state:viewerCatchup} = useMemo(() => viewerState(
    effectivePrefs, host.id, catchupSnap.state,
  ), [effectivePrefs, host.id, catchupSnap.state]);

  // Single source of truth for Now header badges, project filter strip, and Board | List views.
  const unfilteredCatchupModel = useMemo(() => buildCatchupBoard({
    andon: model,
    agents,
    workspaces,
    board: boardData,
    builder: builder.data,
    gitQueue: (gitQueue.data?.git_queue ?? null) as readonly GitQueueEntry[] | null,
    catchupState: viewerCatchup,
    nowMs,
    projectFilter: null,
  }), [model, agents, workspaces, boardData, builder.data, gitQueue.data, viewerCatchup, nowMs]);

  const {board: stale, queue} = attentionSources(shown,gitQueue,nowMs);
  const builderError = builder.isError || builder.data?.reachable === false;
  const viewerError = !!catchupSnap.loadError || !catchupSnap.hasLoaded || settings.status !== "ready";
  const errors = useMemo(() => ({
    board: stale,
    builder: builderError,
    queue,
    viewer: viewerError,
  }), [stale, builderError, queue, viewerError]);
  const warnings = [
    errors.builder && "Builder unavailable · escalation changes paused",
    errors.queue && "Git queue unavailable · approvals paused",
    settings.status !== "ready" && "Device settings unavailable · viewer changes paused",
  ].filter(Boolean).join(" · ");

  const [confirmReset,setConfirmReset] = useState(false);
  const resetPreferences = async () => {
    if (settings.status !== "invalid" || settings.saving) return;
    if (!confirmReset) { setConfirmReset(true); return; }
    setConfirmReset(false);
    if (!await settings.reset()) setNotice("Could not reset viewer settings. Try again.");
    await settings.reload();
  };
  const complete = !errors.board && !errors.builder && !errors.queue && !errors.viewer &&
    !shown.isFetching && !gitQueue.isFetching && !catchupSnap.loading && !!gitQueue.data?.git_queue &&
    builder.data?.reachable === true && boardData?.needsYouCount === boardData?.needsYou.length;
  useEffect(() => {
    if (!complete || settings.status !== "ready" || saving.current || settings.saving ||
        flushingChoices.current || pendingChoices.length > 0) return;
    const keys = new Set(unfilteredCatchupModel.cards.map(card=>card.key));
    // Keep entries for temporarily covered threads and workstreams.
    for (const agent of agents) keys.add("agent:"+agent.id);
    for (const row of rows) keys.add("workstream:"+(row.issueRef ?? row.runId));
    const next = pruneChoices(settings.values,host.id,keys,Date.parse(boardData?.observed ?? ""),complete);
    if (next === settings.values) return;
    saving.current = true;
    void settings.save(next,settings.revision).then(ok=>{ if (!ok) void settings.reload(); })
      .finally(()=>{saving.current=false;});
  },[complete,boardData?.observed,host.id,settings.status==="ready" ? settings.revision : null,settings.saving,pendingChoices.length]);

  useEffect(() => {
    if (pendingChoices.length === 0 || settings.status !== "ready" || settings.saving ||
        flushingChoices.current || saving.current || !catchupSnap.state) return;
    const batch = pendingChoices;
    const batchIds = new Set(batch.map(item => item.id));
    const next = applyPendingChoices(settings.values, host.id, catchupSnap.state, batch);
    const finishBatch = () => {
      setPendingChoices(prev => prev.filter(item => !batchIds.has(item.id)));
      for (const id of batchIds) {
        pendingResolvers.current.get(id)?.();
        pendingResolvers.current.delete(id);
      }
    };
    if (next === settings.values) {
      finishBatch();
      return;
    }
    flushingChoices.current = true;
    saving.current = true;
    void settings.save(next, settings.revision).then(async ok => {
      finishBatch();
      if (!ok) {
        setNotice("Could not save this viewer change. Refresh and try again.");
        await settings.reload();
      }
    }).finally(() => {
      flushingChoices.current = false;
      saving.current = false;
    });
  }, [pendingChoices, settings.status, settings.status === "ready" ? settings.revision : null, settings.saving, host.id, catchupSnap.state]);

  const focus = useMemo(
    () => focusBoard(unfilteredCatchupModel, viewerMarks, section),
    [unfilteredCatchupModel, viewerMarks, section],
  );
  const projectSummaries = useMemo(
    () => focusProjects(focus.model, section),
    [focus.model, section],
  );
  const activeFilter = selectedProject && projectSummaries.some(p=>p.key===selectedProject) ? selectedProject : null;
  const catchupModel = useMemo(
    () => filterCatchupBoardModel(focus.model, activeFilter),
    [focus.model, activeFilter],
  );
  const deferredCatchupModel = useDeferredValue(catchupModel);
  const saveChoice = (card:CatchupCard, choice:Choice): Promise<void> => {
    if (settings.status !== "ready" || !catchupSnap.state || !viewerWritable(errors,card)) {
      return Promise.resolve();
    }
    const at = Date.now();
    const preview = applyChoice(effectivePrefs, host.id, catchupSnap.state, card, choice, at);
    if (preview === effectivePrefs) return Promise.resolve();
    const id = ++pendingChoiceId.current;
    return new Promise<void>(resolve => {
      pendingResolvers.current.set(id, resolve);
      setPendingChoices(prev => [...prev, {id, card, choice, at}]);
    });
  };
  const checkingKeys = useMemo(() => {
    if (pendingChoices.length === 0) return catchupSnap.busyKeys;
    const next = new Set(catchupSnap.busyKeys);
    for (const item of pendingChoices) next.add(item.card.key);
    return next;
  }, [catchupSnap.busyKeys, pendingChoices]);
  // A delayed navigation must still refer to the same committed card on the same host.
  const snapshot = {host:host.id,cards:unfilteredCatchupModel.cards,errors,marks:viewerMarks,saveChoice};
  const committed = useRef(snapshot);
  useLayoutEffect(() => { committed.current = snapshot; });
  const openUrl = (url:string) => { void openExternalUrl(url).catch(() => {}); };
  const openCard = openAgent ? (agentId:string,card:CatchupCard) =>
    openViewerCard(catchupStore,agentId,card,openAgent,()=>committed.current) : undefined;
  const handlersRef = useRef({
    openCard,
    saveChoice,
    openTask,
    openHistoryByRun,
    openUrl,
    retry: (runId:string) => retry.mutate(runId),
    approve: approveHead,
    dismissEscalation: (fp:string) => dismissEscalation.mutate(fp),
    openBuilderTab,
    openHealthTab,
    retryCatchup: () => {
      void catchupStore.refresh();
      void shown.refetch();
      void settings.reload();
    },
  });
  useLayoutEffect(() => {
    handlersRef.current = {
      openCard,
      saveChoice,
      openTask,
      openHistoryByRun,
      openUrl,
      retry: (runId:string) => retry.mutate(runId),
      approve: approveHead,
      dismissEscalation: (fp:string) => dismissEscalation.mutate(fp),
      openBuilderTab,
      openHealthTab,
      retryCatchup: () => {
        void catchupStore.refresh();
        void shown.refetch();
        void settings.reload();
      },
    };
  });
  const hasOpenAgent = Boolean(openAgent);
  const retryingRunId = retry.isPending ? (retry.variables ?? null) : null;
  const dismissingFingerprint = dismissEscalation.isPending ? (dismissEscalation.variables ?? null) : null;
  const boardCallbacks = useMemo(() => sourceActions({
    section,
    onOpenAgent: hasOpenAgent ? (agentId, card) => handlersRef.current.openCard?.(agentId, card) : undefined,
    onCheck: card => { void handlersRef.current.saveChoice(card, "acknowledge"); },
    onSnooze: card => { void handlersRef.current.saveChoice(card, "snooze"); },
    onUncheck: card => { void handlersRef.current.saveChoice(card, "reopen"); },
    onRetryCatchup: () => handlersRef.current.retryCatchup(),
    onOpenTask: issueId => handlersRef.current.openTask(issueId),
    onOpenHistory: runId => handlersRef.current.openHistoryByRun(runId),
    onOpenUrl: url => handlersRef.current.openUrl(url),
    onRetry: runId => handlersRef.current.retry(runId),
    onApprovePass: (runId, head) => handlersRef.current.approve(runId, head),
    onDismissEscalation: fp => handlersRef.current.dismissEscalation(fp),
    onOpenBuilder: () => handlersRef.current.openBuilderTab(),
    onOpenHealth: project => handlersRef.current.openHealthTab(project),
    checkingKeys,
    retryingRunId,
    approvingRunIds,
    dismissingFingerprint,
  }, errors), [section, hasOpenAgent, checkingKeys, retryingRunId, approvingRunIds, dismissingFingerprint, errors]);
  const hostDisplay = resolveHostDisplayAlias({
    configuredAlias:hostInfo.data?.alias,
    hostLabel:host.label,
    serverId:host.id,
  });
  const builderUrl = builder.data?.url ?? hostInfo.data?.boardUrl ?? null;
  const webUrl = hostInfo.data?.webUrl ?? orderUpWebUrl(builderUrl);
  // Same words and numbers as the sidebar Builder row, on every tab — quiet when idle.
  const pulse = builderPulse(builder.data);
  const pulseLabel = pulse ? builderPulseLabel(pulse) : null;
  const showBuilderPulse = Boolean(pulse && pulseLabel && pulseLabel !== "idle");

  const pad = layout.compact ? 14 : 24;
  const serverLoading = shown.isLoading && !shown.data;
  const serverError = shown.isError;
  const serverErrorText = serverError
    ? cleanRpcError(shown.error, "Order Up server unreachable.")
    : null;
  const exclColor = exclusiveAccent(c);

  const header = <View style={{marginBottom:12, borderBottomWidth:1, borderBottomColor:c.border, paddingBottom:10}}>
    <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", justifyContent:"space-between"}}>
      <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", flexShrink:1, marginRight:10}}>
        <Text style={{color:c.foreground, fontSize:layout.compact ? 20 : 22, fontWeight:"800", marginRight:8}}>order up</Text>
        <Text style={{color:c.foregroundMuted, fontSize:13, marginRight:10}}>{hostDisplay}</Text>
        {serverError && <View style={{paddingHorizontal:7, paddingVertical:2, borderRadius:6,
            borderWidth:1, borderColor:c.statusDanger, marginRight:6, marginTop:2}}>
          <Text style={{color:c.statusDanger, fontSize:12, fontWeight:"700"}}>
            ! Server unreachable</Text>
        </View>}
        {showBuilderPulse && pulse && pulseLabel && <Pressable accessibilityRole="button"
            accessibilityLabel={"Open " + builderPulseA11y(pulse)}
            hitSlop={8}
            onPress={() => {
              setTab("Builder");
              setTaskOverlay(null);
              setOpened(null);
            }}
            style={({pressed}) => ({paddingHorizontal:9, minHeight:layout.compact ? 44 : 32, justifyContent:"center",
              borderRadius:6, borderWidth:1,
              borderColor:pulse.blocked
                ? c.statusWarning
                : pulse.exclusive && pulse.gating > 0
                  ? exclColor
                  : !taskOverlay && tab === "Builder"
                    ? c.accent
                    : c.border,
              marginTop:2,
              opacity:pressed ? 0.72 : 1})}>
          <Text
            style={{
              color:pulse.blocked
                ? c.statusWarning
                : pulse.exclusive && pulse.gating > 0
                  ? exclColor
                  : c.foreground,
              fontSize:12, fontWeight:"700", fontVariant:["tabular-nums"],
            }}>
            {pulseLabel}</Text>
        </Pressable>}
      </View>
      <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:layout.compact ? 4 : 0}}>
        <ActionButton
          label={taskOverlay?.mode === "new" ? "• + New task" : "+ New task"}
          tone={taskOverlay?.mode === "new" ? "active" : "primary"} c={c}
          a11y="Create a new order up task"
          press={() => {setOpened(null); setTaskOverlay(prev => prev?.mode === "new" ? null : {mode:"new"});}}/>
        {webUrl && <ActionButton label="Web ↗" tone="subtle" c={c}
          a11y="Open order up web dashboard" press={() => openUrl(webUrl)}/>}
      </View>
    </View>
    <View accessibilityRole="tablist" style={{flexDirection:"row", flexWrap:"wrap", marginTop:6}}>
      {visibleTabs.map(name => {
        const active = !taskOverlay && activeTab === name;
        const suffix = name === "Now" && !stale && !queue && focus.now.attention > 0 ? ` (${focus.now.attention})` : "";
        return <Pressable key={name} accessibilityRole="tab" accessibilityState={{selected:active}}
          onPress={() => {
            setTab(name);
            setTaskOverlay(null);
            setOpened(null);
          }}
          style={({pressed}) => ({minHeight:44, justifyContent:"center", paddingHorizontal:14, borderRadius:8,
            marginRight:8, marginTop:6,
            backgroundColor:active ? c.surface2 : "transparent",
            borderWidth:1, borderColor:active ? c.accent : c.border,
            opacity:pressed ? 0.72 : 1})}>
          <Text style={{color:active ? c.foreground : c.foregroundMuted,
            fontWeight:active ? "700" : "500", fontSize:14, fontVariant:["tabular-nums"]}}>
            {(active ? "• " : "") + name + suffix}</Text>
        </Pressable>;
      })}
    </View>
  </View>;

  const observedLabel = formatObservedTime(shown.data?.observed);

  const wideBoard = !taskOverlay && !opened && activeTab === "Now" && nowLayout === "board" && !layout.compact;

  return <ScrollView style={{flex:1, backgroundColor:c.surface0}}
      contentContainerStyle={{padding:pad, paddingBottom:56}}>
    <View style={{width:"100%", maxWidth:wideBoard ? 1360 : 1050, alignSelf:"center"}}>
      {header}
      {!taskOverlay && !!notice && <View style={{backgroundColor:c.surface1, borderRadius:8, padding:10, marginBottom:12,
          borderWidth:1, borderColor:c.statusWarning, borderLeftWidth:4, borderLeftColor:c.statusWarning,
          flexDirection:"row", flexWrap:"wrap", alignItems:"center", justifyContent:"space-between"}}>
        <Text accessibilityRole="alert" style={{color:c.foreground, fontSize:13, flex:1, marginRight:8}}>{notice}</Text>
        <ActionButton label="Dismiss" tone="subtle" c={c} press={() => setNotice("")}/>
      </View>}
      {!taskOverlay && shown.error && <View style={{backgroundColor:c.surface1, borderRadius:10, padding:14, marginBottom:14,
          borderWidth:1, borderColor:c.statusDanger, borderLeftWidth:4, borderLeftColor:c.statusDanger}}>
        <Text accessibilityRole="alert" style={{color:c.foreground, fontSize:15, fontWeight:"700"}}>
          Connect this host to order-up-server</Text>
        <Text style={{color:c.foregroundMuted, fontSize:13, marginTop:4}}>
          {serverErrorText}
        </Text>
        <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:6}}>
          1. Start order-up-server on this host and confirm GET /ready succeeds.{"\n"}
          2. Point the Paseo daemon at ORDER_UP_SERVER_API=http://127.0.0.1:8741 (default) and retry.
        </Text>
        <View style={{flexDirection:"row", flexWrap:"wrap", marginTop:4}}>
          <ActionButton label="Reconnect" tone="primary" c={c} press={() => {void shown.refetch();}}/>
        </View>
      </View>}

      {taskOverlay && <InboxScreen
        key={taskOverlay.mode === "issue" ? `issue:${taskOverlay.issueId}` : taskOverlay.mode}
        {...props}
        embedded
        backLabel={`‹ Back to ${tab}`}
        onBack={() => setTaskOverlay(null)}
        only={taskOverlay.mode === "new"
          ? ["New task", "Tasks"]
          : ["Tasks", "New task"]}
        openIssue={taskOverlay.mode === "issue" ? taskOverlay.issueId : null}/>}

      {!taskOverlay && opened && <Detail hostId={host.id} row={opened} c={c} back={() => setOpened(null)}
        openAgent={openAgent} openTask={openTask}/>}

      {!taskOverlay && !opened && activeTab === "Builder" && <BuilderLanes
        hostId={host.id}
        builder={builder.data}
        isLoading={builder.isLoading}
        liveStream={builder.liveStream}
        compact={layout.compact}
        liveAgentIds={liveAgentIds}
        openAgent={openAgent}
        openHealth={openHealthTab}
        openUrl={openUrl}
        openWeb={builderUrl ? () => openUrl(builderUrl) : undefined}
        onRefresh={() => {
          void builder.refetch();
          void cache.invalidateQueries({queryKey:["order-up.land-queue", host.id]});
          void cache.invalidateQueries({queryKey:["order-up.runs", host.id]});
        }}
        c={c}/>}

      {!taskOverlay && !opened && activeTab === "Evals" && <EvalsView
        hostId={host.id}
        compact={layout.compact}
        openProviders={openProvidersTab}
        openWebEvals={webUrl ? () => openUrl(`${webUrl}evals`) : undefined}
        c={c}/>}

      {!taskOverlay && !opened && activeTab === "Health" && <HealthView
        hostId={host.id}
        compact={layout.compact}
        projectFilter={healthProject}
        onClearProjectFilter={() => setHealthProject(null)}
        onSelectProjectFilter={setHealthProject}
        liveAgentIds={liveAgentIds}
        openAgent={openAgent}
        openUrl={openUrl}
        openEvals={openEvalsTab}
        openWebHealth={webUrl ? hours => openUrl(`${webUrl}health?hours=${hours}`) : undefined}
        c={c}/>}

      {!taskOverlay && !opened && activeTab === "Providers" && <ProvidersView
        hostId={host.id}
        compact={layout.compact}
        openAgent={openAgent}
        openEvals={openEvalsTab}
        openWebProviders={webUrl ? () => openUrl(`${webUrl}providers`) : undefined}
        c={c}/>}

      {!taskOverlay && !opened && fleetEnabled && activeTab === "Fleet" && <FleetView
        hostId={host.id}
        compact={layout.compact}
        openUrl={openUrl}
        c={c}/>}

      {!taskOverlay && !opened && activeTab === "Now" && <>
        <FocusStrip focus={focus} selected={section} select={id=>{setSection(id);setSelectedProject(null);}}
          synced={shown.dataUpdatedAt} stale={stale} queueUnavailable={queue} c={c}/>
        {!!warnings && <Text accessibilityRole="alert" style={{color:c.statusWarning,marginBottom:8}}>
          {warnings}
        </Text>}
        {settings.status==="invalid" && <Pressable accessibilityRole="button" disabled={settings.saving}
          style={{minHeight:44,justifyContent:"center"}} onPress={()=>void resetPreferences()}>
          <Text style={{color:c.statusWarning,fontWeight:"700"}}>{confirmReset
            ? "Confirm reset of Now choices for all hosts on this device"
            : "Reset invalid Now settings"}</Text>
        </Pressable>}
        {section === "now" && !activeFilter && <ExpediterStatusCard hostId={host.id} c={c}
          openHealth={webUrl ? () => openUrl(`${webUrl}health`) : undefined}/>}
        {section === "now" && !activeFilter && openAgent && hostInfo.data?.personalAssistant &&
          <PersonalAssistant key={host.id} hostId={host.id} c={c} openAgent={openAgent}/>}
        {section === "now" && !stale && <Expediter key={host.id}
          items={boardData?.needsYou ?? []} visible={catchupModel.byBucket.needs_you}
          c={c} openAgent={openAgent} openTask={openTask} openHistory={openHistoryByRun}
          refresh={() => {void shown.refetch();}}/>}
        <ProjectFilterStrip
          projects={projectSummaries}
          selectedKey={activeFilter}
          onSelect={setSelectedProject}
          c={c}
        />

        <CatchupBoard
          resetKey={`${section}:${props.params?.navSeq ?? ""}`}
          model={deferredCatchupModel}
          compact={layout.compact}
          layout={nowLayout}
          onLayoutChange={setNowLayout}
          loading={serverLoading}
          errorText={serverErrorText ?? (stale ? "Cached workstreams. Run changes are paused." : null)}
          catchupErrorText={catchupSnap.loadError}
          catchupHasLoaded={catchupSnap.hasLoaded}
          catchupLoading={catchupSnap.loading}
          c={c}
          callbacks={boardCallbacks}
        />
      </>}

      {(builder.liveStream || (!taskOverlay && activeTab === "Now" && Boolean(observedLabel))) && (
        <Text style={{color:c.foregroundMuted, fontSize:11.5, marginTop:12, fontVariant:["tabular-nums"]}}>
          {[
            builder.liveStream ? "● Builder SSE live" : null,
            !taskOverlay && activeTab === "Now" && observedLabel ? `Head Chef read ${observedLabel}` : null,
          ].filter(Boolean).join(" · ")}
        </Text>
      )}
    </View>
  </ScrollView>;
}
