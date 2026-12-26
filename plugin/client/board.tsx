import {useEffect, useMemo, useRef, useState} from "react";
import {Pressable, ScrollView, Text, View} from "react-native";
import {openExternalUrl, useAgents, useProjects, useRpc, useWorkspaces,
  type PluginClientContext, type PluginScreenProps} from "@getpaseo/plugin/client";
import {useMutation, useQuery, useQueryClient} from "@tanstack/react-query";
import {orderUpBoard, orderUpWorkstream, type Attempt, type Workstream} from "../shared/workstreams";
import {builderPulse, builderPulseA11y, builderPulseLabel, orderUpWebUrl,
  type BuilderSummary} from "../shared/builder-board";
import {resolveHostDisplayAlias} from "../shared/host";
import {kitchenRpc} from "../shared/contracts";
import {
  hasBlockingBlock,
  orderUpCatchupCheck,
  orderUpCatchupState,
  orderUpCatchupUncheck,
  type CatchupCard,
  type CatchupLayout,
  type CatchupState,
} from "../shared/catchup";
import {actionLabel, everyRow, marks, runStageLabel, signal, took} from "./board-view";
import {buildAndonBoard, decodeAgents, decodeProjects, decodeWorkspaces, encodeAgentGroup,
  encodeProjectGroup, encodeWorkspaceGroup, liveBoardData, signalSpec, type AndonSignal, type AndonTone,
  type AttentionCard, type InFlightRow, type ProjectTile} from "./andon-view";
import {BuilderLanes} from "./builder-lanes";
import {CatchupBoard} from "./catchup-board";
import {buildCatchupBoard, selectReceiptBackfillAgentIds, type GitQueueEntry} from "./catchup-view";
import {EvalsView} from "./evals-view";
import {FleetView} from "./fleet-view";
import {HealthView} from "./health-view";
import {InboxScreen} from "./inbox";
import {
  ChitDivider,
  HEAT_LAMP_TINT,
  PassButton,
  PassClocheMark,
  PassRailRule,
  PassTag,
  exclusiveAccent,
  passBrassText,
} from "./pass-ui";
import {DEFAULT_ORDER_UP_TAB, formatObservedTime, parseOrderUpTab, visibleOrderUpTabs, type OrderUpTab} from "./plugin-views";
import {ProvidersView} from "./providers-view";
import {useBuilderLive} from "./use-builder-live";
import {useHostInfo} from "./use-host-info";

function cleanRpcError(raw:string):string {
  return raw
    .replace(/^Request failed:\s*/i, "")
    .replace(/\s+requestType=\S+/g, "")
    .replace(/\s+code=\S+/g, "")
    .trim();
}

type Colors = PluginScreenProps["theme"]["colors"];

function toneColor(tone:AndonTone, c:Colors):string {
  switch (tone) {
    case "danger": return c.statusDanger;
    case "warning": return c.statusWarning;
    case "accent": return c.accent;
    case "success": return c.statusSuccess;
    default: return c.foregroundMuted;
  }
}

function lampColor(state:AndonSignal, c:Colors):string {
  return toneColor(signalSpec(state).tone, c);
}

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
    {attempt.steps.map((step, index) => <View key={step.stage + index}
        style={{flexDirection:"row", flexWrap:"wrap", marginTop:4}}>
      <Text style={{color:c.foregroundMuted, fontSize:12, minWidth:112, marginRight:10, fontVariant:["tabular-nums"]}}>
        {step.at ?? "not recorded"}</Text>
      <Text style={{color:c.foreground, fontSize:12, flexShrink:1}}>{runStageLabel(step.stage)}</Text>
    </View>)}
    {!!attempt.pr && <Text selectable style={{color:c.accent, marginTop:6}}>{attempt.pr}</Text>}
    {openAgent && attempt.agentIds.map((id, index) => <ActionButton key={id}
      label={attempt.agentIds.length === 1 ? "Open thread" : "Open thread " + (index + 1)}
      c={c} press={() => openAgent(id)}/>)}
  </View>;
}

function Detail({row, c, back, openAgent, openTask}:{row:Workstream;
    c:Colors; back:()=>void; openAgent?:(id:string)=>void; openTask?:(issueId:number)=>void}) {
  const ask = useRpc(orderUpWorkstream);
  const history = useQuery({queryKey:["order-up.workstream", row.issueRef],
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
    {history.error && <Text accessibilityRole="alert" style={{color:c.foreground, marginTop:10}}>
      {(history.error as Error).message}</Text>}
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

function CounterStrip({stopped, decision, moving, waiting, c}:{stopped:number; decision:number;
    moving:number; waiting:number; c:Colors}) {
  if (!stopped && !decision && !moving && !waiting) {
    return <Text style={{color:c.statusSuccess, fontSize:12, fontWeight:"600", marginTop:3}}>✓ Clear</Text>;
  }
  return <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:3}}>
    {stopped > 0 && <Text style={{color:c.statusDanger, fontSize:12, fontWeight:"700", marginRight:8}}>
      ■ {stopped}</Text>}
    {decision > 0 && <Text style={{color:c.statusWarning, fontSize:12, fontWeight:"700", marginRight:8}}>
      ! {decision}</Text>}
    {moving > 0 && <Text style={{color:c.accent, fontSize:12, fontWeight:"600", marginRight:8}}>
      ▶ {moving}</Text>}
    {waiting > 0 && <Text style={{color:c.foregroundMuted, fontSize:12, fontWeight:"600"}}>
      ▽ {waiting}</Text>}
  </View>;
}

function ProjectAndonTile({tile, selected, compact, c, onPress}:{tile:ProjectTile; selected:boolean;
    compact:boolean; c:Colors; onPress:()=>void}) {
  const lamp = lampColor(tile.signal, c);
  const a11yParts = [
    tile.label,
    tile.stoppedCount ? `${tile.stoppedCount} stopped` : "",
    tile.decisionCount ? `${tile.decisionCount} needs your call` : "",
    tile.movingCount ? `${tile.movingCount} moving` : "",
    tile.waitingCount ? `${tile.waitingCount} queued` : "",
    tile.signal === "idle" ? "all clear" : "",
  ].filter(Boolean);
  return <Pressable accessibilityRole="button" accessibilityState={{selected}}
    accessibilityLabel={a11yParts.join(", ")} onPress={onPress}
    style={({pressed}) => ({minHeight:54, minWidth:compact ? 104 : 132, maxWidth:compact ? 180 : 220,
      paddingHorizontal:11, paddingVertical:8, borderRadius:10, marginRight:8, marginBottom:8,
      backgroundColor:selected ? c.surface2 : c.surface1,
      borderWidth:1, borderColor:selected ? lamp : c.border,
      borderLeftWidth:4, borderLeftColor:lamp, justifyContent:"center",
      opacity:pressed ? 0.72 : 1})}>
    <Text numberOfLines={1} style={{color:c.foreground, fontSize:14, fontWeight:"700"}}>{tile.label}</Text>
    <CounterStrip stopped={tile.stoppedCount} decision={tile.decisionCount}
      moving={tile.movingCount} waiting={tile.waitingCount} c={c}/>
  </Pressable>;
}

function AndonProjectStrip({activeProjects, clearProjects, totals, selectedKey, onSelect, compact, c}:{
    activeProjects:readonly ProjectTile[];
    clearProjects:readonly ProjectTile[];
    totals:{stopped:number; decision:number; moving:number; waiting:number; signal:AndonSignal};
    selectedKey:string|null;
    onSelect:(key:string|null)=>void;
    compact:boolean;
    c:Colors}) {
  const hasAny = activeProjects.length > 0 || clearProjects.length > 0;
  if (!hasAny) return null;
  const tiles = activeProjects.length > 0 ? activeProjects : clearProjects;
  const showQuietRow = activeProjects.length > 0 && clearProjects.length > 0;
  const allLamp = lampColor(totals.signal, c);

  return <View style={{marginBottom:18}}>
    <View style={{flexDirection:"row", justifyContent:"space-between", alignItems:"center", marginBottom:8}}>
      <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.8}}>
        <Text style={{color:passBrassText(c)}}>EXPEDITE</Text> · PROJECTS</Text>
      {selectedKey !== null
        ? <Pressable accessibilityRole="button" onPress={() => onSelect(null)}
            style={({pressed}) => ({minHeight:44, justifyContent:"center", paddingHorizontal:8, opacity:pressed ? 0.65 : 1})}>
            <Text style={{color:c.accent, fontSize:12, fontWeight:"600"}}>Show all</Text>
          </Pressable>
        : <Text style={{color:c.foregroundMuted, fontSize:12}}>Tap a project to focus</Text>}
    </View>
    <View style={{flexDirection:"row", flexWrap:"wrap"}}>
      {tiles.length >= 2 && <Pressable accessibilityRole="button" accessibilityState={{selected:selectedKey === null}}
        accessibilityLabel="All projects" onPress={() => onSelect(null)}
        style={({pressed}) => ({minHeight:54, minWidth:compact ? 96 : 118, paddingHorizontal:11, paddingVertical:8,
          borderRadius:10, marginRight:8, marginBottom:8,
          backgroundColor:selectedKey === null ? c.surface2 : c.surface1,
          borderWidth:1, borderColor:selectedKey === null ? allLamp : c.border,
          borderLeftWidth:4, borderLeftColor:allLamp, justifyContent:"center",
          opacity:pressed ? 0.72 : 1})}>
        <Text style={{color:c.foreground, fontSize:14, fontWeight:"700"}}>All</Text>
        <CounterStrip stopped={totals.stopped} decision={totals.decision}
          moving={totals.moving} waiting={totals.waiting} c={c}/>
      </Pressable>}
      {tiles.map(tile => <ProjectAndonTile key={tile.key} tile={tile} compact={compact} c={c}
        selected={selectedKey === tile.key}
        onPress={() => onSelect(selectedKey === tile.key ? null : tile.key)}/>)}
    </View>
    {showQuietRow && <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:2}}>
      <Text style={{color:c.foregroundMuted, fontSize:12, marginRight:6}}>All clear:</Text>
      {clearProjects.map(tile => {
        const selected = selectedKey === tile.key;
        return <Pressable key={tile.key} accessibilityRole="button" accessibilityState={{selected}}
          accessibilityLabel={tile.label + ", all clear"}
          onPress={() => onSelect(selected ? null : tile.key)}
          style={({pressed}) => ({minHeight:44, justifyContent:"center", paddingHorizontal:10, paddingVertical:4,
            borderRadius:8, marginRight:6, marginTop:4,
            backgroundColor:selected ? c.surface2 : "transparent",
            borderWidth:1, borderColor:selected ? c.statusSuccess : c.border,
            opacity:pressed ? 0.72 : 1})}>
          <Text style={{color:selected ? c.foreground : c.foregroundMuted, fontSize:12}}>
            ✓ {tile.label}</Text>
        </Pressable>;
      })}
    </View>}
  </View>;
}

function AttentionCardView({card, c, openAgent, openTask, openHistory, openBuilder, openHealth, openOps, retry, retryingRunId, dismissEscalation, dismissingFingerprint}:{
    card:AttentionCard;
    c:Colors;
    openAgent?:(id:string)=>void;
    openTask:(issueId:number)=>void;
    openHistory:(runId:string)=>void;
    openBuilder:()=>void;
    openHealth:(project?:string)=>void;
    openOps:()=>void;
    retry:(runId:string)=>void;
    retryingRunId:string|null;
    dismissEscalation:(fingerprint:string)=>void;
    dismissingFingerprint:string|null}) {
  const spec = signalSpec(card.signal);
  const lamp = toneColor(spec.tone, c);
  const canOpenAgent = Boolean(card.agentId && openAgent);
  const isStaleBuilderFallback = !canOpenAgent && card.kind === "stale_gate";
  const isWitnessHealthFallback = !canOpenAgent && card.kind === "witness";
  const primaryPress = canOpenAgent
    ? () => openAgent!(card.agentId!)
    : isStaleBuilderFallback
      ? openBuilder
      : isWitnessHealthFallback
        ? () => openHealth(card.healthProject ?? undefined)
        : card.kind === "run" && card.issueId != null
          ? () => openTask(card.issueId!)
          : card.hasHistory && card.runId
            ? () => openHistory(card.runId!)
            : card.watcherFingerprint
              ? openOps
              : undefined;

  const hasRunControls = card.kind === "run" && Boolean(
    (card.action === "retry" && card.runId) ||
    (card.action && card.action !== "retry" && card.issueId != null) ||
    (card.hasHistory && card.runId) ||
    card.watcherFingerprint,
  );
  const hasWitnessHealthAction = card.kind === "witness" && canOpenAgent;

  const isDecision = card.signal === "decision";
  const confColor = card.confidence ? toneColor(card.confidence.tone, c) : null;
  return <View style={{backgroundColor:isDecision ? HEAT_LAMP_TINT : c.surface1, borderRadius:10, padding:12, marginBottom:10,
      borderWidth:1, borderColor:lamp, borderLeftWidth:4, borderLeftColor:lamp}}>
    <Pressable accessibilityRole={primaryPress ? "button" : undefined}
      disabled={!primaryPress} onPress={primaryPress}
      accessibilityLabel={`${card.badgeLabel}, ${card.projectLabel}, ${card.title}, ${card.reason}`}
      style={({pressed}) => ({minHeight:44, justifyContent:"center", opacity:primaryPress && pressed ? 0.72 : 1})}>
      <View style={{flexDirection:"row", alignItems:"center", justifyContent:"space-between"}}>
        <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", flex:1, marginRight:8}}>
          <View style={{paddingHorizontal:6, paddingVertical:2, borderRadius:5, marginRight:8,
              borderWidth:1, borderColor:lamp}}>
            <Text style={{color:lamp, fontSize:11, fontWeight:"700"}}>
              {spec.symbol} {card.badgeLabel}</Text>
          </View>
          {card.confidence && confColor && <View style={{paddingHorizontal:6, paddingVertical:2, borderRadius:5,
              marginRight:8, borderWidth:1, borderColor:confColor, backgroundColor:c.surface2}}>
            <Text style={{color:confColor, fontSize:11, fontWeight:"700"}}>
              {card.confidence.label}</Text>
          </View>}
          <Text style={{color:c.foreground, fontSize:13, fontWeight:"700"}}>{card.projectLabel}</Text>
          {!!card.context && <Text numberOfLines={1}
            style={{color:c.foregroundMuted, fontSize:12, marginLeft:6, flexShrink:1, maxWidth:"100%"}}>
            · {card.context}</Text>}
          {!!card.meta && <View style={{paddingHorizontal:6, paddingVertical:1, borderRadius:5,
              marginLeft:8, borderWidth:1, borderColor:c.border, backgroundColor:c.surface2}}>
            <Text numberOfLines={1} style={{color:c.foreground, fontSize:11, fontWeight:"600"}}>
              {card.meta}</Text>
          </View>}
        </View>
        {!!card.ageText && <Text style={{color:c.foregroundMuted, fontSize:12}}>{card.ageText}</Text>}
      </View>
      <ChitDivider marginVertical={6}/>
      <Text style={{color:c.foreground, fontSize:15, fontWeight:"600"}}>{card.title}</Text>
      {!!card.subtitle && <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>{card.subtitle}</Text>}
      <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", justifyContent:"space-between", marginTop:4}}>
        <Text style={{color:c.foregroundMuted, fontSize:13, flexShrink:1, marginRight:8}}>
          {card.reason}</Text>
        {canOpenAgent && <Text style={{color:lamp, fontSize:13, fontWeight:"600"}}>Open thread ›</Text>}
        {isStaleBuilderFallback && <Text style={{color:lamp, fontSize:13, fontWeight:"600"}}>Open Builder ↗</Text>}
        {isWitnessHealthFallback && <Text style={{color:lamp, fontSize:13, fontWeight:"600"}}>Inspect in Health ›</Text>}
      </View>
    </Pressable>
    {(hasRunControls || hasWitnessHealthAction) && <View style={{flexDirection:"row", flexWrap:"wrap", marginTop:4}}>
      {card.action === "retry" && card.runId &&
        <ActionButton
          label={retryingRunId === card.runId ? "Retrying…" : actionLabel(card.action)}
          disabled={retryingRunId !== null}
          tone={card.signal === "stopped" ? "danger" : "attention"} c={c}
          press={() => retry(card.runId!)}/>}
      {card.action && card.action !== "retry" && card.issueId != null &&
        <ActionButton label={actionLabel(card.action)} tone="attention" c={c}
          press={() => openTask(card.issueId!)}/>}
      {card.hasHistory && card.runId &&
        <ActionButton label="Attempt history" c={c} press={() => openHistory(card.runId!)}/>}
      {card.watcherFingerprint &&
        <ActionButton
          label={dismissingFingerprint === card.watcherFingerprint ? "Dismissing…" : "Dismiss"}
          disabled={dismissingFingerprint !== null}
          tone="subtle" c={c}
          press={() => dismissEscalation(card.watcherFingerprint!)}/>}
      {hasWitnessHealthAction &&
        <ActionButton label="Inspect in Health" tone="subtle" c={c}
          press={() => openHealth(card.healthProject ?? undefined)}/>}
    </View>}
  </View>;
}

function InFlightRowView({row, first, c, openAgent}:{row:InFlightRow; first:boolean; c:Colors;
    openAgent?:(id:string)=>void}) {
  const spec = signalSpec(row.signal);
  const symbolColor = toneColor(spec.tone, c);
  const witnessColor = row.witness ? toneColor(row.witness.tone, c) : null;
  const press = row.agentId && openAgent ? () => openAgent(row.agentId!) : undefined;
  return <Pressable accessibilityRole={press ? "button" : undefined} disabled={!press} onPress={press}
    accessibilityLabel={`${row.projectLabel}, ${row.title}, ${row.statusLabel}${row.ageText ? ", " + row.ageText : ""}${row.witness ? ", " + row.witness.label : ""}`}
    style={({pressed}) => ({flexDirection:"row", alignItems:"center", minHeight:44, paddingVertical:8,
      borderTopWidth:first ? 0 : 1, borderTopColor:c.surface2, opacity:press && pressed ? 0.72 : 1})}>
    <Text style={{color:symbolColor, fontSize:13, fontWeight:"700", width:18}}>{spec.symbol}</Text>
    <View style={{flex:1, marginRight:10}}>
      <Text numberOfLines={2} style={{color:c.foreground, fontSize:13}}>
        <Text style={{fontWeight:"700"}}>{row.projectLabel}</Text>
        <Text style={{color:c.foregroundMuted}}> · </Text>
        {row.title}
      </Text>
      {(!!row.context || !!row.detail) && <Text numberOfLines={1}
        style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>
        {[row.context, row.detail].filter(Boolean).join(" · ")}</Text>}
    </View>
    <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", justifyContent:"flex-end"}}>
      {!!row.providerLabel && <View style={{paddingHorizontal:6, paddingVertical:1, borderRadius:5,
          borderWidth:1, borderColor:c.border, backgroundColor:c.surface2, marginRight:8}}>
        <Text style={{color:c.foreground, fontSize:11, fontWeight:"600"}}>{row.providerLabel}</Text>
      </View>}
      {row.witness && witnessColor && <View style={{paddingHorizontal:6, paddingVertical:1, borderRadius:5,
          borderWidth:1, borderColor:witnessColor, backgroundColor:c.surface2, marginRight:8}}>
        <Text style={{color:witnessColor, fontSize:11, fontWeight:"700"}}>{row.witness.label}</Text>
      </View>}
      <Text style={{color:row.signal === "moving" ? c.accent : c.foregroundMuted, fontSize:12, fontWeight:"600"}}>
        {row.statusLabel}{row.ageText ? " · " + row.ageText : ""}</Text>
      {press && <Text style={{color:c.foregroundMuted, fontSize:14, marginLeft:6}}>›</Text>}
    </View>
  </Pressable>;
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
  const [selectedProject, setSelectedProject] = useState<string|null>(null);
  const [healthProject, setHealthProject] = useState<string|null>(null);
  const [notice, setNotice] = useState("");

  useEffect(() => {
    const requested = parseOrderUpTab(props.params?.tab);
    if (requested) {
      setTab(requested);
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
    enabled:tab === "Now",
    refetchInterval:15000,
    retry:false,
  });
  const approve = useMutation({
    mutationFn:(entry:{run_id:string; head:string}) => kitchen({action:"enqueue", ...entry}),
    onSuccess:() => {
      setNotice("Queued for verification in The Pass.");
      void gitQueue.refetch();
    },
    onError:(error:Error) => setNotice(cleanRpcError(error.message)),
  });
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
  const openOps = () => openHealthTab();

  const projects = useMemo(() => decodeProjects(projectGroups), [projectGroups]);
  const workspaces = useMemo(() => decodeWorkspaces(workspaceGroups), [workspaceGroups]);
  const agents = useMemo(() => decodeAgents(agentGroups), [agentGroups]);
  const liveAgentIds = useMemo(() => new Set(agents.map(a => a.id)), [agents]);

  const boardData = liveBoardData(shown);
  // Bucket wall clock to 10s so clicking project filter chips hits the memoized model.
  const nowMs = Math.floor(Date.now() / 10000) * 10000;
  const hostInfo = useHostInfo(host.id);
  const fleetEnabled = hostInfo.data?.fleetEnabled === true;
  const visibleTabs = visibleOrderUpTabs(fleetEnabled);
  const activeTab: OrderUpTab = !fleetEnabled && tab === "Fleet" ? DEFAULT_ORDER_UP_TAB : tab;

  const backfillAgentIds = useMemo(() => selectReceiptBackfillAgentIds(agents, nowMs), [agents, nowMs]);
  const backfillAgentIdsRef = useRef<string[]>(backfillAgentIds);
  backfillAgentIdsRef.current = backfillAgentIds;
  // Keep the query key stable per host so reordering agents by lastActivityAt never resets
  // cached checked/receipt state to undefined while a refetch is in flight.
  const catchupQueryKey = useMemo(() => ["order-up.catchup", host.id] as const, [host.id]);
  const catchupQuery = useQuery({
    queryKey: catchupQueryKey,
    queryFn: () => catchupStateRpc({ agentIds: backfillAgentIdsRef.current }),
    enabled: activeTab === "Now" && nowLayout === "board",
    refetchInterval: 15000,
    retry: false,
  });
  const checkCard = useMutation({
    mutationFn: (card: CatchupCard) =>
      catchupCheckRpc({ key: card.key, checkedAtMs: Math.max(card.activityMs, Date.now()) }),
    onMutate: async (card: CatchupCard) => {
      await cache.cancelQueries({ queryKey: catchupQueryKey });
      const previous = cache.getQueryData<CatchupState>(catchupQueryKey);
      const checkedAtMs = Math.max(card.activityMs, Date.now());
      cache.setQueryData<CatchupState>(catchupQueryKey, (prev) => ({
        checked: { ...(prev?.checked ?? {}), [card.key]: checkedAtMs },
        receipts: prev?.receipts ?? {},
        updatedAt: checkedAtMs,
      }));
      return { previous };
    },
    onSuccess: (result) => {
      cache.setQueryData<CatchupState>(catchupQueryKey, (prev) =>
        prev
          ? {
              ...prev,
              checked: { ...prev.checked, [result.key]: result.checkedAtMs },
            }
          : prev,
      );
    },
    onError: (error: Error, _card, context) => {
      if (context?.previous !== undefined) {
        cache.setQueryData(catchupQueryKey, context.previous);
      }
      setNotice(cleanRpcError(error.message));
      void cache.invalidateQueries({ queryKey: catchupQueryKey });
    },
  });
  const uncheckCard = useMutation({
    mutationFn: (card: CatchupCard) => catchupUncheckRpc({ key: card.key }),
    onMutate: async (card: CatchupCard) => {
      await cache.cancelQueries({ queryKey: catchupQueryKey });
      const previous = cache.getQueryData<CatchupState>(catchupQueryKey);
      cache.setQueryData<CatchupState>(catchupQueryKey, (prev) => {
        if (!prev) return prev;
        const checked = { ...prev.checked };
        delete checked[card.key];
        return { ...prev, checked, updatedAt: Date.now() };
      });
      return { previous };
    },
    onError: (error: Error, _card, context) => {
      if (context?.previous !== undefined) {
        cache.setQueryData(catchupQueryKey, context.previous);
      }
      setNotice(cleanRpcError(error.message));
      void cache.invalidateQueries({ queryKey: catchupQueryKey });
    },
  });
  const model = useMemo(() => buildAndonBoard({
    projects,
    workspaces,
    agents,
    board:boardData,
    builder:builder.data,
    nowMs,
  }), [projects, workspaces, agents, boardData, builder.data, nowMs]);

  const rows = everyRow<Workstream>(shown.data);
  const openHistoryByRun = (runId:string) => {
    const row = rows.find(item => (item.runId === runId || item.laneRuns.includes(runId)) && item.issueRef);
    if (row) setOpened(row);
  };

  // Clear project filter if that project no longer exists on this host.
  const activeFilter = selectedProject && model.projects.some(p => p.key === selectedProject)
    ? selectedProject : null;
  const activeProjectTile = activeFilter ? model.projects.find(p => p.key === activeFilter) ?? null : null;
  const visibleAttention = activeFilter
    ? model.attention.filter(card => card.projectKey === activeFilter)
    : model.attention;
  const visibleInFlight = activeFilter
    ? model.inFlight.filter(row => row.projectKey === activeFilter)
    : model.inFlight;
  const catchupModel = useMemo(() => buildCatchupBoard({
    andon: model,
    agents,
    workspaces,
    board: boardData,
    builder: builder.data,
    gitQueue: (gitQueue.data?.git_queue ?? null) as readonly GitQueueEntry[] | null,
    catchupState: catchupQuery.data ?? null,
    nowMs,
    projectFilter: activeFilter,
  }), [model, agents, workspaces, boardData, builder.data, gitQueue.data, catchupQuery.data, nowMs, activeFilter]);

  const hostDisplay = resolveHostDisplayAlias({
    configuredAlias:hostInfo.data?.alias,
    hostLabel:host.label,
    serverId:host.id,
  });
  const builderUrl = builder.data?.url ?? hostInfo.data?.boardUrl ?? null;
  const webUrl = hostInfo.data?.webUrl ?? orderUpWebUrl(builderUrl);
  // Same words and numbers as the sidebar Builder row, on every tab.
  const pulse = builderPulse(builder.data);
  const pulseLabel = pulse ? builderPulseLabel(pulse) : null;
  const openUrl = (url:string) => { void openExternalUrl(url).catch(() => {}); };

  const pad = layout.compact ? 14 : 24;
  const serverLoading = shown.isLoading && !shown.data;
  const serverError = Boolean(shown.error && !shown.data);
  const exclColor = exclusiveAccent(c);
  const brassText = passBrassText(c);

  const header = <View style={{marginBottom:14, borderBottomWidth:1, borderBottomColor:c.border, paddingBottom:10}}>
    <PassRailRule marginBottom={layout.compact ? 8 : 10}/>
    <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", justifyContent:"space-between"}}>
      <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", flexShrink:1, marginRight:10}}>
        <PassClocheMark/>
        <Text style={{color:c.foreground, fontSize:layout.compact ? 20 : 23, fontWeight:"800", marginRight:8}}>order up</Text>
        {!layout.compact && <View style={{marginRight:8, marginTop:2}}>
          <PassTag label="EXPEDITE PASS" c={c}/>
        </View>}
        <Text style={{color:c.foregroundMuted, fontSize:13, marginRight:10}}>{hostDisplay}</Text>
        {serverError && <View style={{paddingHorizontal:7, paddingVertical:2, borderRadius:6,
            borderWidth:1, borderColor:c.statusDanger, marginRight:6, marginTop:2}}>
          <Text style={{color:c.statusDanger, fontSize:12, fontWeight:"700"}}>
            ! Server unreachable</Text>
        </View>}
        {!serverError && !serverLoading && model.stoppedCount > 0 && <View style={{paddingHorizontal:7, paddingVertical:2, borderRadius:6,
            borderWidth:1, borderColor:c.statusDanger, marginRight:6, marginTop:2}}>
          <Text style={{color:c.statusDanger, fontSize:12, fontWeight:"700", fontVariant:["tabular-nums"]}}>
            ■ {model.stoppedCount} stopped</Text>
        </View>}
        {!serverError && !serverLoading && model.decisionCount > 0 && <View style={{paddingHorizontal:7, paddingVertical:2, borderRadius:6,
            borderWidth:1, borderColor:c.statusWarning, marginRight:6, marginTop:2}}>
          <Text style={{color:c.statusWarning, fontSize:12, fontWeight:"700", fontVariant:["tabular-nums"]}}>
            ! {model.decisionCount} at the pass</Text>
        </View>}
        {!serverError && !serverLoading && model.needsYouCount === 0 && <View style={{paddingHorizontal:7, paddingVertical:2, borderRadius:6,
            borderWidth:1, borderColor:c.statusSuccess, marginRight:6, marginTop:2}}>
          <Text style={{color:c.statusSuccess, fontSize:12, fontWeight:"700"}}>● Service nominal</Text>
        </View>}
        {!!pulse && !!pulseLabel && <Pressable accessibilityRole="button"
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
                  : pulseLabel === "idle"
                    ? c.foregroundMuted
                    : c.foreground,
              fontSize:12, fontWeight:"700", fontVariant:["tabular-nums"],
            }}>
            {pulseLabel === "idle" ? "Builder idle" : pulseLabel}</Text>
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
        const suffix = name === "Now" && !serverError && !serverLoading && model.needsYouCount > 0 ? ` (${model.needsYouCount})` : "";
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
          {cleanRpcError((shown.error as Error).message)}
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

      {!taskOverlay && opened && <Detail row={opened} c={c} back={() => setOpened(null)}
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
        <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", justifyContent:"space-between", marginBottom:8}}>
          <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.8}}>
            <Text style={{color:brassText}}>{nowLayout === "board" ? "CATCH UP" : "ANDON"}</Text>
            {nowLayout === "board" ? " · SWIM-LANE BOARD" : " · EXPEDITE LIST"}
          </Text>
          <View accessibilityRole="tablist" style={{flexDirection:"row", alignItems:"center"}}>
            {([["board", "Board"], ["list", "List"]] as const).map(([mode, label]) => {
              const selected = nowLayout === mode;
              return <Pressable key={mode} accessibilityRole="tab" accessibilityState={{selected}}
                accessibilityLabel={`${label} layout`}
                onPress={() => setNowLayout(mode)}
                style={({pressed}) => ({
                  minHeight:44, minWidth:44, justifyContent:"center", alignItems:"center",
                  paddingHorizontal:12, borderRadius:8, borderWidth:1, marginLeft:6,
                  borderColor:selected ? c.accent : c.border,
                  backgroundColor:selected ? c.surface2 : c.surface1,
                  opacity:pressed ? 0.72 : 1,
                })}>
                <Text accessible={false} style={{
                  color:selected ? c.foreground : c.foregroundMuted,
                  fontSize:12.5, fontWeight:selected ? "700" : "500",
                }}>{label}</Text>
              </Pressable>;
            })}
          </View>
        </View>

        <AndonProjectStrip
          activeProjects={model.activeProjects}
          clearProjects={model.clearProjects}
          totals={{
            stopped:model.stoppedCount,
            decision:model.decisionCount,
            moving:model.movingCount,
            waiting:model.waitingCount,
            signal:model.overallSignal,
          }}
          selectedKey={activeFilter}
          onSelect={setSelectedProject}
          compact={layout.compact}
          c={c}/>

        {nowLayout === "board" ? (
          <CatchupBoard
            model={catchupModel}
            compact={layout.compact}
            loading={serverLoading}
            errorText={serverError ? "Connect to order-up-server above to load kitchen workstreams." : null}
            c={c}
            callbacks={{
              onOpenAgent: openAgent
                ? (agentId, card) => {
                    if (card.canCheck && !hasBlockingBlock(card.blocks)) checkCard.mutate(card);
                    openAgent(agentId);
                  }
                : undefined,
              onOpenTask: openTask,
              onOpenHistory: openHistoryByRun,
              onOpenUrl: openUrl,
              onCheck: card => checkCard.mutate(card),
              onUncheck: card => uncheckCard.mutate(card),
              onRetry: runId => retry.mutate(runId),
              onApprovePass: (runId, head) => approve.mutate({run_id: runId, head}),
              onDismissEscalation: fp => dismissEscalation.mutate(fp),
              onOpenBuilder: openBuilderTab,
              onOpenHealth: openHealthTab,
              checkingKey: checkCard.isPending
                ? (checkCard.variables?.key ?? null)
                : uncheckCard.isPending
                  ? (uncheckCard.variables?.key ?? null)
                  : null,
              retryingRunId: retry.isPending ? (retry.variables ?? null) : null,
              approvingRunId: approve.isPending ? (approve.variables?.run_id ?? null) : null,
              dismissingFingerprint: dismissEscalation.isPending ? (dismissEscalation.variables ?? null) : null,
            }}
          />
        ) : <>

        {gitQueue.data?.git_queue?.filter(row => row.state !== "merged" && row.state !== "cancelled").map(row =>
          <View key={row.id ?? row.run_id} style={{padding:12, backgroundColor:c.surface1, borderRadius:8, marginBottom:8}}>
            <Text style={{color:c.foreground, fontWeight:"600"}}>
              The Pass {row.position ? "#" + row.position : ""} · {row.target} · {row.state}
            </Text>
            <Text style={{color:c.foregroundMuted}}>
              {row.source_ref} → {row.target_ref} · {row.source_head.slice(0,12)}
              {row.candidate ? " · Candidate " + row.candidate.slice(0,12) : ""}
            </Text>
            {!!row.message && <Text style={{color:c.foregroundMuted}}>{row.message}</Text>}
            {(row.can_approve || row.can_enqueue) && row.run_id && <View style={{marginTop:8}}>
              <PassButton
                label={approve.isPending ? "Submitting…" : row.can_approve ? "Approve this head" : "Queue this head"}
                accessibilityLabel={`${row.can_approve ? "Approve" : "Queue"} ${row.target} head ${row.source_head.slice(0, 12)}`}
                variant="primary"
                c={c}
                disabled={approve.isPending}
                busy={approve.isPending}
                onPress={() => approve.mutate({run_id:row.run_id!, head:row.source_head})}
              />
            </View>}
          </View>)}

        {/* Pull Queue: abnormalities & decisions first, 1 tap to act. */}
        <View style={{marginBottom:20}}>
          <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", justifyContent:"space-between",
              marginBottom:8}}>
            <View style={{flexDirection:"row", alignItems:"center"}}>
              <Text accessibilityRole="header"
                style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.8, marginRight:8}}>
                <Text style={{color:brassText}}>AT THE PASS</Text> · NEEDS YOU NOW</Text>
              {!serverLoading && !serverError && <Text style={{color:visibleAttention.length > 0
                  ? lampColor(visibleAttention.some(item => item.signal === "stopped") ? "stopped" : "decision", c)
                  : c.statusSuccess,
                fontSize:12, fontWeight:"700", fontVariant:["tabular-nums"]}}>
                {visibleAttention.length > 0 ? String(visibleAttention.length) : "✓ Clear"}</Text>}
              {activeProjectTile && <Text style={{color:c.foregroundMuted, fontSize:12, marginLeft:8}}>
                · {activeProjectTile.label}</Text>}
            </View>
          </View>

          {serverLoading
            ? <View style={{backgroundColor:c.surface1, borderRadius:10, padding:14,
                borderWidth:1, borderColor:c.border}}>
                <Text style={{color:c.foregroundMuted, fontSize:13}}>Loading kitchen status…</Text>
              </View>
            : serverError
              ? <View style={{backgroundColor:c.surface1, borderRadius:10, padding:14,
                  borderWidth:1, borderColor:c.border}}>
                  <Text style={{color:c.foregroundMuted, fontSize:13}}>
                    Connect to order-up-server above to see items waiting on your call.
                  </Text>
                </View>
              : visibleAttention.length === 0
                ? <View style={{backgroundColor:c.surface1, borderRadius:10, padding:14,
                    borderWidth:1, borderColor:c.border, borderLeftWidth:4, borderLeftColor:c.statusSuccess}}>
                    <Text style={{color:c.statusSuccess, fontSize:15, fontWeight:"700"}}>✓ All clear</Text>
                    <Text style={{color:c.foregroundMuted, fontSize:13, marginTop:2}}>
                      Nothing needs your attention{activeProjectTile ? " in " + activeProjectTile.label : ""} right now.
                    </Text>
                  </View>
                : visibleAttention.map(card => <AttentionCardView key={card.key} card={card} c={c}
                    openAgent={openAgent} openTask={openTask} openHistory={openHistoryByRun}
                    openBuilder={openBuilderTab} openHealth={openHealthTab} openOps={openOps}
                    retry={runId => retry.mutate(runId)}
                    retryingRunId={retry.isPending ? (retry.variables ?? null) : null}
                    dismissEscalation={fp => dismissEscalation.mutate(fp)}
                    dismissingFingerprint={dismissEscalation.isPending ? (dismissEscalation.variables ?? null) : null}/>)}
        </View>

        {/* Quiet In-Flight Strip: calm, secondary to abnormalities. */}
        <View style={{marginBottom:16}}>
          <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", justifyContent:"space-between",
              marginBottom:8}}>
            <Text accessibilityRole="header"
              style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.8}}>
              <Text style={{color:brassText}}>FIRING</Text> · IN FLIGHT{visibleInFlight.length > 0 ? ` (${visibleInFlight.length})` : ""}</Text>
            {builder.data?.reachable && (builder.data.running > 0 || builder.data.waiting > 0 || builder.data.gateBlocked) &&
              <Pressable accessibilityRole="button" onPress={openBuilderTab}
                style={({pressed}) => ({minHeight:44, justifyContent:"center", flexShrink:1, maxWidth:"100%", opacity:pressed ? 0.65 : 1})}>
                <Text numberOfLines={2} style={{color:builder.data.gateBlocked ? c.statusWarning : c.foregroundMuted,
                  fontSize:12, fontWeight:builder.data.gateBlocked ? "600" : "400", flexShrink:1}}>
                  {builder.data.gateBlocked
                    ? `Builder blocked${builder.data.nextWaitSummary ? " · " + builder.data.nextWaitSummary : ""} →`
                    : `Builder: ${builder.data.running} ${pulse?.exclusive && builder.data.running > 0 ? "whole" : "gating"} · ${builder.data.waiting} queued →`}</Text>
              </Pressable>}
          </View>
          {serverLoading
            ? <Text style={{color:c.foregroundMuted, fontSize:13}}>Checking active runs…</Text>
            : serverError
              ? <Text style={{color:c.foregroundMuted, fontSize:13}}>Active runs unavailable until the server responds.</Text>
              : visibleInFlight.length === 0
                ? <Text style={{color:c.foregroundMuted, fontSize:13}}>
                    Nothing currently in flight{activeProjectTile ? " in " + activeProjectTile.label : ""}.
                  </Text>
                : <View style={{backgroundColor:c.surface1, borderRadius:10, paddingHorizontal:12, paddingVertical:2,
                    borderWidth:1, borderColor:c.border}}>
                    {visibleInFlight.map((row, index) => <InFlightRowView key={row.key} row={row}
                      first={index === 0} c={c} openAgent={openAgent}/>)}
                  </View>}
        </View>
        </>}
      </>}

      <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:12}}>
        {builder.liveStream ? "● Builder SSE live · " : ""}
        {!taskOverlay && tab === "Now" && observedLabel ? `Head Chef read ${observedLabel} · ` : ""}
        Production releases always require your fresh approval of the exact tag and commit.
      </Text>
    </View>
  </ScrollView>;
}
