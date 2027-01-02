import type { PluginAgentSnapshot } from "@getpaseo/plugin";
import {useState} from "react";
import {Pressable, ScrollView, Text, View} from "react-native";
import {useAgent, useAgents, useRpc, type AgentRef, type PluginAgentPanelProps, type PluginClientContext,
  type PluginWorkspaceRowBadgeItemProps} from "@getpaseo/plugin/client";
import {ExternalLink, WorkspaceRowBadge} from "@getpaseo/plugin/client/ui";
import {useMutation, useQuery, useQueryClient} from "@tanstack/react-query";
import {orderUpBoard, orderUpFileAgent, type Workstream} from "../shared/workstreams";
import type {BuilderPhase} from "../shared/builder-board";
import {activeTurn, badge, chip, everyRow, filedUnder, marks, placeOf, pullNumber, runOf, signal,
  UNFILED, working} from "./board-view";
import {findAgentBuilderActivity} from "./plugin-views";
import {BridgeBurner, ChitDivider, HEAT_LAMP_TINT, InductionBurner, exclusiveAccent, passBrassText} from "./pass-ui";
import {ExpediterStatusCard, isExpediterChat, openExpediterNow} from "./expediter-status";
import {useBuilderLive} from "./use-builder-live";

// The board the panel reads is the one the controller already built, so a panel costs
// the same stored read the screen does.
function useBoard(hostId:string) {
  const board = useRpc(orderUpBoard);
  return useQuery({queryKey:["order-up.board", hostId], queryFn:() => board({}), refetchInterval:30000});
}

function gb(value:number):string {
  const fixed = Math.abs(value) < 0.05 ? 0 : value;
  return Math.abs(fixed - Math.round(fixed)) < 0.05 ? String(Math.round(fixed)) : fixed.toFixed(1);
}

function PanelPhaseTrail({phases, c}:{phases:readonly BuilderPhase[]; c:PluginAgentPanelProps["theme"]["colors"]}) {
  if (!phases.length) return null;
  return <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:6}}>
    {phases.map((phase, idx) => {
      const tone = phase.state === "done" ? c.statusSuccess
        : phase.state === "running" ? c.accent
        : phase.state === "failed" ? c.statusDanger
        : c.foregroundMuted;
      const sym = phase.state === "done" ? "✓"
        : phase.state === "running" ? "▶"
        : phase.state === "failed" ? "✗"
        : "○";
      return <View key={`${phase.title}:${idx}`} style={{flexDirection:"row", alignItems:"center", marginBottom:4}}>
        {idx > 0 && <Text style={{color:c.border, fontSize:11, marginHorizontal:3}}>→</Text>}
        <View style={{paddingHorizontal:6, paddingVertical:1, borderRadius:5, borderWidth:1,
            borderColor:phase.state === "waiting" || phase.state === "stopped" ? c.border : tone,
            backgroundColor:c.surface2}}>
          <Text style={{color:tone, fontSize:11, fontWeight:phase.state === "running" ? "700" : "600"}}>
            {sym} {phase.title}</Text>
        </View>
      </View>;
    })}
  </View>;
}

// Beside an agent's chat: contextual mini Order Traveler + live Builder Gate Monitor.
export function AgentWorkstream({openOrderUp, ...props}:PluginAgentPanelProps & {
  openOrderUp: PluginClientContext["openScreen"];
}) {
  const agent = useAgent(props.params.agentId);
  if (isExpediterChat(agent, props.host.id)) {
    return <ScrollView contentContainerStyle={{padding:14}}>
      <ExpediterStatusCard hostId={props.host.id} c={props.theme.colors}
        openNow={() => openExpediterNow(openOrderUp)}/>
    </ScrollView>;
  }
  return <RunPanel {...props} agent={agent}/>;
}

function RunPanel({params, host, theme, agent}:PluginAgentPanelProps & {agent:PluginAgentSnapshot|null}) {
  const c = theme.colors;
  const shown = useBoard(host.id);
  const builder = useBuilderLive(host.id);
  const run = agent ? runOf(agent) : UNFILED;
  const siblings = useAgents({hosts:[host.id],
    where:other => working(other) && runOf(other) === run && other.id !== params.agentId});
  const place = placeOf(run === UNFILED ? null : run, everyRow(shown.data));
  const gate = findAgentBuilderActivity(
    builder.data,
    params.agentId,
    place?.issueRef ?? null,
    place?.runId ?? (run !== UNFILED ? run : null),
  );
  const line = {color:c.foregroundMuted, marginTop:4};

  return <ScrollView contentContainerStyle={{padding:14}}>
    {!agent && <Text style={line}>This agent is no longer here.</Text>}
    {agent && !place && run !== UNFILED && <Text style={line}>
      order up is not holding the work this agent was started for.</Text>}
    {agent && !place && run === UNFILED && <File agentId={params.agentId} hostId={host.id}
      rows={everyRow<Workstream>(shown.data)} c={c}/>}

    {place && <View style={{backgroundColor:place.needsYou ? HEAT_LAMP_TINT : c.surface1, borderRadius:10, padding:12,
        borderWidth:1, borderColor:place.needsYou ? c.statusWarning : c.border,
        borderLeftWidth:4, borderLeftColor:place.needsYou ? c.statusWarning : c.accent}}>
      <View style={{flexDirection:"row", justifyContent:"space-between", alignItems:"center"}}>
        <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.6}}>
          <Text style={{color:passBrassText(c)}}>TICKET</Text> · {place.issueRef ?? "WORKSTREAM"}</Text>
        <Text style={{color:place.needsYou ? c.statusWarning : c.accent, fontSize:11, fontWeight:"700"}}>
          {place.needsYou ? "! Needs attention" : signal(place).label}</Text>
      </View>
      <ChitDivider marginVertical={6}/>
      <Text style={{color:c.foreground, fontSize:16, fontWeight:"700"}}>{place.title}</Text>
      {filedUnder(agent!) && <Text style={{color:c.foregroundMuted, fontSize:11, marginTop:2}}>
        Filed here by hand, not started by order up.</Text>}

      {/* Compact Order Station Progress Rail */}
      <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:10}}>
        {marks(place.track).map((mark, idx) => <View key={mark.stage}
            style={{flexDirection:"row", alignItems:"center", marginBottom:4}}>
          {idx > 0 && <View style={{width:10, height:1.5, backgroundColor:mark.state === "ahead" ? c.border : c.accent}}/>}
          <View style={{
            paddingHorizontal:6, paddingVertical:2, borderRadius:999,
            borderWidth:1,
            borderColor:mark.state === "here" ? (place.needsYou ? c.statusWarning : c.accent)
              : mark.state === "done" ? c.statusSuccess : c.border,
            backgroundColor:mark.state === "here" ? c.surface2 : "transparent",
          }}>
            <Text style={{
              fontSize:10,
              fontWeight:mark.state === "here" ? "700" : "600",
              color:mark.state === "here" ? (place.needsYou ? c.statusWarning : c.accent)
                : mark.state === "done" ? c.statusSuccess : c.foregroundMuted,
            }}>
              {mark.state === "done" ? "✓ " : mark.state === "here" ? "▶ " : ""}{mark.label}
            </Text>
          </View>
        </View>)}
      </View>

      {agent && <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:6}}>
        {activeTurn(agent) ? signal(place).label : chip(agent).label}
        {(place.attempt ?? 1) > 1 ? ` · attempt ${place.attempt}` : ""}</Text>}

      {(place.prs.length > 0 || place.deployedTo) && (
        <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:8}}>
          {place.prs.map(url => (
            <View key={url} style={{marginRight:10, marginBottom:4}}>
              <ExternalLink href={url}>
                <Text style={{color:c.accent, fontSize:12, fontWeight:"600"}}>
                  Open PR {pullNumber(url)} ↗</Text>
              </ExternalLink>
            </View>
          ))}
          {!!place.deployedTo && (
            <Text style={{color:c.statusSuccess, fontSize:12, fontWeight:"600", marginBottom:4}}>
              ✓ Live in {place.deployedTo}</Text>
          )}
        </View>
      )}
    </View>}

    {/* Live Builder Gate Monitor for this chat's agent/issue/run */}
    {gate && (
      <View style={{marginTop:12, backgroundColor:gate.kind === "queued" && gate.blocked ? HEAT_LAMP_TINT : c.surface1,
          borderRadius:10, padding:12,
          borderWidth:1,
          borderColor:gate.kind === "running"
            ? (gate.exclusive ? exclusiveAccent(c) : c.accent)
            : (gate.blocked ? c.statusWarning : c.border),
          borderLeftWidth:4,
          borderLeftColor:gate.kind === "running"
            ? (gate.exclusive ? exclusiveAccent(c) : c.accent)
            : c.statusWarning}}>
        <View style={{flexDirection:"row", justifyContent:"space-between", alignItems:"center"}}>
          <View style={{flexDirection:"row", alignItems:"center"}}>
            {gate.kind === "running" && gate.exclusive
              ? <BridgeBurner/>
              : <InductionBurner state={gate.kind === "running" ? "firing" : "holding"} c={c}/>}
            <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.6}}>
              <Text style={{color:passBrassText(c)}}>THE RANGE</Text> · GATE</Text>
          </View>
          <Text style={{
            color:gate.kind === "running"
              ? (gate.exclusive ? exclusiveAccent(c) : c.accent)
              : c.statusWarning,
            fontSize:11, fontWeight:"700",
          }}>
            {gate.kind === "running" ? `▶ ${gate.slotLabel}` : `▽ Rail #${gate.position}`}
          </Text>
        </View>
        <ChitDivider marginVertical={6}/>
        <Text style={{color:c.foreground, fontSize:13, fontWeight:"700"}}>
          {gate.item.project} · {gate.item.title}</Text>
        <View style={{flexDirection:"row", flexWrap:"wrap", marginTop:4}}>
          {gate.item.budgetGb !== null && (
            <Text style={{color:c.foregroundMuted, fontSize:12, marginRight:10}}>
              {gate.item.memoryGb !== null
                ? `${gb(gate.item.memoryGb)} live / ${gb(gate.item.budgetGb)} GiB`
                : `${gb(gate.item.budgetGb)} GiB`}
            </Text>
          )}
          {gate.item.jobs !== null && (
            <Text style={{color:c.foregroundMuted, fontSize:12}}>
              {gate.item.jobs} {gate.item.jobs === 1 ? "job" : "jobs"}</Text>
          )}
        </View>
        {gate.kind === "queued" && !!gate.summary && (
          <Text style={{color:gate.blocked ? c.statusWarning : c.foregroundMuted, fontSize:12, marginTop:4}}>
            {gate.summary}</Text>
        )}
        <PanelPhaseTrail phases={gate.item.phases} c={c}/>
      </View>
    )}

    {agent && siblings.length > 0 && <View style={{marginTop:12, backgroundColor:c.surface1, borderRadius:10,
        padding:12, borderWidth:1, borderColor:c.border}}>
      <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.6}}>
        ALSO ON THIS WORK ({siblings.length})</Text>
      {(siblings as readonly AgentRef[]).map(other => <Sibling key={other.key} agent={other} c={c}/>)}
    </View>}
  </ScrollView>;
}

function Sibling({agent, c}:{agent:AgentRef; c:{foregroundMuted:string; statusWarning:string}}) {
  const live = useAgent(agent);
  if (!live) return null;
  const shown = chip(live);
  return <Text style={{color:shown.attention ? c.statusWarning : c.foregroundMuted, fontSize:13, marginTop:5}}>
    {shown.label}</Text>;
}

// On a workspace row in the sidebar: the stage of the work being done in it. A
// workspace with no order up work in it says nothing, which is what the row expects.
export function WorkspaceStage({workspaceId, host}:PluginWorkspaceRowBadgeItemProps) {
  const shown = useBoard(host.id);
  const here = useAgents({hosts:[host.id],
    where:agent => activeTurn(agent) && agent.workspaceId === workspaceId && runOf(agent) !== UNFILED});
  const first = (here as readonly AgentRef[])[0];
  const run = useAgent(first ?? "");
  const mark = badge(placeOf(run && activeTurn(run) ? runOf(run) : null, everyRow(shown.data)));
  if (!mark) return null;
  return <WorkspaceRowBadge icon="GitBranch" label={mark.label} tone={mark.tone}
    accessibilityLabel={"order up stage " + mark.label}/>;
}


// Filing a hand-started agent under the work it belongs to. order up labels the agents
// it starts; this is how one somebody started by hand joins them, and it is the only
// thing this panel writes.
function File({agentId, hostId, rows, c}:{agentId:string; hostId:string;
    rows:readonly Workstream[]; c:{foreground:string; foregroundMuted:string; accent:string;
    surface2:string; accentForeground:string}}) {
  const file = useRpc(orderUpFileAgent);
  const cache = useQueryClient();
  const [shown, setShown] = useState(false);
  const filing = useMutation({
    mutationFn:(issueRef:string) => file({agentId, issueRef}),
    onSuccess:() => {void cache.invalidateQueries({queryKey:["order-up.board", hostId]});},
  });
  const choices = rows.filter(row => row.issueRef);
  if (filing.isSuccess) {
    return <Text style={{color:c.accent, marginTop:8}}>
      Filed under {filing.data.filedAs}. It joins that work on the board.</Text>;
  }
  return <View style={{marginTop:8}}>
    <Text style={{color:c.foregroundMuted}}>
      Nobody filed this agent under a workstream, so the board cannot say what it is for.</Text>
    {filing.error && <Text accessibilityRole="alert" style={{color:c.foreground, marginTop:6}}>
      {(filing.error as Error).message}</Text>}
    <Pressable accessibilityRole="button" onPress={() => setShown(!shown)}
      style={{minHeight:44, justifyContent:"center"}}>
      <Text style={{color:c.accent, fontWeight:"600"}}>{shown ? "Cancel" : "File under…"}</Text>
    </Pressable>
    {shown && <ScrollView style={{maxHeight:260}}>
      {choices.map(row => <Pressable key={row.issueRef} accessibilityRole="button"
        accessibilityLabel={"File under " + row.title}
        disabled={filing.isPending} onPress={() => filing.mutate(row.issueRef!)}
        style={{minHeight:44, justifyContent:"center", paddingVertical:6}}>
        <Text style={{color:c.foreground}}>{row.title}</Text>
        <Text style={{color:c.foregroundMuted, fontSize:12}}>{row.issueRef}</Text>
      </Pressable>)}
      {!choices.length && <Text style={{color:c.foregroundMuted}}>
        This host has no workstreams to file it under yet.</Text>}
    </ScrollView>}
  </View>;
}
