import {useId, useMemo, useState} from "react";
import {Pressable, ScrollView, Text, View} from "react-native";
import {useQuery} from "@tanstack/react-query";
import {useAgent, useAgents, useHosts, type AgentRef, type PluginClientContext, type PluginSidebarViewProps} from "@getpaseo/plugin/client";
import {orderUpBoard, orderUpWorkstream, type Workstream} from "../shared/workstreams";
import {builderPulse, builderPulseA11y, builderPulseLabel, orderUpBuilderBoard} from "../shared/builder-board";
import {orderUpHostInfo, resolveHostDisplayAlias, shouldShowHostAlias} from "../shared/host";
import {chip, everyRow, missingAttemptThreads, sidebarDirectory, sidebarLabel, sidebarPlace, working} from "./board-view";
import {signalSpec, type AndonSignal} from "./andon-view";
import {summarizeSidebarTicket} from "./plugin-views";
import {HEAT_LAMP_TINT, exclusiveAccent, passBrassText} from "./pass-ui";

type Colors = PluginSidebarViewProps["theme"]["colors"];
type OpenAgent = PluginSidebarViewProps["navigation"]["openAgent"];

type HistoryActions = {client:PluginClientContext; openSaved:(id:string, hostId?:string) => void};

const EMPTY_WORKSTREAMS: ReadonlyMap<string, Workstream> = new Map();

export function OrderUpSidebar({theme, navigation, client, openSaved}:PluginSidebarViewProps & HistoryActions) {
  const c = theme.colors;
  const hosts = useHosts();
  const mount = useId();
  const source = useQuery({queryKey:["order-up.sidebar.origin", mount],
    queryFn:async () => (await client.paseo.hosts.list()).self.serverId,
    staleTime:Infinity, gcTime:0, refetchInterval:query => query.state.data ? false : 30000});
  const origin = source.data ?? "";
  const hostInfo = useQuery({queryKey:["order-up.host", origin], queryFn:() => client.rpc(orderUpHostInfo, {}),
    enabled:!!origin, staleTime:60000, retry:1});
  const board = useQuery({queryKey:["order-up.board", origin], queryFn:() => client.rpc(orderUpBoard, {}),
    enabled:!!origin, refetchInterval:30000});
  // Shares the ["order-up.builder", origin] cache written live by the Builder footer row's SSE stream.
  // Seed once if empty; no polling interval so live SSE stays zero-poll.
  const builder = useQuery({queryKey:["order-up.builder", origin], queryFn:() => client.rpc(orderUpBuilderBoard, {}),
    enabled:!!origin, staleTime:Infinity, refetchOnWindowFocus:false, refetchOnReconnect:false});
  const pulse = builderPulse(builder.data);
  const pulseLabel = pulse ? builderPulseLabel(pulse) : null;
  const originHostLabel = hosts.find(item => item.serverId === origin)?.label ?? null;
  const originAlias = origin && shouldShowHostAlias(hosts.length, hostInfo.data?.alias)
    ? resolveHostDisplayAlias({
        configuredAlias:hostInfo.data?.alias,
        hostLabel:originHostLabel,
        serverId:origin,
      })
    : null;
  const labeled = useAgents({where:agent => !agent.background && !!agent.labels["order-up.project"] && !!agent.labels["order-up.workstream"],
    orderBy:["createdAt", "desc"], groupBy:sidebarLabel});
  const directory = useMemo(() => sidebarDirectory(origin, board.data?.projects ?? [], labeled), [origin, board.data, labeled]);
  const rowsByIssue = useMemo(() => {
    const map = new Map<string, Workstream>();
    for (const row of everyRow<Workstream>(board.data)) {
      if (row.issueRef && !map.has(row.issueRef)) map.set(row.issueRef, row);
    }
    return map;
  }, [board.data]);
  const projects = useAgents({
    where:agent => !agent.background && !!sidebarPlace(agent, directory),
    groupBy:agent => {
      const place = sidebarPlace(agent, directory)!;
      return {key:JSON.stringify([agent.hostId, place.project]), title:place.project};
    },
  });
  const loose = useAgents({where:agent => !agent.background && working(agent) &&
    !sidebarPlace(agent, directory)});
  const projectKeys = new Set(projects.map(group => group.key));
  for (const project of directory.retained.keys()) projectKeys.add(JSON.stringify([origin, project]));
  return <ScrollView contentContainerStyle={{padding:10}}>
    {!!pulse && !!pulseLabel && pulseLabel !== "idle" && (
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={"Open " + builderPulseA11y(pulse)}
        onPress={() => client.openScreen({screenId:"order-up", params:{tab:"Builder", navSeq:String(Date.now())}})}
        style={({pressed}) => ({
          minHeight:44,
          marginBottom:8,
          paddingHorizontal:9,
          paddingVertical:6,
          borderRadius:8,
          borderWidth:1,
          borderColor:pulse.blocked ? c.statusWarning : pulse.exclusive && pulse.gating > 0 ? exclusiveAccent(c) : c.border,
          backgroundColor:pulse.blocked ? HEAT_LAMP_TINT : c.surface1,
          flexDirection:"row",
          alignItems:"center",
          justifyContent:"space-between",
          opacity:pressed ? 0.72 : 1,
        })}
      >
        <Text numberOfLines={1} style={{
          color:pulse.blocked ? c.statusWarning : pulse.exclusive && pulse.gating > 0 ? exclusiveAccent(c) : c.foreground,
          fontSize:11.5,
          fontWeight:"700",
          flexShrink:1,
          marginRight:6,
        }}>
          <Text style={{color:passBrassText(c)}}>▪ </Text>{originAlias ? originAlias + " · " + pulseLabel : pulseLabel}
        </Text>
        <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"600"}}>Builder ›</Text>
      </Pressable>
    )}
    {!projectKeys.size && !loose.length && <Text style={{color:c.foregroundMuted}}>No order up threads on connected hosts.</Text>}
    {[...projectKeys].map(key => {
      const [host, project] = JSON.parse(key) as [string, string];
      const hostLabel = host === origin
        ? (originAlias ?? hosts.find(item => item.serverId === host)?.label)
        : hosts.find(item => item.serverId === host)?.label;
      const showHostTag = hosts.length > 1 || (host === origin && Boolean(originAlias));
      return <Project key={key} host={host} project={project} directory={directory}
        rowsByIssue={host === origin ? rowsByIssue : EMPTY_WORKSTREAMS}
        title={showHostTag && hostLabel ? project + " · " + hostLabel : project}
        c={c} open={navigation.openAgent} client={client} openSaved={openSaved}/>;
    })}
    {loose.length > 0 && <View>
      <Text accessibilityRole="header" style={{color:c.foreground, fontWeight:"700", marginVertical:6}}>Other active threads</Text>
      {loose.map(thread => <Thread key={thread.key} thread={thread} c={c} open={navigation.openAgent}/>)}
    </View>}
  </ScrollView>;
}

function lampColor(sig:AndonSignal, c:Colors):string {
  switch (signalSpec(sig).tone) {
    case "danger": return c.statusDanger;
    case "warning": return c.statusWarning;
    case "accent": return c.accent;
    case "success": return c.statusSuccess;
    default: return c.foregroundMuted;
  }
}

function Project({host, project, directory, rowsByIssue, title, c, open, client, openSaved}:{host:string; project:string;
    directory:ReturnType<typeof sidebarDirectory>; rowsByIssue:ReadonlyMap<string, Workstream>; title:string;
    c:Colors; open:OpenAgent} & HistoryActions) {
  const tickets = useAgents({
    hosts:[host],
    where:agent => !agent.background && sidebarPlace(agent, directory)?.project === project,
    orderBy:["createdAt", "desc"],
    groupBy:agent => {
      const place = sidebarPlace(agent, directory)!;
      return {key:place.issue, title:place.title};
    },
  });
  const live = new Map(tickets.map(ticket => [ticket.key, ticket]));
  const retained = host === directory.host ? directory.retained.get(project) : undefined;
  const issues = [...new Set([...live.keys(), ...(retained?.keys() ?? [])])].sort((a, b) => {
    const ra = rowsByIssue.get(a)?.needsYou ? 0 : live.has(a) ? 1 : 2;
    const rb = rowsByIssue.get(b)?.needsYou ? 0 : live.has(b) ? 1 : 2;
    return ra - rb || a.localeCompare(b);
  });
  return <View style={{marginBottom:12}}>
    <Text accessibilityRole="header" style={{color:c.foreground, fontWeight:"700", marginVertical:6}}>
      <Text style={{color:passBrassText(c)}}>▪ </Text>{title}</Text>
    {issues.map(issue => <Ticket key={issue} issueRef={issue} host={host}
      row={rowsByIssue.get(issue) ?? null}
      title={retained?.get(issue)?.title ?? live.get(issue)?.title ?? null}
      runIds={retained?.get(issue)?.runIds} threads={live.get(issue)?.items ?? []}
      c={c} open={open} client={client} openSaved={openSaved}/>)}
  </View>;
}

function Ticket({issueRef, host, row, runIds, title, threads, c, open, client, openSaved}:{issueRef:string; host:string;
    row:Workstream|null; runIds?:readonly string[]; title:string|null; threads:readonly AgentRef[]; c:Colors; open:OpenAgent} & HistoryActions) {
  const [expanded, setExpanded] = useState(false);
  const firstLive = useAgent(threads[0] ?? "");
  const liveSample = firstLive ? [firstLive] : [];
  const summary = summarizeSidebarTicket(liveSample, row);
  const lamp = lampColor(summary.signal, c);
  const label = title ? issueRef + " · " + title : issueRef;
  const a11yTicket = [
    label,
    summary.stageLabel,
    threads.length > 0 ? `${threads.length} ${threads.length === 1 ? "thread" : "threads"}` : "",
  ].filter(Boolean).join(", ");
  return <View style={{paddingLeft:8, borderRadius:6,
      backgroundColor:summary.signal === "decision" ? HEAT_LAMP_TINT : "transparent"}}>
    <Pressable accessibilityRole="button" accessibilityLabel={a11yTicket} accessibilityState={{expanded}}
      onPress={() => setExpanded(!expanded)}
      style={({pressed}) => ({minHeight:44, justifyContent:"center", paddingVertical:4, opacity:pressed ? 0.72 : 1})}>
      <View style={{flexDirection:"row", alignItems:"center"}}>
        <Text style={{color:lamp, fontWeight:"700", fontSize:12, width:16}}>{summary.symbol}</Text>
        <Text numberOfLines={1} style={{color:c.foreground, flex:1, fontWeight:summary.rank <= 1 ? "700" : "500"}}>
          {expanded ? "▾ " : "▸ "}{label}</Text>
      </View>
      {(summary.stageLabel || threads.length > 0) && (
        <View style={{flexDirection:"row", alignItems:"center", paddingLeft:16, marginTop:1}}>
          {!!summary.stageLabel && (
            <Text style={{color:summary.rank <= 1 ? lamp : c.foregroundMuted, fontSize:11, fontWeight:"600", marginRight:8}}>
              {summary.stageLabel}</Text>
          )}
          {threads.length > 0 && (
            <Text style={{color:c.foregroundMuted, fontSize:11}}>
              {threads.length} {threads.length === 1 ? "thread" : "threads"}</Text>
          )}
        </View>
      )}
    </Pressable>
    {expanded && threads.map(thread => <Thread key={thread.key} thread={thread} c={c} open={open}/>)}
    {expanded && !!runIds?.length && <SavedAttempts {...{host, issueRef, runIds, threads, c, client, openSaved}}/>}
  </View>;
}

function SavedAttempts({host, issueRef, runIds, threads, c, client, openSaved}:{host:string; issueRef:string;
    runIds:readonly string[]; threads:readonly AgentRef[]; c:Colors} & HistoryActions) {
  // The history is the ticket's; which of its runs to show is filtered here, so the
  // cache does not reset each time a check or a follow-up starts.
  const history = useQuery({queryKey:["order-up.sidebar.attempts", host, issueRef],
    queryFn:() => client.rpc(orderUpWorkstream, {issueRef}), refetchInterval:30000});
  const muted = {color:c.foregroundMuted, paddingLeft:14};
  if (!history.data) return <Text style={muted}>{history.isPending ? "Loading attempts…" :
    history.isError ? "Could not load attempt history." : "No recorded attempts."}</Text>;
  const attempts = missingAttemptThreads(runIds, history.data.attempts, threads);
  if (!attempts.length && !threads.length) return <Text style={muted}>No recorded attempt threads.</Text>;
  return <>{attempts.map(({id,attempt}) => <SavedThread key={id} {...{host, id, attempt, c, client, openSaved}}/>)}</>;
}

function SavedThread({host, id, attempt, c, client, openSaved}:{host:string; id:string; attempt:number;
    c:Colors} & HistoryActions) {
  const lookup = useQuery({queryKey:["order-up.sidebar.thread",host,id], staleTime:30000,
    queryFn:async () => {
      const result = await client.paseo.agents.ref(id).refresh();
      if (!result) return null;
      const agent = result.agent;
      return {provider:agent.provider, archived:!!agent.archivedAt, status:agent.status,
        role:agent.labels?.["order-up.role"]};
    }});
  const agent = lookup.data;
  const prefix = "Attempt " + attempt;
  const style = {color:c.foregroundMuted, paddingLeft:14};
  if (!agent) return <Text style={style}>{prefix} · {lookup.isPending ? "Loading thread…" : "Thread unavailable"}</Text>;
  const family = agent.provider.replace(/^kitchen-/, "");
  const provider = family.charAt(0).toUpperCase() + family.slice(1);
  const role = agent.role === "review" || agent.role === "second-review" ? " · Review" : "";
  return <Pressable accessibilityRole="button" onPress={() => openSaved(id, host)}
    style={({pressed}) => ({minHeight:44, justifyContent:"center", opacity:pressed ? 0.72 : 1})}>
    <Text style={style}>{prefix} · {provider}{role} · {agent.archived ? "Archived" : agent.status}</Text>
  </Pressable>;
}

function Thread({thread, c, open}:{thread:AgentRef; c:Colors; open:OpenAgent}) {
  const agent = useAgent(thread);
  if (!agent) return null;
  const number = agent.labels["order-up.attempt"];
  const family = agent.provider.replace(/^kitchen-/, "");
  const shown = chip({...agent, provider:family.charAt(0).toUpperCase() + family.slice(1)});
  return <Pressable accessibilityRole="button" onPress={() => open(thread)}
    style={({pressed}) => ({minHeight:44, justifyContent:"center", paddingLeft:14, opacity:pressed ? 0.72 : 1})}>
    <Text style={{color:shown.attention ? c.statusWarning : c.foregroundMuted}}>
      {number ? "Attempt " + number + " · " : agent.title ? agent.title + " · " : ""}{shown.label}
    </Text>
  </Pressable>;
}
