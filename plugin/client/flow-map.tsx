import {useState, type ReactNode} from "react";
import {Pressable, Text, View} from "react-native";
import {useRpc, type AgentRef, type PluginScreenProps} from "@getpaseo/plugin/client";
import {useQuery} from "@tanstack/react-query";
import {builderPulse, builderPulseA11y, builderPulseLabel, type BuilderSummary} from "../shared/builder-board";
import {orderUpFlow, type FlowCheck, type FlowRoute, type FlowShared, type FlowStation, type FlowTarget,
  type FlowTicket, type LineCheck} from "../shared/flow";
import type {OrderUpProject} from "../shared/workstreams";
import {AgentChip} from "./agent-chip";
import type {AttentionCard, InFlightRow, ProjectTile} from "./andon-view";
import {agentsOf, runStageLabel, type Grouped} from "./board-view";
import {age, attention, capacity, deployedAfter, drawnRoutes, firstTarget, kindChips, load, notQueued, orderMarks, queueLine,
  reworkReason, routeKey, routeReworkSummary, shownRoutes, stationOldestAge, stationSignal, stationType, targetConfigState,
  isRefired, retryAllowed, ticketLabel, ticketLine, ticketRefireNote, ticketSignal, unconfiguredPaseoProjects, type Signal} from "./flow-view";
import {OrderDetailView} from "./order-detail";
import {showsChips} from "./order-view";
import {HEAT_LAMP_TINT, PASS_BRASS, PassTag, passBrassText} from "./pass-ui";

type Colors = PluginScreenProps["theme"]["colors"];
type Agents = Grouped<AgentRef>;

export type FlowActions = {
  openHistory:(issueRef:string, runId:string, issueId:number|null) => void;
  openTask:(issueId:number) => void;
  openAgent?:(agentId:string) => void;
  retry:(runId:string) => void;
  busy:boolean;
  retryingRunId?:string|null;
  // Opens the order's detail: its route, its record and the changes the owner can make.
  openOrder?:(runId:string) => void;
};

function tone(signal:Pick<Signal, "tone"|"word">, c:Colors):string {
  if (signal.tone === "attention") {
    return signal.word === "Stopped" ? c.statusDanger : c.statusWarning;
  }
  return signal.tone === "accent" ? c.accent : c.foregroundMuted;
}

function StationSummaryRail({stations, now, c}:{stations:readonly FlowStation[]; now:number; c:Colors}) {
  if (!stations.length) return null;
  const rework = routeReworkSummary(stations);
  const loopHot = rework.refiredCount > 0 || rework.atRiskCount > 0;
  const brass = passBrassText(c);
  return <View style={{marginBottom:12, padding:10, borderRadius:10, backgroundColor:c.surface1,
      borderWidth:1, borderColor:c.border}}>
    <Text style={{color:c.foregroundMuted, fontSize:10, fontWeight:"800", letterSpacing:0.8, marginBottom:6}}>
      <Text style={{color:brass}}>KITCHEN PASS</Text> · VALUE STREAM</Text>
    <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center"}}>
    {stations.map((st, idx) => {
      const sig = stationSignal(st);
      const count = st.tickets.length;
      const dwell = count > 0 ? stationOldestAge(st, now) : null;
      const color = count === 0 ? c.foregroundMuted : tone(sig, c);
      return <View key={st.id} style={{flexDirection:"row", alignItems:"center", marginVertical:2}}>
        {idx > 0 && <Text style={{color:c.border, fontSize:11, marginHorizontal:4}}>→</Text>}
        <View style={{
          paddingHorizontal:7, paddingVertical:3, borderRadius:6,
          borderWidth:1,
          borderColor:count === 0 ? c.border : color,
          backgroundColor:count === 0 ? "transparent" : c.surface2,
        }}>
          <Text style={{color, fontSize:11, fontWeight:count > 0 ? "700" : "500"}}>
            {st.label} {count}{dwell ? ` · ${dwell}` : ""}</Text>
        </View>
      </View>;
    })}
    </View>
    {rework.hasLoop && <View style={{
        marginTop:8,
        paddingTop:6,
        paddingHorizontal:8,
        paddingBottom:4,
        borderTopWidth:1,
        borderStyle:"dashed",
        borderColor:loopHot ? c.statusWarning : c.border,
        borderRadius:6,
        backgroundColor:loopHot ? HEAT_LAMP_TINT : "transparent",
        flexDirection:"row",
        flexWrap:"wrap",
        alignItems:"center",
      }}>
      <Text style={{color:loopHot ? c.statusWarning : brass, fontSize:11, fontWeight:"700", marginRight:6}}>
        ↩︎ REFIRE LOOP</Text>
      <Text style={{color:loopHot ? c.foreground : c.foregroundMuted, fontSize:11, flexShrink:1}}>
        {loopHot
          ? [
              rework.refiredCount > 0 ? `${rework.refiredCount} refired` : "",
              rework.atRiskCount > 0 ? `${rework.atRiskCount} at gate/review` : "",
            ].filter(Boolean).join(" · ") + ` · returns to ${rework.targetLabel}`
          : `${rework.sourceLabels.join(", ")} can send work back to ${rework.targetLabel}`}
      </Text>
    </View>}
  </View>;
}

function Action({label, press, c, attention, a11y, disabled = false}:{label:string; press:()=>void; c:Colors;
    attention?:boolean; a11y?:string; disabled?:boolean}) {
  return <Pressable accessibilityRole="button" accessibilityLabel={a11y}
    accessibilityState={{disabled}} disabled={disabled} onPress={press}
    style={({pressed}) => ({alignSelf:"flex-start", justifyContent:"center", minHeight:44, minWidth:44, paddingHorizontal:12,
      borderRadius:8, marginRight:8, marginTop:6, opacity:disabled ? 0.55 : pressed ? 0.72 : 1,
      backgroundColor:attention ? c.statusWarning : c.surface2,
      borderWidth:attention ? 0 : 1, borderColor:c.border})}>
    <Text style={{color:attention ? c.accentForeground : c.foreground, fontWeight:"600"}}>{label}</Text>
  </Pressable>;
}

// The checks a station runs, by name, in the order the repository declares them.
function Checks({checks, c}:{checks:readonly FlowCheck[]; c:Colors}) {
  if (!checks.length) return null;
  return <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>
    Checks: {checks.map(check => check.name + (check.runnable ? "" : " (declared, no command)")).join(" · ")}</Text>;
}

function TicketRow({ticket, station, now, c, agents, actions, kindName}:{ticket:FlowTicket; station:FlowStation;
    now:number; c:Colors; agents:Agents; actions:FlowActions; kindName?:string}) {
  const signal = ticketSignal(ticket);
  const marks = orderMarks(ticket);
  const refire = ticketRefireNote(ticket, station);
  const mine = agentsOf(ticket.runId, agents, ticket.issueRef, ticket.followUp ? [ticket.followUp.runId] : []);
  const open = ticket.issueRef ? () => actions.openHistory(ticket.issueRef!, ticket.runId, ticket.issueId) : undefined;
  return <View style={{marginTop:8, paddingLeft:10, borderLeftWidth:2,
      borderLeftColor:signal.tone === "attention" ? c.statusWarning : refire ? PASS_BRASS : c.surface2}}>
    <Pressable accessibilityRole={open ? "button" : undefined} disabled={!open} onPress={open}
      accessibilityLabel={open ? "Attempt history for " + (kindName ? ticketLabel(ticket, kindName) + " · " : "") +
        ticket.title + marks.map(mark => ". " + mark.text.slice(mark.symbol.length + 1)).join("") : undefined}
      style={({pressed}) => ({minHeight:44, justifyContent:"center", opacity:open && pressed ? 0.72 : 1})}>
      {kindName
        ? <Text style={{color:c.foreground, flexShrink:1}}>
            <Text style={{color:c.foregroundMuted, fontWeight:"600"}}>{ticketLabel(ticket, kindName)} · </Text>
            <Text style={{fontWeight:"600"}}>{ticket.title}</Text></Text>
        : <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"baseline"}}>
            <Text style={{color:c.foreground, fontWeight:"600", marginRight:8, flexShrink:1}}>{ticket.title}</Text>
            {!!ticket.issueRef && <Text style={{color:c.foregroundMuted, fontSize:12}}>{ticket.issueRef}</Text>}
          </View>}
      <Text style={{color:tone(signal, c), fontSize:13, marginTop:2}}>{ticketLine(ticket, now)}</Text>
      {refire && <Text style={{color:refire.tone === "attention" ? c.statusWarning : passBrassText(c),
          fontSize:12, fontWeight:"600", marginTop:2}}>{refire.text}</Text>}
      {marks.map((mark, index) => <Text key={index} style={{color:tone(mark, c), fontSize:12, marginTop:2}}>{mark.text}</Text>)}
      {ticket.environments?.length ? <Text style={{color:c.foregroundMuted, fontSize:12}}>
        Reached {ticket.environments.join(", ")}</Text> : null}
      {ticket.followUp ? <Text style={{color:tone(ticketSignal(ticket.followUp), c), fontSize:12}}>
        ↻ PR follow-up: {runStageLabel(ticket.followUp.stage)} · {ticketSignal(ticket.followUp).word}</Text> : null}
    </Pressable>
    {ticket.state === "stopped" && !!ticket.summary &&
      <Text selectable numberOfLines={3} style={{color:c.foregroundMuted, fontSize:12}}>{ticket.summary}</Text>}
    <View style={{flexDirection:"row", flexWrap:"wrap"}}>
      {ticket.state === "stopped" && retryAllowed(ticket) && (() => {
        const retryingThis = actions.retryingRunId !== undefined
          ? actions.retryingRunId === ticket.runId
          : actions.busy;
        const retryDisabled = actions.retryingRunId !== undefined
          ? actions.retryingRunId !== null
          : actions.busy;
        return <Action label={retryingThis ? "Retrying…" : "Retry"} disabled={retryDisabled}
          attention c={c} press={() => actions.retry(ticket.runId)}/>;
      })()}
      {ticket.state === "stopped" && !retryAllowed(ticket) && ticket.issueId != null &&
        <Action label="Queue a fresh run" attention c={c} press={() => actions.openTask(ticket.issueId!)}/>}
      {ticket.state === "decision" && ticket.issueId != null &&
        <Action label="Open task" attention c={c} press={() => actions.openTask(ticket.issueId!)}/>}
      {!!ticket.kind && !!actions.openOrder &&
        <Action label="Order ›" a11y={"Order detail for " + (ticket.issueRef ?? ticket.title)} c={c}
          press={() => actions.openOrder!(ticket.runId)}/>}
    </View>
    {mine.map(agent => <AgentChip key={agent.key} agent={agent} c={c} open={actions.openAgent}/>)}
  </View>;
}

type LoopRole = "target"|"source"|"last-source"|"pass"|null;

// One station on the route: a marker on the rail, the queue in front of it, its checks
// and the tickets at it. The rail joins it to the next station, and stations in the
// rework loop draw a parallel dashed return rail back up to Coding.
function StationRow({station, last, now, c, agents, actions, limit, kindName, loopRole = null,
    loopTargetLabel = "Coding", loopHot = false, children}:{station:FlowStation;
    last:boolean; now:number; c:Colors; agents:Agents; actions:FlowActions; limit?:string; kindName?:string;
    loopRole?:LoopRole; loopTargetLabel?:string; loopHot?:boolean; children?:ReactNode}) {
  const signal = stationSignal(station);
  const queue = queueLine(station, now);
  const reason = reworkReason(station);
  const sourceHot = Boolean(reason && (signal.tone === "attention"));
  const refiredHere = stationType(station) === "software.build"
    ? station.tickets.filter(t => !t.offRoute && isRefired(t)).length
    : 0;
  const loopRailColor = loopHot ? c.statusWarning : PASS_BRASS;
  return <View style={{flexDirection:"row"}}>
    <View style={{width:18, alignItems:"center"}}>
      <View style={{width:12, height:12, borderRadius:6, marginTop:4,
        backgroundColor:signal.word === "Idle" ? "transparent" : tone(signal, c),
        borderWidth:1, borderColor:signal.word === "Idle" ? c.foregroundMuted : tone(signal, c)}}/>
      {!last && <View style={{flex:1, width:2, backgroundColor:c.surface2, marginTop:2}}/>}
    </View>
    <View style={{flex:1, paddingLeft:8, paddingBottom:16, paddingRight:loopRole ? 8 : 0}}>
      {!!queue && <Text style={{color:c.foregroundMuted, fontSize:12, marginBottom:2}}>▽ {queue}</Text>}
      <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"baseline"}}>
        <Text accessibilityRole="header" style={{color:c.foreground, fontSize:16, fontWeight:"700", marginRight:8}}>
          {station.label}</Text>
        <Text style={{color:tone(signal, c), marginRight:8}}>{signal.symbol} {signal.word}</Text>
        {!!limit && <Text style={{color:c.foregroundMuted, fontSize:12}}>{limit}</Text>}
      </View>
      {loopRole === "target" && (
        <Text style={{color:refiredHere > 0 ? c.statusWarning : passBrassText(c), fontSize:11, fontWeight:"600", marginTop:2}}>
          {refiredHere > 0
            ? `↩︎ ${refiredHere} refired ${refiredHere === 1 ? "order" : "orders"} back in ${station.label}`
            : `↩︎ Receives refires from failed gate or review`}
        </Text>
      )}
      {!!reason && (loopRole === "source" || loopRole === "last-source") && (
        <Text style={{color:sourceHot ? c.statusWarning : c.foregroundMuted, fontSize:11, fontWeight:sourceHot ? "600" : "400", marginTop:2}}>
          ↩︎ {reason} → back to {loopTargetLabel}
        </Text>
      )}
      <Checks checks={station.checks} c={c}/>
      {station.tickets.map(ticket => <TicketRow key={ticket.runId} ticket={ticket} station={station} now={now} c={c}
        agents={agents} actions={actions} kindName={kindName}/>)}
      {children}
    </View>
    {loopRole && (
      <View style={{width:14, alignItems:"center"}} aria-hidden={true}>
        <Text style={{
          color:loopRole === "target" || sourceHot ? loopRailColor : c.foregroundMuted,
          fontSize:11,
          fontWeight:"700",
          marginTop:2,
          opacity:loopRole === "pass" ? 0.35 : 0.9,
        }}>
          {loopRole === "target" ? "↖" : loopRole === "pass" ? "┆" : "↩︎"}
        </Text>
        {loopRole !== "last-source" && (
          <View style={{
            flex:1,
            width:0,
            borderLeftWidth:1.5,
            borderStyle:"dashed",
            borderColor:loopHot ? c.statusWarning : c.border,
            marginTop:2,
          }}/>
        )}
      </View>
    )}
  </View>;
}

// The checks that run for a verified candidate, beside the main route rather than on it.
function Extended({target, c, kind, always = true}:{target:FlowTarget; c:Colors; kind?:string|null;
    always?:boolean}) {
  const checks = target.extended.checks;
  // On a kind's route, only that kind's tickets.
  const tickets = kind === undefined ? target.extended.tickets
    : target.extended.tickets.filter(ticket => (ticket.kind ?? null) === kind);
  if ((!checks.length || !always) && !tickets.length) return null;
  return <View style={{marginTop:10, padding:10, borderRadius:8, borderWidth:1, borderColor:c.surface2}}>
    <Text style={{color:c.foreground, fontWeight:"600"}}>↳ Extended checks</Text>
    <Text style={{color:c.foregroundMuted, fontSize:12}}>Run for a verified candidate, beside review.</Text>
    <Checks checks={checks} c={c}/>
    {tickets.map(ticket => <View key={ticket.runId} style={{marginTop:6}}>
      <Text style={{color:ticket.passed ? c.foregroundMuted : c.statusWarning, fontSize:13}}>
        {ticket.passed ? "✓ Passed" : "■ Failed" + (ticket.failedCheck ? " at " + ticket.failedCheck : "")}
        {" · "}{ticket.title}{ticket.issueRef ? " " + ticket.issueRef : ""}</Text>
    </View>)}
    {!tickets.length && <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:4}}>
      No extended results are recorded for tickets on the route.</Text>}
  </View>;
}

function stationLoopRole(rework:ReturnType<typeof routeReworkSummary>, index:number, station:FlowStation):LoopRole {
  if (!rework.hasLoop || index < rework.buildIndex || index > rework.lastSourceIndex) return null;
  if (index === rework.buildIndex) return "target";
  if (index === rework.lastSourceIndex) return "last-source";
  return reworkReason(station) ? "source" : "pass";
}

// One kind's route, each of its orders drawn once. The deployed list follows a route that
// has no deployment station of its own; the extended checks sit beside its verification.
function RouteBlock({route, target, first, now, c, agents, actions, limits}:{route:FlowRoute; target:FlowTarget;
    first:boolean; now:number; c:Colors; agents:Agents; actions:FlowActions; limits:Record<string, string>}) {
  const deploys = route.stations.some(station => stationType(station) === "software.deploy");
  const deployed = deployedAfter(route, target.deployed.tickets);
  const tail = !deploys && (deployed.length > 0 || (first && target.deployed.checks.length > 0));
  const orders = route.stations.reduce((sum, station) => sum + station.tickets.length, 0) + deployed.length;
  const rework = routeReworkSummary(route.stations);
  const loopHot = rework.refiredCount > 0 || rework.atRiskCount > 0;
  return <View style={{marginTop:first ? 0 : 8, paddingTop:first ? 0 : 12, borderTopWidth:first ? 0 : 1,
      borderTopColor:c.surface2}}>
    <Text accessibilityRole="header" style={{color:c.foreground, fontSize:17, fontWeight:"700", marginBottom:8}}>
      {route.name}{route.kind ? " route" + (route.version ? " · v" + route.version : "") : ""}
      <Text style={{color:c.foregroundMuted, fontSize:12, fontWeight:"400"}}>
        {" · " + orders + (orders === 1 ? " order" : " orders")}</Text></Text>
    {route.stations.map((station, index) => <StationRow key={station.id} station={station} now={now} c={c}
        agents={agents} actions={actions} limit={limits[stationType(station) ?? ""]} kindName={route.name}
        loopRole={stationLoopRole(rework, index, station)} loopTargetLabel={rework.targetLabel} loopHot={loopHot}
        last={index === route.stations.length - 1 && !tail}>
      {stationType(station) === "software.verify" &&
        <Extended target={target} c={c} kind={route.kind} always={first}/>}
    </StationRow>)}
    {tail && <StationRow station={{id:"deployed", label:"Deployed", checks:first ? target.deployed.checks : [],
        tickets:deployed}} last now={now} c={c} agents={agents} actions={actions} kindName={route.name}/>}
  </View>;
}

// The kinds in use, as chips: All, then each kind with how many orders it holds. A chip
// with a stopped order or a decision says so with a symbol, not colour alone.
function KindChips({routes, deployed, chosen, choose, c}:{routes:readonly FlowRoute[];
    deployed:readonly FlowTicket[]; chosen:string|null; choose:(key:string|null)=>void; c:Colors}) {
  const shown = shownRoutes(routes, chosen);
  const active = shown.length === 1 && routes.length > 1 ? routeKey(shown[0]) : null;
  return <View accessibilityRole="tablist" style={{flexDirection:"row", flexWrap:"wrap", marginBottom:8}}>
    {kindChips(routes, deployed).map(chip => {
      const selected = chip.key === active;
      const mark = attention(chip);
      return <Pressable key={chip.key ?? "all"} accessibilityRole="tab" accessibilityState={{selected}}
        onPress={() => choose(chip.key)}
        accessibilityLabel={chip.label + ", " + chip.count + (chip.count === 1 ? " order" : " orders") +
          (chip.stopped ? ", " + chip.stopped + " stopped" : "") +
          (chip.decisions ? ", " + chip.decisions + " waiting for you" : "")}
        style={({pressed}) => ({minHeight:44, minWidth:44, justifyContent:"center", paddingHorizontal:12, borderRadius:22,
          marginRight:8, marginTop:6, backgroundColor:selected ? c.surface2 : "transparent",
          borderWidth:1, borderColor:selected ? c.foregroundMuted : c.surface2, opacity:pressed ? 0.72 : 1})}>
        <Text style={{color:chip.stopped || chip.decisions ? c.statusWarning : c.foreground,
          fontWeight:selected ? "700" : "400"}}>
          {(selected ? "● " : "") + chip.label + " · " + chip.count + mark}</Text>
      </Pressable>;
    })}
  </View>;
}

// What every repository draws on. Shown as in use over allowed, because a full limit is
// why the next task waits, and the owner should see that before asking why.
function Shared({shared, builder, c}:{shared:FlowShared; builder?:BuilderSummary; c:Colors}) {
  const coding = capacity(shared.coding.running + shared.coding.cleanup, shared.coding.limit);
  const builderCap = capacity(shared.builder.checking.length, shared.builder.limit);
  const prs = capacity(shared.prs.open, shared.prs.limit);
  const starts = capacity(shared.starts.today, shared.starts.limit);
  const livePulse = builderPulse(builder);
  const liveLabel = livePulse ? builderPulseLabel(livePulse) : null;
  const line = (label:string, value:string, full:boolean, note?:string) =>
    <View key={label} style={{flexDirection:"row", flexWrap:"wrap", alignItems:"baseline", marginTop:4}}>
      <Text style={{color:c.foreground, marginRight:8, flexShrink:1}}>{label}</Text>
      <Text style={{color:full ? c.statusWarning : c.foregroundMuted, fontWeight:"600", marginRight:8}}>{value}</Text>
      {!!note && <Text style={{color:c.foregroundMuted, fontSize:12, flexShrink:1}}>{note}</Text>}
    </View>;
  return <View style={{backgroundColor:c.surface1, borderRadius:12, padding:14, marginBottom:12,
      borderWidth:1, borderColor:c.border}}>
    <Text style={{color:c.foreground, fontSize:16, fontWeight:"700"}}>Shared capacity</Text>
    <Text style={{color:c.foregroundMuted, fontSize:12, flexShrink:1}}>Managed order up limits across enrolled repos.</Text>
    {!!shared.hold && <Text accessibilityRole="alert" style={{color:c.statusWarning, marginTop:6, flexShrink:1}}>
      ■ Execution on hold: {shared.hold}</Text>}
    {line("Managed coding", coding.label, coding.full,
      shared.coding.cleanup ? shared.coding.cleanup + " finishing cleanup" : undefined)}
    {line("Managed builder", builderCap.label, builderCap.full,
      [shared.builder.checking.map(run => (run.issueRef || run.runId.slice(0, 8)) + " in " + run.target).join(", "),
        shared.builder.waiting ? shared.builder.waiting + " waiting" : ""].filter(Boolean).join(" · ") || undefined)}
    {line("order up pull requests open", prs.label, prs.full)}
    {line("Starts today (UTC)", starts.label, starts.full)}
    {!!livePulse && !!liveLabel && (
      <View style={{marginTop:8, paddingTop:8, borderTopWidth:1, borderTopColor:c.border}}>
        <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.6}}>
          <Text style={{color:passBrassText(c)}}>LIVE HOST</Text> · INCLUDING AD-HOC
        </Text>
        <Text accessibilityLabel={builderPulseA11y(livePulse)}
            style={{color:livePulse.blocked ? c.statusWarning : liveLabel === "idle" ? c.foregroundMuted : c.foreground,
            fontSize:12.5, fontWeight:"600", marginTop:2}}>
          {liveLabel === "idle" ? "Builder idle" : liveLabel}
        </Text>
      </View>
    )}
  </View>;
}

// Checks that run on the base branch, not for one task. A failing base branch stops
// every task, so its health sits beside the route.
function Line({line, now, c}:{line:readonly LineCheck[]; now:number; c:Colors}) {
  if (!line.length) return null;
  return <View style={{backgroundColor:c.surface1, borderRadius:12, padding:14, marginBottom:12}}>
    <Text style={{color:c.foreground, fontSize:16, fontWeight:"700"}}>Base branch checks</Text>
    <Text style={{color:c.foregroundMuted, fontSize:12}}>Run on the branch head, not for one task.</Text>
    {line.map(check => {
      const last = check.last;
      const signal = last ? ticketSignal(last) : null;
      const when = last ? age(last.updated, now) : null;
      return <View key={check.id} style={{marginTop:8}}>
        <Text style={{color:c.foreground}}>{check.name}
          <Text style={{color:c.foregroundMuted, fontSize:12}}> · {check.triggers.join(", ")}
            {check.runnable ? "" : " · declared, no command"}</Text></Text>
        <Text style={{color:signal ? tone(signal, c) : c.foregroundMuted, fontSize:12}}>
          {last && signal ? signal.symbol + " " + signal.word +
            (last.failedCheck ? " at " + last.failedCheck : "") + (when ? " · " + when + " ago" : "")
            : "Not run by order up yet"}</Text>
      </View>;
    })}
  </View>;
}

// Open tracker work with no run: the inventory in front of the route.
function Inventory({project, c, agents, openAgent}:{project:OrderUpProject|undefined; c:Colors;
    agents:Agents; openAgent?:(id:string)=>void}) {
  const [open, setOpen] = useState(false);
  const rows = notQueued(project?.workstreams ?? []);
  if (!project) return null;
  const threads = rows.flatMap(row => agentsOf(null, agents, row.issueRef));
  return <View style={{flexDirection:"row"}}>
    <View style={{width:18, alignItems:"center"}}>
      <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>▽</Text>
      <View style={{flex:1, width:2, backgroundColor:c.surface2, marginTop:2}}/>
    </View>
    <View style={{flex:1, paddingLeft:8, paddingBottom:16}}>
      <Pressable accessibilityRole="button" accessibilityState={{expanded:open}} onPress={() => setOpen(!open)}
        style={({pressed}) => ({minHeight:44, justifyContent:"center", opacity:pressed ? 0.72 : 1})}
        accessibilityLabel={rows.length + " open in " + project.label + ", not queued"}>
        <Text style={{color:c.foreground, fontWeight:"600"}}>
          Not queued · {rows.length} open in {project.label} {open ? "▾" : "▸"}</Text>
        <Text style={{color:c.foregroundMuted, fontSize:12}}>
          Tracker work outside order up{threads.length ? " · " + threads.length + " hand-run " +
            (threads.length === 1 ? "thread" : "threads") : ""}. order up has not verified it.</Text>
      </Pressable>
      {open && rows.map(row => <View key={row.issueRef!} style={{marginTop:6}}>
        <Text style={{color:c.foreground}}>{row.title} <Text style={{color:c.foregroundMuted, fontSize:12}}>
          {row.issueRef} · {row.status}</Text></Text>
        {agentsOf(null, agents, row.issueRef).map(agent =>
          <AgentChip key={agent.key} agent={agent} c={c} open={openAgent}/>)}
      </View>)}
    </View>
  </View>;
}

// Honest ad-hoc flow rail for projects that have no .order-up.toml config file.
function AdHocFlowRail({c, label, detail}:{c:Colors; label:string; detail:string}) {
  const steps = ["Coding (Paseo)", "Gate (lab-gate)", "Manual PR"];
  return <View style={{marginBottom:12, padding:12, borderRadius:10, backgroundColor:c.surface1,
      borderWidth:1, borderColor:c.border}}>
    <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginBottom:6}}>
      <View style={{marginRight:8, marginBottom:2}}>
        <PassTag label="AD-HOC · NO .ORDER-UP.TOML" c={c}/>
      </View>
      <Text style={{color:c.foreground, fontSize:14, fontWeight:"700"}}>{label}</Text>
    </View>
    <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:2}}>
      {steps.map((step, idx) => <View key={step} style={{flexDirection:"row", alignItems:"center", marginVertical:2}}>
        {idx > 0 && <Text style={{color:c.border, fontSize:11, marginHorizontal:4}}>→</Text>}
        <View style={{paddingHorizontal:8, paddingVertical:3, borderRadius:6, borderWidth:1,
            borderStyle:"dashed", borderColor:c.border, backgroundColor:c.surface2}}>
          <Text style={{color:c.foreground, fontSize:11, fontWeight:"600"}}>{step}</Text>
        </View>
      </View>)}
    </View>
    <Text style={{color:passBrassText(c), fontSize:11, fontWeight:"600", marginTop:6}}>
      ↩︎ Failed gate or review sends work back to Coding
    </Text>
    <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:6}}>{detail}</Text>
  </View>;
}

function AdHocProjectPanel({project, attentionCards, inFlightRows, builder, c, openAgent}:{
  project:ProjectTile;
  attentionCards:readonly AttentionCard[];
  inFlightRows:readonly InFlightRow[];
  builder?:BuilderSummary;
  c:Colors;
  openAgent?:(id:string)=>void;
}) {
  const norm = (s:string) => s.toLowerCase().replace(/[^a-z0-9]/g, "");
  const keyTok = norm(project.key);
  const labelTok = norm(project.label);
  const matchesProject = (candidate:string|null|undefined) => {
    if (!candidate) return false;
    const repo = candidate.includes("/") ? candidate.slice(candidate.lastIndexOf("/") + 1) : candidate;
    const tokens = [norm(candidate), norm(repo)].filter(Boolean);
    return tokens.some(p => (keyTok.length > 0 && p === keyTok) || (labelTok.length > 0 && p === labelTok));
  };
  const recentGates = (builder?.recentGates ?? []).filter(g => matchesProject(g.project));
  return <View>
    <AdHocFlowRail
      c={c}
      label={project.label}
      detail="This project does not declare .order-up.toml or enroll in projects.toml, so it does not use the automated Refit route. Work runs directly in Paseo and lab-gate."
    />
    <View style={{backgroundColor:c.surface1, borderRadius:12, padding:14, marginBottom:12,
        borderWidth:1, borderColor:c.border}}>
      <Text accessibilityRole="header" style={{color:c.foreground, fontSize:15, fontWeight:"700", marginBottom:6}}>
        Live ad-hoc activity
      </Text>
      {attentionCards.length === 0 && inFlightRows.length === 0 && recentGates.length === 0 && (
        <Text style={{color:c.foregroundMuted, fontSize:13}}>
          No active threads or recent builder gates for {project.label}.
        </Text>
      )}
      {attentionCards.map(card => <Pressable key={card.key}
          accessibilityRole={card.agentId && openAgent ? "button" : undefined}
          disabled={!card.agentId || !openAgent}
          onPress={() => { if (card.agentId && openAgent) openAgent(card.agentId); }}
          style={({pressed}) => ({marginTop:8, minHeight:44, padding:10, borderRadius:8, backgroundColor:HEAT_LAMP_TINT,
            borderWidth:1, borderColor:c.statusWarning, borderLeftWidth:3, borderLeftColor:c.statusWarning,
            opacity:card.agentId && openAgent && pressed ? 0.72 : 1})}>
        <Text style={{color:c.statusWarning, fontSize:12, fontWeight:"700"}}>
          ! {card.badgeLabel}{card.ageText ? " · " + card.ageText : ""}
        </Text>
        <Text style={{color:c.foreground, fontSize:13, fontWeight:"600", marginTop:2}}>{card.title}</Text>
        <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>
          {card.reason}{card.agentId && openAgent ? " · Open thread ›" : ""}
        </Text>
      </Pressable>)}
      {inFlightRows.map(row => <Pressable key={row.key}
          accessibilityRole={row.agentId && openAgent ? "button" : undefined}
          disabled={!row.agentId || !openAgent}
          onPress={() => { if (row.agentId && openAgent) openAgent(row.agentId); }}
          style={({pressed}) => ({marginTop:8, minHeight:44, padding:10, borderRadius:8, backgroundColor:c.surface2,
            borderWidth:1, borderColor:c.border, borderLeftWidth:3, borderLeftColor:c.accent,
            opacity:row.agentId && openAgent && pressed ? 0.72 : 1})}>
        <Text style={{color:c.accent, fontSize:12, fontWeight:"700"}}>
          ▶ {row.statusLabel}{row.ageText ? " · " + row.ageText : ""}
        </Text>
        <Text style={{color:c.foreground, fontSize:13, fontWeight:"600", marginTop:2}}>{row.title}</Text>
        {!!row.detail && <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:2}}>{row.detail}</Text>}
      </Pressable>)}
      {recentGates.length > 0 && <View style={{marginTop:10, paddingTop:8, borderTopWidth:1, borderTopColor:c.border}}>
        <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"700", letterSpacing:0.6, marginBottom:4}}>
          RECENT BUILDER GATES
        </Text>
        {recentGates.slice(0, 5).map((g, idx) => <Text key={`${g.title}:${idx}`}
            style={{color:g.ok ? c.foregroundMuted : c.statusDanger, fontSize:12, marginTop:3}}>
          {g.ok ? "✓" : "✗"} {g.outcome} · {g.title}
          {!g.ok ? " (↩︎ returns to Coding)" : ""}
        </Text>)}
      </View>}
    </View>
  </View>;
}

export function FlowMap({host, layout, c, projects, agents, actions:given, paseoProjects = [],
    paseoAttention = [], paseoInFlight = [], builder}:{host:PluginScreenProps["host"];
    layout:PluginScreenProps["layout"]; c:Colors; projects:readonly OrderUpProject[]; agents:Agents;
    actions:FlowActions; paseoProjects?:readonly ProjectTile[]; paseoAttention?:readonly AttentionCard[];
    paseoInFlight?:readonly InFlightRow[]; builder?:BuilderSummary}) {
  const ask = useRpc(orderUpFlow);
  const shown = useQuery({queryKey:["order-up.flow", host.id], queryFn:() => ask({}), refetchInterval:15000});
  const [chosen, setChosen] = useState<string|null>(null);
  const [adHocKey, setAdHocKey] = useState<string|null>(null);
  const [previewUnconfigured, setPreviewUnconfigured] = useState(false);
  const [kind, setKind] = useState<string|null>(null);
  // The order whose detail is open, by its ticket's run. The map stays loaded behind it.
  const [order, setOrder] = useState<string|null>(null);
  const actions:FlowActions = {...given, openOrder:setOrder};
  const data = shown.data;
  if (order) return <OrderDetailView runId={order} host={host} compact={layout.compact} c={c} back={() => setOrder(null)}/>;
  const now = Date.now();
  if (shown.error) {
    return <View style={{backgroundColor:c.surface1, borderRadius:12, padding:14}}>
      <Text accessibilityRole="alert" style={{color:c.foreground}}>{(shown.error as Error).message}</Text>
      <Action label="Reconnect" c={c} press={() => {void shown.refetch();}}/></View>;
  }
  if (!data) return <Text style={{color:c.foregroundMuted}}>Reading the flow…</Text>;
  const adHocProjects = unconfiguredPaseoProjects(paseoProjects, data.targets);
  const target = firstTarget(data.targets, chosen);
  const activeAdHoc = adHocKey
    ? adHocProjects.find(p => p.key === adHocKey) ?? null
    : !target
      ? adHocProjects[0] ?? null
      : null;
  if (!target && !activeAdHoc) {
    return <Text style={{color:c.foregroundMuted}}>No repository is enrolled in order up.</Text>;
  }
  const shared = <Shared shared={data.shared} builder={builder} c={c}/>;

  const selector = <View style={{marginBottom:8}}>
    <View style={{flexDirection:"row", flexWrap:"wrap"}}>
      {data.targets.map(item => {
        const counts = load(item);
        const mark = attention(counts);
        const cfgState = targetConfigState(item);
        const selected = !activeAdHoc && target?.id === item.id;
        return <Pressable key={item.id} accessibilityRole="button"
          accessibilityState={{selected}}
          onPress={() => {setAdHocKey(null); setChosen(item.id); setKind(null); setPreviewUnconfigured(false);}}
          accessibilityLabel={item.name + ", " + counts.inFlight + " in flight" +
            (counts.stopped ? ", " + counts.stopped + " stopped" : "") +
            (counts.decisions ? ", " + counts.decisions + " waiting for you" : "") +
            (cfgState === "unconfigured" ? ", no .order-up.toml config" : "")}
          style={({pressed}) => ({minHeight:44, justifyContent:"center", paddingHorizontal:12, borderRadius:8,
            marginRight:8, marginTop:6, backgroundColor:selected ? c.surface2 : "transparent",
            borderWidth:1, borderStyle:cfgState === "unconfigured" ? "dashed" : "solid",
            borderColor:selected ? c.accent : c.surface2, opacity:pressed ? 0.72 : 1})}>
          <Text style={{color:counts.stopped || counts.decisions ? c.statusWarning : c.foreground}}>
            {item.name}{counts.inFlight ? " · " + counts.inFlight : ""}{mark}
            {cfgState === "unconfigured" ? " · no config" : ""}</Text>
        </Pressable>;
      })}
    </View>
    {adHocProjects.length > 0 && <View style={{flexDirection:"row", flexWrap:"wrap", alignItems:"center", marginTop:6}}>
      <Text style={{color:c.foregroundMuted, fontSize:11, fontWeight:"600", marginRight:6, marginTop:4}}>
        Ad-hoc (no .order-up.toml):
      </Text>
      {adHocProjects.map(proj => {
        const selected = activeAdHoc?.key === proj.key;
        const activeCount = proj.stoppedCount + proj.decisionCount + proj.movingCount + proj.waitingCount;
        return <Pressable key={proj.key} accessibilityRole="button" accessibilityState={{selected}}
          onPress={() => {setAdHocKey(proj.key); setKind(null);}}
          style={({pressed}) => ({minHeight:44, justifyContent:"center", paddingHorizontal:12, borderRadius:8,
            marginRight:6, marginTop:4, backgroundColor:selected ? c.surface2 : "transparent",
            borderWidth:1, borderStyle:"dashed", borderColor:selected ? PASS_BRASS : c.border,
            opacity:pressed ? 0.72 : 1})}>
          <Text style={{color:proj.stoppedCount || proj.decisionCount ? c.statusWarning : selected ? c.foreground : c.foregroundMuted, fontSize:12}}>
            {proj.label}{activeCount > 0 ? " · " + activeCount : ""}</Text>
        </Pressable>;
      })}
    </View>}
  </View>;

  if (activeAdHoc) {
    const projectAttention = paseoAttention.filter(card => card.projectKey === activeAdHoc.key);
    const projectInFlight = paseoInFlight.filter(row => row.projectKey === activeAdHoc.key);
    const panel = <AdHocProjectPanel project={activeAdHoc} attentionCards={projectAttention}
      inFlightRows={projectInFlight} builder={builder} c={c} openAgent={actions.openAgent}/>;
    return <View>
      {selector}
      {layout.compact ? <>{panel}{shared}</>
        : <View style={{flexDirection:"row", alignItems:"flex-start"}}>
            <View style={{flex:3, minWidth:0, marginRight:12}}>{panel}</View>
            <View style={{flex:2, minWidth:0}}>{shared}</View>
          </View>}
      <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:10}}>
        Read {new Date(data.observed).toLocaleTimeString()}
        {shown.isFetching ? " · refreshing…" : ""} · refreshes every 15 seconds</Text>
    </View>;
  }

  const activeTarget = target!;
  const configState = targetConfigState(activeTarget);
  const targetLoad = load(activeTarget);
  // Keyed by station type, so a kind whose stations have other ids still shows its limit.
  const limits:Record<string, string> = {
    "software.build":"sessions " + capacity(data.shared.coding.running + data.shared.coding.cleanup,
      data.shared.coding.limit).label,
    "software.verify":"builder " + capacity(data.shared.builder.checking.length, data.shared.builder.limit).label,
    "software.publish":"open " + capacity(data.shared.prs.open, data.shared.prs.limit).label,
  };
  const inventory = <Inventory project={projects.find(project => project.key === activeTarget.project)} c={c}
    agents={agents} openAgent={actions.openAgent}/>;
  // A controller with kinds sends routes: each order once, under its kind. One from
  // before kinds sends only today's route, which is drawn as it always was.
  const routes = drawnRoutes(activeTarget);
  const legacyRework = routeReworkSummary(activeTarget.stations);
  const legacyLoopHot = legacyRework.refiredCount > 0 || legacyRework.atRiskCount > 0;
  const route = routes ? <View>
    {inventory}
    {shownRoutes(routes, kind).map((item, index) => <RouteBlock key={routeKey(item)} route={item}
      target={activeTarget} first={index === 0} now={now} c={c} agents={agents} actions={actions} limits={limits}/>)}
  </View> : <View>
    {inventory}
    {activeTarget.stations.map((station, index) => <StationRow key={station.id} station={station} now={now} c={c}
        agents={agents} actions={actions} limit={limits[stationType(station) ?? ""]}
        loopRole={stationLoopRole(legacyRework, index, station)} loopTargetLabel={legacyRework.targetLabel}
        loopHot={legacyLoopHot}
        last={index === activeTarget.stations.length - 1 && !activeTarget.deployed.checks.length && !activeTarget.deployed.tickets.length}>
      {stationType(station) === "software.verify" && <Extended target={activeTarget} c={c}/>}
    </StationRow>)}
    {(activeTarget.deployed.checks.length > 0 || activeTarget.deployed.tickets.length > 0) &&
      <StationRow station={{id:"deployed", label:"Deployed", checks:activeTarget.deployed.checks, tickets:activeTarget.deployed.tickets}}
        last now={now} c={c} agents={agents} actions={actions}/>}
  </View>;
  const line = <Line line={activeTarget.line} now={now} c={c}/>;
  const hideHollowRoute = configState === "unconfigured" && targetLoad.inFlight === 0 && !previewUnconfigured;
  const routeCard = hideHollowRoute ? <View>
    {inventory}
    <Text style={{color:c.foregroundMuted, fontSize:13}}>
      Automated Refit verification is inactive until this repository commits a <Text style={{fontWeight:"700", color:c.foreground}}>.order-up.toml</Text> stage manifest.
    </Text>
    <Action label="Preview default Refit route ▸" c={c} press={() => setPreviewUnconfigured(true)}/>
  </View> : <View>
    {configState === "unconfigured" && (
      <View style={{flexDirection:"row", justifyContent:"space-between", alignItems:"center", marginBottom:8}}>
        <Text style={{color:c.statusWarning, fontSize:12, fontWeight:"600"}}>
          Default Refit route preview (requires .order-up.toml to verify)
        </Text>
        {targetLoad.inFlight === 0 && (
          <Pressable
            accessibilityRole="button"
            onPress={() => setPreviewUnconfigured(false)}
            style={({pressed}) => ({minHeight:44, justifyContent:"center", paddingHorizontal:8, opacity:pressed ? 0.72 : 1})}
          >
            <Text style={{color:c.accent, fontSize:12, fontWeight:"600"}}>Hide ▴</Text>
          </Pressable>
        )}
      </View>
    )}
    {route}
  </View>;

  return <View>
    {selector}
    <Text style={{color:c.foregroundMuted, fontSize:12, marginBottom:12}}>
      {[activeTarget.repository, activeTarget.branch].filter(Boolean).join(" · ")}
      {activeTarget.checksRead ? " · checks read " + new Date(activeTarget.checksRead).toLocaleString() : " · no .order-up.toml read"}</Text>
    {configState === "unconfigured" ? (
      <AdHocFlowRail
        c={c}
        label={activeTarget.name}
        detail={activeTarget.checksError ?? "Add .order-up.toml to declare quick & verification checks and activate the automated Refit route."}
      />
    ) : (
      <>
        {!!activeTarget.checksError && <Text accessibilityRole="alert" style={{color:c.statusWarning, marginBottom:12}}>
          ? Checks unknown: {activeTarget.checksError}</Text>}
        {!!routes && showsChips(kindChips(routes, activeTarget.deployed.tickets)) &&
          <KindChips routes={routes} deployed={activeTarget.deployed.tickets} chosen={kind} choose={setKind} c={c}/>}
        <StationSummaryRail
          stations={routes ? (shownRoutes(routes, kind)[0]?.stations ?? activeTarget.stations) : activeTarget.stations}
          now={now}
          c={c}/>
      </>
    )}
    {/* On a phone the route comes before the base branch checks, so a stopped ticket is
        on the first screen. The limits stay above it: they say why the route waits. */}
    {layout.compact ? <>{shared}
        <View style={{backgroundColor:c.surface1, borderRadius:12, padding:14, marginBottom:12}}>{routeCard}</View>
        {line}</>
      : <View style={{flexDirection:"row", alignItems:"flex-start"}}>
          <View style={{flex:3, minWidth:0, backgroundColor:c.surface1, borderRadius:12, padding:14, marginRight:12}}>{routeCard}</View>
          <View style={{flex:2, minWidth:0}}>{shared}{line}</View>
        </View>}
    <Text style={{color:c.foregroundMuted, fontSize:12, marginTop:10}}>
      {activeTarget.stoppedByOwner ? activeTarget.stoppedByOwner + (activeTarget.stoppedByOwner === 1 ? " run" : " runs") +
        " stopped by you in the last 7 days · " : ""}Read {new Date(data.observed).toLocaleTimeString()}
      {shown.isFetching ? " · refreshing…" : ""} · refreshes every 15 seconds</Text>
  </View>;
}
