import {useMemo, useState} from "react";
import {Pressable, ScrollView, Text, View} from "react-native";
import {useRpc, type PluginScreenProps} from "@getpaseo/plugin/client";
import {ExternalLink} from "@getpaseo/plugin/client/ui";
import {useQuery, useMutation} from "@tanstack/react-query";
import {orderUpSnapshot, orderUpDiscuss, orderUpIntake, responsibility, type DecisionNode} from "../shared/decisions";
import {kitchenRpc} from "../shared/contracts";
import {DeliveryPanel} from "./delivery";
import {SystemReport} from "./system-report";
import {layoutGraph} from "./dependencies";
import {HEAT_LAMP_TINT, passBrassText} from "./pass-ui";
import {openPaseoAgent} from "./web";

type Colors = PluginScreenProps["theme"]["colors"];
const statusNames:Record<string,string>={needs_call:"Needs your call",active:"Underway",blocked:"Waiting",
  backlog:"Planned",planned:"Planned",todo:"Ready",done:"Complete",cancelled:"Cancelled",incomplete:"Incomplete",
  open:"Open PR",merged:"Merged",closed:"Closed",draft:"Draft",observed:"Report",unknown:"Status unavailable"};
function stepStatus(row:DecisionNode) {
  if (row.discussedAt) return "In discussion";
  return statusNames[row.status]||row.status;
}
function colorOf(status:string,c:Colors) {
  if (status==="needs_call" || status==="blocked") return c.statusWarning;
  if (status==="done" || status==="merged") return c.statusSuccess;
  if (["active","incomplete","open"].includes(status)) return c.accent;
  return c.foregroundMuted;
}
function Button({label,press,c,disabled=false}:{label:string;press:()=>void;c:Colors;disabled?:boolean}) {
  return <Pressable accessibilityRole="button" accessibilityState={{disabled}} disabled={disabled} onPress={press}
    style={({pressed})=>({alignSelf:"flex-start",justifyContent:"center",minHeight:44,minWidth:44,paddingHorizontal:12,
      borderRadius:8,backgroundColor:c.surface2,borderWidth:1,borderColor:c.border,marginRight:6,marginVertical:4,
      opacity:disabled?0.5:pressed?0.72:1})}>
    <Text style={{color:c.foreground,fontWeight:"600"}}>{label}</Text></Pressable>;
}
function Meter({value,c}:{value:[number,number];c:Colors}) {
  const [completed,total]=value;
  return <View accessibilityLabel={completed+" of "+total+" complete"} style={{marginTop:6}}>
    <View style={{height:4,backgroundColor:c.surface2,borderRadius:2,overflow:"hidden"}}>
      <View style={{height:4,backgroundColor:c.accent,width:`${Math.min(100,100*completed/Math.max(1,total))}%`}}/>
    </View>
  </View>;
}
function GraphGroup({group,c,select}:{group:ReturnType<typeof layoutGraph>[number];c:Colors;select:(n:DecisionNode)=>void}) {
  const [centers,setCenters]=useState<Record<string,number>>({});
  const gutter=group.lanes ? 14+group.lanes*9 : 0;
  return <View style={{marginBottom:10}}>
    {group.cyclic && <Text style={{color:c.statusWarning}}>Dependency cycle · see prerequisites in step details</Text>}
    {group.nodes.map(row=>{
      const shade=row.discussedAt?c.accent:colorOf(row.status,c);
      const state=row.childActive?"Active substeps":stepStatus(row);
      return <Pressable key={row.key} accessibilityRole="button" accessibilityLabel={row.title+", "+state}
        onLayout={e=>{const {y,height}=e.nativeEvent.layout; const center=y+height/2;
          setCenters(old=>old[row.key]===center?old:{...old,[row.key]:center});}}
        onPress={()=>select(row)} style={({pressed})=>({marginLeft:gutter,marginVertical:3,minHeight:66,
          paddingVertical:10,paddingHorizontal:13,borderLeftWidth:3,borderLeftColor:shade,
          borderWidth:1,borderColor:c.border,borderRadius:7,backgroundColor:c.surface1,
          opacity:pressed?0.72:1})}>
        <View style={{flexDirection:"row",justifyContent:"space-between",alignItems:"center",gap:6}}>
          <Text style={{fontSize:12,color:c.foregroundMuted,flexShrink:1}}>{row.label}</Text>
          <Text style={{fontSize:12,color:shade,fontWeight:"600"}}>{state}</Text>
        </View>
        <Text style={{color:c.foreground,fontWeight:"600",fontSize:16,marginTop:3}}>{row.title}</Text>
        {row.progress && <><Text style={{color:c.foregroundMuted,marginTop:5}}>{row.progress[0]} / {row.progress[1]} batches</Text>
          <Meter value={row.progress} c={c}/></>}
      </Pressable>;
    })}
    {group.edges.map(({from,to,lane})=>{
      const y1=centers[group.nodes[from].key], y2=centers[group.nodes[to].key];
      if (y1===undefined||y2===undefined||y2<=y1) return null;
      const x=gutter-10-9*lane;
      return <View pointerEvents="none" key={from+"-"+to} style={{position:"absolute",left:x,top:y1,
        height:y2-y1,width:gutter-x,borderWidth:1.5,borderRightWidth:0,borderColor:c.foregroundMuted,borderTopLeftRadius:4,borderBottomLeftRadius:4}}>
        <View style={{position:"absolute",bottom:-3,right:1,width:5,height:5,
          borderTopWidth:1.5,borderRightWidth:1.5,borderColor:c.foregroundMuted,transform:[{rotate:"45deg"}]}}/>
      </View>;
    })}
  </View>;
}
function find(rows:DecisionNode[],key:string):DecisionNode|undefined {
  for (const row of rows) { if (row.key===key) return row; const child=find(row.children,key); if(child) return child; }
}
export function Workstreams(props:PluginScreenProps) {
  return <Board key={props.host.id} {...props}/>;
}
function Board({host,theme,layout,navigation,params}:PluginScreenProps) {
  const c=theme.colors;
  const snapshot=useRpc(orderUpSnapshot), discuss=useRpc(orderUpDiscuss), detailRpc=useRpc(kitchenRpc);
  const intake=useRpc(orderUpIntake);
  const [history,setHistory]=useState<string[]>(params?.step?[params.step]:[]);
  const [expanded,setExpanded]=useState(false);
  const [streamKey,setStream]=useState<string>();
  const [filter,setFilter]=useState<"active"|"closed"|"all">("active");
  const [allSteps,showAllSteps]=useState(false);
  const [showReports,setReports]=useState(false);
  const [showPlan,setShowPlan]=useState(false);
  const selected=history[history.length-1];
  const query=useQuery({queryKey:["order-up-board",host.id],queryFn:()=>snapshot({}),refetchInterval:30000,refetchOnMount:"always",refetchOnWindowFocus:"always",retry:1});
  const currentStream=query.data?.streams.find(s=>s.key===streamKey);
  const groups=useMemo(()=>{
    const keys=new Set(allSteps ? currentStream?.keys : currentStream?.activeKeys);
    return layoutGraph((query.data?.nodes||[]).filter(row=>keys.has(row.key)));
  },[query.data,currentStream,allSteps]);
  const node=selected&&query.data ? find(query.data.nodes,selected) : undefined;
  const issueId=node?.issueId;
  const detail=useQuery({queryKey:["order-up-detail",host.id,issueId],enabled:!!issueId,
    queryFn:()=>detailRpc({action:"detail",issue_id:issueId!}),refetchInterval:30000,retry:1});
  const chat=useMutation({
    mutationFn:async ({key,reading,agentId}: {key:string;reading?:string;agentId?:string})=>{
      const thread=agentId ? {agentId} : await discuss({key,reading,plan:query.data!.plan});
      if (navigation) navigation.openAgent({agentId:thread.agentId,serverId:host.id});
      else {
        try {
          await openPaseoAgent(host.id,thread.agentId);
        } catch {
          throw new Error("Could not open the chat. Reopen Order Up in Paseo and try again.");
        }
      }
      return thread;
    },
  });
  const title={fontSize:24,fontWeight:"700" as const,color:c.foreground};
  const section={fontSize:16,fontWeight:"600" as const,color:c.foreground,marginTop:16,marginBottom:6};
  const muted={color:c.foregroundMuted,fontSize:13};
  const select=(row:DecisionNode)=>{chat.reset();setExpanded(false);setHistory(h=>[...h,row.key]);};
  const back=()=>{chat.reset();setExpanded(false);setHistory(h=>h.slice(0,-1));};
  const items=query.data?.nodes||[];
  const streams=query.data?.streams||[];
  const matchesFilter=(status:string, view:typeof filter)=>
    view==="all" || status===view || (view==="active" && status==="needs_call");
  const visible=streams.filter(s=>matchesFilter(s.status,filter));
  const reports=items.filter(r=>r.kind==="report").sort((a,b)=>(b.date||"").localeCompare(a.date||"")).slice(0,7);
  const previousReport=node?.kind==="report" ? reports.find(r=>r.date && node.date && r.date < node.date) : undefined;
  const call=(currentStream?.callKeys||[]).map(key=>find(items,key)).filter((row):row is DecisionNode=>!!row);
  const discussed=call.filter(row=>row.discussedAt);
  const waiting=call.filter(row=>!row.discussedAt);
  const updated=query.data?new Date(query.data.observed).toLocaleTimeString([], {hour:"2-digit",minute:"2-digit"}):"";
  const related=(rows:DecisionNode[])=>rows.map(r=><Button key={r.key} c={c} label={r.label+" · "+r.title} press={()=>select(r)}/>);
  return <ScrollView key={selected||"map"} style={{flex:1,backgroundColor:c.surface0}}
    contentContainerStyle={{padding:layout.compact?14:24,paddingBottom:60}}>
    <View style={{width:"100%",maxWidth:1050,alignSelf:"center"}}>
      {!selected && (streamKey || showReports) && <Button label="‹ Workstreams" c={c} press={()=>{setStream(undefined);setReports(false);}}/>}
      {!!selected && <Button label={history.length>1?"‹ Previous step":showReports?"‹ System status":currentStream?"‹ "+currentStream.title:"‹ Workstreams"} c={c} press={back}/>}
      {!!query.error && <Text accessibilityRole="alert" style={{color:c.statusWarning}}>Refresh failed. {query.data?"Showing the last snapshot.":query.error.message}</Text>}
      <View style={{flexDirection:"row",justifyContent:"space-between",alignItems:"center",marginBottom:6}}>
        <Text style={{color:c.foregroundMuted,fontSize:12}}>{updated?"Snapshot "+updated:"Connecting to the builder…"}</Text>
        <Pressable accessibilityRole="button" accessibilityLabel="Refresh workstreams"
          accessibilityState={{disabled: query.isFetching}} disabled={query.isFetching}
          hitSlop={8}
          onPress={()=>{void query.refetch();if(issueId)void detail.refetch();}}
          style={({pressed})=>({minHeight:44,justifyContent:"center",paddingHorizontal:12,borderRadius:7,borderWidth:1,borderColor:c.border,
            backgroundColor:"transparent",opacity:query.isFetching?0.5:pressed?0.72:1})}>
          <Text style={{color:c.foregroundMuted,fontSize:12,fontWeight:"600"}}>
            {query.isFetching?"Refreshing…":"Refresh"}
          </Text>
        </Pressable>
      </View>
      {query.data?.warning && <Text accessibilityRole="alert" style={{color:c.statusWarning}}>{query.data.warning}
        {query.data.roadmapObserved ? " Last read " + new Date(query.data.roadmapObserved).toLocaleString() : ""}</Text>}
      {query.data?.intakeWarning && <Text accessibilityRole="alert" style={{color:c.statusWarning}}>{query.data.intakeWarning}</Text>}
      {query.data?.discussionWarning && <Text accessibilityRole="alert" style={{color:c.statusWarning}}>{query.data.discussionWarning}</Text>}
      {selected ? node ? <>
        <Text style={muted}>{node.label}{node.kind==="reading" || node.kind==="report"?" · "+stepStatus(node):""}</Text>
        <Text accessibilityRole="header" style={title}>{node.title}</Text>
        {node.kind!=="reading" && node.kind!=="report" && <DeliveryPanel key={node.key} kind="item" id={node.key}
          issueRef={node.issueRef||node.key} boardState={node.discussedAt?"discussing":node.status}
          plan={query.data!.plan} c={c} hostId={host.id}/>}
        {node.discussedAt && <Text style={muted}>Last user reply · {new Date(node.discussedAt).toLocaleString()}. The decision is still open.</Text>}
        {!!responsibility(node) && node.kind!=="report" && <Text style={muted}>{responsibility(node)}</Text>}
        {node.progress && <><Text style={section}>{node.progress[0]} / {node.progress[1]} batches</Text><Meter c={c} value={node.progress}/></>}
        {node.kind!=="report" && !!node.run && <Text style={{...muted,marginVertical:8}}>{node.run}</Text>}
        {node.kind==="report" && node.detail ? <SystemReport key={node.key} text={node.detail} previous={previousReport} dashboards={query.data?.dashboards}
          bring={async (reading,existing)=>{
            const {issue}=await intake({plan:query.data!.plan,reading:reading.key,evidenceId:reading.evidenceId!,existing});
            await query.refetch();
            return issue;
          }}
          readings={node.children.filter(child=>child.kind==="reading")} issues={items}
          discuss={navigation?(key,reading)=>chat.mutateAsync({key,reading}):undefined} c={c}/> : !!node.detail && <><Text selectable numberOfLines={expanded?undefined:6} style={{color:c.foreground,marginVertical:8}}>{node.detail}</Text>
          {node.detail.length>210 && <Button label={expanded?"Show less":"Read full update"} c={c} press={()=>setExpanded(!expanded)}/>}</>}
        {node.decisionCalls?.map(call => call.agentId && call.delivered ? (
          <Button key={call.waitId} label="Reply in Paseo" c={c} press={() => chat.mutate({key:node.key, agentId:call.agentId})}/>
        ) : (
          <Text key={call.waitId} style={muted}>Paseo decision chat pending. Refresh to try again.</Text>
        ))}
        {navigation && !node.decisionCalls?.length && <Button label={chat.isPending?"Opening discussion…":node.discussedAt?"Continue discussion":"Discuss this step"} c={c} disabled={chat.isPending}
          press={()=>chat.mutate({key:node.key})}/>}
        {!!chat.error && <Text accessibilityRole="alert" style={{color:c.statusDanger}}>{chat.error.message}</Text>}
        {node.url && <ExternalLink href={node.url}><Text style={{color:c.accent,paddingVertical:8}}>Open source record ↗</Text></ExternalLink>}
        {node.pullRequests?.map(link=><ExternalLink key={link} href={link}><Text style={{color:c.accent,paddingVertical:8}}>
          {link===node.prUrl?"Current pull request":"Pull request"} #{link.split("/").pop()} ↗</Text></ExternalLink>)}
        {!!node.related?.length && <><Text style={section}>Related records</Text>{node.related.map(key=>{
          const record=items.find(r=>r.key===key);
          if (record) return <Button key={key} c={c} label={record.title} press={()=>select(record)}/>;
          if (!node.url || !/^[A-Z][A-Z0-9]*-[0-9]+$/.test(key)) return null;
          let href: string | null = null;
          try { href = new URL("/"+key.split("-")[0]+"/issues/"+key, node.url).href; } catch { href = null; }
          return href && <ExternalLink key={key} href={href}>
            <Text style={{color:c.accent,paddingVertical:8}}>{key} ↗</Text></ExternalLink>;
        })}</>}
        {!!node.requires.length && <><Text style={section}>Depends on</Text>{related(items.filter(r=>node.requires.includes(r.key)))}</>}
        {items.some(r=>r.requires.includes(node.key)) && <><Text style={section}>Unblocks</Text>{related(items.filter(r=>r.requires.includes(node.key)))}</>}
        {node.children.some(s=>s.kind!=="reading") && <><Text style={section}>Steps</Text>
          {node.children.filter(s=>s.kind!=="reading").map(s=><Button key={s.key} label={(s.status==="done"?"✓ ":"")+s.title} c={c} press={()=>select(s)}/>)}</>}
        {!!detail.data?.comments?.length && <><Text style={section}>Latest activity</Text>
          {detail.data.comments.slice(0,3).map(note=><View key={note.id} style={{marginBottom:10}}>
            <Text style={muted}>{note.username} · {note.created_at}</Text>
            <Text selectable numberOfLines={6} style={{color:c.foreground}}>{note.content.replace(/<!--[^]*?-->/g,"").trim()}</Text></View>)}</>}
        {detail.error && <Text style={muted}>Latest issue activity is unavailable.</Text>}
      </> : <Text style={muted}>{query.isLoading?"Loading step…":"This step is no longer on the board."}</Text> : showReports ? <>
        <Text accessibilityRole="header" style={title}>System status</Text>
        {reports.map(r=><Button key={r.key} c={c} label={"Daily report · "+(r.date||"undated")} press={()=>select(r)}/>)}
        {query.data && !reports.length && <Text style={muted}>No daily report available.</Text>}
      </> : currentStream ? <>
        <Text accessibilityRole="header" style={title}>{currentStream.title}</Text>
        <Text style={muted}>{currentStream.activeKeys.length} active · {currentStream.keys.length} total steps</Text>
        <DeliveryPanel key={currentStream.key} kind="stream" id={currentStream.key}
          boardState={waiting.length?"needs_call":discussed.length?"discussing":currentStream.status}
          plan={query.data!.plan} c={c} hostId={host.id}/>
        <Button c={c} label={allSteps?"Show active steps":"Show all steps"} press={()=>showAllSteps(!allSteps)}/>
        {!!waiting.length && <><Text style={section}>Needs your call</Text>{related(waiting)}</>}
        {!!discussed.length && <><Text style={section}>In discussion</Text>{related(discussed)}</>}
        <Text style={section}>Dependencies</Text>
        {groups.map(group=><GraphGroup key={group.nodes[0].key} group={group} c={c} select={select}/>)}
        {!groups.length && <Text style={muted}>No active steps in this workstream.</Text>}
      </> : <>
        <Text style={{color:c.foregroundMuted,fontSize:11,fontWeight:"700",letterSpacing:0.8,marginTop:4,marginBottom:4}}>
          <Text style={{color:passBrassText(c)}}>PLAN</Text> · WORKSTREAMS</Text>
        <Text accessibilityRole="header" style={title}>Workstreams</Text>
        {query.data?.planKeys && <Button label={(showPlan?"Hide ":"View ")+query.data.plan+" delivery time"} press={()=>setShowPlan(!showPlan)} c={c}/>}
        {query.data && showPlan && <DeliveryPanel kind="plan" boardState={query.data.planTiming?.status} id={query.data.plan} plan={query.data.plan} c={c} hostId={host.id}/>}
        <View accessibilityRole="tablist" style={{flexDirection:"row",flexWrap:"wrap",marginVertical:8}}>
          {(["active","closed","all"] as const).map(f=><Pressable key={f} accessibilityRole="tab"
            accessibilityState={{selected:f===filter}} onPress={()=>setFilter(f)}
            style={({pressed})=>({minHeight:44,justifyContent:"center",paddingHorizontal:12,borderRadius:8,marginRight:8,marginBottom:6,
              backgroundColor:f===filter?c.surface2:"transparent",
              borderWidth:1,borderColor:f===filter?c.accent:c.border,
              opacity:pressed?0.72:1})}>
            <Text style={{fontWeight:f===filter?"700":"500",color:f===filter?c.foreground:c.foregroundMuted,fontSize:13,fontVariant:["tabular-nums"]}}>
              {f==="all"?"All":f==="closed"?"Closed":"Active"} · {streams.filter(s=>matchesFilter(s.status,f)).length}
            </Text></Pressable>)}
        </View>
        {visible.map(stream=>{
          const inChat=stream.callKeys.filter(key=>find(items,key)?.discussedAt).length;
          const calls=stream.callKeys.length-inChat;
          const accent=calls>0?c.statusWarning:stream.status==="active"?c.accent:stream.status==="closed"?c.statusSuccess:c.border;
          const statusText=stream.status==="active"
            ? stream.activeKeys.length+(stream.activeKeys.length===1?" active step":" active steps")
            : statusNames[stream.status] ?? "Status unavailable";
          const a11y=[stream.title, calls>0?calls+" at the pass":"", statusText, inChat>0?inChat+" in discussion":""].filter(Boolean).join(", ");
          return <Pressable key={stream.key} accessibilityRole="button" accessibilityLabel={a11y}
            onPress={()=>{setStream(stream.key);showAllSteps(!matchesFilter(stream.status,"active"));}} style={({pressed})=>({padding:14,marginBottom:8,
              borderRadius:10,borderWidth:1,borderColor:calls>0?c.statusWarning:c.border,
              borderLeftWidth:4,borderLeftColor:accent,
              backgroundColor:calls>0?HEAT_LAMP_TINT:c.surface1,
              opacity:pressed?0.72:1})}>
            <View style={{flexDirection:"row",flexWrap:"wrap",justifyContent:"space-between",alignItems:"baseline"}}>
              <Text style={{fontSize:16,fontWeight:"700",color:c.foreground,flexShrink:1,marginRight:8}}>{stream.title}</Text>
              {calls>0 && <Text style={{fontSize:12,fontWeight:"700",color:c.statusWarning}}>! {calls} at the pass</Text>}
            </View>
            <Text style={{...muted,marginTop:3}}>{stream.kind==="incident"?"Incident · ":""}{statusText}
              {inChat>0?" · "+inChat+" in discussion":""}</Text>
          </Pressable>;
        })}
        {!!query.data && !visible.length && <Text style={muted}>No {filter==="all"?"recorded":filter} workstreams.</Text>}
        <Text style={{color:c.foregroundMuted,fontSize:11,fontWeight:"700",letterSpacing:0.8,marginTop:16,marginBottom:6}}>
          <Text style={{color:passBrassText(c)}}>DISPATCH</Text> · SYSTEM STATUS</Text>
        <Button c={c} label={reports[0]?.date?"Daily reports · latest "+reports[0].date:"Daily reports"} press={()=>setReports(true)}/>
      </>}
    </View>
  </ScrollView>;
}
