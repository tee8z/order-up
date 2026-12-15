import {useState} from "react";
import {Pressable,Text,View} from "react-native";
import {useRpc,type PluginScreenProps} from "@getpaseo/plugin/client";
import {ExternalLink} from "@getpaseo/plugin/client/ui";
import {useQuery} from "@tanstack/react-query";
import {orderUpDelivery,type Delivery} from "../shared/delivery";

import {logbookSummary} from "./logbook";

type Colors=PluginScreenProps["theme"]["colors"];

function duration(seconds:number|null) {
  if(seconds===null) return "Unknown";
  if(seconds>0 && seconds<1) return "<1s";
  const total=Math.max(0,Math.floor(seconds));
  const parts=[
    [Math.floor(total/86400),"d"], [Math.floor(total/3600)%24,"h"],
    [Math.floor(total/60)%60,"m"], [total%60,"s"],
  ] as const;
  return parts.filter(([value])=>value>0).map(([value,unit])=>value+unit).join(" ")||"0s";
}
function date(value:number|null) {return value===null?"Unknown":new Date(value*1000).toLocaleString();}
const percent=(value:number):`${number}%`=>`${Math.max(0,Math.min(100,value*100))}%`;
function Pulls({data,c}:{data:Delivery;c:Colors}) {
  const dates=data.pulls.flatMap(p=>[p.start,p.through]).filter((v):v is number=>v!==null);
  const left=dates.length?Math.min(...dates):0, width=dates.length?Math.max(...dates)-left:0;
  const complete=data.pulls.length>1 && data.pulls.every(p=>p.start!==null && p.end!==null);
  return <>
    {complete && <Text style={{color:c.foreground}}>First PR opened to {data.pulls.every(p=>p.state==="merged")?"last merge":"last PR closed"} · {duration(width)}</Text>}
    {data.pulls.map(pr=>{
    const age=pr.start!==null && pr.through!==null ? duration(pr.through-pr.start):"Unknown";
    const label=pr.url.startsWith("https://github.com/")?pr.url.slice(19).replace("/pull/"," #"):pr.url;
    const safeUrl=pr.url.startsWith("https://")||pr.url.startsWith("http://")?pr.url:null;
    return <View key={pr.url} style={{marginVertical:4}}>
      {safeUrl
        ? <ExternalLink href={safeUrl}><Text style={{color:c.accent}}>{label} ↗</Text></ExternalLink>
        : <Text style={{color:c.foreground}}>{label}</Text>}
      <Text style={{color:c.foreground}}>{pr.state} · {age}</Text>
      {width>0 && pr.start!==null && pr.through!==null &&
        <View accessibilityElementsHidden style={{height:5,marginVertical:4,backgroundColor:c.border}}>
          <View style={{position:"absolute",height:5,backgroundColor:c.accent,left:percent((pr.start-left)/width),
            width:percent((pr.through-pr.start)/width),minWidth:2}}/></View>}
      <Text style={{color:c.foregroundMuted}}>Opened {date(pr.start)} · {pr.end!==null?"Ended "+date(pr.end):
        pr.through!==null?"Observed "+date(pr.through):"End unknown"}</Text>
      {!!pr.issues.length && <Text style={{color:c.foregroundMuted}}>{pr.issues.join(", ")}</Text>}
    </View>;
  })}</>;
}
function Forecasts({data,c}:{data:Delivery;c:Colors}) {
  const [open,setOpen]=useState(false);
  const forecasts=data.forecast;
  if(!forecasts) return null;
  const note={color:c.foregroundMuted,fontSize:13};
  const name=(subject:string)=>subject.startsWith("https://github.com/")?subject.slice(19).replace("/pull/"," #"):subject;
  const first=forecasts.entries.find(v=>v.state==="open" && v.typical!==null && v.upper!==null);
  return <View style={{marginTop:8,borderTopWidth:1,borderColor:c.border}}>
    <Pressable accessibilityRole="button" accessibilityState={{expanded:open}} onPress={()=>setOpen(!open)}
      style={{minHeight:44,justifyContent:"center"}}>
      <Text style={{color:c.accent}}>{open?"Hide forecasts":"View forecasts"}</Text>
    </Pressable>
    {first && !open && <Text style={note}>{name(first.subject)} · {first.endpoint} · {duration(first.typical)} typical,
      {" "}{duration(first.upper)} upper from {date(first.made)}</Text>}
    {open && <>
      {forecasts.entries.map(v=><View key={v.endpoint+v.cohort+v.subject} style={{marginVertical:6}}>
        <Text style={{color:c.foreground,fontWeight:"600"}}>{name(v.subject)} · {v.endpoint}</Text>
        {v.typical!==null && v.upper!==null && v.made!==null && <>
          <Text style={{color:c.foreground}}>Typical (50th percentile) · {duration(v.typical)} · {date(v.made+v.typical)}</Text>
          <Text style={{color:c.foreground}}>Upper (80th percentile) · {duration(v.upper)} · {date(v.made+v.upper)}</Text>
          <Text style={note}>Remaining time at the recorded prediction on {date(v.made)}.</Text>
        </>}
        {v.actual!==null && <Text style={{color:c.foreground}}>Actual time after that prediction · {duration(v.actual)}</Text>}
        {!!v.note && <Text style={note}>{v.note}</Text>}
        <Text style={note}>Comparable group · {v.cohort}</Text>
        {v.sample>0 && <Text style={note}>{v.sample} peers at the same elapsed age · {v.finishes} reached this endpoint,
          {" "}{v.otherEnds} ended otherwise, {v.unresolved} unresolved.</Text>}
        {v.calibration && <View>
          <Text style={note}>Chronological holdout · {v.calibration.holdout} starts · {v.calibration.issued} estimates issued.
            {" "}{v.calibration.scored>0?`${v.calibration.scored} reached the endpoint. ${v.calibration.typicalHits} finished within typical and ${v.calibration.upperHits} within upper.`:
              "No completed estimate to score."}</Text>
          <Text style={note}>{v.calibration.prospective} completed, saved predictions compared · {date(v.calibration.asOf)}</Text>
        </View>}
      </View>)}
      {forecasts.notes.map(value=><Text key={value} style={{...note,marginTop:3}}>{value}</Text>)}
    </>}
  </View>;
}
export function DeliveryPanel({plan,id,kind,c,hostId,boardState,issueRef,runStage}:{plan:string;id:string;kind:"item"|"stream"|"plan"|"inbox";c:Colors;hostId:string;boardState?:string;issueRef?:string;runStage?:string}) {
  const rpc=useRpc(orderUpDelivery);
  const [expanded,setExpanded]=useState(false);
  const q=useQuery({queryKey:["order-up-delivery",hostId,plan,kind,id,boardState],queryFn:()=>rpc({plan,kind,key:id}),
    refetchInterval:60000,retry:false});
  const d=q.data;
  const heading={color:c.foreground,fontWeight:"600" as const,marginTop:8};
  const note={color:c.foregroundMuted,fontSize:13};
  const observed=d?.attempts.flatMap(a=>a.deployments)||[];
  const rollouts=d?.rollouts||[];
  const environmentName=(id:string)=>id==="staging"?"Staging":id==="production"?"Production":id;
  const {signal:[mark,label,tone],elapsed,mismatch}=logbookSummary(d,boardState,issueRef,runStage);
  return <View style={{marginVertical:10,borderColor:c.border,borderWidth:1,borderRadius:8}}>
    {q.isLoading && <Text style={{...note,padding:12}}>Loading logbook…</Text>}
    {q.error && <Text accessibilityRole="alert" style={{color:c.statusWarning,padding:12}}>
      {boardState && !d?label+" · ":""}{q.error.message}</Text>}
    {d && <>
      <Pressable accessibilityRole="button" accessibilityState={{expanded}} onPress={()=>setExpanded(!expanded)}
        accessibilityLabel={`${expanded?"Close":"Open"} logbook, ${label}, ${elapsed===null?"elapsed time unknown":duration(elapsed)+" elapsed"}`}
        style={{minHeight:48,flexDirection:"row",alignItems:"center",gap:8,paddingVertical:5,paddingHorizontal:12}}>
        <View style={{minWidth:24,minHeight:24,paddingHorizontal:3,alignItems:"center",justifyContent:"center",
          borderWidth:1,borderColor:c[tone],borderRadius:6}}>
          <Text style={{color:c[tone],fontWeight:"700"}}>{mark}</Text>
        </View>
        <Text style={{flex:1,color:c.foreground,fontWeight:"600"}}>{label}</Text>
        <Text style={{flexShrink:1,color:c.foreground,fontWeight:"600",fontVariant:["tabular-nums"]}}>{elapsed===null?"—":duration(elapsed)}</Text>
        <Text style={{fontSize:18,color:c.foregroundMuted}}>{expanded?"⌄":"›"}</Text>
      </Pressable>
      {expanded && <View style={{borderTopWidth:1,borderColor:c.border,paddingBottom:12,paddingHorizontal:12}}>
        <Text accessibilityRole="header" style={heading}>Logbook</Text>
        {mismatch && <Text style={note}>Timing is from an earlier status.</Text>}
        <Text style={note}>Recorded start {date(d.start)}</Text>
        <Text style={note}>{d.end!==null?"Recorded end "+date(d.end):"Latest recorded change "+date(d.latest)}</Text>
        {d.end===null && d.through!==null && <Text style={note}>Measured through {date(d.through)}</Text>}
        <Text style={note}>{d.attempts.length} {d.attempts.length===1?"attempt":"attempts"} · {d.pulls.length} {d.pulls.length===1?"linked PR":"linked PRs"}</Text>
        <Text style={heading}>Measured phases</Text>
        <Text style={note}>Recorded work {duration(d.workSeconds)} · first work {date(d.workStart)}</Text>
        {d.phases.map(p=><Text key={p.name} style={{color:c.foreground}}>{p.name} · {duration(p.seconds)}</Text>)}
        <Text style={note}>Each total counts overlapping intervals once. Different phases can overlap.</Text>
        {d.holds.map((h,i)=><Text key={i} style={note}>{h.ref} · owner wait · {date(h.start)} → {date(h.end)}</Text>)}
        {d.attempts.map(a=><View key={a.run+":"+a.attempt} style={{marginTop:7}}>
          <Text selectable style={heading}>{a.ref} · attempt {a.attempt} · {a.state}</Text>
          <Text style={note}>{a.run.slice(0,8)} · start {date(a.start)} · {a.end!==null?"end "+date(a.end):"latest transition "+date(a.latest)}</Text>
          {a.intervals.map((v,i)=><Text key={i} style={note}>{v.stage.replace(/_/g," ")} · {duration(v.end-v.start)} · {date(v.start)} → {date(v.end)}</Text>)}
          {!a.intervals.length && <Text style={note}>Phase durations unknown.</Text>}
        </View>)}
        <Text style={heading}>Pull requests</Text>
        {d.pulls.length?<Pulls data={d} c={c}/>:<Text style={note}>No linked PR timing evidence.</Text>}
        <Text style={heading}>Verified deployment observations</Text>
        {rollouts.map(v=><View key={[v.source,v.environment,v.repository,v.app,v.revision,v.started].join("/")} style={{marginVertical:5}}>
          <Text selectable style={heading}>{environmentName(v.environment)} · {v.app}</Text>
          <Text selectable style={note}>{v.repository} · {v.revision}</Text>
          {v.seconds!==null?<><Text style={{color:c.foreground}}>Deployment command · {v.seconds<60?Number(v.seconds.toFixed(2))+"s":duration(v.seconds)}</Text>
            <Text style={note}>Started {date(v.started)} · completed {date(v.completed)}</Text></>:
            <Text style={note}>Deployment command duration unknown.</Text>}
          <Text style={note}>{v.source} · observed {date(v.observed)}</Text>
          {v.links.map(link=><ExternalLink key={link} href={link}><Text style={{color:c.accent}}>Pull request #{link.split("/").pop()} ↗</Text></ExternalLink>)}
        </View>)}
        {d.attempts.map(a=>a.deployments.map(v=><View key={a.run+v.target+v.observed} style={{marginVertical:3}}>
          <Text selectable style={{color:c.foreground}}>Staging · {v.target} · {v.revision}</Text>
          <Text style={note}>Observed {date(v.observed)}{a.state==="merged" && a.end!==null && v.observed>=a.end?
            " · merge to staging observation "+duration(v.observed-a.end):""}</Text>
        </View>))}
        {!observed.length && !rollouts.some(r=>r.environment==="staging") && <Text style={note}>Staging time unknown.</Text>}
        {!rollouts.some(r=>r.environment==="production" && r.completed!==null) && <Text style={note}>Production time unknown.</Text>}
        {d.warnings.map(w=><Text key={w} style={{...note,marginTop:4}}>{w}</Text>)}
      </View>}
      <Forecasts data={d} c={c}/>
    </>}
  </View>;
}
