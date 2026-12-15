import {useMemo, useState} from "react";
import {Pressable, Text, View} from "react-native";
import type {PluginScreenProps} from "@getpaseo/plugin/client";
import {openExternal} from "./web";
import {httpLink, inlineLinks, parseReport, type Finding, type Observation, type ReportLink} from "../shared/report";

import {responsibility,type DecisionNode} from "../shared/decisions";
import {compareReports,type ChangeKind,type ReportChange} from "../shared/report-changes";
type Discuss = (key:string,reading?:string)=>Promise<unknown>;
type Bring = (reading:DecisionNode,existing?:string)=>Promise<string>;
type Colors = PluginScreenProps["theme"]["colors"];
function ReportAnchor({link, c}: {link: ReportLink; c: Colors}) {
  const [failed,setFailed]=useState(false);
  let label = link.label;
  if (link.label === link.href) {
    try {
      const url = new URL(link.href);
      label = url.host + url.pathname;
    } catch {
      label = link.href;
    }
  }
  return <View style={{alignSelf:"flex-start",maxWidth:"100%"}}>
    <Pressable accessibilityRole="link" accessibilityLabel={label}
      onPress={()=>{setFailed(false); void openExternal(link.href).catch(()=>setFailed(true));}}
      style={{minHeight:44,justifyContent:"center",paddingHorizontal:4}}>
      <Text style={{color:c.accent,textDecorationLine:"underline",fontWeight:"600"}}>{label} ↗</Text>
    </Pressable>
    {failed && <Text accessibilityRole="alert" style={{color:c.statusDanger}}>Could not open {label}.</Text>}
  </View>;
}

function Line({text, c}: {text: string; c: Colors}) {
  return <View style={{marginVertical:3}}>{inlineLinks(text).map((part,i)=>typeof part === "string"
    ? <Text key={i} selectable style={{color:c.foreground, fontSize:14, lineHeight:21}}>{part}</Text>
    : <ReportAnchor key={i} link={part} c={c}/>)}</View>;
}

function shade(finding: Finding, c: Colors) {
  switch (finding) {
    case "Firing": case "Check failed": return c.statusDanger;
    case "Needs review": case "Coverage gap": return c.statusWarning;
    case "Ready": return c.statusSuccess;
    default: return c.foregroundMuted;
  }
}

function FindingIntake({row,project,issues,bring,c}:{
  row:DecisionNode;project:string;issues:DecisionNode[];bring:Bring;c:Colors;
}) {
  const [open,setOpen]=useState(false);
  const [busy,setBusy]=useState(false);
  const [saved,setSaved]=useState<string>();
  const [error,setError]=useState("");
  const issue=row.linkedIncident || saved;
  if (issue) return <Text style={{color:c.foregroundMuted,marginVertical:6}}>Tracked in {issue}</Text>;
  async function submit(existing?:string) {
    if(busy) return;
    setBusy(true);setError("");
    try {setSaved(await bring(row,existing));setOpen(false);}
    catch(e){setError(e instanceof Error?e.message:"Could not save this finding.");}
    finally {setBusy(false);}
  }
  const button=(label:string,press:()=>void)=><Pressable key={label} accessibilityRole="button" disabled={busy}
    style={{minHeight:44,justifyContent:"center",alignSelf:"flex-start"}} onPress={press}>
    <Text style={{color:c.accent,fontWeight:"600"}}>{label}</Text></Pressable>;
  const candidates=issues.filter(i=>i.kind==="incident" && i.key.startsWith(project+"-") && !["done","cancelled"].includes(i.status));
  return <View>
    {button("Bring to order up",()=>setOpen(!open))}
    {open && <View style={{paddingLeft:8,borderLeftWidth:2,borderColor:c.border}}>
      <Text style={{color:c.foregroundMuted}}>Save this reading and its report in {project}.</Text>
      {button(busy?"Saving…":"Create backlog incident in "+project,()=>void submit())}
      {candidates.map(i=>button("Link "+i.key+" · "+i.title,()=>void submit(i.key)))}
      {!!error && <Text accessibilityRole="alert" style={{color:c.statusDanger}}>{error}</Text>}
    </View>}
  </View>;
}

function Reading({item,row,issues,discuss,bring,c}: {
  item:Observation; row?:DecisionNode; issues:DecisionNode[]; discuss?:Discuss; bring:Bring; c:Colors;
}) {
  const [open,setOpen]=useState(false);
  const [choosing,setChoosing]=useState(false);
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState("");
  const color=shade(item.finding,c);
  const more=item.lines.length>1;
  const project=row?.intakeProject;
  const candidates=issues.filter(issue=>row?.related?.includes(issue.key));
  async function openChat(key:string) {
    if (!discuss || busy) return;
    setBusy(true);setError("");
    try {await discuss(key,key===row?.key?undefined:row?.key);}
    catch {setError("Could not open the conversation. Tap to try again.");}
    finally {setBusy(false);}
  }
  const heading=<View style={{flexDirection:"row",alignItems:"center",gap:8}}>
    <Text style={{color:c.foreground,fontWeight:"600",fontSize:16,flex:1}}>{item.name}</Text>
    <Text style={{color,fontWeight:"600",fontSize:12}}>{item.finding}</Text>
  </View>;
  const hasLink=inlineLinks(item.headline).some(part=>typeof part!=="string");
  const targetStyle={minHeight:44,justifyContent:"center" as const};
  return <View style={{borderColor:c.border,borderWidth:1,borderLeftWidth:3,borderLeftColor:color,
    backgroundColor:c.surface1,borderRadius:8,padding:12,marginBottom:8}}>
    {row && discuss ? <Pressable accessibilityRole="button" accessibilityLabel={"Discuss "+item.name}
      disabled={busy} onPress={()=>row.linkedIncident ? void openChat(row.linkedIncident) : candidates.length ? setChoosing(!choosing) : void openChat(row.key)}
      style={targetStyle}>
      {heading}
      {!hasLink && <Text style={{color:c.foreground,marginVertical:4,lineHeight:21}}>{item.headline}</Text>}
      <Text style={{color:c.accent,fontWeight:"600"}}>{busy?"Opening…":"Discuss finding ›"}</Text>
    </Pressable> : heading}
    {(hasLink || !row || !discuss) && <Line text={item.headline} c={c}/>}
    {choosing && row && <>
      <Text style={{color:c.foregroundMuted,marginTop:8}}>Tickets linked to this report</Text>
      {candidates.map(issue=><Pressable accessibilityRole="button" key={issue.key} disabled={busy}
        style={targetStyle} onPress={()=>void openChat(issue.key)}>
        <Text style={{color:c.accent}}>{issue.key} · {issue.title} ›</Text>
        {!!responsibility(issue) && <Text style={{color:c.foregroundMuted}}>{responsibility(issue)}</Text>}
      </Pressable>)}
      <Pressable accessibilityRole="button" disabled={busy} style={targetStyle} onPress={()=>void openChat(row.key)}>
        <Text style={{color:c.accent}}>Discuss just this finding ›</Text>
      </Pressable>
    </>}
    {!!error && <Text accessibilityRole="alert" style={{color:c.statusDanger}}>{error}</Text>}
    {more && <Pressable accessibilityRole="button" accessibilityLabel={(open?"Hide":"Show")+" details for "+item.name}
      accessibilityState={{expanded:open}} onPress={()=>setOpen(!open)}
      style={{alignSelf:"flex-start",justifyContent:"center",minHeight:44}}>
      <Text style={{color:c.accent,fontWeight:"600"}}>{open?"Hide details":"Show details"}</Text>
    </Pressable>}
    {row?.evidenceId && project && <FindingIntake key={row.evidenceId} row={row} project={project} issues={issues} bring={bring} c={c}/>}
    {open && item.lines.filter(line=>line!==item.headline).map((line,i)=><Line key={i} text={line} c={c}/>)}
  </View>;
}

function Entries({title,lines,c,initiallyOpen=false}: {title:string; lines:string[]; c:Colors; initiallyOpen?:boolean}) {
  const [open,setOpen]=useState(initiallyOpen);
  if (!lines.length) return null;
  return <View style={{borderTopWidth:1,borderColor:c.border,marginTop:12}}>
    <Pressable accessibilityRole="button" accessibilityState={{expanded:open}} onPress={()=>setOpen(!open)}
      style={{minHeight:48,alignItems:"center",flexDirection:"row",justifyContent:"space-between"}}>
      <Text style={{color:c.foreground,fontWeight:"600",fontSize:16}}>{title}</Text>
      <Text style={{color:c.foregroundMuted}}>{open?"−":"+"}</Text>
    </Pressable>
    {open && lines.map((line,i)=><Line key={i} text={line} c={c}/>)}
  </View>;
}

const changeOrder:ChangeKind[]=["First seen","Changed","Recovered","No fresh reading","Seen again"];
function Changes({date,changes,c}:{date:string;changes:ReportChange[];c:Colors}) {
  const [expanded,setExpanded]=useState<ChangeKind>();
  return <View style={{marginVertical:8}}>
    <Text accessibilityRole="header" style={{color:c.foreground,fontWeight:"700",fontSize:17}}>Alert and readiness changes</Text>
    <Text style={{color:c.foregroundMuted}}>Compared with {date}</Text>
    {!changes.length && <Text style={{color:c.foreground,marginVertical:4}}>No alert or readiness changes recorded.</Text>}
    {changeOrder.map(kind=>{
      const rows=changes.filter(change=>change.kind===kind);
      if (!rows.length) return null;
      const color=kind==="Recovered"?c.statusSuccess:kind==="No fresh reading"?c.statusWarning:c.foreground;
      return <View key={kind}>
        <Pressable accessibilityRole="button" accessibilityState={{expanded:expanded===kind}}
          onPress={()=>setExpanded(expanded===kind?undefined:kind)}
          style={{minHeight:44,justifyContent:"center",borderBottomWidth:1,borderColor:c.border}}>
          <Text style={{color,fontWeight:"600"}}>{kind} · {rows.length} {expanded===kind?"−":"+"}</Text>
        </Pressable>
        {expanded===kind && rows.map((row,i)=><View key={i} style={{paddingVertical:5}}>
          <Text style={{color:c.foreground,fontWeight:"600"}}>{row.signal} · {row.detail}</Text>
          <Text style={{color:c.foregroundMuted}}>{row.service}</Text>
        </View>)}
      </View>;
    })}
  </View>;
}

export function SystemReport({text,previous,dashboards,readings,issues,discuss,bring,c}: {text:string; previous?:DecisionNode; dashboards?:Record<string,string>; readings:DecisionNode[]; issues:DecisionNode[]; discuss?:Discuss; bring:Bring; c:Colors}) {
  const report=useMemo(()=>parseReport(text),[text]);
  const changes=useMemo(()=>previous?.detail ? compareReports(parseReport(previous.detail),report) : undefined,[previous?.detail,report]);
  const recorded=new Set(report.links.map(link=>link.label.toLowerCase()));
  const links=[...report.links];
  for (const [label,href] of Object.entries(dashboards||{})) {
    const fallback=httpLink(label,href);
    if (fallback && !recorded.has(label.toLowerCase()) && !links.some(link=>link.href===href)) links.push(fallback);
  }
  const dashboardLinks=links.filter(link=>/grafana/i.test(link.label));
  const groups: [string,Finding[]][]=[
    ["Needs review",["Firing","Check failed","Needs review"]],
    ["Coverage gaps",["Coverage gap"]],
    ["Other observations",["Ready","Observed"]],
  ];
  const collected=new Date(report.observed);
  return <View style={{marginVertical:10}}>
    {!!report.observed && <Text style={{color:c.foregroundMuted,marginBottom:4}}>Observed {Number.isNaN(collected.getTime())?report.observed:collected.toLocaleString()}</Text>}
    <View style={{flexDirection:"row",flexWrap:"wrap",columnGap:20}}>
      {dashboardLinks.map((link,i)=><ReportAnchor key={i} link={link} c={c}/>)}
    </View>
    {changes===null && previous && <Text style={{color:c.foregroundMuted,marginVertical:8}}>Insufficient readings to compare with {previous.date}.</Text>}
    {changes && previous?.date && <Changes key={previous.key} c={c} changes={changes} date={previous.date}/>}
    {groups.map(([heading,findings])=>{
      const items=report.observations.filter(item=>findings.includes(item.finding))
        .sort((a,b)=>findings.indexOf(a.finding)-findings.indexOf(b.finding));
      if (!items.length) return null;
      return <View key={heading}>
        <Text accessibilityRole="header" style={{fontSize:18,fontWeight:"700",color:c.foreground,marginTop:14,marginBottom:8}}>{heading} · {items.length}</Text>
        {items.map((item,i)=><Reading key={item.name+i} item={item} c={c} row={readings[report.observations.indexOf(item)]} issues={issues} discuss={discuss} bring={bring}/>)}
      </View>;
    })}
    <Entries title="Deployed revisions" lines={report.revisions} c={c}/>
    <Entries title="Owner blockers" lines={report.blockers} c={c} initiallyOpen/>
    {links.some(link=>!dashboardLinks.includes(link)) && <View style={{marginTop:14}}>
      <Text accessibilityRole="header" style={{fontSize:16,color:c.foreground,fontWeight:"600"}}>Source queries</Text>
      {links.filter(link=>!dashboardLinks.includes(link)).map((link,i)=><ReportAnchor key={i} link={link} c={c}/>)}
    </View>}
    <Entries title="Report notes" lines={report.notes} c={c} initiallyOpen={!report.observations.length}/>
  </View>;
}
