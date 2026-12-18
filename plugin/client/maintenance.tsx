import type { PluginScreenProps } from "@getpaseo/plugin/client";
import { useState } from "react";
import { Pressable, Text, TextInput, View } from "react-native";
import type { MaintenanceTask } from "../shared/contracts";

export function MaintenanceForm({theme, available, pending, onQueue}:{
  theme:PluginScreenProps["theme"]; available:MaintenanceTask["kind"][]; pending:boolean;
  onQueue:(task:MaintenanceTask)=>void;
}) {
  const [kind, setKind] = useState<MaintenanceTask["kind"] | null>(null);
  const [workspace, setWorkspace] = useState(".");
  const [crate, setCrate] = useState("");
  const [version, setVersion] = useState("");
  const [test, setTest] = useState("");
  const [failure, setFailure] = useState("");
  const c = theme.colors;
  function button(label:string, press:()=>void, disabled=false, selected=false, primary=false) {
    return <Pressable key={label} accessibilityRole="button" accessibilityLabel={label}
      accessibilityState={{disabled:disabled||pending,selected}} disabled={disabled||pending} onPress={press}
      style={({pressed})=>({alignSelf:"flex-start",minHeight:44,minWidth:44,justifyContent:"center",paddingHorizontal:12,paddingVertical:6,
        borderRadius:8,borderWidth:1,
        borderColor:primary?c.accent:selected?c.accent:c.border,
        backgroundColor:primary?c.accent:c.surface2,
        opacity:disabled||pending?0.5:pressed?0.72:1,marginRight:8,marginTop:6})}>
      <Text accessible={false} style={{color:primary?c.accentForeground:selected?c.accent:c.foreground,fontSize:13,fontWeight:primary||selected?"700":"600"}}>{label}</Text>
    </Pressable>;
  }
  function field(label:string,value:string,change:(s:string)=>void,limit:number,multiline=false) {
    return <View style={{marginTop:8}}>
      <Text style={{color:c.foregroundMuted,fontSize:11,fontWeight:"700",letterSpacing:0.5,marginBottom:3}}>{label}</Text>
      <TextInput accessibilityLabel={label} autoCapitalize="none" autoCorrect={false} value={value}
        onChangeText={change} maxLength={limit} multiline={multiline} editable={!pending}
        style={{color:c.foreground,backgroundColor:c.surface0,borderColor:c.border,borderWidth:1,
          paddingHorizontal:10,paddingVertical:8,borderRadius:8,minHeight:multiline?84:44,fontSize:13,
          ...(multiline?{textAlignVertical:"top" as const}:{})}}/>
    </View>;
  }
  const input = kind === "dependency-update"
    ? {kind,workspace:workspace.trim(),crate:crate.trim(),version:version.trim()} as const
    : kind === "flaky-test" ? {kind,workspace:workspace.trim(),test:test.trim(),failure:failure.trim()} as const : null;
  return <View>
    <View style={{flexDirection:"row",flexWrap:"wrap"}}>
      {available.map(k=>button(k==="dependency-update"?"Update dependency":"Repair flaky test",
        ()=>setKind(kind===k?null:k),false,kind===k))}
    </View>
    {input && <>
      {field("Cargo workspace directory",workspace,setWorkspace,200)}
      {input.kind==="dependency-update" ? <>
        {field("Crate name",crate,setCrate,64)}
        {field("Exact version",version,setVersion,128)}
      </> : <>
        {field("Exact test name",test,setTest,256)}
        {field("Failure output",failure,setFailure,8192,true)}
      </>}
      {button(input.kind==="dependency-update"?"Queue dependency update":"Queue flaky-test repair",
        ()=>onQueue(input),Object.values(input).some(value=>!value),false,true)}
    </>}
  </View>;
}
