import {Pressable, Text, View} from "react-native";
import type {PluginScreenProps} from "@getpaseo/plugin/client";
import {sections, attentionLabel, updateLabel, type Section, type focusBoard} from "./focus";

export function FocusStrip({focus,selected,select,synced,stale,queueUnavailable,c}:{
  focus:ReturnType<typeof focusBoard>; selected:Section; select:(section:Section)=>void;
  synced:number; stale:boolean; queueUnavailable:boolean; c:PluginScreenProps["theme"]["colors"];
}) {
  const countAvailable = !stale && !queueUnavailable;
  const stamp = (ms:number) => ms ? new Date(ms).toLocaleString(undefined,{month:"short",day:"numeric",hour:"numeric",minute:"2-digit"}) : "unknown";
  return <View style={{marginBottom:12}}>
    <Text style={{color:stale ? c.statusWarning : c.foregroundMuted,fontSize:12,marginBottom:8}}>
      {stale ? "Cached workstreams · read-only · " : ""}Last sync {stamp(synced)} · Last work {stamp(focus.activity)}
    </Text>
    <View style={{flexDirection:"row",flexWrap:"wrap",gap:6}}>
      {sections.map(id => <Pressable key={id} accessibilityRole="button"
        accessibilityState={{selected:id===selected}} onPress={()=>select(id)}
        style={{minHeight:44,justifyContent:"center",paddingHorizontal:12,borderRadius:9,
          borderWidth:1,borderColor:id===selected ? c.accent : c.border,
          backgroundColor:id===selected ? c.surface2 : c.surface1}}>
        <Text style={{fontSize:14,fontWeight:"700",color:id===selected ? c.foreground : c.foregroundMuted}}>
          {id==="now" ? "Now · "+(countAvailable ? attentionLabel(focus.now.attention) : "count unavailable") : id[0].toUpperCase()+id.slice(1)+" · "+focus.counts[id]}
        </Text>
      </Pressable>)}
    </View>
    {selected==="now" && <Text style={{color:c.foregroundMuted,marginTop:10}}>
      {focus.now.running} working · {updateLabel(focus.now.updates)}
    </Text>}
    {selected==="now" && countAvailable && synced>0 && focus.counts.now===0 &&
      <Text style={{color:c.foreground,marginTop:12}}>No current work or owner decisions. Check Stopped, Maintenance and Earlier for unresolved stops.</Text>}
    {selected==="now" && focus.recent.length>0 && <Text style={{color:c.statusSuccess,marginTop:10}}>
      Recently completed · {focus.recent.map(card=>card.title).join(" · ")}
    </Text>}
  </View>;
}
