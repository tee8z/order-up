import {Pressable, Text} from "react-native";
import {useAgent, type AgentRef, type PluginScreenProps} from "@getpaseo/plugin/client";
import {chip} from "./board-view";

type Colors = PluginScreenProps["theme"]["colors"];

// Who is working on a row, and whether it is waiting on a person. Tapping it opens the
// thread, so the signal and the place to act on it are one step apart.
export function AgentChip({agent, c, open}:{agent:AgentRef; c:Colors; open?:(id:string)=>void}) {
  const live = useAgent(agent);
  if (!live) return null;
  const shown = chip(live);
  const label = live.title ? live.title + " · " + shown.label : shown.label;
  if (!open) return <Text style={{color:shown.attention ? c.statusWarning : c.foregroundMuted, marginTop:6}}>{label}</Text>;
  return <Pressable accessibilityRole="button" accessibilityLabel={"Open thread, " + label}
    onPress={() => open(live.id)} style={({pressed}) => ({minHeight:44, justifyContent:"center", marginTop:4, opacity:pressed ? 0.72 : 1})}>
    <Text style={{color:shown.attention ? c.statusWarning : c.accent}}>{label}</Text>
  </Pressable>;
}
