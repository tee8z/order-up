import { Linking, Platform } from "react-native";

// This plugin typechecks without the DOM library. Declare only what this module uses.
declare const window: { open(url: string, target: string, features: string): unknown };

export async function openExternal(url: string): Promise<void> {
  if (Platform.OS === "web") {
    window.open(url, "_blank", "noopener,noreferrer");
    return;
  }
  await Linking.openURL(url);
}

export function openPaseoAgent(serverId: string, agentId: string): Promise<void> {
  return Linking.openURL(`paseo://h/${encodeURIComponent(serverId)}/agent/${encodeURIComponent(agentId)}`);
}
