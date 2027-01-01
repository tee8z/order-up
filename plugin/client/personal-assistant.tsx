import { useRef, useState } from "react";
import { Text, View } from "react-native";
import { useRpc, type PluginHostProps } from "@getpaseo/plugin/client";
import { personalAssistant, type PersonalProvider } from "../shared/personal-assistant";
import { PassButton } from "./pass-ui";

type Props = {
  hostId: string;
  c: PluginHostProps["theme"]["colors"];
  openAgent: (id: string) => void;
};

const messages = {
  unavailable: "Couldn’t verify subscriptions. Check Providers and try again.",
  no_capacity: "No eligible subscription has confirmed capacity. Check usage in Providers.",
  held: "The Expediter is on hold. Check activity before opening a chat.",
  unconfirmed: "Open the enrolled chat in Paseo, check its account and mode, then try again when it’s idle.",
};

export function PersonalAssistant({ hostId, openAgent, c }: Props) {
  const call = useRpc(personalAssistant);
  const [choice, setChoice] = useState<PersonalProvider>();
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const inFlight = useRef(false);

  async function request() {
    if (inFlight.current) return;
    inFlight.current = true;
    setBusy(true);
    setNotice("");
    try {
      const result = await call(choice
        ? { action: "open", hostId, expected: choice }
        : { action: "check", hostId });
      setChoice(undefined);
      if (result.state === "ready") {
        setChoice(result.provider);
        if (choice) setNotice("Availability changed. Confirm the new provider.");
      } else if (result.state === "open") {
        await openAgent(result.agentId);
      } else {
        setNotice(messages[result.state]);
      }
    } catch {
      setChoice(undefined);
      setNotice(choice ? messages.unconfirmed : messages.unavailable);
    } finally {
      inFlight.current = false;
      setBusy(false);
    }
  }

  return <View style={{ paddingVertical: 8, gap: 6 }}>
    <View style={{ flexDirection: "row", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
      <Text style={{ color: c.foreground, fontWeight: "700" }}>Personal assistant</Text>
      <PassButton c={c} label={choice ? (choice === "claude" ? "Open Claude chat" : "Open Codex chat")
        : "Check subscriptions"} onPress={() => { void request(); }} busy={busy} disabled={busy} />
    </View>
    {!!notice && <Text accessibilityRole="alert" style={{ color: c.statusWarning }}>{notice}</Text>}
    <Text style={{ color: c.foregroundMuted }}>
      Uses your existing chats. Opening one sends no message.
    </Text>
  </View>;
}
