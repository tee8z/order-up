import type { PluginAgentSnapshot } from "@getpaseo/plugin";
import type { ComponentType } from "react";
import { Text, View } from "react-native";
import { useQuery } from "@tanstack/react-query";
import { useAgent, useRpc, type PluginClientContext, type PluginHostProps } from "@getpaseo/plugin/client";
import { expediterStatus } from "../shared/expediter-status";
import { PassButton, passBrassText } from "./pass-ui";

type Colors = PluginHostProps["theme"]["colors"];
type OpenScreen = PluginClientContext["openScreen"];

// A label only selects the display surface. It never establishes thread ownership.
export function isExpediterChat(agent: PluginAgentSnapshot | null, hostId: string) {
  return agent?.hostId === hostId && !agent.background &&
    agent.labels["order-up.role"] === "workstream-expediter";
}

const labels = {
  active: "Active", shadow: "Preview only", held: "On hold", off: "Off",
  stale: "Waiting for a fresh sweep", unavailable: "Status unavailable", corrupt: "Check Health",
};

type Props = {
  hostId: string;
  c: Colors;
  openNow?: () => void;
  openHealth?: () => void;
};

export function ExpediterStatusCard({ hostId, c, openNow, openHealth }: Props) {
  const read = useRpc(expediterStatus);
  const query = useQuery({
    queryKey: ["order-up.expediter.status", hostId],
    queryFn: () => read({}),
    staleTime: 90_000,
    refetchOnMount: "always",
    refetchInterval: 60_000,
    retry: false,
  });
  const status = query.isSuccess && !query.isPaused && !query.isStale ? query.data : null;
  const counts = status && "counts" in status ? status.counts : null;
  const warning = !!counts?.needsOwner || query.isError || status?.state === "corrupt";
  const label = query.isPending && !query.isPaused ? "Checking…" : labels[status?.state ?? "unavailable"];
  return (
    <View style={{ marginVertical: 6, paddingHorizontal: 12, paddingVertical: 10, gap: 8,
      borderWidth: 1, borderColor: c.border, borderRadius: 12, backgroundColor: c.surface1,
      borderLeftWidth: 4, borderLeftColor: warning ? c.statusWarning : c.border }}>
      <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", gap: 8 }}>
        <Text style={{ color: passBrassText(c), fontWeight: "700" }}>Expediter</Text>
        <Text style={{ color: c.foregroundMuted }}>{label}</Text>
      </View>
      {counts && <Text style={{ color: c.foreground }}>
        <Text style={{ fontWeight: "700", color: counts.needsOwner ? c.statusWarning : c.foreground }}>
          {counts.needsOwner} {counts.needsOwner === 1 ? "needs" : "need"} you
        </Text>
        {" · "}{counts.driving} in progress · {counts.waitingExternal} waiting · {counts.parked} parked
      </Text>}
      <View style={{ flexDirection: "row", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        {openNow && <PassButton c={c} label="Open Now" variant="primary" onPress={openNow} />}
        {openHealth && <PassButton c={c} label="View activity" onPress={openHealth} />}
        <PassButton c={c} label="Refresh" variant="subtle" accessibilityLabel="Refresh Expediter status"
          busy={query.isFetching} disabled={query.isFetching} onPress={() => { void query.refetch(); }} />
      </View>
    </View>
  );
}

export function openExpediterNow(openScreen: OpenScreen) {
  openScreen({ screenId: "order-up", params: { tab: "Now", navSeq: String(Date.now()) } });
}

// The pinned 0.17 SDK predates this optional client contribution. Older apps
// keep the agent panel and the Now card without changing their Paseo install.
type FooterProps = PluginHostProps & { agentId: string; openScreen: OpenScreen };
type FooterClient = PluginClientContext & {
  addChatFooterItem?: (item: { id: string; Component: ComponentType<FooterProps> }) => () => void;
};

function ExpediterFooter({ agentId, host, theme, openScreen }: FooterProps) {
  const agent = useAgent(agentId);
  if (!isExpediterChat(agent, host.id)) return null;
  return <ExpediterStatusCard hostId={host.id} c={theme.colors} openNow={() => openExpediterNow(openScreen)} />;
}

export function contributeExpediterFooter(client: FooterClient) {
  return client.addChatFooterItem?.({ id: "order-up-expediter", Component: ExpediterFooter });
}
