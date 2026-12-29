import {useQuery} from "@tanstack/react-query";
import {useEffect, useMemo} from "react";
import type { PluginClientContext, PluginScreenProps, PluginSidebarItemProps } from "@getpaseo/plugin/client";
import { useSettings, useAgents, useHosts, useRpc } from "@getpaseo/plugin/client";
import { SidebarRow } from "@getpaseo/plugin/client/ui";
import { OrderUpScreen } from "./client/board";
import { OrderUpSidebar } from "./client/order-up-sidebar";
import { AgentWorkstream, WorkspaceStage } from "./client/agent-panel";
import {kitchenRpc} from "./shared/contracts";
import {orderUpCatchupState} from "./shared/catchup";
import {focusSettings,viewerState} from "./client/focus-settings";
import {selectReceiptBackfillAgentIds} from "./client/catchup-view";
import {sidebarCounts,updateLabel} from "./client/focus";
import { orderUpBoard } from "./shared/workstreams";
import { builderPulse } from "./shared/builder-board";
import {
  hostContributionId,
  hostSidebarTitle,
  resolveHostDisplayAlias,
  shouldShowHostAlias,
} from "./shared/host";
import { decodeAgents, encodeAgentGroup, liveBoardData } from "./client/andon-view";
import { orderUpRowLabel, resolveOrderUpEntryTab } from "./client/plugin-views";
import { useBuilderLive } from "./client/use-builder-live";
import { useHostInfo } from "./client/use-host-info";
import { contributeRunCards } from "./client/run-card";
import { contributeActionBriefCards } from "./client/action-brief-card";

// One live sidebar header entry per connected order up host, immediately visible at the top
// of the sidebar on both mobile and desktop. Shows items waiting on the owner plus live SSE
// coding/gating counts and opens Now.
function OrderUpItem({currentScreen, openScreen, host}: PluginSidebarItemProps) {
  const hosts = useHosts();
  const hostInfo = useHostInfo(host.id);
  const embedded = hostInfo.data?.embeddedInGhostKitchen === true;
  const board = useRpc(orderUpBoard);
  const shown = useQuery({queryKey:["order-up.board", host.id], queryFn:() => board({}),
    enabled:!embedded, refetchInterval:30000});
  const builder = useBuilderLive(host.id);
  const candidateGroups = useAgents({
    hosts:[host.id],
    where:agent => !agent.background && agent.status !== "closed",
    groupBy:encodeAgentGroup,
  });
  const candidates = useMemo(() => decodeAgents(candidateGroups), [candidateGroups]);
  const settings = useSettings(focusSettings);
  const kitchen = useRpc(kitchenRpc);
  const readState = useRpc(orderUpCatchupState);
  const gitQueue = useQuery({queryKey:["order-up.git-queue",host.id],
    queryFn:()=>kitchen({action:"queue_status"}), enabled:!embedded,refetchInterval:15000,retry:false});
  const state = useQuery({queryKey:["order-up.catchup.state",host.id],
    queryFn:()=>readState({agentIds:selectReceiptBackfillAgentIds(candidates,Date.now())}),
    enabled:!embedded,refetchInterval:15000,retry:false});
  const viewer = viewerState(settings.status === "ready" ? settings.values : {entries:[]},
    host.id,state.data ?? null);
  const input = {projects:[],workspaces:[],board:liveBoardData(shown),builder:builder.data,
    agents:candidates,nowMs:Date.now(),gitQueue:gitQueue.data?.git_queue};
  const {attention:count,updates} = sidebarCounts(input,viewer);
  const pulse = builderPulse(builder.data);
  const targetTab = resolveOrderUpEntryTab(count);
  const alias = shouldShowHostAlias(hosts.length, hostInfo.data?.alias)
    ? resolveHostDisplayAlias({
        configuredAlias:hostInfo.data?.alias,
        hostLabel:host.label,
        serverId:host.id,
      })
    : null;
  if (embedded) return null;
  return <SidebarRow icon="LayoutDashboard"
    active={currentScreen?.screenId === "order-up"}
    label={orderUpRowLabel(count, pulse, alias)+(updates ? ` · ${updateLabel(updates)}` : "")}
    onPress={() => openScreen({screenId:"order-up", params:{tab:targetTab, navSeq:String(Date.now())}})}/>;
}

export default function contribute(client: PluginClientContext) {
  // The sidebar can navigate only to agents in its live collection. The order up
  // screen's native navigation can also open a saved agent by exact ID.
  let nextRequest = 0;
  let pending:{key:string; agentId:string; hostId?:string}|undefined;
  function openSaved(agentId:string, hostId?:string) {
    pending = {key:String(++nextRequest), agentId, hostId};
    client.openScreen({screenId:"order-up", params:{openAttempt:pending.key}});
  }
  function Board(props:PluginScreenProps) {
    const key = props.params.openAttempt;
    useEffect(() => {
      if (!pending || pending.key !== key || !props.navigation) return;
      const {agentId, hostId} = pending;
      pending = undefined;
      props.navigation.openAgent({serverId:hostId || props.host.id, agentId});
    }, [key, props.host.id, props.navigation]);
    return <OrderUpScreen {...props} openPluginScreen={client.openScreen}/>;
  }
  client.addScreen({id:"order-up", title:"order up", Component:Board});
  client.addSidebarView({id:"order-up-work", title:"order up work",
    Component:props => <OrderUpSidebar {...props} client={client} openSaved={openSaved}/>});

  // Register a host-scoped sidebar header contribution ID so each connected order up
  // host (e.g. cloud work + single-box lab) renders its own live row right at the top
  // of the sidebar on both mobile and desktop instead of collapsing under mobile's `…` menu.
  let disposed = false;
  let registered = false;
  const disposers: Array<() => void> = [];
  const registerSidebarRow = (serverId:string | null, titleAlias:string | null) => {
    if (disposed || registered) return;
    registered = true;
    const headerDispose = client.addSidebarHeaderItem({
      id:hostContributionId("order-up", serverId),
      title:hostSidebarTitle("order up", titleAlias),
      Component:OrderUpItem,
    });
    if (typeof headerDispose === "function") disposers.push(headerDispose);
  };
  void client.paseo.hosts.list()
    .then(listing => {
      const self = listing.self;
      registerSidebarRow(self?.serverId ?? null, self?.label ?? null);
    })
    .catch(() => {
      registerSidebarRow(null, null);
    });

  // Beside an agent's chat, and on the sidebar row of the workspace it works in.
  client.addAgentPanel({id:"order-up-workstream", title:"order up", icon:"LayoutDashboard",
    Component:AgentWorkstream});
  client.addWorkspaceRowBadgeItem({id:"order-up-stage", title:"order up stage", icon:"GitBranch",
    Component:WorkspaceStage});
  const stopRunCards = contributeRunCards(client);
  const stopActionBriefCards = contributeActionBriefCards(client);
  return () => {
    disposed = true;
    stopRunCards();
    stopActionBriefCards();
    for (const dispose of disposers) dispose();
    disposers.length = 0;
  };
}
