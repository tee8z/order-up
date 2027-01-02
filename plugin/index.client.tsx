import {useQuery} from "@tanstack/react-query";
import {useEffect} from "react";
import type { PluginClientContext, PluginScreenProps, PluginSidebarItemProps } from "@getpaseo/plugin/client";
import { useSettings, useHosts, useRpc } from "@getpaseo/plugin/client";
import { SidebarRow } from "@getpaseo/plugin/client/ui";
import { OrderUpScreen } from "./client/board";
import { registerOrderUpRow } from "./client/sidebar-registration";
import { OrderUpSidebar } from "./client/order-up-sidebar";
import { contributeExpediterFooter } from "./client/expediter-status";
import { AgentWorkstream, WorkspaceStage } from "./client/agent-panel";
import {kitchenRpc} from "./shared/contracts";
import {orderUpCatchupState} from "./shared/catchup";
import {focusSettings} from "./client/focus-settings";
import {selectReceiptBackfillAgentIds} from "./client/catchup-view";
import {useNowEntities} from "./client/use-now-entities";
import { orderUpBoard } from "./shared/workstreams";
import {
  resolveHostDisplayAlias,
  shouldShowHostAlias,
} from "./shared/host";
import { sidebarNowLabel, resolveOrderUpEntryTab } from "./client/plugin-views";
import { useBuilderLive } from "./client/use-builder-live";
import { useHostInfo } from "./client/use-host-info";
import { contributeRunCards } from "./client/run-card";

// Open the host's Now screen even when its counts are unavailable.
function OrderUpItem({currentScreen, openScreen, host}: PluginSidebarItemProps) {
  const hosts = useHosts();
  const hostInfo = useHostInfo(host.id);
  const embedded = hostInfo.data?.embeddedInGhostKitchen === true;
  const board = useRpc(orderUpBoard);
  const shown = useQuery({queryKey:["order-up.board", host.id], queryFn:() => board({}),
    enabled:!embedded, refetchInterval:15000});
  const builder = useBuilderLive(host.id);
  const entities = useNowEntities(host.id);
  const settings = useSettings(focusSettings);
  const kitchen = useRpc(kitchenRpc);
  const readState = useRpc(orderUpCatchupState);
  const gitQueue = useQuery({queryKey:["order-up.git-queue",host.id],
    queryFn:()=>kitchen({action:"queue_status"}), enabled:!embedded,refetchInterval:15000,retry:false});
  const state = useQuery({queryKey:["order-up.catchup.state",host.id],
    queryFn:()=>readState({agentIds:selectReceiptBackfillAgentIds(entities.agents,Date.now())}),
    enabled:!embedded,refetchInterval:15000,retry:false});
  const alias = shouldShowHostAlias(hosts.length, hostInfo.data?.alias)
    ? resolveHostDisplayAlias({
        configuredAlias:hostInfo.data?.alias,
        hostLabel:host.label,
        serverId:host.id,
      })
    : null;
  if (embedded) return null;
  const label = sidebarNowLabel(alias, {
    board:shown, queue:gitQueue, state, settings, builder,
    nowMs:Date.now(), entities, hostId:host.id,
  });
  return <SidebarRow icon="LayoutDashboard"
    active={currentScreen?.screenId === "order-up"}
    label={label}
    onPress={() => openScreen({screenId:"order-up", params:{tab:resolveOrderUpEntryTab(), navSeq:String(Date.now())}})}/>;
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

  const removeRow = registerOrderUpRow(client, OrderUpItem);

  // Beside an agent's chat, and on the sidebar row of the workspace it works in.
  client.addAgentPanel({id:"order-up-workstream", title:"order up", icon:"LayoutDashboard",
    Component:props => <AgentWorkstream {...props} openOrderUp={input => client.openScreen(input)}/>});
  client.addWorkspaceRowBadgeItem({id:"order-up-stage", title:"order up stage", icon:"GitBranch",
    Component:WorkspaceStage});
  const stopFooter = contributeExpediterFooter(client);
  const stopRunCards = contributeRunCards(client);
  return () => {
    stopFooter?.();
    stopRunCards();
    return removeRow();
  };
}
