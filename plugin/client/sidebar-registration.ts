import type { PluginClientContext, PluginSidebarItemProps } from "@getpaseo/plugin/client";
import type { ComponentType } from "react";
import { hostContributionId, hostSidebarTitle, orderUpHostInfo } from "../shared/host";

// Paseo groups matching item IDs across installations. Keep a usable entry
// during startup, then give each installation its own row as identity arrives.
export function registerOrderUpRow(client: PluginClientContext, Component: ComponentType<PluginSidebarItemProps>) {
  const add = (id: string | null, alias: string | null) => client.addSidebarHeaderItem({
    id: hostContributionId("order-up", id),
    title: hostSidebarTitle("order up", alias),
    Component,
  });
  let remove = add(null, null);
  let disposed = false;
  const identify = async () => {
    // Resolve against this installation even when the app's host list is unavailable.
    const info = await client.rpc(orderUpHostInfo, {}).catch(() => null);
    if (disposed) return;
    const self = info?.serverId ? null : (await client.paseo.hosts.list()).self;
    const id = info?.serverId || self?.serverId;
    if (disposed || !id) return;
    const previous = remove;
    remove = add(id, info?.alias ?? self?.label ?? null);
    await previous();
  };
  void identify().catch(() => { /* Keep the initial row if host discovery fails. */ });
  return () => {
    disposed = true;
    return remove();
  };
}
