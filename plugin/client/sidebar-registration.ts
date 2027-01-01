import type { PluginClientContext, PluginSidebarItemProps } from "@getpaseo/plugin/client";
import { createElement, useEffect, type ComponentType } from "react";
import { hostContributionId, hostSidebarTitle, orderUpHostInfo } from "../shared/host";

// Paseo coalesces matching item IDs across installations. When it mounts one
// shared row, move that installation to its own ID so the next can mount too.
// This path needs neither a healthy controller nor a successful discovery RPC.
export function registerOrderUpRow(client: PluginClientContext, Component: ComponentType<PluginSidebarItemProps>) {
  function StartupRow(props: PluginSidebarItemProps) {
    const { id, label } = props.host;
    useEffect(() => { bind(id, label); }, [id, label]);
    return createElement(Component, props);
  }

  const add = (id: string | null, alias: string | null) => client.addSidebarHeaderItem({
    id: hostContributionId("order-up", id),
    title: hostSidebarTitle("order up", alias),
    Component: id ? Component : StartupRow,
  });
  let remove = add(null, null);
  let bound = false;
  let disposed = false;
  function bind(id: string, alias: string | null) {
    if (disposed || bound || !id.trim()) return;
    const previous = remove;
    remove = add(id, alias);
    bound = true;
    void Promise.resolve(previous()).catch(() => { /* The scoped row is already registered. */ });
  }

  // A collapsed sidebar cannot supply props. Either discovery source can
  // stall during startup, so let the first available identity bind the row.
  const identify = async () => {
    const info = await client.rpc(orderUpHostInfo, {});
    if (info.serverId) bind(info.serverId, info.alias);
  };
  const identifySelf = async () => {
    const {self} = await client.paseo.hosts.list();
    if (self?.serverId) bind(self.serverId, self.label ?? null);
  };
  void Promise.allSettled([identify(), identifySelf()]);
  return () => {
    disposed = true;
    return remove();
  };
}
