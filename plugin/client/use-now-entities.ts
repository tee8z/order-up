import { useMemo } from "react";
import { useAgents, useProjects, useWorkspaces } from "@getpaseo/plugin/client";
import {
  decodeAgents, decodeProjects, decodeWorkspaces,
  encodeAgentGroup, encodeProjectGroup, encodeWorkspaceGroup,
} from "./andon-view";

// The sidebar and Now must resolve the same workspace, project and agent identities.
export function useNowEntities(hostId: string) {
  const projectGroups = useProjects({hosts:[hostId], groupBy:encodeProjectGroup});
  const workspaceGroups = useWorkspaces({
    hosts:[hostId],
    where:ws => !ws.background && !ws.archivingAt,
    groupBy:encodeWorkspaceGroup,
  });
  const agentGroups = useAgents({
    hosts:[hostId],
    where:agent => !agent.background && agent.status !== "closed",
    groupBy:encodeAgentGroup,
  });
  const projects = useMemo(() => decodeProjects(projectGroups), [projectGroups]);
  const workspaces = useMemo(() => decodeWorkspaces(workspaceGroups), [workspaceGroups]);
  const agents = useMemo(() => decodeAgents(agentGroups), [agentGroups]);
  return {projects, workspaces, agents};
}
