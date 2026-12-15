import { mkdir } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import type { PluginHandlerContext } from "@getpaseo/plugin/server";

export function discussionRoot() {
  return join(homedir(), ".local/state/order-up/discussions");
}

// Older threads used their private state directory as the workspace.
export function matchesDiscussion(cwd: string, directory: string) {
  return cwd === discussionRoot() || cwd === directory;
}

type Paseo = PluginHandlerContext["paseo"];

// Passing cwd alone provisions a new workspace for every agent, even for
// identical paths. Let the daemon deduplicate concurrent opens and retries.
export async function createDiscussionAgent(
  paseo: Paseo,
  request: Omit<Parameters<Paseo["agents"]["create"]>[0], "cwd" | "background">,
) {
  const path = discussionRoot();
  await mkdir(path, { recursive: true, mode: 0o700 });
  const workspace = await paseo.workspaces.create({
    source: { kind: "directory", path },
    title: "Order Up decisions",
    background: true,
    idempotencyKey: "order-up-discussions-v1",
  });
  return workspace.agents.create({ ...request, background: true });
}
