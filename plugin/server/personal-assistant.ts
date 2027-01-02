import { execFile } from "node:child_process";
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import type { PluginHandlerContext } from "@getpaseo/plugin/server";
import { z } from "zod";
import { personalAssistant } from "../shared/personal-assistant";
import { readExpediterStatus } from "./expediter-status";
import { resolveEmbeddedInGhostKitchen } from "./host";
import { orderUpGet } from "./order-up-http";
import { isHostedChatRepliesEnabled } from "./paseo-threads";
import { matchesSession, selectSubscription, subscriptionPool, type Candidate } from "./personal-subscriptions";
import { selectSafeChildEnv } from "./usage/shared";

type Request = z.infer<typeof personalAssistant.input>;
type Reply = z.infer<typeof personalAssistant.output>;
type Paseo = PluginHandlerContext["paseo"];
const run = promisify(execFile);

async function sessionReports(home: string, id: string, env: NodeJS.ProcessEnv): Promise<unknown> {
  const { stdout } = await run("paseo", ["usage", "ls", "--json", "--refresh", "--home", home, "--agent", id], {
    timeout: 10_000, maxBuffer: 1024 * 1024, env: selectSafeChildEnv(env),
  });
  return JSON.parse(stdout);
}

// Creating a native chat launches its harness before scoped usage is available.
// Read only the operator-pinned, already resident session. An archived or closed
// chat cannot establish a usage scope and must never be started here.
async function confirmedChat(
  paseo: Paseo, home: string, route: Candidate, env: NodeJS.ProcessEnv,
  usage: typeof sessionReports,
): Promise<boolean> {
  const { agentId, provider, model } = route;
  const ref = paseo.agents.ref(agentId);
  const mode = provider === "codex" ? "read-only" : "plan";
  async function currentScope() {
    const { agent } = await ref.refresh() ?? {};
    if (!agent || agent.id !== agentId || agent.archivedAt != null || agent.status !== "idle" ||
        agent.activeTurn || agent.pendingPermissions.length || agent.providerUnavailable ||
        agent.background || agent.internal || agent.currentModeId !== mode ||
        agent.provider !== provider || agent.model !== model ||
        (agent.runtimeInfo && (agent.runtimeInfo.provider !== provider ||
          (agent.runtimeInfo.model != null && agent.runtimeInfo.model !== model) ||
          (agent.runtimeInfo.modeId != null && agent.runtimeInfo.modeId !== mode))) ||
        Object.keys(agent.labels).some(key => key.startsWith("order-up."))) return null;
    // Stock 0.21.6 keys scoped usage by the live session and its actual model.
    return agent.usageScopeKey?.endsWith(":" + model) ? agent.usageScopeKey : null;
  }
  const scope = await currentScope();
  if (!scope) return false;
  const reports = await usage(home, agentId, env);
  return await currentScope() === scope && matchesSession(route, reports, Date.now());
}

// Called only on an explicit press. Checking never creates an agent. Opening
// repeats selection and requires a new confirmation if the winner changed.
export async function handlePersonalAssistant(
  request: Request, { paseo }: PluginHandlerContext,
  env: NodeJS.ProcessEnv = process.env, usage = sessionReports,
): Promise<Reply> {
  try {
    const pool = subscriptionPool(env.ORDER_UP_PERSONAL_SUBSCRIPTIONS);
    if (!pool.length || resolveEmbeddedInGhostKitchen(env) || isHostedChatRepliesEnabled(env)) {
      return { state: "unavailable" };
    }
    const home = env.PASEO_HOME?.trim() || join(env.HOME || homedir(), ".paseo");
    const serverId = (await paseo.hosts.list()).self?.serverId;
    if (!serverId || serverId !== request.hostId ||
        (await readFile(join(home, "server-id"), "utf8")).trim() !== serverId) return { state: "unavailable" };
    const response = await orderUpGet("/api/v1/providers?refresh=true", { env, timeoutMs: 15_000 });
    if (response.status !== 200) return { state: "unavailable" };
    const status = await readExpediterStatus(env);
    if (status.state === "held") return { state: "held" };
    if (status.state !== "active" && status.state !== "shadow") return { state: "unavailable" };
    const snapshot: unknown = JSON.parse(response.body);
    let unconfirmed = false;
    for (const entry of pool) {
      const route = selectSubscription([entry], snapshot, Date.now());
      if (!route) continue;
      // A global reading (including a connected provider with unknown auth)
      // can only nominate a candidate. Verify its actual launch on both presses.
      const confirmed = await confirmedChat(paseo, home, route, env, usage).catch(() => false);
      if (!confirmed) {
        unconfirmed = true;
        continue;
      }
      // Scoped usage can wait on a provider. Honor a hold placed during that read.
      const latest = await readExpediterStatus(env);
      if (latest.state === "held") return { state: "held" };
      if (latest.state !== "active" && latest.state !== "shadow") return { state: "unavailable" };
      if (!selectSubscription([entry], snapshot, Date.now())) return { state: "unconfirmed" };
      if (request.action === "check" || route.provider !== request.expected) {
        return { state: "ready", provider: route.provider };
      }
      return { state: "open", agentId: route.agentId };
    }
    return { state: unconfirmed ? "unconfirmed" : "no_capacity" };
  } catch {
    return { state: "unavailable" };
  }
}
