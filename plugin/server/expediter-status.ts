import { projectExpediterStatus, type ExpediterStatus } from "../shared/expediter-status";
import { orderUpGet } from "./order-up-http";

export async function readExpediterStatus(env: NodeJS.ProcessEnv = process.env): Promise<ExpediterStatus> {
  try {
    const response = await orderUpGet("/api/v1/summary", { env, maxBytes: 64 * 1024, timeoutMs: 2500 });
    if (response.status === 200) return projectExpediterStatus(JSON.parse(response.body));
  } catch {
    // Never put server diagnostics, transport failures or a cached count in a chat.
  }
  return { state: "unavailable" };
}
