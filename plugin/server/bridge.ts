import type { RpcInput } from "@getpaseo/plugin";
import { kitchenRpc, result } from "../shared/contracts";
import { extractErrorMessage, orderUpPost } from "./order-up-http";

// Dispatches typed RPC calls to order-up-server over loopback HTTP (POST /api/v1/rpc).
export async function request(input: RpcInput<typeof kitchenRpc>) {
  let reply;
  try {
    reply = await orderUpPost("/api/v1/rpc", input, { timeoutMs: 45_000 });
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw new Error("Inbox request timed out. Refresh before retrying.");
    }
    throw error;
  }
  if (reply.status !== 200) {
    throw new Error(extractErrorMessage(reply.body, "Inbox service is unavailable."));
  }
  const parsed = result.safeParse(JSON.parse(reply.body));
  if (!parsed.success) {
    const details = parsed.error.issues
      .slice(0, 3)
      .map((entry) => `${entry.path.join(".") || "response"}: ${entry.message}`)
      .join("; ");
    const remaining = parsed.error.issues.length - 3;
    const more = remaining > 0 ? ` (+${remaining} more)` : "";
    throw new Error(`Unexpected inbox response format (${details}${more}).`);
  }
  return parsed.data;
}
