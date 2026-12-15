import { orderService, type DeskAnswer } from "./order-service";
import { extractErrorMessage, orderUpGet, orderUpPost } from "./order-up-http";

// One request to the order desk over order-up-server loopback HTTP:
// - detail reads use GET /api/v1/orders/{id} or GET /api/v1/orders/by-run/{run_id}
// - mutations use POST /api/v1/desk with X-Order-Up-Local: 1
export async function httpDesk(
  request: Record<string, unknown>,
  timeout: number,
  env: NodeJS.ProcessEnv = process.env,
): Promise<DeskAnswer> {
  if (request.action === "detail") {
    const orderId = typeof request.order_id === "string" ? request.order_id : null;
    const runId = typeof request.run_id === "string" ? request.run_id : null;
    const path = orderId
      ? `/api/v1/orders/${encodeURIComponent(orderId)}`
      : runId
        ? `/api/v1/orders/by-run/${encodeURIComponent(runId)}`
        : null;
    if (!path) {
      return { refused: { message: "Missing order_id or run_id", moved: false } };
    }
    let reply;
    try {
      reply = await orderUpGet(path, { timeoutMs: timeout, env });
    } catch (error) {
      if (error instanceof Error && error.name === "AbortError") {
        throw new Error(
          "The order desk did not answer in time. Reload the order to see what was recorded.",
        );
      }
      throw error;
    }
    if (reply.status === 404) {
      return {
        refused: {
          message: extractErrorMessage(reply.body, "Work order not found."),
          moved: false,
        },
      };
    }
    if (reply.status !== 200) {
      throw new Error(extractErrorMessage(reply.body, "The order desk is unavailable."));
    }
    return { detail: JSON.parse(reply.body) };
  }

  let reply;
  try {
    reply = await orderUpPost("/api/v1/desk", request, { timeoutMs: timeout, env });
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw new Error(
        "The order desk did not answer in time. Reload the order to see what was recorded.",
      );
    }
    throw error;
  }
  if (reply.status !== 200) {
    throw new Error(extractErrorMessage(reply.body, "The order desk is unavailable."));
  }
  try {
    return JSON.parse(reply.body) as DeskAnswer;
  } catch {
    throw new Error("The order desk gave an unreadable answer.");
  }
}

// The handlers the plugin registers (index.server.ts), over the loopback HTTP desk above.
export const { orderDetailOf, orderChange } = orderService((req, timeout) =>
  httpDesk(req, timeout),
);
