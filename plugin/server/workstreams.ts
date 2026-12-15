import {
  workstreamHistory,
  orderUpBoardDocument,
  type WorkstreamHistory,
  type OrderUpBoard,
} from "../shared/workstreams";
import type { PluginHandlerContext } from "@getpaseo/plugin/server";
import { flowDocument, type FlowDocument } from "../shared/flow";
import { extractErrorMessage, orderUpGet } from "./order-up-http";

// Reads stored workstreams board from order-up-server over loopback HTTP.
export async function orderUpBoardState(): Promise<OrderUpBoard> {
  const reply = await orderUpGet("/api/v1/workstreams", { timeoutMs: 10_000 });
  if (reply.status !== 200) {
    throw new Error(extractErrorMessage(reply.body, "Workstreams board is unavailable."));
  }
  return orderUpBoardDocument.parse(JSON.parse(reply.body));
}

// Each repository's kitchen as a flow map, read from order-up-server over loopback HTTP.
export async function orderUpFlowMap(): Promise<FlowDocument> {
  const reply = await orderUpGet("/api/v1/flow", { timeoutMs: 10_000 });
  if (reply.status !== 200) {
    throw new Error(extractErrorMessage(reply.body, "Flow map is unavailable."));
  }
  return flowDocument.parse(JSON.parse(reply.body));
}

// One workstream's history, read from order-up-server over loopback HTTP.
export async function orderUpWorkstreamHistory({
  issueRef,
}: {
  issueRef: string;
}): Promise<WorkstreamHistory> {
  const reply = await orderUpGet(
    `/api/v1/workstreams/${encodeURIComponent(issueRef)}`,
    { timeoutMs: 10_000 },
  );
  if (reply.status === 404) {
    return null;
  }
  if (reply.status !== 200) {
    throw new Error(extractErrorMessage(reply.body, "Workstream history is unavailable."));
  }
  return workstreamHistory.parse(JSON.parse(reply.body));
}

// The metadata key an agent carries when somebody filed it. Labels belong to the runs
// order up starts; this says which work a person put an agent on, which is a different
// claim and must not be mistaken for one.
export const FILED = "order-up";

export async function fileAgent(
  { agentId, issueRef }: { agentId: string; issueRef: string | null },
  { paseo }: PluginHandlerContext,
): Promise<{ filedAs: string | null }> {
  // null removes the key, so unfiling is the same call with nothing to file it under.
  await paseo.agents
    .ref(agentId)
    .setMetadata({ [FILED]: issueRef ? { workstream: issueRef } : null });
  return { filedAs: issueRef };
}
