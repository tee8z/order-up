import { delivery, type Delivery } from "../shared/delivery";
import type { DecisionNode } from "../shared/decisions";
import { snapshot } from "./decisions";
import { orderUpPost } from "./order-up-http";

type Request = { plan: string; key: string; kind: "plan" | "stream" | "item" | "inbox" };
function* descend(nodes: DecisionNode[]): Generator<DecisionNode> {
  for (const node of nodes) {
    yield node;
    yield* descend(node.children);
  }
}

export async function deliveryTimes(request: Request): Promise<Delivery> {
  const env = process.env;
  if (request.kind === "inbox") {
    const id = Number(request.key);
    if (!Number.isSafeInteger(id) || id < 1) throw new Error("Invalid issue.");
    return readDelivery({ kind: "inbox", issueId: id }, env);
  }
  const board = await snapshot();
  if (board.plan !== request.plan) throw new Error("This plan has changed. Refresh the board.");
  const all = [...descend(board.nodes)];
  const node = all.find((n) => n.key === request.key);
  const stream = board.streams.find((s) => s.key === request.key);
  let roots: DecisionNode[], status: string;
  if (request.kind === "plan" && request.key === board.plan && board.planKeys) {
    const keys = new Set(board.planKeys);
    roots = board.nodes.filter((n) => keys.has(n.key));
    status = board.planTiming?.status || "unknown";
  } else if (request.kind === "stream" && stream) {
    const keys = new Set(stream.keys);
    roots = board.nodes.filter((n) => keys.has(n.key));
    status = stream.status;
  } else if (request.kind === "item" && node) {
    roots = [node];
    status = node.status;
  } else throw new Error("This work item is unavailable. Refresh the board.");
  const scoped = [...descend(roots)].filter((n) => n.kind !== "report" && n.kind !== "reading");
  const items = new Map<
    string,
    {
      ref: string;
      id?: number;
      timing?: DecisionNode["timing"];
      url?: string;
      boardState?: string;
      dependencies: string[];
      links: string[];
      pull?: DecisionNode["pullTiming"];
    }
  >();
  const append = (row: DecisionNode) => {
    const ref = row.issueRef || row.key;
    const prior = items.get(ref);
    const links = new Set([
      ...(prior?.links || []),
      ...(row.pullRequests || []),
      ...(row.prUrl ? [row.prUrl] : []),
    ]);
    items.set(ref, {
      ref,
      boardState: row.status,
      dependencies: [...new Set([...(prior?.dependencies || []), ...row.requires])],
      id: row.issueId || prior?.id,
      timing: (!row.issueRef ? row.timing : undefined) || prior?.timing,
      pull: row.pullTiming || prior?.pull,
      url: row.url || prior?.url,
      links: [...links],
    });
  };
  scoped.forEach(append);
  const linked = new Set([...items.values()].flatMap((i) => i.links.map((u) => u.toLowerCase())));
  // Configured GitHub observations can also serve a selected issue with the same canonical PR.
  for (const row of all)
    if (row.pullTiming && row.url && linked.has(row.url.toLowerCase())) append(row);
  const rootRef = request.kind === "item" && node ? node.issueRef || node.key : undefined;
  const asOf = Date.parse(board.roadmapObserved || board.observed) / 1000;
  const payload = {
    forecastKey: request.key,
    items: [...items.values()],
    status,
    asOf: board.roadmapStale ? asOf : Date.parse(board.observed) / 1000,
    planId: board.planId,
    root: request.kind === "plan" ? board.planTiming : undefined,
    rootRef,
    stale: Boolean(board.roadmapStale),
    kind: request.kind,
  };
  return readDelivery(payload, env);
}

async function readDelivery(
  payload: unknown,
  env: NodeJS.ProcessEnv = process.env,
): Promise<Delivery> {
  let reply;
  try {
    reply = await orderUpPost("/api/v1/delivery", payload, { timeoutMs: 16_000, env });
  } catch (err) {
    const detail = err instanceof Error && err.message ? ` (${err.message})` : "";
    throw new Error(`Recorded delivery times are unavailable on this builder${detail}.`);
  }
  if (reply.status !== 200) {
    throw new Error(`Recorded delivery times are unavailable on this builder (HTTP ${reply.status}).`);
  }
  try {
    return delivery.parse(JSON.parse(reply.body));
  } catch {
    throw new Error("The builder returned incomplete delivery data.");
  }
}
