import type { RpcInput } from "@getpaseo/plugin";
import { orderChangeInput, orderDetail, type orderDetailRpc, type OrderChange, type OrderChangeResult,
  type OrderDetail, type PendingSplit } from "../shared/orders";
import { ACTOR, deskRequest } from "./desk-request";

// The order desk's answer (factory/order_desk.py): one JSON object. A refusal is an
// answer, not a failure; a failure means the desk could not run.
export type DeskAnswer = {detail?:unknown; done?:{message:string}; refused?:{message:string; moved:boolean}};
export type Desk = (request:Record<string, unknown>, timeout:number) => Promise<DeskAnswer>;

const SPLIT_TIMEOUT = 120000;
const KEEP_FINISHED = 10 * 60 * 1000;
// Longer than the store's own 20 s wait for a write lock, so a busy controller delays a
// change rather than cutting it off part-way.
const CHANGE_TIMEOUT = 30000;
const DETAIL_TIMEOUT = 10000;

export function answer(reply:DeskAnswer):OrderChangeResult {
  if (reply.done) return {outcome:"done", message:reply.done.message, moved:false};
  if (reply.refused) return {outcome:"refused", message:reply.refused.message, moved:reply.refused.moved};
  throw new Error("The order desk gave an unreadable answer.");
}

// The plugin server's order handlers, over one desk. The live server passes the desk that
// runs factory/order_desk.py; a test passes its own.
export function orderService(desk:Desk, now:() => number = Date.now) {
  // A split asks the tracker for an issue, so it runs here in the background and the
  // screen shows its progress instead of waiting. One per order at a time. Only the
  // progress is kept in memory: a retry or an abandon reads the split's receipt in the
  // store, so both work after a restart.
  const splits = new Map<string, PendingSplit>();
  const stamp = () => new Date(now()).toISOString();

  async function read(asked:Record<string, unknown>):Promise<OrderDetail> {
    const reply = await desk({action:"detail", ...asked}, DETAIL_TIMEOUT);
    if (reply.refused) throw new Error(reply.refused.message);
    // Parsed again here, so the screen never gets a document the schema did not check.
    return orderDetail.parse(reply.detail);
  }

  function pendingFor(orderId:string):PendingSplit|null {
    const running = splits.get(orderId);
    if (!running) return null;
    // A finished split's answer is shown for ten minutes; the store's receipt and
    // amendment carry it after that.
    if (running.finished !== null && now() - Date.parse(running.finished) > KEEP_FINISHED) {
      splits.delete(orderId);
      return null;
    }
    return running;
  }

  function release(orderId:string, entry:PendingSplit, before:PendingSplit|undefined) {
    if (splits.get(orderId) !== entry) return;
    if (before) splits.set(orderId, before);
    else splits.delete(orderId);
  }

  async function run(entry:PendingSplit, request:Record<string, unknown>) {
    try {
      const result = answer(await desk(request, SPLIT_TIMEOUT));
      entry.state = result.outcome === "done" ? "done" : "refused";
      entry.message = result.message;
    } catch (error) {
      // Whatever went wrong, the split stops asking: the receipt in the store says what
      // was recorded, and the order offers Retry or Abandon from it.
      entry.state = "refused";
      entry.message = error instanceof Error ? error.message : String(error);
    } finally {
      entry.finished = stamp();
    }
  }

  async function startSplit(input:Extract<OrderChange, {action:"split"|"retry_split"}>):Promise<OrderChangeResult> {
    const before = splits.get(input.orderId);
    if (before?.state === "asking") {
      return {outcome:"refused", moved:false,
        message:"A split of this order is already asking the tracker. Wait for its answer below."};
    }
    // Claimed before the first await, so a second request for this order sees it.
    const entry:PendingSplit = {rev:input.expectedRev, kind:input.action === "split" ? input.kind : "",
      title:input.action === "split" ? input.title.trim() : "", state:"asking", message:null, started:stamp(),
      finished:null};
    splits.set(input.orderId, entry);
    let seen:OrderDetail;
    try {
      seen = await read({order_id:input.orderId});
    } catch (error) {
      release(input.orderId, entry, before);
      throw error;
    }
    // The route the person saw, checked in the store before the tracker is asked: a moved
    // route is refused here, in the same words as every other change.
    if (seen.order.routeRev !== input.expectedRev) {
      release(input.orderId, entry, before);
      return {outcome:"refused", moved:true, message:`The order’s route is at revision ${seen.order.routeRev}, ` +
        `not ${input.expectedRev}. Refresh the order and split it again.`};
    }
    let request:Record<string, unknown>;
    if (input.action === "retry_split") {
      // Only a split the store says can be retried at this revision: one that waits or
      // that the tracker refused. Its details come from its receipt, in the desk.
      const stored = seen.splits.find(split => split.rev === input.expectedRev && split.retry);
      if (!stored) {
        release(input.orderId, entry, before);
        return {outcome:"refused", moved:false,
          message:`No split of revision ${input.expectedRev} is waiting or refused. Reload the order.`};
      }
      entry.kind = stored.kind ?? "";
      entry.title = stored.title ?? "";
      request = {action:"retry_split", actor:ACTOR, order_id:input.orderId, expected_rev:input.expectedRev,
        reason:input.reason};
    } else {
      request = deskRequest(input);
    }
    void run(entry, request);
    return {outcome:"pending", moved:false,
      message:"Asking the tracker for the split issue. This screen does not wait; the receipt shows its progress."};
  }

  async function orderDetailOf(input:RpcInput<typeof orderDetailRpc>):Promise<OrderDetail> {
    const detail = await read("runId" in input ? {run_id:input.runId} : {order_id:input.orderId});
    return {...detail, pendingSplit:pendingFor(detail.order.id)};
  }

  async function orderChange(raw:unknown):Promise<OrderChangeResult> {
    // Parsed here as well as by the daemon: the schema is strict, so a request that names
    // an actor, or any field it does not list, is refused before anything runs.
    const input = orderChangeInput.parse(raw);
    if (input.action === "split" || input.action === "retry_split") return startSplit(input);
    if (splits.get(input.orderId)?.state === "asking") {
      return {outcome:"refused", moved:false,
        message:"A split of this order is asking the tracker. Change the order after it answers."};
    }
    return answer(await desk(deskRequest(input), CHANGE_TIMEOUT));
  }

  return {orderDetailOf, orderChange};
}
