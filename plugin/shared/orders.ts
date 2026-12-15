import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

// One work order, as the order desk (factory/order_desk.py) prints it: the planned route
// beside the actual one, each station's status and evidence, every amendment, what the
// controller recorded under the soft rules, the open offer and the split receipts. Read
// from the store only; no tracker or GitHub read is involved.

const id = z.string().regex(/^[0-9a-f-]{36}$/);
// A station key on an order's route: a kind's station id, or one with a number added.
const key = z.string().regex(/^[a-z][a-z0-9-]{0,47}$/);
const kindName = z.string().regex(/^[a-z][a-z0-9-]{0,31}$/);
const reason = z.string().trim().min(1).max(2000);

const evidence = z.object({entry:z.string(), actor:z.string(), reason:z.string(), at:z.string(),
  payload:z.record(z.string(), z.unknown())});

// Whether the owner can record evidence at a station, or skip it, and why not.
const permit = z.object({allowed:z.boolean(), why:z.string().nullable()}).nullable();

const station = z.object({
  key:z.string(), name:z.string(), type:z.string(), decider:z.string(), origin:z.string(),
  status:z.string(), waiting:z.boolean(), reason:z.string().nullable(), derived:z.boolean(),
  amendment:z.string().nullable(), entered:z.string().nullable().optional(), exited:z.string().nullable().optional(),
  missing:z.object({needs:z.array(z.string()), expects:z.array(z.string())}),
  evidence:z.array(evidence), failedCheck:z.string().nullish(),
  pipeline:z.boolean(), planned:z.boolean(), record:permit, skip:permit,
});

const plannedStation = z.object({key:z.string(), name:z.string(), type:z.string()});

const amendment = z.object({id:z.string(), action:z.string(), fromRev:z.number().int(), toRev:z.number().int().nullable(),
  actor:z.string(), reason:z.string(), at:z.string(), summary:z.string()});

const softRule = z.object({key:z.string(), name:z.string(), entry:z.string(), reason:z.string(),
  at:z.string().nullable(), recorded:z.boolean()});

const offer = z.object({kind:z.string(), fromVersion:z.number().int(), toVersion:z.number().int(),
  offered:z.string(), basedOnRev:z.number().int(), summary:z.string().nullish(), blocked:z.string().nullish(),
  stations:z.array(z.object({key:z.string(), name:z.string(), type:z.string(), origin:z.string(),
    status:z.string()})).optional()});

const split = z.object({rev:z.number().int(), status:z.string(), title:z.string().nullable(),
  kind:z.string().nullable(), kindName:z.string().nullable(), issue:z.string().nullable(), child:z.string().nullable(),
  updated:z.string(), waiting:z.boolean(),
  // Whether the split can be retried with its stored details or abandoned now, and what to do.
  retry:z.boolean(), abandon:z.boolean(), advice:z.string().nullable()});

// A split the plugin's server is running in the background, because it waits on the
// tracker and the screen does not. Kept in the server's memory only.
export const pendingSplit = z.object({rev:z.number().int(), kind:z.string(), title:z.string(),
  state:z.enum(["asking", "refused", "done"]), message:z.string().nullable(), started:z.string(),
  finished:z.string().nullable()});

export const orderDetail = z.object({
  order:z.object({id:z.string(), kind:z.string(), kindName:z.string(), kindVersion:z.number().int(),
    state:z.string(), title:z.string(), routeRev:z.number().int(),
    issues:z.array(z.object({issue_id:z.number(), identifier:z.string(), role:z.string()})),
    target:z.string().nullable(), created:z.string(), updated:z.string(), splitFrom:z.string().nullable()}),
  run:z.object({id:z.string(), attempt:z.number().int(), stage:z.string()}).nullable(),
  runStopped:z.boolean(), current:z.string().nullable(), complete:z.boolean(),
  planned:z.object({kind:z.string(), name:z.string(), version:z.number().int(), stations:z.array(plannedStation)}),
  stations:z.array(station),
  rows:z.array(z.object({planned:plannedStation.nullable(), actual:z.string().nullable()})),
  amendments:z.array(amendment), softRules:z.array(softRule),
  offer:offer.nullable(),
  offers:z.array(z.object({kind:z.string(), fromVersion:z.number().int(), toVersion:z.number().int(), state:z.string(),
    offered:z.string(), decidedBy:z.string().nullable(), decidedAt:z.string().nullable(), reason:z.string().nullable()})),
  splits:z.array(split), held:z.string().nullable(),
  kinds:z.array(z.object({kind:z.string(), name:z.string(), version:z.number().int()})),
  // Added by the plugin's server, never by the desk.
  pendingSplit:pendingSplit.nullish(),
});

export type OrderDetail = z.infer<typeof orderDetail>;
export type OrderStation = z.infer<typeof station>;
export type OrderAmendment = z.infer<typeof amendment>;
export type OrderOffer = z.infer<typeof offer>;
export type OrderSplit = z.infer<typeof split>;
export type PendingSplit = z.infer<typeof pendingSplit>;

export const orderDetailRpc = defineRpc({name:"order.detail",
  input:z.union([z.strictObject({runId:id}), z.strictObject({orderId:id})]), output:orderDetail});

// Every change the owner makes to an order from the phone. Each carries the route
// revision the person saw and a reason they entered. None carries an actor: the plugin's
// server says who acts (server/orders.ts), and a request that names one is refused.
const base = {orderId:id, expectedRev:z.number().int().min(1), reason};
export const orderChangeInput = z.discriminatedUnion("action", [
  z.strictObject({action:z.literal("record"), ...base, station:key,
    evidence:z.string().max(4000).optional(),
    // A decision records its choice and the options it was chosen from.
    // The screen applies the same limits first (client/order-view.ts decisionOptions).
    options:z.array(z.string().trim().min(1).max(200)).min(2).max(12)
      .refine(list => new Set(list).size === list.length, "List each option once.").optional(),
    choice:z.string().trim().min(1).max(200).optional()}),
  z.strictObject({action:z.literal("add"), ...base, after:key, name:z.string().trim().min(1).max(80),
    type:z.enum(["record", "decision"]), decider:z.enum(["owner", "agent"])}),
  z.strictObject({action:z.literal("skip"), ...base, stations:z.array(key).min(1).max(8)}),
  z.strictObject({action:z.literal("reorder"), ...base, stations:z.array(key).min(1).max(32)}),
  z.strictObject({action:z.literal("change_kind"), ...base, kind:kindName}),
  z.strictObject({action:z.literal("split"), ...base, kind:kindName, title:z.string().trim().min(1).max(200),
    description:z.string().max(4000).optional()}),
  // The same split again: its kind, title and issue text come from its receipt in the store.
  z.strictObject({action:z.literal("retry_split"), ...base}),
  z.strictObject({action:z.literal("abandon_split"), ...base}),
  z.strictObject({action:z.literal("accept_version"), ...base, version:z.number().int().min(1)}),
  z.strictObject({action:z.literal("decline_version"), ...base, version:z.number().int().min(1)}),
]);
export type OrderChange = z.infer<typeof orderChangeInput>;

// done: the change is written. refused: nothing was written, and moved says the route
// changed after the person read it. pending: a split asks the tracker in the background.
export const orderChangeOutput = z.object({outcome:z.enum(["done", "refused", "pending"]), message:z.string(),
  moved:z.boolean()});
export type OrderChangeResult = z.infer<typeof orderChangeOutput>;

export const orderChangeRpc = defineRpc({name:"order.change", input:orderChangeInput, output:orderChangeOutput});
