import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

// One repository's kitchen as a flow map: the stations a task passes, the checks the
// repository declares at each, and the tasks at each station now. Built by the
// controller's store reader; no tracker or GitHub read is involved.

const check = z.object({id:z.string(), name:z.string(), runnable:z.boolean(),
  triggers:z.array(z.string())});

// A station the order skipped, with why and who said so: the controller for a station
// passed without evidence, else the person or agent whose amendment skipped it.
const skippedStation = z.object({key:z.string(), name:z.string(), reason:z.string(), actor:z.string().nullable()});

// A newer version of the order's kind. noChange is true when accepting it would change
// no pending station; blocked says why it cannot be accepted now.
const offer = z.object({kind:z.string(), fromVersion:z.number().int(), toVersion:z.number().int(),
  summary:z.string().nullish(), blocked:z.string().nullish(), noChange:z.boolean()});

const ticket = z.object({
  runId:z.string(), issueRef:z.string().nullable(), issueId:z.number().nullable(),
  title:z.string(), stage:z.string(),
  // Any word: an unknown state reads as "? Unknown" (flow-view.ts) rather than rejecting
  // the whole document. A plugin before kinds listed the states, so the controller adds none.
  state:z.string(),
  waiting:z.boolean(), fixRound: z.number().int().optional(), canRetry:z.boolean().optional(), attempt:z.number().int(), attempts:z.number().int(),
  since:z.string().nullable(), started:z.string().nullable(), updated:z.string().nullable(),
  summary:z.string(), failedCheck:z.string().nullable(), placed:z.boolean(),
  pr:z.string().nullable(),
  environments:z.array(z.string()).optional(), passed:z.boolean().optional(),
  followUp:z.object({runId:z.string(), stage:z.string(), state:z.string(), updated:z.string().nullable(),
    summary:z.string()}).nullable().optional(),
  // The work order, when the run has one. Optional, so this plugin reads a controller
  // from before kinds.
  kind:z.string().nullish(), kindVersion:z.number().int().nullish(), amended:z.number().int().min(0).optional(),
  skipped:z.array(skippedStation).optional(), offer:offer.nullish(),
  // On a kind's route only: the order's own station, when the kind's route lacks it.
  offRoute:z.object({key:z.string(), name:z.string(), origin:z.string()}).nullish(),
  // Why the work order could not be read, when it could not.
  orderUnknown:z.string().nullish(),
});

const station = z.object({id:z.string(), label:z.string(), checks:z.array(check),
  tickets:z.array(ticket), type:z.string().optional(), decider:z.string().optional()});

// One kind's route: its newest recorded version, with each order of the kind drawn once.
// kind is null for runs with no work order.
const route = z.object({kind:z.string().nullable(), name:z.string(), version:z.number().int().nullable(),
  stations:z.array(station)});

const lineCheck = z.object({id:z.string(), name:z.string(), triggers:z.array(z.string()),
  runnable:z.boolean(), last:z.object({runId:z.string(), stage:z.string(), state:z.string(),
    updated:z.string().nullable(), summary:z.string(), failedCheck:z.string().nullish()}).nullable()});

const target = z.object({
  id:z.string(), name:z.string(), project:z.string().nullable(), repository:z.string().nullable(),
  branch:z.string().nullable(), checksError:z.string().nullable(), checksRead:z.string().nullable(),
  stations:z.array(station), routes:z.array(route).optional(),
  extended:z.object({checks:z.array(check), tickets:z.array(ticket)}),
  deployed:z.object({checks:z.array(check), tickets:z.array(ticket)}),
  line:z.array(lineCheck), stoppedByOwner:z.number().int().min(0),
});

const shared = z.object({
  coding:z.object({running:z.number().int(), cleanup:z.number().int(), limit:z.number().int()}),
  builder:z.object({checking:z.array(z.object({runId:z.string(), issueRef:z.string().nullable(),
    target:z.string(), stageId:z.string()})), waiting:z.number().int(), limit:z.number().int()}),
  prs:z.object({open:z.number().int(), limit:z.number().int()}),
  starts:z.object({today:z.number().int(), limit:z.number().int(), day:z.string()}),
  hold:z.string().nullable(),
});

export const flowDocument = z.object({targets:z.array(target), shared, observed:z.string()});

export type FlowDocument = z.infer<typeof flowDocument>;
export type FlowTarget = z.infer<typeof target>;
export type FlowStation = z.infer<typeof station>;
export type FlowTicket = z.infer<typeof ticket>;
export type FlowCheck = z.infer<typeof check>;
export type FlowRoute = z.infer<typeof route>;
export type FlowOffer = z.infer<typeof offer>;
export type FlowShared = z.infer<typeof shared>;
export type LineCheck = z.infer<typeof lineCheck>;

export const orderUpFlow = defineRpc({name:"order-up.flow", input:z.object({}), output:flowDocument});
