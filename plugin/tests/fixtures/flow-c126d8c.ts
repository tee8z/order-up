// plugin/shared/flow.ts at c126d8c, the last plugin before kinds, kept as it was below this
// comment. flow-kinds.test.mjs reads the controller's document with it: a plugin installed
// before kinds must still parse what a newer controller prints.
import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

// One repository's factory as a flow map: the stations a task passes, the checks the
// repository declares at each, and the tasks at each station now. Built by the
// controller's store reader; no tracker or GitHub read is involved.

const check = z.object({id:z.string(), name:z.string(), runnable:z.boolean(),
  triggers:z.array(z.string())});

const ticket = z.object({
  runId:z.string(), issueRef:z.string().nullable(), issueId:z.number().nullable(),
  title:z.string(), stage:z.string(),
  state:z.enum(["moving","waiting","decision","stopped","stopping","done","cancelled","closed"]),
  waiting:z.boolean(), attempt:z.number().int(), attempts:z.number().int(),
  since:z.string().nullable(), started:z.string().nullable(), updated:z.string().nullable(),
  summary:z.string(), failedCheck:z.string().nullable(), placed:z.boolean(),
  pr:z.string().nullable(),
  environments:z.array(z.string()).optional(), passed:z.boolean().optional(),
  followUp:z.object({runId:z.string(), stage:z.string(), state:z.string(), updated:z.string().nullable(),
    summary:z.string()}).nullable().optional(),
});

const station = z.object({id:z.string(), label:z.string(), checks:z.array(check),
  tickets:z.array(ticket)});

const lineCheck = z.object({id:z.string(), name:z.string(), triggers:z.array(z.string()),
  runnable:z.boolean(), last:z.object({runId:z.string(), stage:z.string(), state:z.string(),
    updated:z.string().nullable(), summary:z.string(), failedCheck:z.string().nullish()}).nullable()});

const target = z.object({
  id:z.string(), name:z.string(), project:z.string().nullable(), repository:z.string().nullable(),
  branch:z.string().nullable(), checksError:z.string().nullable(), checksRead:z.string().nullable(),
  stations:z.array(station),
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
export type FlowShared = z.infer<typeof shared>;
export type LineCheck = z.infer<typeof lineCheck>;

export const orderUpFlow = defineRpc({name:"order-up.flow", input:z.object({}), output:flowDocument});
