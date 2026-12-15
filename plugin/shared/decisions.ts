import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

import {trackerTiming,pullTiming} from "./delivery";

const decisionCall = z.object({
  waitId: z.number().int().positive(),
  requestHash: z.string().regex(/^[a-f0-9]{64}$/),
  question: z.string(),
  agentId: z.string().uuid().optional(),
  delivered: z.boolean().default(false),
});
export type DecisionCall = z.infer<typeof decisionCall>;

const fields = z.object({
  decisionCalls: z.array(decisionCall).optional(),
  key: z.string(), label: z.string(), title: z.string(), status: z.string(),
  issueRef:z.string().optional(), timing:trackerTiming.optional(), pullTiming:pullTiming.optional(),
  detail: z.string().optional(), url: z.string().optional(), issueId: z.number().optional(),
  requires: z.array(z.string()), progress: z.tuple([z.number(), z.number()]).optional(),
  decisionSince:z.number().optional(), discussedAt:z.string().optional(),
  assignees:z.array(z.string()).optional(), decisionOwners:z.array(z.string()).optional(),

  intakeProject:z.string().optional(), headline:z.string().optional(), linkedIncident:z.string().optional(), evidenceId:z.string().optional(),
  run: z.string().optional(), kind:z.string().optional(), date:z.string().optional(),
  worker:z.object({runId:z.string(),agentId:z.string(),session:z.string(),role:z.string()}).optional(),
  childActive:z.boolean().optional(), related:z.array(z.string()).optional(), prUrl:z.string().optional(), pullRequests:z.array(z.string()).optional(),
});
export type DecisionNode = z.infer<typeof fields> & {children: DecisionNode[]};
export const decisionRows = z.array(fields.pick({ issueId: true, issueRef: true, decisionCalls: true }));
export type DecisionRow = z.infer<typeof decisionRows>[number];

const node: z.ZodType<DecisionNode> = fields.extend({children: z.lazy(() => z.array(node))});
export const board = z.object({planId:z.number().nullable().optional(),planKeys:z.array(z.string()).optional(),planTiming:trackerTiming.optional(),plan: z.string(), observed: z.string(), roadmapStale:z.boolean().optional(), roadmapObserved:z.string().optional(), done: z.number().optional(), warning:z.string().optional(),
  discussionWarning:z.string().optional(), intakeMonitors:z.array(z.object({name:z.string(),project:z.string().nullable()})).optional(),
  incidentProjects:z.array(z.string()).optional(), dashboards:z.record(z.string(),z.string()).optional(), intakeWarning:z.string().optional(), streams:z.array(z.object({key:z.string(),title:z.string(),status:z.string(),
    keys:z.array(z.string()),activeKeys:z.array(z.string()),callKeys:z.array(z.string()),kind:z.string().optional()})), total: z.number().optional(), nodes: z.array(node)});
export const orderUpSnapshot = defineRpc({name:"order-up.snapshot", input:z.object({}), output:board});
export const orderUpDiscuss = defineRpc({name:"order-up.discuss", input:z.object({plan:z.string().min(1).max(100),key:z.string().min(1).max(160),reading:z.string().regex(/^reading:[a-f0-9]{64}$/).optional()}),
  output:z.object({agentId:z.string().uuid()})});

export function responsibility(row:DecisionNode) {
  const names=(users:string[])=>users.map(name=>"@"+name).join(", ");
  const parts=[];
  if (row.assignees?.length) parts.push("Assigned to "+names(row.assignees));
  if (row.decisionOwners?.length) parts.push("Decision from "+names(row.decisionOwners));
  return parts.join(" · ");
}

export const orderUpIntake = defineRpc({name:"order-up.intake", input:z.object({
  plan:z.string().min(1).max(100), reading:z.string().regex(/^reading:[a-f0-9]{64}$/),
  evidenceId:z.string().regex(/^[a-f0-9]{64}$/), existing:z.string().regex(/^[A-Z][A-Z0-9]*-[0-9]+$/).optional(),
}),output:z.object({issue:z.string().regex(/^[A-Z][A-Z0-9]*-[0-9]+$/)})});
