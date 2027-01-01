import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

// Where a workstream has got to. Ordered, so a row renders as a track.
export const STAGES = ["shaping","coding","verifying","review","pr","merged","live"] as const;

const track = z.object({stage:z.string(), index:z.number().int().min(0), stages:z.array(z.string())});

// One intended change. tracked is false when the tracker no longer lists its issue and
// the run is what order up still knows about it.
const workstream = z.object({
  issueRef:z.string().nullable(), issueId:z.number().nullable(), title:z.string(),
  status:z.string().nullable(), stage:z.string(), track,
  revision:z.string().optional(), needsYou:z.boolean(), runId:z.string().nullable(), attempt:z.number().nullable(),
  deployedTo:z.string().nullable(), movedAt:z.string().nullable(),
  prs:z.array(z.string()), tracked:z.boolean(),
  // The current runs of the ticket's other lines: check runs and PR follow-ups. They do
  // not place the row, but their threads belong to it.
  laneRuns:z.array(z.string()).default([]),
});

// Each item says why it is here, whose call it is, and what to do about it.
const attention = z.object({
  section:z.enum(["now","stopped","waiting","maintenance","earlier"]).catch("now").optional(),
  key:z.string(), issueRef:z.string().nullable(), issueId:z.number().nullable().optional(),
  title:z.string(), reason:z.string(),
  owner:z.string(), action:z.enum(["retry","queue","publish","decide","open"]),
  runId:z.string().optional(), attempt:z.number().nullable().optional(),
  attempts:z.number().nullable().optional(), stage:z.string().optional(),
  movedAt:z.string().nullable().optional(),
});

const project = z.object({key:z.string(), label:z.string(), repositories:z.array(z.string()),
  workstreams:z.array(workstream), needsYouCount:z.number().int().min(0)});

// pending is true before the controller has built a board. observed says when it did.
export const orderUpBoardDocument = z.object({
  projects:z.array(project), unfiled:z.array(workstream), needsYou:z.array(attention),
  needsYouCount:z.number().int().min(0), observed:z.string().nullable(), pending:z.boolean(),
});

export type OrderUpBoard = z.infer<typeof orderUpBoardDocument>;
export type Workstream = z.infer<typeof workstream>;
export type Attention = z.infer<typeof attention>;
export type OrderUpProject = z.infer<typeof project>;

export const orderUpBoard = defineRpc({name:"order-up.board", input:z.object({}), output:orderUpBoardDocument});

// One workstream's history, from order up's own records. No tracker is read, so
// opening a row waits on nothing.
const step = z.object({stage:z.string(), at:z.string().nullable()});
const attempt = z.object({
  runId:z.string(), attempt:z.number().int(), current:z.boolean(), stage:z.string(),
  outcome:z.string(), summary:z.string(), head:z.string().nullable(),
  pr:z.string().nullable(), started:z.string().nullable(), updated:z.string().nullable(),
  steps:z.array(step), agentIds:z.array(z.string()).default([]),
});
export const workstreamHistory = z.object({
  issueRef:z.string(), attempts:z.array(attempt), live:z.array(z.string()),
  prs:z.array(z.string()), runIds:z.array(z.string()), observed:z.string(),
}).nullable();

export type WorkstreamHistory = z.infer<typeof workstreamHistory>;
export type Attempt = z.infer<typeof attempt>;

// Direct orders and skills jobs also use eight-digit hexadecimal references.
const historyRef = z.string().regex(/^(?:[A-Z][A-Z0-9]*-[0-9]+|(?:PA|SKILLS)-[0-9a-f]{8})$/);

export const orderUpWorkstream = defineRpc({name:"order-up.workstream",
  input:z.object({issueRef:historyRef}),
  output:workstreamHistory});


// Filing a hand-started agent under the work it belongs to. order up labels the agents
// it starts; this is how an agent somebody started by hand joins them.
export const orderUpFileAgent = defineRpc({name:"order-up.file", input:z.object({
  agentId:z.string().uuid(),
  issueRef:z.string().regex(/^[A-Z][A-Z0-9]*-[0-9]+$/).nullable(),
}), output:z.object({filedAs:z.string().nullable()})});
