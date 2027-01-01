import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

const count = z.number().int().nonnegative().max(0xffff_ffff);
const counts = z.object({
  needsOwner: count,
  driving: count,
  waitingExternal: count,
  parked: count,
});

const status = z.discriminatedUnion("state", [
  z.object({ state: z.enum(["active", "shadow"]), counts: counts.strict() }).strict(),
  z.object({ state: z.enum(["held", "off", "unavailable", "stale", "corrupt"]) }).strict(),
]);
export type ExpediterStatus = z.infer<typeof status>;

export const expediterStatus = defineRpc({
  name: "order-up.expediter.status",
  input: z.object({}).strict(),
  output: status,
});

// The controller suppresses counts when the sweep is stale, in the future or uninitialized.
// Only the four open-work counters cross the RPC boundary. Never forward a hold reason.
const aggregate = z.object({
  mode: z.enum(["active", "shadow", "off"]),
  corrupt: z.boolean(),
  driveCounts: counts.extend({ done: count }).nullable(),
});
// Older servers also returned hold: null on a failed flow read. Require positive
// confirmation from the ledger snapshot and agreement with the flow map.
const summary = z.discriminatedUnion("expediterHold", [
  z.object({ expediterHold: z.literal("clear"), hold: z.null(), expediter: aggregate }),
  z.object({ expediterHold: z.literal("held"), hold: z.string().min(1), expediter: aggregate }),
]);

export function projectExpediterStatus(raw: unknown): ExpediterStatus {
  const result = summary.safeParse(raw);
  if (!result.success) return { state: "unavailable" };
  const { expediter, expediterHold } = result.data;
  if (expediter.corrupt) return { state: "corrupt" };
  if (expediter.mode === "off") return { state: "off" };
  if (expediterHold === "held") return { state: "held" };
  if (!expediter.driveCounts) return { state: "stale" };
  return { state: expediter.mode, counts: counts.parse(expediter.driveCounts) };
}
