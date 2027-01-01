import { defineRpc } from "@getpaseo/plugin";
import { z } from "zod";

export const personalProvider = z.enum(["claude", "codex"]);
export type PersonalProvider = z.infer<typeof personalProvider>;

// The server alone selects a route. A confirmation can narrow it, never override it.
export const personalAssistant = defineRpc({
  name: "order-up.personal-assistant",
  input: z.discriminatedUnion("action", [
    z.object({ action: z.literal("check"), hostId: z.string().min(1) }).strict(),
    z.object({
      action: z.literal("open"), hostId: z.string().min(1), expected: personalProvider,
    }).strict(),
  ]),
  output: z.discriminatedUnion("state", [
    z.object({ state: z.literal("ready"), provider: personalProvider }).strict(),
    z.object({ state: z.literal("open"), agentId: z.string().uuid() }).strict(),
    z.object({ state: z.enum(["unavailable", "no_capacity", "held", "unconfirmed"]) }).strict(),
  ]),
});
