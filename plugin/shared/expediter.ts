import { defineRpc } from "@getpaseo/plugin";
import { feedbackTarget } from "./paseo-threads";
import { z } from "zod";

const runId = z.string().uuid();
const revision = z.string().length(64);
const slide = z.object({
  revision,
  direct: feedbackTarget.nullable(),
  prompt: z.string(),
  recommendation: z.string().nullable(),
  rationale: z.string().nullable(),
  options: z.array(z.string()),
  conversation: z.string().nullable(),
  mode: z.enum(["chat", "direct", "inspect"]),
});
export type QuestionSlide = z.infer<typeof slide>;

export const expediterQuestion = defineRpc({
  name: "order-up.expediter.question",
  input: z.object({ runId }),
  output: slide.nullable(),
});

export const expediterAdvice = defineRpc({
  name: "order-up.expediter.advice",
  input: z.object({ runId, revision }),
  output: z.object({ answer: z.string(), reason: z.string() }).nullable(),
});

export const expediterAnswer = defineRpc({
  name: "order-up.expediter.answer",
  input: z.object({ runId, revision, answer: z.string().trim().min(1).max(2000) }),
  output: z.enum(["sent", "stale", "busy"]),
});
