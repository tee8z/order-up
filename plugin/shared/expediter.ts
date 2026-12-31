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

const advice = z.object({
  answer: z.string(),
  reason: z.string(),
  alternatives: z.array(z.string().min(1).max(180)).max(2).default([]),
});
export type Advice = z.infer<typeof advice>;

// Keep the recommendation first, preserve explicit worker choices and never pad an open question.
export function answerChoices(slide: QuestionSlide, suggestion: Advice | null | undefined) {
  const options = slide.options.length ? slide.options : (suggestion?.alternatives ?? []);
  const seen = new Set<string>();
  return [suggestion?.answer ?? "", ...options]
    .map((answer) => answer.trim())
    .filter((answer) => {
      const key = answer.toLowerCase();
      if (!key || answer.length > 2000 || seen.has(key)) return false;
      seen.add(key);
      return true;
    })
    .slice(0, 3);
}

export const expediterAdvice = defineRpc({
  name: "order-up.expediter.advice",
  input: z.object({ runId, revision }),
  output: advice.nullable(),
});

export const expediterAnswer = defineRpc({
  name: "order-up.expediter.answer",
  input: z.object({ runId, revision, answer: z.string().trim().min(1).max(2000) }),
  output: z.enum(["sent", "stale", "busy"]),
});
