import { cleanReceiptText } from "../shared/catchup";

/** Strip RPC metadata, then redact before clipping text for the board. */
export function cleanRpcError(error: unknown, fallback = "Request failed."): string {
  const raw = error instanceof Error ? error.message : error;
  if (typeof raw !== "string") return fallback;
  const message = raw
    .replace(/^Request failed:\s*/i, "")
    .replace(/(?:^|\s+)(?:requestType|code)=\S+/g, "");
  return cleanReceiptText(message) ?? fallback;
}

export function formatCatchupError(error: unknown): string {
  return cleanRpcError(error, "Failed to load catch-up state.");
}
