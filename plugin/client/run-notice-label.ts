/** Pure presentation rules for Order Up run notices, shared by the card and its tests. */
export type NoticeTone = "success" | "warning" | "danger" | "muted";

export function noticeLabel(kind: string, prIsDraft = false): string {
  switch (kind) {
    case "question":
    case "needs_input":
      return "Needs your input";
    case "ready":
      return prIsDraft ? "Draft PR ready for review" : "Ready for review";
    case "merged":
      return "Merged";
    case "cancelled":
      return "Cancelled";
    case "worker_missing_result":
      return "Worker stopped without result";
    case "background_workspace_error":
      return "Background workspace failed";
    case "landing_recovery":
      return "Landing recovery in progress";
    case "landing_attention":
      return "Landing needs attention";
    default:
      return "Run update";
  }
}

export function noticeTone(kind: string): NoticeTone {
  switch (kind) {
    case "ready":
    case "merged":
      return "success";
    case "question":
    case "needs_input":
    case "worker_missing_result":
    case "background_workspace_error":
    case "landing_attention":
      return "warning";
    case "failed":
      return "danger";
    default:
      return "muted";
  }
}
