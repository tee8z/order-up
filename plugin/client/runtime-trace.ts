import type {
  CardTone,
  RunRuntimeTrace,
  RuntimeMark,
  RuntimeSpanChild,
  RuntimeSpanNode,
  RuntimeTraceChange,
  RuntimeTraceDiff,
  RuntimeTraceDivergence,
  RuntimeTraceRecord,
  RuntimeTraceSummary,
} from "../shared/paseo-threads";

export interface IndexedTraceRecord {
  record: RuntimeTraceRecord;
  originalIndex: number;
}

export function traceRecordMatchesProof(
  record: RunRuntimeTrace,
  expected: { runId: string; attempt: number; roundId?: number | null },
): boolean {
  if (record.run_id !== expected.runId || record.attempt !== expected.attempt) {
    return false;
  }
  if (expected.roundId != null && record.round_id !== expected.roundId) {
    return false;
  }
  return true;
}

export function buildTraceProofKey(input: {
  runId: string;
  attempt: number;
  roundId?: number | null;
  summary: RuntimeTraceSummary;
}): string {
  return [
    input.runId,
    String(input.attempt),
    input.roundId == null ? "" : String(input.roundId),
    input.summary.test,
    String(input.summary.before_traces),
    String(input.summary.after_traces),
    String(input.summary.change_count),
    input.summary.headline,
  ].join("|");
}

export type RuntimeTraceFilter = "all" | "errors" | "changed";

export function formatDurationUs(us: number): string {
  if (us < 1000) return `${us}us`;
  if (us < 1_000_000) return `${(us / 1000).toFixed(1)}ms`;
  return `${(us / 1_000_000).toFixed(2)}s`;
}

export function formatRuntimeChangeLine(change: RuntimeTraceChange): string {
  switch (change.kind) {
    case "errors": {
      const sign = change.after > change.before ? "+" : change.after < change.before ? "-" : "~";
      let line = `${sign} error  ${change.path}: ${change.before} -> ${change.after}`;
      if (change.new_sites.length > 0) {
        line += ` new at ${change.new_sites.join(", ")}`;
      }
      if (change.gone_sites.length > 0) {
        line += ` gone from ${change.gone_sites.join(", ")}`;
      }
      return line;
    }
    case "added":
      return `+ path   ${change.path} (×${change.calls})`;
    case "removed":
      return `- path   ${change.path} (×${change.calls})`;
    case "calls":
      return `~ calls  ${change.path}: ${change.before} -> ${change.after}`;
    case "duration": {
      const word =
        change.after_mean_us > change.before_mean_us
          ? "slower"
          : change.after_mean_us < change.before_mean_us
            ? "faster"
            : "unchanged";
      return `~ ${word} ${change.path}: ${formatDurationUs(change.before_mean_us)} -> ${formatDurationUs(change.after_mean_us)} per call`;
    }
  }
}

export function runtimeChangeTone(change: RuntimeTraceChange): CardTone {
  if (change.kind === "errors") {
    if (change.after < change.before) return "success";
    if (change.after > change.before) return "danger";
    return "warning";
  }
  if (change.kind === "duration") {
    return change.after_mean_us < change.before_mean_us ? "success" : "warning";
  }
  return "active";
}

export function spanHasError(node: RuntimeSpanNode): boolean {
  if ((node.marks ?? []).some((m) => m.level === "error")) return true;
  return (node.children ?? []).some((child) => childHasError(child));
}

export function childHasError(child: RuntimeSpanChild): boolean {
  return child.kind === "folded" ? child.errors > 0 : spanHasError(child);
}

export function collectChangedPaths(diff: RuntimeTraceDiff): Set<string> {
  const paths = new Set<string>();
  if (diff.first_divergence?.path) {
    paths.add(diff.first_divergence.path);
  }
  for (const change of diff.changes) {
    if (change.path) paths.add(change.path);
  }
  return paths;
}

export function spanSubtreeMatches(
  node: RuntimeSpanNode,
  parentPath: string,
  filter: RuntimeTraceFilter,
  changedPaths: ReadonlySet<string>,
): boolean {
  const fullPath = parentPath ? `${parentPath} > ${node.name}` : node.name;
  if (filter === "all") return true;
  if (filter === "errors") return spanHasError(node);
  if (changedPaths.has(fullPath)) return true;
  return (node.children ?? []).some((child) =>
    childSubtreeMatches(child, fullPath, filter, changedPaths),
  );
}

export function childSubtreeMatches(
  child: RuntimeSpanChild,
  parentPath: string,
  filter: RuntimeTraceFilter,
  changedPaths: ReadonlySet<string>,
): boolean {
  if (child.kind === "folded") {
    if (filter === "all") return true;
    if (filter === "errors") return child.errors > 0;
    const fullPath = `${parentPath} > ${child.name}`;
    return changedPaths.has(fullPath);
  }
  return spanSubtreeMatches(child, parentPath, filter, changedPaths);
}

export function filterTraceRecords(
  records: RuntimeTraceRecord[],
  filter: RuntimeTraceFilter,
  changedPaths: ReadonlySet<string>,
): IndexedTraceRecord[] {
  const out: IndexedTraceRecord[] = [];
  for (let i = 0; i < records.length; i += 1) {
    const record = records[i];
    if (filter === "all" || spanSubtreeMatches(record.root, "", filter, changedPaths)) {
      out.push({ record, originalIndex: i });
    }
  }
  return out;
}

export function buildTraceAgentPrompt(input: {
  test: string;
  side?: "before" | "after";
  path: string;
  at?: string | null;
  target?: string | null;
  durUs?: number;
  marks?: RuntimeMark[];
  changeLine?: string;
  firstDivergence?: RuntimeTraceDivergence | null;
}): string {
  const lines = [`Inspect this runtime trace path from \`${input.test}\`:`];
  if (input.side) lines.push(`- Side: ${input.side}`);
  lines.push(`- Span path: \`${input.path}\``);
  if (input.target) lines.push(`- Target: \`${input.target}\``);
  if (input.at) lines.push(`- Callsite: \`${input.at}\``);
  if (input.durUs != null) lines.push(`- Duration: ${formatDurationUs(input.durUs)}`);
  for (const mark of input.marks ?? []) {
    lines.push(
      `- Mark: ${mark.level.toUpperCase()} at \`${mark.at}\` (${mark.target})`,
    );
  }
  if (input.changeLine) lines.push(`- Diff: \`${input.changeLine}\``);
  if (input.firstDivergence) {
    const at = input.firstDivergence.path || "(roots)";
    lines.push(
      `- First divergence under \`${at}\`: before ${input.firstDivergence.before ?? "(nothing)"} -> after ${input.firstDivergence.after ?? "(nothing)"}`,
    );
  }
  return lines.join("\n");
}
