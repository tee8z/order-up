import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Platform, Pressable, StyleSheet, Text, View } from "react-native";
import { useRpc } from "@getpaseo/plugin/client";
import type { PluginTimelineItemProps } from "@getpaseo/plugin/client";
import { Icon } from "@getpaseo/plugin/client/ui";
import {
  orderUpThreadRunRuntimeTrace,
  type RunRuntimeTrace,
  type RuntimeMark,
  type RuntimeSpanNode,
  type RuntimeTraceSummary,
} from "../shared/paseo-threads";
import {
  buildTraceAgentPrompt,
  childSubtreeMatches,
  collectChangedPaths,
  filterTraceRecords,
  formatDurationUs,
  formatRuntimeChangeLine,
  runtimeChangeTone,
  spanHasError,
  spanSubtreeMatches,
  traceRecordMatchesProof,
  type RuntimeTraceFilter,
} from "./runtime-trace";
import { toneColor } from "./run-progress-view";

type Colors = PluginTimelineItemProps<unknown>["theme"]["colors"];

interface SelectedTraceItem {
  key: string;
  side?: "before" | "after";
  path: string;
  at?: string | null;
  target?: string | null;
  durUs?: number;
  marks?: RuntimeMark[];
  changeLine?: string;
}

function SpanTreeNode({
  node,
  nodeId,
  parentPath,
  side,
  depth,
  filter,
  changedPaths,
  selectedKey,
  selectedDiffPath,
  onSelect,
  colors,
}: {
  node: RuntimeSpanNode;
  nodeId: string;
  parentPath: string;
  side: "before" | "after";
  depth: number;
  filter: RuntimeTraceFilter;
  changedPaths: ReadonlySet<string>;
  selectedKey: string | null;
  selectedDiffPath: string | null;
  onSelect: (item: SelectedTraceItem) => void;
  colors: Colors;
}) {
  const fullPath = parentPath ? `${parentPath} > ${node.name}` : node.name;
  const hasErr = spanHasError(node);
  const isSelected = selectedKey === nodeId || (selectedKey?.startsWith("change:") && selectedDiffPath === fullPath);
  const highlighted = isSelected || changedPaths.has(fullPath);
  const [open, setOpen] = useState(depth < 2 || hasErr || highlighted);

  if (!spanSubtreeMatches(node, parentPath, filter, changedPaths)) {
    return null;
  }

  const children = node.children ?? [];
  const marks = node.marks ?? [];
  const fields = Object.entries(node.fields ?? {});

  return (
    <View style={depth > 0 ? [styles.childIndent, { borderLeftColor: colors.border }] : undefined}>
      <Pressable
        accessibilityRole="button"
        onPress={() => {
          if (children.length > 0) setOpen((prev) => !prev);
          onSelect({
            key: nodeId,
            side,
            path: fullPath,
            at: node.at,
            target: node.target,
            durUs: node.dur_us,
            marks,
          });
        }}
        style={[
          styles.nodeRow,
          isSelected
            ? { backgroundColor: colors.surface2, borderColor: colors.accent, borderWidth: 1 }
            : hasErr
              ? { backgroundColor: colors.surface0 }
              : undefined,
        ]}
      >
        <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]}>
          {children.length > 0 ? (open ? "▾" : "▸") : "·"}
        </Text>
        <Text
          style={[
            styles.nodeName,
            { color: hasErr ? colors.statusDanger : colors.foreground },
          ]}
          numberOfLines={1}
        >
          {node.name}
        </Text>
        <Text style={[styles.monoAccent, { color: colors.accent }]}>
          {formatDurationUs(node.dur_us)}
        </Text>
        {node.at ? (
          <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]} numberOfLines={1}>
            @{node.at}
          </Text>
        ) : null}
        {fields.slice(0, 3).map(([k, v]) => (
          <Text key={k} style={[styles.fieldChip, { color: colors.foregroundMuted, borderColor: colors.border }]}>
            {k}={v}
          </Text>
        ))}
      </Pressable>

      {marks.map((mark, idx) => (
        <Text
          key={`${idx}:${mark.at}`}
          selectable
          style={[
            styles.markLine,
            { color: mark.level === "error" ? colors.statusDanger : colors.statusWarning },
          ]}
        >
          ! {mark.level.toUpperCase()} {mark.at} ({mark.target})
        </Text>
      ))}

      {open &&
        children.map((child, idx) => {
          const childId = `${nodeId}/${idx}`;
          if (child.kind === "folded") {
            if (!childSubtreeMatches(child, fullPath, filter, changedPaths)) {
              return null;
            }
            const foldedPath = `${fullPath} > ${child.name}`;
            const foldedErr = child.errors > 0;
            const foldedSelected =
              selectedKey === childId ||
              (selectedKey?.startsWith("change:") && selectedDiffPath === foldedPath);
            return (
              <Pressable
                key={`folded:${idx}:${child.name}`}
                accessibilityRole="button"
                onPress={() =>
                  onSelect({
                    key: childId,
                    side,
                    path: foldedPath,
                    target: child.target,
                    durUs: child.total_us,
                  })
                }
                style={[
                  styles.nodeRow,
                  styles.childIndent,
                  { borderLeftColor: colors.border },
                  foldedSelected
                    ? { backgroundColor: colors.surface2, borderColor: colors.accent, borderWidth: 1 }
                    : undefined,
                ]}
              >
                <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]}>·</Text>
                <Text
                  style={[
                    styles.monoMuted,
                    { color: foldedErr ? colors.statusDanger : colors.foregroundMuted },
                  ]}
                >
                  {child.name} ×{child.count}
                </Text>
                <Text style={[styles.monoAccent, { color: colors.accent }]}>
                  total {formatDurationUs(child.total_us)}
                </Text>
                <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]}>
                  max {formatDurationUs(child.max_us)}
                </Text>
                {foldedErr ? (
                  <Text style={[styles.monoMuted, { color: colors.statusDanger }]}>
                    ! {child.errors} err
                  </Text>
                ) : null}
              </Pressable>
            );
          }
          return (
            <SpanTreeNode
              key={`span:${idx}:${child.name}`}
              node={child}
              nodeId={childId}
              parentPath={fullPath}
              side={side}
              depth={depth + 1}
              filter={filter}
              changedPaths={changedPaths}
              selectedKey={selectedKey}
              selectedDiffPath={selectedDiffPath}
              onSelect={onSelect}
              colors={colors}
            />
          );
        })}
    </View>
  );
}

export function RuntimeTraceSection({
  runId,
  attempt,
  roundId,
  proofKey,
  summary,
  colors,
}: {
  runId: string;
  attempt: number;
  roundId?: number | null;
  proofKey: string;
  summary: RuntimeTraceSummary;
  colors: Colors;
}) {
  const fetchTrace = useRpc(orderUpThreadRunRuntimeTrace);
  const [open, setOpen] = useState(false);
  const [loading, setLoading] = useState(false);
  const [record, setRecord] = useState<RunRuntimeTrace | null>(null);
  const [loadedProofKey, setLoadedProofKey] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [side, setSide] = useState<"before" | "after">("before");
  const [filter, setFilter] = useState<RuntimeTraceFilter>("all");
  const [selected, setSelected] = useState<SelectedTraceItem | null>(null);
  const [copiedNotice, setCopiedNotice] = useState(false);
  const requestSeqRef = useRef(0);
  const activeProofKeyRef = useRef(proofKey);

  const loadTrace = useCallback(
    (targetProofKey: string) => {
      const seq = ++requestSeqRef.current;
      setLoading(true);
      setError(null);
      void fetchTrace({ runId })
        .then((res) => {
          if (requestSeqRef.current !== seq || activeProofKeyRef.current !== targetProofKey) {
            return;
          }
          if (!traceRecordMatchesProof(res, { runId, attempt, roundId })) {
            setRecord(null);
            setLoadedProofKey(null);
            setError("Trace diff updated on the server; reopen once the card refreshes.");
            return;
          }
          setRecord(res);
          setLoadedProofKey(targetProofKey);
        })
        .catch((err) => {
          if (requestSeqRef.current !== seq || activeProofKeyRef.current !== targetProofKey) {
            return;
          }
          setError(err instanceof Error ? err.message : "Could not load runtime trace diff.");
        })
        .finally(() => {
          if (requestSeqRef.current === seq) {
            setLoading(false);
          }
        });
    },
    [fetchTrace, runId, attempt, roundId],
  );

  // Invalidate cached trace trees, selection, and in-flight requests whenever
  // the snapshot's proof identity changes (retry, new commit, or new proof).
  useEffect(() => {
    if (activeProofKeyRef.current === proofKey) return;
    activeProofKeyRef.current = proofKey;
    requestSeqRef.current += 1;
    setRecord(null);
    setLoadedProofKey(null);
    setError(null);
    setSelected(null);
    setCopiedNotice(false);
    setLoading(false);
    if (open) {
      loadTrace(proofKey);
    }
  }, [proofKey, open, loadTrace]);

  const toggle = () => {
    const next = !open;
    setOpen(next);
    if (!next || loading) return;
    if (record && loadedProofKey === proofKey) return;
    loadTrace(proofKey);
  };

  const activeRecord = loadedProofKey === proofKey ? record : null;
  const diff = activeRecord?.trace_diff.diff ?? null;
  const changedPaths = useMemo(
    () => (diff ? collectChangedPaths(diff) : new Set<string>()),
    [diff],
  );
  const rawRecords = activeRecord
    ? side === "before"
      ? activeRecord.trace_diff.before
      : activeRecord.trace_diff.after
    : [];
  const visibleRecords = useMemo(
    () => filterTraceRecords(rawRecords, filter, changedPaths),
    [rawRecords, filter, changedPaths],
  );

  const promptText = selected
    ? buildTraceAgentPrompt({
        test: summary.test,
        side: selected.side,
        path: selected.path,
        at: selected.at,
        target: selected.target,
        durUs: selected.durUs,
        marks: selected.marks,
        changeLine: selected.changeLine,
        firstDivergence: summary.first_divergence,
      })
    : null;

  const badgeTone =
    summary.new_errors > 0
      ? colors.statusDanger
      : summary.resolved_errors > 0
        ? colors.statusSuccess
        : colors.accent;

  const handleCopyPrompt = () => {
    if (!promptText || Platform.OS !== "web") return;
    const nav = (
      globalThis as {
        navigator?: { clipboard?: { writeText?: (text: string) => Promise<void> } };
      }
    ).navigator;
    const writeText = nav?.clipboard?.writeText;
    if (typeof writeText === "function") {
      void writeText
        .call(nav?.clipboard, promptText)
        .then(() => {
          setCopiedNotice(true);
          setTimeout(() => setCopiedNotice(false), 1800);
        })
        .catch(() => {});
    }
  };

  return (
    <View style={[styles.container, { borderColor: colors.border, backgroundColor: colors.surface0 }]}>
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ expanded: open }}
        onPress={toggle}
        style={({ pressed }) => [styles.header, { opacity: pressed ? 0.75 : 1 }]}
      >
        <View style={styles.headerText}>
          <View style={styles.titleRow}>
            <Text style={[styles.title, { color: colors.foreground }]} numberOfLines={1}>
              Runtime trace diff · {summary.test}
            </Text>
            {summary.resolved_errors > 0 ? (
              <Text style={[styles.badge, { color: colors.statusSuccess, borderColor: colors.statusSuccess }]}>
                -{summary.resolved_errors} err
              </Text>
            ) : null}
            {summary.new_errors > 0 ? (
              <Text style={[styles.badge, { color: colors.statusDanger, borderColor: colors.statusDanger }]}>
                +{summary.new_errors} err
              </Text>
            ) : null}
          </View>
          <Text style={[styles.subtitle, { color: badgeTone }]} numberOfLines={2}>
            {summary.headline}
          </Text>
        </View>
        <Icon name={open ? "ChevronUp" : "ChevronDown"} size={15} color={colors.foregroundMuted} />
      </Pressable>

      {open ? (
        <View style={[styles.body, { borderTopColor: colors.border }]}>
          {loading ? (
            <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]}>
              Loading spanshot diff…
            </Text>
          ) : error ? (
            <Text style={[styles.monoMuted, { color: colors.statusDanger }]}>{error}</Text>
          ) : activeRecord && diff ? (
            <>
              {diff.first_divergence ? (
                <View style={[styles.divergenceBox, { borderLeftColor: colors.statusWarning, backgroundColor: colors.surface1 }]}>
                  <Text style={[styles.monoBold, { color: colors.foreground }]}>
                    First divergence under {diff.first_divergence.path || "(roots)"}
                  </Text>
                  <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]} selectable>
                    before {diff.first_divergence.before ?? "(nothing)"} → after{" "}
                    {diff.first_divergence.after ?? "(nothing)"}
                  </Text>
                </View>
              ) : null}

              {diff.changes.length > 0 ? (
                <View style={styles.changesList}>
                  {diff.changes.slice(0, 12).map((change, idx) => {
                    const line = formatRuntimeChangeLine(change);
                    const tint = toneColor(runtimeChangeTone(change), colors);
                    const changeKey = `change:${idx}`;
                    const active = selected?.key === changeKey;
                    return (
                      <Pressable
                        key={`${idx}:${change.path}`}
                        accessibilityRole="button"
                        onPress={() => setSelected({ key: changeKey, path: change.path, changeLine: line })}
                        style={[
                          styles.changeRow,
                          active ? { backgroundColor: colors.surface2, borderColor: colors.accent, borderWidth: 1 } : undefined,
                        ]}
                      >
                        <Text style={[styles.monoLine, { color: tint }]} selectable>
                          {line}
                        </Text>
                      </Pressable>
                    );
                  })}
                </View>
              ) : (
                <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]}>
                  {diff.first_divergence
                    ? "No aggregate error, call-count, or duration differences (structural divergence shown above)."
                    : "No structural, error, call-count, or duration differences."}
                </Text>
              )}

              <View style={styles.toolbar}>
                {(["before", "after"] as const).map((tab) => (
                  <Pressable
                    key={tab}
                    accessibilityRole="button"
                    onPress={() => {
                      setSide(tab);
                      setSelected((prev) => (prev?.side && prev.side !== tab ? null : prev));
                    }}
                    style={[
                      styles.pillBtn,
                      {
                        borderColor: side === tab ? colors.accent : colors.border,
                        backgroundColor: side === tab ? colors.surface2 : colors.surface1,
                      },
                    ]}
                  >
                    <Text style={[styles.pillText, { color: side === tab ? colors.accent : colors.foregroundMuted }]}>
                      {tab === "before"
                        ? `Before (${activeRecord.trace_diff.before.length})`
                        : `After (${activeRecord.trace_diff.after.length})`}
                    </Text>
                  </Pressable>
                ))}
                {(["all", "errors", "changed"] as const).map((f) => (
                  <Pressable
                    key={f}
                    accessibilityRole="button"
                    onPress={() => setFilter(f)}
                    style={[
                      styles.pillBtn,
                      {
                        borderColor: filter === f ? colors.accent : colors.border,
                        backgroundColor: filter === f ? colors.surface2 : colors.surface1,
                      },
                    ]}
                  >
                    <Text style={[styles.pillText, { color: filter === f ? colors.accent : colors.foregroundMuted }]}>
                      {f}
                    </Text>
                  </Pressable>
                ))}
              </View>

              <View style={[styles.treeBox, { backgroundColor: colors.surface1, borderColor: colors.border }]}>
                {visibleRecords.length > 0 ? (
                  visibleRecords.map(({ record: rec, originalIndex }) => (
                    <SpanTreeNode
                      key={`${proofKey}:${side}:${originalIndex}:${rec.root.name}`}
                      node={rec.root}
                      nodeId={`${side}:${originalIndex}`}
                      parentPath=""
                      side={side}
                      depth={0}
                      filter={filter}
                      changedPaths={changedPaths}
                      selectedKey={selected?.key ?? null}
                      selectedDiffPath={selected?.path ?? null}
                      onSelect={setSelected}
                      colors={colors}
                    />
                  ))
                ) : (
                  <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]}>
                    No {side} spans match the "{filter}" filter.
                  </Text>
                )}
              </View>

              {promptText ? (
                <View style={[styles.promptBox, { borderColor: colors.border, backgroundColor: colors.surface1 }]}>
                  <View style={styles.promptHead}>
                    <Text style={[styles.monoBold, { color: colors.foreground }]}>
                      Agent prompt snippet
                    </Text>
                    {Platform.OS === "web" ? (
                      <Pressable
                        accessibilityRole="button"
                        onPress={handleCopyPrompt}
                        style={[styles.pillBtn, { borderColor: colors.border }]}
                      >
                        <Text style={[styles.pillText, { color: colors.accent }]}>
                          {copiedNotice ? "Copied" : "Copy prompt"}
                        </Text>
                      </Pressable>
                    ) : null}
                  </View>
                  <Text selectable style={[styles.monoMuted, { color: colors.foreground }]}>
                    {promptText}
                  </Text>
                </View>
              ) : null}

              {activeRecord.trace_diff.truncated ? (
                <Text style={[styles.monoMuted, { color: colors.foregroundMuted }]}>
                  Trace trees were truncated to stay within the snapshot bound.
                </Text>
              ) : null}
            </>
          ) : null}
        </View>
      ) : null}
    </View>
  );
}

const styles = StyleSheet.create({
  container: { borderWidth: 1, borderRadius: 8, overflow: "hidden", marginTop: 8 },
  header: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", padding: 10, gap: 8 },
  headerText: { flex: 1, gap: 2 },
  titleRow: { flexDirection: "row", alignItems: "center", flexWrap: "wrap", gap: 6 },
  title: { fontSize: 12, fontWeight: "600" },
  subtitle: { fontSize: 11 },
  badge: { fontSize: 10, fontFamily: "monospace", borderWidth: 1, borderRadius: 999, paddingHorizontal: 6, paddingVertical: 1 },
  body: { borderTopWidth: 1, padding: 10, gap: 8 },
  divergenceBox: { borderLeftWidth: 3, paddingHorizontal: 8, paddingVertical: 6, borderRadius: 4, gap: 2 },
  changesList: { gap: 3 },
  changeRow: { paddingVertical: 3, paddingHorizontal: 6, borderRadius: 4 },
  toolbar: { flexDirection: "row", flexWrap: "wrap", gap: 6 },
  pillBtn: { borderWidth: 1, borderRadius: 999, paddingHorizontal: 8, paddingVertical: 3 },
  pillText: { fontSize: 11, fontFamily: "monospace" },
  treeBox: { borderWidth: 1, borderRadius: 6, padding: 8, gap: 3 },
  childIndent: { marginLeft: 12, paddingLeft: 6, borderLeftWidth: 1 },
  nodeRow: { flexDirection: "row", alignItems: "center", flexWrap: "wrap", gap: 5, paddingVertical: 2, paddingHorizontal: 4, borderRadius: 4 },
  nodeName: { fontSize: 11, fontFamily: "monospace", fontWeight: "600" },
  monoBold: { fontSize: 11, fontFamily: "monospace", fontWeight: "700" },
  monoLine: { fontSize: 11, fontFamily: "monospace" },
  monoAccent: { fontSize: 11, fontFamily: "monospace" },
  monoMuted: { fontSize: 11, fontFamily: "monospace" },
  fieldChip: { fontSize: 10, fontFamily: "monospace", borderWidth: 1, borderRadius: 4, paddingHorizontal: 4 },
  markLine: { fontSize: 10, fontFamily: "monospace", marginLeft: 16, paddingVertical: 1 },
  promptBox: { borderWidth: 1, borderRadius: 6, padding: 8, gap: 4 },
  promptHead: { flexDirection: "row", alignItems: "center", justifyContent: "space-between" },
});
