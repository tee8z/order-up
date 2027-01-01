import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Image, Pressable, StyleSheet, Text, View } from "react-native";
import { useRpc } from "@getpaseo/plugin/client";
import type { PluginTimelineItemProps } from "@getpaseo/plugin/client";
import { Icon } from "@getpaseo/plugin/client/ui";
import {
  orderUpThreadRunVisualArtifacts,
  type BrowserVisualArtifactPreview,
  type BrowserVisualSummary,
} from "../shared/paseo-threads";
import { cleanRpcError } from "./board-error";
import { toneColor } from "./run-progress-view";

type Colors = PluginTimelineItemProps<unknown>["theme"]["colors"];

export function formatVisualQaSummaryLine(summary: BrowserVisualSummary): string {
  const status =
    summary.failed_count > 0
      ? `${summary.failed_count} failed / ${summary.criterion_count} criteria`
      : `${summary.passed_count}/${summary.criterion_count} criteria passed`;
  const frameWord = summary.artifact_count === 1 ? "screenshot" : "screenshots";
  return `${status} · ${summary.artifact_count} ${frameWord}`;
}

export function buildVisualSummaryKey(runId: string, summary: BrowserVisualSummary): string {
  const ids = summary.artifacts.map((a) => `${a.artifact_id}:${a.sha256.slice(0, 12)}`).join(",");
  return `${runId}:${summary.criterion_count}:${summary.passed_count}:${summary.failed_count}:${ids}`;
}

export function VisualQaSection({
  runId,
  summary,
  colors,
}: {
  runId: string;
  summary: BrowserVisualSummary;
  colors: Colors;
}) {
  const fetchArtifacts = useRpc(orderUpThreadRunVisualArtifacts);
  const summaryKey = useMemo(() => buildVisualSummaryKey(runId, summary), [runId, summary]);
  const [open, setOpen] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [previews, setPreviews] = useState<BrowserVisualArtifactPreview[] | null>(null);
  const [loadedSummaryKey, setLoadedSummaryKey] = useState<string | null>(null);
  const requestSeqRef = useRef(0);
  const activeSummaryKeyRef = useRef(summaryKey);

  const loadPreviews = useCallback(
    (expectedKey: string) => {
      const seq = ++requestSeqRef.current;
      setLoading(true);
      setError(null);
      void fetchArtifacts({ runId })
        .then((res) => {
          if (requestSeqRef.current !== seq || activeSummaryKeyRef.current !== expectedKey) {
            return;
          }
          setPreviews(res.artifacts);
          setLoadedSummaryKey(expectedKey);
        })
        .catch((err) => {
          if (requestSeqRef.current !== seq || activeSummaryKeyRef.current !== expectedKey) {
            return;
          }
          setError(cleanRpcError(err, "Could not load visual QA screenshots."));
        })
        .finally(() => {
          if (requestSeqRef.current === seq) {
            setLoading(false);
          }
        });
    },
    [fetchArtifacts, runId],
  );

  // Invalidate cached previews and ignore stale in-flight fetches ONLY when
  // the run or visual artifact summary identity actually changes.
  useEffect(() => {
    if (activeSummaryKeyRef.current === summaryKey) return;
    activeSummaryKeyRef.current = summaryKey;
    requestSeqRef.current += 1;
    setPreviews(null);
    setLoadedSummaryKey(null);
    setError(null);
    setLoading(false);
    if (open) {
      loadPreviews(summaryKey);
    }
  }, [summaryKey, open, loadPreviews]);

  const toggle = () => {
    const next = !open;
    setOpen(next);
    if (!next || loading) return;
    if (previews !== null && loadedSummaryKey === summaryKey) return;
    loadPreviews(summaryKey);
  };

  const activePreviews = loadedSummaryKey === summaryKey ? previews : null;
  const badgeTone = summary.failed_count > 0 ? "danger" : "success";
  const badgeColor = toneColor(badgeTone, colors);

  return (
    <View style={[styles.container, { borderColor: colors.border, backgroundColor: colors.surface0 }]}>
      <Pressable
        accessibilityRole="button"
        onPress={toggle}
        style={({ pressed }) => [styles.header, { opacity: pressed ? 0.7 : 1 }]}
      >
        <View style={styles.headerLeft}>
          <Icon name="Camera" size={14} color={badgeColor} />
          <Text style={[styles.title, { color: colors.foreground }]}>Visual Browser QA</Text>
          <Text style={[styles.summaryText, { color: colors.foregroundMuted }]}>
            · {formatVisualQaSummaryLine(summary)}
          </Text>
        </View>
        <Icon name={open ? "ChevronUp" : "ChevronDown"} size={14} color={colors.foregroundMuted} />
      </Pressable>

      {open ? (
        <View style={[styles.body, { borderTopColor: colors.border }]}>
          {loading ? (
            <Text style={[styles.meta, { color: colors.foregroundMuted }]}>Loading screenshots…</Text>
          ) : null}
          {error ? (
            <Text style={[styles.meta, { color: colors.statusDanger }]}>{error}</Text>
          ) : null}
          {activePreviews && activePreviews.length === 0 ? (
            <Text style={[styles.meta, { color: colors.foregroundMuted }]}>No visual screenshots available.</Text>
          ) : null}
          {activePreviews?.map((item) => {
            const dims = item.width && item.height ? `${item.width}×${item.height}` : "";
            const outcomeColor =
              item.outcome === "fail" ? colors.statusDanger : colors.statusSuccess;
            return (
              <View
                key={item.artifact_id}
                style={[styles.frameCard, { borderColor: colors.border, backgroundColor: colors.surface1 }]}
              >
                <View style={styles.frameHeader}>
                  <Text style={[styles.frameTitle, { color: colors.foreground }]}>
                    {item.criterion} · {item.kind} (step {item.step})
                  </Text>
                  <Text style={[styles.outcomeBadge, { color: outcomeColor }]}>
                    {item.outcome.toUpperCase()}
                  </Text>
                </View>
                <Image
                  source={{ uri: item.data_url }}
                  accessibilityLabel={`${item.criterion} ${item.kind} step ${item.step}`}
                  resizeMode="contain"
                  style={[styles.thumbnail, { backgroundColor: colors.surface0 }]}
                />
                <Text style={[styles.meta, { color: colors.foregroundMuted }]}>
                  {item.artifact_id} · sha256:{item.sha256.slice(0, 12)}
                  {dims ? ` · ${dims}` : ""} · {Math.max(1, Math.round(item.byte_len / 1024))} KiB
                </Text>
              </View>
            );
          })}
        </View>
      ) : null}
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    borderWidth: 1,
    borderRadius: 8,
    overflow: "hidden",
  },
  header: {
    flexDirection: "row",
    alignItems: "center",
    justifyContent: "space-between",
    paddingHorizontal: 10,
    paddingVertical: 8,
    gap: 8,
  },
  headerLeft: {
    flexDirection: "row",
    alignItems: "center",
    flexWrap: "wrap",
    gap: 6,
    flex: 1,
  },
  title: {
    fontSize: 12,
    fontWeight: "600",
  },
  summaryText: {
    fontSize: 12,
  },
  body: {
    borderTopWidth: 1,
    padding: 10,
    gap: 8,
  },
  frameCard: {
    borderWidth: 1,
    borderRadius: 6,
    padding: 8,
    gap: 6,
  },
  frameHeader: {
    flexDirection: "row",
    alignItems: "center",
    justifyContent: "space-between",
    gap: 8,
  },
  frameTitle: {
    fontSize: 12,
    fontWeight: "500",
  },
  outcomeBadge: {
    fontSize: 11,
    fontWeight: "700",
  },
  thumbnail: {
    width: "100%",
    height: 180,
    borderRadius: 4,
  },
  meta: {
    fontSize: 11,
  },
});
