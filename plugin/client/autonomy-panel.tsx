import { Text, View } from "react-native";
import type { PluginScreenProps } from "@getpaseo/plugin/client";
import type { VerifiedAutonomyReport } from "../shared/autonomy";
import { passBrassText } from "./pass-ui";

type Colors = PluginScreenProps["theme"]["colors"];

function fmtUnitPct(value: number | null | undefined): string {
  if (typeof value !== "number" || !Number.isFinite(value)) return "—";
  return `${Math.round(value * 100)}%`;
}

function fmtRatio(value: number | null | undefined, suffix = ""): string {
  if (typeof value !== "number" || !Number.isFinite(value)) return "—";
  return `${value.toFixed(1)}${suffix}`;
}

export function VerifiedAutonomyPanel({
  report,
  headingPrefix = "VERIFIED AUTONOMY",
  scopeLabel = "EVAL",
  c,
}: {
  report: VerifiedAutonomyReport | null | undefined;
  headingPrefix?: string;
  scopeLabel?: string;
  c: Colors;
}) {
  if (!report) return null;
  const m = report.overall;
  const scoreColor =
    typeof m.verified_autonomy_score !== "number"
      ? c.foregroundMuted
      : m.verified_autonomy_score >= 0.7
        ? c.statusSuccess
        : m.verified_autonomy_score >= 0.4
          ? c.statusWarning
          : c.statusDanger;

  return (
    <View
      style={{
        backgroundColor: c.surface1,
        borderRadius: 10,
        padding: 12,
        marginBottom: 12,
        borderWidth: 1,
        borderColor: c.border,
      }}
    >
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          justifyContent: "space-between",
          alignItems: "center",
          marginBottom: 8,
        }}
      >
        <Text
          accessibilityRole="header"
          style={{ color: c.foregroundMuted, fontSize: 11, fontWeight: "700", letterSpacing: 0.6 }}
        >
          <Text style={{ color: passBrassText(c) }}>{headingPrefix}</Text> · {report.window_days}D{" "}
          {scopeLabel}
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
          {m.verified_merged_runs}/{m.terminal_runs} verified merged
          {m.cancelled_runs > 0 ? ` · ${m.cancelled_runs} cancelled` : ""}
        </Text>
      </View>

      {typeof m.reported_cost_per_merged_pr_usd === "number" && (
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginBottom: 8 }}>
          ${m.reported_cost_per_merged_pr_usd.toFixed(4)} per merged PR · {m.merged_prs} PRs ·{" "}
          {m.runs_with_reported_cost}/{m.terminal_runs} runs reported spend
        </Text>
      )}

      <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 8, marginBottom: 10 }}>
        <View
          style={{
            flexGrow: 1,
            minWidth: 120,
            backgroundColor: c.surface0,
            borderRadius: 8,
            padding: 8,
            borderWidth: 1,
            borderColor: c.surface2,
          }}
        >
          <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "600" }}>
            AUTONOMY SCORE
          </Text>
          <Text style={{ color: scoreColor, fontSize: 18, fontWeight: "700", marginTop: 2 }}>
            {fmtUnitPct(m.verified_autonomy_score)}
          </Text>
        </View>

        <View
          style={{
            flexGrow: 1,
            minWidth: 120,
            backgroundColor: c.surface0,
            borderRadius: 8,
            padding: 8,
            borderWidth: 1,
            borderColor: c.surface2,
          }}
        >
          <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "600" }}>
            FIRST-PASS YIELD
          </Text>
          <Text style={{ color: c.foreground, fontSize: 18, fontWeight: "700", marginTop: 2 }}>
            {fmtUnitPct(m.first_pass_yield)}
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 10.5 }}>
            {m.first_pass_merged_runs} first-pass merges
          </Text>
        </View>

        <View
          style={{
            flexGrow: 1,
            minWidth: 120,
            backgroundColor: c.surface0,
            borderRadius: 8,
            padding: 8,
            borderWidth: 1,
            borderColor: c.surface2,
          }}
        >
          <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "600" }}>
            UNASSISTED RATE
          </Text>
          <Text style={{ color: c.foreground, fontSize: 18, fontWeight: "700", marginTop: 2 }}>
            {fmtUnitPct(m.unassisted_rate)}
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 10.5 }}>
            {m.assisted_verified_runs} needed Calls/redirects
          </Text>
        </View>

        <View
          style={{
            flexGrow: 1,
            minWidth: 130,
            backgroundColor: c.surface0,
            borderRadius: 8,
            padding: 8,
            borderWidth: 1,
            borderColor: c.surface2,
          }}
        >
          <Text style={{ color: c.foregroundMuted, fontSize: 10.5, fontWeight: "600" }}>
            EFFICIENCY
          </Text>
          <Text style={{ color: c.foreground, fontSize: 15, fontWeight: "700", marginTop: 4 }}>
            {fmtRatio(m.verified_loc_per_sandbox_minute, " LOC/min")}
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 10.5 }}>
            {m.verified_loc} LOC · {fmtRatio(m.verified_loc_per_1k_tokens, " /1k tok")}
          </Text>
        </View>
      </View>

      <View style={{ gap: 4, marginBottom: 12 }}>
        <Text accessibilityRole="header" style={{ color: c.foreground, fontSize: 13, fontWeight: "600" }}>
          Completed work per human interruption
        </Text>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
          {report.interruption_weeks?.length
            ? "Weeks start Monday UTC. First and current weeks may be partial."
            : "Interruption history unavailable"}
        </Text>
        {report.interruption_weeks?.map(week => (
          <View key={week.start} style={{ flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", gap: 4 }}>
            <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>
              {week.start.slice(0, 10)} · {week.completed} completed · {week.interruptions} interruptions
            </Text>
            <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "600" }}>
              {week.completed_per_interruption != null
                ? week.completed_per_interruption.toFixed(2)
                : week.completed ? `${week.completed} completed without interruption` : "No activity"}
            </Text>
          </View>
        ))}
      </View>

      {report.by_pairing.length > 0 && (
        <View style={{ marginTop: 4 }}>
          <Text
            style={{
              color: c.foregroundMuted,
              fontSize: 10.5,
              fontWeight: "700",
              letterSpacing: 0.4,
              marginBottom: 6,
            }}
          >
            LINE COOK × SOUS CHEF PAIRINGS
          </Text>
          {report.by_pairing.slice(0, 8).map((row, idx) => (
            <View
              key={`${row.line_cook_provider}:${row.line_cook_model}:${row.sous_chef_provider ?? "none"}:${row.sous_chef_model ?? "none"}`}
              style={{
                flexDirection: "row",
                flexWrap: "wrap",
                justifyContent: "space-between",
                alignItems: "center",
                paddingVertical: 6,
                borderTopWidth: idx === 0 ? 0 : 1,
                borderTopColor: c.surface2,
              }}
            >
              <View style={{ flexShrink: 1, marginRight: 8 }}>
                <Text style={{ color: c.foreground, fontSize: 12.5, fontWeight: "600" }}>
                  {row.line_cook_family} ({row.line_cook_model}) ×{" "}
                  {row.sous_chef_family
                    ? `${row.sous_chef_family}${row.sous_chef_model ? ` (${row.sous_chef_model})` : ""}`
                    : "no review"}
                </Text>
                <Text style={{ color: c.foregroundMuted, fontSize: 11 }}>
                  {row.cross_model ? "cross-model" : row.sous_chef_family ? "same-family" : "unreviewed"} ·{" "}
                  {row.metrics.verified_merged_runs}/{row.metrics.terminal_runs} verified · yield{" "}
                  {fmtUnitPct(row.metrics.first_pass_yield)} · unassisted{" "}
                  {fmtUnitPct(row.metrics.unassisted_rate)}
                </Text>
              </View>
              <Text style={{ color: c.foreground, fontSize: 13, fontWeight: "700" }}>
                {fmtUnitPct(row.metrics.verified_autonomy_score)}
              </Text>
            </View>
          ))}
        </View>
      )}
    </View>
  );
}
