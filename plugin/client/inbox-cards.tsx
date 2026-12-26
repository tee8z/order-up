// Hoisted card & primitive components for Order Up TaskWorkspace (`inbox.tsx`).
// Extracted out of `HostInbox` render scope so React preserves component identity across
// polling/mutation renders (`OUOSS-54` / `LAB-347`).

import type { ReactNode } from "react";
import { Pressable, Text, View } from "react-native";
import type { AgentRef, PluginScreenProps } from "@getpaseo/plugin/client";
import { ExternalLink } from "@getpaseo/plugin/client/ui";
import type { RpcInput } from "@getpaseo/plugin";
import type { kitchenRpc, Issue, Run } from "../shared/contracts";
import { AgentChip } from "./agent-chip";
import { agentsOf, type Grouped } from "./board-view";
import { attemptLabel, retryAllowed } from "./flow-view";
import { ago, runTone, type RunTone } from "./inbox-view";
import type { OwnerCard } from "./owner-inbox";
import { ChitDivider, HEAT_LAMP_TINT, passBrassText } from "./pass-ui";
import { formatProviderModel } from "./provider-format";

export type InboxColors = PluginScreenProps["theme"]["colors"];

export const STAGE_NAME: Record<string, string> = {
  queued: "Queued",
  preparing: "Preparing",
  coding: "Building the change",
  packaging: "Saving candidate",
  verification_queued: "Waiting for verification",
  review_queued: "Waiting for review",
  checking: "Running checks",
  reviewing: "Sous Chef review",
  ready: "Ready for review",
  publish_queued: "Preparing pull request",
  publishing: "Publishing draft",
  publication_attention: "Checking publication",
  publication_retry: "Retrying publication",
  pr_open: "Pull request open",
  merged: "Pull request merged",
  closed: "Pull request closed",
  needs_you: "Needs you",
  failed: "Checks failed",
  interrupted: "Interrupted",
  cancelled: "Stopped",
  done: "Complete",
  claiming: "Queuing",
};

export function toneColor(tone: RunTone, c: InboxColors): string {
  switch (tone) {
    case "danger":
      return c.statusDanger;
    case "warning":
      return c.statusWarning;
    case "accent":
      return c.accent;
    case "success":
      return c.statusSuccess;
    default:
      return c.foregroundMuted;
  }
}

export function formatMoved(updated: string, created: string, now: number): string {
  const since = ago(updated, now);
  const started = new Date(created);
  return [
    since && "Moved " + since,
    !Number.isNaN(started.getTime()) &&
      "started " +
        started.toLocaleString([], {
          month: "short",
          day: "numeric",
          hour: "2-digit",
          minute: "2-digit",
        }),
  ]
    .filter(Boolean)
    .join(" · ");
}

export function SectionEyebrow({
  num,
  accent,
  tail,
  right,
  c,
}: {
  num?: string;
  accent: string;
  tail?: string;
  right?: ReactNode;
  c: InboxColors;
}) {
  return (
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
        style={{
          color: c.foregroundMuted,
          fontSize: 11,
          fontWeight: "700",
          letterSpacing: 0.8,
          marginRight: 8,
        }}
      >
        {num ? `${num} · ` : ""}
        <Text style={{ color: passBrassText(c) }}>{accent}</Text>
        {tail ? ` · ${tail}` : ""}
      </Text>
      {right}
    </View>
  );
}

export function StatusPill({
  label,
  color,
  tint,
  c,
}: {
  label: string;
  color: string;
  tint?: string;
  c: InboxColors;
}) {
  return (
    <View
      style={{
        paddingHorizontal: 7,
        paddingVertical: 2,
        borderRadius: 6,
        borderWidth: 1,
        borderColor: color,
        backgroundColor: tint ?? c.surface2,
        alignSelf: "flex-start",
      }}
    >
      <Text style={{ color, fontSize: 11, fontWeight: "700" }}>{label}</Text>
    </View>
  );
}

export function PillButton({
  label,
  onPress,
  disabled = false,
  tone = "subtle",
  selected = false,
  c,
  a11y,
}: {
  label: string;
  onPress: () => void;
  disabled?: boolean;
  tone?: "primary" | "attention" | "danger" | "subtle" | "ghost";
  selected?: boolean;
  c: InboxColors;
  a11y?: string;
}) {
  const borderColor = selected
    ? c.accent
    : tone === "primary"
      ? c.accent
      : tone === "attention"
        ? c.statusWarning
        : tone === "danger"
          ? c.statusDanger
          : c.border;
  const backgroundColor = selected
    ? c.surface2
    : tone === "primary"
      ? c.accent
      : tone === "attention"
        ? HEAT_LAMP_TINT
        : tone === "ghost"
          ? "transparent"
          : c.surface2;
  const textColor = selected
    ? c.foreground
    : tone === "primary"
      ? c.accentForeground
      : tone === "attention"
        ? c.statusWarning
        : tone === "danger"
          ? c.statusDanger
          : tone === "ghost"
            ? c.foregroundMuted
            : c.foreground;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={a11y ?? label}
      accessibilityState={{ disabled, selected: selected || undefined }}
      disabled={disabled}
      onPress={onPress}
      style={({ pressed }) => ({
        alignSelf: "flex-start",
        minHeight: 44,
        minWidth: 44,
        justifyContent: "center",
        alignItems: "center",
        paddingHorizontal: 14,
        paddingVertical: 8,
        borderRadius: 8,
        borderWidth: 1,
        borderColor,
        backgroundColor,
        opacity: disabled ? 0.5 : pressed ? 0.78 : 1,
        marginRight: 8,
        marginTop: 6,
      })}
    >
      <Text
        style={{
          color: textColor,
          fontSize: 12.5,
          fontWeight: selected || tone === "primary" || tone === "attention" ? "700" : "600",
        }}
      >
        {label}
      </Text>
    </Pressable>
  );
}

export function InboxRunCard({
  run,
  showHeading = true,
  selected,
  now,
  hostId,
  complete,
  busy,
  hasTarget,
  openingRunId,
  c,
  navigation,
  onSelectIssue,
  onOpenRunDecision,
  onAct,
}: {
  run: Run;
  showHeading?: boolean;
  selected: number | null;
  now: number;
  hostId: string;
  complete: boolean;
  busy: boolean;
  hasTarget: boolean;
  openingRunId: string | null;
  c: InboxColors;
  navigation?: PluginScreenProps["navigation"];
  onSelectIssue: (issueId: number) => void;
  onOpenRunDecision: (run: Run) => void;
  onAct: (input: RpcInput<typeof kitchenRpc>) => void;
}) {
  const tone = runTone(run.stage);
  const accent = toneColor(tone, c);
  const isWarm = tone === "warning";
  const coderBadge = formatProviderModel(run.coder_provider, run.coder_model);
  const reviewerBadge = formatProviderModel(run.reviewer_provider, run.reviewer_model);
  const stageText =
    run.feedback_parent && run.stage === "publishing"
      ? "Updating existing branch"
      : STAGE_NAME[run.stage] || run.stage;
  const tagParts = [
    run.feedback_parent ? "PR follow-up" : null,
    attemptLabel(run),
    run.stage_id ? `${run.stage_id} stage` : run.task_kind ? run.task_kind : null,
  ].filter(Boolean);

  return (
    <View
      style={{
        padding: 14,
        borderWidth: 1,
        borderColor: tone === "danger" || tone === "warning" ? accent : c.border,
        borderLeftWidth: 4,
        borderLeftColor: accent,
        borderRadius: 10,
        marginBottom: 10,
        backgroundColor: isWarm ? HEAT_LAMP_TINT : c.surface1,
      }}
    >
      <View
        style={{
          flexDirection: "row",
          flexWrap: "wrap",
          alignItems: "center",
          justifyContent: "space-between",
        }}
      >
        <View
          style={{
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            flex: 1,
            marginRight: 8,
          }}
        >
          <View style={{ marginRight: 8, marginBottom: 2 }}>
            <StatusPill label={stageText} color={accent} c={c} />
          </View>
          {showHeading && (
            <Text
              style={{
                color: c.foreground,
                fontSize: 12.5,
                fontWeight: "700",
                marginRight: 6,
              }}
            >
              {run.identifier}
            </Text>
          )}
          <Text style={{ color: c.foregroundMuted, fontSize: 12 }}>{tagParts.join(" · ")}</Text>
        </View>
        <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>
          {formatMoved(run.updated, run.created, now)}
        </Text>
      </View>

      <ChitDivider marginVertical={7} />

      {showHeading && (
        <Text style={{ color: c.foreground, fontSize: 15, fontWeight: "700" }}>{run.title}</Text>
      )}
      {(coderBadge || reviewerBadge) && (
        <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center", marginTop: 6 }}>
          {coderBadge && (
            <View style={{ marginRight: 6, marginBottom: 4 }}>
              <StatusPill label={`Line Cook · ${coderBadge}`} color={c.accent} c={c} />
            </View>
          )}
          {reviewerBadge && (
            <View style={{ marginRight: 6, marginBottom: 4 }}>
              <StatusPill label={`Sous Chef · ${reviewerBadge}`} color={c.statusSuccess} c={c} />
            </View>
          )}
        </View>
      )}
      {run.inbox_question && (
        <Text style={{ color: c.foregroundMuted, fontSize: 13, marginTop: 8 }}>
          {run.inbox_question.worker_agent_id
            ? `Worker ${run.inbox_question.worker_agent_id.slice(0, 8)}`
            : "Requester unavailable"}
          {" · "}
          {ago(run.inbox_question.created, now) || "Request time unavailable"}
          {run.inbox_question.parent_unavailable && " · Original chat unavailable"}
        </Text>
      )}
      {!!run.summary && (
        <Text
          selectable
          style={{
            color: showHeading ? c.foregroundMuted : c.foreground,
            fontSize: 13,
            marginTop: showHeading ? 4 : 0,
          }}
        >
          {run.summary}
        </Text>
      )}

      {(run.head || run.published_head || run.pr_url) && (
        <View
          style={{
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            marginTop: 8,
            paddingTop: 8,
            borderTopWidth: 1,
            borderTopColor: c.border,
          }}
        >
          {run.head && (
            <Text
              selectable
              style={{
                color: c.foregroundMuted,
                fontFamily: "monospace",
                fontSize: 11.5,
                marginRight: 12,
                flexShrink: 1,
              }}
            >
              {run.published_head ? "Original commit" : "Commit"} {run.head}
            </Text>
          )}
          {run.published_head && (
            <Text
              selectable
              style={{
                color: c.foregroundMuted,
                fontFamily: "monospace",
                fontSize: 11.5,
                marginRight: 12,
                flexShrink: 1,
              }}
            >
              Published head {run.published_head}
            </Text>
          )}
          {run.pr_url && (
            <ExternalLink href={run.pr_url}>
              <Text style={{ color: c.accent, fontSize: 12.5, fontWeight: "600" }}>
                Open draft PR ↗
              </Text>
            </ExternalLink>
          )}
        </View>
      )}

      {run.pr_url && run.ci_environment && (
        <View
          style={{
            marginTop: 10,
            padding: 10,
            borderRadius: 8,
            backgroundColor: c.surface0,
            borderWidth: 1,
            borderColor: c.border,
            borderLeftWidth: 3,
            borderLeftColor: c.statusWarning,
          }}
        >
          <Text style={{ color: c.statusWarning, fontSize: 12, fontWeight: "700" }}>
            CI environment needs attention
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
            Last checked {new Date(run.ci_environment.observed).toLocaleString()}
          </Text>
          {run.ci_environment.checks.map((check) => (
            <View key={check.url} style={{ marginTop: 6 }}>
              <Text style={{ color: c.foreground, fontSize: 12.5 }}>{check.message}</Text>
              <ExternalLink href={check.url}>
                <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                  {check.name} ↗
                </Text>
              </ExternalLink>
            </View>
          ))}
          {run.ci_environment.total > run.ci_environment.checks.length && (
            <View style={{ marginTop: 6 }}>
              <ExternalLink href={run.pr_url + "/checks"}>
                <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                  See all {run.ci_environment.total} affected jobs ↗
                </Text>
              </ExternalLink>
            </View>
          )}
        </View>
      )}

      {run.pr_url && run.owner_feedback && run.owner_feedback.total > 0 && (
        <View
          style={{
            marginTop: 10,
            padding: 10,
            borderRadius: 8,
            backgroundColor: c.surface0,
            borderWidth: 1,
            borderColor: c.border,
            borderLeftWidth: 3,
            borderLeftColor: c.accent,
          }}
        >
          <Text style={{ color: c.foreground, fontSize: 12, fontWeight: "700" }}>
            Owner review feedback
          </Text>
          <Text style={{ color: c.foregroundMuted, fontSize: 11.5, marginTop: 2 }}>
            Last checked {new Date(run.owner_feedback.observed).toLocaleString()}
          </Text>
          {!run.owner_feedback.reviews.length && (
            <View style={{ marginTop: 6 }}>
              <ExternalLink href={run.pr_url}>
                <Text style={{ color: c.accent, fontSize: 12.5, fontWeight: "600" }}>
                  Read {run.owner_feedback.total} submitted reviews on GitHub ↗
                </Text>
              </ExternalLink>
            </View>
          )}
          {run.owner_feedback.reviews.map((review) => (
            <View key={review.id} style={{ marginTop: 8 }}>
              <ExternalLink href={run.pr_url + "#pullrequestreview-" + review.id}>
                <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                  {review.state === "CHANGES_REQUESTED" ? "Changes requested" : "Review comment"} ·{" "}
                  {new Date(review.submitted_at).toLocaleDateString()} ↗
                </Text>
              </ExternalLink>
              {!!review.body && (
                <Text selectable style={{ color: c.foreground, fontSize: 12.5, marginTop: 2 }}>
                  {review.body}
                </Text>
              )}
              {review.comments.map((comment) => (
                <View
                  key={comment.id}
                  style={{
                    marginTop: 6,
                    paddingLeft: 8,
                    borderLeftWidth: 2,
                    borderColor: c.border,
                  }}
                >
                  <ExternalLink href={run.pr_url + "#discussion_r" + comment.id}>
                    <Text style={{ color: c.accent, fontSize: 12, fontWeight: "600" }}>
                      {comment.path}
                      {comment.line
                        ? " · " +
                          (comment.side === "LEFT"
                            ? "base"
                            : comment.side === "RIGHT"
                              ? "head"
                              : "diff") +
                          " line " +
                          comment.line
                        : comment.original_line
                          ? " · original diff line " + comment.original_line
                          : ""}
                    </Text>
                  </ExternalLink>
                  <Text selectable style={{ color: c.foreground, fontSize: 12.5 }}>
                    {comment.body}
                  </Text>
                </View>
              ))}
            </View>
          ))}
        </View>
      )}

      <View style={{ flexDirection: "row", flexWrap: "wrap", marginTop: 4 }}>
        {run.inbox_question ? (
          <PillButton
            label={openingRunId === run.id ? "Checking…" : "Open question"}
            a11y={`Open question for ${run.identifier} in the originating conversation`}
            disabled={
              busy ||
              !complete ||
              openingRunId !== null ||
              run.inbox_question.parent_unavailable ||
              run.inbox_question.server_id !== hostId
            }
            tone="attention"
            c={c}
            onPress={() => onOpenRunDecision(run)}
          />
        ) : (
          run.agent_id &&
          navigation && (
            <PillButton
              label="Open chat ↗"
              tone="primary"
              disabled={busy}
              c={c}
              onPress={() => navigation.openAgent({ agentId: run.agent_id!, serverId: hostId })}
            />
          )
        )}
        {!selected && (
          <PillButton
            label="View task"
            disabled={busy}
            c={c}
            onPress={() => onSelectIssue(run.issue_id)}
          />
        )}
        {run.stage === "ready" && run.head && (
          <PillButton
            label="Create draft PR for this commit"
            tone="attention"
            disabled={busy}
            c={c}
            onPress={() => onAct({ action: "publish", run_id: run.id, head: run.head! })}
          />
        )}
        {run.stage === "publication_attention" && run.head && (
          <PillButton
            label={
              run.feedback_parent
                ? "Retry this signed follow-up"
                : "Retry publication for this commit"
            }
            tone="attention"
            disabled={busy}
            c={c}
            onPress={() => onAct({ action: "publish", run_id: run.id, head: run.head! })}
          />
        )}
        {!run.feedback_parent &&
          hasTarget &&
          ["failed", "needs_you", "interrupted"].includes(run.stage) &&
          retryAllowed(run) && (
            <PillButton
              label="Retry with latest replies"
              tone={run.stage === "failed" ? "danger" : "attention"}
              disabled={busy}
              c={c}
              onPress={() => onAct({ action: "retry", run_id: run.id })}
            />
          )}
        {[
          "queued",
          "preparing",
          "coding",
          "packaging",
          "verification_queued",
          "checking",
          "review_queued",
          "reviewing",
          "ready",
          "publish_queued",
        ].includes(run.stage) && (
          <PillButton
            label={run.cancel ? "Stopping…" : "Stop run"}
            tone="ghost"
            disabled={busy || !!run.cancel}
            c={c}
            onPress={() => onAct({ action: "cancel", run_id: run.id })}
          />
        )}
      </View>
    </View>
  );
}

export function InboxIssueCard({
  issue,
  item,
  run,
  agents,
  now,
  hostId,
  complete,
  busy,
  openingDecisionKey,
  c,
  navigation,
  onSelectIssue,
  onOpenDecision,
}: {
  issue: Issue;
  item?: OwnerCard;
  run?: Run;
  agents: Grouped<AgentRef>;
  now: number;
  hostId: string;
  complete: boolean;
  busy: boolean;
  openingDecisionKey: string | null;
  c: InboxColors;
  navigation?: PluginScreenProps["navigation"];
  onSelectIssue: (issueId: number) => void;
  onOpenDecision: (item: OwnerCard) => void;
}) {
  const wait = item?.wait;
  const mine = agentsOf(run?.id ?? null, agents, issue.identifier);
  const touched = ago(issue.updated_at, now);
  const needsCall = Boolean(issue.needs_owner ?? (issue.needs_human && !issue.assignees.length));
  const runAccent = run ? toneColor(runTone(run.stage), c) : null;
  const leftColor = needsCall
    ? c.statusWarning
    : runAccent ?? (issue.status === "active" ? c.accent : c.border);
  const decisionKey = wait ? `${issue.id}/${wait.id}` : null;

  return (
    <View
      style={{
        padding: 14,
        borderWidth: 1,
        borderColor: needsCall ? c.statusWarning : c.border,
        borderLeftWidth: 4,
        borderLeftColor: leftColor,
        borderRadius: 10,
        marginBottom: 10,
        backgroundColor: needsCall ? HEAT_LAMP_TINT : c.surface1,
      }}
    >
      <Pressable
        accessibilityRole="button"
        onPress={() => onSelectIssue(issue.id)}
        accessibilityLabel={[`${issue.identifier}: ${issue.title}`, wait?.decision_question || wait?.note]
          .filter(Boolean)
          .join(". ")}
        style={({ pressed }) => ({ opacity: pressed ? 0.78 : 1 })}
      >
        <View
          style={{
            flexDirection: "row",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
          }}
        >
          <View style={{ flexDirection: "row", flexWrap: "wrap", alignItems: "center" }}>
            <Text
              style={{
                color: c.foreground,
                fontSize: 12,
                fontWeight: "700",
                marginRight: 8,
              }}
            >
              {issue.identifier}
            </Text>
            <StatusPill
              label={issue.status}
              color={issue.status === "active" ? c.accent : c.foregroundMuted}
              c={c}
            />
            {run && (
              <View style={{ marginLeft: 6 }}>
                <StatusPill
                  label={`${STAGE_NAME[run.stage] || run.stage} · ${attemptLabel(run)}`}
                  color={runAccent ?? c.foregroundMuted}
                  c={c}
                />
              </View>
            )}
          </View>
          {!!touched && (
            <Text style={{ color: c.foregroundMuted, fontSize: 11.5 }}>updated {touched}</Text>
          )}
        </View>

        <ChitDivider marginVertical={6} />

        <Text style={{ color: c.foreground, fontSize: 15, fontWeight: "700" }}>{issue.title}</Text>
        {wait ? (
          <Text style={{ color: c.foreground, fontSize: 15, lineHeight: 22, marginTop: 8 }}>
            {wait.decision_question || wait.note || `Decision #${wait.id} awaiting your reply`}
          </Text>
        ) : (
          issue.waits.length > 0 && (
            <Text style={{ color: c.statusWarning, fontSize: 12.5, marginTop: 4 }}>
              {issue.waits
                .map((w) =>
                  w.paseo_decision
                    ? "Needs your call in Paseo"
                    : w.note || `Waiting for ${w.username || "a date"}`,
                )
                .join(" · ")}
            </Text>
          )
        )}
      </Pressable>
      {item && wait && (
        <View style={{ marginTop: 8 }}>
          <Text style={{ color: c.foregroundMuted, fontSize: 13, marginBottom: 8 }}>
            {run ? `${run.target_id} · ${attemptLabel(run)}` : `Lific · Request #${wait.id}`}
            {" · "}
            {wait.created_by || "Requester unavailable"}
            {" · "}
            {ago(wait.created_at, now) || "Request time unavailable"}
            {wait.paseo_decision && !wait.paseo_agent_id ? " · Chat pending" : ""}
          </Text>
          <View style={{ flexDirection: "row", flexWrap: "wrap" }}>
            {wait.paseo_decision && wait.paseo_agent_id && (
              <PillButton
                label={openingDecisionKey === decisionKey ? "Checking…" : "Reply in Paseo"}
                a11y={`Reply to ${issue.identifier} request ${wait.id} in Paseo`}
                disabled={busy || openingDecisionKey !== null || !complete}
                tone="attention"
                c={c}
                onPress={() => onOpenDecision(item)}
              />
            )}
            <PillButton
              label="View task"
              a11y={`View ${issue.identifier} task and runs`}
              disabled={busy}
              c={c}
              onPress={() => onSelectIssue(issue.id)}
            />
          </View>
        </View>
      )}
      {mine.map((agent) => (
        <AgentChip
          key={agent.key}
          agent={agent}
          c={c}
          open={
            navigation
              ? (id) => navigation.openAgent({ agentId: id, serverId: hostId })
              : undefined
          }
        />
      ))}
    </View>
  );
}
