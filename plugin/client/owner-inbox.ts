import type { Issue, Run } from "../shared/contracts";

type Wait = Issue["waits"][number];
export type OwnerCard = { issue: Issue; wait?: Wait; run?: Run };

const attentionStages = new Set([
  "needs_you", "failed", "interrupted", "ready", "publication_attention",
]);

// Call after currentRuns so superseded attempts remain in history only.
// A wait belongs to an issue, never to every run that mentions that issue.
export function ownerInbox(issues: Issue[], current: Run[]) {
  const cards: OwnerCard[] = [];
  const byIssue = new Map<number, OwnerCard[]>();
  for (const issue of issues) {
    if (!(issue.needs_owner ?? (issue.needs_human && !issue.assignees.length))) continue;
    if (["done", "cancelled", "closed", "merged", "completed"].includes(issue.status)) continue;
    const waits = new Map<number, Wait>();
    for (const wait of issue.waits) {
      if (wait.state !== "holding" || wait.paseo_decision_closed || wait.id == null) continue;
      if (wait.owner_wait === true) waits.set(wait.id, wait);
    }
    const rows: OwnerCard[] = Array.from(waits.values(), wait => ({ issue, wait }));
    // Older snapshots expose only the assignment, without owner_wait.
    if (!rows.length && (issue.needs_human || !issue.waits.length ||
        issue.waits.some(w => w.state === "holding" && !w.paseo_decision_closed && w.owner_wait !== false))) {
      rows.push({ issue });
    }
    byIssue.set(issue.id, rows);
    cards.push(...rows);
  }
  const runs = current.filter(run => {
    if (!attentionStages.has(run.stage)) return false;
    if (run.stage !== "needs_you" || run.stage_id || run.feedback_parent) return true;
    if (run.inbox_question) return true;
    const rows = byIssue.get(run.issue_id);
    if (!rows) return true;
    const matches = rows.filter(({ issue, wait }) => {
      if (run.identifier !== issue.identifier || !wait) return false;
      const question = wait.decision_question || wait.note;
      return (wait.paseo_decision && wait.paseo_agent_id && wait.paseo_agent_id === run.agent_id) ||
        (question.trim() && question.trim() === run.summary.trim());
    });
    if (matches.length !== 1) return true;
    matches[0].run = run;
    return false;
  });
  return { cards, runs, count: cards.length + runs.length };
}

export function currentChat(issue: Issue | undefined, card: OwnerCard): string | undefined {
  const { wait } = card;
  if (!issue?.needs_owner || issue.id !== card.issue.id || !wait?.paseo_agent_id ||
      wait.owner_wait !== true || !wait.paseo_decision || wait.id == null) return;
  const live = issue.waits.find(w => w.id === wait.id);
  if (live?.owner_wait === true && live.can_clear === true && live.state === "holding" && live.paseo_decision && !live.paseo_decision_closed &&
      live.paseo_agent_id === wait.paseo_agent_id && live.decision_question === wait.decision_question) {
    return live.paseo_agent_id;
  }
}

export function inboxStatus(count: number, complete: boolean) {
  if (!complete) return count ? `${count} last seen` : "Status unavailable";
  return count ? `${count} waiting` : "All clear";
}

// Bound questions have their own identity even when two prompts read alike.
export function currentRunChat(previous: Run, fresh: Run | undefined, host: string) {
  const expected = previous.inbox_question;
  const live = fresh?.inbox_question;
  if (!expected || !live || !fresh || previous.stage !== "needs_you" || fresh.stage !== "needs_you" ||
      previous.id !== fresh.id || previous.attempt !== fresh.attempt || previous.target_id !== fresh.target_id ||
      expected.parent_unavailable || live.parent_unavailable || !expected.conversation_agent_id ||
      expected.created !== live.created || expected.server_id !== host || live.server_id !== host ||
      expected.conversation_agent_id !== live.conversation_agent_id ||
      expected.question_id !== live.question_id || expected.worker_agent_id !== live.worker_agent_id) return;
  return live.conversation_agent_id;
}
