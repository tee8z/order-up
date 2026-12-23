import type { Digest, DigestItem, Run } from "../shared/contracts";

export type Preview = DigestItem & { run: Run };

export function combinePages(pages: Digest[] | undefined, host: string): Digest | undefined {
  if (!pages?.length || pages.some(page => page.server_id !== host)) return;
  return { server_id: host, items: pages.flatMap(page => page.items), next: pages[pages.length - 1].next };
}

export function shareGroups(digest: Digest | undefined, current: Run[], host: string, now: number) {
  const active = new Map<string, Preview[]>();
  const hidden = new Map<string, Preview[]>();
  if (!digest || digest.server_id !== host) return { active, hidden };
  const runs = new Map(current.map(run => [run.id, run]));
  const latest = new Map<string, Preview>();
  for (const item of digest.items) {
    const { share } = item;
    const run = runs.get(share.run_id);
    if (!run || run.attempt !== share.attempt) continue;
    const key = JSON.stringify([run.id, share.item_id]);
    if ((latest.get(key)?.share.revision ?? 0) < share.revision) latest.set(key, { ...item, run });
  }
  for (const preview of latest.values()) {
    const { marker, run } = preview;
    const groups = marker?.archived || (marker?.until ?? 0) * 1000 > now ? hidden : active;
    const label = [run.target_id, run.identifier || run.id].join(" · ");
    const group = groups.get(label) ?? [];
    group.push(preview);
    groups.set(label, group);
  }
  return { active, hidden };
}

// Navigation always receives a new kitchen snapshot. Never follow a cached agent
// through an attempt change, host switch, revision replacement or archive.
export function currentShareChat(item: Preview, digest: Digest | undefined, current: Run[], host: string) {
  if (item.parent_unavailable || !digest || digest.server_id !== host) return;
  const groups = shareGroups(digest, current, host, Date.now());
  const key = previewKey(item);
  for (const group of [groups.active, groups.hidden]) {
    for (const items of group.values()) {
      const fresh = items.find(entry => previewKey(entry) === key);
      if (fresh?.parent_unavailable === false) return fresh.share.conversation_agent_id;
    }
  }
}

export function previewKey({ event_id, share }: Preview) {
  return JSON.stringify([event_id, share.run_id, share.attempt, share.item_id, share.revision,
    share.recipient, share.conversation_agent_id]);
}

export function shareControls(item: Preview, compact: boolean, open: boolean) {
  const { share, run } = item;
  const context = [run.identifier || run.id, share.item_id, "revision " + share.revision].join(", ");
  return {
    style: compact ? { flexDirection: "column" as const } :
      { flexDirection: "row" as const, flexWrap: "wrap" as const },
    review: (open ? "Close share, " : "Review share, ") + context,
    snooze: "Snooze for 24 hours, " + context,
    archive: "Archive share, " + context,
    restore: "Restore share, " + context,
  };
}
