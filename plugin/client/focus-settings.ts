import {defineSettings} from "@getpaseo/plugin";
import {z} from "zod";
import type {CatchupCard, CatchupState} from "../shared/catchup";
import type {CatchupStore} from "./catchup-store";
import {canDefer, markCard, revision, type Mark} from "./focus";
import type {CatchupBoardCallbacks} from "./catchup-board";

const preference = z.object({
  host: z.string(),
  key: z.string(),
  mark: z.object({revision: z.string(), until: z.number().int().nullable()}).optional(),
  // A local Reopen suppresses only the particular legacy check the viewer saw.
  reopened: z.string().optional(),
  missingSince: z.number().int().optional(),
});

export const focusSettings = defineSettings({
  id: "now-focus",
  scope: "device",
  version: 1,
  schema: z.object({entries: z.array(preference).default([])}).default({entries: []}),
});

export type Preferences = z.output<typeof focusSettings.schema>;
export type Choice = "acknowledge" | "snooze" | "reopen";
export type PendingChoice = {
  readonly id: number;
  readonly card: CatchupCard;
  readonly choice: Choice;
  readonly at: number;
};

function legacyVersion(state: CatchupState, key: string) {
  return JSON.stringify([state.checked[key], state.checkedAck?.[key], state.watermarks?.[key]]);
}

export function viewerState(values: Preferences, host: string, state: CatchupState | null) {
  const marks = new Map<string, Mark>();
  const checked = {...state?.checked};
  for (const entry of values.entries) {
    if (entry.host !== host) continue;
    if (entry.mark) marks.set(entry.key, entry.mark);
    if (state && entry.reopened === legacyVersion(state, entry.key)) delete checked[entry.key];
  }
  return {marks, state: state && {...state, checked}};
}

// A single missed snapshot (or any number of failed reads) cannot erase
// choices. Use controller observation time, never a rerender or a local timer.
export function pruneChoices(values: Preferences, host: string, keys: ReadonlySet<string>,
  observed: number, complete: boolean): Preferences {
  if (!complete || !Number.isFinite(observed)) return values;
  let changed = false;
  const entries = values.entries.flatMap(row => {
    if (row.host !== host) return [row];
    if (keys.has(row.key)) {
      if (row.missingSince === undefined) return [row];
      changed = true;
      return [{...row,missingSince:undefined}];
    }
    if (row.missingSince === undefined) {
      changed = true;
      return [{...row,missingSince:observed}];
    }
    if (observed - row.missingSince < 86_400_000) return [row];
    changed = true;
    return [];
  });
  return changed ? {entries} : values;
}

export function applyChoice(values: Preferences, host: string, state: CatchupState,
  card: CatchupCard, choice: Choice, now: number): Preferences {
  const key = card.key;
  const entries = values.entries.filter(row => row.host !== host || row.key !== key);
  const old = values.entries.find(row => row.host === host && row.key === key);
  if (choice === "reopen") {
    if (!card.viewerMarked && !(card.bucket === "done_today" && card.checkedAtMs != null)) return values;
    if (state.checked[key] != null) entries.push({host,key,reopened:legacyVersion(state,key)});
  } else {
    if (!canDefer(card)) return values;
    const mark = markCard(new Map(),card,choice === "snooze" ? now + 3_600_000 : null).get(key);
    entries.push({host,key,mark,reopened:old?.reopened});
  }
  return {entries};
}

export function applyPendingChoices(
  values: Preferences,
  host: string,
  state: CatchupState | null,
  pending: readonly PendingChoice[],
): Preferences {
  if (!state || pending.length === 0) return values;
  let current = values;
  for (const item of pending) {
    current = applyChoice(current, host, state, item.card, item.choice, item.at);
  }
  return current;
}

export type SourceErrors = {board:boolean; builder:boolean; queue:boolean; viewer:boolean};

export function viewerWritable(errors: SourceErrors, card: CatchupCard) {
  return !errors.viewer && (!errors.board || card.key.startsWith("agent:"));
}

// Navigation never depends on mutation permissions. Gate each writer by its own inputs.
export function sourceActions(actions: CatchupBoardCallbacks, errors: SourceErrors): CatchupBoardCallbacks {
  return {
    ...actions,
    onRetry: errors.board ? undefined : actions.onRetry,
    onApprovePass: errors.queue ? undefined : actions.onApprovePass,
    onDismissEscalation: errors.builder || errors.board ? undefined : actions.onDismissEscalation,
    viewerWritable: card => viewerWritable(errors,card),
  };
}

export type ViewerSnapshot = {
  host: string;
  cards: readonly CatchupCard[];
  errors: SourceErrors;
  marks: ReadonlyMap<string, Mark>;
  saveChoice: (card: CatchupCard, choice: Choice) => Promise<void>;
};

export function openViewerCard(
  store: CatchupStore, agentId: string, card: CatchupCard,
  navigate: (id:string) => void | PromiseLike<void>,
  latest: () => ViewerSnapshot,
) {
  const initial = latest();
  const opened = revision(card);
  return store.open(agentId, card, navigate, (key,id) => {
    const current = latest();
    if (current.host !== initial.host || !viewerWritable(initial.errors,card) ||
        !viewerWritable(current.errors,card) ||
        JSON.stringify(current.marks.get(key)) !== JSON.stringify(initial.marks.get(key))) return;
    const live = current.cards.find(row => row.key === key && row.agentId === id);
    return live && revision(live) === opened ? live : undefined;
  }, observed => latest().saveChoice(observed,"acknowledge"));
}
