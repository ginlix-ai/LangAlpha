import { steeredAgentMessage, type ReportMessage } from './messagePredicates';

/** An entry of the list as `planQuietChecks` leaves it: a fold of quiet wake
 *  turns, or one row of the visible list. */
export type PlannedItem = { kind: 'quiet' } | { kind: 'entry'; index: number };

/** What an entry of the drawn list stands for. `item` is the index into the
 *  planned items of the first it replaces. A `run` holds the indices into the
 *  visible rows of steered messages that fold into one row; its other
 *  members, and nothing else, are left out. */
export type ListEntry = { item: number; run?: undefined } | { item: number; run: readonly number[] };

/**
 * The list's entries, with steered agent messages that came in back to back,
 * in one turn with nothing drawn between them, folded into one at the first.
 * A row its folded turn leaves empty (`isHidden`) sits between two steers
 * taken in at different steps and draws nothing, so the run reads past it;
 * it keeps its own entry, after the run's. A fork's divider (`dividerAt`, an
 * item index) and a compaction drawn above a row (`heads`) part a run.
 */
export function planAgentMessageRuns(
  items: readonly PlannedItem[],
  rows: readonly { message: ReportMessage; turnIndex: number | null }[],
  { dividerAt, heads, isHidden }: {
    dividerAt: number;
    heads: { has(index: number): boolean };
    isHidden: (index: number) => boolean;
  },
): ListEntry[] {
  const entries: ListEntry[] = [];
  for (let k = 0; k < items.length; k += 1) {
    const first = items[k];
    if (first.kind !== 'entry' || !steeredAgentMessage(rows[first.index].message)) {
      entries.push({ item: k });
      continue;
    }
    const run = [first.index];
    const turnIndex = rows[first.index].turnIndex;
    // The items the run reads past, which are left drawn after it.
    const between: number[] = [];
    let at = first.index;
    let last = k;
    for (let n = k + 1; n < items.length; n += 1) {
      const next = items[n];
      if (next.kind !== 'entry' || next.index !== at + 1 || n === dividerAt || heads.has(next.index)) break;
      at = next.index;
      if (rows[at].turnIndex !== turnIndex) break;
      if (steeredAgentMessage(rows[at].message)) {
        run.push(at);
        last = n;
      } else if (!isHidden(at)) {
        break;
      }
    }
    if (run.length === 1) {
      entries.push({ item: k });
      continue;
    }
    entries.push({ item: k, run });
    for (let n = k + 1; n <= last; n += 1) {
      const item = items[n];
      if (item.kind === 'entry' && !run.includes(item.index)) between.push(n);
    }
    for (const n of between) entries.push({ item: n });
    k = last;
  }
  return entries;
}
