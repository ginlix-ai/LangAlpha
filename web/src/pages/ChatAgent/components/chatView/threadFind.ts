/** What a thread's find bar found: every turn of the thread that says the words, oldest first. */
import { searchConversations, type SearchAuthor } from '@/api/search';

/** A page of matches, the most the server gives. */
const PAGE = 50;
/** Turns read at most; a thread with more says so with a plus. */
const MOST = 200;

export interface FoundTurn {
  turn: number;
  /** Whose words matched; the reader's, where both did and neither says them as typed. */
  side: 'user' | 'agent';
  snippet: string;
  /** Who sent the turn's message, when it was not the reader. */
  author?: SearchAuthor | null;
}

export interface FoundInThread {
  turns: FoundTurn[];
  /** There are more than were read. */
  more: boolean;
  /** The words the turns say: the ones typed, or near ones where nothing says those. */
  query: string;
  corrected: boolean;
}

export async function findInThread(threadId: string, q: string, signal: AbortSignal): Promise<FoundInThread> {
  // By turn: one indexed again between two pages could be on both.
  const turns = new Map<number, FoundTurn>();
  let cursor: string | null = null;
  let corrected: string | null = null;
  do {
    // What a subagent reported is not in this transcript.
    const page = await searchConversations({ q: corrected ?? q, kinds: 'turns', tasks: false, limit: PAGE, cursor, threadId }, { signal });
    if (page.failed.includes('turns')) throw new Error('The search ran out of time');
    corrected ??= page.corrected ?? null;
    for (const { turn_index: turn, side, snippet, author } of page.turns) turns.set(turn, { turn, side, snippet, author });
    cursor = page.next_cursor.turns;
  } while (cursor && turns.size < MOST);
  return {
    turns: [...turns.values()].sort((a, b) => a.turn - b.turn),
    more: !!cursor,
    query: corrected ?? q,
    corrected: !!corrected,
  };
}

/** The found turn a step from `turn` goes to: the next one (`by` 1) or the one before, round from one end to the other. */
export function stepTurn(turns: readonly FoundTurn[], turn: number | null, by: 1 | -1): FoundTurn | undefined {
  const next = turn === null ? undefined : by === 1 ? turns.find((one) => one.turn > turn) : turns.findLast((one) => one.turn < turn);
  return next ?? turns.at(by === 1 ? 0 : -1);
}
