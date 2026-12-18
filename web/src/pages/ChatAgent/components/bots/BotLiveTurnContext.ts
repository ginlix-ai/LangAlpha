import { createContext, useContext, useMemo, useState } from 'react';
import { useWorkspaceFolders } from '../../contexts/WorkspaceContext';
import { turnWork, type BotTurnWork } from './botSteps';

type Replies = readonly Record<string, unknown>[];

export const NO_LIVE_REPLIES: ReadonlyMap<number, Replies> = new Map();
const NO_REPLIES: Replies = [];

/** The replies of each turn a bot's live bubble stands under, by turn: those
 *  running, and the newest while it waits on the reader. A context rather
 *  than a prop through the turn's foot, so only an opened list draws again
 *  on every streamed frame; the foot keeps its memo. */
export const BotLiveTurnContext = createContext<ReadonlyMap<number, Replies>>(NO_LIVE_REPLIES);

const sameReplies = (a: Replies, b: Replies): boolean => a.length === b.length && a.every((reply, i) => reply === b[i]);

/** The work of one turn, as its opened live bubble lists it. The list hands
 *  down new arrays on every streamed frame, so a turn whose replies did not
 *  change keeps the ones it had and is not walked again. */
export function useBotLiveTurn(turn: number | null): BotTurnWork {
  const replies = useContext(BotLiveTurnContext).get(turn ?? -1) ?? NO_REPLIES;
  const root = useWorkspaceFolders()?.rootDir;
  const [kept, setKept] = useState(replies);
  if (kept !== replies && !sameReplies(kept, replies)) setKept(replies);
  return useMemo(() => turnWork(kept, root), [kept, root]);
}
