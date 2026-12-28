import { getRunTimes } from '../../utils/api';
import type { RecoveryRuntime } from '../runtime';
import { owesRunTimes, readRunTimes, stampRunTimes, type RunAt } from './runTimes';

/** How often a run still ending is asked for its times; the server holds each
 *  ask until the run settles, up to ten seconds. */
const TIMES_ASKS = 3;

/**
 * Reads the saved times of a run this view saw end without hearing them (see
 * runTimes.ts). A view that has them, or no longer shows the run, asks nothing.
 */
export const fetchRunTimes = async (rt: Pick<RecoveryRuntime, 'setMessages'>, threadId: string, at: RunAt): Promise<void> => {
  const { runId } = at;
  if (!runId || !threadId || threadId === '__default__') return;
  const owed = () => {
    let answer = false;
    rt.setMessages((prev) => {
      answer = owesRunTimes(prev, at);
      return prev;
    });
    return answer;
  };
  try {
    for (let ask = 0; ask < TIMES_ASKS && owed(); ask++) {
      const times = readRunTimes(await getRunTimes(threadId, runId));
      if (times) rt.setMessages((prev) => stampRunTimes(prev, at, times));
    }
  } catch {
    // A link that is down, or a server from before the route: the end this
    // view saw stands until a reload.
  }
};
