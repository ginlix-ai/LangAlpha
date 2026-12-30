/**
 * Lazily materialize a task transcript replay left out: a settled task's,
 * which it only counts (`deferredRuns.ts`), or one it never projects as a lane.
 * Workflow children have no Task-tool launch artifact in the main transcript,
 * so their durably checkpointed transcripts are only reachable on demand —
 * this fetches one and reduces it through the same projection path replayed
 * lanes take, so a hydrated child renders identically to a replayed one.
 */
import { getSubagentTaskFrames, getSubagentTaskHistory, getSubagentTaskStatus } from '../../utils/api';
import { taskIdFromAgentId } from '../../utils/agentId';
import type { SSEEvent, SubagentHistoryEntry, TaskRefs } from '../types';
import type { SubagentRuntime } from '../runtime';
import { framesOf, isOmitted, omittedKey } from './deferredRuns';
import { prependSubagentRuns, projectSubagentHistory } from './projectHistory';
import { resolveHistoryAgentId, type SubagentHistoryStore, type SubagentHistoryView } from './historyStore';
import { isTerminalStatus } from './subagentStatus';
import { deriveChildIdentity, findWorkflowChildOwner } from './workflowRunState';

export interface TaskTranscriptMeta {
  description?: string;
  type?: string;
  status?: string;
  /** Re-asked once the transcript arrives: false when the run the caller
   * hydrates for is no longer the task's latest (a resume landed meanwhile). */
  stillCurrent?: () => boolean;
}

type HydrateRuntime = Pick<
  SubagentRuntime,
  't' | 'subagentHistory' | 'subagentStateRefsRef' | 'subagentTokenUsageRef' | 'updateSubagentCard'
> & {
  /** Whether a live stream has written the task since the history loaded. */
  isStreamed: (agentId: string) => boolean;
};

/** The most turns the server reads in one request (`MAX_FRAME_TURNS`). */
const FRAME_TURNS_PER_READ = 20;

// A click and the view it opens both ask: one read serves the two.
const readsInFlight = new WeakMap<SubagentHistoryStore, Map<string, Promise<SubagentHistoryView | null>>>();

/** A lane holding what a history entry draws. */
function laneOf(agentId: string, entry: SubagentHistoryEntry): TaskRefs {
  const prefix = `subagent-${agentId}-assistant-`;
  const runs = entry.messages.map((m) => String(m.id)).filter((id) => id.startsWith(prefix));
  return {
    contentOrderCounterRef: { current: 0 },
    currentReasoningIdRef: { current: null },
    currentToolCallIdRef: { current: null },
    messages: entry.messages,
    runIndex: Math.max(0, ...runs.map((id) => Number(id.slice(prefix.length)) || 0)),
  };
}

/** Read the runs replay left out of a task and put them ahead of what the
 *  view holds. Null when the read failed, which leaves them to be read. */
function readDeferredRuns(rt: HydrateRuntime, threadId: string, agentId: string): Promise<SubagentHistoryView | null> {
  const store = rt.subagentHistory;
  const inFlight = readsInFlight.get(store) ?? new Map<string, Promise<SubagentHistoryView | null>>();
  readsInFlight.set(store, inFlight);
  const joined = inFlight.get(agentId);
  if (joined) return joined;
  const read = (async () => {
    const unread = () => (store.get().entries[agentId]?.deferred ?? [])
      .filter((event) => isOmitted(event) && !store.readFrames.has(omittedKey(event)))
      .slice(0, FRAME_TURNS_PER_READ);
    try {
      // Again for the rest, and for what an older page left out during the read.
      for (let wanted = unread(); wanted.length > 0; wanted = unread()) {
        const turns = wanted.map((event) => event.turn_index as number);
        const res = await getSubagentTaskFrames(threadId, taskIdFromAgentId(agentId) ?? agentId, turns);
        const itemsByTurn = new Map(res.turns.map((turn) => [turn.turn_index, turn.items]));
        let missing = false;
        for (const event of wanted) {
          const frames = framesOf(event, itemsByTurn.get(event.turn_index as number));
          if (frames) store.readFrames.set(omittedKey(event), frames);
          else missing = true;
        }
        // The turns that did arrive are kept, and Retry asks for the rest.
        if (missing) return null;
      }
    } catch {
      return null;
    }
    // A reload that landed meanwhile may have drawn them already.
    const waiting = store.get().entries[agentId];
    if (waiting?.deferred) {
      // One still on its way, or that failed, dropped the lane and kept the
      // entry, which is then what the frames go ahead of.
      rt.subagentStateRefsRef.current[agentId] ??= laneOf(agentId, waiting);
      // Only a live card is the stream's; a settled one reads the history.
      const streamed = rt.isStreamed(agentId);
      prependSubagentRuns(
        streamed ? rt : { ...rt, updateSubagentCard: null }, agentId, { messages: [], events: [] },
      );
    }
    const landed = store.get().entries[agentId];
    return landed ? { ...landed, agentId } : null;
  })().finally(() => inFlight.delete(agentId));
  inFlight.set(agentId, read);
  return read;
}

/** Resolves to the entry in the history, or null when none landed. */
export async function hydrateTaskTranscript(
  rt: HydrateRuntime,
  threadId: string,
  subagentId: string,
  meta?: TaskTranscriptMeta,
): Promise<SubagentHistoryView | null> {
  const agentId = resolveHistoryAgentId(rt.subagentHistory.get().agentIdByToolCallId, subagentId);
  if (!threadId || threadId === '__default__') return null;
  const prior = rt.subagentHistory.get().entries[agentId];
  if (prior?.deferred) return readDeferredRuns(rt, threadId, agentId);
  if (prior?.messages?.length) return { ...prior, agentId };
  const shortId = taskIdFromAgentId(agentId) ?? agentId;

  // A state ref with content is a live stream's write surface — never stomp
  // it. An EMPTY lane is either a replay ghost lane (table-sourced
  // provenance/context events create the ref with no transcript) or a live
  // child that hasn't emitted yet; only a terminal task is safe to re-read
  // from the checkpoint, since terminal means no live writer.
  const stateRef = rt.subagentStateRefsRef.current[agentId];
  if (stateRef?.messages?.length) return null;

  let status: string | undefined = [meta?.status, prior?.status].find(isTerminalStatus);
  // Applies with or without a lane: a deep link to a still-running child has
  // no state ref yet, and hydrating it would freeze a partial transcript
  // instead of attaching to the live stream.
  if (!status) {
    try {
      const res = await getSubagentTaskStatus(threadId, shortId);
      if (isTerminalStatus(res?.status)) status = res.status as string;
    } catch { /* unreachable ledger reads as non-terminal */ }
    if (!status) return null;
  }

  // A workflow child is anonymous in its own transcript — the dispatching
  // run's reduced state is the only place its label, type and owner exist,
  // and a one-entry projection can never reach it on its own.
  const owner = findWorkflowChildOwner(rt.subagentHistory.get().entries, shortId);
  const identity = deriveChildIdentity(owner?.child, {
    description: meta?.description || prior?.description,
    type: meta?.type || prior?.type,
  });

  try {
    const res = await getSubagentTaskHistory(threadId, shortId);
    const events = (res?.items || []).map(
      (item) => ({ ...(item.data || {}), event: item.event }),
    ) as SSEEvent[];
    if (!events.length) return null;
    // The checks above ran before the fetch: a task resumed meanwhile has a
    // successor writing its lane, possibly still empty, which this terminal
    // checkpoint must not overwrite.
    if (rt.subagentStateRefsRef.current[agentId]?.messages?.length) return null;
    if (rt.subagentHistory.get().entries[agentId]?.messages?.length) return null;
    if (meta?.stillCurrent && !meta.stillCurrent()) return null;
    projectSubagentHistory(
      rt,
      new Map([
        [
          agentId,
          {
            messages: [],
            events,
            description: identity.description,
            type: identity.type,
            status,
            // The transcript alone never names it; the ghost lane learned it
            // from workflow lifecycle.
            ownerTaskId: prior?.ownerTaskId || owner?.ownerTaskId,
          },
        ],
      ]),
    );
    const landed = rt.subagentHistory.get().entries[agentId];
    return landed ? { ...landed, agentId } : null;
  } catch {
    return null;
  }
}
