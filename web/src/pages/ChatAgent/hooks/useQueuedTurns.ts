/**
 * The messages this thread has queued to be turns of their own
 * (session/queuedTurns), and what can still be done with one. Sending them is
 * `useChatMessages`'s, which owns the running turn they wait behind.
 */
import { useEffect, useRef, useState } from 'react';
import { useStableHandler } from '@/hooks/useStableHandler';
import { randomUUID } from '@/lib/randomUUID';
import { queuedFromSend, syncQueuedTurns, type QueuedSend, type QueuedTurn } from '../session/queuedTurns';
import { getWorkflowStatus, sendSteerNow, takeBackSteer } from '../utils/api';
import type { HeldSteer } from '../utils/cancelOutcome';

/** How long after a turn ends the next one has started, if it is going to. */
const NEXT_TURN_MS = 4_000;
/** How many reads that get no answer the tray makes before it leaves it. */
const REREAD_TRIES = 5;

interface QueueOwner {
  threadId: string;
  /** No turn runs here and the thread is drawn. */
  idle: boolean;
  /** One's turn started unseen: read the thread again. */
  onMissed: () => void;
  /** One sent into the running turn after all shows there, as a steer. */
  onSteered: (row: QueuedTurn) => void;
  /** One taken back to be written again. */
  onEdit: (returned: HeldSteer) => void;
  /** One taken back for good. */
  onCancel: (requestKey: string, returned: HeldSteer) => void;
}

/** All a send says, files and model included: the same again is that send. */
const contentsOf = ({ message, additionalContext, modelOptions: o }: QueuedSend) => JSON.stringify([
  message, additionalContext, o.artifactComments, o.model, o.reasoningEffort, o.speed, o.keepFullContext, o.packContext,
]);

export function useQueuedTurns({ threadId, idle, onMissed, onSteered, onEdit, onCancel }: QueueOwner) {
  // Read through the ref after an await, by when a load, a delivery or a
  // stop may have changed them.
  const [queuedTurns, setState] = useState<QueuedTurn[]>([]);
  const ref = useRef(queuedTurns);
  /** When each that left did, by key: a read of the queue asked for before
   *  then may still list it. */
  const leftAt = useRef(new Map<string, number>());
  /** The keys of sends that got no answer, by what they say. The server may
   *  hold one, though its words went back to the composer. */
  const unansweredKeys = useRef(new Map<string, string>());
  const change = (next: QueuedTurn[]) => {
    ref.current = next;
    setState(next);
  };

  /** Takes one off the queue: the row, or undefined once it has left. */
  const dequeue = (requestKey: string): QueuedTurn | undefined => {
    const row = ref.current.find((q) => q.requestKey === requestKey);
    if (row) {
      leftAt.current.set(requestKey, Date.now());
      change(ref.current.filter((q) => q !== row));
    }
    return row;
  };

  const sync = (listed: readonly HeldSteer[], readAt: number) => {
    const still = listed.filter((h) => !h.request_key || (leftAt.current.get(h.request_key) ?? -Infinity) < readAt);
    change(syncQueuedTurns(ref.current, still, readAt));
    // One listed got there and shows in the tray, so its words sent again are new.
    for (const [contents, key] of unansweredKeys.current) {
      if (listed.some((h) => h.request_key === key)) unansweredKeys.current.delete(contents);
    }
  };

  // A message still here once the thread has settled was refused its turn, or
  // waits out a failed one. Nothing announces which, so it is asked once, and
  // again a few times if that gets no answer. One no longer listed has a turn
  // this view has yet to draw, so a load takes it.
  const reread = useStableHandler(async (): Promise<boolean> => {
    const readAt = Date.now();
    const status = await getWorkflowStatus(threadId).catch(() => null);
    if (!status) return false;
    if (!status.pending_steers) return true;
    const listed = new Set(status.pending_steers.map((h) => h.request_key));
    if (ref.current.some((q) => q.heldAt !== null && !listed.has(q.requestKey))) onMissed();
    else sync(status.pending_steers, readAt);
    return true;
  });
  const waiting = idle && queuedTurns.length > 0;
  useEffect(() => {
    if (!waiting) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let done = false;
    const ask = (tries: number) => {
      timer = setTimeout(async () => {
        if (!(await reread()) && !done && tries > 1) ask(tries - 1);
      }, NEXT_TURN_MS);
    };
    ask(REREAD_TRIES);
    return () => {
      done = true;
      clearTimeout(timer);
    };
  }, [waiting, threadId, reread]);

  return {
    queuedTurns,
    dequeue,
    sync,
    /** The key a message that opens a turn goes out under: its own each time,
     *  as two may say the same, except that one sent again after no answer
     *  keeps its first, for the server to know it by. */
    keyFor: (send: QueuedSend): string => {
      const contents = contentsOf(send);
      const key = unansweredKeys.current.get(contents);
      unansweredKeys.current.delete(contents);
      return key ?? randomUUID();
    },
    unanswered: (requestKey: string, send: QueuedSend) => {
      unansweredKeys.current.set(contentsOf(send), requestKey);
    },
    enqueue: (requestKey: string, send: QueuedSend) =>
      change([...ref.current.filter((q) => q.requestKey !== requestKey), queuedFromSend(requestKey, send)]),
    /** The server answered that it holds one. */
    held: (requestKey: string) =>
      change(ref.current.map((q) => (q.requestKey === requestKey ? { ...q, heldAt: Date.now() } : q))),
    clear: () => {
      leftAt.current.clear();
      unansweredKeys.current.clear();
      change([]);
    },

    // A row leaves the tray whatever the server answers to these: when it has
    // nothing left to act on, a turn or another tab already has the message.
    // Only a request that fails leaves the row, to press again.

    /** Has the running turn read one now. */
    sendQueuedNow: async (requestKey: string): Promise<void> => {
      const steered = await sendSteerNow(threadId, requestKey);
      // Gone when the turn read it before this answer came: its delivery drew it.
      const row = dequeue(requestKey);
      if (steered && row) onSteered(row);
    },
    /** Puts one back in the composer. */
    editQueued: async (requestKey: string): Promise<void> => {
      const row = ref.current.find((q) => q.requestKey === requestKey);
      const returned = await takeBackSteer(threadId, requestKey);
      // The row has the files only this tab holds, so it goes after they are
      // read, and comes back for that if a read of the queue took it first.
      if (returned && row && !ref.current.some((q) => q.requestKey === requestKey)) change([...ref.current, row]);
      if (returned) onEdit(returned);
      dequeue(requestKey);
    },
    cancelQueued: async (requestKey: string): Promise<void> => {
      const returned = await takeBackSteer(threadId, requestKey);
      if (returned) onCancel(requestKey, returned);
      dequeue(requestKey);
    },
  };
}
