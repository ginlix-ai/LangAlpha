import { createContext, useEffect, useImperativeHandle, useRef, useState, type FormEvent, type RefObject } from 'react';
import type { BotCharacterState } from '@/components/botCharacter/look';
import type { AssistantMessage } from '@/types/chat';
import type { BotActivityKind } from './botActivity';
import { useBotTurnState } from './useBotTurnState';

const POSES: Partial<Record<BotActivityKind, BotCharacterState>> = {
  think: 'thinking', search: 'searching', files: 'searching',
  fetch: 'reading', read: 'reading', memory: 'reading', skill: 'reading',
  code: 'coding', compose: 'coding', edit: 'coding', remember: 'coding',
  message: 'speaking',
};

export interface BotMotionHandle {
  onActivity: (kind: BotActivityKind | undefined) => () => void;
  onInput: (event: FormEvent<HTMLDivElement>) => void;
}

// Only the header renders on a change of activity or a pause in typing.
export const BotMotionContext = createContext<RefObject<BotMotionHandle | null> | null>(null);

export interface BotMotionTurn {
  motionRef?: RefObject<BotMotionHandle | null>;
  threadId: string | null | undefined;
  running: boolean;
  waiting: boolean;
  last?: AssistantMessage;
}

/** Only a locally observed terminal reply gets a reaction. The thread
 * store's local 'completed' also covers a stop, a pause and a failure. */
export function useBotChatMotion({ threadId, running, waiting, last, motionRef }: BotMotionTurn) {
  const turn = useBotTurnState(threadId);
  const [activity, setActivity] = useState<{ kind: BotActivityKind | undefined }>();
  const [typing, setTyping] = useState(false);
  const pause = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const [ending, setEnding] = useState<'done' | 'blocked'>();
  const busy = running || turn === 'working';
  const needsInput = waiting || turn === 'waiting';
  const stamp = last?.completionObservedAt;
  const [previous, setPrevious] = useState({ threadId, busy, stamp });
  if (previous.threadId !== threadId || previous.busy !== busy) {
    setPrevious({ threadId, busy, stamp });
    setTyping(false);
    setActivity(undefined);
    const finished = previous.threadId === threadId && previous.busy && !needsInput &&
      last && stamp !== undefined && stamp !== previous.stamp && !last.stopped;
    setEnding(finished ? (last.error ? 'blocked' : 'done') : undefined);
  }
  useEffect(() => {
    if (!ending) return;
    const timer = setTimeout(() => setEnding(undefined), 1100);
    return () => clearTimeout(timer);
  }, [ending]);
  useEffect(() => () => clearTimeout(pause.current), [busy, threadId]);

  useImperativeHandle(motionRef, () => ({
    onActivity(kind) {
      // Two successive bubbles can report the same kind. Only the latest
      // report can release the pose when its bubble leaves the transcript.
      const report = { kind };
      setActivity(report);
      return () => setActivity(current => current === report ? undefined : current);
    },
    onInput(event) {
      if (busy || !(event.target instanceof HTMLTextAreaElement)) return;
      clearTimeout(pause.current);
      setTyping(!!event.target.value);
      if (event.target.value) pause.current = setTimeout(() => setTyping(false), 1800);
    },
  }), [busy]);

  // The feed can still report work after the local reply and its bubble end.
  const pose = running && activity?.kind ? POSES[activity.kind] : undefined;
  const state: BotCharacterState = needsInput ? 'waiting'
    : busy ? pose ?? 'working'
      : typing ? 'listening' : ending ?? 'idle';
  return state;
}
