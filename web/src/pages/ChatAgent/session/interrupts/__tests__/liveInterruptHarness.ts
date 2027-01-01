/**
 * The stream runtime a live interrupt projects onto: setMessages is a real
 * reducer over a local array and the pause slot is the real one, so a test
 * reads the cards the projection built.
 */
import { vi } from 'vitest';
import type { ChatMessage } from '@/types/chat';

import { createAnswerBoard } from '../answerBoard';
import { createPauseSlot } from '../pauseSlot';
import type { StreamRuntime } from '../../runtime';
import type { StreamProcessorRefs } from '../../types';

const ref = <T,>(current: T) => ({ current });

/** `ids` holds the interrupts still waiting for an answer; `show` hears each pause. */
export function buildLive(messages: ChatMessage[]) {
  let current = messages;
  const setMessages = ((updater: (prev: ChatMessage[]) => ChatMessage[]) => {
    current = updater(current);
  }) as StreamRuntime['setMessages'];
  const ids = ref(new Set<string>());
  const show = vi.fn();
  const rt = {
    setMessages,
    pause: createPauseSlot(show, createAnswerBoard({ pendingIds: ids, sessionEpoch: ref(0), setMessages })),
    currentRunIdRef: ref<string | null>('run-1'),
    renderedInterruptIdsRef: ref(new Set<string>()),
  } as unknown as StreamRuntime;
  const refs = { contentOrderCounterRef: ref(0) } as unknown as StreamProcessorRefs;
  return { rt, refs, ids, show, read: () => current };
}

export const bubble = (id: string): ChatMessage =>
  ({ id, role: 'assistant', content: '', contentSegments: [] }) as unknown as ChatMessage;
