// @vitest-environment node
/**
 * A Home turn's `turn_placement` frame is the one word on which computer it
 * runs on, kept as the turn's status for the composer's computer to read: the
 * stand-in's id, or null for Home's own. A frame that is not one changes
 * nothing.
 */
import { describe, expect, it, vi } from 'vitest';
import type { ChatMessage } from '@/types/chat';
import type { SSEEvent } from '../../types';
import { createStreamEventProcessor } from '../processStreamEvent';

type Processor = Parameters<typeof createStreamEventProcessor>;

function setup() {
  const setTurnStatus = vi.fn();
  let messages = [
    { id: 'u1', role: 'user', content: 'hi' },
    { id: 'a1', role: 'assistant', content: '', contentSegments: [] },
  ] as unknown as ChatMessage[];
  const setMessages = (updater: (prev: ChatMessage[]) => ChatMessage[]) => { messages = updater(messages); };
  const rt = {
    setMessages,
    queueMessages: setMessages,
    flushMessages: vi.fn(),
    updateSubagentCard: vi.fn(),
    setTurnStatus,
    lastEventIdRef: { current: null },
    currentRunIdRef: { current: null },
    latestRunIdRef: { current: null },
    latestRunEpochRef: { current: 0 },
    currentMessageRef: { current: 'a1' },
    threadId: 'thread-1',
    threadIdRef: { current: 'thread-1' },
    pendingAnalystBackfillRef: { current: new Map() },
  };
  const refs = {
    contentOrderCounterRef: { current: 0 },
    currentReasoningIdRef: { current: null },
    currentToolCallIdRef: { current: null },
    subagentStateRefs: {},
    steeringAtOrderRef: { current: null },
    isReconnect: false,
  };
  const process = createStreamEventProcessor(
    rt as unknown as Processor[0],
    { clearModelStatus: () => {}, refreshClaudeCode: vi.fn() } as unknown as Processor[1],
    'a1',
    refs as unknown as Processor[3],
    () => null,
  );
  return { process, setTurnStatus };
}

const frame = (home_fallback: unknown) =>
  ({ event: 'turn_placement', home_fallback, workspace_id: 'home' }) as unknown as SSEEvent;

const standIn = {
  computer_id: 'mac-1', computer_name: 'MacBook Pro',
  cloud_computer_id: 'cloud-1', cloud_name: 'Cloud computer',
  at: '2026-12-07T18:00:00Z', reason: 'unreachable',
};

describe('turn_placement', () => {
  it('keeps the stand-in a Home turn runs on as the turn status', () => {
    const { process, setTurnStatus } = setup();
    process(frame(standIn));
    expect(setTurnStatus).toHaveBeenLastCalledWith({ homeStandIn: 'cloud-1' });
  });

  it("says null for a turn on Home's own computer", () => {
    const { process, setTurnStatus } = setup();
    process(frame(null));
    expect(setTurnStatus).toHaveBeenLastCalledWith({ homeStandIn: null });
  });

  it('changes nothing for a frame that names no placement', () => {
    const { process, setTurnStatus } = setup();
    process(frame({ cloud_name: 'Cloud computer' }));
    expect(setTurnStatus).not.toHaveBeenCalled();
  });
});
