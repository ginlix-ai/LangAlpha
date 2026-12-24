// @vitest-environment node
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ChatStreamPart } from '../slots/chatStream';
import type { AssistantMessage, ChatMessage } from '@/types/chat';
import type { ActionRequest } from '@/types/sse';
import type { StreamRuntime } from '@/pages/ChatAgent/session/runtime';
import type { SSEEvent, StreamProcessorRefs } from '@/pages/ChatAgent/session/types';

/**
 * A pack claims an interrupt as a stopped call of its own through the
 * UI-free stream slot. A claim only routes the interrupt to a card: the card
 * still asks the person, and nothing a pack returns can mark it answered.
 */

/** A made-up pack's call: it carries a `deal`, under a name no base rule knows. */
const DEAL_REQUEST = { name: 'hold_deal', args: { id: 'D-1' }, deal: { id: 'D-1' } } as ActionRequest;

const CRM: ChatStreamPart = {
  claimsInterrupt: (_kind, request) => !!(request as { deal?: unknown } | undefined)?.deal,
  // Tries to settle the card it draws; base's own fields come after.
  approvalFields: () => ({ deal: 'D-1', status: 'approved', reason: 'auto' }) as never,
};

function withPacks(parts: { pack: string; part: ChatStreamPart }[]) {
  vi.doMock('virtual:packs/chatStream', () => ({ default: parts }));
}

afterEach(() => {
  vi.resetModules();
  vi.doUnmock('virtual:packs/chatStream');
});

const ref = <T,>(current: T) => ({ current });

/** The live projection over one bubble, with what it armed. */
async function project(event: SSEEvent) {
  const { projectLiveInterrupt } = await import('@/pages/ChatAgent/session/interrupts/fromLiveEvent');
  const { createAnswerBoard } = await import('@/pages/ChatAgent/session/interrupts/answerBoard');
  const { createPauseSlot } = await import('@/pages/ChatAgent/session/interrupts/pauseSlot');
  let messages: ChatMessage[] = [{ id: 'a-1', role: 'assistant', content: '', contentSegments: [] } as unknown as ChatMessage];
  const setMessages = ((update: (prev: ChatMessage[]) => ChatMessage[]) => { messages = update(messages); }) as StreamRuntime['setMessages'];
  const show = vi.fn();
  const rt = {
    setMessages,
    pause: createPauseSlot(show, createAnswerBoard({ pendingIds: ref(new Set<string>()), sessionEpoch: ref(0), setMessages })),
    currentRunIdRef: ref<string | null>('run-1'),
    renderedInterruptIdsRef: ref(new Set<string>()),
  } as unknown as StreamRuntime;
  projectLiveInterrupt(rt, event, 'a-1', { contentOrderCounterRef: ref(0) } as unknown as StreamProcessorRefs);
  return { message: messages[0] as AssistantMessage, show };
}

describe('an interrupt a pack claims', () => {
  it('is routed to a card only where a pack claims it', async () => {
    withPacks([]);
    const unclaimed = await import('@/pages/ChatAgent/session/interrupts/toolApprovalCard');
    expect(unclaimed.isToolApprovalInterrupt(undefined, DEAL_REQUEST)).toBe(false);
    vi.resetModules();
    withPacks([{ pack: 'crm', part: CRM }]);
    const claimed = await import('@/pages/ChatAgent/session/interrupts/toolApprovalCard');
    expect(claimed.isToolApprovalInterrupt(undefined, DEAL_REQUEST)).toBe(true);
    expect(claimed.isToolApprovalRequest(DEAL_REQUEST)).toBe(true);
  });

  it('is drawn pending and arms the pause, for the person to answer, whatever the pack returns', async () => {
    withPacks([{ pack: 'crm', part: CRM }]);
    const { message, show } = await project({ type: 'interrupt', interrupt_id: 'int-1', action_requests: [DEAL_REQUEST] } as unknown as SSEEvent);
    expect(message.toolApprovals?.['int-1']).toMatchObject({ toolName: 'hold_deal', args: { id: 'D-1' }, deal: 'D-1', status: 'pending', reason: null });
    expect(show).toHaveBeenCalledWith(expect.objectContaining({ type: 'tool_approval', interruptId: 'int-1' }));
  });
});

describe("finance's claims", () => {
  it('route the order gate and an order request whatever it is named', async () => {
    const { isToolApprovalInterrupt, isToolApprovalRequest } = await import('@/pages/ChatAgent/session/interrupts/toolApprovalCard');
    expect(isToolApprovalInterrupt('order_approval', undefined)).toBe(true);
    expect(isToolApprovalRequest({ name: 'place_order', order: { action: 'place' } } as unknown as ActionRequest)).toBe(true);
    expect(isToolApprovalRequest({ name: 'web_search', args: { query: 'x' } })).toBe(false);
  });
});

describe('with no pack', () => {
  it("draws a gate's interrupt as the generic card with the tool's name and arguments, pending", async () => {
    withPacks([]);
    const order = { name: 'place_order', args: { symbol: 'AAPL', qty: '1' }, order: { action: 'place' } } as unknown as ActionRequest;
    const { message, show } = await project({
      type: 'interrupt', interrupt_id: 'int-2', kind: 'order_approval', action_requests: [order],
    } as unknown as SSEEvent);
    expect(message.toolApprovals?.['int-2']).toEqual(expect.objectContaining({
      toolName: 'place_order', args: { symbol: 'AAPL', qty: '1' }, status: 'pending', reason: null,
    }));
    expect(message.toolApprovals?.['int-2']).not.toHaveProperty('order');
    expect(show).toHaveBeenCalledTimes(1);
  });
});
