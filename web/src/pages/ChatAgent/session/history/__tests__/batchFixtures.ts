import type { AssistantMessage, ChatMessage } from '@/types/chat';

/**
 * One interrupt that stopped two orders: it raises the cards `int-1#0` and
 * `int-1#1`, and one resume must answer both.
 */
const ARGS = { acc_id: '12345678', code: 'US.AAPL', side: 'BUY', qty: '1' };

const ACTION_REQUESTS = [
  { name: 'mcp__moomoo__trading_order_place', args: ARGS },
  { name: 'mcp__moomoo__trading_order_place', args: { ...ARGS, code: 'US.MSFT' } },
];

export const OPENING_TURN = {
  event: 'user_message',
  data: { thread_id: 'thread-1', turn_index: 0, content: 'Place both orders' },
};

/** The interrupt on its own turn, which is how a settled turn replays it. */
export const PLACED_INTERRUPT = {
  event: 'interrupt',
  data: {
    thread_id: 'thread-1',
    turn_index: 0,
    interrupt_id: 'int-1',
    action_requests: ACTION_REQUESTS,
  },
};

/** The tip copy: appended once at the end of a checkpoint replay, unplaced. */
export const TAIL_INTERRUPT = {
  event: 'interrupt',
  data: { thread_id: 'thread-1', interrupt_id: 'int-1', action_requests: ACTION_REQUESTS },
};

/** Every approval card on the transcript, by its card id. */
export function allCards(messages: ChatMessage[]) {
  return Object.fromEntries(
    (messages.filter((m) => m.role === 'assistant') as unknown as AssistantMessage[])
      .flatMap((b) => Object.entries(b.toolApprovals || {})),
  ) as Record<string, { status?: string; reason?: string | null }>;
}
