// @vitest-environment node
/**
 * The live stream and a replay both place a widget at its event's id, which
 * sorts it among the reply's text and calls, and count only when it has none.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { SSEEvent } from '../../types';

const api = vi.hoisted(() => ({ replayThreadHistory: vi.fn() }));
vi.mock('../../../utils/api', () => ({ replayThreadHistory: api.replayThreadHistory }));

import { loadConversationHistory } from '../../history/replayHistory';
import { buildRuntime, makeDeps, replayOf } from '../../history/__tests__/replayHarness';
import { buildStream } from './streamHarness';

const widget = (eventId?: number) => ({
  thread_id: 'thread-1', agent: 'model:abc', turn_index: 0,
  artifact_type: 'html_widget', artifact_id: 'w1', payload: { html: '<p>x</p>', title: 'X' },
  ...(eventId != null && { _eventId: eventId }),
});
const text = (eventId: number) => ({
  thread_id: 'thread-1', role: 'assistant', id: 'lc_run--x', agent: 'model:abc', turn_index: 0,
  content_type: 'text', content: 'Done.', _eventId: eventId,
});

type Reply = { contentSegments: { type: string; order: number }[] };

const placed = (reply: Reply) => reply.contentSegments.filter((s) => s.type === 'html_widget').map((s) => s.order);

async function live(eventId?: number) {
  const { process, bubble } = buildStream();
  process({ event: 'message_chunk', ...text(2) } as unknown as SSEEvent);
  process({ event: 'artifact', ...widget(eventId) } as unknown as SSEEvent);
  return bubble() as unknown as Reply;
}

async function replayed(eventId?: number) {
  const { rt, read } = buildRuntime();
  api.replayThreadHistory.mockImplementation(replayOf([
    { event: 'user_message', data: { thread_id: 'thread-1', turn_index: 0, content: 'Hi' } },
    { event: 'message_chunk', data: text(2) },
    { event: 'artifact', data: widget(eventId) },
  ]));
  await loadConversationHistory(rt, makeDeps());
  return read().find((m) => m.id === 'history-assistant-0') as unknown as Reply;
}

beforeEach(() => vi.clearAllMocks());

describe.each([['the live stream', live], ['a replay', replayed]])('a widget in %s', (_transport, reply) => {
  it('is placed at its event id, or next in count without one', async () => {
    expect(placed(await reply(42))).toEqual([42]);
    expect(placed(await reply())).toEqual([1]);
  });
});
