// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { queuedFromSend, syncQueuedTurns, type QueuedTurn } from '../queuedTurns';

const held = (request_key: string, extra = {}) => ({ content: request_key, request_key, next_turn: true, ...extra });
const sent = (key: string, heldAt: number | null): QueuedTurn =>
  ({ ...queuedFromSend(key, { message: key, additionalContext: null, attachmentMeta: null, modelOptions: {} }), heldAt });
const keys = (rows: QueuedTurn[]) => rows.map((q) => q.requestKey);

describe('syncQueuedTurns', () => {
  it('takes the server order, and leaves a steer of the running turn out', () => {
    const rows = syncQueuedTurns([sent('b', 5), sent('a', 5)], [held('a'), held('s', { next_turn: undefined }), held('b')], 10);
    expect(keys(rows)).toEqual(['a', 'b']);
  });

  it('keeps what this tab sent with the row, for its files to come back', () => {
    const [row] = syncQueuedTurns([sent('a', 5)], [held('a')], 10);
    expect(row.sent?.message).toBe('a');
  });

  it('drops one the server lists no more, but not one sent after it was asked', () => {
    expect(keys(syncQueuedTurns([sent('ran', 5), sent('late', 15), sent('out', null)], [], 10))).toEqual(['late', 'out']);
  });
});
