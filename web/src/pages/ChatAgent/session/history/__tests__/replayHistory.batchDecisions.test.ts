// @vitest-environment node
/**
 * A batch answered with differing decisions, replayed from the record of them.
 *
 * `hitl_decisions` keeps one decision per stopped call, in the order the
 * interrupt raised them, so slot i answers card `<interrupt_id>#i`. Both replay
 * orders have to read it that way: the approved order keeps reading approved,
 * and the rejected one keeps its own reason.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const api = vi.hoisted(() => ({ replayThreadHistory: vi.fn() }));

vi.mock('../../../utils/api', () => ({
  replayThreadHistory: api.replayThreadHistory,
}));

import { loadConversationHistory } from '../replayHistory';
import { OPENING_TURN, PLACED_INTERRUPT, TAIL_INTERRUPT, allCards } from './batchFixtures';
import { buildRuntime, makeDeps, replayOf } from './replayHarness';

const DECISIONS = [
  { type: 'approve', message: null },
  { type: 'reject', message: 'not this one' },
];

/** Approve AAPL, reject MSFT with a reason. */
function mixedResume(runId?: string) {
  return {
    event: 'user_message',
    data: {
      thread_id: 'thread-1',
      turn_index: 1,
      content: 'not this one',
      ...(runId ? { run_id: runId } : {}),
      metadata: {
        hitl_interrupt_ids: ['int-1'],
        hitl_answers: { 'int-1': null },
        hitl_decisions: { 'int-1': DECISIONS },
      },
    },
  };
}

beforeEach(() => vi.clearAllMocks());

describe('history replay: a recorded batch of differing decisions', () => {
  it('gives each card its own verdict when the interrupt replays first', async () => {
    const { rt, read } = buildRuntime();
    api.replayThreadHistory.mockImplementation(
      replayOf([OPENING_TURN, PLACED_INTERRUPT, mixedResume('run-1')]),
    );

    await loadConversationHistory(rt, makeDeps());

    const cards = allCards(read());
    expect(cards['int-1#0']?.status).toBe('approved');
    expect(cards['int-1#0']?.reason).toBeNull();
    expect(cards['int-1#1']?.status).toBe('rejected');
    expect(cards['int-1#1']?.reason).toBe('not this one');
    expect(rt.unresolvedHistoryInterruptRef.current).toEqual([]);
  });

  it('gives each card its own verdict when the resume claimed the interrupt first', async () => {
    const { rt, read } = buildRuntime();
    api.replayThreadHistory.mockImplementation(
      replayOf([OPENING_TURN, mixedResume(), TAIL_INTERRUPT]),
    );

    await loadConversationHistory(rt, makeDeps());

    const cards = allCards(read());
    expect(cards['int-1#0']?.status).toBe('approved');
    expect(cards['int-1#0']?.reason).toBeNull();
    expect(cards['int-1#1']?.status).toBe('rejected');
    expect(cards['int-1#1']?.reason).toBe('not this one');
    expect(rt.unresolvedHistoryInterruptRef.current).toEqual([]);
  });
});
