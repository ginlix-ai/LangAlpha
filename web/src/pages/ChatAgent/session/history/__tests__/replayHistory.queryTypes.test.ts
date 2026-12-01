// @vitest-environment node
/**
 * Which row a replayed turn opens with, by its query type. A type this build
 * does not know (a pack's, from code no longer installed, or a newer
 * server's) is drawn as a notice with its text, never as the user's message.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const api = vi.hoisted(() => ({ replayThreadHistory: vi.fn() }));

vi.mock('../../../utils/api', () => ({
  replayThreadHistory: api.replayThreadHistory,
}));

import { loadConversationHistory } from '../replayHistory';
import { buildRuntime, makeDeps, replayOf } from './replayHarness';
import { historyQueryKind, noticeText } from '../queryTypes';

type Row = Record<string, unknown>;

const TASK_REPORT = { kind: 'task', task_id: 't-1', display_id: 'k_ab12', failed: false };

async function openerOf(queryType: string | undefined, content: string, metadata: Row = {}): Promise<Row[]> {
  const { rt, read } = buildRuntime();
  api.replayThreadHistory.mockImplementation(replayOf([
    {
      event: 'user_message',
      data: {
        thread_id: 'thread-1', turn_index: 0, content, metadata,
        ...(queryType === undefined ? {} : { query_type: queryType }),
      },
    },
    {
      event: 'message_chunk',
      data: { thread_id: 'thread-1', turn_index: 0, role: 'assistant', agent: 'main', content_type: 'text', content: 'Done.' },
    },
  ]));
  await loadConversationHistory(rt, makeDeps());
  return (read() as unknown as Row[]).filter((m) => m.role !== 'assistant');
}

/** What the opener row is, in a word: the user's bubble, a report row, a
 *  wake row, a plain notice, or nothing. */
function shapeOf(rows: Row[]): string {
  if (rows.length === 0) return 'none';
  const [row] = rows;
  if (row.role === 'user') return row.provenance ? 'report' : 'user';
  if (row.role === 'notification') return row.wakeup ? 'wake' : 'notice';
  return String(row.role);
}

beforeEach(() => vi.clearAllMocks());

describe('history replay: query types', () => {
  it('classifies every known type as before, and an unknown one as a notice', () => {
    expect({
      none: historyQueryKind(undefined),
      null: historyQueryKind(null),
      empty: historyQueryKind(''),
      initial: historyQueryKind('initial'),
      follow_up: historyQueryKind('follow_up'),
      resume_feedback: historyQueryKind('resume_feedback'),
      regenerate: historyQueryKind('regenerate'),
      steering: historyQueryKind('steering'),
      system: historyQueryKind('system'),
      market_target: historyQueryKind('market_target'),
      wakeup: historyQueryKind('wakeup'),
      unknown: historyQueryKind('earnings_digest'),
      nonString: historyQueryKind(7),
    }).toEqual({
      none: 'user',
      null: 'user',
      empty: 'user',
      initial: 'user',
      follow_up: 'user',
      resume_feedback: 'user',
      regenerate: 'user',
      steering: 'user',
      system: 'report',
      market_target: 'wake',
      wakeup: 'wake',
      unknown: 'notice',
      nonString: 'notice',
    });
  });

  it('draws each type the row it drew before, and an unknown one as a notice', async () => {
    const cases: Array<[string | undefined, Row, string]> = [
      [undefined, {}, 'user'],
      ['initial', {}, 'user'],
      ['follow_up', {}, 'user'],
      ['resume_feedback', {}, 'user'],
      ['regenerate', {}, 'user'],
      ['steering', {}, 'user'],
      ['system', { report_source: TASK_REPORT }, 'report'],
      ['system', {}, 'none'],
      ['market_target', {}, 'wake'],
      ['wakeup', {}, 'wake'],
      ['earnings_digest', {}, 'notice'],
    ];
    const drawn: Array<[string | undefined, string]> = [];
    for (const [type, metadata] of cases) {
      drawn.push([type, shapeOf(await openerOf(type, 'Look at the quarter', metadata))]);
    }
    expect(drawn).toEqual(cases.map(([type, , shape]) => [type, shape]));
  });

  it('shows an unknown type text as a neutral notice in the turn, not a user bubble', async () => {
    const rows = await openerOf('earnings_digest', 'Three holdings report this week.');
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      id: 'history-notice-0',
      role: 'notification',
      variant: 'info',
      content: 'Three holdings report this week.',
      isHistory: true,
    });
    expect(rows[0].detail).toBeUndefined();
  });

  it('draws no row for an unknown type with no text', async () => {
    expect(await openerOf('earnings_digest', '   ')).toEqual([]);
  });

  it('keeps a long notice to one line and the whole text behind the expander', () => {
    const long = `${'word '.repeat(40)}\nsecond line`;
    const { content, detail } = noticeText(long);
    expect(content.length).toBeLessThanOrEqual(120);
    expect(content.endsWith('…')).toBe(true);
    expect(detail).toBe(long);
  });
});
