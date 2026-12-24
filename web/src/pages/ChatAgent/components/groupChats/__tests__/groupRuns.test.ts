import { describe, expect, it } from 'vitest';
import type { ThreadPost } from '@/types/bots';
import { groupRows } from '../groupRuns';

const MIN = 60_000;
// Local times, so the day-change case does not depend on the machine's zone.
const at = (day: number, hour: number, minute: number, second = 0) => new Date(2026, 11, day, hour, minute, second).toISOString();

function member(id: string, userId: string, created: string): ThreadPost {
  return { post_id: id, thread_id: 't1', text: id, to_bot: null, created_at: created, author: { kind: 'member', user_id: userId, name: userId } };
}

function bot(id: string, ownerId: string, created: string, botId = 'b-ada'): ThreadPost {
  return {
    post_id: id, thread_id: 't1', text: id, to_bot: null, created_at: created,
    author: { kind: 'bot', user_id: ownerId, name: 'Ada', bot_id: botId, bot_name: 'Ada', bot_handle: 'ada', owner_name: ownerId },
  };
}

describe('groupRows', () => {
  it('runs one sender\'s messages within five minutes together under the first', () => {
    const rows = groupRows([
      member('a', 'alan', at(15, 10, 0)),
      member('b', 'alan', at(15, 10, 2)),
      member('c', 'alan', at(15, 10, 4, 59)),
    ]);
    expect(rows.map((r) => r.continues)).toEqual([false, true, true]);
    expect(rows.map((r) => r.dividerAt !== null)).toEqual([true, false, false]);
    expect(rows[0].dividerAt).toBe(Date.parse(at(15, 10, 0)));
  });

  it('puts a time on a message after a pause of five minutes or more, and ends the run', () => {
    const first = at(15, 10, 0);
    const rows = groupRows([member('a', 'alan', first), member('b', 'alan', new Date(Date.parse(first) + 5 * MIN).toISOString())]);
    expect(rows[1].dividerAt).toBe(Date.parse(first) + 5 * MIN);
    expect(rows[1].continues).toBe(false);
  });

  it('puts a time on the first message of a new local day, however short the pause', () => {
    const rows = groupRows([member('a', 'alan', at(15, 23, 59)), member('b', 'alan', at(16, 0, 1))]);
    expect(rows[1].dividerAt).toBe(Date.parse(at(16, 0, 1)));
    expect(rows[1].continues).toBe(false);
  });

  it('ends the run when another person writes', () => {
    const rows = groupRows([member('a', 'alan', at(15, 10, 0)), member('b', 'bo', at(15, 10, 1)), member('c', 'bo', at(15, 10, 2))]);
    expect(rows.map((r) => r.continues)).toEqual([false, false, true]);
    expect(rows.map((r) => r.dividerAt)).toEqual([Date.parse(at(15, 10, 0)), null, null]);
  });

  it('treats a bot and its owner as different senders', () => {
    const rows = groupRows([
      member('a', 'alan', at(15, 10, 0)),
      bot('b', 'alan', at(15, 10, 1)),
      bot('c', 'alan', at(15, 10, 2)),
      member('d', 'alan', at(15, 10, 3)),
    ]);
    expect(rows.map((r) => r.continues)).toEqual([false, false, true, false]);
  });

  it('treats two bots as different senders', () => {
    const rows = groupRows([bot('a', 'alan', at(15, 10, 0), 'b-ada'), bot('b', 'alan', at(15, 10, 1), 'b-kai')]);
    expect(rows[1].continues).toBe(false);
  });

  it('never continues a message about a place in a file, and lets the one after it continue', () => {
    const about = (id: string, created: string): ThreadPost => ({
      ...member(id, 'alan', created),
      spot: { root_post_id: id, file: null, file_on: null, label: null, quote: 'q', anchor: null },
    });
    const rows = groupRows([
      member('a', 'alan', at(15, 10, 0)),
      about('b', at(15, 10, 1)),
      member('c', 'alan', at(15, 10, 2)),
      about('d', at(15, 10, 3)),
    ]);
    expect(rows.map((r) => r.continues)).toEqual([false, false, true, false]);
  });

  it('gives no rows for no posts', () => {
    expect(groupRows([])).toEqual([]);
  });
});
