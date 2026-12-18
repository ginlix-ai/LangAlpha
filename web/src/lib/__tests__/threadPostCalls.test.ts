import { beforeEach, describe, expect, it } from 'vitest';
import { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { botsAtWork, noteCall, type OpenCalls } from '@/lib/threadPostCalls';
import type { ThreadPost, ThreadPostCall } from '@/types/bots';

const bea = { bot_id: 'b-bea', name: 'Bea', handle: 'bea', owner: { user_id: 'alan', name: 'Alan' } };
const call = (id: string, over: Partial<ThreadPostCall> = {}): ThreadPostCall => ({
  post_id: id, answered_in: null, bot: bea, state: 'working', since: '2026-12-17T09:00:00Z', ...over,
});
const member = (id: string, over: Partial<ThreadPost> = {}): ThreadPost => ({
  post_id: id, thread_id: 't1', text: 'x', to_bot: bea, created_at: '2026-12-17T09:00:00Z',
  author: { kind: 'member', user_id: 'alan', name: 'Alan' }, ...over,
});
const answer = (over: Partial<ThreadPost> = {}) =>
  member('a1', { to_bot: null, author: { kind: 'bot', user_id: 'alan', name: 'Alan', bot_id: 'b-bea' }, ...over });

let qc: QueryClient;
const held = () => qc.getQueryData<OpenCalls>(queryKeys.threadPosts.calls('t1'));
const hold = (...calls: ThreadPostCall[]) => qc.setQueryData<OpenCalls>(queryKeys.threadPosts.calls('t1'), { calls });
beforeEach(() => { qc = new QueryClient(); });

describe('noteCall', () => {
  it('opens a call as its message lands, once, where it is answered', () => {
    hold();
    noteCall(qc, 't1', member('p1'));
    noteCall(qc, 't1', member('p1'));
    noteCall(qc, 't1', member('c1', { parent_id: 'p0' }));
    noteCall(qc, 't1', member('p2', { to_bot: null }));
    expect(held()?.calls.map((c) => [c.post_id, c.answered_in])).toEqual([['p1', null], ['c1', 'p0']]);
  });

  it("closes the bot's calls where it answered, and asks the server once more", () => {
    hold(call('p1'), call('c1', { answered_in: 'p0' }), call('p2', { bot: { ...bea, bot_id: 'b-kit' } }));
    noteCall(qc, 't1', answer());
    expect(held()?.calls.map((c) => c.post_id)).toEqual(['c1', 'p2']);
    expect(held()?.askAgain).toBe(true);
  });

  it('invents no list for a chat nobody has read', () => {
    noteCall(qc, 't1', member('p1'));
    expect(held()).toBeUndefined();
  });
});

describe('botsAtWork', () => {
  it('shows a bot once, since its first call, waiting where any of them is', () => {
    expect(botsAtWork([call('p1'), call('p2', { state: 'waiting', since: '2026-12-17T09:05:00Z' })]))
      .toEqual([call('p1', { state: 'waiting' })]);
  });
});
