import { beforeEach, describe, expect, it } from 'vitest';
import { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { botsAtWork, isOpenCall, noteCall, type OpenCalls } from '@/lib/threadPostCalls';
import type { ThreadPost, ThreadPostCall } from '@/types/bots';

const bea = { bot_id: 'b-bea', name: 'Bea', handle: 'bea', owner: { user_id: 'alan', name: 'Alan' } };
const call = (id: string, over: Partial<ThreadPostCall> = {}): ThreadPostCall => ({
  post_id: id, answered_in: null, bot: bea, state: 'working', since: '2026-12-17T09:00:00Z', ...over,
});
const member = (id: string, over: Partial<ThreadPost> = {}): ThreadPost => ({
  post_id: id, thread_id: 't1', text: 'x', to_bots: [bea], created_at: '2026-12-17T09:00:00Z',
  author: { kind: 'member', user_id: 'alan', name: 'Alan' }, ...over,
});
const answer = (over: Partial<ThreadPost> = {}) =>
  member('a1', { to_bots: [], author: { kind: 'bot', user_id: 'alan', name: 'Alan', bot_id: 'b-bea' }, ...over });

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
    noteCall(qc, 't1', member('p2', { to_bots: [] }));
    expect(held()?.calls.map((c) => [c.post_id, c.answered_in])).toEqual([['p1', null], ['c1', 'p0']]);
  });

  it('opens a call for each bot a message calls, each once', () => {
    hold(call('p1'));
    const kit = { ...bea, bot_id: 'b-kit', name: 'Kit', handle: 'kit' };
    noteCall(qc, 't1', member('p1', { to_bots: [bea, kit] }));
    noteCall(qc, 't1', member('p1', { to_bots: [bea, kit] }));
    expect(held()?.calls.map((c) => [c.post_id, c.bot.bot_id])).toEqual([['p1', 'b-bea'], ['p1', 'b-kit']]);
    // Each bot answers on its own: Bea's answer leaves Kit at work.
    noteCall(qc, 't1', answer());
    expect(held()?.calls.map((c) => [c.post_id, c.bot.bot_id])).toEqual([['p1', 'b-kit']]);
  });

  it("closes the bot's calls where it answered, and asks the server once more", () => {
    hold(call('p1'), call('c1', { answered_in: 'p0' }), call('p2', { bot: { ...bea, bot_id: 'b-kit' } }));
    noteCall(qc, 't1', answer());
    expect(held()?.calls.map((c) => c.post_id)).toEqual(['c1', 'p2']);
    expect(held()?.askAgain).toBe(true);
  });

  it("keeps a refused call when its bot answers there for someone else: it is the caller's note", () => {
    const refused = call('p0', { state: 'refused', refusal: { type: 'insufficient_credits', message: 'Out of credits.' } });
    hold(refused, call('p1'));
    noteCall(qc, 't1', answer());
    expect(held()?.calls).toEqual([refused]);
  });

  it('opens a new call beside a refused one, so the list is read again', () => {
    hold(call('p0', { state: 'refused' }));
    noteCall(qc, 't1', member('p1'));
    expect(held()?.calls.map((c) => [c.post_id, c.state])).toEqual([['p0', 'refused'], ['p1', 'working']]);
    expect(held()?.calls.filter(isOpenCall).map((c) => c.post_id)).toEqual(['p1']);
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

  it('shows every bot one message called at work, each its own', () => {
    const kit = { ...bea, bot_id: 'b-kit', name: 'Kit', handle: 'kit' };
    expect(botsAtWork([call('p1'), call('p1', { bot: kit })]).map((c) => [c.post_id, c.bot.bot_id]))
      .toEqual([['p1', 'b-bea'], ['p1', 'b-kit']]);
  });
});
