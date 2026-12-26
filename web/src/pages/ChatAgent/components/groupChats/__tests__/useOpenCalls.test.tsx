import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { callKey } from '@/lib/threadPostCalls';
import type { ThreadPostCall } from '@/types/bots';
import { useOpenCalls } from '../useOpenCalls';

const listOpenCalls = vi.fn();
vi.mock('@/api/threadPosts', () => ({
  listOpenCalls: (...args: unknown[]) => listOpenCalls(...args),
}));

const sage = { bot_id: 'b-sage', name: 'Sage', handle: 'sage', owner: { user_id: 'h-acme', name: 'Acme', kind: 'workspace' as const, home_workspace: { workspace_id: 'ws-acme', name: 'Acme' } } };
const bea = { bot_id: 'b-bea', name: 'Bea', handle: 'bea', owner: { user_id: 'alan', name: 'Alan' } };
const working: ThreadPostCall = { post_id: 'p1', answered_in: null, bot: bea, state: 'working', since: '2026-12-17T09:00:00Z' };
const refused: ThreadPostCall = {
  post_id: 'p2', answered_in: null, bot: sage, state: 'refused', since: '2026-12-17T09:01:00Z',
  refusal: { type: 'insufficient_credits', message: 'You are out of credits.' },
};

let qc: QueryClient;
const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>;

beforeEach(() => {
  vi.useFakeTimers();
  qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  listOpenCalls.mockReset();
});
afterEach(() => {
  qc.clear();
  vi.useRealTimers();
});

/** The hook after its first read and `ms` more of polling. */
async function after(ms: number) {
  const hook = renderHook(() => useOpenCalls('t1', null), { wrapper });
  await act(async () => { await vi.advanceTimersByTimeAsync(0); });
  await act(async () => { await vi.advanceTimersByTimeAsync(ms); });
  // The last read's answer, which the cache tells a moment after.
  await act(async () => { await vi.advanceTimersByTimeAsync(50); });
  return hook;
}

describe('useOpenCalls: a refused call', () => {
  it('is over: not at work, not open, and kept by its key with its reason', async () => {
    listOpenCalls.mockResolvedValue([working, refused]);
    const { result } = await after(0);
    expect(result.current.here.map((c) => c.bot.bot_id)).toEqual(['b-bea']);
    expect([...result.current.open!]).toEqual([callKey('p1', 'b-bea')]);
    expect(result.current.refused.get(callKey('p2', 'b-sage'))?.refusal?.message).toBe('You are out of credits.');
  });

  it('stops the reads once no call is left open, a refused one left listed', async () => {
    listOpenCalls.mockResolvedValueOnce([working]).mockResolvedValue([refused]);
    const { result } = await after(4000);
    expect(listOpenCalls).toHaveBeenCalledTimes(2);
    expect(result.current.here).toEqual([]);
    expect(result.current.refused.size).toBe(1);
    await act(async () => { await vi.advanceTimersByTimeAsync(20_000); });
    expect(listOpenCalls).toHaveBeenCalledTimes(2);
  });

  it('keeps reading while a call is still open beside a refused one', async () => {
    listOpenCalls.mockResolvedValue([working, refused]);
    await after(8000);
    expect(listOpenCalls).toHaveBeenCalledTimes(3);
  });
});
