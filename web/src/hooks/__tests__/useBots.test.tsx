/**
 * The bots list carries each bot's conversation row; its read keeps those
 * rows as a thread list under the threads prefix, where every thread patch
 * reaches them as it reaches any list.
 */
import { describe, expect, it, vi } from 'vitest';
import { act, renderHook, waitFor } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { cachedThreadRow, patchThreadTuning } from '@/lib/threadListCache';
import type { Thread } from '@/types/api';
import { botsClient, makeBot } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';
import { queryKeys } from '@/lib/queryKeys';
import { botsQuery, useBotConversation, useBots, useCreateBot, useUpdateBot } from '../useBots';

vi.mock('@/api/bots', () => ({ listBots: vi.fn(), createBot: vi.fn(), updateBot: vi.fn() }));
import { createBot, listBots, updateBot } from '@/api/bots';

/** A promise and the call that settles it. */
function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => { resolve = r; });
  return { promise, resolve };
}

describe("the bots' conversations", () => {
  it('are read with the list, and take a thread patch', async () => {
    const conversation = { thread_id: 't-bot', workspace_id: 'ws-home', title: 'Scout', handle: 'scout-1', llm_model: null } as Thread;
    vi.mocked(listBots).mockResolvedValue([
      makeBot({ conversation }),
      makeBot({ bot_id: 'b2', name: 'Pip', thread_id: null, conversation: null }),
    ]);
    const client = botsClient();
    const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
    const { result } = renderHook(() => {
      useBots();
      return useBotConversation('t-bot');
    }, { wrapper });

    await waitFor(() => expect(result.current?.handle).toBe('scout-1'));
    expect(cachedThreadRow(client, (r) => r.handle === 'scout-1')?.thread_id).toBe('t-bot');
    act(() => patchThreadTuning(client, { thread_id: 't-bot', llm_model: 'deepseek-flash', reasoning_effort: 'low', fast_mode: null }));
    await waitFor(() => expect(result.current).toMatchObject({ llm_model: 'deepseek-flash', reasoning_effort: 'low' }));
  });
});

describe('a read or save the cache dropped while it was out', () => {
  const rowA = { thread_id: 't-a', workspace_id: 'ws-a', title: 'A chat', handle: 'scout-a-1111' } as Thread;
  const rowB = { thread_id: 't-b', workspace_id: 'ws-b', title: 'B chat', handle: 'pip-b-2222' } as Thread;

  it("leaves the last account's conversation rows out of the next one's cache", async () => {
    const answer = deferred<ReturnType<typeof makeBot>[]>();
    vi.mocked(listBots).mockReturnValue(answer.promise);
    const client = botsClient();
    const reading = client.fetchQuery(botsQuery).catch(() => undefined);
    // The request is told when it is dropped.
    expect(vi.mocked(listBots).mock.calls[0][0]).toBeInstanceOf(AbortSignal);
    client.clear();
    answer.resolve([makeBot({ conversation: rowA })]);
    await reading;
    expect(client.getQueryData(queryKeys.threads.botConversations())).toBeUndefined();
    expect(cachedThreadRow(client, (r) => r.handle === 'scout-a-1111')).toBeUndefined();
  });

  it('writes nothing of a bot created before the switch', async () => {
    const answer = deferred<ReturnType<typeof makeBot>>();
    vi.mocked(createBot).mockReturnValue(answer.promise);
    const client = botsClient({ bots: [] });
    const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
    const { result } = renderHook(() => useCreateBot(), { wrapper });
    act(() => { result.current.mutate({ name: 'Scout', handle: 'scout' }); });
    await waitFor(() => expect(createBot).toHaveBeenCalled());
    // The next account's list and rows, read before the old save answers.
    client.clear();
    const botB = makeBot({ bot_id: 'b-b', conversation: rowB });
    client.setQueryData(queryKeys.bots.list(), [botB]);
    client.setQueryData(queryKeys.threads.botConversations(), { threads: [rowB] });
    await act(async () => { answer.resolve(makeBot({ bot_id: 'b-a', conversation: rowA })); await answer.promise; });
    await waitFor(() => expect(createBot).toHaveBeenCalledTimes(1));
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });
    expect(client.getQueryData(queryKeys.bots.list())).toEqual([botB]);
    expect(client.getQueryData(queryKeys.threads.botConversations())).toEqual({ threads: [rowB] });
  });

  it('writes nothing of a bot created before the switch while no list was read', async () => {
    const answer = deferred<ReturnType<typeof makeBot>>();
    vi.mocked(createBot).mockReturnValue(answer.promise);
    const client = botsClient();
    client.setQueryData(queryKeys.user.me(), { user_id: 'u-a' });
    const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
    const { result } = renderHook(() => useCreateBot(), { wrapper });
    act(() => { result.current.mutate({ name: 'Scout', handle: 'scout' }); });
    await waitFor(() => expect(createBot).toHaveBeenCalled());
    // The next account, with no bots list read yet either.
    client.clear();
    client.setQueryData(queryKeys.user.me(), { user_id: 'u-b' });
    client.setQueryData(queryKeys.threads.botConversations(), { threads: [rowB] });
    await act(async () => { answer.resolve(makeBot({ bot_id: 'b-a', conversation: rowA })); await answer.promise; });
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });
    expect(client.getQueryData(queryKeys.threads.botConversations())).toEqual({ threads: [rowB] });
  });

  it("writes a created bot's row when the account stayed", async () => {
    vi.mocked(createBot).mockResolvedValue(makeBot({ bot_id: 'b-a', conversation: rowA }));
    const client = botsClient();
    client.setQueryData(queryKeys.user.me(), { user_id: 'u-a' });
    client.setQueryData(queryKeys.threads.botConversations(), { threads: [] });
    const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
    const { result } = renderHook(() => useCreateBot(), { wrapper });
    await act(async () => { await result.current.mutateAsync({ name: 'Scout', handle: 'scout' }); });
    expect(client.getQueryData(queryKeys.threads.botConversations())).toEqual({ threads: [rowA] });
  });

  it('writes nothing of a bot saved before the switch', async () => {
    const answer = deferred<ReturnType<typeof makeBot>>();
    vi.mocked(updateBot).mockReturnValue(answer.promise);
    const client = botsClient({ bots: [makeBot({ bot_id: 'b-a' })] });
    client.setQueryData(queryKeys.threads.botConversations(), { threads: [] });
    const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
    const { result } = renderHook(() => useUpdateBot('b-a'), { wrapper });
    act(() => { result.current.mutate({ name: 'Scout 2' }); });
    await waitFor(() => expect(updateBot).toHaveBeenCalled());
    client.clear();
    const botB = makeBot({ bot_id: 'b-b', conversation: rowB });
    client.setQueryData(queryKeys.bots.list(), [botB]);
    client.setQueryData(queryKeys.threads.botConversations(), { threads: [rowB] });
    await act(async () => { answer.resolve(makeBot({ bot_id: 'b-a', name: 'Scout 2', conversation: rowA })); await answer.promise; });
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });
    expect(client.getQueryData(queryKeys.threads.botConversations())).toEqual({ threads: [rowB] });
  });
});
