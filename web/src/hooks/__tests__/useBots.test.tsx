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
import type { Bot } from '@/types/bots';
import { botsClient, makeBot } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';
import { queryKeys } from '@/lib/queryKeys';
import {
  botsQuery, useBotConversation, useBotOptions, useBots, useCreateBot, useOwnBots, useUpdateBot, useUploadBotPhoto,
} from '../useBots';

vi.mock('@/api/bots', () => ({
  listBots: vi.fn(), createBot: vi.fn(), updateBot: vi.fn(), getBotOptions: vi.fn(), uploadBotPhoto: vi.fn(),
}));
import { createBot, getBotOptions, listBots, updateBot, uploadBotPhoto } from '@/api/bots';

/** A promise and the call that settles it. */
function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => { resolve = r; });
  return { promise, resolve };
}

describe("the person's own bots", () => {
  const shared: Bot['shared'] = { workspace_id: 'ws', workspace_name: null, may_edit: false };
  it.each([[true, ['b1']], [false, []]])('are listed only with the feature on (%s), without a shared one', (on, ids) => {
    const client = botsClient({ on, bots: [makeBot({ bot_id: 'b1' }), makeBot({ bot_id: 'b2', shared })] });
    const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
    const { result } = renderHook(() => useOwnBots(), { wrapper });
    expect(result.current.map((bot) => bot.bot_id)).toEqual(ids);
  });
});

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

  it('puts a created bot first, as the list comes latest active first', async () => {
    vi.mocked(createBot).mockResolvedValue(makeBot({ bot_id: 'b-new', conversation: rowA }));
    const client = botsClient({ bots: [makeBot({ bot_id: 'b-old' })] });
    const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
    const { result } = renderHook(() => useCreateBot(), { wrapper });
    await act(async () => { await result.current.mutateAsync({ name: 'Scout', handle: 'scout' }); });
    expect(client.getQueryData<ReturnType<typeof makeBot>[]>(queryKeys.bots.list())?.map((b) => b.bot_id)).toEqual(['b-new', 'b-old']);
  });

  it("reads the list again while a bot's last words are on their way, backing off, and only then", () => {
    const every = botsQuery.refetchInterval as (query: object) => number | false;
    const query = { state: { data: [makeBot(), makeBot({ bot_id: 'b2', last_message_pending: true })], dataUpdatedAt: 1, status: 'success', error: null } };
    const waits = [1, 2, 3, 4, 5, 6, 7, 8, 9].map((at) => { query.state.dataUpdatedAt = at; return every(query); });
    expect(waits).toEqual([1000, 1000, 1000, 2000, 4000, 8000, 16000, 30000, 30000]);
    // Asked again of the same read, it counts no new one.
    expect(every(query)).toBe(30000);
    query.state.data = [makeBot()];
    expect(every(query)).toBe(false);
    query.state.data = [makeBot({ last_message_pending: true })];
    expect(every(query)).toBe(1000);
  });

  it('starts from a second again for a bot newly waiting, and tries a failed read again', () => {
    const every = botsQuery.refetchInterval as (query: object) => number | false;
    const query = { state: { data: [makeBot({ bot_id: 'b1', last_message_pending: true })], dataUpdatedAt: 1, status: 'success', error: null as unknown } };
    for (let at = 1; at <= 9; at++) { query.state.dataUpdatedAt = at; every(query); }
    expect(every(query)).toBe(30000);
    query.state.data = [makeBot({ bot_id: 'b1', last_message_pending: true }), makeBot({ bot_id: 'b2', last_message_pending: true })];
    query.state.dataUpdatedAt = 10;
    expect(every(query)).toBe(1000);
    // A failed read waits half a minute, a bot waiting or not, however often it fails.
    query.state.status = 'error';
    query.state.error = new Error('Network Error');
    expect(every(query)).toBe(30000);
    expect(every(query)).toBe(30000);
    query.state.data = [makeBot({ bot_id: 'b1' })];
    expect(every(query)).toBe(30000);
    // So does a refusal that can pass; one that cannot is not asked again.
    for (const pending of [false, true]) {
      query.state.data = [makeBot({ bot_id: 'b1', last_message_pending: pending })];
      for (const status of [401, 408, 429]) {
        query.state.error = { response: { status, data: {}, headers: {} } };
        expect(every(query)).toBe(30000);
      }
    }
    query.state.error = { response: { status: 403, data: {}, headers: {} } };
    expect(every(query)).toBe(false);
    query.state.data = [makeBot({ bot_id: 'b1', last_message_pending: true })];
    expect(every(query)).toBe(false);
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

describe("a bot's options and photo", () => {
  const wrapperFor = (client: ReturnType<typeof botsClient>) => ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );

  it('reads the options only while the feature is on', async () => {
    vi.mocked(getBotOptions).mockResolvedValue({
      profiles: [{ name: 'general', tool_words: ['web'], switches: ['connectors'] }],
      default_profile: 'general',
      photo_upload: true,
      photo_max_bytes: 5 * 1024 * 1024,
      photo_types: ['image/png'],
    });
    const off = renderHook(() => useBotOptions(), { wrapper: wrapperFor(botsClient({ on: false })) });
    expect(off.result.current.fetchStatus).toBe('idle');
    expect(getBotOptions).not.toHaveBeenCalled();
    const on = renderHook(() => useBotOptions(), { wrapper: wrapperFor(botsClient()) });
    await waitFor(() => expect(on.result.current.data?.photo_upload).toBe(true));
  });

  it("puts the server's bot in the list after a photo is set", async () => {
    const bot = makeBot();
    const photo = { kind: 'photo' as const, url: 'https://files.example.com/a.png' };
    vi.mocked(listBots).mockResolvedValue([bot]);
    vi.mocked(uploadBotPhoto).mockResolvedValue({ ...bot, settings: { avatar: photo } });
    const client = botsClient({ bots: [bot] });
    const { result } = renderHook(() => useUploadBotPhoto('b1'), { wrapper: wrapperFor(client) });
    await act(() => result.current.mutateAsync(new File(['x'], 'a.png', { type: 'image/png' })));
    expect(client.getQueryData<ReturnType<typeof makeBot>[]>(queryKeys.bots.list())?.[0].settings.avatar).toEqual(photo);
  });
});

describe('what names a bot elsewhere', () => {
  it("reads every file's destinations again once a bot is renamed or made", async () => {
    vi.mocked(listBots).mockResolvedValue([makeBot()]);
    vi.mocked(updateBot).mockResolvedValue(makeBot({ name: 'Wrenna' }));
    vi.mocked(createBot).mockResolvedValue(makeBot({ bot_id: 'b2' }));
    const client = botsClient();
    const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
    const key = queryKeys.artifacts.destinations('art-1', null);
    const stale = () => client.getQueryState(key)?.isInvalidated;
    const { result } = renderHook(() => ({ update: useUpdateBot('b1'), create: useCreateBot() }), { wrapper });

    client.setQueryData(key, {});
    await act(async () => { await result.current.update.mutateAsync({ name: 'Wrenna' }); });
    expect(stale()).toBe(true);

    client.setQueryData(key, {});
    expect(stale()).toBe(false);
    await act(async () => { await result.current.create.mutateAsync({} as Parameters<typeof createBot>[0]); });
    expect(stale()).toBe(true);
  });
});

describe("a bot's saves", () => {
  const wrapperFor = (client: ReturnType<typeof botsClient>) => ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  const toolsOf = (client: ReturnType<typeof botsClient>) =>
    client.getQueryData<ReturnType<typeof makeBot>[]>(queryKeys.bots.list())?.[0].settings.tools;

  it('go out one at a time, and an older answer never draws over a newer change', async () => {
    const bot = makeBot();
    const first = deferred<ReturnType<typeof makeBot>>();
    const second = deferred<ReturnType<typeof makeBot>>();
    vi.mocked(updateBot).mockReset();
    vi.mocked(updateBot).mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise);
    vi.mocked(listBots).mockResolvedValue([bot]);
    const client = botsClient({ bots: [bot] });
    const { result } = renderHook(() => useUpdateBot('b1'), { wrapper: wrapperFor(client) });
    const one = { words_off: ['web'] };
    const both = { words_off: ['web'], switches_off: ['connectors'] };
    act(() => { result.current.mutate({ settings: { tools: one } }); });
    act(() => { result.current.mutate({ settings: { tools: both } }); });
    await waitFor(() => expect(toolsOf(client)).toEqual(both));
    // The second waits for the first's answer before it is sent.
    expect(updateBot).toHaveBeenCalledTimes(1);
    await act(async () => { first.resolve({ ...bot, settings: { tools: one } }); await first.promise; });
    await waitFor(() => expect(updateBot).toHaveBeenCalledTimes(2));
    expect(vi.mocked(updateBot).mock.calls[1][1]).toEqual({ settings: { tools: both } });
    expect(toolsOf(client)).toEqual(both);
    await act(async () => { second.resolve({ ...bot, settings: { tools: both } }); await second.promise; });
    await waitFor(() => expect(result.current.isIdle || result.current.isSuccess).toBe(true));
    expect(toolsOf(client)).toEqual(both);
  });
});
