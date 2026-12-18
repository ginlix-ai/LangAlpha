import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ReactNode } from 'react';
import { act, renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import type { Bot, BotSeat } from '@/types/bots';
import type { SharedWorkspaceEntry } from '@/types/sharedWorkspaces';

const api = vi.hoisted(() => ({ seatBot: vi.fn(), unseatBot: vi.fn(), listSeatedBots: vi.fn() }));
const state = vi.hoisted(() => ({
  enabled: true,
  bots: undefined as Bot[] | undefined,
  entry: null as SharedWorkspaceEntry | null | undefined,
}));
vi.mock('@/api/bots', () => api);
vi.mock('../useFeatures', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../useFeatures')>()),
  useFeatures: () => ({ data: [{ key: 'bots_in_shared_workspaces', enabled: state.enabled }] }),
}));
vi.mock('../useSharedWorkspaces', () => ({
  useSharedWorkspacesEnabled: () => true,
  useSharedEntry: () => state.entry,
}));
vi.mock('../useBots', () => ({
  useBots: () => ({ data: state.bots, enabled: true, isPending: !state.bots, isError: false }),
}));

import { useMyBotPlaces, usePlaceBot, useSeatedBots } from '../useBotSeats';

const whole = (workspace_id: string): BotSeat => ({ workspace_id, workspace_name: 'Semis', added_at: '', place: 'workspace', chats: [] });
const inChats = (workspace_id: string, ...threads: string[]): BotSeat => ({
  workspace_id, workspace_name: 'Semis', added_at: '', place: 'chats',
  chats: threads.map((thread_id) => ({ thread_id, title: null, added_at: '' })),
});
const bot = (bot_id: string, seats: BotSeat[] = []) => ({ bot_id, name: bot_id, handle: bot_id, seats }) as Bot;
const entry = (member_bots: boolean) => ({ workspace: { workspace_id: 'w' }, shared: { member_bots } }) as SharedWorkspaceEntry;

let qc: QueryClient;
function wrapper({ children }: { children: ReactNode }) {
  return <QueryClientProvider client={qc}>{children}</QueryClientProvider>;
}
const invalidated = (key: readonly unknown[]) => qc.getQueryState(key)?.isInvalidated;

beforeEach(() => {
  qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  state.enabled = true;
  state.bots = undefined;
  state.entry = entry(true);
  for (const fn of Object.values(api)) fn.mockReset();
});

describe('moving one of my bots', () => {
  const lists = () => {
    qc.setQueryData(queryKeys.sharedWorkspaces.bots('w'), { member_bots: true, bots: [] });
    qc.setQueryData(queryKeys.sharedWorkspaces.botsIn('w', 't1'), { member_bots: true, bots: [] });
    qc.setQueryData(queryKeys.sharedWorkspaces.bots('other'), { member_bots: true, bots: [] });
  };

  it('puts it in a chat, writes the answered bot and reads the lists again', async () => {
    const answered = bot('ada', [inChats('w', 't1')]);
    api.seatBot.mockResolvedValue(answered);
    qc.setQueryData(queryKeys.bots.list(), [bot('ada'), bot('bea')]);
    lists();
    const { result } = renderHook(() => usePlaceBot(), { wrapper });
    await act(() => result.current.mutateAsync({ botId: 'ada', workspaceId: 'w', place: 'chat', threadId: 't1' }));
    expect(api.seatBot).toHaveBeenCalledWith('ada', 'w', 't1');
    expect(qc.getQueryData<Bot[]>(queryKeys.bots.list())?.map((b) => b.seats)).toEqual([answered.seats, []]);
    expect(invalidated(queryKeys.sharedWorkspaces.bots('w'))).toBe(true);
    expect(invalidated(queryKeys.sharedWorkspaces.botsIn('w', 't1'))).toBe(true);
    expect(invalidated(queryKeys.sharedWorkspaces.bots('other'))).toBe(false);
  });

  it('puts it in the whole workspace with no thread', async () => {
    api.seatBot.mockResolvedValue(bot('ada', [whole('w')]));
    const { result } = renderHook(() => usePlaceBot(), { wrapper });
    await act(() => result.current.mutateAsync({ botId: 'ada', workspaceId: 'w', place: 'workspace' }));
    expect(api.seatBot).toHaveBeenCalledWith('ada', 'w', null);
  });

  it('takes it out of one chat and keeps its others in the cache', async () => {
    api.unseatBot.mockResolvedValue(undefined);
    qc.setQueryData(queryKeys.bots.list(), [bot('ada', [inChats('w', 't1', 't2')])]);
    lists();
    const { result } = renderHook(() => usePlaceBot(), { wrapper });
    await act(() => result.current.mutateAsync({ botId: 'ada', workspaceId: 'w', place: 'out', threadId: 't1' }));
    expect(api.unseatBot).toHaveBeenCalledWith('ada', 'w', 't1');
    const seats = qc.getQueryData<Bot[]>(queryKeys.bots.list())?.[0].seats;
    expect(seats?.[0].chats.map((c) => c.thread_id)).toEqual(['t2']);
    expect(invalidated(queryKeys.sharedWorkspaces.botsIn('w', 't1'))).toBe(true);
  });

  it('takes it out of the workspace and every chat there', async () => {
    api.unseatBot.mockResolvedValue(undefined);
    qc.setQueryData(queryKeys.bots.list(), [bot('ada', [inChats('w', 't1'), whole('w2')])]);
    const { result } = renderHook(() => usePlaceBot(), { wrapper });
    await act(() => result.current.mutateAsync({ botId: 'ada', workspaceId: 'w', place: 'out' }));
    expect(api.unseatBot).toHaveBeenCalledWith('ada', 'w', null);
    expect(qc.getQueryData<Bot[]>(queryKeys.bots.list())?.[0].seats?.map((s) => s.workspace_id)).toEqual(['w2']);
  });
});

describe('my bots and where each is', () => {
  it('places each bot seen from a chat', () => {
    state.bots = [bot('ada', [whole('w')]), bot('bea', [inChats('w', 't1')]), bot('cy', [inChats('w', 't2')]), bot('dee')];
    const { result } = renderHook(() => useMyBotPlaces('w', 't1'), { wrapper });
    expect(result.current.allowed).toBe(true);
    expect(result.current.isPending).toBe(false);
    expect(result.current.bots.map((p) => [p.bot.bot_id, p.place])).toEqual([
      ['ada', 'workspace'], ['bea', 'this_chat'], ['cy', 'other_chats'], ['dee', 'out'],
    ]);
    expect(result.current.bots[1].seat?.chats).toHaveLength(1);
  });

  it('is not allowed where the workspace keeps members\' bots out', () => {
    state.bots = [bot('ada')];
    state.entry = entry(false);
    const { result } = renderHook(() => useMyBotPlaces('w'), { wrapper });
    expect(result.current.allowed).toBe(false);
  });

  it('offers nothing to a person who may not use bots there', () => {
    state.enabled = false;
    state.bots = [bot('ada', [whole('w')])];
    const { result } = renderHook(() => useMyBotPlaces('w'), { wrapper });
    expect(result.current).toEqual({ bots: [], allowed: false, isPending: false, isError: false });
  });

  it('waits for the bots and the shared list', () => {
    state.entry = undefined;
    const { result } = renderHook(() => useMyBotPlaces('w'), { wrapper });
    expect(result.current.isPending).toBe(true);
  });
});

describe('the bots a chat can call', () => {
  it("reads the chat's own list, apart from the workspace's", async () => {
    api.listSeatedBots.mockResolvedValue({ member_bots: true, bots: [] });
    const { result } = renderHook(() => useSeatedBots('w', { threadId: 't1' }), { wrapper });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(api.listSeatedBots).toHaveBeenCalledWith('w', expect.objectContaining({ threadId: 't1' }));
    expect(qc.getQueryData(queryKeys.sharedWorkspaces.botsIn('w', 't1'))).toEqual({ member_bots: true, bots: [] });
    expect(qc.getQueryData(queryKeys.sharedWorkspaces.bots('w'))).toBeUndefined();
  });
});
