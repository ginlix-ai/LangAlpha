/**
 * Shared workspaces show only for an active member of an organization with
 * the feature on, and a workspace reads as shared only once the caller's
 * list says so: a personal one, and every one with the feature off, never
 * changes how it looks.
 */
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';

const state = vi.hoisted(() => ({
  flag: true,
  flags: { data: [] as unknown[] | undefined, isError: false },
  user: { user: {} as object | null, isError: false },
  account: { organization: { id: 'org-1', name: 'Northfield' } as { id: string; name: string } | null, suspended: false, unknown: false },
  list: vi.fn(),
  save: vi.fn(),
  get: vi.fn(),
}));

vi.mock('../useFeatures', () => ({ useFeatureEnabled: () => !!state.flags.data && state.flag, useFeatures: () => state.flags }));
vi.mock('../useUser', () => ({ useUser: () => state.user }));
vi.mock('../useAccount', () => ({ useAccount: () => state.account }));
vi.mock('@/api/sharedWorkspaces', () => ({
  listSharedWorkspaces: state.list,
  createSharedWorkspace: vi.fn(),
  saveWorkspaceEdits: state.save,
  getMembers: state.get,
  addMember: vi.fn(),
  setEveryone: vi.fn(),
  setMemberRole: vi.fn(),
  removeMember: vi.fn(),
}));

import { queryKeys } from '@/lib/queryKeys';
import { useChangeMembers, useSharedEntry, useSharedWorkspacesEnabled, useSharedWorkspaceIds, useWorkspaceMembers } from '../useSharedWorkspaces';

const entry = {
  workspace: { workspace_id: 'ws-shared', name: 'Q4 earnings review' },
  shared: { role: 'member', can_manage: false, everyone: false, created_by: 'u-maya' },
};

function wrapper({ children }: { children: React.ReactNode }) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>;
}

beforeEach(() => {
  state.flag = true;
  state.flags = { data: [], isError: false };
  state.user = { user: {}, isError: false };
  state.account = { organization: { id: 'org-1', name: 'Northfield' }, suspended: false, unknown: false };
  state.list.mockReset();
  state.save.mockReset();
  state.list.mockResolvedValue({ workspaces: [entry], can_create: true });
});

describe('useSharedWorkspacesEnabled', () => {
  it('is on for an active member of an organization with the feature', () => {
    expect(renderHook(() => useSharedWorkspacesEnabled()).result.current).toBe(true);
  });

  it('is off with the flag off, outside an organization, and for a suspended account', () => {
    state.flag = false;
    expect(renderHook(() => useSharedWorkspacesEnabled()).result.current).toBe(false);
    state.flag = true;
    state.account = { organization: null, suspended: false, unknown: false };
    expect(renderHook(() => useSharedWorkspacesEnabled()).result.current).toBe(false);
    state.account = { organization: { id: 'org-1', name: 'Northfield' }, suspended: true, unknown: false };
    expect(renderHook(() => useSharedWorkspacesEnabled()).result.current).toBe(false);
  });
});

describe('useSharedWorkspaceIds', () => {
  const read = () => renderHook(() => useSharedWorkspaceIds(), { wrapper }).result;

  it('waits for the flags, the account and the list', async () => {
    state.flags = { data: undefined, isError: false };
    expect(read().current).toEqual({ ids: undefined, pending: true });
    state.flags = { data: [], isError: false };
    state.user = { user: null, isError: false };
    expect(read().current.ids).toBeUndefined();
    state.user = { user: {}, isError: false };
    const result = read();
    expect(result.current.ids).toBeUndefined();
    await waitFor(() => expect(result.current).toEqual({ ids: new Set(['ws-shared']), pending: false }));
  });

  it('is known at once with the feature off or outside an organization', () => {
    state.account = { organization: null, suspended: false, unknown: false };
    expect(read().current.ids).toEqual(new Set());
    state.flag = false;
    state.user = { user: null, isError: false };
    expect(read().current.ids).toEqual(new Set());
  });

  it('says when a read has given up', async () => {
    state.list.mockRejectedValue(new Error('down'));
    const result = read();
    await waitFor(() => expect(result.current).toEqual({ ids: undefined, pending: false }));
    state.flags = { data: undefined, isError: true };
    expect(read().current).toEqual({ ids: undefined, pending: false });
  });

  it('does not go by an earlier list once reading it again failed', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const { result } = renderHook(() => useSharedWorkspaceIds(), {
      wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
    });
    await waitFor(() => expect(result.current.ids).toBeDefined());
    state.list.mockRejectedValue(new Error('down'));
    await client.refetchQueries({ queryKey: queryKeys.sharedWorkspaces.list() });
    await waitFor(() => expect(result.current).toEqual({ ids: undefined, pending: false }));
  });
});

describe('useSharedEntry', () => {
  it('is unknown while the list is read, then the entry or null', async () => {
    const shared = renderHook(() => useSharedEntry('ws-shared'), { wrapper });
    expect(shared.result.current).toBeUndefined();
    await waitFor(() => expect(shared.result.current).toEqual(entry));
    const personal = renderHook(() => useSharedEntry('ws-personal'), { wrapper });
    await waitFor(() => expect(personal.result.current).toBeNull());
  });

  it('reads nothing and is null with the feature off', () => {
    state.flag = false;
    const { result } = renderHook(() => useSharedEntry('ws-shared'), { wrapper });
    expect(result.current).toBeNull();
    expect(state.list).not.toHaveBeenCalled();
  });
});

it.each([undefined, { access_revision: 2 }])('invalidates the picker on rename with response %j', async (response) => {
  state.save.mockResolvedValueOnce(response);
  const client = new QueryClient();
  const key = queryKeys.workspaces.list({ limit: 20, offset: 0, sortBy: 'custom', includeHome: false });
  client.setQueryData(key, [entry.workspace]);
  const { result } = renderHook(() => useChangeMembers('ws-shared'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await result.current.mutateAsync({ edits: {
    name: 'New name', access_revision: 1, everyone: false, team_ids: [], add: [], roles: {}, drive: {},
  } });
  expect(client.getQueryState(key)?.isInvalidated).toBe(true);
});

it.each([
  [true, true],
  [undefined, false],
])("reads the bots there again after a save, and the person's own when members' bots switched (%s)", async (memberBots, mine) => {
  state.save.mockResolvedValueOnce({ access_revision: 2 });
  const client = new QueryClient();
  const keys = [queryKeys.sharedWorkspaces.bots('ws-shared'), queryKeys.sharedWorkspaces.botsIn('ws-shared', 't1'), queryKeys.bots.list()];
  for (const key of keys) client.setQueryData(key, {});
  const { result } = renderHook(() => useChangeMembers('ws-shared'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await result.current.mutateAsync({ edits: {
    member_bots: memberBots, access_revision: 1, everyone: false, team_ids: [], add: [], roles: {}, drive: {},
  } });
  expect(keys.map((key) => client.getQueryState(key)?.isInvalidated)).toEqual([true, true, mine]);
});

it.each([4, 6])('keeps the newest members view when a rename response follows revision %i', async (revision) => {
  const client = new QueryClient();
  const key = queryKeys.sharedWorkspaces.members('ws-shared');
  client.setQueryData(key, { access_revision: revision });
  state.save.mockResolvedValueOnce({ access_revision: 5 });
  const { result } = renderHook(() => useChangeMembers('ws-shared'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await result.current.mutateAsync({ edits: {
    name: 'Renamed', access_revision: 4, everyone: false, team_ids: [], add: [], roles: {}, drive: {},
  } });
  expect(client.getQueryData(key)).toEqual({ access_revision: Math.max(5, revision) });
});


it('keeps the saved revision when an earlier members request finishes last', async () => {
  const client = new QueryClient();
  const key = queryKeys.sharedWorkspaces.members('ws-shared');
  client.setQueryData(key, { access_revision: 4 });
  let finish!: () => void;
  state.get.mockReturnValueOnce(new Promise((resolve) => {
    finish = () => resolve({ access_revision: 4 });
  }));
  state.save.mockResolvedValueOnce({ access_revision: 5 });
  const { result } = renderHook(() => ({
    members: useWorkspaceMembers('ws-shared'),
    save: useChangeMembers('ws-shared'),
  }), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  const pending = result.current.members.refetch();
  await result.current.save.mutateAsync({ edits: {
    name: 'Renamed', access_revision: 4, everyone: false, team_ids: [], add: [], roles: {}, drive: {},
  } });
  finish();
  await pending;
  expect(client.getQueryData(key)).toEqual({ access_revision: 5 });
});
