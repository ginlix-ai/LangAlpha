/**
 * Where a workspace bot can be made, as the server's `may_make` says, named
 * as the viewer's shared workspaces list names them. Off, or without shared
 * workspaces, nothing is offered and nothing is asked of the server.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { queryKeys } from '@/lib/queryKeys';
import type { SharedWorkspaceEntry } from '@/types/sharedWorkspaces';
import type { WorkspaceBot, WorkspaceBotsMayMake } from '@/types/workspaceBots';
import { makeBot } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';
import { applyWorkspaceBotPatch, useBotWorkspaceChoices, useMoveWorkspaceBot } from '../useWorkspaceBots';

vi.mock('@/api/workspaceBots', () => ({ listWorkspaceBots: vi.fn(), moveWorkspaceBot: vi.fn() }));
import { listWorkspaceBots, moveWorkspaceBot } from '@/api/workspaceBots';

const account = vi.hoisted(() => ({ current: { organization: { id: 'org-1' } as { id: string } | null } }));
vi.mock('@/hooks/useAccount', () => ({
  useAccount: () => ({ ...account.current, suspended: false, organizationLabel: 'Acme', teams: [] }),
}));

const entry = (id: string, name: string) => ({ workspace: { workspace_id: id, name }, shared: {} }) as unknown as SharedWorkspaceEntry;

function workspaceBot(overrides: Partial<WorkspaceBot> = {}): WorkspaceBot {
  return {
    ...makeBot({ reach: 'workspace' }),
    workspace: { workspace_id: 'ws-desk', name: 'Desk' },
    can_edit: true,
    llm_model: null,
    reasoning_effort: null,
    ...overrides,
  };
}

function client({ on = true, mayMake, bots = [] }: { on?: boolean; mayMake?: WorkspaceBotsMayMake; bots?: WorkspaceBot[] } = {}) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  qc.setQueryData(queryKeys.features.list(), {
    features: [{ key: 'bots', enabled: true }, { key: 'shared_workspaces', enabled: true }, { key: 'workspace_bots', enabled: on }],
  });
  qc.setQueryData(queryKeys.sharedWorkspaces.list(), {
    workspaces: [entry('ws-desk', 'Desk'), entry('ws-ops', 'Ops'), entry('ws-other', 'Other')], can_create: true,
  });
  if (mayMake) qc.setQueryData(queryKeys.workspaceBots.list(), { bots, may_make: mayMake });
  const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>;
  return { qc, wrapper };
}

describe('where a workspace bot can be made', () => {
  beforeEach(() => {
    vi.mocked(listWorkspaceBots).mockReset().mockResolvedValue({ bots: [], may_make: { workspace_ids: [] } });
    account.current = { organization: { id: 'org-1' } };
  });

  it('is the shared workspaces the server names, in the list\'s order, by their names', () => {
    const { wrapper } = client({ mayMake: { workspace_ids: ['ws-ops', 'ws-desk'] } });
    const { result } = renderHook(() => useBotWorkspaceChoices(), { wrapper });
    expect(result.current).toEqual([{ workspace_id: 'ws-desk', name: 'Desk' }, { workspace_id: 'ws-ops', name: 'Ops' }]);
  });

  it('leaves out a workspace the viewer\'s list does not hold', () => {
    const { wrapper } = client({ mayMake: { workspace_ids: ['ws-gone', 'ws-ops'] } });
    const { result } = renderHook(() => useBotWorkspaceChoices(), { wrapper });
    expect(result.current).toEqual([{ workspace_id: 'ws-ops', name: 'Ops' }]);
  });

  it('is nowhere for someone who may make none', async () => {
    const { wrapper } = client();
    const { result } = renderHook(() => useBotWorkspaceChoices(), { wrapper });
    await waitFor(() => expect(listWorkspaceBots).toHaveBeenCalled());
    expect(result.current).toEqual([]);
  });

  it('asks nothing while the feature is off, or outside an organization', () => {
    const off = client({ on: false });
    expect(renderHook(() => useBotWorkspaceChoices(), { wrapper: off.wrapper }).result.current).toEqual([]);
    account.current = { organization: null };
    const alone = client();
    expect(renderHook(() => useBotWorkspaceChoices(), { wrapper: alone.wrapper }).result.current).toEqual([]);
    expect(listWorkspaceBots).not.toHaveBeenCalled();
  });
});

describe('moving a workspace bot', () => {
  it('puts the moved bot in the list, drops its old memory read and reads both workspaces\' bots again', async () => {
    const bot = workspaceBot();
    const moved = workspaceBot({ workspace: { workspace_id: 'ws-ops', name: 'Ops' } });
    vi.mocked(moveWorkspaceBot).mockResolvedValue(moved);
    const { qc, wrapper } = client({ mayMake: { workspace_ids: ['ws-desk', 'ws-ops'] }, bots: [bot] });
    qc.setQueryData(queryKeys.workspaceBots.memory(bot.bot_id), { content: 'old', modified_at: null });
    qc.setQueryData(queryKeys.sharedWorkspaces.bots('ws-desk'), { member_bots: true, bots: [] });
    qc.setQueryData(queryKeys.sharedWorkspaces.bots('ws-ops'), { member_bots: true, bots: [] });
    const { result } = renderHook(() => useMoveWorkspaceBot(bot.bot_id), { wrapper });
    await act(() => result.current.mutateAsync('ws-ops'));
    expect(moveWorkspaceBot).toHaveBeenCalledWith(bot.bot_id, 'ws-ops');
    const list = qc.getQueryData<{ bots: WorkspaceBot[] }>(queryKeys.workspaceBots.list());
    expect(list?.bots[0].workspace.workspace_id).toBe('ws-ops');
    expect(qc.getQueryData(queryKeys.workspaceBots.memory(bot.bot_id))).toBeUndefined();
    expect(qc.getQueryState(queryKeys.sharedWorkspaces.bots('ws-desk'))?.isInvalidated).toBe(true);
    expect(qc.getQueryState(queryKeys.sharedWorkspaces.bots('ws-ops'))?.isInvalidated).toBe(true);
  });
});

describe('applyWorkspaceBotPatch', () => {
  it('puts its model and effort, and its own fields, on the bot', () => {
    const bot = workspaceBot({ llm_model: 'a', reasoning_effort: 'low' });
    const next = applyWorkspaceBotPatch(bot, { name: 'Desk', model: null, effort: 'high' });
    expect(next.name).toBe('Desk');
    expect(next).toMatchObject({ llm_model: null, reasoning_effort: 'high' });
    expect(applyWorkspaceBotPatch(bot, { effort: null })).toMatchObject({ llm_model: 'a', reasoning_effort: null });
    expect(next.workspace).toEqual(bot.workspace);
    expect(next).not.toHaveProperty('model');
  });
});
