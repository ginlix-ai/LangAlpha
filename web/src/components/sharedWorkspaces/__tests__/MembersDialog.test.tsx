import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { MembersDialog } from '../MembersDialog';

const onClose = vi.fn();
const mutate = vi.hoisted(() => vi.fn());
const refetch = vi.hoisted(() => vi.fn());
const saved = vi.hoisted(() => ({
  revision: 7, conflict: false, trading: true, listed: false, everyone: false, manager: true, memberBots: false, botsShared: true, workspaceBots: true, botMakers: 'members', botOutsideCalls: undefined as boolean | undefined, canSetBots: undefined as boolean | undefined,
}));
vi.mock('@/hooks/useWorkspaceBots', () => ({ useWorkspaceBotsOn: () => saved.workspaceBots }));
vi.mock('@/api/sharedWorkspaces', () => ({ workspacePeople: async () => [
  { user_id: 'other', name: 'Maya Ma', email: 'maya@example.org' },
] }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'me' } }) }));
vi.mock('@/hooks/useAccount', () => ({
  useAccount: () => ({ organizationLabel: 'Northfield', teams: [{ id: 't1', name: 'Research' }] }),
}));
vi.mock('@/hooks/useBotSeats', () => ({
  useBotsInSharedAccess: () => ({ read: saved.botsShared, act: saved.botsShared }),
}));
vi.mock('@/hooks/useSharedWorkspaces', () => ({
  useSharedEntry: () => null,
  useWorkspaceAudience: () => ({ teams: [], inTeam: () => false }),
  useWorkspaceMembers: () => ({ refetch, isError: saved.conflict, data: {
    you: { ...(saved.manager ? { role: 'manager', can_manage: true } : { role: 'member', can_manage: false }), can_set_bots: saved.canSetBots },
    name: 'Lab', description: 'Reports', members: saved.listed ? [
      { user_id: 'm', email: 'Maya@example.org', role: 'member', active: true },
    ] : [], teams: [], workspace_id: 'ws', everyone: saved.everyone, sharing: 'managers', access_revision: saved.revision,
    member_context: { workspace: true, organization: true },
    member_bots: saved.memberBots,
    bot_makers: saved.botMakers,
    bot_outside_calls: saved.botOutsideCalls,
    drive: [{ space_id: 'org', name: 'Northfield', writable: true }],
  } }),
  useChangeMembers: () => ({
    mutateAsync: mutate, isPending: false,
    error: saved.conflict ? { response: { data: { detail: { type: 'workspace_access_changed' } } } } : null,
  }),
}));
vi.mock('../useWorkspaceDriveSpaces', () => ({
  useWorkspaceDriveSpaces: () => ({ files: [
    { id: 'org', name: 'Northfield' },
    { id: 'research', name: 'Research', team_id: 't1', kind: 'team' },
    ...(saved.trading ? [{ id: 'trading', name: 'Trading', team_id: 't2', kind: 'team' }] : []),
  ] }),
}));
vi.mock('@/pages/ChatAgent/utils/api', () => ({ deleteWorkspace: vi.fn() }));

function confirm() {
  return screen.getByRole('button', { name: 'Confirm changes' });
}

function selectTeam() {
  const teams = screen.getByRole('combobox', { name: 'Teams' });
  fireEvent.change(teams, { target: { value: '@res' } });
  fireEvent.keyDown(teams, { key: 'Enter' });
}

describe('Confirming workspace updates', () => {
  const tree = () => (
    <MemoryRouter>
      <QueryClientProvider client={new QueryClient()}>
        <MembersDialog open workspaceId="ws" workspaceName="Lab" onClose={onClose} />
      </QueryClientProvider>
    </MemoryRouter>
  );
  let refresh: () => void;
  beforeEach(() => {
    saved.revision = 7;
    saved.conflict = false;
    refetch.mockReset();
    saved.trading = true;
    saved.listed = false;
    saved.everyone = false;
    saved.manager = true;
    saved.memberBots = false;
    saved.botsShared = true;
    saved.workspaceBots = false;
    saved.botMakers = 'members';
    saved.botOutsideCalls = undefined;
    saved.canSetBots = undefined;
    onClose.mockReset();
    mutate.mockReset().mockResolvedValue({});
    const { rerender } = render(tree());
    refresh = () => rerender(tree());
  });

  it('counts pending and staged invitations once each against the 50-person limit', () => {
    const field = screen.getByLabelText('Add someone by email');
    const emails = Array.from({ length: 50 }, (_, index) => 'guest' + index + '@example.org');
    fireEvent.paste(field, { clipboardData: { getData: () => emails.join(',') } });
    expect(confirm()).toBeEnabled();
    fireEvent.change(field, { target: { value: 'another@example.org' } });
    expect(screen.getByRole('alert')).toHaveTextContent('Add at most 50 people at once.');
    expect(confirm()).toBeDisabled();
    fireEvent.change(field, { target: { value: 'GUEST0@example.org' } });
    expect(confirm()).toBeEnabled();
  });

  it('keeps a rejected draft and retries only the read after a conflict', async () => {
    saved.conflict = true;
    mutate.mockRejectedValueOnce({ response: { status: 409, data: { detail: { type: 'workspace_access_changed' } } } });
    const name = screen.getByLabelText('Name');
    fireEvent.change(name, { target: { value: 'New name' } });
    fireEvent.click(confirm());
    fireEvent.click(await screen.findByRole('button', { name: 'Retry' }));
    expect(name).toHaveValue('New name');
    expect(confirm()).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Reset' })).toBeDisabled();
    expect(refetch).toHaveBeenCalledOnce();
    expect(mutate).toHaveBeenCalledOnce();
    saved.conflict = false;
    saved.revision++;
    refresh();
    expect(confirm()).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Reset' })).toBeEnabled();
  });

  it('flags an existing address before and after Enter without losing the rename', () => {
    saved.listed = true;
    refresh();
    const name = screen.getByLabelText('Name');
    fireEvent.change(name, { target: { value: 'Renamed' } });
    const field = screen.getByLabelText('Add someone by email');
    fireEvent.change(field, { target: { value: 'MAYA@example.org' } });
    expect(confirm()).toBeDisabled();
    expect(screen.getByRole('alert')).toHaveTextContent('maya@example.org');
    fireEvent.keyDown(field, { key: 'Enter' });
    expect(screen.getByRole('alert')).toHaveTextContent('That person is already in this workspace.');
    expect(confirm()).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: /Remove maya@example.org/ }));
    expect(name).toHaveValue('Renamed');
    expect(confirm()).toBeEnabled();
  });

  it('explains a rename blocked by a folder move', async () => {
    mutate.mockRejectedValueOnce({ response: { status: 409, data: { detail: { type: 'workspace_folder_moving' } } } });
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Renamed' } });
    fireEvent.click(confirm());
    expect(await screen.findByText(/folder is being moved/)).toBeVisible();
  });

  it('locks after a committed save without a view and retries only the read', async () => {
    mutate.mockResolvedValueOnce(undefined);
    const name = screen.getByLabelText('Name');
    fireEvent.change(name, { target: { value: 'New name' } });
    fireEvent.click(confirm());
    await screen.findByText('Saved');
    expect(name).toBeDisabled();
    expect(confirm()).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(refetch).toHaveBeenCalledOnce();
    expect(mutate).toHaveBeenCalledOnce();
    refresh();
    expect(name).toBeDisabled();
    expect(name).toHaveValue('New name');
    saved.revision = 8;
    refresh();
    expect(name).toBeEnabled();
    expect(confirm()).toBeDisabled();
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull();
    expect(mutate).toHaveBeenCalledOnce();
  });

  it('undoes suggested Drive changes with the team, preserving a manual grant', async () => {
    selectTeam();
    fireEvent.change(screen.getByLabelText('Access to Research'), { target: { value: 'write' } });
    fireEvent.click(screen.getByRole('button', { name: 'Remove Research' }));
    expect(screen.queryByLabelText('Access to Research')).toBeNull();
    expect(confirm()).toBeDisabled();

    fireEvent.change(screen.getByLabelText('Add team Drive'), { target: { value: 'research' } });
    fireEvent.change(screen.getByLabelText('Access to Research'), { target: { value: 'read' } });
    selectTeam();
    fireEvent.click(screen.getByRole('button', { name: 'Remove Research' }));
    expect(screen.getByLabelText('Access to Research')).toHaveValue('read');
    fireEvent.click(confirm());
    await waitFor(() => expect(mutate).toHaveBeenCalled());
    expect(mutate.mock.calls[0][0].edits).toMatchObject({ team_ids: [], drive: { research: false } });
  });

  it('keeps a missing pending Drive visible and lets the manager cancel just that grant', async () => {
    fireEvent.change(screen.getByLabelText('Add team Drive'), { target: { value: 'trading' } });
    fireEvent.change(screen.getByLabelText('Access to Trading'), { target: { value: 'write' } });
    saved.trading = false;
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Renamed' } });
    const mode = screen.getByLabelText('Access to Trading');
    expect(mode).toHaveValue('write');
    expect(mode.querySelector('option[value="write"]')).toBeDisabled();
    expect(mode.querySelector('option[value="read"]')).toBeDisabled();
    fireEvent.change(mode, { target: { value: 'off' } });
    expect(screen.queryByLabelText('Access to Trading')).toBeNull();
    fireEvent.click(confirm());
    await waitFor(() => expect(mutate).toHaveBeenCalledOnce());
    expect(mutate.mock.calls[0][0].edits).toMatchObject({ name: 'Renamed', drive: {} });
  });

  it.each([true, false])('restores staged teams and modes with Everyone initially %s', (everyone) => {
    saved.everyone = everyone;
    refresh();
    if (everyone) fireEvent.click(screen.getByRole('switch', { name: /Everyone in Northfield/ }));
    selectTeam();
    fireEvent.change(screen.getByLabelText('Access to Research'), { target: { value: 'read' } });
    const toggle = screen.getByRole('switch', { name: /Everyone in Northfield/ });
    fireEvent.click(toggle);
    expect(screen.queryByLabelText('Access to Research')).toBeNull();
    if (everyone) expect(confirm()).toBeDisabled();
    fireEvent.click(toggle);
    expect(screen.getByLabelText('Access to Research')).toHaveValue('read');
  });

  it('stages a mixed draft and submits the whole reviewed revision once', async () => {
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Lab II' } });
    fireEvent.change(screen.getByLabelText(/What it's for/), { target: { value: '' } });
    selectTeam();
    fireEvent.change(screen.getByRole('combobox', { name: 'Add someone by email' }), {
      target: { value: 'maya@example.org' },
    });
    fireEvent.change(screen.getByRole('combobox', { name: 'Access to Northfield' }), { target: { value: 'read' } });
    fireEvent.click(screen.getByText('Any member'));
    fireEvent.click(screen.getByRole('switch', { name: /Members. own context/ }));
    expect(screen.getAllByRole('dialog')).toHaveLength(1);
    expect(mutate).not.toHaveBeenCalled();
    fireEvent.click(confirm());
    expect(mutate).toHaveBeenCalledExactlyOnceWith({ edits: {
      name: 'Lab II', description: '', access_revision: 7, everyone: false, team_ids: ['t1'], roles: {},
      add: ['maya@example.org'], drive: { org: false }, sharing: 'members', member_context: false,
    } });
    await screen.findByText('Saved');
    expect(confirm()).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(onClose).toHaveBeenCalledOnce();
  });

  it('blocks an empty name, then resets workspace details with the rest of the draft', () => {
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: '  ' } });
    fireEvent.change(screen.getByLabelText(/What it's for/), { target: { value: 'A new use' } });
    expect(confirm()).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: 'Reset' }));
    expect(screen.getByLabelText('Name')).toHaveValue('Lab');
    expect(screen.getByLabelText(/What it's for/)).toHaveValue('Reports');
    expect(confirm()).toBeDisabled();
  });

  it('restores every field on Reset and keeps Confirm in place when edits are reverted', () => {
    const mode = screen.getByRole('combobox', { name: 'Access to Northfield' });
    fireEvent.change(mode, { target: { value: 'off' } });
    expect(confirm()).toBeEnabled();
    fireEvent.change(mode, { target: { value: 'write' } });
    expect(confirm()).toBeDisabled();
    selectTeam();
    fireEvent.change(mode, { target: { value: 'off' } });
    fireEvent.click(screen.getByText('Any member'));
    fireEvent.click(screen.getByRole('button', { name: 'Reset' }));
    expect(screen.getByRole('combobox', { name: 'Access to Northfield' })).toHaveValue('write');
    expect(screen.getByRole('radio', { name: 'Managers only' })).toBeChecked();
    expect(screen.queryByRole('button', { name: 'Remove Research' })).toBeNull();
    expect(mutate).not.toHaveBeenCalled();
  });

  it('keeps searches out of the draft and closes without prompting after a revert', () => {
    const button = confirm();
    const mode = screen.getByLabelText('Access to Northfield');
    fireEvent.change(mode, { target: { value: 'off' } });
    fireEvent.change(screen.getByLabelText('Add someone by email'), { target: { value: '@may' } });
    expect(confirm()).toBe(button);
    expect(button).toBeEnabled();
    fireEvent.change(mode, { target: { value: 'write' } });
    expect(button).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(onClose).toHaveBeenCalledOnce();
    expect(mutate).not.toHaveBeenCalled();
  });

  it('keeps pending people and teams on Keep editing and only closes on explicit discard', async () => {
    selectTeam();
    expect(screen.getByPlaceholderText('All available teams added')).toBeDisabled();
    fireEvent.change(screen.getByLabelText('Add someone by email'), { target: { value: '@may' } });
    fireEvent.click(await screen.findByText('Maya Ma'));
    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(onClose).not.toHaveBeenCalled();
    fireEvent.click(await screen.findByRole('button', { name: 'Keep editing' }));
    expect(await screen.findByRole('button', { name: 'Remove maya@example.org' })).toBeEnabled();
    expect(screen.getByRole('button', { name: 'Remove Research' })).toBeEnabled();
    expect(onClose).not.toHaveBeenCalled();
    fireEvent.keyDown(document, { key: 'Escape' });
    fireEvent.click(await screen.findByRole('button', { name: 'Discard changes' }));
    expect(onClose).toHaveBeenCalledOnce();
    expect(mutate).not.toHaveBeenCalled();
  });

  it('protects a typed address even before Enter and pins the revision for that edit', () => {
    fireEvent.change(screen.getByLabelText('Add someone by email'), { target: { value: 'maya@example.org' } });
    expect(confirm()).toBeEnabled();
    saved.revision = 8;
    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(onClose).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole('button', { name: 'Keep editing' }));
    expect(screen.getByRole('alert')).toHaveTextContent('Workspace settings changed');
    expect(confirm()).toBeDisabled();
  });

  it('blocks a stale draft until the manager discards it', () => {
    selectTeam();
    saved.revision = 8;
    fireEvent.click(screen.getByText('Any member'));
    expect(screen.getByRole('alert')).toHaveTextContent('Workspace settings changed');
    expect(confirm()).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: 'Reset' }));
    expect(screen.queryByRole('alert')).toBeNull();
    expect(mutate).not.toHaveBeenCalled();
  });

  it('dismisses Drive confirmation when another manager saves', async () => {
    mutate.mockRejectedValueOnce({ response: { data: { detail: {
      type: 'drive_warning', confirmation: 'retry', spaces: [{ name: 'Research', writable: false }],
    } } } });
    fireEvent.click(screen.getByRole('switch', { name: /Everyone in Northfield/ }));
    fireEvent.click(confirm());
    await screen.findByRole('button', { name: 'Allow access' });
    saved.revision++;
    refresh();
    expect(screen.queryByRole('button', { name: 'Allow access' })).toBeNull();
    expect(screen.getByRole('alert')).toHaveTextContent('Workspace settings changed');
    expect(confirm()).toBeDisabled();
    expect(mutate).toHaveBeenCalledOnce();
  });

  it('keeps the entire draft through the extra Drive warning', async () => {
    mutate.mockRejectedValueOnce({ response: { data: { detail: {
      type: 'drive_warning', confirmation: 'retry', spaces: [{ name: 'Research', writable: false }],
    } } } });
    fireEvent.click(screen.getByRole('switch', { name: /Everyone in Northfield/ }));
    fireEvent.click(confirm());
    const allow = await screen.findByRole('button', { name: 'Allow access' });
    expect(mutate).toHaveBeenCalledTimes(1);
    const { edits } = mutate.mock.calls[0][0];
    expect(edits.everyone).toBe(true);
    fireEvent.click(allow);
    await waitFor(() => expect(mutate).toHaveBeenLastCalledWith({ edits: { ...edits, drive_confirmation: 'retry' } }));
  });

  describe('the switch for members\' bots', () => {
    const bots = () => screen.getByRole('switch', { name: /Members can bring their bots/ });

    it('is staged with the draft and sent with Confirm', async () => {
      expect(bots()).not.toBeChecked();
      expect(bots()).toHaveAccessibleDescription(/Each person chooses which of their own bots to add/);
      expect(confirm()).toBeDisabled();
      fireEvent.click(bots());
      expect(bots()).toBeChecked();
      expect(mutate).not.toHaveBeenCalled();
      fireEvent.click(confirm());
      await waitFor(() => expect(mutate).toHaveBeenCalledOnce());
      expect(mutate.mock.calls[0][0].edits).toMatchObject({ member_bots: true });
    });

    it('is undone by Reset, and turned back leaves nothing to save', () => {
      fireEvent.click(bots());
      expect(confirm()).toBeEnabled();
      fireEvent.click(screen.getByRole('button', { name: 'Reset' }));
      expect(bots()).not.toBeChecked();
      fireEvent.click(bots());
      fireEvent.click(bots());
      expect(confirm()).toBeDisabled();
    });

    it('sends off when a manager turns it off', async () => {
      saved.memberBots = true;
      refresh();
      expect(bots()).toBeChecked();
      fireEvent.click(bots());
      fireEvent.click(confirm());
      await waitFor(() => expect(mutate).toHaveBeenCalledOnce());
      expect(mutate.mock.calls[0][0].edits).toMatchObject({ member_bots: false });
    });

    it('shows a member its state without letting them change it', () => {
      saved.manager = false;
      saved.memberBots = true;
      refresh();
      expect(bots()).toBeChecked();
      expect(bots()).toBeDisabled();
    });

    it('is absent while the deployment has bots in shared workspaces off', () => {
      saved.botsShared = false;
      refresh();
      expect(screen.queryByRole('switch', { name: /Members can bring their bots/ })).toBeNull();
    });
  });

  describe('who can make bots here', () => {
    beforeEach(() => {
      saved.workspaceBots = true;
      refresh();
    });
    const group = () => within(screen.getByRole('radiogroup', { name: 'Who can make bots here' }));
    const managers = () => group().getByRole('radio', { name: /Managers only/ });

    it('is staged with the draft and sent with Confirm', async () => {
      expect(group().getByRole('radio', { name: /Members/ })).toBeChecked();
      expect(confirm()).toBeDisabled();
      fireEvent.click(managers());
      expect(managers()).toBeChecked();
      expect(mutate).not.toHaveBeenCalled();
      fireEvent.click(confirm());
      await waitFor(() => expect(mutate).toHaveBeenCalledOnce());
      expect(mutate.mock.calls[0][0].edits).toMatchObject({ bot_makers: 'managers', access_revision: 7 });
    });

    it('is absent while workspace bots are off', () => {
      saved.workspaceBots = false;
      refresh();
      expect(screen.queryByText('Who can make bots here')).toBeNull();
    });
  });

  describe('calls from other workspaces', () => {
    beforeEach(() => {
      saved.workspaceBots = true;
      refresh();
    });
    const calls = () => screen.getByRole('switch', { name: /Calls from other workspaces/ });

    it('reads off from a server that does not say', () => {
      expect(calls()).not.toBeChecked();
      expect(confirm()).toBeDisabled();
    });

    it('is staged with the draft and sent with Confirm', async () => {
      fireEvent.click(calls());
      expect(calls()).toBeChecked();
      expect(mutate).not.toHaveBeenCalled();
      fireEvent.click(confirm());
      await waitFor(() => expect(mutate).toHaveBeenCalledOnce());
      expect(mutate.mock.calls[0][0].edits).toMatchObject({ bot_outside_calls: true, access_revision: 7 });
    });

    it('turned back leaves nothing to save', () => {
      saved.botOutsideCalls = true;
      refresh();
      expect(calls()).toBeChecked();
      fireEvent.click(calls());
      expect(confirm()).toBeEnabled();
      fireEvent.click(calls());
      expect(confirm()).toBeDisabled();
    });

    it('shows a member its state without letting them change it', () => {
      saved.manager = false;
      saved.botOutsideCalls = true;
      refresh();
      expect(calls()).toBeChecked();
      expect(calls()).toBeDisabled();
    });

    it('is absent while workspace bots are off', () => {
      saved.workspaceBots = false;
      refresh();
      expect(screen.queryByRole('switch', { name: /Calls from other workspaces/ })).toBeNull();
    });
  });

  describe('who may change the bot settings', () => {
    beforeEach(() => {
      saved.workspaceBots = true;
    });
    const calls = () => screen.getByRole('switch', { name: /Calls from other workspaces/ });
    const managers = () => {
      const group = screen.queryByRole('radiogroup', { name: 'Who can make bots here' });
      return group && within(group).getByRole('radio', { name: /Managers only/ });
    };
    const as = (manager: boolean, canSetBots: boolean | undefined) => {
      saved.manager = manager;
      saved.canSetBots = canSetBots;
      refresh();
    };

    it('leaves a member reading both', () => {
      as(false, false);
      expect(managers()).toBeNull();
      expect(calls()).toBeDisabled();
      expect(screen.queryByRole('button', { name: 'Confirm changes' })).toBeNull();
    });

    it('lets an admin who is not a manager save only the bot fields', async () => {
      as(false, true);
      expect(screen.queryByLabelText('Name')).toBeNull();
      expect(screen.queryByLabelText('Add someone by email')).toBeNull();
      fireEvent.click(managers()!);
      fireEvent.click(calls());
      fireEvent.click(confirm());
      await waitFor(() => expect(mutate).toHaveBeenCalledOnce());
      expect(mutate.mock.calls[0][0]).toEqual({ bots: { bot_makers: 'managers', bot_outside_calls: true } });
    });

    it('falls back to the manager check on an older server', () => {
      as(false, undefined);
      expect(managers()).toBeNull();
      expect(calls()).toBeDisabled();
      as(true, undefined);
      expect(managers()).not.toBeNull();
      expect(calls()).toBeEnabled();
    });

    it("sends a manager's in the one revision-checked save with everything else", async () => {
      as(true, true);
      fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Renamed' } });
      fireEvent.click(managers()!);
      fireEvent.click(calls());
      fireEvent.click(confirm());
      await waitFor(() => expect(confirm()).toBeDisabled());
      expect(mutate).toHaveBeenCalledOnce();
      expect(mutate.mock.calls[0][0]).toEqual({
        edits: expect.objectContaining({ name: 'Renamed', bot_makers: 'managers', bot_outside_calls: true, access_revision: 7 }),
      });
    });

    it('keeps the whole draft when that save is refused', async () => {
      as(true, true);
      mutate.mockRejectedValueOnce({ response: { status: 409, data: { detail: { type: 'workspace_folder_moving' } } } });
      fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Renamed' } });
      fireEvent.click(calls());
      fireEvent.click(confirm());
      expect(await screen.findByText(/folder is being moved/)).toBeVisible();
      expect(calls()).toBeChecked();
      expect(screen.getByLabelText('Name')).toHaveValue('Renamed');
    });
  });
});
