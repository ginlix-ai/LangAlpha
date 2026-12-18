import { fireEvent, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import { SharedSection } from '../SharedSection';

const api = vi.hoisted(() => ({
  saveWorkspaceEdits: vi.fn(),
  transferAndLeave: vi.fn(),
  getMembers: vi.fn(),
  deleteWorkspace: vi.fn(),
  removeMember: vi.fn(),
}));

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'me' } }) }));
vi.mock('@/hooks/useAccount', () => ({ useAccount: () => ({ organizationName: 'Northfield', organizationLabel: 'Northfield', teams: [] }) }));
vi.mock('@/hooks/useSharedWorkspaces', async (load) => ({
  ...await load<typeof import('@/hooks/useSharedWorkspaces')>(),
  useSharedEntry: () => null,
  useWorkspaceAudience: () => ({ teams: [], listed: [] }),
}));
vi.mock('@/components/sharedWorkspaces/useWorkspaceDriveSpaces', () => ({ useWorkspaceDriveSpaces: () => ({ files: [] }) }));
vi.mock('@/api/sharedWorkspaces', () => api);
vi.mock('../../../utils/api', () => api);

function gallery(canManage = true, listed = true, candidates = false) {
  api.getMembers.mockResolvedValue({
    workspace_id: 'w', name: 'Lab', description: 'Research', everyone: false, access_revision: 3,
    you: { role: canManage ? 'manager' : 'member', can_manage: canManage, listed },
    members: candidates ? [
      { user_id: 'b', role: 'member', name: 'Bob', email: 'bob@example.org', active: true },
      { user_id: 'c', role: 'member', name: 'Carol', active: false },
    ] : [],
    member_context: {}, teams: [], sharing: 'managers',
  });
  const onSelect = vi.fn();
  renderWithProviders(
    <SharedSection
      data={{ can_create: true, workspaces: [{
        workspace: { workspace_id: 'w', name: 'Lab', description: 'Research', is_home: false },
        shared: {
          member_count: 8, avatars: [{ user_id: 'a', name: 'Alice', email: null, avatar_url: null }],
          can_manage: canManage, listed, everyone: !listed, role: 'member', created_by: null,
          sharing: 'managers', can_share_out: false, can_change_links: false, member_bots: false,
        },
      }] }}
      query=""
      now={Date.now()}
      onWorkspaceSelect={onSelect}
    />,
  );
  return { onSelect, user: userEvent.setup(), card: screen.getByRole('button', { name: 'Lab' }) };
}

const button = (name: string) => screen.getByRole('button', { name });
const item = (name: string) => screen.findByRole('menuitem', { name });

describe('shared gallery card actions', () => {
  beforeEach(() => vi.clearAllMocks());

  it('renders the list preview without loading workspace details', () => {
    gallery();
    expect(screen.getByText('8 people')).toBeVisible();
    expect(screen.getByText('+7')).toBeVisible();
    expect(api.getMembers).not.toHaveBeenCalled();
  });

  it('opens on a normal click and keeps menu clicks out of navigation', async () => {
    const { onSelect, user, card } = gallery();
    await user.click(card);
    expect(onSelect).toHaveBeenCalledWith('w', 'Lab', undefined);
    await user.click(button('Options for Lab'));
    const edit = await item('Edit workspace');
    expect(screen.queryByRole('menuitem', { name: 'People' })).toBeNull();
    await user.click(edit);
    const purpose = await screen.findByLabelText(/What it's for/);
    expect(button('Confirm changes')).toBeDisabled();
    expect(screen.getByLabelText('Name')).toHaveValue('Lab');
    expect(screen.getByLabelText('Add someone by email')).toBeVisible();
    await user.clear(purpose);
    await user.type(purpose, 'Reports');
    await user.click(button('Confirm changes'));
    expect(api.saveWorkspaceEdits).toHaveBeenCalledExactlyOnceWith('w', expect.objectContaining({ description: 'Reports' }));
    expect(onSelect).toHaveBeenCalledOnce();
  });

  it('lets the server check Leave when another manager’s status is unknown', async () => {
    const { user } = gallery();
    api.getMembers.mockResolvedValue({
      workspace_id: 'w', name: 'Lab', you: { role: 'manager', listed: true },
      members: [{ user_id: 'other', role: 'manager', active: null }],
    });
    await user.click(button('Options for Lab'));
    await user.click(await item('Leave workspace'));
    await user.click(await screen.findByRole('button', { name: 'Leave' }));
    expect(api.removeMember).toHaveBeenCalledWith('w', 'me');
  });

  it('requires a last manager to select an active successor and transfers in one request', async () => {
    const { user } = gallery(true, true, true);
    await user.click(button('Options for Lab'));
    await user.click(await item('Leave workspace'));
    const choose = await screen.findByRole('combobox', { name: /New manager/ });
    expect(screen.queryByRole('option', { name: /Carol/ })).toBeNull();
    expect(button('Transfer and leave')).toBeDisabled();
    await user.selectOptions(choose, 'b');
    await user.click(button('Transfer and leave'));
    expect(api.transferAndLeave).toHaveBeenCalledExactlyOnceWith('w', 'b', 3);
    expect(api.removeMember).not.toHaveBeenCalled();
  });

  it('offers the only manager a way to add people or separately confirm deletion', async () => {
    const { user } = gallery();
    await user.click(button('Options for Lab'));
    await user.click(await item('Leave workspace'));
    await screen.findByText('You’re the last manager');
    expect(screen.queryByRole('button', { name: 'Leave' })).toBeNull();
    await user.click(button('Delete workspace'));
    expect(screen.getByText(/Delete Lab for everyone/)).toBeVisible();
    expect(api.deleteWorkspace).not.toHaveBeenCalled();
    await user.click(button('Cancel'));
    await user.click(button('Options for Lab'));
    await user.click(await item('Leave workspace'));
    await user.click(await screen.findByRole('button', { name: 'Add people' }));
    await waitFor(() => expect(screen.getByLabelText('Add someone by email')).toHaveFocus());
  });

  it('requires explicit confirmation before deleting from the context menu', async () => {
    const { onSelect, user, card } = gallery();
    fireEvent.contextMenu(card);
    await user.click(await item('Delete workspace'));
    expect(screen.getByText(/Delete Lab for everyone/)).toBeVisible();
    await user.click(button('Cancel'));
    expect(api.deleteWorkspace).not.toHaveBeenCalled();
    await user.click(button('Options for Lab'));
    await user.click(await item('Delete workspace'));
    await user.click(button('Delete'));
    expect(api.deleteWorkspace).toHaveBeenCalledExactlyOnceWith('w');
    expect(onSelect).not.toHaveBeenCalled();
  });

  it('lets a listed member leave without offering edit or delete', async () => {
    const { onSelect, user, card } = gallery(false);
    fireEvent.contextMenu(card);
    expect(await item('People')).toBeVisible();
    expect(screen.queryByRole('menuitem', { name: /Edit|Delete/ })).toBeNull();
    await user.click(await item('Leave workspace'));
    expect(api.removeMember).not.toHaveBeenCalled();
    await user.click(await screen.findByRole('button', { name: 'Leave' }));
    await waitFor(() => expect(api.removeMember).toHaveBeenCalledExactlyOnceWith('w', 'me'));
    expect(onSelect).not.toHaveBeenCalled();
    expect(api.deleteWorkspace).not.toHaveBeenCalled();
  });

  it('does not offer leave for inherited access, even to a manager', async () => {
    const { user } = gallery(true, false);
    await user.click(button('Options for Lab'));
    expect(await item('Edit workspace')).toBeVisible();
    expect(await item('Delete workspace')).toBeVisible();
    expect(screen.queryByRole('menuitem', { name: 'Leave workspace' })).toBeNull();
  });
});
