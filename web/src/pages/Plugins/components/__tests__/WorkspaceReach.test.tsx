import { beforeEach, describe, expect, it, vi } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { renderWithProviders } from '@/test/utils';

const api = vi.hoisted(() => ({
  saveWorkspaceSelection: vi.fn(async () => {}),
}));
vi.mock('@/pages/ChatAgent/utils/api', async (original) => ({
  ...(await original<typeof import('@/pages/ChatAgent/utils/api')>()),
  ...api,
}));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

import { toast } from '@/components/ui/use-toast';
import { WorkspaceReach } from '../WorkspaceReach';

const three = [
  { id: 'a', name: 'Alpha', usedAt: '2026-01-01' },
  { id: 'b', name: 'Beta', usedAt: '2026-03-01' },
  { id: 'c', name: 'Gamma', usedAt: '2026-02-01' },
];
const many = Array.from({ length: 40 }, (_, i) => ({
  id: `w${i}`,
  name: `${i % 2 ? 'Earnings' : 'Macro'} ${i}`,
}));
const HOME = { id: 'home', name: 'Home' };

type Props = Partial<Parameters<typeof WorkspaceReach>[0]>;
const draw = (props: Props = {}) =>
  renderWithProviders(
    <WorkspaceReach kind="server" name="linear" workspaces={three} newWorkspacesOn off={null} {...props} />,
  );

const boxes = () => within(screen.getByRole('group', { name: 'Workspaces' })).getAllByRole('checkbox');
const names = () => boxes().map((box) => box.closest('label')!.textContent);
const all = () => screen.getByRole('radio', { name: /All workspaces/ });
const some = () => screen.getByRole('radio', { name: 'Only the ones I choose' });
const fresh = () => screen.getByRole('checkbox', { name: 'New workspaces too' });
const save = () => screen.getByRole('button', { name: 'Save' });

beforeEach(() => vi.clearAllMocks());

describe('WorkspaceReach: what is saved', () => {
  it('reads on everywhere as All workspaces, with nothing to save', () => {
    draw();
    expect(all()).toBeChecked();
    expect(screen.getByTestId('reach-summary')).toHaveTextContent('All');
    expect(screen.queryByRole('button', { name: 'Save' })).toBeNull();
  });

  it('reads on in all of them but not in new ones as a choice', () => {
    draw({ newWorkspacesOn: false });
    expect(some()).toBeChecked();
    expect(fresh()).not.toBeChecked();
    expect(screen.getByTestId('reach-summary')).toHaveTextContent('3 of 3');
  });

  it('leads with the chosen, then the recently used, Home first in each', () => {
    draw({ disabledWorkspaceIds: ['b', 'c', 'home'], home: HOME });
    expect(names()).toEqual(['Alpha', 'Home', 'Beta', 'Gamma']);
  });

  it('keeps a row in its place while it is ticked', async () => {
    draw({ disabledWorkspaceIds: ['b', 'c'] });
    await userEvent.click(screen.getByRole('checkbox', { name: 'Gamma' }));
    expect(names()).toEqual(['Alpha', 'Beta', 'Gamma']);
  });

  it('offers no choice while it is off for the account', () => {
    draw({ off: 'self' });
    expect(screen.getByText(/linear is off everywhere/)).toBeInTheDocument();
    expect(screen.queryByRole('radio')).toBeNull();
  });
});

describe('WorkspaceReach: saving', () => {
  it('writes one choice in one save, new workspaces included', async () => {
    draw();
    await userEvent.click(some());
    // Nothing is picked yet, and off everywhere is the page's own switch.
    expect(save()).toBeDisabled();
    expect(screen.getByText('Choose at least one workspace.')).toBeInTheDocument();
    expect(api.saveWorkspaceSelection).not.toHaveBeenCalled();

    await userEvent.click(screen.getByRole('checkbox', { name: 'Alpha' }));
    await userEvent.click(save());
    await waitFor(() =>
      expect(api.saveWorkspaceSelection.mock.calls).toEqual([
        ['server', 'linear', { workspaces: { b: false, c: false }, new_workspaces: false }],
      ]),
    );
    expect(await screen.findByText('Saved.')).toBeInTheDocument();
  });

  it('may be left with none where the page has no switch', async () => {
    // An organization's skill: the member can only turn it off by workspace.
    draw({ hasSwitch: false });
    await userEvent.click(some());
    expect(screen.queryByText('Choose at least one workspace.')).toBeNull();
    expect(save()).toBeEnabled();
  });

  it('clears every deny when it goes back to all', async () => {
    draw({ disabledWorkspaceIds: ['b', 'home'], home: HOME, newWorkspacesOn: false });
    await userEvent.click(all());
    await userEvent.click(save());
    await waitFor(() =>
      expect(api.saveWorkspaceSelection.mock.calls).toEqual([
        ['server', 'linear', { workspaces: { home: true, b: true }, new_workspaces: true }],
      ]),
    );
  });

  it('saves a built-in and a skill as what they are, naming only what changed', async () => {
    const { unmount } = draw({ kind: 'builtin', name: 'macro', newWorkspacesOn: false });
    await userEvent.click(fresh());
    await userEvent.click(save());
    await waitFor(() =>
      expect(api.saveWorkspaceSelection).toHaveBeenCalledWith('builtin', 'macro', { new_workspaces: true }),
    );
    unmount();

    draw({ kind: 'skill', name: 'dcf', disabledWorkspaceIds: ['a'] });
    await userEvent.click(screen.getByRole('checkbox', { name: 'Alpha' }));
    await userEvent.click(save());
    await waitFor(() =>
      expect(api.saveWorkspaceSelection).toHaveBeenCalledWith('skill', 'dcf', { workspaces: { a: true } }),
    );
  });

  it('keeps what failed on the page to save again', async () => {
    api.saveWorkspaceSelection.mockRejectedValueOnce(new Error('offline'));
    draw({ disabledWorkspaceIds: ['a'] });
    await userEvent.click(screen.getByRole('checkbox', { name: 'Alpha' }));
    await userEvent.click(save());
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(expect.objectContaining({ title: "Couldn't save your choice" })),
    );
    expect(save()).toBeEnabled();
    expect(screen.queryByText('Saved.')).toBeNull();
  });

  it('keeps the choice on the page when the list could not be read again', async () => {
    const { queryClient } = draw({ disabledWorkspaceIds: ['a'] });
    // The invalidation reads through the same call, without asking to be told.
    vi.spyOn(queryClient, 'refetchQueries').mockImplementation(async (_filters, options) => {
      if (options?.throwOnError) throw new Error('offline');
    });
    await userEvent.click(screen.getByRole('checkbox', { name: 'Alpha' }));
    await userEvent.click(save());
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({ title: "Saved, but this page couldn't refresh" }),
      ),
    );
    expect(screen.getByRole('checkbox', { name: 'Alpha' })).toBeChecked();
    expect(save()).toBeEnabled();
    expect(screen.queryByText('Saved.')).toBeNull();
  });

  it('keeps the choice on the page when the read waits for a connection', async () => {
    const { queryClient } = draw({ disabledWorkspaceIds: ['a'] });
    vi.spyOn(queryClient, 'getQueryState').mockReturnValue({ fetchStatus: 'paused' } as never);
    await userEvent.click(screen.getByRole('checkbox', { name: 'Alpha' }));
    await userEvent.click(save());
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({ title: "Saved, but this page couldn't refresh" }),
      ),
    );
    expect(save()).toBeEnabled();
    expect(screen.queryByText('Saved.')).toBeNull();
  });

  it('sends nothing for a switch put back, so an edit made elsewhere stays', async () => {
    const props = { kind: 'server', name: 'linear', newWorkspacesOn: true, off: null } as const;
    const { rerender } = draw({ disabledWorkspaceIds: ['c'] });
    await userEvent.click(screen.getByRole('checkbox', { name: 'Beta' }));
    await userEvent.click(screen.getByRole('checkbox', { name: 'Beta' }));
    await userEvent.click(screen.getByRole('checkbox', { name: 'Alpha' }));
    rerender(<WorkspaceReach {...props} disabledWorkspaceIds={['b', 'c']} workspaces={three} />);
    await userEvent.click(save());
    await waitFor(() =>
      expect(api.saveWorkspaceSelection.mock.calls).toEqual([
        ['server', 'linear', { workspaces: { a: false } }],
      ]),
    );
  });

  it('leaves a workspace that joins the list mid-edit as it is saved', async () => {
    const props = { kind: 'server', name: 'linear', newWorkspacesOn: true, off: null } as const;
    const { rerender } = draw({ disabledWorkspaceIds: ['b'] });
    await userEvent.click(screen.getByRole('checkbox', { name: 'Beta' }));
    await userEvent.click(screen.getByRole('checkbox', { name: 'Gamma' }));
    rerender(
      <WorkspaceReach {...props} disabledWorkspaceIds={['b']} workspaces={[...three, { id: 'd', name: 'Delta' }]} />,
    );
    expect(screen.getByRole('checkbox', { name: 'Delta' })).toBeChecked();
    await userEvent.click(save());
    await waitFor(() =>
      expect(api.saveWorkspaceSelection.mock.calls).toEqual([
        ['server', 'linear', { workspaces: { b: true, c: false } }],
      ]),
    );
  });

  it('does not undo a switch made elsewhere while the choice was open', async () => {
    const props = { kind: 'server', name: 'linear', newWorkspacesOn: true, off: null, workspaces: three } as const;
    const { rerender } = draw({ disabledWorkspaceIds: ['c'] });
    await userEvent.click(screen.getByRole('checkbox', { name: 'Gamma' }));
    // Beta goes off in another tab, and the list is read again.
    rerender(<WorkspaceReach {...props} disabledWorkspaceIds={['b', 'c']} />);
    expect(screen.getByRole('checkbox', { name: 'Beta' })).not.toBeChecked();
    await userEvent.click(save());
    await waitFor(() =>
      expect(api.saveWorkspaceSelection.mock.calls).toEqual([
        ['server', 'linear', { workspaces: { c: true } }],
      ]),
    );
  });

  it('drops the changes on Cancel', async () => {
    draw({ disabledWorkspaceIds: ['a'] });
    await userEvent.click(screen.getByRole('checkbox', { name: 'Alpha' }));
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(screen.getByRole('checkbox', { name: 'Alpha' })).not.toBeChecked();
    expect(some()).toHaveFocus();
  });
});

describe('WorkspaceReach: many workspaces', () => {
  it('offers a search only past eight', () => {
    draw({ disabledWorkspaceIds: ['a'] });
    expect(screen.queryByRole('searchbox')).toBeNull();
  });

  it('picks every match at once, and nothing the search hid', async () => {
    draw({ workspaces: many });
    await userEvent.click(some());
    await userEvent.type(screen.getByRole('searchbox', { name: 'Find a workspace' }), 'earnings');
    expect(screen.getByText('20 matches')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Select matches' }));
    expect(screen.getByTestId('reach-summary')).toHaveTextContent('20 of 40');
    await userEvent.clear(screen.getByRole('searchbox'));
    expect(boxes().filter((box) => (box as HTMLInputElement).checked)).toHaveLength(20);
  });

  it('says when no workspace has the name', async () => {
    draw({ workspaces: many, disabledWorkspaceIds: ['w1'] });
    await userEvent.type(screen.getByRole('searchbox'), 'zzz');
    expect(screen.getByText('No workspace by that name.')).toBeInTheDocument();
  });
});
