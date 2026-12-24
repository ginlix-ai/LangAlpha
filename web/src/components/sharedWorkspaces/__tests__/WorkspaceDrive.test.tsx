import { describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { WorkspaceDrive } from '../WorkspaceDrive';
import { CreateSharedWorkspaceDialog } from '../CreateSharedWorkspaceDialog';

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'me' } }) }));
const directory = vi.hoisted(() => vi.fn(async () => [
  { user_id: 'me', name: 'Myself', email: 'myself@example.org' },
  { user_id: '1', name: 'Maya Ma', email: 'maya@example.org' },
  { user_id: '2', name: 'Inactive', active: false, email: 'inactive@example.org' },
]));
vi.mock('@/api/sharedWorkspaces', () => ({ workspacePeople: directory }));

function dialog(done = vi.fn(), close = vi.fn()) {
  const client = new QueryClient();
  const tree = () => (
    <QueryClientProvider client={client}>
      <CreateSharedWorkspaceDialog open onClose={close} onCreated={done} />
    </QueryClientProvider>
  );
  const { rerender } = render(tree());
  fireEvent.change(screen.getByRole('textbox', { name: 'Name' }), { target: { value: 'Lab' } });
  return () => rerender(tree());
}

function chooseTeam(name: string) {
  const field = screen.getByRole('combobox', { name: /Teams/ });
  fireEvent.change(field, { target: { value: '@' + name } });
  fireEvent.keyDown(field, { key: 'Enter' });
}

const create = vi.hoisted(() => vi.fn());
const myTeams = vi.hoisted(() => vi.fn(() => [{ id: 'a', name: 'Research' }, { id: 'b', name: 'Trading' }]));
vi.mock('@/hooks/useAccount', () => ({
  useAccount: () => ({ organizationLabel: 'Northfield', teams: myTeams() }),
}));
const driveEnabled = vi.hoisted(() => vi.fn(() => true));
vi.mock('@/hooks/useFeatures', () => ({ useFeatureEnabled: driveEnabled }));
const creating = vi.hoisted(() => vi.fn(() => false));
vi.mock('@/hooks/useSharedWorkspaces', () => ({
  useCreateSharedWorkspace: () => ({ mutateAsync: create, isPending: creating() }),
}));
const driveSpaces = vi.hoisted(() => vi.fn(() => ({ data: [
  { id: '4', kind: 'org', team_id: null, name: 'Northfield', purpose: 'files' },
  { id: '1', kind: 'personal', name: 'Private', purpose: 'files' },
  { id: '5', kind: 'team', team_id: 'a', name: 'Research', purpose: 'files' },
  { id: '2', kind: 'team', team_id: 'b', name: 'Trading', purpose: 'files' },
  { id: '3', kind: 'team', name: 'Handbook', purpose: 'knowledge' },
] })));
vi.mock('@/hooks/useDrive', () => ({ useDriveSpaces: driveSpaces }));

describe('Drive access in a shared workspace', () => {
  it('keeps Drive changes until discard is confirmed, even with an empty name', async () => {
    const close = vi.fn();
    dialog(vi.fn(), close);
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: '' } });
    fireEvent.change(screen.getByLabelText('Access to Northfield'), { target: { value: 'read' } });
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    fireEvent.click(await screen.findByRole('button', { name: 'Keep editing' }));
    expect(close).not.toHaveBeenCalled();
    expect(screen.getByLabelText('Access to Northfield')).toHaveValue('read');
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    fireEvent.click(await screen.findByRole('button', { name: 'Discard changes' }));
    expect(close).toHaveBeenCalledOnce();
    expect(screen.getByLabelText('Access to Northfield')).toHaveValue('write');
  });

  it('requires an explicit decision when a team disappears but its Drive is still listed', () => {
    const files = driveSpaces().data;
    driveSpaces.mockReturnValue({ data: [] });
    const refresh = dialog();
    chooseTeam('Research');
    driveSpaces.mockReturnValue({ data: files });
    refresh();
    expect(screen.getByLabelText('Access to Research')).toHaveValue('write');
    myTeams.mockReturnValue([{ id: 'b', name: 'Trading' }]);
    try {
      refresh();
      chooseTeam('Trading');
      const access = screen.getByLabelText('Access to Research');
      expect(access).toHaveValue('choose');
      expect(screen.getByRole('button', { name: 'Create' })).toBeDisabled();
      fireEvent.change(access, { target: { value: 'read' } });
      expect(access).toHaveValue('read');
      expect(screen.getByRole('button', { name: 'Create' })).toBeEnabled();
    } finally {
      myTeams.mockReset();
      driveSpaces.mockReset();
    }
  });

  it('closes a pristine draft immediately', () => {
    const close = vi.fn();
    dialog(vi.fn(), close);
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: '' } });
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(close).toHaveBeenCalledOnce();
  });

  it('blocks creation and offers a retry when the Drive defaults are unknown', async () => {
    const retry = vi.fn();
    await driveSpaces.withImplementation(() => ({ data: [], isError: true, refetch: retry }), async () => {
      dialog();
      expect(screen.getByRole('button', { name: 'Create' })).toBeDisabled();
      fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
      expect(retry).toHaveBeenCalledOnce();
      expect(screen.getByLabelText('Name')).toHaveValue('Lab');
    });
  });

  it('keeps a large invitation list editable until it fits the create limit', () => {
    dialog();
    const input = screen.getByRole('combobox', { name: 'People' });
    const emails = Array.from({ length: 51 }, (_, i) => 'guest' + i + '@example.org');
    fireEvent.paste(input, { clipboardData: { getData: () => emails.join(',') } });
    expect(screen.getByText('Add at most 50 people at once.')).toBeVisible();
    expect(screen.getByRole('button', { name: 'Create' })).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: 'Remove guest0@example.org' }));
    expect(screen.getByRole('button', { name: 'Create' })).toBeEnabled();
  });

  it('retries a failed people search with the same query', async () => {
    directory.mockRejectedValueOnce(new Error('Unavailable'));
    dialog();
    const input = screen.getByRole('combobox', { name: 'People' });
    fireEvent.change(input, { target: { value: '@maya' } });
    fireEvent.click(await screen.findByRole('button', { name: 'Retry' }));
    const result = await screen.findByText('Maya Ma');
    expect(input).toHaveValue('@maya');
    fireEvent.click(result);
    expect(screen.getByRole('button', { name: 'Remove maya@example.org' })).toBeInTheDocument();
  });

  it('accepts typed addresses when the directory is down', async () => {
    directory.mockRejectedValueOnce(new Error('Unavailable'));
    create.mockResolvedValueOnce({});
    dialog();
    fireEvent.change(screen.getByRole('combobox', { name: 'People' }), { target: { value: 'maya@example.org' } });
    await screen.findByRole('button', { name: 'Retry' });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(create).toHaveBeenLastCalledWith(expect.objectContaining({
      members: ['maya@example.org'],
    })));
  });

  it('keeps Create linked to the form outside the scrolling fields', () => {
    dialog();
    const submit = screen.getByRole('button', { name: 'Create' });
    const form = screen.getByRole('textbox', { name: 'Name' }).closest('form')!;
    expect(form.parentElement).not.toContainElement(submit);
    expect(submit).toHaveProperty('form', form);
  });

  it('defaults organization and selected team files to write, and leaves a manual Drive off', async () => {
    create.mockResolvedValueOnce({});
    dialog();
    expect(screen.getByRole('combobox', { name: 'Access to Northfield' })).toHaveValue('write');
    chooseTeam('res');
    expect(screen.getByRole('combobox', { name: 'Access to Research' })).toHaveValue('write');
    fireEvent.change(screen.getByRole('combobox', { name: 'Add team Drive' }), { target: { value: '2' } });
    expect(screen.getByRole('combobox', { name: 'Access to Trading' })).toHaveValue('off');
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(create).toHaveBeenLastCalledWith(expect.objectContaining({
      drive: [{ space_id: '4', writable: true }, { space_id: '5', writable: true }],
    })));
  });

  it.each(['manual', 'suggested'])('keeps a missing %s Drive and blocks creation until restored or removed', (origin) => {
    const data = driveSpaces().data.filter((space) => space.team_id !== 'a');
    const refresh = dialog();
    if (origin === 'manual') {
      fireEvent.change(screen.getByLabelText('Add team Drive'), { target: { value: '5' } });
      fireEvent.change(screen.getByLabelText('Access to Research'), { target: { value: 'read' } });
    } else chooseTeam('res');
    const submit = screen.getByRole('button', { name: 'Create' });
    const access = () => screen.getByLabelText('Access to Research');
    const mode = origin === 'manual' ? 'read' : 'write';
    driveSpaces.withImplementation(() => ({ data }), () => {
      refresh();
      expect(access()).toHaveValue(mode);
      expect(screen.getByText(/This Drive is unavailable/)).toBeVisible();
      expect(submit).toBeDisabled();
    });
    refresh();
    expect(access()).toHaveValue(mode);
    expect(submit).toBeEnabled();
    driveSpaces.withImplementation(() => ({ data }), () => {
      refresh();
      fireEvent.change(access(), { target: { value: 'off' } });
      expect(screen.queryByLabelText('Access to Research')).toBeNull();
      expect(submit).toBeEnabled();
    });
  });

  it('connects a sole team Drive without inviting the team', async () => {
    const data = driveSpaces().data.filter((space) => space.team_id !== 'b');
    await driveSpaces.withImplementation(() => ({ data }), async () => {
      create.mockResolvedValueOnce({});
      dialog();
      expect(screen.queryByLabelText('Access to Research')).toBeNull();
      fireEvent.change(screen.getByLabelText('Add team Drive'), { target: { value: '5' } });
      const access = screen.getByLabelText('Access to Research');
      expect(access).toHaveValue('off');
      expect(screen.queryByLabelText('Add team Drive')).toBeNull();
      fireEvent.change(access, { target: { value: 'read' } });
      fireEvent.click(screen.getByRole('button', { name: 'Create' }));
      await waitFor(() => expect(create).toHaveBeenLastCalledWith({
        name: 'Lab', everyone: false, members: [],
        drive: [{ space_id: '4', writable: true }, { space_id: '5', writable: false }],
      }));
    });
  });

  it('keeps explicit choices when adding teams and omits removed teams at submission', async () => {
    create.mockResolvedValueOnce({});
    dialog();
    fireEvent.change(screen.getByRole('combobox', { name: 'Access to Northfield' }), { target: { value: 'off' } });
    chooseTeam('res');
    fireEvent.change(screen.getByRole('combobox', { name: 'Access to Research' }), { target: { value: 'read' } });
    chooseTeam('tra');
    fireEvent.click(screen.getByRole('button', { name: 'Remove Trading' }));
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(create).toHaveBeenLastCalledWith(expect.objectContaining({
      team_ids: ['a'], drive: [{ space_id: '5', writable: false }],
    })));
  });

  it('does not grant cached spaces when Drive is disabled', async () => {
    driveEnabled.mockReturnValue(false);
    try {
      create.mockResolvedValueOnce({});
      dialog();
      chooseTeam('res');
      expect(screen.queryByText('Drive access')).toBeNull();
      fireEvent.click(screen.getByRole('button', { name: 'Create' }));
      await waitFor(() => expect(create).toHaveBeenLastCalledWith({
        name: 'Lab', everyone: false, team_ids: ['a'], members: [],
      }));
    } finally {
      driveEnabled.mockReturnValue(true);
    }
  });

  it('locks the draft while creating and drops a warning if the submitted Drives change', async () => {
    let reject!: (err: unknown) => void;
    create.mockReturnValueOnce(new Promise((_, fail) => { reject = fail; }));
    const refresh = dialog();
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    creating.withImplementation(() => true, () => {
      refresh();
      expect(screen.getByLabelText('Name')).toBeDisabled();
      expect(screen.getByRole('switch')).toBeDisabled();
    });
    refresh();
    reject({ response: { data: { detail: {
      type: 'drive_warning', confirmation: 'key', spaces: [{ name: 'Northfield', writable: true }],
    } } } });
    await screen.findByRole('button', { name: /Allow access/ });
    driveSpaces.withImplementation(() => ({ data: [] }), () => {
      refresh();
      expect(screen.queryByRole('button', { name: /Allow access/ })).toBeNull();
    });
    refresh();
    expect(screen.queryByRole('button', { name: /Allow access/ })).toBeNull();
  });

  it('retries the same selection only after confirmation', async () => {
    const done = vi.fn();
    create.mockRejectedValueOnce({ response: { data: { detail: {
      type: 'drive_warning', confirmation: 'confirm', spaces: [{ name: 'Trading', writable: true }],
    } } } }).mockResolvedValueOnce({});
    dialog(done);
    fireEvent.change(screen.getByRole('combobox', { name: 'Access to Northfield' }), { target: { value: 'off' } });
    fireEvent.change(screen.getByRole('combobox', { name: 'Add team Drive' }), { target: { value: '2' } });
    expect(screen.queryByText('Private')).toBeNull();
    expect(screen.queryByText('Handbook')).toBeNull();
    const picker = screen.getByRole('combobox', { name: 'Access to Trading' });
    expect(picker).toHaveValue('off');
    fireEvent.change(picker, { target: { value: 'write' } });
    chooseTeam('res');
    fireEvent.change(screen.getByRole('combobox', { name: 'Access to Research' }), { target: { value: 'off' } });
    fireEvent.click(screen.getByRole('button', { name: /Create/ }));
    const confirm = await screen.findByRole('button', { name: /Allow access/ });
    expect(done).not.toHaveBeenCalled();
    fireEvent.click(confirm);
    await waitFor(() => expect(done).toHaveBeenCalledOnce());
    expect(create).toHaveBeenLastCalledWith(expect.objectContaining({
      team_ids: ['a'], drive: [{ space_id: '2', writable: true }], drive_confirmation: 'confirm',
    }));
  });

  it.each([true, false])('respects the pending address selection on batch paste (selected %s)', async (selected) => {
    create.mockResolvedValueOnce({});
    dialog();
    const input = screen.getByRole('combobox', { name: 'People' }) as HTMLInputElement;
    const address = 'alice@example.org';
    fireEvent.change(input, { target: { value: address } });
    input.setSelectionRange(selected ? 0 : address.length, address.length);
    const pasted = ['bob@example.org', 'carol@example.org'];
    fireEvent.paste(input, { clipboardData: { getData: () => pasted.join(', ') } });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(create).toHaveBeenLastCalledWith(expect.objectContaining({
      members: selected ? pasted : [address, ...pasted],
    })));
  });

  it('keeps a typed address when a different email contains it', async () => {
    create.mockResolvedValueOnce({});
    dialog();
    const people = screen.getByRole('combobox', { name: 'People' });
    fireEvent.change(people, { target: { value: ' aya@e' } });
    expect(people).toHaveValue(' aya@e');
    fireEvent.change(people, { target: { value: 'aya@example.org' } });
    await screen.findByText('Maya Ma');
    fireEvent.keyDown(people, { key: 'Enter' });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(create).toHaveBeenLastCalledWith(expect.objectContaining({
      members: ['aya@example.org'],
    })));
  });

  it('adds multiple teams, hides removed defaults, and finds people with @', async () => {
    create.mockResolvedValueOnce({});
    dialog();
    chooseTeam('REs');
    expect(screen.getByRole('combobox', { name: 'Access to Research' })).toHaveValue('write');
    expect(screen.queryByRole('combobox', { name: 'Access to Trading' })).toBeNull();
    chooseTeam('tra');
    fireEvent.change(screen.getByRole('combobox', { name: 'Access to Trading' }), { target: { value: 'read' } });
    fireEvent.click(screen.getByRole('button', { name: 'Remove Trading' }));
    expect(screen.queryByRole('combobox', { name: 'Access to Trading' })).toBeNull();
    chooseTeam('tra');
    const people = screen.getByRole('combobox', { name: 'People' });
    fireEvent.change(people, { target: { value: '@' } });
    // jsdom has no layout. Radix hides detached anchors, so check the
    // combobox relationship and that the popup lives outside the form.
    const list = await screen.findByRole('listbox', { hidden: true });
    const match = screen.getByText('Maya Ma').closest('[role="option"]')!;
    expect(people).toHaveAttribute('aria-activedescendant', match.id);
    expect(people.closest('form')).not.toContainElement(list);
    expect(list).toHaveAttribute('id', people.getAttribute('aria-controls'));
    expect(screen.queryByText('Myself')).toBeNull();
    expect(screen.queryByText('Inactive')).toBeNull();
    fireEvent.change(people, { target: { value: '@ma' } });
    fireEvent.keyDown(people, { key: 'Enter' });
    fireEvent.change(people, { target: { value: 'lee@example.org' } });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));
    await waitFor(() => expect(create).toHaveBeenLastCalledWith({
      name: 'Lab', everyone: false, team_ids: ['a', 'b'], members: ['maya@example.org', 'lee@example.org'],
      drive: [{ space_id: '4', writable: true }, { space_id: '5', writable: true }, { space_id: '2', writable: true }],
    }));
  });

  it('browses unselected teams and dismisses an unmatched team without creating', () => {
    dialog();
    const field = screen.getByRole('combobox', { name: /Teams/ });
    fireEvent.focus(field);
    const list = screen.getByRole('listbox', { hidden: true });
    expect(field.closest('form')).not.toContainElement(list);
    expect(list).toHaveTextContent('Research');
    expect(list).toHaveTextContent('Trading');
    list.scrollTop = 100;
    fireEvent.change(field, { target: { value: '@' } });
    expect(list.scrollTop).toBe(0);
    fireEvent.keyDown(field, { key: 'ArrowDown' });
    fireEvent.keyDown(field, { key: 'Enter' });
    expect(screen.getByRole('button', { name: 'Remove Trading' })).toBeVisible();
    expect(field).toHaveValue('');
    fireEvent.change(field, { target: { value: '@' } });
    expect(screen.getByRole('listbox', { hidden: true })).toHaveTextContent('Research');
    expect(screen.getByRole('listbox', { hidden: true })).not.toHaveTextContent('Trading');
    fireEvent.change(field, { target: { value: '@unknown' } });
    expect(screen.getByText('No matching teams.')).toBeInTheDocument();
    expect(fireEvent.keyDown(field, { key: 'Enter' })).toBe(false);
    fireEvent.keyDown(field, { key: 'Escape' });
    expect(field).toHaveAttribute('aria-expanded', 'false');
    expect(screen.getByRole('textbox', { name: 'Name' })).toHaveValue('Lab');
  });

  it('dismisses the results without closing the draft or submitting it', async () => {
    dialog();
    const people = screen.getByRole('combobox', { name: 'People' });
    fireEvent.change(people, { target: { value: '@ma' } });
    await screen.findByText('Maya Ma');
    fireEvent.keyDown(people, { key: 'Escape' });
    await waitFor(() => expect(people).toHaveAttribute('aria-expanded', 'false'));
    expect(screen.getByRole('textbox', { name: 'Name' })).toHaveValue('Lab');
    expect(people).toHaveValue('@ma');
  });

  it('shows drift and lets a manager disconnect a space they no longer hold', () => {
    const grants = [{ space_id: '4', team_id: 'b', name: 'Analytics', writable: false, outside_team: true, grantor_has_access: false }];
    const change = vi.fn();
    const spaces = { files: [], failed: false, pending: false, retry: vi.fn() };
    render(<WorkspaceDrive draft={{}} spaces={spaces} grants={grants} connected={grants} canManage busy={false} onChange={change} />);
    expect(screen.getByText(/lost access/)).toBeVisible();
    expect(screen.getByText(/outside this team/)).toBeVisible();
    const picker = screen.getByRole('combobox', { name: 'Access to Analytics' });
    expect(picker).toHaveValue('read');
    expect(picker.querySelector('option[value="write"]')).toBeDisabled();
    fireEvent.change(picker, { target: { value: 'off' } });
    expect(change).toHaveBeenCalledWith({ '4': { origin: 'saved', writable: null } });
  });
});
