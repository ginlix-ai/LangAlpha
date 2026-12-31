/**
 * Removing a computer whose workspaces move to another one first: the default
 * wherever one can take them. The server moves them one at a time and then
 * removes the computer; the dialog follows that and may be closed meanwhile.
 */
import { afterEach, describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { ApiError } from '@/api/client';
import { runAuthResets } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';

vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'platform', isPlatformMode: true, APP_ENTRY_PATH: '/app' }));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));
import { toast } from '@/components/ui/use-toast';

vi.mock('../../utils/api', () => import('./computersDialogApi').then((m) => m.computersApi()));
vi.mock('../../hooks/useWorkspaceMove', async (original) => ({
  ...(await original<typeof import('../../hooks/useWorkspaceMove')>()),
  WORKSPACE_MOVE_POLL_MS: 20,
}));

import {
  deleteComputer,
  getComputerProviders,
  getComputerRemoval,
  getComputers,
  getComputerStorage,
  getHomePlacement,
  getHomeWorkspace,
  getWorkspace,
  getWorkspaceMove,
  getWorkspaces,
} from '../../utils/api';
import { DAYTONA_ONLY, LIVE_LIST, PRIMARY_ID, SECOND_ID, openDetails, openDialog as open, withSecond } from './computersDialogHarness';

const MOVE_ID = '6f0b2d8a-1c4e-4a7b-9e3d-5b8c2a1f7e64';
const HOME_ID = '9e2a7c41-5b3d-4f8e-a1c6-2d7b8e4f0a93';
const mockGetComputers = getComputers as Mock;
const mockDelete = deleteComputer as Mock;
const mockRemoval = getComputerRemoval as Mock;

const TITLE = 'Remove Second machine?';
const IDS = ['ws-1', 'ws-2'];

function removal(state: string, extra: Record<string, unknown> = {}) {
  return { state, move_id: MOVE_ID, moved: 0, to_move: 2, workspace_id: 'ws-1', workspace_name: 'Research', error: null, ...extra };
}

let client: ReturnType<typeof open>['queryClient'] | null = null;

async function openRemove(name = 'Second machine') {
  const user = userEvent.setup();
  const view = open();
  client = view.queryClient;
  await openDetails(user, name, 'Manage computer');
  await user.click(screen.getByRole('menuitem', { name: 'Remove' }));
  return { user, ...view, confirm: await screen.findByRole('dialog', { name: `Remove ${name}?` }) };
}

beforeEach(() => {
  vi.clearAllMocks();
  runAuthResets();
  mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2 }));
  (getComputerProviders as Mock).mockResolvedValue({ providers: DAYTONA_ONLY });
  (getWorkspaces as Mock).mockResolvedValue({
    workspaces: [
      { workspace_id: 'ws-1', name: 'Research', computer_id: SECOND_ID },
      { workspace_id: 'ws-2', name: 'Earnings', computer_id: SECOND_ID },
    ],
    total: 2,
  });
  (getComputerStorage as Mock).mockResolvedValue({ live: true, disk: null, workspaces: [], other_bytes: 0 });
  const home = { workspace_id: HOME_ID, name: 'Home', computer_id: PRIMARY_ID, status: 'running' };
  (getHomeWorkspace as Mock).mockResolvedValue(home);
  (getWorkspace as Mock).mockResolvedValue(home);
  (getWorkspaceMove as Mock).mockResolvedValue(null);
  (getHomePlacement as Mock).mockResolvedValue(null);
  mockDelete.mockResolvedValue({ key: null, files: null, token: null, workspaces_deleted: [], move_id: MOVE_ID });
  mockRemoval.mockResolvedValue(removal('moving_workspaces'));
});

// A removal still followed when its test ends would read the next test's answers.
afterEach(async () => {
  mockRemoval.mockResolvedValue(removal('removed'));
  await waitFor(() => expect(client?.isMutating() ?? 0).toBe(0));
  client = null;
});

describe('ComputersDialog: removing a computer, its workspaces moved first', () => {
  it('moves them by default, follows how far it is, and is done once the computer is gone', async () => {
    const { user, confirm } = await openRemove();
    expect(await within(confirm).findByRole('radio', { name: 'Move to Alpha Research' })).toBeChecked();
    // Nothing is deleted, so there is nothing to say was read.
    expect(within(confirm).queryByRole('checkbox', { name: /^I understand/ })).not.toBeInTheDocument();
    await user.click(within(confirm).getByRole('button', { name: 'Move and remove' }));

    expect(mockDelete).toHaveBeenCalledWith(SECOND_ID, expect.objectContaining({
      move: { to: PRIMARY_ID, workspaceIds: IDS, fromBackup: false }, deleteWorkspaces: [],
    }));
    expect(await within(confirm).findByText('Moving Research (1 of 2)')).toBeInTheDocument();
    // What a move put on the other computer's disk shows there too.
    const reread = vi.spyOn(client!, 'invalidateQueries');
    mockRemoval.mockResolvedValue(removal('moving_workspaces', { moved: 1, move_id: 'move-2', workspace_id: 'ws-2', workspace_name: 'Earnings' }));
    await waitFor(() => expect(reread).toHaveBeenCalledWith({ queryKey: queryKeys.computers.storageAll() }));
    expect(await within(confirm).findByText('Moving Earnings (2 of 2)')).toBeInTheDocument();

    mockGetComputers.mockResolvedValue({ computers: [LIVE_LIST.computers[0]], total: 1 });
    mockRemoval.mockResolvedValue(removal('removed', { moved: 2, removed: { key: null, files: null, token: null, workspaces_deleted: [] } }));
    await waitFor(() => expect(screen.queryByRole('dialog', { name: TITLE })).not.toBeInTheDocument());
    expect(toast).toHaveBeenCalledWith(expect.objectContaining({ title: 'Second machine removed' }));
  });

  it('picks where they move from a dropdown once there is more than one place, and names every one', async () => {
    const [alpha, second] = LIVE_LIST.computers;
    const third = { ...second, computer_id: 'c-3', name: 'Third machine', status: 'running', provider_ref: 'sbx-3' };
    mockGetComputers.mockResolvedValue({ computers: [alpha, { ...second, workspace_count: 12 }, third], total: 3 });
    const names = Array.from({ length: 12 }, (_, i) => `Workspace ${i + 1}`);
    (getWorkspaces as Mock).mockResolvedValue({
      workspaces: names.map((name, i) => ({ workspace_id: `ws-${i}`, name, computer_id: SECOND_ID })), total: 12,
    });
    const { user, confirm } = await openRemove();
    expect(await within(confirm).findByRole('radio', { name: 'Move to another computer' })).toBeChecked();
    expect(within(confirm).getAllByRole('radio')).toHaveLength(2);
    expect(within(confirm).getAllByRole('listitem').map((li) => li.textContent)).toEqual([...names.slice(0, 3), '9 more']);
    await user.click(within(confirm).getByRole('button', { name: '9 more' }));
    const rest = within(await screen.findByRole('dialog', { name: '' })).getAllByRole('listitem');
    expect(rest.map((li) => li.textContent)).toEqual(names.slice(3));
    await user.keyboard('{Escape}');

    const where = within(confirm).getByRole('combobox', { name: 'Workspaces move to' });
    expect(where).toHaveValue(PRIMARY_ID);
    await user.selectOptions(where, 'c-3');
    // Deleting asks no place, and coming back keeps the one picked.
    await user.click(within(confirm).getByRole('radio', { name: 'Delete' }));
    expect(within(confirm).queryByRole('combobox')).not.toBeInTheDocument();
    await user.click(within(confirm).getByRole('radio', { name: 'Move to another computer' }));
    await user.click(within(confirm).getByRole('button', { name: 'Move and remove' }));
    expect(mockDelete).toHaveBeenCalledWith(SECOND_ID, expect.objectContaining({ move: expect.objectContaining({ to: 'c-3' }) }));
  });

  it('deletes nothing on a tick from before they were to move, once nowhere is left to move them', async () => {
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('radio', { name: 'Delete' }));
    await user.click(within(confirm).getByRole('checkbox', { name: /^I understand/ }));
    await user.click(within(confirm).getByRole('radio', { name: 'Move to Alpha Research' }));

    mockGetComputers.mockResolvedValue({ computers: [withSecond({ workspace_count: 2 }).computers[1]], total: 1 });
    await client!.invalidateQueries({ queryKey: queryKeys.computers.lists() });
    expect(await within(confirm).findByRole('checkbox', { name: /^I understand/ })).not.toBeChecked();
    expect(within(confirm).getByRole('button', { name: /^Remove computer/ })).toBeDisabled();

    // Ticked now, deleting is what was chosen, and is still what shows once they could move again.
    await user.click(within(confirm).getByRole('checkbox', { name: /^I understand/ }));
    mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2 }));
    await client!.invalidateQueries({ queryKey: queryKeys.computers.lists() });
    expect(await within(confirm).findByRole('radio', { name: 'Delete' })).toBeChecked();
    expect(within(confirm).getByRole('checkbox', { name: /^I understand/ })).toBeChecked();
  });

  it('picks up one the server accepted though its answer was lost', async () => {
    mockDelete.mockImplementationOnce(async () => {
      mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: removal('moving_workspaces') }));
      throw new ApiError('Network Error', 'ERR_NETWORK');
    });
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));

    expect(await within(confirm).findByText('Moving Research (1 of 2)')).toBeInTheDocument();
    expect(within(confirm).queryByRole('alert')).not.toBeInTheDocument();

    // It ends as any other would, not on the answer that was lost.
    mockRemoval.mockResolvedValue(removal('workspaces_not_moved', { error: { code: 'no_room', message: 'Not enough free disk.' } }));
    expect(await within(confirm).findByRole('alert')).toHaveTextContent("Research couldn't be moved, so Second machine wasn't removed.");
  });

  it('follows one whose answer was lost to its end, the dialog closed', async () => {
    mockDelete.mockImplementationOnce(async () => {
      mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: removal('moving_workspaces') }));
      throw new ApiError('Network Error', 'ERR_NETWORK');
    });
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    await within(confirm).findByText('Moving Research (1 of 2)');
    await user.click(within(confirm).getAllByRole('button', { name: 'Close' }).at(-1)!);

    mockGetComputers.mockResolvedValue({ computers: [LIVE_LIST.computers[0]], total: 1 });
    mockRemoval.mockResolvedValue(removal('removed', { moved: 2 }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith(expect.objectContaining({ title: 'Second machine removed' })));
  });

  it('tells how one whose answer was lost ended, though it had by the time the row was read', async () => {
    const ended = (move: string, name: string) => removal('workspaces_not_moved', {
      move_id: move, workspace_name: name, error: { code: 'no_room', message: 'Not enough free disk.' },
    });
    mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: ended('move-0', 'Earnings') }));
    mockDelete.mockImplementationOnce(async () => {
      mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: ended('move-1', 'Research') }));
      // An older server version may refuse to say more.
      mockRemoval.mockRejectedValue(new ApiError('Not Found', 'ERR_BAD_REQUEST', { status: 404, statusText: 'Not Found', headers: {}, data: {} }));
      throw new ApiError('Network Error', 'ERR_NETWORK');
    });
    const { user, confirm } = await openRemove();
    expect(await within(confirm).findByRole('alert')).toHaveTextContent("Earnings couldn't be moved");
    await user.click(within(confirm).getByRole('button', { name: 'Move and remove' }));
    await waitFor(() => expect(within(confirm).getByRole('alert')).toHaveTextContent("Research couldn't be moved"));
  });

  it('does not take how an earlier one ended for the answer that was lost', async () => {
    mockGetComputers.mockResolvedValue(withSecond({
      workspace_count: 2, removal: removal('workspaces_not_moved', { error: { code: 'no_room', message: 'Not enough free disk.' } }),
    }));
    mockDelete.mockRejectedValueOnce(new ApiError('Network Error', 'ERR_NETWORK'));
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    await waitFor(() => expect(within(confirm).getByRole('alert')).toHaveTextContent("Couldn't remove this computer."));
  });

  it('shows how one goes once its row says so, its answer and the list both lost', async () => {
    const lost = new ApiError('Network Error', 'ERR_NETWORK');
    mockDelete.mockImplementationOnce(async () => {
      mockGetComputers.mockRejectedValue(lost);
      throw lost;
    });
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    expect(await within(confirm).findByRole('alert', {}, { timeout: 5000 })).toBeInTheDocument();

    mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: removal('moving_workspaces') }));
    await client!.invalidateQueries({ queryKey: queryKeys.computers.lists() });
    expect(await within(confirm).findByText('Moving Research (1 of 2)')).toBeInTheDocument();
    expect(within(confirm).queryByRole('alert')).not.toBeInTheDocument();
    mockRemoval.mockResolvedValue(removal('workspaces_not_moved', { error: { code: 'no_room', message: 'Not enough free disk.' } }));
    expect(await within(confirm).findByRole('alert')).toHaveTextContent("Research couldn't be moved, so Second machine wasn't removed.");
  });

  it('tells how one ended though the list could not be read after it', async () => {
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    await within(confirm).findByText('Moving Research (1 of 2)');
    await user.click(within(confirm).getAllByRole('button', { name: 'Close' }).at(-1)!);
    await waitFor(() => expect(screen.queryByRole('dialog', { name: TITLE })).not.toBeInTheDocument());
    mockGetComputers.mockRejectedValue(new ApiError('Network Error', 'ERR_NETWORK'));
    mockRemoval.mockResolvedValue(removal('workspaces_not_moved', { error: { code: 'no_room', message: 'Not enough free disk.' } }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith(expect.objectContaining({
      title: "Couldn't remove Second machine", description: expect.stringContaining("Research couldn't be moved"),
    })), { timeout: 5000 });
  });

  it('names the workspace that could not move and why, in the dialog alone', async () => {
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    await within(confirm).findByText('Moving Research (1 of 2)');
    mockRemoval.mockResolvedValue(removal('workspaces_not_moved', {
      moved: 1, workspace_id: 'ws-2', workspace_name: 'Earnings', error: { code: 'no_room', message: 'Not enough free disk.' },
    }));

    expect(await within(confirm).findByRole('alert')).toHaveTextContent(
      "Earnings couldn't be moved, so Second machine wasn't removed. The computer doesn't have enough free disk for the move. 1 workspace has already moved.",
    );
    expect(toast).not.toHaveBeenCalled();
    // Asking again is not told how the last one ended.
    expect(within(confirm).getByRole('button', { name: 'Move and remove' })).toBeEnabled();
    mockRemoval.mockResolvedValue(removal('moving_workspaces', { workspace_name: 'Earnings', to_move: 1 }));
    await user.click(within(confirm).getByRole('button', { name: 'Move and remove' }));
    expect(await within(confirm).findByText('Moving Earnings (1 of 1)')).toBeInTheDocument();
    expect(within(confirm).queryByRole('alert')).not.toBeInTheDocument();
  });

  it('says a running chat stops and the workspaces still move', async () => {
    mockDelete.mockRejectedValueOnce(new ApiError('Request failed with status code 409', 'ERR_BAD_REQUEST', {
      status: 409, statusText: 'Conflict', headers: {},
      data: { detail: { code: 'busy', message: 'Busy.', running: [{ thread_id: 't-1', title: 'NVDA deep dive' }] } },
    }));
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    await user.click(await within(confirm).findByRole('button', { name: 'Stop, move and remove' }));

    expect(mockDelete).toHaveBeenLastCalledWith(SECOND_ID, expect.objectContaining({
      move: expect.objectContaining({ to: PRIMARY_ID }), stopRunning: true,
    }));
  });

  it('may be closed once accepted, shows the same removal when reopened, and tells the end in a toast', async () => {
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    await within(confirm).findByText('Moving Research (1 of 2)');
    await user.click(within(confirm).getAllByRole('button', { name: 'Close' }).at(-1)!);
    await waitFor(() => expect(screen.queryByRole('dialog', { name: TITLE })).not.toBeInTheDocument());

    // Still on the computer's own page.
    await user.click(await screen.findByRole('button', { name: 'Manage computer' }));
    await user.click(screen.getByRole('menuitem', { name: 'Remove' }));
    const again = await screen.findByRole('dialog', { name: TITLE });
    expect(await within(again).findByText('Moving Research (1 of 2)')).toBeInTheDocument();
    expect(mockDelete).toHaveBeenCalledTimes(1);
    await user.click(within(again).getAllByRole('button', { name: 'Close' }).at(-1)!);
    await waitFor(() => expect(screen.queryByRole('dialog', { name: TITLE })).not.toBeInTheDocument());

    mockRemoval.mockResolvedValue(removal('workspaces_not_moved', { error: { code: 'busy', message: 'Busy.' } }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith(expect.objectContaining({ title: "Couldn't remove Second machine" })));
  });

  it('picks up one asked for before the page loaded', async () => {
    mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: removal('moving_workspaces') }));
    mockRemoval.mockResolvedValue(removal('moving_workspaces', { moved: 1, workspace_name: 'Earnings' }));
    const { confirm } = await openRemove();

    expect(await within(confirm).findByText('Moving Earnings (2 of 2)')).toBeInTheDocument();
    expect(within(confirm).getByRole('button', { name: 'Moving workspaces…' })).toBeDisabled();
  });

  it('reads the lists again when one asked for before the page loaded has ended by its first read', async () => {
    mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: removal('moving_workspaces') }));
    mockRemoval.mockImplementation(async () => {
      mockGetComputers.mockResolvedValue({ computers: [LIVE_LIST.computers[0]], total: 1 });
      return removal('removed', { moved: 2 });
    });
    await openRemove();

    await waitFor(() => expect(screen.queryByText('Second machine')).not.toBeInTheDocument());
    expect(screen.queryByRole('dialog', { name: TITLE })).not.toBeInTheDocument();
  });

  it('says why one asked for before the page loaded did not happen', async () => {
    mockGetComputers.mockResolvedValue(withSecond({
      workspace_count: 1,
      removal: removal('workspaces_not_moved', { workspace_name: 'Earnings', error: { code: 'no_room', message: 'Not enough free disk.' } }),
    }));
    const { confirm } = await openRemove();

    expect(await within(confirm).findByRole('alert')).toHaveTextContent("Earnings couldn't be moved, so Second machine wasn't removed.");
    expect(within(confirm).getByRole('button', { name: 'Move and remove' })).toBeEnabled();
    expect(mockRemoval).not.toHaveBeenCalled();
  });

  it('says nothing of a workspace that could not move once it is no longer there', async () => {
    mockGetComputers.mockResolvedValue(withSecond({
      workspace_count: 2,
      removal: removal('workspaces_not_moved', { workspace_id: 'ws-gone', workspace_name: 'Old', error: { code: 'no_room', message: 'Not enough free disk.' } }),
    }));
    const { confirm } = await openRemove();

    expect(await within(confirm).findByText('Earnings')).toBeInTheDocument();
    expect(within(confirm).queryByRole('alert')).not.toBeInTheDocument();
  });

  it.each([
    ['no_backup', "Research couldn't be moved, so Second machine wasn't removed. It has no backup to restore from."],
    ['move_in_progress', "Research couldn't be moved, so Second machine wasn't removed. Another workspace is already moving. Try again once it has moved."],
    // What runs on the computer is the computer's, whichever workspace met it.
    ['command_running', 'A command is still running on this computer. Wait for it to end or stop it in its chat, then remove this computer.'],
  ])('says which workspace a move refused at once was for: %s', async (code, said) => {
    mockDelete.mockRejectedValueOnce(new ApiError('Request failed with status code 409', 'ERR_BAD_REQUEST', {
      status: 409, statusText: 'Conflict', headers: {},
      data: { detail: { code, message: 'In the words of the server.', workspace_name: 'Research' } },
    }));
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));

    expect(await within(confirm).findByRole('alert')).toHaveTextContent(said);
  });

  it('still tells the end after the server could not be reached for a while', async () => {
    const { user, confirm } = await openRemove();
    const down = new ApiError('Request failed with status code 409', 'ERR_BAD_REQUEST', {
      status: 409, statusText: 'Conflict', headers: {}, data: { detail: 'Not now.' },
    });
    // Two refusals between failures never add up to a removal lost sight of.
    const lost = new Error('Network Error');
    for (const err of [down, down, lost, down, down, down]) mockRemoval.mockRejectedValueOnce(err);
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    mockRemoval.mockResolvedValue(removal('workspaces_not_moved', { error: { code: 'no_room', message: 'Not enough free disk.' } }));

    expect(await within(confirm).findByRole('alert', {}, { timeout: 15_000 })).toHaveTextContent(
      "Research couldn't be moved, so Second machine wasn't removed. The computer doesn't have enough free disk for the move.",
    );
  }, 20_000);

  it('goes on following past reads that fail', async () => {
    const { user, confirm } = await openRemove();
    // A worker on the version before this one doesn't know the state, and answers 404.
    const unread = new ApiError('Request failed with status code 404', 'ERR_BAD_REQUEST', {
      status: 404, statusText: 'Not Found', headers: {}, data: { detail: 'No removal waited.' },
    });
    mockRemoval.mockRejectedValueOnce(unread).mockRejectedValueOnce(unread);
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));

    expect(await within(confirm).findByText('Moving Research (1 of 2)')).toBeInTheDocument();
    expect(within(confirm).queryByRole('alert')).not.toBeInTheDocument();
    expect(toast).not.toHaveBeenCalled();
  });

  it('says so once the server keeps refusing to say how it goes, unless its row still does', async () => {
    mockRemoval.mockRejectedValue(new ApiError('Request failed with status code 404', 'ERR_BAD_REQUEST', {
      status: 404, statusText: 'Not Found', headers: {}, data: { detail: 'No removal waited on a move off this computer' },
    }));
    const { user, confirm } = await openRemove();
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    await within(confirm).findByText('Moving workspaces…', { selector: 'span' });
    expect(await within(confirm).findByRole('alert', {}, { timeout: 5000 })).toHaveTextContent('No removal waited on a move off this computer');

    // Going on by its row, which another tab's or a newer server's read brings.
    mockRemoval.mockResolvedValue(removal('moving_workspaces'));
    mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: removal('moving_workspaces') }));
    await client!.invalidateQueries({ queryKey: queryKeys.computers.lists() });
    expect(await within(confirm).findByText('Moving Research (1 of 2)')).toBeInTheDocument();
    expect(within(confirm).queryByRole('alert')).not.toBeInTheDocument();
  });

  it('follows one another tab asked for once this one is refused for it', async () => {
    const { user, confirm } = await openRemove();
    mockRemoval.mockResolvedValue(removal('workspaces_not_moved', { error: { code: 'busy', message: 'Busy.' } }));
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));
    await within(confirm).findByRole('alert');

    mockRemoval.mockResolvedValue(removal('moving_workspaces', { move_id: 'move-2' }));
    mockGetComputers.mockResolvedValue(withSecond({ workspace_count: 2, removal: removal('moving_workspaces', { move_id: 'move-2' }) }));
    mockDelete.mockRejectedValueOnce(new ApiError('Request failed with status code 409', 'ERR_BAD_REQUEST', {
      status: 409, statusText: 'Conflict', headers: {}, data: { detail: { code: 'move_in_progress', message: 'Moving.' } },
    }));
    await user.click(within(confirm).getByRole('button', { name: 'Move and remove' }));
    expect(await within(confirm).findByText('Moving Research (1 of 2)')).toBeInTheDocument();
  });

  it('moves them with Home when the primary goes', async () => {
    const [first, second] = LIVE_LIST.computers;
    const mac = {
      ...first, kind: 'ssh', name: 'Office Mac', workspace_count: 1, root_dir: '~/langalpha', files_backup: true,
      ssh: { host: 'office', port: 22, username: 'dev', fingerprint: 'SHA256:x', tunnel: true, tunnel_connected: true, helper: true },
    };
    const cloud = { ...second, status: 'running', provider_ref: 'sbx-2' };
    mockGetComputers.mockResolvedValue({ computers: [mac, cloud], total: 2 });
    (getWorkspaces as Mock).mockResolvedValue({ workspaces: [{ workspace_id: 'ws-1', name: 'Research', computer_id: PRIMARY_ID }], total: 1 });
    const { user, confirm } = await openRemove('Office Mac');
    await user.click(await within(confirm).findByRole('button', { name: 'Move and remove' }));

    expect(mockDelete).toHaveBeenCalledWith(PRIMARY_ID, expect.objectContaining({
      homeTo: SECOND_ID, move: { to: SECOND_ID, workspaceIds: ['ws-1'], fromBackup: false }, deleteWorkspaces: [],
    }));
    await within(confirm).findByText('Moving Research (1 of 2)');
    mockRemoval.mockResolvedValue(removal('waiting_for_home', { moved: 1 }));
    expect((await within(confirm).findAllByText('Moving Home…')).length).toBeGreaterThan(0);
  });

  it('only deletes them where no other computer can take them', async () => {
    mockGetComputers.mockResolvedValue({
      ...LIVE_LIST,
      computers: [{ ...LIVE_LIST.computers[0], status: 'error' }, { ...LIVE_LIST.computers[1], workspace_count: 2 }],
    });
    const { confirm } = await openRemove();

    expect(await within(confirm).findByText('These 2 workspaces are deleted with it:')).toBeInTheDocument();
    expect(within(confirm).queryByRole('radio')).not.toBeInTheDocument();
    expect(within(confirm).getByRole('button', { name: 'Remove computer and 2 workspaces' })).toBeDisabled();
  });
});
