/**
 * A computer's details, in the rail's place inside the Computers dialog: what
 * the card leaves out, storage by workspace, and the way back to the rail.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

vi.mock('@/config/hostMode', () => ({
  HOST_MODE: 'platform',
  isPlatformMode: true,
  APP_ENTRY_PATH: '/app',
}));

vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

vi.mock('../../utils/api', () => import('./computersDialogApi').then((m) => m.computersApi()));

import { queryKeys } from '@/lib/queryKeys';
import { recordRuntimeProgress } from '../../hooks/computerPreparation';
import { toast } from '@/components/ui/use-toast';
import { archiveComputer, getRuntimeDetails, previewRuntime, upgradeComputerRuntime, checkComputerRuntime, repairComputerRuntime, getComputerProviders, getComputers, getComputerStorage, renameComputer, setComputerRuntime } from '../../utils/api';
import { DAYTONA_ONLY, LIVE_LIST, PRIMARY_ID, SECOND_ID, withSecond, openDetails, openDialog as open } from './computersDialogHarness';

const mockGetComputers = getComputers as Mock;
const mockProviders = getComputerProviders as Mock;
const mockStorage = getComputerStorage as Mock;
const mockRename = renameComputer as Mock;
const mockToast = toast as unknown as Mock;

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getRuntimeDetails).mockReset();
  mockGetComputers.mockResolvedValue(LIVE_LIST);
  mockProviders.mockResolvedValue({ providers: DAYTONA_ONLY });
  mockStorage.mockResolvedValue({ live: true, disk: null, workspaces: [], other_bytes: 0 });
});

describe('ComputersDialog: details', () => {
  const STORAGE = {
    live: true,
    disk: null,
    workspaces: [
      { workspace_id: 'ws-small', name: 'Small one', dir_name: 'small-one', bytes: 2_000 },
      { workspace_id: 'ws-big', name: 'Big one', dir_name: 'big-one', bytes: 5_000_000 },
    ],
    other_bytes: 1_000_000,
  };

  it('shows a card with Details only, and the rest of the machine in its details', async () => {
    const user = userEvent.setup();
    open();
    const [card] = await screen.findAllByTestId('computer-card');
    expect(within(card).getByRole('button', { name: 'Details' })).toBeInTheDocument();
    for (const name of ['Remove', 'Rename computer', 'Change spec']) {
      expect(within(card).queryByRole('button', { name })).not.toBeInTheDocument();
    }

    await openDetails(user, 'Alpha Research', 'Manage computer');
    expect(screen.getByRole('button', { name: 'Rename computer' })).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Alpha Research' }));
    await user.click(screen.getByRole('button', { name: /^System details/ }));
    expect(screen.getByRole('button', { name: 'Change spec' })).toBeInTheDocument();
    // The rail gave way: no cards are left to press.
    await waitFor(() => expect(screen.queryByTestId('computer-card')).not.toBeInTheDocument());
  });

  // The server's refusal of a name the second computer already has.
  const nameTaken = () => Object.assign(new Error('Request failed with status code 409'), {
    status: 409,
    response: {
      status: 409,
      data: {
        detail: {
          code: 'name_taken',
          message: 'You already have a computer named "Second machine".',
          name: 'Second machine',
          computer_id: SECOND_ID,
        },
      },
      headers: {},
    },
  });

  it("brings a rename onto another computer's name back to the field, saying so", async () => {
    const user = userEvent.setup();
    mockRename.mockRejectedValue(nameTaken());
    open();
    await openDetails(user, 'Alpha Research', 'Manage computer');

    await user.click(screen.getByRole('button', { name: 'Rename computer' }));
    const field = screen.getByRole('textbox', { name: 'Computer name' });
    await user.clear(field);
    await user.type(field, 'second machine{Enter}');

    const said = await screen.findByRole('alert');
    expect(said).toHaveTextContent('You already have a computer named "Second machine". Choose another name.');
    expect(mockRename).toHaveBeenCalledWith(PRIMARY_ID, 'second machine');
    const back = screen.getByRole('textbox', { name: 'Computer name' });
    expect(back).toHaveValue('second machine');
    expect(back).toHaveAccessibleDescription(said.textContent ?? '');
    // Said in the field, not again in a toast.
    expect(mockToast).not.toHaveBeenCalled();

    // Left as it was refused, the field backs out to the name it had.
    await user.tab();
    expect(screen.queryByRole('textbox', { name: 'Computer name' })).not.toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    expect(mockRename).toHaveBeenCalledTimes(1);
  });

  it('keeps a name typed after a rename was sent when that rename is refused', async () => {
    const user = userEvent.setup();
    let refuse: (err: unknown) => void = () => {};
    mockRename.mockImplementationOnce(() => new Promise((_, reject) => { refuse = reject; }));
    open();
    await openDetails(user, 'Alpha Research', 'Manage computer');

    await user.click(screen.getByRole('button', { name: 'Rename computer' }));
    await user.clear(screen.getByRole('textbox', { name: 'Computer name' }));
    await user.type(screen.getByRole('textbox', { name: 'Computer name' }), 'second machine{Enter}');
    // Reopened before the answer, and another name begun.
    await user.click(screen.getByRole('button', { name: 'Rename computer' }));
    const field = screen.getByRole('textbox', { name: 'Computer name' });
    await user.clear(field);
    await user.type(field, 'Lab box');

    const reads = mockGetComputers.mock.calls.length;
    refuse(nameTaken());
    // The rename has settled once the list is read again.
    await waitFor(() => expect(mockGetComputers.mock.calls.length).toBeGreaterThan(reads));
    expect(screen.getByRole('textbox', { name: 'Computer name' })).toHaveValue('Lab box');
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('tells a refusal that lands after the details were left in a toast', async () => {
    const user = userEvent.setup();
    let refuse: (err: unknown) => void = () => {};
    mockRename.mockImplementationOnce(() => new Promise((_, reject) => { refuse = reject; }));
    open();
    const back = await openDetails(user, 'Alpha Research', 'Manage computer');
    await user.click(screen.getByRole('button', { name: 'Rename computer' }));
    const field = screen.getByRole('textbox', { name: 'Computer name' });
    await user.clear(field);
    await user.type(field, 'second machine');
    // Leaving blurs the field, which sends the name, and the field goes with
    // the details before the answer comes.
    await user.click(back);
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Rename computer' })).not.toBeInTheDocument());
    expect(mockRename).toHaveBeenCalledWith(PRIMARY_ID, 'second machine');

    refuse(nameTaken());
    await waitFor(() => expect(mockToast).toHaveBeenCalledWith(expect.objectContaining({
      description: 'You already have a computer named "Second machine". Choose another name.',
    })));
  });

  it('returns to the rail on Computers, with that card in the middle and its Details focused', async () => {
    const user = userEvent.setup();
    open();
    const back = await openDetails(user, 'Second machine');
    // The view replaced the button that opened it, so focus starts on the way back.
    await waitFor(() => expect(back).toHaveFocus());

    await user.click(back);
    // By role, so the rail left before, still fading out, is not among them.
    const second = await screen.findByRole('article', { name: 'Second machine' });
    expect(second).toHaveClass('is-active');
    expect(screen.getByRole('article', { name: 'Alpha Research' })).not.toHaveClass('is-active');
    await waitFor(() => expect(within(second).getByRole('button', { name: 'Details' })).toHaveFocus());
  });

  it('reads storage by workspace once Storage opens, and not before', async () => {
    const user = userEvent.setup();
    mockStorage.mockResolvedValue(STORAGE);
    open();
    await screen.findAllByTestId('computer-card');
    expect(mockStorage).not.toHaveBeenCalled();

    await openDetails(user, 'Alpha Research');
    expect(mockStorage).not.toHaveBeenCalled();
    await user.click(screen.getByRole('button', { name: /^Storage/ }));
    await waitFor(() => expect(mockStorage).toHaveBeenCalledWith(PRIMARY_ID));
    // No toggle to ask for it.
    expect(screen.queryByRole('button', { name: 'By workspace' })).not.toBeInTheDocument();
    const list = await screen.findByRole('list', { name: 'By workspace' });
    const rows = within(list).getAllByRole('listitem');
    // Largest first, with what no workspace owns last.
    expect(rows.map((r) => r.textContent)).toEqual([
      expect.stringContaining('Big one'),
      expect.stringContaining('Small one'),
      expect.stringContaining('System, caches and shared files'),
    ]);
  });

  it('shows runtime progress on a starting SSH computer', async () => {
    mockGetComputers.mockResolvedValue(withSecond({
      kind: 'ssh', status: 'starting', name: 'Ubuntu WSL',
      ssh: { host: 'devbox', port: 22, username: 'me', runtime_profile: 'minimal', reuse_dependencies: true },
    }));
    recordRuntimeProgress(SECOND_ID, { phase: 'downloading', downloaded: 12011520, total: 21742244, reused: 50 });
    const view = open({ view: 'details', computerId: SECOND_ID });
    await waitFor(() => expect(screen.getByText('Reused 50 packages')).toBeVisible());
    expect(screen.getByRole('progressbar')).toHaveAttribute('max', '21742244');
    view.unmount();
    recordRuntimeProgress(SECOND_ID);
  });

  it.each(['daytona', 'docker', 'e2b'])('only offers archive on a stopped Daytona disk (%s)', async (kind) => {
    const user = userEvent.setup();
    mockGetComputers.mockResolvedValue(withSecond({ kind, status: 'stopped', provider_ref: 'disk' }));
    open({ view: 'details', computerId: SECOND_ID });
    await user.click(await screen.findByRole('button', { name: 'Manage computer' }));
    if (kind !== 'daytona') {
      expect(screen.queryByRole('button', { name: 'Archive' })).toBeNull();
      return;
    }
    vi.mocked(archiveComputer).mockResolvedValueOnce({ computer_id: SECOND_ID, status: 'stopped', message: 'Archived' });
    await user.click(await screen.findByRole('button', { name: 'Archive' }));
    expect(archiveComputer).toHaveBeenCalledWith(SECOND_ID);
  });

  it('shows a pending upgrade in a fresh dialog while the computer is still running', async () => {
    mockGetComputers.mockResolvedValue(withSecond({
      kind: 'ssh', status: 'running',
      ssh: { host: 'devbox', port: 22, username: 'me', runtime_profile: 'minimal', reuse_dependencies: true, runtime_upgrade: 'waiting' },
    }));
    open({ view: 'details', computerId: SECOND_ID });
    await waitFor(() => expect(screen.getByText(/Waiting for work to finish/)).toBeVisible());
    expect(screen.queryByRole('button', { name: 'Check installation' })).toBeNull();
  });

  it('keeps a healthy check across the report and treats the browser as optional', async () => {
    const user = userEvent.setup();
    mockGetComputers.mockResolvedValue(withSecond({
      kind: 'ssh', status: 'running', provider_ref: 'second',
      ssh: { host: 'devbox', port: 22, username: 'me', runtime_profile: 'minimal', reuse_dependencies: true },
    }));
    vi.mocked(checkComputerRuntime).mockResolvedValue({
      python: true, packages: true, files: true, tools: true, browser: false,
    });
    open({ view: 'details', computerId: SECOND_ID });
    await user.click(await screen.findByRole('button', { name: 'Check installation' }));
    expect(await screen.findByText('Installation healthy')).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'View results' }));
    expect(screen.getByText('Not installed')).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Repair installation' }));
    await user.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(repairComputerRuntime).not.toHaveBeenCalled();
    await user.click(screen.getByRole('button', { name: 'Second machine' }));
    expect(screen.getByRole('button', { name: 'View results' })).toHaveFocus();
    await user.click(screen.getByRole('button', { name: /^Python environment/ }));
    await user.click(screen.getByRole('button', { name: 'View results' }));
    await user.click(screen.getByRole('button', { name: 'Python environment' }));
    expect(screen.getByRole('button', { name: 'View results' })).toHaveFocus();
    expect(checkComputerRuntime).toHaveBeenCalledTimes(1);
  });

  it('shows real install paths and confirms only the previewed additions', async () => {
    const user = userEvent.setup();
    mockGetComputers.mockResolvedValue(withSecond({
      kind: 'ssh', status: 'running',
      ssh: { host: 'devbox', port: 22, username: 'me', runtime_profile: 'minimal',
        runtime_options: ['documents'], reuse_dependencies: true },
    }));
    vi.mocked(getRuntimeDetails).mockResolvedValue({
      version: '3.12.3', executable: '/venv/bin/python', binary: '/usr/bin/python3.12',
      managed: false, system_available: true, chrome: null,
      installed: { 'openpyxl': '3.1', 'typing-extensions': '4.0' },
      options: { documents: ['openpyxl'], images: ['numpy', 'Pillow'], analysis: ['numpy', 'typing_extensions'], markets: ['yfinance'] },
      receipt: { downloaded: 100, saved: 200, packages: [
        { name: 'openpyxl', version: '3.1', source: '/cache/openpyxl.whl', rejected: null },
      ] },
    });
    vi.mocked(previewRuntime).mockResolvedValue({ estimated: true, reused: 1, system_python: true, download_bytes: 2100 });
    let reject!: (error: Error) => void;
    vi.mocked(upgradeComputerRuntime).mockReturnValueOnce(new Promise((_, fail) => { reject = fail; }));
    const { queryClient } = open({ view: 'details', computerId: SECOND_ID });
    await user.click(await screen.findByRole('button', { name: /^Python environment/ }));
    await user.click(await screen.findByText('Paths and package sources'));
    expect(screen.getByText('/usr/bin/python3.12')).toBeVisible();
    expect(screen.getByText('/cache/openpyxl.whl')).toBeInTheDocument();
    const disclosure = screen.getByRole('button', { name: /Data analysis and charts.*1 missing/ });
    await user.click(disclosure);
    expect(disclosure).toHaveAttribute('aria-expanded', 'true');
    expect(screen.getByText('numpy')).toBeVisible();
    expect(screen.getByText('typing_extensions')).toBeVisible();
    expect(screen.getByText('4.0')).toBeVisible();
    expect(screen.getByRole('button', { name: 'Review installation' })).toBeDisabled();
    await user.click(disclosure);
    expect(disclosure).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByText('typing_extensions')).not.toBeInTheDocument();
    await user.click(screen.getByText('Image processing'));
    await user.click(screen.getByText('Data analysis and charts'));
    expect(screen.getByText(/2 packages to add · 1 duplicate/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Review installation' }));
    const options = ['documents', 'images', 'analysis'];
    expect(previewRuntime).toHaveBeenCalledWith(SECOND_ID, options);
    expect(upgradeComputerRuntime).not.toHaveBeenCalled();
    await user.click(await screen.findByRole('button', { name: 'Install and restart' }));
    expect(upgradeComputerRuntime).toHaveBeenCalledWith(SECOND_ID, options);
    reject(new Error('busy'));
    expect(await screen.findByText(/Couldn’t start the upgrade/)).toBeVisible();
    expect(screen.getByText(/2 packages to add · 1 duplicate/)).toBeVisible();
    expect(screen.getByRole('button', { name: 'Install and restart' })).toBeEnabled();
    vi.mocked(upgradeComputerRuntime).mockResolvedValueOnce({ computer_id: SECOND_ID, status: 'running' });
    mockGetComputers.mockRejectedValueOnce(new Error('offline'));
    await user.click(screen.getByRole('button', { name: 'Install and restart' }));
    await waitFor(() => expect(queryClient.getQueryState(queryKeys.computers.lists())?.status).toBe('error'));
    expect(screen.getByText('Preparing packages…')).toBeVisible();
  });

  it.each(['running', 'stopped'])('allows runtime changes only while stopped (%s)', async (status) => {
    const user = userEvent.setup();
    mockGetComputers.mockResolvedValue(withSecond({
      kind: 'ssh', status,
      ssh: { host: 'devbox', port: 22, username: 'me', runtime_profile: 'minimal', reuse_dependencies: true },
    }));
    open({ view: 'details', computerId: SECOND_ID });
    await user.click(await screen.findByRole('button', { name: /^Python environment/ }));
    if (status === 'running') {
      expect(screen.queryByRole('button', { name: 'Full' })).not.toBeInTheDocument();
      await waitFor(() => expect(screen.getByText('Minimal')).toBeVisible());
      expect(await screen.findByRole('button', { name: 'Upgrade to Full and restart' })).toBeEnabled();
    } else {
      await user.click(screen.getByRole('button', { name: 'Full' }));
      await waitFor(() => expect(setComputerRuntime).toHaveBeenCalledWith(SECOND_ID, {
        runtime_profile: 'full', reuse_dependencies: true,
      }));
    }
  });

  it('says to start a stopped machine to see its storage by workspace', async () => {
    const user = userEvent.setup();
    mockStorage.mockResolvedValue({ live: false, disk: null, workspaces: [], other_bytes: 0 });
    open();
    await openDetails(user, 'Second machine', 'Storage');
    expect(await screen.findByText('Start the computer to see what each workspace uses.')).toBeInTheDocument();
    expect(screen.queryByRole('list', { name: 'By workspace' })).not.toBeInTheDocument();
  });

  it('opens straight onto a computer\'s details when asked to', async () => {
    mockStorage.mockResolvedValue(STORAGE);
    open({ view: 'details', computerId: SECOND_ID });

    expect(await screen.findByRole('button', { name: 'Computers' })).toBeInTheDocument();
    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: /^Storage/ }));
    expect(await screen.findByRole('list', { name: 'By workspace' })).toBeInTheDocument();
    expect(mockStorage).toHaveBeenCalledWith(SECOND_ID);
    expect(mockStorage).not.toHaveBeenCalledWith(PRIMARY_ID);
    await user.click(screen.getByRole('button', { name: 'Second machine' }));
    await user.click(screen.getByRole('button', { name: 'Manage computer' }));
    expect(screen.getByRole('button', { name: 'Remove' })).toBeInTheDocument();
    expect(screen.queryByTestId('computer-card')).not.toBeInTheDocument();
  });

  it('opens onto the rail with a computer\'s card in the middle when asked to', async () => {
    open({ view: 'list', computerId: SECOND_ID });

    const cards = await screen.findAllByTestId('computer-card');
    await waitFor(() => expect(cards[1]).toHaveClass('is-active'));
    expect(screen.queryByRole('button', { name: 'Computers' })).not.toBeInTheDocument();
    expect(mockStorage).not.toHaveBeenCalled();
  });
});
