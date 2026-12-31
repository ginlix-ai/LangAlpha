/**
 * A start that failed, as the Computers dialog keeps it: the card and the
 * details say why next to Disconnected, with the fix the server named, and
 * the two fixes an SSH computer has: Reinstall (take its folder
 * back, or move to a new one) and Reconnect (pair its machine again).
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import type { Computer, ComputerStartFailure, SshPairingStatus, SshProbeResult } from '@/types/api';

vi.mock('@/config/hostMode', () => ({
  HOST_MODE: 'oss',
  isPlatformMode: false,
  APP_ENTRY_PATH: '/',
}));

vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

vi.mock('../../utils/api', () => import('./computersDialogApi').then((m) => m.computersApi()));

import {
  createSshPairing,
  getComputerProviders,
  getComputers,
  getComputerStorage,
  getSshPairing,
  getWorkspaces,
  reconnectComputer,
  reinstallComputer,
  startComputer,
} from '../../utils/api';
import { openDetails, openDialog as open, type User } from './computersDialogHarness';

const mockGetComputers = getComputers as Mock;
const mockProviders = getComputerProviders as Mock;
const mockStorage = getComputerStorage as Mock;
const mockReinstall = reinstallComputer as Mock;
const mockReconnect = reconnectComputer as Mock;
const mockStart = startComputer as Mock;
const mockMint = createSshPairing as Mock;
const mockPairing = getSshPairing as Mock;

const ID = 'c-box';
const ROOT = '/home/dev/langalpha';
const OLD_KEY = 'SHA256:oldHostKey';

const MARKED: ComputerStartFailure = {
  code: 'folder_marked',
  message: "/home/dev/langalpha on box is already another computer's folder.",
  owner: 'c0ffee00',
  remedy: 'reinstall',
  at: '2026-10-25T16:40:00Z',
};
const NOT_CONNECTED: ComputerStartFailure = {
  code: 'auth_failed',
  message: 'The machine did not accept our key for dev.',
  owner: null,
  remedy: 'reconnect',
  at: '2026-10-25T16:40:00Z',
};

function box(over: Partial<Computer> = {}): Computer {
  return {
    computer_id: ID, user_id: 'u1', kind: 'ssh', name: 'build box', status: 'stopped', resource_tier: 'standard',
    is_always_on: false, is_primary: false, workspace_count: 1, root_dir: ROOT, files_backup: true, provider_ref: 'box',
    ssh: {
      host: 'box.example.com', port: 22, username: 'dev', fingerprint: OLD_KEY,
      tunnel: false, tunnel_connected: null, helper: false,
    },
    ...over,
  };
}

const PRIMARY: Computer = {
  computer_id: 'c-primary', user_id: 'u1', kind: 'daytona', name: 'Alpha Research', status: 'running',
  resource_tier: 'standard', is_always_on: false, is_primary: true, workspace_count: 2,
  root_dir: '/home/workspace', ssh: null,
};

function listWith(row: Computer) {
  mockGetComputers.mockResolvedValue({ computers: [row, PRIMARY], total: 2 });
}

/** The server's answer to an accepted restart: the start is claimed, and the failure cleared. */
function acceptRestart() {
  listWith(box({ status: 'starting', start_failure: null }));
  return { computer_id: ID, status: 'starting' };
}

function refusal(status: number, detail: Record<string, unknown>) {
  return Object.assign(new Error(`Request failed with status code ${status}`), {
    response: { status, data: { detail }, headers: {} },
  });
}

async function boxCard() {
  return screen.findByRole('article', { name: 'build box' });
}

beforeEach(() => {
  vi.clearAllMocks();
  mockProviders.mockResolvedValue({ providers: [{ kind: 'ssh', is_default: true, allowed: null }], tunnels: true });
  mockStorage.mockResolvedValue({ live: false, disk: null, workspaces: [], other_bytes: 0 });
});

describe('a failed start on the card', () => {
  it('says it could not start when Python would not install, not that it could not connect', async () => {
    const message = "Couldn't download Python from github.com.";
    listWith(box({ start_failure: { code: 'install_failed', message, owner: null, remedy: 'retry', at: MARKED.at } }));
    open();
    expect(within(await boxCard()).getByTestId('computer-start-failure')).toHaveTextContent(`Couldn't start. ${message}`);
  });

  it('starts it again where the machine is reached, and from nowhere while it is away', async () => {
    const start_failure: ComputerStartFailure = { code: 'install_failed', message: 'No.', owner: null, remedy: 'retry', at: MARKED.at };
    mockStart.mockResolvedValue({ computer_id: ID, status: 'starting' });
    listWith(box({ start_failure }));
    const { unmount } = open();
    await userEvent.click(within(await boxCard()).getByRole('button', { name: 'Try again' }));
    await waitFor(() => expect(mockStart).toHaveBeenCalledWith(ID, { lazy: true }));
    unmount();

    listWith(box({ start_failure, ssh: { ...box().ssh!, tunnel: true, tunnel_connected: false } }));
    open();
    expect(within(await boxCard()).queryByRole('button', { name: 'Try again' })).not.toBeInTheDocument();
  });

  it('offers a check only once there is an installation to check', async () => {
    const user = userEvent.setup();
    const start_failure: ComputerStartFailure = { code: 'install_failed', message: 'No.', owner: null, remedy: 'retry', at: MARKED.at };
    listWith(box({ start_failure, provider_ref: null }));
    const { unmount } = open();
    await openDetails(user, 'build box');
    expect(await screen.findByRole('button', { name: 'Try again' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Check installation' })).not.toBeInTheDocument();
    unmount();

    listWith(box({ start_failure }));
    open();
    await openDetails(user, 'build box');
    expect(await screen.findByRole('button', { name: 'Check installation' })).toBeInTheDocument();
  });

  it('gives its workspaces a way to another computer', async () => {
    const user = userEvent.setup();
    listWith(box({ start_failure: { code: 'install_failed', message: 'No.', owner: null, remedy: 'retry', at: MARKED.at } }));
    const row = { user_id: 'u1', status: 'stopped', computer_status: 'stopped' };
    (getWorkspaces as Mock).mockResolvedValue({
      workspaces: [
        { ...row, workspace_id: 'w1', name: 'Filings', computer_id: ID },
        { ...row, workspace_id: 'w2', name: 'Elsewhere', computer_id: PRIMARY.computer_id },
      ],
      total: 2,
    });
    open();
    await openDetails(user, 'build box');
    await user.click(await screen.findByRole('button', { name: 'Move workspaces' }));
    expect(await screen.findByRole('button', { name: /Filings/ })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Elsewhere/ })).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /Filings/ }));
    expect(await screen.findByText(/Move Filings to another of your computers/)).toBeInTheDocument();
    // Over this panel wherever it is itself opened over another.
    expect(screen.getByRole('dialog', { name: 'Move workspace' }).closest('[style*="z-index"]')).toHaveStyle({ zIndex: 1020 });
  });

  // A machine the user brings is never started from here: its status is its
  // connection, so it offers the fix alone.
  it('reads Disconnected with why, and offers Reinstall but no Start', async () => {
    listWith(box({ start_failure: MARKED }));
    open();
    const card = await boxCard();
    expect(within(card).getByText('Disconnected')).toBeInTheDocument();
    expect(within(card).queryByText('Error')).not.toBeInTheDocument();
    const note = within(card).getByTestId('computer-start-failure');
    expect(note).toHaveTextContent(`Couldn't connect. ${MARKED.message}`);
    expect(within(card).getByRole('button', { name: 'Reinstall…' })).toBeInTheDocument();
    expect(within(card).queryByRole('button', { name: 'Start' })).not.toBeInTheDocument();
    expect(within(card).queryByRole('button', { name: 'Reconnect…' })).not.toBeInTheDocument();
  });

  it('offers Reconnect for a machine it could not log in to', async () => {
    listWith(box({ start_failure: NOT_CONNECTED }));
    open();
    const card = await boxCard();
    expect(within(card).getByTestId('computer-start-failure')).toHaveTextContent(NOT_CONNECTED.message);
    expect(within(card).getByRole('button', { name: 'Reconnect…' })).toBeInTheDocument();
    expect(within(card).queryByRole('button', { name: 'Start' })).not.toBeInTheDocument();
  });

  // A failed try at a machine that comes back by itself says nothing its
  // connection line, in its details, does not.
  it('shows no failure for one that did not answer, and offers to reconnect it', async () => {
    listWith(box({ start_failure: { ...NOT_CONNECTED, code: 'timeout', message: 'The connection timed out.', remedy: 'retry' } }));
    open();
    const card = await boxCard();
    expect(within(card).queryByTestId('computer-start-failure')).not.toBeInTheDocument();
    expect(within(card).queryByTestId('computer-connection')).not.toBeInTheDocument();
    expect(within(card).queryByRole('button', { name: 'Reinstall…' })).not.toBeInTheDocument();
    expect(within(card).getByRole('button', { name: 'Reconnect…' })).toBeInTheDocument();
    expect(within(card).queryByRole('button', { name: 'Start' })).not.toBeInTheDocument();
  });

  it('says how the machine connects in its details, not on its card', async () => {
    listWith(box({ start_failure: { ...NOT_CONNECTED, code: 'timeout', message: 'The connection timed out.', remedy: 'retry' } }));
    const user = userEvent.setup();
    open();
    await openDetails(user, 'build box');
    expect(await screen.findByTestId('computer-connection')).toHaveAttribute('data-state', 'stopped');
    expect(screen.queryByTestId('computer-start-failure')).not.toBeInTheDocument();
  });

  it('says why a computer in error failed, but offers no repair the routes would refuse', async () => {
    listWith(box({ status: 'error', start_failure: MARKED }));
    open();
    const card = await boxCard();
    expect(within(card).getByTestId('computer-start-failure')).toHaveTextContent(MARKED.message);
    expect(within(card).queryByRole('button', { name: 'Reinstall…' })).not.toBeInTheDocument();
    expect(within(card).queryByRole('button', { name: 'Reconnect…' })).not.toBeInTheDocument();
  });

  // Dropped as the attempt began and put back if it failed, the line would
  // move everything under it twice.
  it('keeps the failure and its fix, held, while a new connection is tried', async () => {
    listWith(box({ status: 'starting', provider_ref: 'box', start_failure: MARKED }));
    open();
    const card = await boxCard();
    expect(within(card).getByText('Connecting')).toBeInTheDocument();
    expect(within(card).getByTestId('computer-start-failure')).toHaveTextContent(MARKED.message);
    expect(within(card).getByRole('button', { name: 'Reinstall…' })).toBeDisabled();
  });

  it('says it in full in the details too, with the same fix', async () => {
    listWith(box({ start_failure: MARKED }));
    const user = userEvent.setup();
    open();
    await openDetails(user, 'build box');
    const panel = await screen.findByTestId('computer-start-failure');
    expect(panel).toHaveTextContent(MARKED.message);
    expect(within(panel).getByRole('button', { name: 'Reinstall…' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Start' })).not.toBeInTheDocument();
  });

  it('titles the panel beside the fix, and reads as a sentence on a page without it', async () => {
    listWith(box({ ssh: { ...box().ssh!, tunnel: true, tunnel_connected: false, runtime_profile: 'full' } }));
    const user = userEvent.setup();
    open();
    await openDetails(user, 'build box');
    const words = async () => (await screen.findByTestId('computer-connection')).textContent!;
    expect(await words()).toMatch(/^Disconnected(?!\.)/);
    expect(within(screen.getByTestId('computer-connection')).getByRole('button', { name: 'Reconnect…' })).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /^Python environment/ }));
    expect(await words()).toMatch(/^Disconnected\. /);
  });
});

it('keeps Reconnect, with why, for a machine paired elsewhere after a failure that held it', async () => {
  const user = userEvent.setup();
  listWith(box({ start_failure: { ...MARKED, code: 'use_refused', remedy: 'retry' }, ssh: { ...box().ssh!, paired_elsewhere: true } }));
  open();
  await openDetails(user, 'build box');
  expect(await screen.findByText(/connected to another account now/)).toBeInTheDocument();
  expect(screen.getByRole('button', { name: 'Reconnect…' })).toBeInTheDocument();
});

async function openReinstall(user: User) {
  const card = await boxCard();
  await user.click(within(card).getByRole('button', { name: 'Reinstall…' }));
  return screen.findByRole('dialog', { name: 'Reinstall build box' });
}

describe('Reinstall', () => {
  beforeEach(() => listWith(box({ start_failure: MARKED })));

  it('takes the folder back, saying another account may hold it, and starts', async () => {
    mockReinstall.mockImplementation(async () => acceptRestart());
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    const takeBack = within(dialog).getByRole('radio', { name: 'Take the folder back' });
    expect(takeBack).toBeChecked();
    expect(dialog).toHaveTextContent('possibly one from another LangAlpha account or server');
    expect(dialog).toHaveTextContent(`Keep using ${ROOT}.`);

    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    // Only from the computer it was shown holding the folder.
    expect(mockReinstall).toHaveBeenCalledWith(ID, { folder: 'take_back', take_over: 'c0ffee00' });
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Reinstall build box' })).not.toBeInTheDocument());
    // The 202 arms the status stream, and the failure it fixed is gone.
    const card = await boxCard();
    expect(within(card).getByText('Connecting')).toBeInTheDocument();
    expect(within(card).queryByTestId('computer-start-failure')).not.toBeInTheDocument();
  });

  it.each([
    { built: false, unfinished: true, choice: 'Take the folder back' },
    { built: false, unfinished: false, choice: 'Use a new folder' },
    { built: false, unfinished: null, choice: 'Take the folder back' },
    { built: true, unfinished: false, choice: 'Take the folder back' },
  ])('starts on "$choice" (built: $built, holder unfinished: $unfinished)', async ({ built, unfinished, choice }) => {
    listWith(box({ provider_ref: built ? 'box' : null, start_failure: { ...MARKED, owner_unfinished: unfinished } }));
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    expect(within(dialog).getByRole('radio', { name: choice })).toBeChecked();
    const says = expect(dialog);
    (unfinished ? says : says.not).toHaveTextContent("A LangAlpha setup that didn't finish holds it now.");
  });

  it('moves to a new folder beside the old one, saying the files come back from backup', async () => {
    mockReinstall.mockResolvedValue({ computer_id: ID, status: 'starting' });
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('radio', { name: 'Use a new folder' }));
    const folder = within(dialog).getByRole('textbox', { name: 'New folder' });
    expect(folder).toHaveValue(`${ROOT}-2`);
    expect(dialog).toHaveTextContent('Workspace files come back from their backup.');

    await user.clear(folder);
    await user.type(folder, '~/langalpha-work');
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    expect(mockReinstall).toHaveBeenCalledWith(ID, { folder: 'new', root_dir: '~/langalpha-work' });
  });

  it('says workspace files stay in the old folder when backup is off', async () => {
    listWith(box({ start_failure: MARKED, files_backup: false }));
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('radio', { name: 'Use a new folder' }));
    expect(dialog).toHaveTextContent(`Backup is off for this computer, so workspace files stay in ${ROOT}.`);
  });

  it("shows the server's sentence when the folder is another of the user's computers", async () => {
    const message = 'The folder is Research box, one of your computers. Remove it to free the folder.';
    mockReinstall.mockRejectedValue(refusal(409, { code: 'folder_owned', message }));
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(message);
    expect(within(dialog).queryByRole('button', { name: 'Take this folder' })).not.toBeInTheDocument();
  });

  it('offers to take a new folder another computer holds, or another path', async () => {
    mockReinstall
      .mockRejectedValueOnce(refusal(409, { code: 'folder_marked', message: 'marked', owner: 'feed0001' }))
      .mockResolvedValueOnce({ computer_id: ID, status: 'starting' });
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('radio', { name: 'Use a new folder' }));
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    const alert = await within(dialog).findByRole('alert');
    expect(alert).toHaveTextContent("That folder is another computer's");
    expect(alert).toHaveTextContent('Or enter another folder.');

    await user.click(within(alert).getByRole('button', { name: 'Take this folder' }));
    expect(mockReinstall).toHaveBeenLastCalledWith(ID, { folder: 'new', root_dir: `${ROOT}-2`, take_over: 'feed0001' });
  });

  it('no longer offers to take the folder once another path is typed', async () => {
    mockReinstall.mockRejectedValue(refusal(409, { code: 'folder_marked', message: 'marked', owner: 'feed0001' }));
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('radio', { name: 'Use a new folder' }));
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    await within(dialog).findByRole('button', { name: 'Take this folder' });
    await user.type(within(dialog).getByRole('textbox', { name: 'New folder' }), 'x');
    expect(within(dialog).queryByRole('button', { name: 'Take this folder' })).not.toBeInTheDocument();
  });

  it('asks again when another computer marked the folder since, and takes it from that one', async () => {
    mockReinstall
      .mockRejectedValueOnce(refusal(409, { code: 'folder_marked', message: 'marked', owner: 'feed0001' }))
      .mockResolvedValueOnce({ computer_id: ID, status: 'starting' });
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    const alert = await within(dialog).findByRole('alert');
    expect(alert).toHaveTextContent('Taking it back stops that computer working there.');

    await user.click(within(alert).getByRole('button', { name: 'Take it back from that computer' }));
    expect(mockReinstall).toHaveBeenLastCalledWith(ID, { folder: 'take_back', take_over: 'feed0001' });
  });

  it('takes over a setup shown as unfinished only while it is, then asks as for a working computer', async () => {
    listWith(box({ start_failure: { ...MARKED, owner_unfinished: true, message: `${ROOT} is held by a setup that didn't finish.` } }));
    mockReinstall
      .mockRejectedValueOnce(refusal(409, { code: 'folder_marked', message: 'marked', owner: MARKED.owner }))
      .mockResolvedValueOnce({ computer_id: ID, status: 'starting' });
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    expect(mockReinstall).toHaveBeenLastCalledWith(ID, {
      folder: 'take_back',
      take_over: MARKED.owner,
      take_over_unfinished: true,
    });

    const alert = await within(dialog).findByRole('alert');
    expect(dialog).not.toHaveTextContent("didn't finish");
    await user.click(within(dialog).getByRole('radio', { name: 'Use a new folder' }));
    expect(dialog).not.toHaveTextContent("didn't finish");
    await user.click(within(dialog).getByRole('radio', { name: 'Take the folder back' }));
    await user.click(within(alert).getByRole('button', { name: 'Take it back from that computer' }));
    expect(mockReinstall).toHaveBeenLastCalledWith(ID, { folder: 'take_back', take_over: MARKED.owner });
  });

  it('keeps the finished setup described as finished after another request is refused', async () => {
    listWith(box({ start_failure: { ...MARKED, owner_unfinished: true, message: `${ROOT} is held by a setup that didn't finish.` } }));
    mockReinstall
      .mockRejectedValueOnce(refusal(409, { code: 'folder_marked', message: 'marked', owner: MARKED.owner }))
      .mockRejectedValueOnce(refusal(422, { code: 'root_dir', message: 'That folder holds files.' }));
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    await within(dialog).findByRole('alert');
    await user.click(within(dialog).getByRole('radio', { name: 'Use a new folder' }));
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));

    await waitFor(() => expect(within(dialog).getByRole('alert')).toHaveTextContent('That folder holds files.'));
    expect(dialog).not.toHaveTextContent("didn't finish");
  });

  it('offers only a new folder when the folder cannot be used at all', async () => {
    listWith(
      box({ start_failure: { ...MARKED, code: 'root_dir', owner: null, message: `${ROOT} holds files.` } }),
    );
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    expect(within(dialog).queryByRole('radio', { name: 'Take the folder back' })).not.toBeInTheDocument();
    expect(within(dialog).getByRole('radio', { name: 'Use a new folder' })).toBeChecked();
  });

  it("shows why a new folder can't be used, in the server's words", async () => {
    const message = '/home/dev/langalpha-2 holds files. Pick an empty folder.';
    mockReinstall.mockRejectedValue(refusal(422, { code: 'root_dir', message }));
    const user = userEvent.setup();
    open();
    const dialog = await openReinstall(user);
    await user.click(within(dialog).getByRole('radio', { name: 'Use a new folder' }));
    await user.click(within(dialog).getByRole('button', { name: 'Reinstall' }));
    expect(await within(dialog).findByRole('alert')).toHaveTextContent(message);
  });
});

describe('Reconnect over SSH', () => {
  const NEW_KEY = 'SHA256:newHostKey';
  const probe: SshProbeResult = {
    host_key: 'ssh-ed25519 AAAAnew', fingerprint: NEW_KEY, os: 'Linux', arch: 'x86_64', distro: 'Ubuntu 24.04',
    home: '/home/dev', shell: '/bin/bash', is_root: false, has_sudo: true, disk_free_bytes: null, supported: true,
    problems: [], suggested_root_dir: ROOT, hostname: 'box', helper: false,
  };
  const READY: SshPairingStatus = {
    status: 'ready', expires_at: '2026-10-25T17:00:00Z', error: null,
    target: { host: 'box', port: 22, username: 'dev', tunnel_id: 'tun-9' },
    probe,
    machine: { username: 'dev', hostname: 'box', os: 'Linux', addresses: [] },
  };

  beforeEach(() => {
    listWith(box({ start_failure: NOT_CONNECTED }));
    mockMint.mockResolvedValue({
      token: 'tok-re', script_url: 'https://api.example.com/s', command: 'curl https://api.example.com/s | sh',
      expires_at: '2026-10-25T17:00:00Z', local_only: false,
    });
    mockPairing.mockResolvedValue(READY);
  });

  async function openReconnect(user: User) {
    const card = await boxCard();
    await user.click(within(card).getByRole('button', { name: 'Reconnect…' }));
    return screen.findByRole('dialog', { name: 'Reconnect build box' });
  }

  it("pairs with a command minted for this computer and keeps its folder", async () => {
    const user = userEvent.setup();
    open();
    const dialog = await openReconnect(user);
    await within(dialog).findByTestId('ssh-ready');
    expect(mockMint).toHaveBeenCalledWith({ computerId: ID });
    expect(dialog).toHaveTextContent(`Workspaces stay in ${ROOT}.`);
    // What only a new machine chooses is not offered again.
    expect(within(dialog).queryByRole('button', { name: 'Use a different machine' })).not.toBeInTheDocument();
    expect(within(dialog).queryByRole('checkbox', { name: 'Back up workspace files' })).not.toBeInTheDocument();
    expect(within(dialog).queryByTestId('ssh-preview-notice')).not.toBeInTheDocument();
    // The script's tunnel runs as its own service already.
    expect(dialog).not.toHaveTextContent('systemctl');
  });

  it('warns before moving the computer to a machine that holds nothing of it', async () => {
    mockReconnect
      .mockRejectedValueOnce(refusal(409, { code: 'different_machine', message: 'box holds nothing of this computer.' }))
      .mockImplementationOnce(async () => acceptRestart());
    const user = userEvent.setup();
    open();
    const dialog = await openReconnect(user);
    await within(dialog).findByTestId('ssh-ready');
    await user.click(within(dialog).getByRole('button', { name: 'Reconnect' }));
    const alert = await within(dialog).findByRole('alert');
    expect(alert).toHaveTextContent("This isn't the machine build box was on");
    expect(alert).toHaveTextContent('anything never backed up stays on the old machine');
    expect(within(dialog).queryByRole('button', { name: 'Reconnect' })).not.toBeInTheDocument();

    await user.click(within(dialog).getByRole('button', { name: 'Move to this machine' }));
    expect(mockReconnect).toHaveBeenLastCalledWith(ID, {
      host: 'box', port: 22, username: 'dev', tunnel_id: 'tun-9', host_key: 'ssh-ed25519 AAAAnew', move: true,
    });
  });

  it('says the files stay on the old machine when backup is off', async () => {
    listWith(box({ start_failure: NOT_CONNECTED, files_backup: false }));
    mockReconnect.mockRejectedValueOnce(refusal(409, { code: 'different_machine', message: 'box holds nothing of this computer.' }));
    const user = userEvent.setup();
    open();
    const dialog = await openReconnect(user);
    await within(dialog).findByTestId('ssh-ready');
    await user.click(within(dialog).getByRole('button', { name: 'Reconnect' }));
    const alert = await within(dialog).findByRole('alert');
    expect(alert).toHaveTextContent('Backup is off for this computer, so workspace files stay on the old machine');
    expect(alert).toHaveTextContent('a workspace backed up before then offers to restore that backup');
    expect(alert).not.toHaveTextContent('Workspace files come back from their backup');
    expect(within(dialog).getByRole('button', { name: 'Move to this machine' })).toBeInTheDocument();
  });

  it('adds the machine as a computer of its own instead of moving this one there', async () => {
    mockReconnect.mockRejectedValueOnce(refusal(409, { code: 'different_machine', message: 'box holds nothing of this computer.' }));
    const user = userEvent.setup();
    open();
    const dialog = await openReconnect(user);
    await within(dialog).findByTestId('ssh-ready');
    await user.click(within(dialog).getByRole('button', { name: 'Reconnect' }));
    const alert = await within(dialog).findByRole('alert');
    expect(alert).toHaveTextContent('To keep both, add this machine as a computer of its own, and reconnect build box to the machine it was on.');

    await user.click(within(alert).getByRole('button', { name: 'Add this machine as a new computer' }));
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Reconnect build box' })).not.toBeInTheDocument());
    const create = await screen.findByRole('dialog', { name: 'New computer' });
    expect(await within(create).findByTestId('ssh-setup')).toBeInTheDocument();
    expect(mockReconnect).toHaveBeenCalledTimes(1);
  });

  it('sends where the machine was reached, and starts it', async () => {
    mockReconnect.mockImplementation(async () => acceptRestart());
    const user = userEvent.setup();
    open();
    const dialog = await openReconnect(user);
    await within(dialog).findByTestId('ssh-ready');
    await user.click(within(dialog).getByRole('button', { name: 'Reconnect' }));
    expect(mockReconnect).toHaveBeenCalledWith(ID, {
      host: 'box', port: 22, username: 'dev', tunnel_id: 'tun-9', host_key: 'ssh-ed25519 AAAAnew',
    });
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Reconnect build box' })).not.toBeInTheDocument());
    const card = await boxCard();
    expect(within(card).getByText('Connecting')).toBeInTheDocument();
    expect(within(card).queryByTestId('computer-start-failure')).not.toBeInTheDocument();
  });

  it('offers to take the folder back when the machine answered but its folder is held', async () => {
    mockReconnect
      .mockRejectedValueOnce(refusal(409, { code: 'folder_marked', message: 'marked', owner: 'feed0002' }))
      .mockResolvedValueOnce({ computer_id: ID, status: 'starting' });
    const user = userEvent.setup();
    open();
    const dialog = await openReconnect(user);
    await within(dialog).findByTestId('ssh-ready');
    await user.click(within(dialog).getByRole('button', { name: 'Reconnect' }));
    const alert = await within(dialog).findByRole('alert');
    expect(alert).toHaveTextContent("That folder is another computer's");
    await user.click(within(alert).getByRole('button', { name: 'Take the folder back' }));
    expect(mockReconnect).toHaveBeenLastCalledWith(ID, expect.objectContaining({ host: 'box', take_over: 'feed0002' }));
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Reconnect build box' })).not.toBeInTheDocument());
  });

  it('keeps a confirmed move when the folder there is held and taken back', async () => {
    mockReconnect
      .mockRejectedValueOnce(refusal(409, { code: 'different_machine', message: 'box holds nothing of this computer.' }))
      .mockRejectedValueOnce(refusal(409, { code: 'folder_marked', message: 'marked', owner: 'feed0002' }))
      .mockResolvedValueOnce({ computer_id: ID, status: 'starting' });
    const user = userEvent.setup();
    open();
    const dialog = await openReconnect(user);
    await within(dialog).findByTestId('ssh-ready');
    await user.click(within(dialog).getByRole('button', { name: 'Reconnect' }));
    await user.click(await within(dialog).findByRole('button', { name: 'Move to this machine' }));
    const alert = await within(dialog).findByRole('alert');
    await user.click(await within(alert).findByRole('button', { name: 'Take the folder back' }));

    // The move was confirmed once: taking the folder there does not ask again.
    expect(mockReconnect).toHaveBeenLastCalledWith(ID, expect.objectContaining({ move: true, take_over: 'feed0002' }));
  });
});

// The pairing command sets up the script's own tunnel, which needs an SSH
// server a helper's machine has none of: its helper pairs with the URL.
describe('Reconnect of a Linux helper', () => {
  const WAITING: SshPairingStatus = {
    status: 'waiting', expires_at: '2026-10-25T17:00:00Z', machine: null, target: null, probe: null, error: null,
  };

  it('shows the one command that also installs the helper, where the server hosts it', async () => {
    listWith(box({
      start_failure: null,
      ssh: { host: 'box', port: 22, username: 'dev', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux' },
    }));
    mockMint.mockResolvedValue({
      token: 'tok-re', linux_helper_pairing_code: 'abcd1234', script_url: 'https://api.example.com/s/script', command: 'curl one | sh',
      linux_helper_command: 'curl helper | sh', cli_command: 'LANGALPHA_CODE=tok-re npx langalpha@latest connect',
      expires_at: '2026-10-25T17:00:00Z', local_only: false,
    });
    mockPairing.mockResolvedValue(WAITING);
    const user = userEvent.setup();
    open();
    await user.click(within(await boxCard()).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect build box' });
    await within(dialog).findByText('LANGALPHA_CODE=tok-re npx langalpha@latest connect');
    expect(mockMint).toHaveBeenCalledWith({ computerId: ID });
    expect(dialog).toHaveTextContent('Run this on that computer as dev');
    // The one way: no older steps beside it, and no SSH server to turn to.
    for (const name of ['Existing helper', 'Use SSH instead', 'Set it up by hand']) {
      expect(within(dialog).queryByRole('button', { name })).not.toBeInTheDocument();
    }
    await user.click(within(dialog).getByRole('button', { name: 'Without Node.js' }));
    expect(within(dialog).getByText('curl helper | sh')).toBeInTheDocument();
  });

  it.each([
    ['Windows (Ubuntu 24.04 LTS)', false, 'on-windows'],
    // Added before its probe named Windows.
    ['Ubuntu 24.04 LTS', true, 'on-windows'],
    ['Ubuntu 24.04 LTS', false, 'npx it'],
  ])('starts on the command for %s (WSL: %s)', async (distro, wsl, shown) => {
    const health = { reason: 'silent', since: null, detail: { wsl }, helper_version: null, crashes_24h: 0, reported_at: null };
    listWith(box({
      start_failure: null,
      ssh: { host: 'box', port: 22, username: 'dev', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux', distro, health },
    }));
    mockMint.mockResolvedValue({
      token: 'tok-re', linux_helper_pairing_code: 'abcd1234', script_url: 'https://api.example.com/s/script', command: 'curl one | sh',
      linux_helper_command: 'curl helper | sh', cli_command: 'npx it', windows_command: 'on-windows',
      expires_at: '2026-10-25T17:00:00Z', local_only: false,
    });
    mockPairing.mockResolvedValue(WAITING);
    const user = userEvent.setup();
    open();
    await user.click(within(await boxCard()).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect build box' });
    expect(await within(dialog).findByText(shown)).toBeInTheDocument();
    // A Linux machine has no Windows to run one in.
    expect(!!within(dialog).queryByRole('button', { name: 'Windows' })).toBe(shown === 'on-windows');
  });

  it('shows no commands for a service while the one to run is on its way', async () => {
    listWith(box({
      start_failure: null,
      ssh: { host: 'box', port: 22, username: 'dev', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux', distro: 'Windows (Ubuntu 24.04 LTS)' },
    }));
    mockMint.mockReturnValue(new Promise(() => {}));
    const user = userEvent.setup();
    open();
    await user.click(within(await boxCard()).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect build box' });
    // A PC that is offline is offered its own fix first.
    await user.click(await within(dialog).findByRole('button', { name: 'Use a command' }));
    expect(await within(dialog).findByText('Getting your command...')).toBeInTheDocument();
    expect(within(dialog).queryByTestId('reconnect-helper')).toBeNull();
  });

  it('offers the fix on a Windows PC, with the command one step away', async () => {
    listWith(box({
      start_failure: null,
      ssh: { host: 'box', port: 22, username: 'dev', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux', distro: 'Windows (Ubuntu 24.04 LTS)' },
    }));
    mockMint.mockResolvedValue({
      token: 'tok-re', script_url: 'https://api.example.com/s/script', command: 'curl one | sh',
      linux_helper_command: 'curl helper | sh', cli_command: 'npx it', windows_command: 'on-windows', windows_fix_link: 'langalpha-tunnel-1:fix',
      expires_at: '2026-10-25T17:00:00Z', local_only: false,
    });
    mockPairing.mockResolvedValue(WAITING);
    const user = userEvent.setup();
    const { unmount } = open();
    await user.click(within(await boxCard()).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect build box' });
    expect(await within(dialog).findByTestId('windows-fix')).toBeInTheDocument();
    expect(within(dialog).queryByText('on-windows')).toBeNull();
    await user.click(within(dialog).getByRole('button', { name: 'Use a command' }));
    expect(await within(dialog).findByText('on-windows')).toBeInTheDocument();
    unmount();

    // Sent here by that fix, which could not do without a new command.
    open({ view: 'details', computerId: ID, reconnect: 'command' });
    expect(await screen.findByText('on-windows')).toBeInTheDocument();
    expect(screen.queryByTestId('windows-fix')).toBeNull();
  });

  it("shows the helper's own commands with the minted URL, where the server hosts no helper", async () => {
    listWith(box({
      start_failure: NOT_CONNECTED,
      ssh: { host: 'box', port: 22, username: 'dev', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux' },
    }));
    mockMint.mockResolvedValue({
      token: 'tok-re', linux_helper_pairing_code: 'abcd1234', script_url: 'https://api.example.com/s', command: 'curl https://api.example.com/s | sh',
      expires_at: '2026-10-25T17:00:00Z', local_only: false,
    });
    mockPairing.mockResolvedValue(WAITING);
    const user = userEvent.setup();
    open();
    const card = await boxCard();
    await user.click(within(card).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect build box' });
    const existing = await within(dialog).findByRole('button', { name: 'Existing helper' });
    expect(dialog.innerHTML).not.toContain('https://api.example.com/s');
    await user.click(existing);
    const steps = await within(dialog).findByTestId('reconnect-helper');
    // A request left in the helper's folder, as the Mac app leaves one: every
    // helper takes it while it runs, and no process's arguments hold the token.
    await within(steps).findByText(
      "(cd <folder> && printf 'url=%s\\nid=reconnect\\n' 'https://api.example.com/s' > pairing.new && mv pairing.new pairing)",
    );
    expect(mockMint).toHaveBeenCalledWith({ computerId: ID });
    expect(steps).toHaveTextContent('as dev');
    expect(within(steps).getByText('systemctl --user start langalpha-helper')).toBeInTheDocument();
    expect(steps).not.toHaveTextContent('systemctl --user stop');
    // <folder> is the helper's own --dir, not the computer's folder.
    expect(within(steps).getByTestId('reconnect-helper-note')).toHaveTextContent(
      "<folder> is the folder after --dir in the helper's service (its ExecStart line), not the one workspaces stay in.",
    );
    expect(dialog).not.toHaveTextContent('curl');
    expect(within(dialog).queryByRole('button', { name: 'Set it up by hand' })).not.toBeInTheDocument();
  });

  it.each(['failed', 'unsupported'])('retries a %s package pairing for the same computer', async (reason) => {
    listWith(box({
      start_failure: NOT_CONNECTED,
      ssh: { host: 'box', port: 22, username: 'dev', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux' },
    }));
    const link = { script_url: 'https://api.example.com/s', command: 'private', expires_at: WAITING.expires_at };
    mockMint.mockResolvedValueOnce({ ...link, token: 'old', linux_helper_pairing_code: 'abcd1234' })
      .mockResolvedValueOnce({ ...link, token: 'new', linux_helper_pairing_code: '1234abcd' });
    mockPairing.mockResolvedValueOnce(reason === 'unsupported' ? {
      ...WAITING, status: 'ready', target: { host: 'box', port: 22, username: 'dev', tunnel_id: 'tun-9' },
      probe: { helper: true, supported: false, problems: ['Missing bash'] },
    } : { ...WAITING, status: 'failed', error: { code: 'script_failed', message: 'Connection failed' } })
      .mockResolvedValue(WAITING);
    const user = userEvent.setup();
    open();
    await user.click(within(await boxCard()).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect build box' });
    await user.click(await within(dialog).findByRole('button', { name: 'Linux / WSL helper' }));
    if (reason === 'unsupported') expect(await within(dialog).findByText('Missing bash')).toBeVisible();
    await user.click(await within(dialog).findByRole('button', { name: 'Get a new link and code' }));
    expect(await within(dialog).findByText('1234abcd')).toBeVisible();
    expect(mockMint).toHaveBeenLastCalledWith({ computerId: ID });
    expect(mockPairing).toHaveBeenLastCalledWith('new');
  });

  it('leaves nothing to run on the machine once the helper has paired', async () => {
    listWith(box({
      start_failure: NOT_CONNECTED,
      ssh: { host: 'box', port: 22, username: 'dev', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux' },
    }));
    mockMint.mockResolvedValue({
      token: 'tok-re', script_url: 'https://api.example.com/s', command: 'curl https://api.example.com/s | sh',
      expires_at: '2026-10-25T17:00:00Z', local_only: false,
    });
    mockPairing.mockResolvedValue({
      status: 'ready', expires_at: '2026-10-25T17:00:00Z', error: null,
      target: { host: 'box', port: 22, username: 'dev', tunnel_id: 'tun-9' },
      probe: {
        host_key: 'ssh-ed25519 AAAAnew', fingerprint: 'SHA256:newHostKey', os: 'Linux', arch: 'x86_64', distro: 'Ubuntu 24.04',
        home: '/home/dev', shell: '/bin/bash', is_root: false, has_sudo: true, disk_free_bytes: null, supported: true,
        problems: [], suggested_root_dir: ROOT, hostname: 'box', helper: true,
      },
      machine: { username: 'dev', hostname: 'box', os: 'Linux', addresses: [] },
    });
    const user = userEvent.setup();
    open();
    const card = await boxCard();
    await user.click(within(card).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect build box' });
    await within(dialog).findByTestId('ssh-ready');
    // The running helper paired itself: there is no service to start again.
    expect(dialog).not.toHaveTextContent('systemctl');
    expect(within(dialog).queryByTestId('reconnect-helper')).not.toBeInTheDocument();
    expect(within(dialog).getByRole('button', { name: 'Reconnect' })).toBeInTheDocument();
  });

  it('says a pairing could not be had and asks again, with no form by hand', async () => {
    listWith(box({
      start_failure: NOT_CONNECTED,
      ssh: { host: 'box', port: 22, username: 'dev', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux' },
    }));
    mockMint.mockRejectedValueOnce(new Error('boom'));
    mockMint.mockResolvedValue({
      token: 'tok-re', script_url: 'https://api.example.com/s', command: 'curl https://api.example.com/s | sh',
      expires_at: '2026-10-25T17:00:00Z', local_only: false,
    });
    mockPairing.mockResolvedValue(WAITING);
    const user = userEvent.setup();
    open();
    const card = await boxCard();
    await user.click(within(card).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect build box' });
    const unavailable = await within(dialog).findByTestId('reconnect-helper-unavailable');
    expect(within(unavailable).getByRole('alert')).toHaveTextContent('Could not get a pairing for this machine.');
    expect(within(dialog).queryByTestId('ssh-manual')).not.toBeInTheDocument();

    await user.click(within(unavailable).getByRole('button', { name: 'Try again' }));
    await within(dialog).findByTestId('reconnect-helper');
    expect(mockMint).toHaveBeenCalledTimes(2);
  });
});

describe('Reconnect of a Mac from a browser', () => {
  it('says to reconnect it from the app on that Mac', async () => {
    listWith(box({
      name: 'alex-mac',
      root_dir: '/Users/alex/langalpha',
      start_failure: { ...NOT_CONNECTED, code: 'not_connected', message: 'alex-mac is not connected.' },
      ssh: { host: 'alex-mac', port: 22, username: 'alex', fingerprint: OLD_KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Darwin' },
    }));
    const user = userEvent.setup();
    open();
    const card = await screen.findByRole('article', { name: 'alex-mac' });
    await user.click(within(card).getByRole('button', { name: 'Reconnect…' }));
    const dialog = await screen.findByRole('dialog', { name: 'Reconnect alex-mac' });
    expect(within(dialog).getByTestId('reconnect-elsewhere')).toHaveTextContent(
      'Open LangAlpha on that Mac and choose Reconnect there.',
    );
    expect(within(dialog).queryByRole('button', { name: 'Reconnect' })).not.toBeInTheDocument();
    expect(mockMint).not.toHaveBeenCalled();
  });
});
