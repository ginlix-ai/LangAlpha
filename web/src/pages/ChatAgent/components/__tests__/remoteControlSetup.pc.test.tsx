/**
 * Adding this PC in the Windows app, against a stubbed desktop bridge: the
 * same setup as a Mac's in a PC's words, the steps of a setup that takes
 * minutes, a restart that waits, the user's own Linux, and the reconnect the
 * shell makes itself. What is the same on both is tested in
 * `remoteControlSetup.test.tsx`; a browser on Windows, in
 * `CreateComputerDialog.test.tsx`.
 */
import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from 'vitest';
import { act, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import type { RemoteControlProgress, RemoteControlResult, RemoteControlStatus } from '@/lib/desktop';
import { queryKeys } from '@/lib/queryKeys';
import { createTestQueryClient, renderWithProviders } from '@/test/utils';
import type { Computer, SshPairingStatus } from '@/types/api';

const bridge = vi.hoisted(() => {
  const b: Record<string, unknown> = { version: '0.9.0', platform: 'win32' };
  (window as unknown as { langalphaDesktop: unknown }).langalphaDesktop = b;
  return b;
});

vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'oss', isPlatformMode: false, APP_ENTRY_PATH: '/' }));
vi.mock('@/lib/clientOs', async (original) => ({ ...(await original<object>()), clientOs: () => 'windows' }));
vi.mock('../../utils/api', () => ({
  getComputers: vi.fn(),
  getComputerProviders: vi.fn(),
  getWorkspaceQuota: vi.fn(async () => ({ performance: null, max: null, always_on: null })),
  createSshPairing: vi.fn(),
  getSshPairing: vi.fn(),
  connectSshPairing: vi.fn(),
  probeSsh: vi.fn(),
  getSshKey: vi.fn(),
}));

import { forgetSetup, setupUnderWay } from '@/pages/ThisMac/setupUnderWay';

import { createSshPairing, getComputerProviders, getComputers, getSshPairing } from '../../utils/api';
import CreateComputerDialog from '../CreateComputerDialog';
import { ComputerNotes } from '../computerParts';
import { MacTroubleNotice } from '../MacTroubleNotice';
import ReconnectDialog from '../ReconnectDialog';
import { remoteControlPhase } from '../remoteControlSetupState';

type Supported = Extract<RemoteControlStatus, { supported: true }>;

const KEY = 'SHA256:pcKey';
const SCRIPT = 'https://api.example.com/api/v1/computers/ssh/pairings/tok/script';
const UNPAIRED: Supported = {
  supported: true, service: 'off', helper: null, paired: false, fingerprint: null, account: 'Alex',
};
const PAIRED: Supported = { ...UNPAIRED, service: 'on', helper: 'connected', paired: true, fingerprint: KEY };
const READY = {
  status: 'ready', expires_at: '2026-12-29T12:15:00Z', error: null,
  machine: { username: 'alex', hostname: 'alex-pc', os: 'Linux', addresses: [] },
  target: { host: 'alex-pc', port: 22, username: 'alex', tunnel_id: 'tun-1' },
  probe: {
    host_key: 'ssh-ed25519 AAAA', fingerprint: KEY, os: 'Linux', arch: 'x86_64', distro: 'Windows 11', home: '/home/alex',
    shell: '/bin/bash', is_root: false, has_sudo: true, disk_free_bytes: null, supported: true, problems: [],
    suggested_root_dir: '/home/alex/langalpha', hostname: 'alex-pc', helper: true,
  },
} as SshPairingStatus;
const WAITING = { ...READY, status: 'waiting', machine: null, target: null, probe: null } as SshPairingStatus;

const pc = (over: Partial<Computer> = {}): Computer => ({
  computer_id: 'c-pc', user_id: 'u1', kind: 'ssh', name: 'alex-pc', status: 'stopped', resource_tier: 'standard',
  is_always_on: false, is_primary: false, root_dir: '/home/alex/langalpha',
  ssh: { host: 'alex-pc', port: 22, username: 'alex', fingerprint: KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Linux', distro: 'Windows 11' },
  ...over,
} as Computer);

let shell: RemoteControlStatus;
let enable: Mock;
let report: (progress: RemoteControlProgress) => void;
let answer: (result: RemoteControlResult) => void;

beforeEach(() => {
  shell = UNPAIRED;
  enable = vi.fn(() => new Promise<RemoteControlResult>((resolve) => { answer = resolve; }));
  report = () => {};
  answer = () => {};
  Object.assign(bridge, {
    getRemoteControl: vi.fn(async () => shell),
    enableRemoteControl: enable,
    disableRemoteControl: vi.fn(async () => UNPAIRED),
    restartRemoteControl: vi.fn(async () => shell),
    restartComputer: vi.fn(async () => true),
    onRemoteControlProgress: vi.fn((cb: typeof report) => {
      report = cb;
      return () => { report = () => {}; };
    }),
  });
  (getComputerProviders as Mock).mockResolvedValue({
    providers: [{ kind: 'daytona', is_default: true, allowed: null }, { kind: 'ssh', is_default: false, allowed: null }],
    tunnels: true, windows: true,
  });
  (getComputers as Mock).mockResolvedValue({ computers: [], total: 0 });
  (createSshPairing as Mock).mockResolvedValue({
    token: 'tok', command: 'sh', linux_helper_command: 'linux-command', windows_command: 'powershell-command',
    windows_fix_link: 'langalpha-tunnel-1:fix', script_url: SCRIPT, expires_at: '2026-12-29T12:15:00Z', local_only: false,
  });
  (getSshPairing as Mock).mockResolvedValue(WAITING);
});
afterEach(async () => {
  // One call to the shell at a time, so a try left open would hold the next test's.
  await act(async () => answer({ ok: false, error: 'cancelled', status: UNPAIRED }));
  vi.clearAllMocks();
  localStorage.clear();
});

const newComputer = () =>
  renderWithProviders(<CreateComputerDialog onClose={() => {}} onSubmit={vi.fn()} busy={false} error={null} />);
const say = (progress: RemoteControlProgress) => act(async () => report(progress));
const reply = (result: RemoteControlResult) => act(async () => answer(result));

async function agree(user: ReturnType<typeof userEvent.setup>) {
  await user.click(await screen.findByRole('radio', { name: 'This PC' }));
  await user.click(await screen.findByRole('checkbox', { name: /^I understand LangAlpha Agent can run commands and change files on this PC as Alex/ }));
}
async function turnOn(user: ReturnType<typeof userEvent.setup>) {
  await user.click(screen.getByRole('button', { name: 'Turn on remote control' }));
  await waitFor(() => expect(enable).toHaveBeenCalled());
}

/** Each step's state, in order. */
const steps = () =>
  within(screen.getByTestId('remote-control-steps')).getAllByRole('listitem').map((li) => li.getAttribute('data-step-state'));

describe('New computer in the Windows app', () => {
  it('sets This PC up itself, in words about a PC, with no command to paste', async () => {
    const user = userEvent.setup();
    newComputer();
    await user.click(await screen.findByRole('radio', { name: 'This PC' }));
    const setup = await screen.findByTestId('remote-control-setup');
    expect(setup).toHaveTextContent(/work in a Linux environment on this PC/);
    expect(setup).toHaveTextContent(/notification area/);
    expect(setup).toHaveTextContent(/Windows Settings, under Apps, Installed apps/);
    expect(setup).not.toHaveTextContent(/Mac|macOS|System Settings|Login Items/);
    expect(screen.queryByText('powershell-command')).toBeNull();
    expect(createSshPairing).not.toHaveBeenCalled();
    expect(screen.getAllByRole('radio', { name: 'This PC' })).toHaveLength(1);
  });

  it('keeps to the command in an app too old to set the PC up', async () => {
    delete bridge.onRemoteControlProgress;
    shell = { ...UNPAIRED, supported: false, reason: 'platform', service: 'off', helper: null, paired: false, fingerprint: null };
    const user = userEvent.setup();
    newComputer();
    await user.click(await screen.findByRole('radio', { name: 'This PC' }));
    expect(await screen.findByText('powershell-command')).toBeInTheDocument();
    expect(screen.queryByTestId('remote-control-setup')).toBeNull();
  });

  it('shows how far the setup has come, a step passed over as done', async () => {
    const user = userEvent.setup();
    newComputer();
    await agree(user);
    await turnOn(user);
    // The shell is asking first, in a window that may be behind this one.
    expect(await screen.findByText(/asks you to confirm/)).toBeInTheDocument();
    await say({ step: 'windows' });
    expect(screen.queryByText(/asks you to confirm/)).toBeNull();
    await say({ step: 'download', percent: 41.6 });
    expect(screen.getByText('Windows is ready')).toBeInTheDocument();
    expect(steps()).toEqual(['done', 'active', 'todo', 'todo']);
    expect(screen.getByRole('progressbar')).toHaveAttribute('aria-valuenow', '42');
    // Heard late, it moves nothing back.
    await say({ step: 'windows' });
    expect(screen.getByRole('progressbar')).toBeInTheDocument();
    await say({ step: 'connect' });
    expect(screen.getByText('Linux environment downloaded')).toBeInTheDocument();
    expect(screen.getByText('Linux is set up')).toBeInTheDocument();
    // A step of a newer app's, which this page has no words for.
    await say({ step: 'polish' } as unknown as RemoteControlProgress);
    expect(steps()).toEqual(['done', 'done', 'done', 'active']);

    (getSshPairing as Mock).mockResolvedValue(READY);
    shell = PAIRED;
    await reply({ ok: true, status: PAIRED });
    expect(await screen.findByTestId('ssh-ready', {}, { timeout: 5000 })).toBeInTheDocument();
  });

  it('is not ready by the server alone, before the app has seen to it that the PC stays connected', () => {
    expect(remoteControlPhase({ step: 'starting', token: 'tok' }, READY)).toEqual({ kind: 'working', stage: 'connecting' });
    expect(remoteControlPhase({ step: 'enabled', token: 'tok' }, READY).kind).toBe('ready');
  });

  it("works in the user's own Linux when they pick it, which nothing is downloaded for", async () => {
    shell = { ...UNPAIRED, linux: [{ id: 'Ubuntu', name: 'Ubuntu' }] };
    const user = userEvent.setup();
    newComputer();
    await agree(user);
    const toggle = screen.getByRole('button', { name: 'Use a Linux environment you already have' });
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    await user.click(toggle);
    await user.click(await screen.findByRole('radio', { name: 'Ubuntu' }));
    await turnOn(user);
    expect(enable).toHaveBeenCalledWith(SCRIPT, { linux: 'Ubuntu', pc: true });
    await say({ step: 'windows' });
    expect(screen.queryByText('Downloading the Linux environment')).toBeNull();
    expect(steps()).toEqual(['active', 'todo', 'todo']);
  });

  it('offers no such choice to a user with none, and asks for a new one by saying nothing', async () => {
    const user = userEvent.setup();
    newComputer();
    await agree(user);
    expect(screen.queryByTestId('remote-control-linux')).toBeNull();
    await turnOn(user);
    expect(enable).toHaveBeenCalledWith(SCRIPT, { pc: true });
  });

  it('offers the restart Windows needs, and keeps the setup for after it until it is left', async () => {
    const user = userEvent.setup();
    const { unmount } = newComputer();
    await agree(user);
    await turnOn(user);
    await reply({ ok: false, error: 'needs_restart', status: UNPAIRED });
    const notice = await screen.findByTestId('remote-control-restart');
    expect(notice).toHaveTextContent(/WSL.*is installed.*opens again and carries on by itself/);
    expect(setupUnderWay()).toEqual({ linux: null, adding: true, leftSetup: false });
    // Restarting is a yes again, after a no that was not saved.
    forgetSetup();
    await user.click(screen.getByRole('button', { name: 'Restart now' }));
    expect(setupUnderWay()).toEqual({ linux: null, adding: true, leftSetup: false });
    expect(bridge.restartComputer).toHaveBeenCalledTimes(1);
    expect(enable).toHaveBeenCalledTimes(1);
    unmount();
    expect(setupUnderWay()).toBeNull();
    // It changed nothing, so nothing is turned off either.
    expect(bridge.disableRemoteControl).not.toHaveBeenCalled();
  });

  it('forgets it when another kind of computer is picked instead', async () => {
    const user = userEvent.setup();
    newComputer();
    await agree(user);
    await turnOn(user);
    await reply({ ok: false, error: 'needs_restart', status: UNPAIRED });
    await screen.findByTestId('remote-control-restart');
    await user.click(screen.getByRole('radio', { name: 'Daytona' }));
    await waitFor(() => expect(setupUnderWay()).toBeNull());
  });
});

describe('a PC that is away', () => {
  const reconnect = (queryClient = createTestQueryClient()) => renderWithProviders(
    <ReconnectDialog
      computer={pc()} thisMacIs={null} onClose={() => {}} onSubmit={vi.fn()} busy={false} error={null} onAddInstead={() => {}}
    />,
    { queryClient },
  );

  it('is started again by the app on it, with setting it up again one step away', async () => {
    shell = { ...PAIRED, helper: null };
    const user = userEvent.setup();
    reconnect();
    const fix = await screen.findByTestId('this-pc-fix');
    expect(screen.queryByTestId('windows-fix')).toBeNull();
    await user.click(within(fix).getByRole('button', { name: 'Restart connection' }));
    expect(bridge.restartRemoteControl).toHaveBeenCalledTimes(1);
    expect(await within(fix).findByText('Still not connected? Set it up again.')).toBeInTheDocument();
    await user.click(within(fix).getByRole('button', { name: 'Set it up again' }));
    expect(await screen.findByTestId('remote-control-disclosure')).toBeInTheDocument();
  });

  it('is set up again where the app gave up on starting it', async () => {
    shell = { ...PAIRED, helper: null, recovery: 'failed' };
    const queryClient = createTestQueryClient();
    queryClient.setQueryData(queryKeys.desktop.remoteControl(), shell);
    reconnect(queryClient);
    expect(await screen.findByTestId('remote-control-disclosure')).toBeInTheDocument();
    expect(screen.queryByTestId('this-pc-fix')).toBeNull();
  });

  it('is not kept for after a restart, since that would add a second computer', async () => {
    const user = userEvent.setup();
    reconnect();
    await user.click(await screen.findByRole('checkbox', { name: /^I understand LangAlpha Agent/ }));
    await turnOn(user);
    expect(createSshPairing).toHaveBeenCalledWith({ computerId: 'c-pc' });
    await reply({ ok: false, error: 'needs_restart', status: UNPAIRED });
    expect(await screen.findByTestId('remote-control-restart')).toHaveTextContent(/choose Reconnect again/);
    expect(setupUnderWay()).toBeNull();
  });

  it('has its command where it is another PC than this one', async () => {
    const user = userEvent.setup();
    reconnect();
    await user.click(await screen.findByRole('button', { name: 'alex-pc is another PC' }));
    expect(await screen.findByTestId('windows-fix')).toBeInTheDocument();
  });

  it.each(['keepsStopping', 'reconnecting'] as const)("offers its own fix beside the app's notice, which hides the line that held it, when %s", (trouble) => {
    renderWithProviders(<ComputerNotes computer={pc()} thisMac={{ trouble }} variant="overview" fix={<button type="button">Reconnect…</button>} />);
    expect(screen.getAllByRole('button', { name: 'Reconnect…' })).toHaveLength(1);
  });

  it.each(['paused', 'stopped', 'reconnecting', 'keepsStopping', 'noRoute'] as const)('reads as a PC when %s', async (trouble) => {
    renderWithProviders(<MacTroubleNotice trouble={trouble} computer={pc()} />);
    const text = document.body.textContent ?? '';
    expect(text).toMatch(/PC/);
    expect(text).not.toMatch(/Mac|macOS|System Settings|Login Items/);
  });
});
