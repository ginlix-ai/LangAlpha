/**
 * The first run in the Windows app, over the real setup state and a stubbed
 * desktop bridge: asked of a PC the shell can set up and never of one whose
 * app is too old to, and carried on by itself, once, after the restart of
 * Windows a setup waited for. The rest is the Mac's (`ThisMacFirstRunGate.test.tsx`).
 */
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi, type Mock } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';

import type { RemoteControlResult, RemoteControlStatus } from '@/lib/desktop';
import { renderWithProviders } from '@/test/utils';
import type { Computer, SshPairingStatus } from '@/types/api';

const bridge = vi.hoisted(() => {
  const b: Record<string, unknown> = { version: '0.9.0', platform: 'win32' };
  (window as unknown as { langalphaDesktop: unknown }).langalphaDesktop = b;
  return b;
});

vi.mock('@/hooks/useOnboardingRoute', () => ({ useOnboardingRoute: () => ({ kind: 'answers' }) }));

const user = vi.hoisted(() => ({ updateCurrentUser: vi.fn(async (fields: Record<string, unknown>) => fields) }));
vi.mock('@/api/user', async (original) => ({ ...(await original<object>()), updateCurrentUser: user.updateCurrentUser }));

const api = vi.hoisted(() => ({
  getComputers: vi.fn(),
  getComputerProviders: vi.fn(),
  createComputer: vi.fn(),
  createSshPairing: vi.fn(),
  getSshPairing: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api', async (original) => ({ ...(await original<object>()), ...api }));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));
vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'light', preference: 'light', setPreference: () => {}, toggleTheme: () => {} }),
}));

import { ThisMacFirstRunGate } from '../ThisMacFirstRunGate';
import { askedOnThisMac, markAskedOnThisMac } from '../computerChoiceGate';
import { rememberSetup, setupUnderWay } from '../setupUnderWay';

const WAIT = { timeout: 5000 };
const KEY = 'SHA256:pcKey';
const UNPAIRED: RemoteControlStatus = {
  supported: true, service: 'off', helper: null, paired: false, fingerprint: null, account: 'Alex',
};
const PAIRED: RemoteControlStatus = {
  supported: true, service: 'on', helper: 'connected', paired: true, fingerprint: KEY, account: 'Alex',
};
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
const CLOUD: Partial<Computer> = { computer_id: 'c-cloud', name: 'Cloud One', kind: 'daytona', status: 'running', is_primary: true };

let result: RemoteControlResult;
let enable: Mock;

beforeAll(async () => {
  await Promise.all([import('../ThisMacFirstRun'), import('@/lib/framer')]);
});
beforeEach(() => {
  result = { ok: true, status: PAIRED };
  enable = vi.fn(async () => result);
  Object.assign(bridge, {
    getRemoteControl: vi.fn(async () => UNPAIRED),
    enableRemoteControl: enable,
    disableRemoteControl: vi.fn(async () => UNPAIRED),
    restartComputer: vi.fn(async () => true),
    onRemoteControlProgress: vi.fn(() => () => {}),
  });
  api.getComputers.mockResolvedValue({ computers: [], total: 0 });
  api.getComputerProviders.mockResolvedValue({ providers: [{ kind: 'daytona' }, { kind: 'ssh', allowed: true }], tunnels: true, windows: true });
  api.createSshPairing.mockResolvedValue({ token: 'tok', script_url: 'https://api.example.com/tok/script', command: '', expires_at: '', local_only: false });
  api.getSshPairing.mockResolvedValue(READY);
  api.createComputer.mockResolvedValue({
    computer_id: 'c-pc', name: 'alex-pc', kind: 'ssh', status: 'starting', is_primary: false, root_dir: '/home/alex/langalpha',
    files_backup: true, ssh: { fingerprint: KEY, helper: true, os: 'Linux', distro: 'Windows 11' },
  });
});
afterEach(() => {
  vi.clearAllMocks();
  vi.useRealTimers();
  document.body.replaceChildren();
  localStorage.clear();
});

const draw = () => renderWithProviders(<ThisMacFirstRunGate><div data-testid="app" /></ThisMacFirstRunGate>);
const press = (name: string) => act(async () => { fireEvent.click(screen.getByRole('button', { name })); });

describe('the first run on a PC', () => {
  it('asks where agents work, in words about a PC', async () => {
    draw();
    expect(await screen.findByText('Where should your agents work?', {}, WAIT)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Work on this PC' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Use the cloud' })).toBeInTheDocument();
    expect(document.body).not.toHaveTextContent(/\bMac\b/);
  });

  it('opens straight on the app in one too old to set the PC up, asking the shell and the server nothing', () => {
    delete bridge.onRemoteControlProgress;
    bridge.getRemoteControl = vi.fn(async () => ({ ...UNPAIRED, supported: false, reason: 'platform' }));
    draw();
    expect(screen.getByTestId('app')).toBeInTheDocument();
    expect(bridge.getRemoteControl).not.toHaveBeenCalled();
    expect(api.getComputers).not.toHaveBeenCalled();
    expect(askedOnThisMac('local-dev-user')).toBe(false);
  });

  it('asks nothing where the server takes no PC', async () => {
    api.getComputerProviders.mockResolvedValue({ providers: [{ kind: 'ssh', allowed: true }], tunnels: true, windows: false });
    draw();
    expect(await screen.findByTestId('app', {}, WAIT)).toBeInTheDocument();
  });
});

describe('after the restart a setup waited for', () => {
  it('opens at the setup already agreed to and starts it, once', async () => {
    api.getComputers.mockResolvedValue({ computers: [CLOUD], total: 1 });
    rememberSetup({ linux: 'Ubuntu', adding: false, leftSetup: false });
    draw();
    await waitFor(() => expect(enable).toHaveBeenCalledWith('https://api.example.com/tok/script', { linux: 'Ubuntu', pc: true }), WAIT);
    expect(screen.queryByText('Where should your agents work?')).toBeNull();
    expect(setupUnderWay()).toBeNull();
    await screen.findByTestId('ssh-ready', {}, WAIT);
    await press('Add this PC');
    expect(await screen.findByText(/^Home is moving to this PC/, {}, WAIT)).toBeInTheDocument();
    expect(api.createComputer).toHaveBeenCalledWith(expect.objectContaining({ make_primary: true }));
    expect(enable).toHaveBeenCalledTimes(1);
  });

  it('leaves Home where it is for one begun as a new computer, though this PC was asked before', async () => {
    api.getComputers.mockResolvedValue({ computers: [CLOUD], total: 1 });
    markAskedOnThisMac();
    rememberSetup({ linux: null, adding: true, leftSetup: false });
    draw();
    await screen.findByTestId('ssh-ready', {}, WAIT);
    expect(screen.queryByTestId('this-mac-backup-notice')).toBeNull();
    await press('Add this PC');
    expect(await screen.findByText(/Home stays where it is/, {}, WAIT)).toBeInTheDocument();
    expect(api.createComputer.mock.calls[0][0]).not.toHaveProperty('make_primary');
    expect(user.updateCurrentUser).not.toHaveBeenCalled();
  });

  it('keeps a second restart too, and Back forgets it', async () => {
    result = { ok: false, error: 'needs_restart', status: UNPAIRED };
    rememberSetup({ linux: null, adding: false, leftSetup: false });
    draw();
    expect(await screen.findByText('Restart this PC to finish', {}, WAIT)).toBeInTheDocument();
    expect(setupUnderWay()).toEqual({ linux: null, adding: false, leftSetup: false });
    await press('Back');
    expect(await screen.findByRole('button', { name: 'Work on this PC' }, WAIT)).toBeInTheDocument();
    expect(setupUnderWay()).toBeNull();
    expect(enable).toHaveBeenCalledTimes(1);
  });

  it('asks as at first when a day has passed', async () => {
    vi.useFakeTimers({ toFake: ['Date'], now: new Date('2026-12-28T09:00:00Z') });
    rememberSetup({ linux: null, adding: false, leftSetup: false });
    vi.setSystemTime(new Date('2026-12-29T09:00:01Z'));
    draw();
    expect(await screen.findByText('Where should your agents work?', {}, WAIT)).toBeInTheDocument();
    expect(enable).not.toHaveBeenCalled();
  });
});
