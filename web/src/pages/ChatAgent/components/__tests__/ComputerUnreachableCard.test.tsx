/**
 * The card of the thread's latest reply when its computer did not answer. It
 * follows the machine: on the Mac itself it offers the fix the shell can make
 * and sends the message once, after the Mac connects and never before; on any
 * other device it says since when, or that it is back.
 */
import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from 'vitest';
import { focusManager, onlineManager } from '@tanstack/react-query';
import { act, fireEvent, renderHook, screen } from '@testing-library/react';

import type { RemoteControlStatus } from '@/lib/desktop';
import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';

const bridge = vi.hoisted(() => {
  const b: Record<string, unknown> = { version: '0.4.0', platform: 'darwin' };
  (window as unknown as { langalphaDesktop: unknown }).langalphaDesktop = b;
  return b;
});

vi.mock('@/hooks/useWorkspace', () => ({
  useWorkspace: (id: string | null) => ({ data: id ? { workspace_id: id, computer_id: 'mac' } : undefined }),
}));
vi.mock('../../utils/api', () => ({ getComputers: vi.fn() }));

import { getComputers } from '../../utils/api';
import { WorkspaceProvider } from '../../contexts/WorkspaceContext';
import { useComputersHost, useComputersPanel } from '../../hooks/computerPanelStore';
import { TurnErrorCard } from '../TextMessageContent';

type Supported = Extract<RemoteControlStatus, { supported: true }>;

const KEY = 'SHA256:thisMac';
const status = (over: Partial<Supported> = {}): RemoteControlStatus => ({
  supported: true, service: 'on', helper: 'connected', paired: true, fingerprint: KEY, account: 'alex',
  recovery: null, attempts: 0, ...over,
});

const mac = (over: Partial<Computer> = {}, ssh: Record<string, unknown> = {}): Computer => ({
  computer_id: 'mac', user_id: 'u1', kind: 'ssh', name: 'work-mac', status: 'stopped', resource_tier: 'standard',
  is_always_on: false, is_primary: false, root_dir: '/Users/alex/langalpha', stopped_at: '2026-06-02T09:50:00Z',
  ssh: {
    host: 'h', port: 22, username: 'alex', fingerprint: KEY, tunnel: true, tunnel_connected: false, helper: true, os: 'Darwin', ...ssh,
  },
  ...over,
} as Computer);

let shell: RemoteControlStatus;
let restart: Mock;
let retry: Mock<() => void>;

beforeEach(() => {
  vi.useFakeTimers({ now: new Date('2026-06-02T12:00:00Z') });
  shell = status({ helper: null });
  restart = vi.fn(async () => shell);
  retry = vi.fn();
  bridge.getRemoteControl = vi.fn(async () => shell);
  bridge.enableRemoteControl = vi.fn();
  bridge.disableRemoteControl = vi.fn();
  bridge.restartRemoteControl = restart;
  (getComputers as Mock).mockResolvedValue({ computers: [mac()], total: 1 });
});
afterEach(() => {
  vi.useRealTimers();
  focusManager.setFocused(undefined);
  onlineManager.setOnline(true);
});

const pass = (ms = 0) => act(() => vi.advanceTimersByTimeAsync(ms));

async function open({ latest = true, code = 'not_connected' } = {}) {
  const view = renderWithProviders(
    <WorkspaceProvider workspaceId="ws-1" downloadFile={null}>
      <TurnErrorCard
        err={{ message: 'work-mac is not connected.', kind: 'computer_unreachable', unreachable: { code } }}
        actions={latest ? { retry } : undefined}
      />
    </WorkspaceProvider>,
  );
  await pass(10);
  return view;
}

const press = (name: string) => act(async () => { fireEvent.click(screen.getByRole('button', { name })); });

it('says a machine that is back keeps dropping, where the message just failed', async () => {
  shell = status();
  const health = { reason: 'connected', since: null, detail: {}, helper_version: '0.6.2', crashes_24h: 0, drops_24h: 29, reported_at: null };
  (getComputers as Mock).mockResolvedValue({ computers: [mac({ status: 'running' }, { tunnel_connected: true, health })], total: 1 });
  await open();
  expect(screen.getByText(/lost its connection 29 times in the last day/)).toBeInTheDocument();
});

describe('on the Mac that did not answer', () => {
  it('restarts a stopped connection and sends once it connects, only once', async () => {
    await open();
    expect(screen.getByText("LangAlpha's connection on this Mac stopped")).toBeInTheDocument();
    restart.mockImplementation(async () => (shell = status({ helper: 'connecting' })));
    await press('Restart and send again');
    await pass(3000);
    expect(screen.getByText('Reconnecting this Mac')).toBeInTheDocument();
    expect(screen.getByText('Your message sends once it connects.')).toBeInTheDocument();
    expect(retry).not.toHaveBeenCalled();
    shell = status();
    await pass(1000);
    expect(retry).toHaveBeenCalledTimes(1);
    await pass(30_000);
    expect(retry).toHaveBeenCalledTimes(1);
  });

  it('sends nothing when the person keeps it paused', async () => {
    shell = status({ service: 'off', helper: null });
    await open();
    expect(screen.getByText('Remote control is paused on this Mac')).toBeInTheDocument();
    await press('Resume and send again');
    // Resumed from the menu later, for something else.
    shell = status();
    await pass(30_000);
    expect(retry).not.toHaveBeenCalled();
    expect(screen.getByRole('button', { name: 'Send again' })).toBeInTheDocument();
  });

  it('waits for the app to be allowed in Login Items', async () => {
    shell = status({ service: 'needs_approval', helper: null });
    await open();
    await press('Open Login Items and send again');
    await pass(1000);
    expect(screen.getByRole('button', { name: 'Open Login Items' })).toBeInTheDocument();
    expect(screen.getByText('Your message sends once it connects.')).toBeInTheDocument();
    shell = status();
    await pass(1000);
    expect(retry).toHaveBeenCalledTimes(1);
  });

  // The page reads the shell again on focus, and every so often: that read can
  // see the Mac connect first, and takes the notice's trouble away with it.
  it('still sends where another read of the shell sees it connect first', async () => {
    await open();
    restart.mockImplementation(async () => (shell = status({ helper: 'connecting' })));
    await press('Restart and send again');
    await pass(3100);
    shell = status();
    await act(async () => { focusManager.setFocused(false); focusManager.setFocused(true); });
    await pass(50);
    expect(retry).not.toHaveBeenCalled();
    expect(screen.getByText('Your message sends once it connects.')).toBeInTheDocument();
    await pass(1000);
    expect(retry).toHaveBeenCalledTimes(1);
    expect(screen.getByText('Your Mac is connected again')).toBeInTheDocument();
  });

  it('says a message is waiting for as long as it is, and takes it back', async () => {
    await open();
    await press('Restart and send again');
    await pass(3000);
    // Down still, for the app's own restarts to see to.
    expect(screen.getByText('Reconnecting this Mac')).toBeInTheDocument();
    await press('Cancel');
    await pass();
    expect(screen.getByRole('button', { name: 'Restart and send again' })).toBeInTheDocument();
    shell = status();
    await pass(30_000);
    expect(retry).not.toHaveBeenCalled();
  });

  it('stops waiting when the restarts give up', async () => {
    await open();
    shell = status({ helper: null, recovery: 'failed' });
    await press('Restart and send again');
    await pass(10);
    expect(screen.getByText('The connection on this Mac keeps stopping')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Cancel' })).not.toBeInTheDocument();
  });

  it('sends nothing to the Mac paired anew meanwhile, which is another computer', async () => {
    await open();
    await press('Restart and send again');
    shell = status({ fingerprint: 'SHA256:pairedAnew' });
    await pass(30_000);
    expect(retry).not.toHaveBeenCalled();
  });

  it('nor to another Mac the computer is moved to, though the old one comes back', async () => {
    const { queryClient } = await open();
    await press('Restart and send again');
    (getComputers as Mock).mockResolvedValue({ computers: [mac({}, { fingerprint: 'SHA256:anotherMac' })], total: 1 });
    await act(() => queryClient.refetchQueries());
    shell = status();
    await pass(30_000);
    expect(retry).not.toHaveBeenCalled();
  });

  it('works with no link: the shell is asked, and the last list says which Mac it is', async () => {
    shell = status();
    const view = await open();
    onlineManager.setOnline(false);
    shell = status({ helper: null });
    (getComputers as Mock).mockRejectedValue(new Error('offline'));
    await pass(15_000);
    expect(screen.getByText("LangAlpha's connection on this Mac stopped")).toBeInTheDocument();
    restart.mockImplementation(async () => (shell = status({ helper: 'connecting', attempts: 4 })));
    await press('Restart and send again');
    await pass(1000);
    expect(restart).toHaveBeenCalledTimes(1);
    expect(screen.getByText("LangAlpha can't connect from this Mac")).toBeInTheDocument();
    view.unmount();
  });

  it('gives a message up rather than send it long after', async () => {
    await open();
    await press('Restart and send again');
    await pass(6 * 60_000);
    expect(screen.getByText("That took too long, so your message wasn't sent.")).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Cancel' })).not.toBeInTheDocument();
    shell = status();
    await pass(60_000);
    expect(retry).not.toHaveBeenCalled();
  });

  it('sends nothing once the card is gone', async () => {
    const { unmount } = await open();
    await press('Restart and send again');
    unmount();
    shell = status();
    await pass(10_000);
    expect(retry).not.toHaveBeenCalled();
  });

  it('points at the checks when the network is in the way', async () => {
    shell = status({ helper: 'connecting', attempts: 4 });
    renderHook(() => useComputersHost(false));
    await open();
    expect(screen.getByText("LangAlpha can't connect from this Mac")).toBeInTheDocument();
    await press('See what failed');
    expect(renderHook(useComputersPanel).result.current.panel).toEqual({ view: 'details', computerId: 'mac', focus: 'connection' });
  });

  it("gives the helper's reason where it is not the network", async () => {
    shell = status({ helper: 'connecting', attempts: 4 });
    (getComputers as Mock).mockResolvedValue({
      computers: [mac({}, { health: { reason: 'failing', since: null, detail: { checks: [{ name: 'clock', ok: false, failure: 'skew' }] } } })],
      total: 1,
    });
    await open();
    expect(screen.getByText(/^Its helper says its clock is off\./)).toBeInTheDocument();
    expect(screen.queryByText(/VPN/)).not.toBeInTheDocument();
  });

  it('keeps the focus on the notice as the button pressed goes', async () => {
    await open();
    const button = screen.getByRole('button', { name: 'Restart and send again' });
    button.focus();
    await press('Restart and send again');
    await pass(1000);
    expect(document.activeElement).toBe(screen.getByText('Reconnecting this Mac').closest('[role="status"]'));
  });

  it('says how on an app too old to restart it', async () => {
    delete bridge.restartRemoteControl;
    await open();
    expect(screen.getByText(/pause remote control, then resume it/)).toBeInTheDocument();
    await press('Try again');
    expect(retry).toHaveBeenCalledTimes(1);
  });
});

describe('from another device', () => {
  beforeEach(() => { shell = status({ fingerprint: 'SHA256:anotherMac' }); });

  it('says since when it is offline, and offers to try again', async () => {
    await open();
    expect(screen.getByText(/^Your Mac has been offline since /)).toBeInTheDocument();
    await press('Try again');
    expect(retry).toHaveBeenCalledTimes(1);
  });

  it("says why where its helper did, not to wake a Mac that is up", async () => {
    const health = (reason: string) => ({ reason, since: '2026-06-02T03:50:00Z', detail: {} });
    (getComputers as Mock).mockResolvedValue({ computers: [mac({}, { health: health('blocked') })], total: 1 });
    await open();
    expect(screen.getByText(/^It can't reach the connection server, which the network may block\./)).toBeInTheDocument();
    expect(screen.queryByText(/Wake your Mac/)).not.toBeInTheDocument();
  });

  it('opens a Linux machine on its reconnect command, which a Mac under Remote control has none of', async () => {
    const view = await open();
    expect(screen.queryByRole('button', { name: 'Reconnect…' })).not.toBeInTheDocument();
    view.unmount();
    (getComputers as Mock).mockResolvedValue({ computers: [mac({ name: 'my-linux-box' }, { os: 'Linux' })], total: 1 });
    renderHook(useComputersHost);
    await open();
    await press('Reconnect…');
    expect(renderHook(useComputersPanel).result.current.panel).toEqual({ view: 'details', computerId: 'mac', reconnect: true });
  });

  it('offers the same for one dialed directly, known to be away by its last dial', async () => {
    const start_failure = { code: 'timeout', message: 'The connection timed out.', owner: null, remedy: 'retry', at: '2026-06-02T11:00:00Z' };
    (getComputers as Mock).mockResolvedValue({
      computers: [mac({ name: 'my-linux-box', start_failure } as Partial<Computer>, { os: 'Linux', tunnel: false, tunnel_connected: null, helper: false })],
      total: 1,
    });
    await open({ code: 'timeout' });
    expect(screen.getByRole('button', { name: 'Reconnect…' })).toBeInTheDocument();
    await press('Try again');
    expect(retry).toHaveBeenCalledTimes(1);
  });

  it('leaves Reconnect out where the machine needs its folder back instead', async () => {
    const start_failure = { code: 'folder_marked', message: "Another computer's folder.", owner: 'c2', remedy: 'reinstall', at: '2026-06-02T11:00:00Z' };
    (getComputers as Mock).mockResolvedValue({ computers: [mac({ name: 'my-linux-box', start_failure } as Partial<Computer>, { os: 'Linux' })], total: 1 });
    await open();
    expect(screen.getByRole('button', { name: 'Try again' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Reconnect…' })).not.toBeInTheDocument();
  });

  it('follows it back', async () => {
    await open();
    (getComputers as Mock).mockResolvedValue({ computers: [mac({ status: 'running' })], total: 1 });
    await pass(15_000);
    expect(screen.getByText('Your Mac is connected again')).toBeInTheDocument();
    expect(retry).not.toHaveBeenCalled();
    await press('Send again');
    expect(retry).toHaveBeenCalledTimes(1);
  });

  it('does not say it is back from a list read before a read that failed', async () => {
    (getComputers as Mock).mockResolvedValue({ computers: [mac({ status: 'running' })], total: 1 });
    await open();
    expect(screen.getByText('Your Mac is connected again')).toBeInTheDocument();
    (getComputers as Mock).mockRejectedValue(new Error('down'));
    await pass(60_000);
    expect(screen.getByText("Couldn't reach your Mac")).toBeInTheDocument();
  });

  it('is not called back where it never was away', async () => {
    (getComputers as Mock).mockResolvedValue({ computers: [mac({ status: 'running' })], total: 1 });
    await open({ code: 'timeout' });
    expect(screen.getByText("Couldn't reach your Mac")).toBeInTheDocument();
  });

  it('says when it moved to another account', async () => {
    (getComputers as Mock).mockResolvedValue({ computers: [mac({}, { paired_elsewhere: true })], total: 1 });
    await open();
    expect(screen.getByText('Your Mac is connected to another account')).toBeInTheDocument();
  });

  it("says no more than the failure for a machine dialed directly, whose status is its last dial's", async () => {
    (getComputers as Mock).mockResolvedValue({ computers: [mac({ status: 'running' }, { tunnel: false, helper: false })], total: 1 });
    await open({ code: 'timeout' });
    expect(screen.getByText("Couldn't reach your Mac")).toBeInTheDocument();
  });
});

it('leaves an earlier reply as it was: no live words, no button', async () => {
  await open({ latest: false });
  expect(screen.getByText("Couldn't reach your Mac")).toBeInTheDocument();
  expect(screen.queryByRole('button')).not.toBeInTheDocument();
});

it("offers only a retry when the service's own gateway is down", async () => {
  await open({ code: 'gateway_unreachable' });
  expect(screen.getByText("Couldn't reach the computer")).toBeInTheDocument();
  expect(screen.getAllByRole('button')).toHaveLength(1);
});
