/**
 * This Mac's row in Settings while its connection is down: what is wrong, as
 * the shell says it, and the button that fixes it, beside what opens the row.
 */
import { beforeEach, describe, expect, it, vi, type Mock } from 'vitest';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { useLocation } from 'react-router';

import type { RemoteControlStatus } from '@/lib/desktop';
import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';

const bridge = vi.hoisted(() => {
  const b: Record<string, unknown> = { version: '0.4.0', platform: 'darwin' };
  (window as unknown as { langalphaDesktop: unknown }).langalphaDesktop = b;
  return b;
});

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getComputers: vi.fn(),
  getComputerProviders: vi.fn(async () => ({ providers: [] })),
  getTierQuota: vi.fn(async () => null),
}));

// Asks who is signed in, which this row does not.
vi.mock('../FinderRow', () => ({ FinderRow: () => null }));

import { getComputers } from '@/pages/ChatAgent/utils/api';
import { ComputersPanel } from '../ComputersPanel';

const KEY = 'SHA256:thisMac';
const STOPPED: RemoteControlStatus = {
  supported: true, service: 'on', helper: null, paired: true, fingerprint: KEY, account: 'alex', recovery: null, attempts: 0,
};
const mac = (id: string, fingerprint: string): Computer => ({
  computer_id: id, user_id: 'u1', kind: 'ssh', name: id, status: 'stopped', resource_tier: 'standard',
  is_always_on: false, is_primary: false, workspace_count: 1, root_dir: '/Users/alex/langalpha',
  ssh: { host: 'h', port: 22, username: 'alex', fingerprint, tunnel: true, tunnel_connected: false, helper: true, os: 'Darwin' },
} as Computer);

const Address = () => <output data-testid="address">{useLocation().search}</output>;

let restart: Mock;

beforeEach(() => {
  restart = vi.fn(async () => ({ ...STOPPED, helper: 'connected' }));
  bridge.getRemoteControl = vi.fn(async () => STOPPED);
  bridge.enableRemoteControl = vi.fn();
  bridge.disableRemoteControl = vi.fn();
  bridge.restartRemoteControl = restart;
  (getComputers as Mock).mockResolvedValue({ computers: [mac('this-mac', KEY), mac('other-mac', 'SHA256:other')], total: 2 });
});

const open = () => renderWithProviders(<><ComputersPanel /><Address /></>);

describe("this Mac's row", () => {
  it('says its connection stopped and restarts it without opening the row', async () => {
    open();
    fireEvent.click(await screen.findByRole('button', { name: 'Restart connection' }));
    await waitFor(() => expect(restart).toHaveBeenCalledTimes(1));
    expect(screen.getByTestId('address')).toHaveTextContent('');
    // The button goes once it has worked, so the focus is on what stays.
    expect(document.activeElement).toHaveAttribute('data-computer-id', 'this-mac');
    await waitFor(() => expect(screen.queryByText('Connection stopped')).not.toBeInTheDocument());
  });

  it("leaves another Mac's row to the server's word", async () => {
    open();
    await screen.findByText('Connection stopped');
    const other = screen.getByText('other-mac').closest('button')!;
    expect(within(other).getByText('Disconnected')).toBeInTheDocument();
    expect(screen.getAllByRole('button', { name: 'Restart connection' })).toHaveLength(1);
    fireEvent.click(other);
    expect(screen.getByTestId('address')).toHaveTextContent('computer=other-mac');
  });

  it('offers no button on an app too old to restart it', async () => {
    delete bridge.restartRemoteControl;
    open();
    expect(await screen.findByText('Connection stopped')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Restart connection' })).not.toBeInTheDocument();
  });
});
