/** The address the fix on a Windows PC opens when the PC needs a new command. */
import { afterEach, expect, it, vi, type Mock } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import { useLocation } from 'react-router';

import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getComputers: vi.fn(),
  getComputerProviders: vi.fn(async () => ({ providers: [] })),
  getTierQuota: vi.fn(async () => null),
}));
vi.mock('../FinderRow', () => ({ FinderRow: () => null }));
vi.mock('@/pages/ChatAgent/hooks/computerPanelStore', async (original) => ({
  ...(await original<object>()), openComputersPanel: vi.fn(),
}));

import { openComputersPanel } from '@/pages/ChatAgent/hooks/computerPanelStore';
import { getComputers } from '@/pages/ChatAgent/utils/api';
import { ComputersPanel } from '../ComputersPanel';

const machine = (id: string, connected: boolean, distro = 'Windows (Ubuntu 24.04 LTS)') => ({
  computer_id: id, user_id: 'u1', kind: 'ssh', name: id, status: connected ? 'running' : 'stopped', resource_tier: 'standard',
  is_always_on: false, is_primary: false, workspace_count: 1, root_dir: '/home/agent/langalpha',
  ssh: { host: id, port: 22, username: 'agent', tunnel: true, tunnel_connected: connected, helper: true, os: 'Linux', distro },
} as Computer);

const Address = () => <output data-testid="address">{useLocation().search}</output>;

afterEach(() => vi.clearAllMocks());

it.each([
  ['the PC that is offline', [machine('a', true), machine('b', false), machine('box', false, 'Ubuntu 24.04 LTS')], 'b'],
  ['the only PC, though still shown connected', [machine('a', true)], 'a'],
  ['none of two', [machine('a', false), machine('b', false)], null],
])('opens the command for %s', async (_, computers, opened) => {
  (getComputers as Mock).mockResolvedValue({ computers, total: computers.length });
  renderWithProviders(<><ComputersPanel /><Address /></>, { route: '/settings?tab=computers&reconnect=windows' });
  await waitFor(() => expect(screen.getByTestId('address')).toHaveTextContent(/^\?tab=computers$/));
  if (opened) {
    expect(openComputersPanel).toHaveBeenCalledExactlyOnceWith({ view: 'details', computerId: opened, returnTo: 'settings', reconnect: 'command' });
  } else expect(openComputersPanel).not.toHaveBeenCalled();
});
