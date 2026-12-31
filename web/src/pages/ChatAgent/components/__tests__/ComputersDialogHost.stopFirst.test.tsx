/**
 * A size change that needs another computer stopped asks the server first: a
 * change it would refuse anyway must not leave that computer stopped.
 */
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';
import { runAuthResets } from '@/lib/authResets';
import type { Computer, ComputerProviderOption, WorkspaceQuota } from '@/types/api';

vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'platform', isPlatformMode: true, APP_ENTRY_PATH: '/' }));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));
vi.mock('../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../utils/api')>()),
  getComputers: vi.fn(),
  getComputerProviders: vi.fn(),
  getComputerStorage: vi.fn(),
  setComputerSpec: vi.fn(),
  stopComputer: vi.fn(),
  getWorkspaceQuota: vi.fn(),
  streamComputerEvents: vi.fn(async () => {}),
  streamWorkspaceEvents: vi.fn(async () => {}),
}));
vi.mock('@/api/user', () => ({ getCurrentUser: vi.fn(async () => ({})) }));

import { getComputerProviders, getComputers, getWorkspaceQuota, setComputerSpec, stopComputer } from '../../utils/api';
import { closeComputerSpec, openComputerSpec } from '../../hooks/computerPanelStore';
import ComputersDialogHost from '../ComputersDialogHost';

const size = (cpu: number, memory_gib: number, disk_gib = 5) => ({ cpu, memory_gib, disk_gib });
const box = (name: string, spec: ReturnType<typeof size>, over: Partial<Computer> = {}) => ({
  computer_id: name, user_id: 'u1', kind: 'e2b', name, status: 'running', resource_tier: 'standard', spec,
  is_always_on: false, is_primary: false, workspace_count: 1, root_dir: '/home/workspace', provider_ref: name,
  spec_change: null, disk: null, ...over,
}) as Computer;
const refusal = (status: number, detail: object) =>
  Object.assign(new Error('x'), { response: { status, data: { detail }, headers: {} } });

beforeEach(async () => {
  vi.clearAllMocks();
  runAuthResets();
  vi.mocked(getComputers).mockResolvedValue({ computers: [box('Research', size(1, 2)), box('Backtest', size(2, 4))], total: 2 });
  vi.mocked(getComputerProviders).mockResolvedValue({
    providers: [{
      kind: 'e2b', label: 'E2B', is_default: true, creatable: true, metered: true, plan_allowed: true,
      tiers: [{ tier: 'standard', ...size(1, 2) }, { tier: 'performance', ...size(2, 4, 10) }],
      sizes: { cpu: [1, 2, 4], memory_gib: [2, 4], disk_gib: [5, 10] },
    } as unknown as ComputerProviderOption],
    tunnels: false,
  });
  vi.mocked(getWorkspaceQuota).mockResolvedValue({
    performance: null, max: null, xlarge: null, always_on: null, computers: null,
    allowance: { vcpu: 4, memory_gib: 8, disk_gib: 50, can_grow: true, automatic_tier: 'standard' },
  } as WorkspaceQuota);
  vi.mocked(stopComputer).mockResolvedValue({ computer_id: 'Backtest', status: 'stopped', message: '' });
  renderWithProviders(<ComputersDialogHost />);
  act(() => openComputerSpec('Research'));
  fireEvent.change(await screen.findByRole('slider', { name: /CPU/ }), { target: { value: '2' } });
});

afterEach(() => act(() => closeComputerSpec()));

const submit = async () => userEvent.click(await screen.findByRole('button', { name: 'Stop Backtest and change size' }));

it('stops nothing where a running turn refuses the change', async () => {
  vi.mocked(setComputerSpec).mockRejectedValue(refusal(409, { code: 'turn_active', message: 'busy' }));
  await submit();
  expect(await screen.findByRole('alert')).toHaveTextContent('An Agent is working on this computer.');
  expect(stopComputer).not.toHaveBeenCalled();
});

it('stops the one in the way once only that refuses it, then changes the size', async () => {
  vi.mocked(setComputerSpec)
    .mockRejectedValueOnce(refusal(429, { message: 'over', type: 'computer_running_limit' }))
    .mockResolvedValue(box('Research', size(4, 2)));
  await submit();
  await waitFor(() => expect(setComputerSpec).toHaveBeenCalledTimes(2));
  expect(stopComputer).toHaveBeenCalledWith('Backtest');
  expect(vi.mocked(stopComputer).mock.invocationCallOrder[0]).toBeLessThan(vi.mocked(setComputerSpec).mock.invocationCallOrder[1]);
  expect(screen.queryByRole('alert')).toBeNull();
});
