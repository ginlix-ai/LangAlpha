/**
 * Making Home's computer larger, where another has to stop for room: the
 * server is asked first, so a change it refuses anyway stops nothing.
 */
import { beforeEach, expect, it, vi } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';
import type { ClaudeCodeSteps as Steps } from '@/hooks/useClaudeCodeSteps';
import type { Computer, ComputerProviderOption, WorkspaceQuota } from '@/types/api';

vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'platform', isPlatformMode: true, APP_ENTRY_PATH: '/' }));
vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));
vi.mock('@/hooks/useClaudeCode', () => ({
  useClaudeCodeStatus: () => ({ email: null }),
  useClaudeCodeSetup: () => ({ setup: null }),
}));
vi.mock('@/api/user', () => ({ getCurrentUser: vi.fn(async () => ({})) }));
vi.mock('@/pages/ChatAgent/utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api')>()),
  getComputers: vi.fn(),
  getComputerProviders: vi.fn(),
  setComputerSpec: vi.fn(),
  stopComputer: vi.fn(),
  getWorkspaceQuota: vi.fn(),
}));

import { getComputerProviders, getComputers, getWorkspaceQuota, setComputerSpec, stopComputer } from '@/pages/ChatAgent/utils/api';
import { ClaudeCodeSteps } from '../modelAccess/ClaudeCodeSteps';

const small = { cpu: 1, memory_gib: 2, disk_gib: 5 };
const medium = { cpu: 2, memory_gib: 4, disk_gib: 10 };
const box = (name: string, spec: typeof small) => ({
  computer_id: name, user_id: 'u1', kind: 'e2b', name, status: 'running', resource_tier: 'standard', spec,
  is_always_on: false, is_primary: name === 'Home', workspace_count: 1, root_dir: '/home/workspace', provider_ref: name,
  spec_change: null, disk: null,
}) as unknown as Computer;
const home = box('Home', small);
const refusal = (status: number, detail: object) =>
  Object.assign(new Error('x'), { response: { status, data: { detail }, headers: {} } });

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getComputers).mockResolvedValue({ computers: [home, box('Backtest', { ...medium, cpu: 3 })], total: 2 });
  vi.mocked(getComputerProviders).mockResolvedValue({
    providers: [{
      kind: 'e2b', label: 'E2B', is_default: true, creatable: true, metered: true, plan_allowed: true,
      tiers: [{ tier: 'standard', ...small }, { tier: 'performance', ...medium }],
    } as unknown as ComputerProviderOption],
    tunnels: false,
  });
  vi.mocked(getWorkspaceQuota).mockResolvedValue({
    performance: null, max: null, xlarge: null, always_on: null, computers: null,
    allowance: { vcpu: 4, memory_gib: 8, disk_gib: 50, can_grow: true, automatic_tier: 'standard' },
  } as WorkspaceQuota);
  vi.mocked(stopComputer).mockResolvedValue({ computer_id: 'Backtest', status: 'stopped', message: '' });
  const steps = {
    status: 'pending', next: 'medium', home, plan: null, size: 'performance', largest: 'performance',
    medium: { state: 'active', change: null }, token: { state: 'locked' },
  } as Steps;
  renderWithProviders(<ClaudeCodeSteps steps={steps} onOwnComputer={() => {}} />);
});

const submit = async () => userEvent.click(await screen.findByRole('button', { name: 'Stop Backtest and change size' }));

it('stops nothing where an agent at work on Home refuses the change', async () => {
  vi.mocked(setComputerSpec).mockRejectedValue(refusal(409, { code: 'turn_active', message: 'busy' }));
  await submit();
  expect(await screen.findByRole('alert')).toHaveTextContent('An Agent is working on this computer.');
  expect(stopComputer).not.toHaveBeenCalled();
});

it('stops the one in the way once only room is missing, then changes the size', async () => {
  vi.mocked(setComputerSpec)
    .mockRejectedValueOnce(refusal(429, { message: 'over', type: 'computer_running_limit' }))
    .mockResolvedValue(home);
  await submit();
  await waitFor(() => expect(setComputerSpec).toHaveBeenCalledTimes(2));
  expect(stopComputer).toHaveBeenCalledWith('Backtest');
});
