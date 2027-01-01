/**
 * Making Home's computer larger where the user's other computers leave their
 * plan too little room: the size is held, with the way to a bigger plan.
 */
import { expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';

import { renderWithProviders } from '@/test/utils';
import type { ClaudeCodeSteps as Steps } from '@/hooks/useClaudeCodeSteps';
import type { Computer, ComputerProviderOption, WorkspaceQuota } from '@/types/api';

vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'platform', isPlatformMode: true, APP_ENTRY_PATH: '/' }));
vi.mock('@/hooks/useClaudeCode', () => ({
  useClaudeCodeStatus: () => ({ email: null }),
  useClaudeCodeSetup: () => ({ setup: null }),
}));
vi.mock('@/api/user', () => ({ getCurrentUser: vi.fn(async () => ({})) }));
vi.mock('@/pages/ChatAgent/utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api')>()),
  getComputers: vi.fn(),
  getComputerProviders: vi.fn(),
  getWorkspaceQuota: vi.fn(),
}));

import { getComputerProviders, getComputers, getWorkspaceQuota } from '@/pages/ChatAgent/utils/api';
import { ClaudeCodeSteps } from '../modelAccess/ClaudeCodeSteps';

const small = { cpu: 1, memory_gib: 2, disk_gib: 5 };
const medium = { cpu: 2, memory_gib: 4, disk_gib: 10 };
const box = (name: string, status: string, spec: typeof small) => ({
  computer_id: name, user_id: 'u1', kind: 'e2b', name, status, resource_tier: 'standard', spec,
  is_always_on: false, is_primary: name === 'Home', workspace_count: 1, root_dir: '/home/workspace', provider_ref: name,
  spec_change: null, disk: null,
}) as unknown as Computer;

it.each([[true, 1], [false, 0]])('a plan with no room left, a larger one to move to: %s', async (can_grow, links) => {
  const home = box('Home', 'running', small);
  vi.mocked(getComputers).mockResolvedValue({ computers: [home, box('Backtest', 'stopped', { ...medium, cpu: 3 })], total: 2 });
  vi.mocked(getComputerProviders).mockResolvedValue({
    providers: [{
      kind: 'e2b', label: 'E2B', is_default: true, creatable: true, metered: true, plan_allowed: true,
      tiers: [{ tier: 'standard', ...small }, { tier: 'performance', ...medium }],
    } as unknown as ComputerProviderOption],
    tunnels: false,
  });
  vi.mocked(getWorkspaceQuota).mockResolvedValue({
    performance: null, max: null, xlarge: null, always_on: null, computers: null,
    allowance: { vcpu: 4, memory_gib: 8, disk_gib: 50, can_grow, automatic_tier: 'standard' },
  } as WorkspaceQuota);
  const steps = {
    status: 'pending', next: 'medium', home, plan: null, size: 'performance', largest: 'performance',
    medium: { state: 'active', change: null }, token: { state: 'locked' },
  } as Steps;
  renderWithProviders(<ClaudeCodeSteps steps={steps} onOwnComputer={() => {}} />);
  expect(await screen.findByText('More than your plan has left. Choose a smaller size.')).toBeInTheDocument();
  expect(screen.getByRole('button', { name: /Medium/ })).toBeDisabled();
  expect(screen.queryAllByTestId('spec-plan-cta')).toHaveLength(links);
});
