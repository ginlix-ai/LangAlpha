/** What a size comes to beside the user's other computers, and what a form that is over does about it. */
import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';
import type { Computer, ComputerAllowance, ComputerProviderOption, WorkspaceQuota } from '@/types/api';

vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'platform', isPlatformMode: true, APP_ENTRY_PATH: '/app' }));
vi.mock('../../utils/api', () => import('./computersDialogApi').then((m) => m.computersApi()));

import { createComputer, getComputerProviders, getComputers, getWorkspaceQuota } from '../../utils/api';
import ChangeSpecDialog from '../ChangeSpecDialog';
import { fitAllowance } from '../computerAllowance';
import { openDialog } from './computersDialogHarness';

const PLUS: ComputerAllowance = { vcpu: 4, memory_gib: 8, disk_gib: 50, can_grow: true, automatic_tier: 'performance' };
const size = (cpu: number, memory_gib: number, disk_gib = 5) => ({ cpu, memory_gib, disk_gib });
const box = (id: string, spec: Computer['spec'], more: Partial<Computer> = {}) =>
  ({ computer_id: id, name: id, kind: 'e2b', status: 'running', resource_tier: 'standard', is_primary: false, workspace_count: 0, spec, ...more }) as Computer;

describe('fitAllowance', () => {
  const held = [
    box('home', size(1, 2), { is_primary: true }),
    box('big', size(2, 4, 20)),
    box('off', size(4, 8, 10), { status: 'stopped' }),
    box('mine', undefined, { kind: 'ssh' }),
  ];

  it('counts every cloud computer, running or stopped', () => {
    const fit = fitAllowance({ ...PLUS, vcpu: 8, memory_gib: 16 }, held, size(1, 2, 10));
    expect(fit.uses.map((u) => [u.used, u.adds, u.over])).toEqual([[7, 1, false], [14, 2, false], [35, 10, false]]);
    expect(fit.block).toBeNull();
  });

  it('says whether the size, what is left, or the plan itself is in the way', () => {
    const two = held.slice(0, 2);
    expect(fitAllowance(PLUS, two, size(6, 4)).block).toBe('size');
    expect(fitAllowance(PLUS, two, size(1, 2, 60)).block).toBe('size');
    expect(fitAllowance(PLUS, two, size(2, 2)).block).toBe('left');
    expect(fitAllowance(PLUS, two, size(1, 2, 40)).block).toBe('left');
    expect(fitAllowance(PLUS, held, size(1, 2)).block).toBe('full');
    // Less left than a Small needs: 3 GB of disk.
    expect(fitAllowance({ ...PLUS, disk_gib: 28 }, two, size(1, 2)).block).toBe('full');
    expect(fitAllowance({ ...PLUS, vcpu: -1, memory_gib: -1, disk_gib: -1 }, held, size(64, 256, 900)).block).toBeNull();
  });

  it('judges only what a change raises, so one over the plan can still get smaller', () => {
    expect(fitAllowance(PLUS, held, size(2, 4, 10), held[1]).block).toBeNull();
    expect(fitAllowance(PLUS, held, size(4, 4, 20), held[1]).block).toBe('full');
  });
});

const E2B = {
  kind: 'e2b', is_default: true, allowed: null,
  tiers: [{ tier: 'standard', ...size(1, 2) }, { tier: 'performance', ...size(2, 4, 10) }],
  sizes: { cpu: [1, 2, 4, 6], memory_gib: [2, 4, 6, 8], disk_gib: [5, 10, 20] },
} as ComputerProviderOption;
const QUOTA = { performance: null, max: null, xlarge: null, always_on: null, computers: null, allowance: PLUS } as WorkspaceQuota;
const slide = (name: RegExp, notch: number) =>
  fireEvent.change(screen.getByRole('slider', { name }), { target: { value: String(notch) } });

describe('a form over the plan', () => {
  async function openCreate() {
    vi.clearAllMocks();
    vi.mocked(getComputers).mockResolvedValue({ computers: [box('Backtest', size(2, 4), { is_primary: true })], total: 1 });
    vi.mocked(getComputerProviders).mockResolvedValue({ providers: [E2B], tunnels: false });
    vi.mocked(getWorkspaceQuota).mockResolvedValue(QUOTA);
    vi.mocked(createComputer).mockResolvedValue(box('new', size(4, 6)));
    openDialog({ view: 'create' });
    await waitFor(() => expect(screen.getByTestId('computer-allowance')).toHaveTextContent('CPU3/4'));
  }

  it('holds the button where the other computers leave too little, and offers a bigger plan', async () => {
    await openCreate();
    slide(/CPU/, 2);
    expect(screen.getByTestId('computer-allowance')).toHaveTextContent('More than your plan has left.');
    expect(screen.getByRole('button', { name: 'Create computer' })).toBeDisabled();
    expect(screen.getByTestId('create-computer-plan-cta')).toBeInTheDocument();
    slide(/CPU/, 1);
    await userEvent.click(screen.getByRole('button', { name: 'Create computer' }));
    await waitFor(() => expect(createComputer).toHaveBeenCalledWith({ spec: size(2, 2) }));
  });

  it('holds the button where only a bigger plan or a smaller size helps', async () => {
    await openCreate();
    slide(/CPU/, 3);
    expect(screen.getByTestId('computer-allowance')).toHaveTextContent('Larger than your plan allows.');
    expect(screen.getByRole('button', { name: 'Create computer' })).toBeDisabled();
    expect(screen.getByTestId('create-computer-plan-cta')).toBeInTheDocument();
  });

  it('judges a size left to the plan at Small, which it is made at', async () => {
    vi.clearAllMocks();
    vi.mocked(getComputers).mockResolvedValue({ computers: [box('Backtest', size(2, 4))], total: 1 });
    vi.mocked(getComputerProviders).mockResolvedValue({ providers: [E2B], tunnels: false });
    vi.mocked(getWorkspaceQuota).mockResolvedValue({ ...QUOTA, allowance: { ...PLUS, vcpu: 3, automatic_tier: 'performance' } });
    openDialog({ view: 'create' });
    await waitFor(() => expect(screen.getByTestId('computer-allowance')).toHaveTextContent('CPU3/3'));
    expect(screen.getByRole('button', { name: 'Create computer' })).toBeEnabled();
  });

  it('holds a size change the same way', () => {
    const onSubmit = vi.fn();
    const target = box('Research', size(1, 2), { spec_change: null, disk: null });
    renderWithProviders(
      <ChangeSpecDialog target={target} onClose={() => {}} onSubmit={onSubmit} busy={false} provider={E2B}
        quota={QUOTA} computers={[target, box('Backtest', size(2, 4), { status: 'stopped' })]} />,
    );
    // There before a change, so the first drag adds nothing under the dials.
    expect(screen.getByTestId('computer-allowance')).toHaveTextContent('CPU3/4');
    expect(screen.getByRole('button', { name: 'Change size' })).toBeDisabled();
    slide(/CPU/, 2);
    expect(screen.getByTestId('computer-allowance')).toHaveTextContent('More than your plan has left.');
    expect(screen.getByRole('button', { name: 'Change size' })).toBeDisabled();
    slide(/CPU/, 1);
    fireEvent.click(screen.getByRole('button', { name: 'Change size' }));
    expect(onSubmit).toHaveBeenCalledWith(size(2, 2));
  });
});
