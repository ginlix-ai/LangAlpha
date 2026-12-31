/** What a size comes to beside the user's other computers, and what a form that is over does about it. */
import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';
import type { Computer, ComputerAllowance, ComputerProviderOption, WorkspaceQuota } from '@/types/api';

vi.mock('@/config/hostMode', () => ({ HOST_MODE: 'platform', isPlatformMode: true, APP_ENTRY_PATH: '/app' }));
vi.mock('@/components/ui/use-toast', async (orig) => ({ ...(await orig<object>()), toast: vi.fn() }));
vi.mock('../../utils/api', () => import('./computersDialogApi').then((m) => m.computersApi()));

import { toast } from '@/components/ui/use-toast';
import { createComputer, getComputerProviders, getComputers, getWorkspaceQuota, stopComputer } from '../../utils/api';
import ChangeSpecDialog from '../ChangeSpecDialog';
import { fitAllowance, stopsFirst } from '../computerAllowance';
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

  it('counts what runs for vCPU and memory, and every computer kept for disk', () => {
    const fit = fitAllowance(PLUS, held, size(1, 2, 10));
    expect(fit.uses.map((u) => [u.used, u.adds, u.over])).toEqual([[3, 1, false], [6, 2, false], [35, 10, false]]);
    expect(fit.block).toBeNull();
  });

  it('names the computer whose stop makes room, Home last', () => {
    expect(stopsFirst(fitAllowance(PLUS, held, size(2, 2)))?.name).toBe('big');
    expect(stopsFirst(fitAllowance(PLUS, held.slice(0, 1), size(4, 6)))?.name).toBe('home');
    // Neither alone frees enough.
    expect(fitAllowance(PLUS, held, size(4, 4)).block).toEqual({ why: 'running', stop: null });
  });

  it('says a size or a disk no stop makes room for', () => {
    expect(fitAllowance(PLUS, held, size(6, 4)).block).toEqual({ why: 'size' });
    expect(fitAllowance(PLUS, held, size(1, 2, 20)).block).toEqual({ why: 'disk' });
    expect(fitAllowance({ ...PLUS, vcpu: -1, memory_gib: -1, disk_gib: -1 }, held, size(64, 256, 900)).block).toBeNull();
  });

  it('judges only what a change raises, and a stopped computer by its own size', () => {
    expect(fitAllowance({ ...PLUS, vcpu: 1, memory_gib: 2, disk_gib: 5 }, held, size(2, 4, 10), held[1]).block).toBeNull();
    expect(fitAllowance(PLUS, held, size(4, 8, 20), held[2]).block).toBeNull();
    expect(fitAllowance(PLUS, held, size(4, 4, 20), held[1]).block).toEqual({ why: 'running', stop: held[0] });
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

  it('stops the one in the way, then creates', async () => {
    await openCreate();
    let stopped = () => {};
    vi.mocked(stopComputer).mockReturnValue(new Promise((resolve) => {
      stopped = () => resolve({ computer_id: 'Backtest', status: 'stopped', message: '' });
    }));
    slide(/CPU/, 2);
    expect(screen.getByTestId('computer-allowance')).toHaveTextContent('Over your plan while Backtest is running.');
    await userEvent.click(screen.getByRole('button', { name: 'Stop Backtest and create' }));
    expect(stopComputer).toHaveBeenCalledWith('Backtest');
    expect(createComputer).not.toHaveBeenCalled();
    stopped();
    await waitFor(() => expect(createComputer).toHaveBeenCalledWith({ spec: size(4, 2) }));
    expect(toast).toHaveBeenCalledWith({ title: 'Stopped Backtest' });
  });

  it('does not call a computer stopped that took up work and runs on', async () => {
    await openCreate();
    vi.mocked(stopComputer).mockResolvedValue({ computer_id: 'Backtest', status: 'running', message: '' });
    slide(/CPU/, 2);
    await userEvent.click(screen.getByRole('button', { name: 'Stop Backtest and create' }));
    await waitFor(() => expect(createComputer).toHaveBeenCalled());
    expect(toast).not.toHaveBeenCalled();
  });

  it('marks the button, so warming the open workspace does not start the one it stops', async () => {
    await openCreate();
    expect(screen.getByRole('button', { name: 'Create computer' })).not.toHaveAttribute('data-computer-power');
    slide(/CPU/, 2);
    expect(screen.getByRole('button', { name: 'Stop Backtest and create' })).toHaveAttribute('data-computer-power');
  });

  it('stops nothing for a name that is taken', async () => {
    await openCreate();
    slide(/CPU/, 2);
    const name = screen.getByRole('textbox', { name: /Name/ });
    await userEvent.clear(name);
    await userEvent.type(name, ' backTEST');
    await userEvent.click(screen.getByRole('button', { name: 'Stop Backtest and create' }));
    expect(screen.getByRole('alert')).toHaveTextContent('You already have a computer named "Backtest".');
    expect(stopComputer).not.toHaveBeenCalled();
    await userEvent.type(name, ' 2');
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it('says the next refusal, not the stop refused before it', async () => {
    await openCreate();
    vi.mocked(stopComputer).mockRejectedValue(new Error('It is busy.'));
    slide(/CPU/, 2);
    await userEvent.click(screen.getByRole('button', { name: 'Stop Backtest and create' }));
    const first = (await screen.findByRole('alert')).textContent;
    vi.mocked(createComputer).mockRejectedValue(Object.assign(new Error('x'), {
      response: { status: 409, data: { detail: { code: 'name_taken', name: 'Taken' } }, headers: {} },
    }));
    slide(/CPU/, 0);
    await userEvent.click(screen.getByRole('button', { name: 'Create computer' }));
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('named "Taken"'));
    expect(first).not.toContain('Taken');
  });

  it('creates nothing when the stop is refused, and says why', async () => {
    await openCreate();
    vi.mocked(stopComputer).mockRejectedValue(new Error('It is busy.'));
    slide(/CPU/, 2);
    await userEvent.click(screen.getByRole('button', { name: 'Stop Backtest and create' }));
    expect(await screen.findByRole('alert')).toBeInTheDocument();
    expect(createComputer).not.toHaveBeenCalled();
  });

  it('holds the button where only a bigger plan or a smaller size helps', async () => {
    await openCreate();
    slide(/CPU/, 3);
    expect(screen.getByTestId('computer-allowance')).toHaveTextContent('Larger than your plan runs.');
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

  it('offers the same on a size change', async () => {
    const onSubmit = vi.fn();
    const target = box('Research', size(1, 2), { spec_change: null, disk: null });
    renderWithProviders(
      <ChangeSpecDialog target={target} onClose={() => {}} onSubmit={onSubmit} busy={false} provider={E2B}
        quota={QUOTA} computers={[target, box('Backtest', size(2, 4))]} />,
    );
    // There before a change, so the first drag adds nothing under the dials.
    expect(screen.getByTestId('computer-allowance')).toHaveTextContent('CPU3/4');
    expect(screen.getByRole('button', { name: 'Change size' })).toBeDisabled();
    slide(/CPU/, 2);
    await userEvent.click(screen.getByRole('button', { name: 'Stop Backtest and change size' }));
    expect(onSubmit).toHaveBeenCalledWith(size(4, 2), expect.objectContaining({ computer_id: 'Backtest' }));
  });
});
