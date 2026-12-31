import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { Computer, ComputerLimits } from '@/types/api';

const setComputerLimits = vi.fn();
vi.mock('../../utils/api', () => ({ setComputerLimits: (...args: unknown[]) => setComputerLimits(...args) }));

const toast = vi.fn();
vi.mock('@/components/ui/use-toast', async (original) => ({
  ...(await original<typeof import('@/components/ui/use-toast')>()),
  toast: (shown: { description?: string }) => toast(shown),
}));

let onPc = false;
let windowsShare: number | null = null;
const setLinuxMemory = vi.fn();
vi.mock('@/lib/desktop', async (original) => ({
  ...(await original<typeof import('@/lib/desktop')>()),
  canSetLinuxMemory: () => onPc,
  getLinuxMemory: async () => ({ total: 94, least: 4, most: 90, share: windowsShare }),
  setLinuxMemory: (gb: number | null) => setLinuxMemory(gb),
}));

import { ResourceLimits } from '../ResourceLimits';

const pc = (limits: ComputerLimits | null = { memory_gb: null, cores: null }) =>
  ({ computer_id: 'c-1', kind: 'ssh', status: 'running', ssh: { cores: 32, memory_bytes: 46 * 2 ** 30, limits } }) as unknown as Computer;

const options = (name: string) => [...(screen.getByRole('combobox', { name }) as HTMLSelectElement).options].map((o) => o.text);

describe('ResourceLimits', () => {
  beforeEach(() => {
    onPc = false;
    windowsShare = null;
    setComputerLimits.mockReset().mockImplementation(async (_id, limits) => limits);
    setLinuxMemory.mockReset();
  });

  it('offers less than the machine has, and saves the one that changed', async () => {
    renderWithProviders(<ResourceLimits computer={pc({ memory_gb: null, cores: 16 })} onThisMachine={false} />);
    expect(options('Memory')).toEqual(['All 46 GB', ...[2, 4, 8, 12, 16, 24, 32].map((n) => `Up to ${n} GB`)]);
    fireEvent.change(screen.getByRole('combobox', { name: 'Memory' }), { target: { value: '24' } });
    await waitFor(() => expect(setComputerLimits).toHaveBeenCalledWith('c-1', { memory_gb: 24 }));
  });

  it('shows nothing for a machine that cannot be limited', () => {
    const { container } = renderWithProviders(<ResourceLimits computer={pc(null)} onThisMachine />);
    expect(container).toBeEmptyDOMElement();
  });

  it("offers Windows' share only in the app on that PC, and says it is back only where it is", async () => {
    const elsewhere = renderWithProviders(<ResourceLimits computer={pc()} onThisMachine={false} />);
    expect(screen.queryByRole('combobox', { name: 'Memory for Linux' })).toBeNull();
    elsewhere.unmount();
    onPc = true;
    renderWithProviders(<ResourceLimits computer={pc()} onThisMachine />);
    const share = await screen.findByRole('combobox', { name: 'Memory for Linux' });
    const choose = async (result: object) => {
      toast.mockClear();
      let answer = (_: object) => {};
      setLinuxMemory.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
      fireEvent.change(share, { target: { value: '64' } });
      await waitFor(() => expect(share).toBeDisabled());
      answer(result);
      await waitFor(() => expect(share).toBeEnabled());
      return toast.mock.calls.map(([shown]) => shown.description);
    };
    expect(await choose({ ok: true })).toEqual([]);
    expect(await choose({ ok: false, error: 'cancelled' })).toEqual([]);
    expect(await choose({ ok: false, error: 'kept' })).toEqual(['The setting is back to what it was.']);
    expect(await choose({ ok: false, error: 'failed' })).toEqual([undefined]);
    expect(setLinuxMemory).toHaveBeenCalledWith(64);
    expect(setComputerLimits).not.toHaveBeenCalled();
  });

  it("shows the share the person's own settings give, less than it offers included", async () => {
    onPc = true;
    windowsShare = 2;
    renderWithProviders(<ResourceLimits computer={pc()} onThisMachine />);
    expect(await screen.findByRole('combobox', { name: 'Memory for Linux' })).toHaveValue('2');
    expect(options('Memory for Linux').slice(0, 3)).toEqual(['Half (default)', '2 GB', '4 GB']);
  });
});
