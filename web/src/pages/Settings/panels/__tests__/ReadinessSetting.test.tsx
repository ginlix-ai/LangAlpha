/** How long cloud computers stay on: the minutes are the server's, the default is
 *  stored as no key, and a server that stops none offers no choice. */
import { beforeEach, expect, it, vi, type Mock } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';

const h = vi.hoisted(() => ({ preferences: {} as Record<string, unknown> | null, isLoaded: true, mutateAsync: vi.fn(async () => null) }));

vi.mock('@/hooks/usePreferences', () => ({ usePreferences: () => ({ preferences: h.preferences, isLoaded: h.isLoaded }) }));
vi.mock('@/hooks/useUpdatePreferences', () => ({ useUpdatePreferences: () => ({ mutateAsync: h.mutateAsync }) }));
vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getComputers: vi.fn(async () => ({ computers: [], total: 0 })),
  getComputerProviders: vi.fn(),
  getTierQuota: vi.fn(async () => null),
}));
vi.mock('../FinderRow', () => ({ FinderRow: () => null }));

import { getComputerProviders } from '@/pages/ChatAgent/utils/api';
import { ComputersPanel } from '../ComputersPanel';

const profiles = {
  saver: { unattended: 2, warm: 5, inactive: 5 },
  balanced: { unattended: 5, warm: 6, inactive: 20 },
  ready: { unattended: 5, warm: 10, inactive: 60 },
};
const serve = (idle_stop: unknown) => (getComputerProviders as Mock).mockResolvedValue({ providers: [], idle_stop });

beforeEach(() => {
  h.preferences = {};
  h.isLoaded = true;
  h.mutateAsync.mockClear();
});

it('says all three stays of each profile in the minutes the server gave, on Balanced when nothing is picked', async () => {
  serve(profiles);
  renderWithProviders(<ComputersPanel />);
  expect(await screen.findByRole('radio', { name: 'Balanced' })).toBeChecked();
  expect(screen.getByRole('radio', { name: 'Balanced' })).toHaveAccessibleDescription(
    /Your use 20 min ?Warm-up 6 min ?Automation 5 min/,
  );
  expect(screen.getByRole('radio', { name: 'Ready' })).toHaveAccessibleDescription(/Your use 1 hr/);
});

it.each([
  ['Ready', {}, 'ready'],
  ['Balanced', { other_preference: { computer_readiness: 'saver' } }, null],
])('saves %s', async (name, preferences, saved) => {
  h.preferences = preferences;
  serve(profiles);
  renderWithProviders(<ComputersPanel />);
  fireEvent.click(await screen.findByRole('radio', { name }));
  expect(h.mutateAsync).toHaveBeenCalledExactlyOnceWith({ other_preference: { computer_readiness: saved } });
});

it('marks no profile as picked while the preferences could not be read', async () => {
  h.preferences = null;
  h.isLoaded = false;
  serve(profiles);
  renderWithProviders(<ComputersPanel />);
  expect(await screen.findByRole('radio', { name: 'Balanced' })).not.toBeChecked();
});

it.each([[null], [undefined]])('offers nothing on a server that answers %s', async (idle_stop) => {
  serve(idle_stop);
  renderWithProviders(<ComputersPanel />);
  await screen.findByTestId('settings-new-computer');
  await vi.waitFor(() => expect(getComputerProviders).toHaveBeenCalled());
  expect(screen.queryByRole('radiogroup')).toBeNull();
});
