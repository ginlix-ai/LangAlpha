import { describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { renderWithProviders } from '@/test/utils';
import { getSystemDependencies, type SystemInventory } from '../../utils/api/computers';
import { SystemDependencies } from '../SystemDependencies';

vi.mock('../../utils/api/computers', () => ({ getSystemDependencies: vi.fn() }));

const inventory: SystemInventory = {
  apt: true,
  helper_version: '0.3.0',
  programs: [
    { name: 'git', status: 'missing', path: null, package: null, version: null },
    { name: 'pdftotext', status: 'missing', path: null, package: null, version: null },
    { name: 'Xvfb', status: 'failed', path: '/usr/bin/Xvfb', package: 'xvfb', version: '1' },
  ],
};

describe('system dependency repair', () => {
  it('reviews only selected missing packages and discards a stale command on edit or failed recheck', async () => {
    const user = userEvent.setup();
    vi.mocked(getSystemDependencies).mockResolvedValueOnce(inventory).mockRejectedValueOnce(new Error('offline'));
    renderWithProviders(<SystemDependencies id="lab" />);
    const review = await screen.findByRole('button', { name: 'Review installation' });
    expect(review).toBeDisabled();
    expect(screen.getAllByRole('checkbox')).toHaveLength(2);
    await user.click(screen.getByText('pdftotext'));
    await user.click(screen.getByText('git'));
    await user.click(review);
    const command = screen.getByText(/sudo apt-get install --reinstall git poppler-utils$/);
    expect(command).toBeVisible();
    expect(command.textContent).toContain('cmp - /etc/apt/preferences.d/00-langalpha-helper.pref) && sudo');
    expect(screen.getByText('Install with APT')).toBeVisible();
    await user.click(screen.getByText('git'));
    expect(screen.queryByText(/sudo apt-get install --reinstall/)).toBeNull();
    await user.click(review);
    expect(screen.getByText(/sudo apt-get install --reinstall poppler-utils$/)).toBeVisible();
    await user.click(screen.getByRole('button', { name: 'Check again' }));
    expect(await screen.findByRole('alert')).toBeVisible();
    expect(screen.queryByText(/sudo apt-get install --reinstall/)).toBeNull();
  });

  it('keeps a machine without APT read-only', async () => {
    vi.mocked(getSystemDependencies).mockResolvedValueOnce({ ...inventory, apt: false });
    renderWithProviders(<SystemDependencies id="other" />);
    expect(await screen.findByText('pdftotext')).toBeVisible();
    expect(screen.queryByRole('checkbox')).toBeNull();
    expect(screen.queryByText(/APT|Review installation/)).toBeNull();
  });
});
