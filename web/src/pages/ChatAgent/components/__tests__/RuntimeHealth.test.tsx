import { beforeEach, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { renderWithProviders } from '@/test/utils';
import { checkComputerRuntime, getBrowserInstallation, installComputerBrowser, repairComputerRuntime, turnOnAutomaticStart } from '../../utils/api';
import { RuntimeHealth } from '../RuntimeHealth';

vi.mock('../../utils/api', () => ({
  checkComputerRuntime: vi.fn(), repairComputerRuntime: vi.fn(), turnOnAutomaticStart: vi.fn(),
  getBrowserInstallation: vi.fn(), installComputerBrowser: vi.fn(),
}));

beforeEach(() => vi.resetAllMocks());

it('runs diagnostics on demand and distinguishes skipped checks from failures', async () => {
  vi.mocked(checkComputerRuntime).mockResolvedValue({
    python: false, packages: false, files: false, browser: false, tools: true,
  });
  renderWithProviders(<RuntimeHealth id="wsl" />);
  expect(checkComputerRuntime).not.toHaveBeenCalled();
  await userEvent.click(screen.getByRole('button', { name: 'Check installation' }));
  expect(await screen.findByText('Needs repair')).toBeVisible();
  expect(screen.getAllByText('Not checked')).toHaveLength(3);
  expect(checkComputerRuntime).toHaveBeenCalledWith('wsl');
  expect(repairComputerRuntime).not.toHaveBeenCalled();
});

it('only repairs after confirmation and reports active work', async () => {
  vi.mocked(repairComputerRuntime).mockRejectedValue({ response: { data: { detail: { code: 'busy' } } } });
  renderWithProviders(<RuntimeHealth id="wsl" />);
  await userEvent.click(screen.getByRole('button', { name: 'Repair installation' }));
  await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
  expect(repairComputerRuntime).not.toHaveBeenCalled();
  await userEvent.click(screen.getByRole('button', { name: 'Repair installation' }));
  await userEvent.click(screen.getByRole('button', { name: 'Repair and restart' }));
  expect(repairComputerRuntime).toHaveBeenCalledWith('wsl');
  expect(await screen.findByRole('alert')).toHaveTextContent('Wait for work');
});

const WHOLE = { python: true, packages: true, files: true, browser: true, tools: true };

it('turns automatic start back on without a restart or a question', async () => {
  vi.mocked(checkComputerRuntime).mockResolvedValue({ ...WHOLE, automatic_start: false });
  vi.mocked(turnOnAutomaticStart).mockResolvedValue({ automatic_start: true });
  renderWithProviders(<RuntimeHealth id="pc" windows />);
  await userEvent.click(screen.getByRole('button', { name: 'Check installation' }));
  expect(await screen.findByText('1 thing needs fixing')).toBeVisible();
  expect(screen.getByText('Turned off')).toBeVisible();
  await userEvent.click(screen.getByRole('button', { name: 'Fix 1 problem' }));
  expect(await screen.findByText('Installation healthy')).toBeVisible();
  expect(repairComputerRuntime).not.toHaveBeenCalled();
});

it('says where to go when the PC did not turn it back on', async () => {
  vi.mocked(checkComputerRuntime).mockResolvedValue({ ...WHOLE, automatic_start: false });
  vi.mocked(turnOnAutomaticStart).mockResolvedValue({ automatic_start: null });
  renderWithProviders(<RuntimeHealth id="pc" windows />);
  await userEvent.click(screen.getByRole('button', { name: 'Check installation' }));
  await userEvent.click(await screen.findByRole('button', { name: 'Fix 1 problem' }));
  expect(await screen.findByRole('alert')).toHaveTextContent('open the Start menu');
  expect(screen.getByRole('button', { name: 'Fix 1 problem' })).toBeEnabled();
});

it('confirms a repair, and turns automatic start on before it cuts the connection', async () => {
  vi.mocked(checkComputerRuntime).mockResolvedValue({ ...WHOLE, packages: false, automatic_start: false });
  vi.mocked(turnOnAutomaticStart).mockResolvedValue({ automatic_start: true });
  vi.mocked(repairComputerRuntime).mockResolvedValue({ computer_id: 'pc', status: 'starting', message: '' } as never);
  renderWithProviders(<RuntimeHealth id="pc" windows />);
  await userEvent.click(screen.getByRole('button', { name: 'Check installation' }));
  await userEvent.click(await screen.findByRole('button', { name: 'Fix 2 problems' }));
  expect(turnOnAutomaticStart).not.toHaveBeenCalled();
  await userEvent.click(screen.getByRole('button', { name: 'Repair and restart' }));
  await vi.waitFor(() => expect(repairComputerRuntime).toHaveBeenCalledWith('pc'));
  expect(vi.mocked(turnOnAutomaticStart).mock.invocationCallOrder[0])
    .toBeLessThan(vi.mocked(repairComputerRuntime).mock.invocationCallOrder[0]);
});

it('counts a PC that did not answer as not checked', async () => {
  vi.mocked(checkComputerRuntime).mockResolvedValue({ ...WHOLE, automatic_start: null });
  renderWithProviders(<RuntimeHealth id="pc" windows />);
  await userEvent.click(screen.getByRole('button', { name: 'Check installation' }));
  expect(await screen.findByText('Installation healthy')).toBeVisible();
  expect(screen.getByText('Not checked')).toBeVisible();
  expect(screen.queryByRole('button', { name: /^Fix/ })).toBeNull();
});

it('installs from the optional row and refreshes the report without repairing Python', async () => {
  const report = { python: true, packages: true, files: true, browser: false, tools: true };
  vi.mocked(checkComputerRuntime).mockResolvedValueOnce(report).mockResolvedValue({ ...report, browser: true });
  vi.mocked(getBrowserInstallation).mockResolvedValueOnce('missing').mockResolvedValue('ready');
  vi.mocked(installComputerBrowser).mockResolvedValue('installing');
  renderWithProviders(<RuntimeHealth id="lab" browserEnabled />);
  expect(getBrowserInstallation).not.toHaveBeenCalled();
  await userEvent.click(screen.getByRole('button', { name: 'Check installation' }));
  await userEvent.click(await screen.findByRole('button', { name: 'Install browser' }));
  expect(await screen.findByText('Installing browser…')).toBeVisible();
  expect(installComputerBrowser).toHaveBeenCalledWith('lab');
  await vi.waitFor(() => expect(checkComputerRuntime).toHaveBeenCalledTimes(2), { timeout: 4000 });
  expect(await screen.findAllByText('Passed')).toHaveLength(6);
  expect(repairComputerRuntime).not.toHaveBeenCalled();
});

it('offers retry from Browser settings and separates a missing library from a failed download', async () => {
  vi.mocked(getBrowserInstallation).mockResolvedValue('missing');
  vi.mocked(installComputerBrowser).mockRejectedValueOnce(new Error('network'));
  renderWithProviders(<RuntimeHealth id="lab" browserPage browserEnabled />);
  await userEvent.click(await screen.findByRole('button', { name: 'Install browser' }));
  expect(await screen.findByRole('alert')).toHaveTextContent('Check the connection');
  vi.mocked(installComputerBrowser).mockResolvedValue('unusable');
  await userEvent.click(screen.getByRole('button', { name: 'Retry' }));
  expect(await screen.findByRole('button', { name: 'Check again' })).toBeVisible();
  expect(screen.getByRole('alert')).toHaveTextContent('Linux system libraries');
  expect(checkComputerRuntime).not.toHaveBeenCalled();
});
