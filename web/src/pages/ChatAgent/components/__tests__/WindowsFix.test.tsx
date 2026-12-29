import { beforeEach, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { clientOs } from '@/lib/clientOs';
import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';
import { fixableOnPc } from '../startFailure';
import { WindowsFix } from '../WindowsFix';

vi.mock('@/lib/clientOs', () => ({ clientOs: vi.fn(() => 'windows') }));

const LINK = 'langalpha-tunnel-12345678:fix';
const pc = (over: Partial<Computer> = {}, ssh: Partial<NonNullable<Computer['ssh']>> = {}) => ({
  computer_id: 'pc', kind: 'ssh', name: 'My PC', status: 'stopped', ...over,
  ssh: { host: 'pc', port: 22, username: 'agent', tunnel: true, tunnel_connected: false, helper: true, os: 'Linux', distro: 'Windows (Ubuntu 24.04 LTS)', ...ssh },
}) as Computer;

beforeEach(() => vi.mocked(clientOs).mockReturnValue('windows'));

it('opens the program on the PC the browser is on, and says where it is if nothing opens', async () => {
  renderWithProviders(<WindowsFix computer={pc()} link={LINK} onUseCommand={vi.fn()} />);
  const link = screen.getByRole('link', { name: 'Fix on this PC' });
  expect(link).toHaveAttribute('href', LINK);
  expect(screen.getByText(/On your phone or another computer/)).toBeVisible();
  link.addEventListener('click', (e) => e.preventDefault());
  await userEvent.click(link);
  expect(screen.getByText(/Waiting for the PC to connect/)).toBeVisible();
  expect(screen.getByText(/Nothing opened\? Open the Start menu/)).toBeVisible();
});

it('points to the Start menu from any other machine, with the command one step away', async () => {
  vi.mocked(clientOs).mockReturnValue('mac');
  const onUseCommand = vi.fn();
  renderWithProviders(<WindowsFix computer={pc()} link={LINK} onUseCommand={onUseCommand} />);
  expect(screen.queryByRole('link')).toBeNull();
  expect(screen.getByText(/On the PC, open the Start menu and choose “Fix .+”/)).toBeVisible();
  await userEvent.click(screen.getByRole('button', { name: 'Use a command' }));
  expect(onUseCommand).toHaveBeenCalled();
});

it('says once the PC is back', () => {
  renderWithProviders(<WindowsFix computer={pc({ status: 'running' })} link={LINK} onUseCommand={vi.fn()} />);
  expect(screen.getByText('My PC is connected again.')).toBeVisible();
});

it('is offered only where starting things again can help', () => {
  expect(fixableOnPc(pc())).toBe(true);
  expect(fixableOnPc(pc({}, { distro: 'Ubuntu 24.04 LTS' }))).toBe(false);
  expect(fixableOnPc(pc({}, { paired_elsewhere: true }))).toBe(false);
  expect(fixableOnPc(pc({ start_failure: { code: 'auth_failed', message: '', remedy: 'reconnect' } as Computer['start_failure'] }))).toBe(false);
});
