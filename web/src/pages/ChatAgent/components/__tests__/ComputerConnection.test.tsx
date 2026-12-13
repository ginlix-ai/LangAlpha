/**
 * The details' Connection section says what the connection line above it
 * does not: the helper's version, its transport while connected, the
 * keep-awake choice on a Mac, and a failure report's checks while it can't
 * connect. Whether it is connected is the line's, so it has no State row.
 */
import { describe, expect, it, vi } from 'vitest';
import { screen, within } from '@testing-library/react';

import { renderWithProviders } from '@/test/utils';
import type { Computer, ComputerSshHealth } from '@/types/api';

vi.mock('../../utils/api', async () => ({
  ...(await vi.importActual<object>('../../utils/api')),
  setComputerKeepAwake: vi.fn(),
  requestHelperDiagnostics: vi.fn(),
  getHelperDiagnostics: vi.fn(),
}));

import { ComputerConnection } from '../ComputerConnection';

function health(reason: string, over: Partial<ComputerSshHealth> = {}): ComputerSshHealth {
  return { reason, since: '2026-12-08T09:00:00Z', detail: {}, helper_version: '0.2.0', crashes_24h: 0, reported_at: null, ...over };
}

function mac(status: string, h: ComputerSshHealth | null, over: Partial<Computer> = {}): Computer {
  return {
    computer_id: 'c1', user_id: 'u1', kind: 'ssh', name: 'alex-mac', status, resource_tier: 'standard',
    is_always_on: false, is_primary: false, root_dir: '/Users/alex/langalpha', provider_ref: 'box',
    ssh: {
      host: 'mac', port: 22, username: 'alex', fingerprint: null, tunnel: true, tunnel_connected: status === 'running',
      helper: true, os: 'Darwin', health: h, keep_awake: null,
    },
    ...over,
  };
}

/** The same Mac, with its owner's keep-awake answer. */
function answered(computer: Computer, keepAwake: boolean): Computer {
  return { ...computer, ssh: { ...computer.ssh!, keep_awake: keepAwake } };
}

function section() {
  return screen.getByTestId('computer-connection-details');
}

describe('the Connection section', () => {
  it('names the helper and its transport while connected, and no state', () => {
    renderWithProviders(<ComputerConnection computer={mac('running', health('connected', { detail: { transport: '443' } }))} />);
    expect(within(section()).getByText('0.2.0')).toBeInTheDocument();
    expect(within(section()).getByText('HTTPS (port 443)')).toBeInTheDocument();
    expect(within(section()).queryByText('State')).toBeNull();
    expect(within(section()).getByRole('button', { name: 'Get diagnostics' })).toBeEnabled();
  });

  // '2022' names the kind, SSH straight to the connection server, not the port it dialed.
  it('names a transport by its kind, with the port where the server says it, and one it does not know as sent', () => {
    const ssh = mac('running', health('connected', { detail: { transport: '2022' } }));
    const { rerender } = renderWithProviders(<ComputerConnection computer={ssh} />);
    expect(within(section()).getByText('SSH')).toBeInTheDocument();
    rerender(<ComputerConnection computer={{ ...ssh, ssh: { ...ssh.ssh!, gateway_port: 2762 } }} />);
    expect(within(section()).getByText('SSH (port 2762)')).toBeInTheDocument();
    rerender(<ComputerConnection computer={mac('running', health('connected', { detail: { transport: 'quic' } }))} />);
    expect(within(section()).getByText('quic')).toBeInTheDocument();
  });

  // The server says connected only while the tunnel is up, and keeps the last hello's detail after.
  it('drops the transport once disconnected, and holds diagnostics until it connects', () => {
    renderWithProviders(<ComputerConnection computer={mac('stopped', health('silent', { detail: { transport: '443' } }))} />);
    expect(within(section()).queryByText('HTTPS (port 443)')).toBeNull();
    expect(within(section()).getByRole('button', { name: 'Get diagnostics' })).toBeDisabled();
    expect(within(section()).getByText('Diagnostics need alex-mac connected.')).toBeInTheDocument();
  });

  it("shows a failure report's checks while it can't connect", () => {
    const checks = [
      { name: 'dns_gateway', ok: true, failure: null },
      { name: 'tcp_gateway', ok: false, failure: 'timed_out' },
    ];
    renderWithProviders(<ComputerConnection computer={mac('stopped', health('blocked', { detail: { checks } }))} />);
    const rows = within(screen.getByTestId('computer-checks')).getAllByRole('listitem');
    expect(rows.map((r) => r.textContent)).toEqual(["Connection server's addressPassed", 'Connection serverTimed out']);
  });

  it("leaves out an older report's checks once it has gone silent", () => {
    const checks = [{ name: 'tcp_gateway', ok: false, failure: 'timed_out' }];
    renderWithProviders(<ComputerConnection computer={mac('stopped', health('silent', { detail: { checks } }))} />);
    expect(screen.queryByTestId('computer-checks')).toBeNull();
  });

  it('asks whether a Mac stays awake until answered, then offers a switch', () => {
    const { rerender } = renderWithProviders(<ComputerConnection computer={mac('running', health('connected'))} />);
    expect(screen.getByTestId('keep-awake-question')).toBeInTheDocument();
    rerender(<ComputerConnection computer={answered(mac('running', health('connected')), true)} />);
    expect(screen.queryByTestId('keep-awake-question')).toBeNull();
    expect(screen.getByRole('switch', { name: 'Keep awake on power' })).toBeChecked();
  });

  // A heading over nothing read as a section that failed to load.
  it('is not there for a tunnel whose helper never said anything', () => {
    const quiet = mac('running', null);
    quiet.ssh = { ...quiet.ssh!, helper: false, os: 'Linux' };
    renderWithProviders(<ComputerConnection computer={quiet} />);
    expect(screen.queryByTestId('computer-connection-details')).toBeNull();
  });

  // Nothing on the machine would answer either before its first hello.
  it('offers neither diagnostics nor keep awake where the helper never said hello', () => {
    const checks = [{ name: 'tcp_gateway', ok: false, failure: 'timed_out' }];
    renderWithProviders(<ComputerConnection computer={mac('stopped', health('blocked', { helper_version: null, detail: { checks } }))} />);
    expect(within(section()).getByTestId('computer-checks')).toBeInTheDocument();
    expect(within(section()).queryByRole('button', { name: 'Get diagnostics' })).toBeNull();
    expect(screen.queryByTestId('keep-awake-question')).toBeNull();
  });

  it('is not there for a machine reached without a tunnel', () => {
    const direct = mac('running', null);
    direct.ssh!.tunnel = false;
    renderWithProviders(<ComputerConnection computer={direct} />);
    expect(screen.queryByTestId('computer-connection-details')).toBeNull();
  });
});
