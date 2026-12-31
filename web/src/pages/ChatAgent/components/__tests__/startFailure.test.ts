/**
 * The one reading of a failed start every computer surface shows: the card,
 * the details, the composer's computer popover and the fix beside them.
 */
import { describe, expect, it } from 'vitest';

import type { Computer, ComputerStartFailure } from '@/types/api';

import { heldStopped, homeEligibility, ownMachineOffline } from '../../utils/computerStatus';
import { startFailureView } from '../startFailure';

const TIMEOUT: ComputerStartFailure = {
  code: 'timeout', message: 'The connection timed out.', owner: null, remedy: 'retry', at: '2026-12-08T09:00:00Z',
};
const AUTH: ComputerStartFailure = {
  code: 'auth_failed', message: 'The machine did not accept our key.', owner: null, remedy: 'reconnect', at: '2026-12-08T09:00:00Z',
};

function machine(over: Partial<Computer> = {}): Computer {
  return {
    computer_id: 'c1', user_id: 'u1', kind: 'ssh', name: 'ml-server', status: 'stopped', resource_tier: 'standard',
    is_always_on: false, is_primary: false, workspace_count: 1, root_dir: '/home/dev/langalpha', provider_ref: 'box',
    ssh: { host: 'ml', port: 22, username: 'dev', fingerprint: null, tunnel: true, tunnel_connected: false, helper: false },
    ...over,
  };
}

describe('startFailureView', () => {
  it("leaves a disconnected own machine's failed connection to its connection line", () => {
    expect(startFailureView(machine({ start_failure: TIMEOUT }))?.failure).toBeNull();
  });

  // Its helper may be gone, which reads the same as a machine that is off.
  it('offers Reconnect while an own machine is offline, unless that cannot mend it', () => {
    const offered = (over: Partial<Computer>) => startFailureView(machine(over))?.remedy ?? null;
    const failed = (code: string): ComputerStartFailure => ({ ...TIMEOUT, code });
    const ssh = machine().ssh!;
    expect(offered({})).toBe('reconnect');
    expect(offered({ ssh: { ...ssh, helper: true, os: 'Linux' } })).toBe('reconnect');
    expect(offered({ start_failure: failed('start_failed') })).toBe('reconnect');
    // Dialed directly, it is only known to be away by its last dial.
    expect(offered({ ssh: { ...ssh, tunnel: false } })).toBeNull();
    expect(offered({ ssh: { ...ssh, tunnel: false }, start_failure: TIMEOUT })).toBe('reconnect');
    expect(offered({ status: 'running' })).toBeNull();
    expect(offered({ start_failure: failed('gateway_unreachable') })).toBeNull();
    expect(offered({ start_failure: failed('use_refused') })).toBeNull();
    expect(offered({ start_failure: failed('start_failed'), ssh: { ...ssh, tunnel_connected: true } })).toBe('retry');
    // The desktop app on that Mac puts it right.
    expect(offered({ ssh: { ...ssh, helper: true, os: 'Darwin' } })).toBeNull();
  });

  it('offers another try on a machine that was reached and failed there', () => {
    const failure: ComputerStartFailure = { ...TIMEOUT, code: 'install_failed' };
    const ssh = { ...machine().ssh!, tunnel_connected: true };
    const offered = (over: Partial<Computer>) => startFailureView(machine({ start_failure: failure, ssh, ...over }))?.remedy ?? null;
    expect(offered({})).toBe('retry');
    expect(offered({ ssh: { ...ssh, tunnel: false } })).toBe('retry');
    // Held while the try runs, and gone where the server would refuse one.
    expect(offered({ status: 'starting' })).toBe('retry');
    expect(offered({ status: 'error' })).toBeNull();
    expect(offered({ start_failure: { ...failure, code: 'use_refused' } })).toBeNull();
    // Not a Mac that is away, whose app puts its connection right first.
    expect(offered({ ssh: { ...ssh, helper: true, os: 'Darwin', tunnel_connected: false } })).toBeNull();
    // A hosted computer has Start for it.
    expect(offered({ kind: 'daytona', ssh: undefined })).toBeNull();
  });

  // Reconnecting puts back a connection, not a folder another computer holds.
  it('keeps the fix a failure names, whether or not the machine is away', () => {
    const marked: ComputerStartFailure = { ...AUTH, code: 'folder_marked', remedy: 'reinstall' };
    for (const tunnel_connected of [false, null, true]) {
      const held = machine({ start_failure: marked, ssh: { ...machine().ssh!, tunnel_connected } });
      expect(startFailureView(held)?.remedy).toBe('reinstall');
    }
  });

  it('shows an own machine its failure when it needs a repair, or is in error', () => {
    expect(startFailureView(machine({ start_failure: AUTH }))).toEqual({ failure: AUTH, stale: false, remedy: 'reconnect' });
    expect(startFailureView(machine({ status: 'error', start_failure: TIMEOUT })))
      .toEqual({ failure: TIMEOUT, stale: false, remedy: null });
  });

  it('shows an own machine a failure its connection does not explain, and holds it stopped, offline only while its tunnel is down', () => {
    const refused: ComputerStartFailure = {
      code: 'use_refused', message: 'Your account is suspended.', owner: null, remedy: 'retry', at: '2026-12-08T09:00:00Z',
    };
    const failedThere: ComputerStartFailure = { ...refused, code: 'start_failed', message: 'The disk is full.' };
    for (const failure of [refused, failedThere]) {
      const held = machine({ start_failure: failure });
      expect(startFailureView(held)).toMatchObject({ failure, stale: false });
      expect(heldStopped(held)).toBe(true);
      // Its status stays stopped either way, so only the tunnel says whether
      // Home or a removal's files could reach it.
      expect(ownMachineOffline(held)).toBe(true);
      expect(homeEligibility(held).held).toBe('unreachable');
      const connected = machine({ start_failure: failure, ssh: { ...held.ssh!, tunnel_connected: true } });
      expect(ownMachineOffline(connected)).toBe(false);
      expect(homeEligibility(connected).held).toBeNull();
    }
    const away = machine({ start_failure: TIMEOUT });
    expect(heldStopped(away)).toBe(false);
    expect(ownMachineOffline(away)).toBe(true);
  });

  it('keeps a failure, dimmed with its fix, while a new attempt runs', () => {
    expect(startFailureView(machine({ status: 'starting', start_failure: AUTH })))
      .toEqual({ failure: AUTH, stale: true, remedy: 'reconnect' });
    expect(startFailureView(machine({ status: 'running', start_failure: AUTH }))).toBeNull();
  });

  it('shows a hosted computer its failure, which Start alone answers', () => {
    const hosted = machine({ kind: 'daytona', ssh: null, start_failure: TIMEOUT });
    expect(startFailureView(hosted)).toEqual({ failure: TIMEOUT, stale: false, remedy: null });
  });

  it('offers Reconnect for a machine that paired elsewhere, with no failure to show', () => {
    const elsewhere = machine({
      status: 'running',
      ssh: { host: 'ml', port: 22, username: 'dev', fingerprint: null, tunnel: true, tunnel_connected: false, helper: true, paired_elsewhere: true },
    });
    expect(startFailureView(elsewhere)).toEqual({ failure: null, stale: false, remedy: 'reconnect' });
  });
});
