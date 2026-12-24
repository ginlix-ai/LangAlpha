import { describe, expect, it } from 'vitest';
import type { Computer } from '@/types/api';

import { computerStatusUi, homeEligibility, ownMachineOffline, takesWorkspaces } from '../computerStatus';

describe('takesWorkspaces', () => {
  // The server refuses a move to, or a primary flip onto, every one it rejects.
  it.each([
    ['running', 'sbx-1', true],
    ['stopped', 'sbx-1', true],
    ['deleted', 'sbx-1', false],
    ['error', 'sbx-1', false],
    ['creating', null, false],
  ] as const)('%s with ref %s takes workspaces: %s', (status, provider_ref, expected) => {
    expect(takesWorkspaces({ status, provider_ref })).toBe(expected);
  });
});

describe('computerStatusUi: one status, worded by kind', () => {
  // A hosted machine is started and stopped; one the user brings over SSH is
  // only ever connected or not, so the same status takes other words.
  it.each([
    ['daytona', 'running', 'Running', 'dot'],
    ['daytona', 'stopped', 'Stopped', 'hollow'],
    ['daytona', 'starting', 'Starting', 'live'],
    ['docker', 'stopping', 'Stopping', 'live'],
    ['ssh', 'running', 'Connected', 'dot'],
    ['ssh', 'stopped', 'Disconnected', 'hollow'],
    ['ssh', 'starting', 'Connecting', 'live'],
    ['ssh', 'stopping', 'Disconnecting', 'live'],
    ['ssh', 'creating', 'Setting up', 'live'],
    ['ssh', 'error', 'Error', 'icon'],
    ['local', 'running', 'Running', 'dot'],
  ] as const)('%s %s reads %s, drawn %s', (kind, status, words, shape) => {
    const ui = computerStatusUi({ kind, status, provider_ref: 'ref', ssh: null });
    expect(ui.fallback).toBe(words);
    expect(ui.shape).toBe(shape);
  });

  it('words a first build as preparing for a hosted machine and setting up for one the user brings', () => {
    expect(computerStatusUi({ kind: 'daytona', status: 'starting', provider_ref: null, ssh: null }).fallback).toBe('Preparing');
    expect(computerStatusUi({ kind: 'ssh', status: 'starting', provider_ref: null, ssh: null }).fallback).toBe('Setting up');
  });

  it('reads a status this build does not know as moving, whatever the kind', () => {
    expect(computerStatusUi({ kind: 'ssh', status: 'resizing', provider_ref: 'ref', ssh: null }).shape).toBe('live');
    expect(computerStatusUi(null).shape).toBe('live');
  });
});

describe('ownMachineOffline', () => {
  const ssh = (tunnel: boolean) => ({
    host: 'h', port: 22, username: 'u', fingerprint: null, tunnel, tunnel_connected: null, helper: false,
  }) as Computer['ssh'];

  it.each([
    ['ssh', 'stopped', true],
    ['ssh', 'starting', true],
    ['ssh', 'running', false],
  ] as const)('tunneled %s %s: %s', (kind, status, expected) => {
    expect(ownMachineOffline({ kind, status, ssh: ssh(true) })).toBe(expected);
  });

  // The server dials a direct machine again for whatever is asked of it, so
  // a failed dial does not keep Home off it.
  it('never holds a machine the server dials directly', () => {
    expect(ownMachineOffline({ kind: 'ssh', status: 'stopped', ssh: ssh(false) })).toBe(false);
    expect(homeEligibility({ kind: 'ssh', status: 'stopped', provider_ref: 'ssh-1', ssh: ssh(false) }).held).toBeNull();
    expect(homeEligibility({ kind: 'ssh', status: 'stopped', provider_ref: 'ssh-1', ssh: ssh(true) }).held)
      .toBe('unreachable');
  });

  it('is false for a hosted machine', () => {
    expect(ownMachineOffline({ kind: 'daytona', status: 'stopped', ssh: null })).toBe(false);
  });
});
