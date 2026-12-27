import { describe, expect, it } from 'vitest';

import type { RemoteControlStatus } from '@/lib/desktop';
import type { ComputerSshHealth } from '@/types/api';

import { macTrouble } from '../macTrouble';

type Supported = Extract<RemoteControlStatus, { supported: true }>;

const status = (over: Partial<Supported> = {}): RemoteControlStatus => ({
  supported: true, service: 'on', helper: 'connected', paired: true, fingerprint: 'SHA256:k', account: 'alex',
  recovery: null, attempts: 0, ...over,
});
const said = (reason: string): ComputerSshHealth => ({
  reason, since: null, detail: {}, helper_version: '0.6.2', crashes_24h: 0, reported_at: null,
});

describe('macTrouble', () => {
  it.each([
    ['connected', status(), null],
    ['never paired', status({ service: 'off', helper: null, paired: false }), null],
    ['paused, whatever its helper last did', status({ service: 'off', helper: null, recovery: 'failed' }), 'paused'],
    ['held by macOS', status({ service: 'needs_approval', helper: null }), 'held'],
    ['its helper gone', status({ helper: null }), 'stopped'],
    ['being restarted', status({ helper: null, recovery: 'restarting' }), 'reconnecting'],
    ['gone again after every restart', status({ helper: null, recovery: 'failed' }), 'keepsStopping'],
    ['logging in', status({ helper: 'connecting', attempts: 1 }), 'reconnecting'],
    ['failing to log in', status({ helper: 'connecting', attempts: 3 }), 'noRoute'],
    // The gateway refuses only a tunnel that was removed, which the app turns off itself.
    ['refused', status({ helper: 'refused' }), null],
  ] as const)('reads a Mac %s', (_label, read, expected) => {
    expect(macTrouble(read)).toBe(expected);
  });

  it('says nothing where the shell gave no answer or cannot run the helper', () => {
    expect(macTrouble(null)).toBeNull();
    expect(macTrouble({ supported: false, reason: 'platform', service: 'off', helper: null, paired: false, fingerprint: null, account: '' })).toBeNull();
  });

  it("takes the helper's own report on a shell too old to count its logins", () => {
    const older = status({ helper: 'connecting', recovery: undefined, attempts: undefined });
    expect(macTrouble(older)).toBe('reconnecting');
    expect(macTrouble(older, said('blocked'))).toBe('noRoute');
    expect(macTrouble(older, said('silent'))).toBe('reconnecting');
    // One that counts is just starting over, whatever its last report said.
    expect(macTrouble(status({ helper: 'connecting', attempts: 0 }), said('failing'))).toBe('reconnecting');
  });
});
