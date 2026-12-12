/**
 * Keep awake is offered where the helper honors it, a Mac whose helper is
 * reached through its tunnel, and only by a server that can keep the answer.
 */
import { describe, expect, it } from 'vitest';

import type { Computer, ComputerSsh } from '@/types/api';

import { keepAwakeChoice, offersKeepAwake } from '../keepAwake';

function machine(ssh: Partial<ComputerSsh> | null, kind = 'ssh'): Pick<Computer, 'kind' | 'ssh'> {
  return {
    kind,
    ssh: ssh && {
      host: 'mac', port: 22, username: 'alex', fingerprint: null, tunnel: true, tunnel_connected: true,
      helper: true, os: 'Darwin', keep_awake: null, ...ssh,
    },
  };
}

describe('keep awake', () => {
  it('is offered on a Mac whose helper is reached through its tunnel', () => {
    expect(offersKeepAwake(machine({}))).toBe(true);
    expect(offersKeepAwake(machine({ os: 'Linux' }))).toBe(false);
    expect(offersKeepAwake(machine({ helper: false }))).toBe(false);
    expect(offersKeepAwake(machine({ tunnel: false }))).toBe(false);
    expect(offersKeepAwake(machine(null, 'daytona'))).toBe(false);
  });

  it('is offered on a Mac running the helper itself once it has said hello', () => {
    const hello = { reason: 'connected', since: null, detail: {}, helper_version: '0.2.0', crashes_24h: 0, reported_at: null };
    expect(offersKeepAwake(machine({ helper: false, health: hello }))).toBe(true);
    expect(offersKeepAwake(machine({ helper: false, health: hello, os: 'Linux' }))).toBe(false);
  });

  // A helper from before the control channel never hears the choice.
  it('is not offered to a helper too old to speak to the server', () => {
    expect(offersKeepAwake(machine({ helper_outdated: true }))).toBe(false);
  });

  // An older server leaves the key out and refuses every answer.
  it('is not offered by a server that does not send the choice', () => {
    expect(offersKeepAwake(machine({ keep_awake: undefined }))).toBe(false);
  });

  it('reads absent as never asked', () => {
    expect(keepAwakeChoice(machine({ keep_awake: undefined }))).toBeNull();
    expect(keepAwakeChoice(machine({ keep_awake: null }))).toBeNull();
    expect(keepAwakeChoice(machine(null, 'daytona'))).toBeNull();
    expect(keepAwakeChoice(machine({ keep_awake: false }))).toBe(false);
    expect(keepAwakeChoice(machine({ keep_awake: true }))).toBe(true);
  });
});
