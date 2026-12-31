import { describe, expect, it } from 'vitest';

import type { Computer, ComputerSsh } from '@/types/api';

import { machineArtOf, machineModelOf } from '../machineArt/machine';
import { computerSourceLabel } from '../providerUi';
import { awayMachineOf } from '../../utils/computerAway';
import { underRemoteControl } from '../../utils/underRemoteControl';

const t = ((key: string) => (key === 'computer.provider.sshLabel' ? 'SSH' : key)) as never;

function sshComputer(ssh: Partial<ComputerSsh>): Pick<Computer, 'kind' | 'ssh' | 'config'> {
  return { kind: 'ssh', config: {}, ssh: { host: 'h', port: 22, username: 'u', fingerprint: 'f', tunnel: true, helper: true, ...ssh } as ComputerSsh };
}

describe('a machine running the helper', () => {
  it('is under Remote control only as a Mac', () => {
    expect(underRemoteControl({ helper: true, os: 'Darwin' })).toBe(true);
    expect(underRemoteControl({ helper: true, os: 'Linux' })).toBe(false);
    expect(underRemoteControl({ helper: false, os: 'Darwin' })).toBe(false);
    expect(underRemoteControl(null)).toBe(false);
  });

  it('is labelled by its provider and drawn as Linux when it is Linux', () => {
    const linux = sshComputer({ os: 'Linux' });
    expect(computerSourceLabel(t, linux, false)).toBe('SSH');
    expect(machineArtOf(linux)).toBe('linux');
    expect(machineModelOf(linux)).toBe('Linux');
  });

  it.each([
    ['named by its probe', { distro: 'Windows (Ubuntu 24.04 LTS)' }],
    ['told by its helper', { distro: 'Ubuntu 24.04 LTS', health: { detail: { wsl: true } } as ComputerSsh['health'] }],
  ])('is drawn as a Windows PC, and never called a Mac, when %s', (_, facts) => {
    const pc = sshComputer({ os: 'Linux', ...facts });
    expect(machineArtOf(pc)).toBe('windows');
    expect(machineModelOf(pc)).toBe('Windows');
    expect(awayMachineOf({ name: 'PC', ...pc }).mac).toBe(false);
  });

  it('is labelled Remote control when it is a Mac', () => {
    expect(computerSourceLabel(t, sshComputer({ os: 'Darwin' }), false)).toBe('computer.remoteControl.provider');
  });
});
