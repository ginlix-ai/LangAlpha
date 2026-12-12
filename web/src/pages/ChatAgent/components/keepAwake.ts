/** Who is offered the keep-awake choice, and what they answered. */
import type { Computer } from '@/types/api';

import { statusIsConnection } from '../utils/computerStatus';

/**
 * Whether this machine's helper can keep it awake: a Mac reached through its
 * tunnel and answered by the helper, either the desktop app's (remote
 * control) or one whose hello names its version, which every helper that
 * keeps a Mac awake sends. The helper on Linux ignores the setting, and one
 * too old to speak to the server (`helper_outdated`) can't hear it. A server
 * that leaves `keep_awake` out can't store an answer, so it is never asked.
 */
export function offersKeepAwake(computer: Pick<Computer, 'kind' | 'ssh'>): boolean {
  const { ssh } = computer;
  if (!statusIsConnection(computer) || !ssh?.tunnel || ssh.os !== 'Darwin') return false;
  if (ssh.keep_awake === undefined || ssh.helper_outdated) return false;
  return !!ssh.helper || !!ssh.health?.helper_version;
}

/** The owner's answer, or null while they were never asked. */
export function keepAwakeChoice(computer: Pick<Computer, 'ssh'>): boolean | null {
  return computer.ssh?.keep_awake ?? null;
}
