/**
 * What keeps the Mac or PC this app runs on from being used through Remote
 * control, read from the shell rather than the server: the server only sees a
 * tunnel that went away, while the shell knows whether the helper is running,
 * paused or held back by macOS, and can put most of those right from here.
 */
import { appOnPc, type RemoteControlStatus } from '@/lib/desktop';
import type { ComputerSshHealth } from '@/types/api';

import type { ComputerStatusUi } from './computerStatus';

export type MacTrouble =
  /** The helper is gone, and nothing is bringing it back. */
  | 'stopped'
  /** It is being restarted, or is logging in again. */
  | 'reconnecting'
  /** It went again after each of the app's own restarts. */
  | 'keepsStopping'
  | 'paused'
  /** macOS wants it allowed in Login Items first. */
  | 'held'
  /** It runs, and its logins don't get through. */
  | 'noRoute';

/** Failed logins in a row before it is trouble, not the moment. */
const NO_ROUTE_AFTER = 3;

/** The reasons a helper gives the server while its logins fail, for a shell too old to count them. */
const LOGINS_FAIL: ReadonlySet<string> = new Set(['blocked', 'failing']);

export function macTrouble(
  status: RemoteControlStatus | null | undefined,
  health?: ComputerSshHealth | null,
): MacTrouble | null {
  if (!status?.supported || !status.paired) return null;
  if (status.service === 'off') return 'paused';
  // Nothing of Windows holds it back this way, so on a PC it is only not running.
  if (status.service === 'needs_approval') return appOnPc() ? 'stopped' : 'held';
  if (status.recovery === 'restarting') return 'reconnecting';
  if (status.helper === null) return status.recovery === 'failed' ? 'keepsStopping' : 'stopped';
  if (status.helper !== 'connecting') return null;
  const failing = status.attempts === undefined
    ? !!health && LOGINS_FAIL.has(health.reason)
    : status.attempts >= NO_ROUTE_AFTER;
  return failing ? 'noRoute' : 'reconnecting';
}

const AMBER = 'var(--color-warning)';
const STOPPED: ComputerStatusUi = {
  labelKey: 'computer.thisMac.stopped', fallback: 'Connection stopped', shape: 'dot', color: AMBER, tinted: true,
};

/** Each as the machine's status, in place of the server's word for it. What to do about it is `MacTroubleNotice`'s. */
export const MAC_TROUBLE_STATUS: Record<MacTrouble, ComputerStatusUi> = {
  stopped: STOPPED,
  keepsStopping: STOPPED,
  reconnecting: { labelKey: 'computer.thisMac.reconnecting', fallback: 'Reconnecting', shape: 'live', color: 'var(--color-accent-primary)' },
  paused: { labelKey: 'computer.thisMac.paused', fallback: 'Paused', shape: 'hollow', color: 'var(--color-text-tertiary)' },
  held: { labelKey: 'computer.thisMac.held', fallback: 'Blocked by macOS', shape: 'dot', color: AMBER, tinted: true },
  noRoute: { labelKey: 'computer.thisMac.noRoute', fallback: "Can't connect", shape: 'dot', color: AMBER, tinted: true },
};
