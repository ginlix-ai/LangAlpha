/**
 * What a machine the user brings is doing about its connection, in a line:
 * since when it is disconnected, and what brings it back. Its status is the
 * connection (`statusIsConnection`), and nothing here starts or stops it, so
 * this line is the one thing the user can act on.
 */
import { useTranslation } from 'react-i18next';
import { Unplug } from 'lucide-react';

import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { chatTime } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { Computer } from '@/types/api';

import { connectionLineShows } from '../utils/computerStatus';

type Translate = ReturnType<typeof useTranslation>['t'];

/** How a machine the user brings is reached, which decides what brings it back. */
type OwnMachineWay = 'remoteControl' | 'tunnel' | 'direct';

function ownMachineWay(computer: Pick<Computer, 'ssh'>): OwnMachineWay {
  if (computer.ssh?.helper) return 'remoteControl';
  return computer.ssh?.tunnel ? 'tunnel' : 'direct';
}

/** Where the connection is, as the line words it. */
type ConnectionPhase = 'up' | 'down' | 'connecting' | 'disconnecting';

const PHASES: readonly ConnectionPhase[] = ['up', 'down', 'connecting', 'disconnecting'];

/** The phase a status reads as, or null where another line speaks (preparing, an error). */
function connectionPhase(status: Computer['status']): ConnectionPhase | null {
  switch (status) {
    case 'running':
      return 'up';
    case 'stopped':
      return 'down';
    case 'starting':
      return 'connecting';
    case 'stopping':
      return 'disconnecting';
    default:
      return null;
  }
}

/** The line's lead; `when` is since when it is down, empty when not known. */
function connectionLead(t: Translate, phase: ConnectionPhase, when: string): string {
  switch (phase) {
    case 'up':
      return t('computer.connection.connected', 'Connected.');
    case 'connecting':
      return t('computer.connection.connecting', 'Connecting.');
    case 'disconnecting':
      return t('computer.connection.disconnecting', 'Disconnecting.');
    case 'down':
      return when
        ? t('computer.connection.disconnectedSince', 'Disconnected since {{time}}.', { time: when })
        : t('computer.connection.disconnected', 'Disconnected.');
  }
}

/** What keeps it connected, or brings it back, by how it is reached. */
function connectionDetail(t: Translate, phase: ConnectionPhase, way: OwnMachineWay, elsewhere: boolean): string {
  if (elsewhere) {
    return t('computer.connection.pairedElsewhere', 'It is connected to another account now. Reconnect it to use it here.');
  }
  const up = phase === 'up';
  switch (way) {
    case 'remoteControl':
      return up
        ? t('computer.connection.remoteControlUp', 'It stays connected while your Mac is awake and online, even with the app closed.')
        : t('computer.connection.remoteControlDown', 'Wake your Mac and check that it\'s online. It connects by itself, even with the app closed.');
    case 'tunnel':
      return up
        ? t('computer.connection.tunnelUp', "It stays connected while it's on and online.")
        : t('computer.connection.tunnelDown', "It connects by itself whenever it's on and online.");
    default:
      return up
        ? t('computer.connection.directUp', 'It is reached over SSH each time it is used.')
        : t('computer.connection.directDown', "It's tried again the next time it's used. Check that it's on and online.");
  }
}

/**
 * The connection line, for a machine whose status is its connection, in a
 * settled or moving state; nothing otherwise. A change of state rewrites the
 * line in place rather than adding or taking one away.
 */
export function ConnectionNote({ computer, className }: { computer: Computer; className?: string }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const phase = connectionLineShows(computer) ? connectionPhase(computer.status) : null;
  if (!phase) return null;
  const way = ownMachineWay(computer);
  const elsewhere = !!computer.ssh?.paired_elsewhere;
  const since = phase === 'down' && computer.stopped_at ? new Date(computer.stopped_at).getTime() : Number.NaN;
  const when = Number.isNaN(since) ? '' : chatTime(since, locale, now);
  const line = (p: ConnectionPhase, at: string) => (
    <>
      <span className="computer-card-failure-lead">{connectionLead(t, p, at)}</span> {connectionDetail(t, p, way, elsewhere)}
    </>
  );
  // A live region: the machine connects and disconnects with nobody acting
  // here. The sizing copies below are hidden from it.
  return (
    <p
      className={cn('computer-card-failure', className)}
      role="status"
      aria-live="polite"
      data-testid="computer-connection"
      data-state={computer.status}
    >
      <Unplug
        aria-hidden="true"
        className="computer-card-failure-glyph"
        // Held in place while connected, so the text never moves sideways.
        style={{ color: 'var(--color-text-tertiary)', visibility: phase === 'up' ? 'hidden' : 'visible' }}
      />
      <span className="computer-card-failure-text grid min-w-0">
        <span className="[grid-area:1/1]">{line(phase, when)}</span>
        {/* The other phases, laid under the shown one unseen, so the line is
            as tall as its longest wording at this width and nothing below it
            moves as the machine comes and goes. A stop from now stands in for
            the time a later one would name, and for this one's while unknown. */}
        {PHASES.filter((p) => p !== phase || (p === 'down' && !when)).map((p) => (
          <span key={p} aria-hidden="true" className="invisible [grid-area:1/1]">
            {line(p, chatTime(now, locale, now))}
          </span>
        ))}
      </span>
    </p>
  );
}
