/**
 * What a machine the user brings is doing about its connection, in a line:
 * since when it is disconnected, and what brings it back. Its status is the
 * connection (`statusIsConnection`), and nothing here starts or stops it, so
 * this line is the one thing the user can act on. A helper that keeps
 * restarting is said beside it (`HelperCrashNote`).
 */
import { useTranslation } from 'react-i18next';
import { Download, RotateCcw, Unplug } from 'lucide-react';

import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { chatTime } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { Computer } from '@/types/api';

import { AWAY, AWAY_REASONS, awayDetail, awayLead, type ShownAway } from '../utils/computerHealth';
import { CONNECTION_PHASES, ownConnection, type ConnectionPhase, type OwnMachineWay } from '../utils/computerStatus';
import { keepAwakeChoice, offersKeepAwake } from './keepAwake';

type Translate = ReturnType<typeof useTranslation>['t'];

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

/** One wording of the line, and what it offers to act on. */
interface LineWords {
  lead: string;
  detail: string;
  action: { label: string; run: () => void } | null;
}

/** A phase in plain words; `when` is since when it is down, empty when not known. */
function phaseWords(t: Translate, phase: ConnectionPhase, way: OwnMachineWay, elsewhere: boolean, when: string): LineWords {
  return { lead: connectionLead(t, phase, when), detail: connectionDetail(t, phase, way, elsewhere), action: null };
}

/** Why it is away, as its helper said; `keepAwake` is where its row's action goes, null where it offers none. */
function awayWords(
  t: Translate, away: ShownAway, way: OwnMachineWay, when: string, keepAwake: (() => void) | null,
): LineWords {
  const action = AWAY[away.reason].action === 'keepAwake' && keepAwake
    ? { label: t('computer.health.keepAwakeLink', 'Keep it awake'), run: keepAwake }
    : null;
  return { lead: awayLead(t, away, when), detail: awayDetail(t, away, way), action };
}

/** The line's words; inside an unseen sizing copy its button is inert, as nothing hidden takes focus or a click. */
function Line({ words }: { words: LineWords }) {
  return (
    <>
      <span className="computer-card-failure-lead">{words.lead}</span> {words.detail}
      {words.action && (
        <>
          {' '}
          <button
            type="button"
            className="tap-target underline underline-offset-2 hover:text-(--color-text-primary)"
            onClick={words.action.run}
          >
            {words.action.label}
          </button>
        </>
      )}
    </>
  );
}

/**
 * The connection line, for a machine whose status is its connection, in a
 * settled or moving state; nothing otherwise. A change of state rewrites the
 * line in place rather than adding or taking one away. Disconnected with a
 * word from its helper, the line leads with why (asleep, shut down, blocked)
 * and says what brings it back, in place of the plain disconnected.
 */
export function ConnectionNote({ computer, className, onKeepAwake }: {
  computer: Computer;
  className?: string;
  /** Where an asleep Mac's line takes the person to keep it awake; left out, it offers nothing. */
  onKeepAwake?: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const connection = ownConnection(computer);
  if (!connection?.phase) return null;
  const { phase, way, elsewhere, away, since } = connection;
  const ms = since ? new Date(since).getTime() : Number.NaN;
  const when = Number.isNaN(ms) ? '' : chatTime(ms, locale, now);
  // An asleep Mac not yet kept awake offers the setting that would keep it.
  const keepAwake = onKeepAwake && offersKeepAwake(computer) && keepAwakeChoice(computer) !== true ? onKeepAwake : null;
  const shown = away ? awayWords(t, away, way, when, keepAwake) : phaseWords(t, phase, way, elsewhere, when);
  // Every other wording the line can take, to size it: the plain phases, and
  // on a tunneled machine, whose helper can say why it is away, each reason
  // but the one drawn as it will read. A stop from now stands in for the time
  // a later one would name, and for this one's while unknown; a failing
  // report stands in by its shortest wording, since its longer ones name a
  // check this one may not fail.
  const stand = chatTime(now, locale, now);
  const others: LineWords[] = [
    ...CONNECTION_PHASES.filter((p) => away || p !== phase || (p === 'down' && !when)).map((p) =>
      phaseWords(t, p, way, elsewhere, stand),
    ),
    ...(computer.ssh?.tunnel && !elsewhere ? AWAY_REASONS : [])
      .filter((reason) => !(when && reason === away?.reason))
      .map((reason) => awayWords(t, { reason, since: null, check: null, lastError: null }, way, stand, keepAwake)),
  ];
  // A live region: the machine connects and disconnects with nobody acting
  // here. The sizing copies below are hidden from it.
  return (
    <p
      className={cn('computer-card-failure', className)}
      role="status"
      aria-live="polite"
      data-testid="computer-connection"
      data-state={computer.status}
      data-reason={away?.reason}
    >
      <Unplug
        aria-hidden="true"
        className="computer-card-failure-glyph"
        // Held in place while connected, so the text never moves sideways.
        style={{ color: 'var(--color-text-tertiary)', visibility: phase === 'up' ? 'hidden' : 'visible' }}
      />
      <span className="computer-card-failure-text grid min-w-0">
        <span className="[grid-area:1/1]"><Line words={shown} /></span>
        {/* The other wordings, laid under the shown one unseen, so the line is
            as tall as its longest at this width and nothing below it moves as
            the machine comes and goes. */}
        {others.map((words, i) => (
          <span key={i} aria-hidden="true" className="invisible [grid-area:1/1]">
            <Line words={words} />
          </span>
        ))}
      </span>
    </p>
  );
}

/** The server stops counting a helper's unclean ends at this many. */
const CRASHES_COUNTED_UP_TO = 10;

/**
 * A connected machine whose helper keeps stopping and starting again. Not a
 * phase of its connection, which comes back each time, so it is a note of its
 * own beside the line, and nothing once it no longer applies.
 */
export function HelperCrashNote({ computer, className }: { computer: Computer; className?: string }) {
  const { t } = useTranslation();
  const count = ownConnection(computer)?.crashes ?? null;
  if (count === null) return null;
  return (
    <p className={cn('computer-card-failure', className)} data-testid="computer-helper-crashes">
      <RotateCcw aria-hidden="true" className="computer-card-failure-glyph" style={{ color: 'var(--color-text-tertiary)' }} />
      <span className="computer-card-failure-text">
        {count >= CRASHES_COUNTED_UP_TO
          ? t('computer.health.crashedAtLeast', { max: CRASHES_COUNTED_UP_TO })
          : t('computer.health.crashed', { count })}
      </span>
    </p>
  );
}

/**
 * A connected machine whose helper is too old to talk to the server: it
 * can't say why it goes away, keep the machine awake or run diagnostics until
 * the app on that machine is updated. The app updates itself, so this mostly
 * reaches someone who turned automatic updates off.
 */
export function HelperOutdatedNote({ computer, className }: { computer: Computer; className?: string }) {
  const { t } = useTranslation();
  if (!computer.ssh?.helper_outdated) return null;
  return (
    <p className={cn('computer-card-failure', className)} data-testid="computer-helper-outdated">
      <Download aria-hidden="true" className="computer-card-failure-glyph" style={{ color: 'var(--color-text-tertiary)' }} />
      <span className="computer-card-failure-text">
        {computer.ssh.os === 'Darwin'
          ? t('computer.health.outdatedMac')
          : t('computer.health.outdated')}
      </span>
    </p>
  );
}

/** The connection line and, beside it, a helper that keeps restarting: where a machine's connection is said in full. */
export function ConnectionNotes({ computer, className, onKeepAwake }: {
  computer: Computer;
  className?: string;
  /** Where an asleep Mac's line takes the person to keep it awake; left out, it offers nothing. */
  onKeepAwake?: () => void;
}) {
  return (
    <>
      <ConnectionNote computer={computer} className={className} onKeepAwake={onKeepAwake} />
      <HelperCrashNote computer={computer} className={className} />
      <HelperOutdatedNote computer={computer} className={className} />
    </>
  );
}
