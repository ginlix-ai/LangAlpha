/**
 * What a machine the user brings is doing about its connection, in a line:
 * since when it is disconnected, and what brings it back. Its status is the
 * connection (`statusIsConnection`), and nothing here starts or stops it, so
 * this line is the one thing the user can act on; its words are
 * `connectionLine.ts`'s. A helper that is out of date or keeps restarting is
 * said beside it.
 */
import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Download, RotateCcw, Unplug } from 'lucide-react';

import { NoticePanel } from '@/components/ui/notice-panel';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { chatTime } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { Computer } from '@/types/api';

import { lineSizers, lineWords, networkWords, type LineWords } from '../utils/connectionLine';
import {
  connectionNotices,
  ownConnection,
  type HelperReading,
  type NetworkTrouble,
  type OwnConnection,
  type OwnMachineWay,
} from '../utils/computerStatus';

/** A lead standing alone as a title, which takes no full stop. */
export function asTitle(lead: string): string {
  return lead.replace(/[.。]$/, '');
}

/** The line's words; inside an unseen sizing copy its button is inert, as nothing hidden takes focus or a click. */
function Line({ words, onAction }: { words: LineWords; onAction?: () => void }) {
  return (
    <>
      {words.lead && <><span className="computer-card-failure-lead">{words.lead}</span>{' '}</>}
      {words.detail}
      {words.action && (
        <>
          {' '}
          <button
            type="button"
            className="tap-target underline underline-offset-2 hover:text-(--color-text-primary)"
            onClick={onAction}
          >
            {words.action}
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
function ConnectionLine({ connection, state, className, fix, brief, onKeepAwake }: {
  connection: OwnConnection;
  state: string;
  className?: string;
  /** Shows it as a panel with this button in it, which goes once it connects, so no height is held for its other wordings. */
  fix?: ReactNode;
  brief?: boolean;
  onKeepAwake?: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const ms = connection.since ? new Date(connection.since).getTime() : Number.NaN;
  const when = Number.isNaN(ms) ? '' : chatTime(ms, locale, now);
  const shown = lineWords(t, connection, when, !!onKeepAwake);
  if (!shown) return null;
  if (fix) {
    return (
      <div className={className} data-testid="computer-connection" data-state={state} data-reason={connection.away?.reason}>
        <NoticePanel role="status" icon={Unplug} tone="warning" title={asTitle(shown.lead)} actions={fix} className="computer-notice">
          <Line words={{ ...shown, lead: '' }} onAction={onKeepAwake} />
        </NoticePanel>
      </div>
    );
  }
  const others = brief ? [] : lineSizers(t, connection, when, chatTime(now, locale, now), !!onKeepAwake);
  // The status above it already says connected.
  const lead = brief && connection.phase === 'up' ? '' : shown.lead;
  // A live region: the machine connects and disconnects with nobody acting
  // here. The sizing copies below are hidden from it.
  return (
    <p
      className={cn('computer-card-failure', className)}
      role="status"
      aria-live="polite"
      data-testid="computer-connection"
      data-state={state}
      data-reason={connection.away?.reason}
    >
      {!brief && (
        <Unplug
          aria-hidden="true"
          className="computer-card-failure-glyph"
          // Held in place while connected, so the text never moves sideways.
          style={{ color: 'var(--color-text-tertiary)', visibility: connection.phase === 'up' ? 'hidden' : 'visible' }}
        />
      )}
      <span className="computer-card-failure-text grid min-w-0">
        <span className="[grid-area:1/1]"><Line words={{ ...shown, lead }} onAction={onKeepAwake} /></span>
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

/**
 * A connected machine whose helper keeps stopping and starting again. Not a
 * phase of its connection, which comes back each time, so it is a note of its
 * own beside the line.
 */
export function HelperCrashNote({ crashes, className }: {
  crashes: NonNullable<HelperReading['crashes']>;
  className?: string;
}) {
  const { t } = useTranslation();
  return (
    <p className={cn('computer-card-failure', className)} data-testid="computer-helper-crashes">
      <RotateCcw aria-hidden="true" className="computer-card-failure-glyph" style={{ color: 'var(--color-text-tertiary)' }} />
      <span className="computer-card-failure-text">
        {crashes.capped
          ? t('computer.health.crashedAtLeast', { max: crashes.count })
          : t('computer.health.crashed', { count: crashes.count })}
      </span>
    </p>
  );
}

/** What the amber status of a machine on a poor network means. The status is right above it, so it takes no glyph of its own. */
export function NetworkNote({ trouble, className }: { trouble: NetworkTrouble; className?: string }) {
  const { t } = useTranslation();
  return (
    <p className={cn('computer-card-failure', className)} data-testid="computer-network">
      <span className="computer-card-failure-text">{networkWords(t, trouble)}</span>
    </p>
  );
}

/**
 * A connected machine whose helper is too old to talk to the server: it
 * can't say why it goes away, keep the machine awake or run diagnostics until
 * the app on that machine is updated. The app updates itself, so this mostly
 * reaches someone who turned automatic updates off.
 */
function HelperOutdatedNote({ way, className }: { way: OwnMachineWay; className?: string }) {
  const { t } = useTranslation();
  return (
    <p className={cn('computer-card-failure', className)} data-testid="computer-helper-outdated">
      <Download aria-hidden="true" className="computer-card-failure-glyph" style={{ color: 'var(--color-text-tertiary)' }} />
      <span className="computer-card-failure-text">
        {way === 'remoteControl' ? t('computer.health.outdatedMac') : t('computer.health.outdated')}
      </span>
    </p>
  );
}

/** Where a machine's connection is said in full: the line, and beside it a helper that is out of date or keeps restarting. */
export function ConnectionNotes({ computer, className, fix, brief, onKeepAwake, alertsOnly }: {
  alertsOnly?: boolean;
  computer: Computer;
  className?: string;
  /** The button that brings it back, which makes the line a panel. */
  fix?: ReactNode;
  /** Right under the machine's status, in a panel sized to its words: they repeat nothing of it and hold no room. */
  brief?: boolean;
  /** Where an asleep Mac's line takes the person to keep it awake; left out, it offers nothing. */
  onKeepAwake?: () => void;
}) {
  const connection = ownConnection(computer);
  if (!connection) return null;
  return connectionNotices(connection).map((notice) => {
    switch (notice) {
      case 'line':
        // What is wrong with its network says more than that it is connected.
        if (alertsOnly || (brief && connection.helper?.network)) return null;
        return (
          <ConnectionLine
            key={notice}
            connection={connection}
            state={computer.status}
            className={fix ? undefined : className}
            fix={fix}
            brief={brief}
            onKeepAwake={onKeepAwake}
          />
        );
      case 'network':
        return connection.helper?.network && (
          <NetworkNote key={notice} trouble={connection.helper.network} className={className} />
        );
      case 'outdated':
        return <HelperOutdatedNote key={notice} way={connection.way} className={className} />;
      case 'crashes':
        return connection.helper?.crashes && (
          <HelperCrashNote key={notice} crashes={connection.helper.crashes} className={className} />
        );
    }
  });
}
