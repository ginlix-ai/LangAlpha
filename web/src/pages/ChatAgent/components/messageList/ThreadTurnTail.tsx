import React, { useContext, useLayoutEffect, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { FileSearch } from 'lucide-react';
import type { TurnStop } from '@/types/chat';
import { NotSentChip } from './NotSentChip';
import { StopChip } from './StopChip';
import { CollapseClockContext, playEntrance, turnEndDelays } from './transcriptMotion';

interface ThreadTurnTailProps {
  /** Why the turn stopped, if it did. */
  stopped?: TurnStop;
  /** Sends a message its computer never came back for again. */
  onSendAgain?: () => void;
  /** How many sources the turn drew on; 0 draws no pill. */
  sources: number;
  /** The turn still runs: the pill waits, faded. */
  turnLive: boolean;
  /** A deck of the turn's files sits above, which takes the row's gap. */
  belowFiles: boolean;
  /** The footer's actions, hover-gated by the bubble. */
  actions: React.ReactNode;
  onOpenSources?: () => void;
}

/**
 * The end of an assistant bubble in an ordinary thread: the chip of a turn
 * that was stopped, then one meta row closing the turn with what it drew on
 * and what you can do with it.
 *
 * The row comes last because the actions are hover-gated but always mounted,
 * and a row that reserves space it does not fill is a hole wherever it sits
 * mid-turn: between the reply and the deck it read as 40px of nothing until
 * the pointer arrived. At the end of the turn the same reserved space is
 * just the gap before the next message.
 *
 * The Sources pill is always visible, while the actions beside it stay
 * hover-gated, so the two keep their own opacity. The pill is mounted from
 * the first source onward and only faded in once the turn has finished: a
 * count that climbs mid-stream reads as activity, but unmounting it until
 * then would hop the whole transcript by a line the moment the turn ends.
 * While faded it is inert, so the invisible button takes neither a click nor
 * a tab stop. Clicking it opens the Sources tab in the right panel.
 */
export function ThreadTurnTail({ stopped, onSendAgain, sources, turnLive, belowFiles, actions, onOpenSources }: ThreadTurnTailProps): React.ReactElement {
  const { t } = useTranslation();
  // The pill arrives in the turn's ending once the work above has folded
  // (see turnEndDelays). Played from the settle itself: a regenerate takes
  // it away through its transition, and a bubble drawn settled is simply
  // there.
  const pillRef = useRef<HTMLDivElement>(null);
  const pillWasLive = useRef(turnLive);
  const collapseClock = useContext(CollapseClockContext);
  useLayoutEffect(() => {
    const settled = pillWasLive.current && !turnLive;
    pillWasLive.current = turnLive;
    return settled && pillRef.current ? playEntrance(pillRef.current, 0, turnEndDelays(collapseClock).sources) : undefined;
  }, [turnLive, collapseClock]);

  return (
    <>
      {/* Stopped by its user (live or replayed), by its account's
          suspension, or by its computer going offline. */}
      {onSendAgain ? <NotSentChip onSendAgain={onSendAgain} /> : stopped && <StopChip stop={stopped} />}
      {(sources > 0 || actions) && (
        <div className={`flex flex-wrap items-center gap-x-2 gap-y-1 ${belowFiles ? 'mt-3' : 'mt-1'}`}>
          {sources > 0 && (
            <div
              ref={pillRef}
              style={{
                opacity: turnLive ? 0 : 1,
                // Only leaving is a transition; arriving is the entrance above,
                // whose first frame holds it out through the delay.
                transition: turnLive ? 'opacity var(--motion-exit) var(--ease-out)' : 'none',
              }}
              inert={turnLive}
            >
              <button
                type="button"
                onClick={onOpenSources}
                className="press inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-medium"
                style={{
                  backgroundColor: 'var(--color-bg-elevated)',
                  color: 'var(--color-text-secondary)',
                }}
                title={t('chatView:chat.sources.title')}
              >
                <FileSearch className="h-3.5 w-3.5" />
                {t('chatView:chat.sources.pill', { count: sources })}
              </button>
            </div>
          )}
          {actions}
        </div>
      )}
    </>
  );
}
