import React from 'react';
import { useTranslation } from 'react-i18next';
import { AlertCircle, StopCircle } from 'lucide-react';
import { SwapCell } from '@/components/ui/crossfade';
import { formatWorkedFor } from '@/lib/elapsed';
import { cn } from '@/lib/utils';
import { useModelName } from '@/hooks/useModelName';
import type { PlanStep, TurnStop } from '@/types/chat';
import type { StructuredError } from '@/utils/rateLimitError';
import { turnFailureHeadline } from '../TextMessageContent';
import { useStopWords } from '../messageList/StopChip';
import { announceAnchoredToggle } from '../../utils/anchoredToggle';
import { BotLiveBubble } from './BotLiveBubble';
import './botSurface.css';
import './BotTurn.css';
import { botTurnEnd, type BotTurnInfo } from './botTurn';

const NO_STEPS: readonly PlanStep[] = [];

/** The actions a bubble offers, of which the line takes over a retry. */
interface Offered {
  retry: boolean;
  regenerate: boolean;
}

interface BotTurnFootProps<A extends Offered> {
  turn: BotTurnInfo;
  turnIndex: number | null;
  /** The turn runs and is not held. */
  running: boolean;
  /** The turn has settled, so what ended it leaves a line. */
  ended: boolean;
  /** When it ended, epoch ms, once it has. */
  completedAt?: number;
  /** A message of the turn's own is typing out (see BotLiveBubble). */
  busy: boolean;
  /** Why the turn failed, or stopped (`botTurnEnd`). */
  failure: StructuredError | undefined;
  stopped: TurnStop | undefined;
  /** The bubble's actions, and the two a line can carry instead. */
  offered: A;
  onRetry?: () => void;
  onRegenerate?: () => void;
  sources: number;
  onOpenSources?: () => void;
  /** A touch revealed the turn's line. */
  revealed: boolean;
  /** Copy, rating and retry, with the time, of those shown; hover-gated by
   *  the caller. */
  actions: (shown: A) => React.ReactNode;
}

/**
 * The foot of a turn in a bot's chat, one row in one place for the turn's
 * whole life: the live bubble while it runs, then either the line a failure
 * leaves or the small line that counts what the turn did and opens its work.
 * The states crossfade in one cell, the same height, so the reply above never
 * moves when the turn ends. A silent turn that has no work to open leaves no
 * line, as a quiet check leaves no turn.
 */
export function BotTurnFoot<A extends Offered>({
  turn, turnIndex, running, ended: settled, completedAt, busy, offered, sources, onOpenSources, revealed, ...props
}: BotTurnFootProps<A>): React.ReactElement | null {
  const { failure, stopped, onRetry, actions: shown } = botTurnEnd(settled, props.failure, props.stopped, offered, props.onRetry, props.onRegenerate);
  const actions = props.actions(shown);
  const { t } = useTranslation();
  const modelName = useModelName();
  const stopWords = useStopWords();
  const { workStartedAt: startedAt, planSteps, liveSteps = NO_STEPS, liveActivity, hasWork, workOpen, latestTurn, waitingOnReader: waiting } = turn;
  const onToggleWork = turn.onToggleWork && turnIndex !== null ? turn.onToggleWork.bind(null, turnIndex) : undefined;
  const live = running || waiting;
  const ended = failure ? { kind: 'failed', reason: turnFailureHeadline(failure, t, modelName) }
    : stopped ? { kind: 'stopped', reason: stopWords(stopped)[1] }
      : null;
  const state = live ? 'live' : ended ? 'failure' : 'done';
  const seeWork = hasWork && onToggleWork ? (
    <button
      type="button"
      className="bot-turn-link"
      aria-expanded={workOpen}
      onClick={(e) => { announceAnchoredToggle(e.currentTarget); onToggleWork(); }}
    >
      {workOpen ? t('bots:turn.hideWork') : t('bots:turn.seeWork')}
    </button>
  ) : null;

  const parts: React.ReactNode[] = [];
  if (planSteps > 0) parts.push(<span key="steps">{t('bots:turn.steps', { count: planSteps })}</span>);
  if (startedAt !== undefined && completedAt !== undefined && completedAt >= startedAt) {
    parts.push(<span key="time" className="tabular-nums">{formatWorkedFor(completedAt - startedAt, t)}</span>);
  }
  if (sources > 0) {
    parts.push(onOpenSources ? (
      <button key="sources" type="button" className="bot-turn-link" onClick={onOpenSources}>
        {t('bots:turn.sources', { count: sources })}
      </button>
    ) : <span key="sources">{t('bots:turn.sources', { count: sources })}</span>);
  }
  if (seeWork) parts.push(<React.Fragment key="work">{seeWork}</React.Fragment>);
  if (state === 'done' && turn.silent && !seeWork) return null;

  return (
    <SwapCell swapKey={state} as="div" className="mt-1.5">
      {state === 'live' ? (
        <BotLiveBubble
          turn={turnIndex}
          steps={liveSteps}
          since={startedAt}
          waiting={waiting}
          busy={busy}
          latestTurn={latestTurn}
          activity={liveActivity}
          workOpen={workOpen}
          onToggleWork={onToggleWork}
        />
      ) : state === 'failure' && ended ? (
        <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
          <div className="bot-live" data-bot-failure={ended.kind}>
            <div className="bot-live-head">
              {ended.kind === 'stopped'
                ? <StopCircle size={12} aria-hidden className="shrink-0" />
                : <AlertCircle size={12} aria-hidden className="shrink-0 text-(--color-loss)" />}
              <span className="min-w-0 truncate text-(--color-text-secondary)">{ended.reason}</span>
              {onRetry && (
                <button type="button" className="bot-turn-link shrink-0" onClick={onRetry}>
                  {t('bots:turn.retry')}
                </button>
              )}
              {seeWork && <span aria-hidden>·</span>}
              {seeWork}
            </div>
          </div>
          {actions}
        </div>
      ) : (
        <div className={cn('bot-turn-line flex flex-wrap items-center gap-x-2', parts.length === 1 && !hasWork && !sources && 'max-md:flex-nowrap')}>
          {parts.length > 0 && (
            <div
              data-bot-turn-line=""
              className={cn(
                'flex min-w-0 flex-wrap items-center gap-x-1.5 transition-opacity',
                !(latestTurn || revealed) && 'opacity-0 group-hover:opacity-100 group-focus-within:opacity-100',
              )}
            >
              {parts.map((part, i) => (
                <React.Fragment key={i}>
                  {i > 0 && <span aria-hidden>·</span>}
                  {part}
                </React.Fragment>
              ))}
            </div>
          )}
          {!turn.silent && actions}
        </div>
      )}
    </SwapCell>
  );
}
