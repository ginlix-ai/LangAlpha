import React, { useId, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Circle } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import { Disclosure } from '@/components/ui/Disclosure';
import type { PlanStep } from '@/types/chat';
import { AgentPlan } from '../messageList/AgentPlan';
import { planProgress, stepTitle } from '../messageList/requestPlans';
import { QUIET_MS, useStillFor } from '../messageList/useStillFor';
import { useTurnEndMark } from '../messageList/turnEnd';
import { ElapsedClock } from '../messageList/runCard';
import './botSurface.css';
import './BotTurn.css';

/** The run clock in the meta's own size and ink (`.bot-live-meta`). */
const CLOCK_IN_META = 'text-[0.65625rem] text-(--color-text-quaternary)';

interface BotLiveBubbleProps {
  /** The plan of the request the turn works on; empty when it set none. */
  steps: readonly PlanStep[];
  /** When the turn started, epoch ms; no clock without it. */
  since?: number;
  /** The turn waits on the person: an approval or a question is open. */
  waiting: boolean;
  /** The turn shows another sign of life: a message of its own typing out.
   *  The bubble gives way to it and comes back once the turn has been quiet
   *  for a moment, so a reply lands where the bubble was. */
  busy: boolean;
}

/**
 * The one live mark of a running turn in a bot's chat: what it is on, how far
 * along its plan, and for how long, in a bubble outlined like the bot's own
 * and left unfilled. A plan opens it to the checklist, ticking as the plan
 * moves. It fades rather than unmounts while a message types above it, so its
 * row stays and the transcript's end never hops (TurnLiveMark's rule).
 */
export function BotLiveBubble({ steps, since, waiting, busy }: BotLiveBubbleProps): React.ReactElement {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const listId = useId();
  const shown = useStillFor(busy, QUIET_MS);
  // Where the turn ends, for the jump pill (useTurnEndBelowView).
  const box = useRef<HTMLDivElement>(null);
  useTurnEndMark(box);

  const hasPlan = steps.length > 0;
  const { current, total } = planProgress(steps);
  // The step being worked, or once every step is done, the last of them.
  const at = current >= 0 ? current : total - 1;
  const stepText = hasPlan ? stepTitle(steps[at], at) : null;
  const label = waiting ? t('bots:live.waiting') : stepText ?? t('bots:live.working');
  const position = hasPlan ? `${at + 1}/${total}` : null;

  const glyph = waiting
    ? <Circle size={9} strokeWidth={2} aria-hidden className="shrink-0 text-(--color-text-quaternary)" />
    : <Loader size={12} className="shrink-0" style={{ color: 'var(--color-accent-primary)' }} />;
  const head = (
    <>
      {glyph}
      <span className="min-w-0 flex-1 truncate">{open ? t('bots:live.plan') : label}</span>
      {(position || (since !== undefined && !waiting)) && (
        <span className="bot-live-meta" aria-hidden>
          {position}
          {position && since !== undefined && !waiting && ' · '}
          {since !== undefined && !waiting && <ElapsedClock startedAt={since} className={CLOCK_IN_META} />}
        </span>
      )}
    </>
  );

  return (
    <div
      ref={box}
      className="bot-live"
      data-bot-live=""
      style={{
        opacity: shown ? 1 : 0,
        transition: `opacity var(${shown ? '--motion-enter' : '--motion-exit'}) var(--ease-out)`,
      }}
      aria-hidden={!shown}
      inert={!shown}
    >
      {hasPlan ? (
        <button
          type="button"
          className="bot-live-head"
          aria-expanded={open}
          aria-controls={listId}
          aria-label={t('bots:live.planToggle', { step: label, current: at + 1, total })}
          onClick={() => setOpen((v) => !v)}
        >
          {head}
        </button>
      ) : (
        <div className="bot-live-head" role="status">{head}</div>
      )}
      {hasPlan && (
        <Disclosure open={open} id={listId}>
          <div className="bot-live-list">
            <AgentPlan steps={steps} state={waiting ? 'waiting' : 'live'} dense />
          </div>
        </Disclosure>
      )}
    </div>
  );
}
