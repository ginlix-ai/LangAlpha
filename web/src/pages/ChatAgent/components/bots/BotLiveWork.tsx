import React, { useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { ChevronRight } from 'lucide-react';
import { Disclosure } from '@/components/ui/Disclosure';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { staggerDelay } from '@/lib/motion';
import { cn } from '@/lib/utils';
import type { PlanStep } from '@/types/chat';
import { AgentPlan } from '../messageList/AgentPlan';
import { useMessageActions } from '../messageList/MessageActionsContext';
import { announceAnchoredToggle } from '../../utils/anchoredToggle';
import { playEntrance } from '../messageList/transcriptMotion';
import { useBotLiveTurn } from './BotLiveTurnContext';
import { hasDetail, stepDetail, stepMeta, stepSubject, stepVerb, type BotStep, type StepDetail } from './botSteps';

/** Rows shown before older ones fold into "N earlier steps". */
const ROWS = 6;

/** A text link's touch area, kept to the room between the rows around it. */
const TAP_BETWEEN_ROWS = 'tap-target [--tap-target-h:28px]';

interface BotLiveWorkProps {
  /** The turn whose work it lists. */
  turn: number | null;
  /** The plan of the request the turn works on; empty when it set none. */
  plan: readonly PlanStep[];
  waiting: boolean;
  /** The turn's full work is open in place, above the bubble. */
  workOpen?: boolean;
  onToggleWork?: () => void;
}

/**
 * The work of a bot's running turn, inside its opened live bubble: a row per
 * thought and call, newest last, the running one shimmering. Older rows fold
 * into a count so the bubble stays short. A row opens one level, one at a
 * time, to what it found, and hands the rest to the side panel. With a plan,
 * the checklist sits on top and the rows below are the current item's.
 */
export function BotLiveWork({ turn, plan, waiting, workOpen, onToggleWork }: BotLiveWorkProps): React.ReactElement {
  const { t } = useTranslation();
  const work = useBotLiveTurn(turn);
  const hasPlan = plan.length > 0;
  // A message being written shows itself, and its call, once landed, is not
  // a step: as a row it would vanish the moment the message appeared.
  const steps = useMemo(
    () => work.steps.filter((step) => step.kind !== 'message' && (!hasPlan || step.order >= work.planSince)),
    [work, hasPlan],
  );
  const [openKey, setOpenKey] = useState<string | null>(null);
  const [allShown, setAllShown] = useState(false);
  // Opened, the rows follow the outline in: each fades in and rises a little,
  // one beat after the last. Rows that arrive later just appear.
  const root = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    const items = root.current?.querySelectorAll<HTMLElement>(':scope > :not(ul), :scope > ul > li');
    const stops = [...(items ?? [])].map((item, i) => playEntrance(item, 4, staggerDelay(i + 1)));
    return () => stops.forEach((stop) => stop());
  }, []);

  // The newest rows, and the open one wherever it sits: it never folds away.
  const openAt = openKey === null ? -1 : steps.findIndex((step) => step.key === openKey);
  const newest = Math.max(0, steps.length - ROWS);
  const from = allShown ? 0 : openAt >= 0 ? Math.min(newest, openAt) : newest;

  return (
    <div ref={root} className="bot-live-work">
      {hasPlan && <AgentPlan steps={plan} state={waiting ? 'waiting' : 'live'} dense />}
      {hasPlan && steps.length > 0 && <div className="bot-work-now">{t('bots:live.steps.now')}</div>}
      {from > 0 && (
        <button
          type="button"
          className={cn('bot-work-earlier', TAP_BETWEEN_ROWS)}
          onClick={(e) => { announceAnchoredToggle(e.currentTarget); setAllShown(true); }}
        >
          {t('bots:live.steps.earlier', { count: from })}
        </button>
      )}
      {steps.length > 0 ? (
        <ul className="bot-work-rows">
          {steps.slice(from).map((step) => (
            <StepRow
              key={step.key}
              step={step}
              open={step.key === openKey}
              onToggle={(e) => { announceAnchoredToggle(e.currentTarget); setOpenKey((key) => (key === step.key ? null : step.key)); }}
            />
          ))}
        </ul>
      ) : !hasPlan ? (
        <div className="bot-work-none">{t('bots:live.steps.none')}</div>
      ) : null}
      {onToggleWork && (
        <div className="bot-work-foot">
          <button
            type="button"
            className="bot-turn-link tap-target"
            aria-expanded={!!workOpen}
            onClick={(e) => { announceAnchoredToggle(e.currentTarget); onToggleWork(); }}
          >
            {workOpen ? t('bots:turn.hideWork') : t('bots:turn.seeWork')}
          </button>
        </div>
      )}
    </div>
  );
}

function StepRow({ step, open, onToggle }: { step: BotStep; open: boolean; onToggle: (e: React.MouseEvent<HTMLButtonElement>) => void }): React.ReactElement {
  const { t } = useTranslation();
  const detailId = useId();
  const verb = stepVerb(step, t);
  const subject = stepSubject(step);
  const meta = stepMeta(step, t);
  // Read only while open: a row's details can mean flattening a whole page.
  const expandable = hasDetail(step);
  const detail = open ? stepDetail(step) : null;
  return (
    <li className="bot-work-row" data-live={step.live || undefined} data-failed={step.failed || undefined}>
      <button
        type="button"
        className="bot-work-head"
        aria-expanded={expandable ? open : undefined}
        aria-controls={expandable ? detailId : undefined}
        disabled={!expandable}
        onClick={onToggle}
      >
        <ChevronRight aria-hidden className={cn('bot-work-chevron', !expandable && 'invisible')} data-open={open || undefined} />
        {step.live ? (
          <TextShimmer
            as="span"
            className="shrink-0 [--base-color:var(--color-text-tertiary)] [--base-gradient-color:var(--color-text-primary)]"
            duration={1.5}
          >
            {verb}
          </TextShimmer>
        ) : (
          <span className="bot-work-verb shrink-0">{verb}</span>
        )}
        {subject && <span className="bot-work-subject">{subject}</span>}
        {meta && <span className="bot-work-meta">{meta}</span>}
      </button>
      {expandable && (
        // Shutting, the fold holds what it last showed (HeldChildren).
        <Disclosure open={open} id={detailId}>
          {detail && <StepDetailBody step={step} detail={detail} t={t} />}
        </Disclosure>
      )}
    </li>
  );
}

function StepDetailBody({ step, detail, t }: { step: BotStep; detail: NonNullable<StepDetail>; t: TFunction }): React.ReactElement {
  const { onToolCallDetailClick } = useMessageActions();
  const box = useRef<HTMLDivElement>(null);
  const text = detail.type === 'thought' ? detail.text : '';
  // A thought still streaming keeps its newest words in view, unless the
  // reader has scrolled up to read.
  const pinned = useRef(true);
  useEffect(() => {
    const el = box.current;
    if (el && step.live && pinned.current) el.scrollTop = el.scrollHeight;
  }, [text, step.live]);

  const panel = step.call && onToolCallDetailClick ? (
    <button type="button" className={cn('bot-turn-link', TAP_BETWEEN_ROWS)} onClick={() => onToolCallDetailClick(step.key)}>
      {t('bots:live.steps.openInPanel')}
    </button>
  ) : null;

  return (
    <div className="bot-work-detail">
      <div
        ref={box}
        className="bot-work-scroll"
        onScroll={(e) => {
          const el = e.currentTarget;
          pinned.current = el.scrollHeight - el.scrollTop - el.clientHeight < 8;
        }}
      >
        {detail.type === 'thought' ? (
          <p className="bot-work-thought">{detail.text}</p>
        ) : detail.type === 'search' ? (
          <>
            {detail.query && <div className="bot-work-q">“{detail.query}”</div>}
            {detail.hits.length > 0 && (
              <ol className="bot-work-hits">
                {detail.hits.map((hit, i) => (
                  <li key={i}>
                    <span>{hit.title}</span>
                    {hit.domain && hit.domain !== hit.title && <span className="bot-work-domain">{hit.domain}</span>}
                  </li>
                ))}
              </ol>
            )}
          </>
        ) : (
          <>
            {detail.head && <div className="bot-work-q">{detail.head}</div>}
            {detail.body && <div className={cn(step.kind === 'code' && 'bot-work-out')}>{detail.tail ? `…\n${detail.body}` : detail.body}</div>}
          </>
        )}
      </div>
      {(panel || (detail.type === 'search' && detail.more > 0)) && (
        <div className="bot-work-more">
          {detail.type === 'search' && detail.more > 0 && <span>{t('bots:live.steps.more', { count: detail.more })}</span>}
          {detail.type === 'search' && detail.more > 0 && panel && <span aria-hidden>·</span>}
          {panel}
        </div>
      )}
    </div>
  );
}
