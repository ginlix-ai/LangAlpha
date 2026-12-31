import React, { useEffect, useId, useLayoutEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Circle } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import { FoldArrow } from '@/components/ui/fold-arrow';
import { Disclosure } from '@/components/ui/Disclosure';
import { SwapCell } from '@/components/ui/crossfade';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { animate } from '@/lib/framer';
import { cssEase, DURATION, EASE_OUT, SPRING_GROW, SPRING_SHRINK } from '@/lib/motion';
import { useMotionSafe } from '@/lib/reducedMotion';
import { useBotChatMode } from '@/lib/transcriptDisplay';
import { cn } from '@/lib/utils';
import type { PlanStep } from '@/types/chat';
import { planProgress, stepTitle } from '../messageList/requestPlans';
import { useStillFor } from '../messageList/useStillFor';
import { useTurnEndMark } from '../messageList/turnEnd';
import { ElapsedClock } from '../messageList/runCard';
import { announceAnchoredToggle } from '../../utils/anchoredToggle';
import {
  BOT_LIVE_BETWEEN_GRACE_MS,
  BOT_LIVE_RETURN_MS,
  BOT_LIVE_STEP_DWELL_MS,
  BOT_LIVE_STEP_HOLD_MS,
  BOT_LIVE_STEP_LINGER_MS,
} from '../messageList/liveZoneTiming';
import { useSteadyStep, type StepTiming } from '../messageList/subagentRun/useSteadyStep';
import { activityLabel, LABEL_KINDS, parseActivityKey } from './botActivity';
import { BotMotionContext } from './useBotChatMotion';
import { BotLiveWork } from './BotLiveWork';
import './botSurface.css';
import './BotTurn.css';

/** The run clock in the meta's own size and ink (`.bot-live-meta`). */
const CLOCK_IN_META = 'text-[0.65625rem] text-(--color-text-quaternary)';

const BOT_LIVE_TIMING: StepTiming = {
  hold: BOT_LIVE_STEP_HOLD_MS,
  dwell: BOT_LIVE_STEP_DWELL_MS,
  betweenGrace: BOT_LIVE_BETWEEN_GRACE_MS,
  linger: BOT_LIVE_STEP_LINGER_MS,
};

/** A site on the long side of usual (investor.nvidia.com, seekingalpha.com),
 *  so a page read's phrase has room in the bubble's width; a longer one is
 *  cut. */
const SAMPLE_SITE = 'investor.example.com';

const BUBBLE_SPRINGS = { open: SPRING_GROW, close: SPRING_SHRINK };

/** Whether this bot's live bubble was last left open, in this browser. A
 *  reader who opens it to watch wants it open on the next turn too. */
const openKey = (bot: string | null) => `la:botLiveOpen:${bot ?? ''}`;

function readOpen(bot: string | null): boolean {
  try {
    return window.localStorage.getItem(openKey(bot)) === '1';
  } catch {
    return false;
  }
}

function keepOpen(bot: string | null, open: boolean): void {
  try {
    if (open) window.localStorage.setItem(openKey(bot), '1');
    else window.localStorage.removeItem(openKey(bot));
  } catch {
    // Not kept: the bubble opens shut next turn.
  }
}

interface BotLiveBubbleProps {
  /** The turn it stands under, whose work it lists when opened. */
  turn: number | null;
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
  /** What the turn is doing now (`liveActivityKey`), named while it has no
   *  plan. */
  activity?: string;
  latestTurn?: boolean;
  /** The turn's full work is open in place (`See the work`). */
  workOpen?: boolean;
  onToggleWork?: () => void;
}

/**
 * The one live mark of a running turn in a bot's chat: what it is on, how far
 * along its plan, and for how long, in a bubble outlined like the bot's own
 * and left unfilled. A click opens it to the turn's steps (`BotLiveWork`),
 * under the plan's checklist when there is one, and it stays open on the
 * bot's next turn until shut. Shut, it fades rather than unmounts while a message types above it, so its
 * row stays and the transcript's end never hops (TurnLiveMark's rule).
 *
 * With no plan it names the work in flight, steadied so a quick call never
 * flashes past and a pause between calls never blanks it (`useSteadyStep`).
 * Its width is set by the longest phrase it can say, so a new step changes
 * the words and nothing else: the outline and the clock hold still.
 */
export function BotLiveBubble({ turn, steps, since, waiting, busy, activity, latestTurn, workOpen, onToggleWork }: BotLiveBubbleProps): React.ReactElement {
  const { t } = useTranslation();
  const { botId } = useBotChatMode();
  const [open, setOpen] = useState(() => readOpen(botId));
  const listId = useId();
  // Open, it stays in view while a message types: the reader is watching it.
  const shown = useStillFor(busy, BOT_LIVE_RETURN_MS) || open;
  // Where the turn ends, for the jump pill (useTurnEndBelowView).
  const box = useRef<HTMLDivElement>(null);
  useTurnEndMark(box);
  const motionSafe = useMotionSafe();
  // The bubble's width moves with its height, on the same spring both ways
  // (SPRING_GROW out, SPRING_SHRINK back), the list held at its open width
  // meanwhile so nothing in it rewraps (`useLayoutEffect` below). Measured at
  // the click, the only time the old width is on screen.
  const widthFrom = useRef<{ box: number; list: number } | null>(null);
  const widthMove = useRef<{ stop: () => void; release: () => void } | null>(null);
  // Shutting, the list fades ahead of the box, so the outline closes on
  // nothing rather than clipping rows; opened again, the fade is dropped.
  const listFade = useRef<Animation | null>(null);
  const toggle = (e: React.MouseEvent<HTMLButtonElement>) => {
    // Opening grows the transcript under the reader: hold the bubble where it
    // was clicked rather than follow the new bottom.
    announceAnchoredToggle(e.currentTarget);
    const el = box.current;
    const list = el?.querySelector<HTMLElement>('.bot-live-list');
    widthFrom.current = el ? { box: el.getBoundingClientRect().width, list: list?.getBoundingClientRect().width ?? 0 } : null;
    keepOpen(botId, !open);
    setOpen(!open);
  };
  useLayoutEffect(() => {
    const el = box.current;
    const from = widthFrom.current;
    widthFrom.current = null;
    if (!el || !from) return;
    widthMove.current?.stop();
    widthMove.current?.release();
    listFade.current?.cancel();
    listFade.current = null;
    if (!motionSafe) return;
    const list = el.querySelector<HTMLElement>('.bot-live-list');
    if (!open && list && typeof list.animate === 'function') {
      listFade.current = list.animate([{ opacity: 1 }, { opacity: 0 }], { duration: DURATION.exit * 1000, easing: cssEase(EASE_OUT), fill: 'forwards' });
    }
    const release = () => {
      el.style.width = '';
      el.style.overflow = '';
      if (list) list.style.width = '';
      widthMove.current = null;
    };
    let to: number;
    let listWidth = from.list;
    if (open) {
      // Laid out open by this commit: that is where it goes.
      to = el.getBoundingClientRect().width;
      listWidth = list?.getBoundingClientRect().width ?? 0;
    } else {
      // Shut, the bubble hugs its head; the list, still folding inside it,
      // would widen a measure of the box itself.
      const head = el.querySelector<HTMLElement>('.bot-live-head');
      if (!head) return;
      head.style.width = 'max-content';
      to = Math.min(from.box, head.getBoundingClientRect().width + el.offsetWidth - el.clientWidth);
      head.style.width = '';
    }
    if (Math.abs(to - from.box) < 1) return;
    if (list && listWidth > 0) list.style.width = `${listWidth}px`;
    el.style.overflow = 'hidden';
    el.style.width = `${from.box}px`;
    const write = (v: number) => { el.style.width = `${v}px`; };
    // Open lands on the spring's own end; a close holds the shut width until
    // the fold has taken the list away (`onClosed`), or the box would hug the
    // list for a frame.
    const controls = open
      ? animate(from.box, to, { ...SPRING_GROW, onUpdate: write, onComplete: release })
      : animate(from.box, to, { ...SPRING_SHRINK, onUpdate: write });
    widthMove.current = { stop: () => controls.stop(), release };
  }, [open, motionSafe]);
  useEffect(() => () => {
    widthMove.current?.stop();
    listFade.current?.cancel();
  }, []);

  const hasPlan = steps.length > 0;
  const { current, total } = planProgress(steps);
  // The step being worked, or once every step is done, the last of them.
  const at = current >= 0 ? current : total - 1;
  const stepText = hasPlan ? stepTitle(steps[at], at) : null;
  const working = t('bots:live.working');
  const label = waiting ? t('bots:live.waiting') : stepText ?? working;
  const position = hasPlan ? `${at + 1}/${total}` : null;
  // Hold one activity for the label and the character. A plan replaces
  // the label but the character still follows the work behind it.
  const naming = !hasPlan && !waiting;
  const step = useSteadyStep(
    waiting ? { text: '' }
      : activity ? { text: activity, ...(activity === 'think' ? { between: true as const } : {}) }
        : { text: 'working', idle: true },
    !waiting,
    BOT_LIVE_TIMING,
  );
  const doing = step.idle ? undefined : parseActivityKey(step.text);
  const named = doing ? activityLabel(doing, t) : working;
  const motion = React.useContext(BotMotionContext);
  const kind = busy ? 'message' : doing?.kind;
  useEffect(() => {
    if (latestTurn) return motion?.current?.onActivity(waiting ? undefined : kind);
  }, [motion, latestTurn, waiting, kind]);

  const glyph = waiting
    ? <Circle size={9} strokeWidth={2} aria-hidden className="shrink-0 text-(--color-text-quaternary)" />
    : <Loader size={12} className="shrink-0" style={{ color: 'var(--color-accent-primary)' }} />;
  const head = (
    <>
      {glyph}
      {naming ? (
        <span className="bot-live-label">
          {/* Each phrase, unseen, so the cell is as wide as the longest. */}
          {[...LABEL_KINDS.map((kind) => activityLabel({ kind }, t)), activityLabel({ kind: 'fetch', site: SAMPLE_SITE }, t)].map((phrase, i) => (
            <span key={i} className="bot-live-sizer" aria-hidden>{phrase}</span>
          ))}
          <SwapCell swapKey={named} className="bot-live-step" layerClassName="flex min-w-0 items-center">
            <span aria-hidden className="flex w-full min-w-0">
              <TextShimmer
                as="span"
                className="block min-w-0 truncate [--base-color:var(--color-text-tertiary)] [--base-gradient-color:var(--color-text-primary)]"
                duration={1.5}
              >
                {named}
              </TextShimmer>
            </span>
          </SwapCell>
        </span>
      ) : (
        <span className="min-w-0 flex-1 truncate">{label}</span>
      )}
      {(position || (since !== undefined && !waiting)) && (
        <span className="bot-live-meta" aria-hidden>
          {position}
          {position && since !== undefined && !waiting && ' · '}
          {since !== undefined && !waiting && <ElapsedClock startedAt={since} className={CLOCK_IN_META} />}
        </span>
      )}
      <FoldArrow open={open} className="size-3 bot-live-chevron" />
    </>
  );

  return (
    <div
      ref={box}
      className={cn('bot-live', open && 'bot-live-open')}
      data-bot-live=""
      style={{
        opacity: shown ? 1 : 0,
        transition: `opacity var(${shown ? '--motion-enter' : '--motion-exit'}) var(--ease-out)`,
      }}
      aria-hidden={!shown}
      inert={!shown}
    >
      {/* What a screen reader hears of the turn: with no plan the one word,
          since a phrase changing every few seconds would be read out each
          time. */}
      <span className="sr-only" role="status">{naming ? working : label}</span>
      <button
        type="button"
        className="bot-live-head"
        aria-expanded={open}
        aria-controls={listId}
        aria-label={hasPlan ? t('bots:live.planToggle', { step: label, current: at + 1, total }) : t('bots:live.steps.toggle', { label: naming ? working : label })}
        onClick={toggle}
      >
        {head}
      </button>
      <Disclosure
        open={open}
        id={listId}
        springs={BUBBLE_SPRINGS}
        onClosed={() => {
          listFade.current?.cancel();
          listFade.current = null;
          // Stopped first: a width spring still settling would write over the
          // width the release clears.
          widthMove.current?.stop();
          widthMove.current?.release();
        }}
      >
        <div className="bot-live-list">
          <BotLiveWork turn={turn} plan={steps} waiting={waiting} workOpen={workOpen} onToggleWork={onToggleWork} />
        </div>
      </Disclosure>
    </div>
  );
}
