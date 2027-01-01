import React, { useContext, useEffectEvent, useLayoutEffect, useRef, useState } from 'react';
import {
  animate,
  motion,
  PresenceContext,
  useMotionValue,
  usePresence,
  useReducedMotion,
  type AnimationPlaybackControls,
  type MotionValue,
} from '@/lib/framer';
import { DURATION, EASE_REVEAL, SPRING_FOLD, SPRING_SNAPPY, TWEEN } from '@/lib/motion';
import { isPageUnseen } from '@/lib/pageVisibility';
import { ROW_FOLD } from './liveZoneTiming';
import { CardCallsContext } from './cardCalls';
import { CountToggleContext, type PanelRow } from './countToggle';
import { rowContent } from './rowContent';

/**
 * Enter/exit wrapper for the live-zone rows that never hands framer `auto`.
 *
 * framer cannot tween from `auto`: to resolve the exit keyframes it jumps the
 * row's inline height to 0, forces a layout, measures, then restores. During
 * that one forced layout the transcript is a whole row shorter, Chromium
 * clamps the chat scroll container's scrollTop to the shorter content, and the
 * clamp survives the restore, so the view jumps up at the first frame of every
 * fold of a tall row. framer only guards the window scroll, not an inner
 * scroller. Measuring the content ourselves keeps every keyframe in px.
 *
 * Growth is written to the box at the commit that caused it, from a
 * MutationObserver, which runs in the microtask after React's DOM writes and
 * ahead of the frame's ResizeObserver pass. A height that went through React
 * state and framer's frameloop lands one frame after the content did, and
 * that frame paints the new line clipped to half its glyphs. Writing it from
 * this row's own ResizeObserver instead is also a frame late for the follow:
 * the transcript's observer sits above this one, so a size it is handed from
 * a deeper callback is delivered on the next pass, with a loop error on every
 * growth frame. A fold inside the row writes its height to its own style, so
 * the same observer watches for that. The ResizeObserver stays for growth that
 * is not a mutation (fonts, images).
 *
 * Only the live zone folds while the follow is pinning the reader to the end,
 * which is where the clamp shows; panels the reader opens and closes by hand
 * elsewhere in the transcript still animate `auto` and are a follow-up.
 *
 * The box opens first and the content then rises into it, a few px as it
 * fades in, once the box is open; leaving, the content fades and lifts
 * while the box holds, and the box closes after. A box that opened over
 * content already showing drew the top of every glyph first and cut them off
 * at the bottom, a blind unrolling down the page, and closed the same way back.
 *
 * The content moves on the browser's own animation engine, as framer runs the
 * row's fade beside it, so both play on through a commit that holds the page
 * up. Only the box, which the scroll follows, is written frame by frame.
 *
 * A row that arrives in the place of others (`over`: the count, as the steps it
 * counts fold away) comes in over them as they fade, and its box opens on the
 * clock theirs close on. Opened first, it pushed everything below down by its
 * own height, and their closing then pulled it back up.
 *
 * Rows the reader's own toggle of the count brings or sends away are the
 * exception (`countToggle.ts`): they fold together as one panel, which writes
 * each row's height while it runs, and the step on the status line changes
 * rows with no entrance or exit at all.
 */

/** How long a row counts as entering. Its enter spring keeps retargeting to
 *  whatever the content becomes in that window, so a tool row whose label
 *  fills in over its first frames still glides in instead of snapping. */
const ENTER_MS = 500;
/** A row opening from rest. A tween and not the live rows' spring, whose tail
 *  went on moving everything below for 200ms after it looked done: this is as
 *  fast through the first half and then arrives. */
const OPEN = { duration: DURATION.fold, ease: EASE_REVEAL };
/** Half the former `space-y-2` on each side, so row-to-row spacing stays
 *  0.5rem and tracks --app-font-scale; the gap closes with the row's height. */
const ROW_GAP = '0.25rem';
const FADE_IN = TWEEN.quick;
/** A gap opening is a small thing arriving; one closing folds, as the row
 *  leaving beside it does. */
const GAP_OPEN = TWEEN.quick;
const GAP_CLOSE = ROW_FOLD;
/** The fade leaves on the exit's clock, and the box closes on the fold's once
 *  the content has gone from it. A live row clearing out takes the curve every
 *  exit takes: a leaving row should not draw the eye. */
const LEAVE = { opacity: TWEEN.exit, height: { ...ROW_FOLD, delay: DURATION.exit } };
/** How much of the box may be left to open when the content comes in, in px.
 *  The box takes that last step at once, so nothing moves under content that
 *  is on screen, even when the page is held up as it arrives. */
const OPEN_ENOUGH_PX = 1;

/** Both writes are needed: the style write is what paints this frame (framer
 *  applies a jumped value on its own next frame), and the jump is what stops
 *  that frame from writing the old value back, or a spring still running. */
function writeHeight(value: MotionValue<number>, box: HTMLElement, px: number) {
  value.jump(px);
  box.style.height = `${px}px`;
}

/** How a row comes or goes: on its own entrance and exit, by a step changing
 *  rows, or with the panel the reader's toggle folds. */
type Passage = 'own' | 'row' | 'panel';

/** What the effects ask of the row's height and content, which the first one
 *  owns. */
interface RowMotion {
  /** The rows it was taking the place of are coming back under it, or leaving
   *  again before they had: it joins their panel, whose top it is, so its
   *  space is there before they are. */
  giveBack: () => void;
  settle: (reenter?: boolean) => void;
  /** The content lifting out as the row leaves on its own. */
  lift: () => void;
  /** Joins the panel the toggle folds, opening or shutting. */
  fold: (opening: boolean) => void;
  /** Draws, from this commit, a step another row of `stepHeight` px drew. */
  takeStep: (stepHeight: number | null) => void;
  /** Takes the row back from the panel. */
  unfold: () => void;
}

const AT_REST: RowMotion = { giveBack: () => {}, settle: () => {}, lift: () => {}, fold: () => {}, takeStep: () => {}, unfold: () => {} };

function paddingOf(el: HTMLElement): { top: number; bottom: number } {
  const style = getComputedStyle(el);
  return { top: parseFloat(style.paddingTop) || 0, bottom: parseFloat(style.paddingBottom) || 0 };
}

interface LiveRowProps {
  /** Target opacity while present; the row exits to 0 on its own. */
  opacity?: number;
  /** Applied to a content box inside the measured one, so a padding class
   *  here is honoured and counted in the row's height. The outer box is
   *  border-box: padding there would desynchronise it from the measurement. */
  className?: string;
  /** Vertical breathing room measured with the row, so it unfolds and folds
   *  with it. `gapBottom` defaults to `gap`, and the two are separate because
   *  the timeline needs an inset above a summary and none anywhere else: the
   *  segment spacing around the block owns the gap on the outside. */
  gap?: string;
  gapBottom?: string;
  /** The tool calls the row draws: the one whose card lands takes over the
   *  row's place (`CardArrivals` finds the row by them). */
  calls?: readonly string[];
  /** The steps the row draws, by row key, which makes it a row of the count
   *  (`CountToggleContext`) and names it for the toggle to find. */
  steps?: readonly string[];
  /** The list under the row, whose rows it takes the place of when it arrives
   *  in the commit they leave. */
  over?: React.RefObject<HTMLElement | null>;
  children: React.ReactNode;
}

/** Whether rows of `list` are folding away. AnimatePresence has made them
 *  inert by the time a layout effect reads this; one that went to a card gave
 *  up its space already. */
const hasLeaving = (list: HTMLElement | null | undefined) =>
  [...(list?.children ?? [])].some((row) => row.hasAttribute('inert') && !row.hasAttribute('data-handed-over'));

export function LiveRow({ opacity = 1, className, gap = ROW_GAP, gapBottom = gap, calls, steps, over, children }: LiveRowProps) {
  const outerRef = useRef<HTMLDivElement>(null);
  const innerRef = useRef<HTMLDivElement>(null);
  const height = useMotionValue(0);
  // The exit owns the height once presence is gone: a settle that touched it
  // then would stop framer's exit animation, whose completion is what
  // AnimatePresence waits on to unmount the row, and the row would stay
  // mounted at opacity 0 for good. Presence is read from the nearest
  // AnimatePresence only: one wrapped around the whole live zone would not
  // reach here (framer propagates an outer exit only on request).
  // The row says when it may be removed as well as the box's own exit: a
  // panel closing takes as long as its height asks, which no exit transition
  // written at render can know.
  const [isPresent, safeToRemove] = usePresence();
  const letGo = useEffectEvent(() => safeToRemove?.());
  const readPresent = useEffectEvent(() => isPresent);
  const wasPresentRef = useRef(isPresent);
  const reduceMotion = useReducedMotion();
  const readReduceMotion = useEffectEvent(() => reduceMotion);
  // What the reader's toggle of the count does with the row, in the commit of
  // the toggle. A step the status line names is on screen open or shut, so
  // the row taking it over is there at once and the one giving it up is gone
  // at once; every other row of the count moves with the panel.
  const toggle = useContext(CountToggleContext);
  const toggled: Passage = !toggle || !steps ? 'own'
    : toggle.step !== null && steps.includes(toggle.step) ? 'row'
    : reduceMotion ? 'own' : 'panel';
  const readToggled = useEffectEvent(() => toggled);
  const readLeaving = useEffectEvent(() => hasLeaving(over?.current));
  const readStepHeight = useEffectEvent(() => toggle?.stepHeight ?? null);
  const joinPanel = useEffectEvent((row: PanelRow) => toggle?.panel.join(row));
  // How the row arrived, for its first layout only. A row already there when
  // its AnimatePresence first rendered (a reload mid-run, a tab return) opens
  // settled, as `initial={false}` asks, and so does one nobody saw arrive.
  const presence = useContext(PresenceContext);
  const [quietStart] = useState(() => presence?.initial === false || isPageUnseen());
  const arrivalRef = useRef<{ by: Passage | 'settled'; stepHeight: number | null }>({
    by: toggled !== 'own' ? toggled : quietStart ? 'settled' : 'own',
    stepHeight: toggle?.stepHeight ?? null,
  });
  // Leaving because its call landed as a card. The card's box takes the
  // row's space in the commit it lands and shows the row fading there, so the
  // row gives its height up at once: folding it as well would move the page
  // by the row twice. Read on the exit's own render, which is the first one
  // to see the card, and marked on the row for the card to find. Decided
  // there once: a row already folding when its card lands keeps folding in
  // its own place, and is not the place the card takes. The toggle is read
  // on that render too: the block names it for the one commit.
  const cardCalls = useContext(CardCallsContext);
  const leavingBy: Passage | 'card' = calls?.some((id) => cardCalls.has(id)) ? 'card' : toggled;
  const [leftBy, setLeftBy] = useState<typeof leavingBy | null>(null);
  if (!isPresent && leftBy === null) setLeftBy(leavingBy);
  if (isPresent && leftBy !== null) setLeftBy(null);
  const goneBy = isPresent ? null : (leftBy ?? leavingBy);
  const readGoneBy = useEffectEvent(() => goneBy);
  const motionRef = useRef<RowMotion>(AT_REST);
  // The gap on screen, in px, which mid-tween is neither the old prop nor the new.
  const gapPxRef = useRef<{ top: number; bottom: number } | null>(null);

  useLayoutEffect(() => {
    const outer = outerRef.current;
    const inner = innerRef.current;
    if (!outer || !inner) return;
    const arrival = arrivalRef.current;
    arrivalRef.current = { by: 'settled', stepHeight: null };
    // In a view that is display:none there is nothing to play it to, then or
    // once the view is shown.
    const arrives = arrival.by === 'own' && inner.getClientRects().length > 0;
    let mountedAt = arrives ? performance.now() : -Infinity;
    let target = 0;
    let running: AnimationPlaybackControls | null = null;
    const content = rowContent(inner);
    // A step taken over from a row of another height: the box is easing from
    // that height to this row's own, the content held at the middle of it,
    // where both rows draw the step.
    let easingIn = false;
    // How much of its box a row taking others' place has, while it opens over
    // them. A share and not a height, so a row that grows meanwhile stays on
    // the clock the others leave on.
    let share: number | null = null;
    const endTakeOver = () => {
      if (share === null) return;
      share = null;
      running?.stop();
      running = null;
      outer.style.overflow = 'hidden';
    };
    // Whatever the row was doing on its own stops where a toggle takes it from.
    const halt = () => {
      endTakeOver();
      running?.stop();
      running = null;
      content.rest();
      easingIn = false;
      inner.style.transform = '';
    };
    // The content comes in once the box is open, so no frame clips it.
    const unwatch = height.on('change', (h) => {
      if (content.held && readPresent() && h >= target - OPEN_ENOUGH_PX) {
        content.riseIn();
        running?.stop();
        running = null;
        writeHeight(height, outer, target);
      }
      if (easingIn && readPresent()) {
        easingIn = h !== target;
        inner.style.transform = easingIn ? `translateY(${(h - target) / 2}px)` : '';
      }
    });
    // The panel the reader's toggle folds, while it is writing the height.
    let panelRow: PanelRow | null = null;
    const settle = (reenter = false, animateShrink = false) => {
      if (!readPresent() || panelRow) return;
      // No boxes at all: the view holding this row is display:none (a cached
      // background thread that keeps streaming). Its content is still there;
      // measuring it as 0 would fold every row and clamp the scroll on return.
      if (inner.getClientRects().length === 0) {
        // Back where nobody sees it: it has nothing to play, and no height
        // until the view is shown, whatever its exit had got to.
        if (reenter) {
          running?.stop();
          running = null;
          content.rest();
          mountedAt = -Infinity;
          target = NaN;
        }
        return;
      }
      const next = inner.getBoundingClientRect().height;
      if (next === target && !reenter) return;
      const shrink = next < target;
      target = next;
      if (share !== null) return writeHeight(height, outer, target * share);
      running?.stop();
      running = null;
      // A re-entry mid-exit starts from wherever the exit tween stopped, so
      // it unfolds like an entry rather than popping open.
      if (reenter) mountedAt = performance.now();
      // Animate discrete DOM changes, but follow measured resizing directly:
      // a nested disclosure already animates its height. Starting another
      // spring on every resize leaves an empty row trailing that collapse.
      const entering = performance.now() - mountedAt < ENTER_MS;
      if (!readReduceMotion() && ((shrink && animateShrink) || entering)) {
        const from = height.get();
        if (from < next - OPEN_ENOUGH_PX) {
          if (reenter) content.hold();
        } else if (content.held) content.riseIn();
        else if (reenter) content.turnBack();
        // Opening from rest, or turned round, it opens afresh; a box already
        // on its way keeps the velocity it has, which framer carries over.
        const opens = next > from && (reenter || height.getVelocity() === 0);
        running = animate(height, next, opens ? OPEN : SPRING_SNAPPY);
        return;
      }
      writeHeight(height, outer, next);
      if (content.held || reenter) content.rest();
    };
    const unfold = () => {
      endTakeOver();
      if (!panelRow) return;
      panelRow = null;
      // Whatever the panel had dimmed the content to.
      inner.style.opacity = '';
    };
    const fold = (opening: boolean) => {
      // A row already moving, on its own or in a panel, joins as it is, as dim
      // as it had got.
      const dimmed = Number(getComputedStyle(inner).opacity || 1);
      halt();
      inner.style.opacity = dimmed < 1 ? `${dimmed}` : '';
      const own = inner.getBoundingClientRect().height;
      if (opening) target = own;
      const row: PanelRow = {
        box: outer,
        opening,
        from: height.get(),
        to: opening ? own : 0,
        shown: dimmed,
        paint: (h, opacity) => {
          if (panelRow !== row) return;
          writeHeight(height, outer, h);
          inner.style.opacity = opacity < 1 ? `${opacity}` : '';
        },
        land: () => {
          if (panelRow !== row) return;
          panelRow = null;
          if (!opening) return letGo();
          // Whole, though the next toggle may have cut the panel short.
          inner.style.opacity = '';
          target = row.to;
          writeHeight(height, outer, target);
          settle();
        },
      };
      panelRow = row;
      joinPanel(row);
    };
    const takeStep = (stepHeight: number | null) => {
      unfold();
      halt();
      inner.style.opacity = '';
      mountedAt = -Infinity;
      // A view that is display:none measures nothing: the row settles when shown.
      if (inner.getClientRects().length === 0) return;
      const own = inner.getBoundingClientRect().height;
      target = own;
      easingIn = stepHeight !== null && Math.abs(stepHeight - own) >= 0.5 && !readReduceMotion();
      if (stepHeight === null || !easingIn) return writeHeight(height, outer, own);
      writeHeight(height, outer, stepHeight);
      inner.style.transform = `translateY(${(stepHeight - own) / 2}px)`;
      // The fold's spring, which the rows the toggle unfolds over it open on:
      // the step moves by the sum of the two, on one curve.
      running = animate(height, own, SPRING_FOLD);
    };
    const lift = () => {
      if (!readReduceMotion()) content.lift();
    };
    const giveBack = () => {
      if (share !== null || panelRow) fold(true);
    };
    motionRef.current = { giveBack, settle, lift, fold, takeStep, unfold };

    /** Arrives over the rows leaving under it, trading heights with them. */
    const takeOver = () => {
      target = inner.getBoundingClientRect().height;
      share = 0;
      outer.style.overflow = 'visible';
      content.riseIn();
      running = animate(0, 1, {
        ...LEAVE.height,
        onUpdate: (p) => {
          if (share === null) return;
          share = p;
          writeHeight(height, outer, target * p);
        },
        onComplete: endTakeOver,
      });
    };

    if (arrival.by === 'panel') fold(true);
    else if (arrival.by === 'row') takeStep(arrival.stepHeight);
    else if (arrives && !readReduceMotion() && readLeaving()) takeOver();
    else {
      if (arrives) content.hold();
      settle();
    }
    const mo = new MutationObserver((records) => {
      const changed = records.some((record) => record.type !== 'attributes');
      if (changed || records.some((record) => (record.target as Element).hasAttribute('data-fold-panel'))) settle(false, changed);
    });
    mo.observe(inner, { childList: true, characterData: true, subtree: true, attributeFilter: ['style'] });
    const ro = new ResizeObserver(() => settle());
    ro.observe(inner);
    return () => {
      mo.disconnect();
      ro.disconnect();
      running?.stop();
      unwatch();
      unfold();
      content.rest();
    };
  }, [height]);

  // Before the block starts the panel, which its own layout effect does.
  useLayoutEffect(() => {
    if (toggle && readToggled() === 'own') motionRef.current.giveBack();
  }, [toggle]);

  // A gap that changes (the summary arriving above the first row, the first
  // row leaving so the next one is first) tweens in px, and every frame of it
  // re-measures the row and writes its height in the same frame. A CSS
  // transition on the padding was seen by neither observer (a style change is
  // no mutation, and padding is outside the observed content box), so the
  // padding grew under a box that stayed put and clipped the row's bottom.
  useLayoutEffect(() => {
    const inner = innerRef.current;
    if (!inner) return;
    const from = gapPxRef.current;
    const to = paddingOf(inner);
    gapPxRef.current = to;
    if (!from || (from.top === to.top && from.bottom === to.bottom)) return;
    if (readReduceMotion() || !readPresent()) { motionRef.current.settle(); return; }
    inner.style.paddingTop = `${from.top}px`;
    inner.style.paddingBottom = `${from.bottom}px`;
    const grows = to.top + to.bottom > from.top + from.bottom;
    // A stopped tween ticks once more as it stops, after React has written
    // the next gap: that tick, or the landing it may reach, would write this
    // leg's padding over it, and the next leg would start and end there.
    let stopped = false;
    const controls = animate(0, 1, {
      ...(grows ? GAP_OPEN : GAP_CLOSE),
      onUpdate: (p) => {
        if (stopped) return;
        const now = { top: from.top + (to.top - from.top) * p, bottom: from.bottom + (to.bottom - from.bottom) * p };
        gapPxRef.current = now;
        inner.style.paddingTop = `${now.top}px`;
        inner.style.paddingBottom = `${now.bottom}px`;
        motionRef.current.settle();
      },
      // Back to the props' own units, so a rem gap keeps tracking the font scale.
      onComplete: () => {
        if (stopped) return;
        inner.style.paddingTop = gap;
        inner.style.paddingBottom = gapBottom;
        motionRef.current.settle();
      },
    });
    return () => {
      stopped = true;
      controls.stop();
    };
  }, [gap, gapBottom]);

  useLayoutEffect(() => {
    const outer = outerRef.current;
    const row = motionRef.current;
    if (isPresent && !wasPresentRef.current) {
      // Back by a toggle while the last one's fold still held it in the list:
      // it reopens with the panel from where it had got to, or takes its step
      // back as it would arriving.
      const by = readToggled();
      if (by === 'panel') {
        row.fold(true);
      } else if (by === 'row') {
        row.takeStep(readStepHeight());
      } else {
        // A row that re-enters mid-exit keeps whatever height the exit had
        // reached: framer stops the tween where it is and has no px target to
        // return to. Re-measure and reopen it.
        row.unfold();
        row.settle(true);
      }
    }
    if (!isPresent && wasPresentRef.current && outer) {
      const by = readGoneBy();
      if (by === 'panel') {
        // The panel lets the row go when it lands.
        row.fold(false);
      } else {
        row.unfold();
        // To a card or another row, gone in this commit, so the card measures
        // the list without it: framer writes the row's values back from a
        // microtask after every render, and its instant exit only lands on
        // the next frame.
        if (by === 'own') row.lift();
        else writeHeight(height, outer, 0);
        // The box's own exit is what holds the row from here.
        letGo();
      }
    }
    wasPresentRef.current = isPresent;
  }, [isPresent, height]);

  return (
    <motion.div
      ref={outerRef}
      // Read at mount only: a row the toggle brings has no entrance of its own.
      initial={toggled === 'own' ? { opacity: 0 } : false}
      animate={{ opacity }}
      // A row the toggle sends away keeps its opacity: the panel dims it, and
      // one giving up its step is shut in the same commit and may be back
      // with the next toggle, with no fade to wait on.
      exit={goneBy === 'panel' || goneBy === 'row'
        ? { opacity, transition: { duration: 0 } }
        : { opacity: 0, height: 0, transition: reduceMotion || goneBy === 'card' ? { duration: 0 } : LEAVE }}
      transition={FADE_IN}
      style={{ height, overflow: 'hidden' }}
      data-call-row={calls?.length ? calls.join(' ') : undefined}
      data-step-row={steps?.length ? steps.join(' ') : undefined}
      data-handed-over={goneBy === 'card' ? '' : undefined}
    >
      <div ref={innerRef} style={{ paddingTop: gap, paddingBottom: gapBottom }}>
        <div className={className}>{children}</div>
      </div>
    </motion.div>
  );
}
