import { useContext, useEffect, useRef, useState } from 'react';
import BreathingDot from '@/components/ui/breathing-dot';
import { motion } from '@/lib/framer';
import { DURATION, EASE_COLLAPSE } from '@/lib/motion';
import { TurnEndContext } from './turnEnd';

/** How long a turn must show no other sign of life before the mark fades back
 *  in. Longer than a token-cadence gap or the hand-over from one step to the
 *  next, shorter than a thinking pause. */
const QUIET_MS = 700;
/** The mark's row, which holds its height while the dot is faded out. */
const ROW_PX = 16;
/** The row closes in px (never from `auto`: an auto exit inside the chat
 *  scroller forces a layout a row short and clamps the scroll). */
const EXIT = { duration: DURATION.exit, ease: EASE_COLLAPSE };

/** Whether `busy` has stayed false for `ms`. Turns false the moment it holds. */
function useStillFor(busy: boolean, ms: number): boolean {
  const [still, setStill] = useState(!busy);
  if (busy && still) setStill(false);
  useEffect(() => {
    if (busy) return;
    const timer = setTimeout(() => setStill(true), ms);
    return () => clearTimeout(timer);
  }, [busy, ms]);
  return still;
}

/**
 * The mark under a running turn's last bubble, there for as long as the turn
 * runs. One live mark at a time: `busy` says the turn is showing another sign
 * of life, answer text typing out or a step in flight whose row or status line
 * carries the glyph and the shimmer. The dot fades out for it and back in once
 * the turn has been quiet for QUIET_MS, so a reply that pauses mid-paragraph or
 * a turn between two steps still reads as working, and the gaps between
 * bursts, or between a result and the next call, don't blink it. It fades
 * rather than unmounts, so its row stays and the transcript bottom does not
 * hop by a line on every pause. Drawn inside an AnimatePresence, which closes
 * the row when the turn ends.
 *
 * `gap` is the room above the dot, padding inside the row and not a margin:
 * content that renders zero-height (text still held back, a block with nothing
 * to show yet) lets a margin collapse out through the bubble's top, and the
 * bubble then jumps up as the first visible content lands.
 */
export function TurnLiveMark({ busy, gap }: { busy: boolean; gap: number }) {
  const quiet = useStillFor(busy, QUIET_MS);
  // Where the turn ends, for the jump pill (useTurnEndBelowView).
  const row = useRef<HTMLDivElement>(null);
  const setTurnEnd = useContext(TurnEndContext);
  useEffect(() => {
    const el = row.current;
    if (!el) return;
    setTurnEnd(el);
    // The next bubble's row may have taken over while this one closed.
    return () => setTurnEnd((current) => (current === el ? null : current));
  }, [setTurnEnd]);
  return (
    <motion.div
      ref={row}
      className="flex items-center"
      style={{
        opacity: quiet ? 1 : 0,
        transition: `opacity var(${quiet ? '--motion-enter' : '--motion-exit'}) var(--ease-out)`,
        height: ROW_PX + gap, paddingTop: gap, overflow: 'hidden',
      }}
      exit={{ height: 0, paddingTop: 0, opacity: 0, transition: EXIT }}
      aria-hidden={!quiet}
      data-testid="streaming-indicator"
      // What the welcome flow's pending mark becomes in its hand-off
      // (welcome/handoff.css), named only while that runs.
      data-handoff="agent"
    >
      {/* Centred on the steps' icon column, where the status line's glyph
          turns while a step runs. */}
      <BreathingDot className="ml-[9px]" />
    </motion.div>
  );
}
