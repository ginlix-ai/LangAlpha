import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { isPageUnseen } from '@/lib/pageVisibility';

/** Characters per second a message is released at when little is waiting. A
 *  reading pace that looks typed; a stream slower than this is never held back. */
export const PACED_BASE_CPS = 200;
/** Whatever has arrived is fully released this long after it arrived, so a
 *  long message sent in one burst never keeps the person waiting on a typist. */
export const PACED_DRAIN_SECONDS = 2.5;
/** How often the release advances. The typewriter downstream smooths between
 *  ticks, so this only has to be finer than a person can see. */
const TICK_MS = 40;

/**
 * Releases `text` from empty at a capped rate, for a message that arrives
 * live in one burst (the model sends a tool call's arguments in one chunk)
 * and would otherwise pop in whole. The typewriter downstream follows the
 * rate text arrives at, so a burst has no rate to follow.
 *
 * `active` is read once, at mount: a message that mounts already settled
 * (history, a reload, a replay) is returned whole, and one that mounts live
 * stays paced for its whole life, so the hand-over from written to landed
 * does not restart or cut it. The position is advanced from an interval, by
 * the time elapsed since the last tick, so a throttled or late timer only
 * releases more. A page unseen has no reader, so it releases the rest at once.
 *
 * If the text changes without extending what was released, the released
 * length carries over to the new text rather than typing it from zero.
 *
 * `pace` sets the base rate and the drain deadline, and `delayMs` holds the
 * first character back from mount, for a caller that opens room first.
 */
export interface PacedTextPace {
  baseCps?: number;
  drainSeconds?: number;
  delayMs?: number;
}

export function usePacedText(text: string, active: boolean, pace: PacedTextPace = {}): string {
  const { baseCps = PACED_BASE_CPS, drainSeconds = PACED_DRAIN_SECONDS, delayMs = 0 } = pace;
  const [live] = useState(active);
  // When release may begin: read once, at mount, so the compiled render never
  // reads the clock.
  const [startAt] = useState(() => (active && delayMs > 0 ? performance.now() + delayMs : 0));
  const [released, setReleased] = useState(live ? 0 : text.length);
  // The position keeps fractions between ticks, which state would round away.
  const position = useRef(released);
  // What has arrived, and the rate it is released at. Each arrival moves the
  // target without restarting the clock: text arriving faster than a tick
  // would otherwise reset the interval before it ever fired.
  const target = useRef({ length: 0, rate: baseCps });
  const timer = useRef<ReturnType<typeof setInterval> | null>(null);
  const length = text.length;
  // Text taken back lowers what is released with it, so text that grows again
  // is not shown up to the old length.
  if (live && released > length) setReleased(length);

  const stop = () => {
    if (timer.current !== null) clearInterval(timer.current);
    timer.current = null;
  };
  // Text that arrives unseen (a hidden page, or what one held back and
  // applies on its return, see lib/pageVisibility) was never watched
  // arriving: it is released at once. A layout effect, because the return
  // applies in a synchronous commit and only an update from here renders
  // before the first frame back paints.
  useLayoutEffect(() => {
    if (!live || !isPageUnseen() || position.current >= length) return;
    stop();
    position.current = length;
    setReleased(length);
  }, [live, length]);

  useEffect(() => {
    if (!live) return;
    if (position.current > length) position.current = length;
    // Fixed for this arrival, so the drain deadline holds instead of tailing
    // off the way a rate proportional to what is left would.
    target.current = { length, rate: Math.max(baseCps, (length - position.current) / drainSeconds) };
    if (position.current >= length || timer.current !== null) return;
    let last = Math.max(performance.now(), startAt);
    timer.current = setInterval(() => {
      const now = performance.now();
      const unseen = isPageUnseen();
      if (now < startAt && !unseen) return;
      const { length: end, rate } = target.current;
      position.current = unseen ? end : Math.min(end, position.current + (rate * Math.max(0, now - last)) / 1000);
      last = now;
      setReleased(Math.floor(position.current));
      if (position.current >= end) stop();
    }, TICK_MS);
  }, [live, length, baseCps, drainSeconds, startAt]);
  useEffect(() => stop, []);

  if (!live) return text;
  const end = Math.min(released, length);
  if (end >= length) return text;
  // Never cut a surrogate pair in half.
  const cut = end > 0 && text.charCodeAt(end - 1) >= 0xd800 && text.charCodeAt(end - 1) <= 0xdbff ? end - 1 : end;
  return text.slice(0, cut);
}
