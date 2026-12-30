import { cssEase, DURATION, EASE_OUT } from '@/lib/motion';
import { isPageUnseen } from '@/lib/pageVisibility';
import { playEntrance } from './transcriptMotion';

/** How far a row's content rises in and lifts out. A card taking a row's place
 *  moves the same way. */
export const RISE_IN_PX = 4;
export const RISE_OUT_PX = 3;

/**
 * The content of a live row, which comes and goes inside the box LiveRow opens
 * and closes. It is held out of sight until the box is open, on its way in or
 * out, or at rest. It moves on the browser's own engine, so it plays on through
 * a commit that holds the page up, and whatever stops it leaves nothing behind.
 */
export function rowContent(el: HTMLElement) {
  let held = false;
  let cancel = () => {};
  const rest = () => {
    cancel();
    cancel = () => {};
    if (!held) return;
    held = false;
    el.style.opacity = '';
    el.style.transform = '';
  };
  /** From where it has got to, so a row turned round mid-move turns there. */
  const carryOn = (to: { opacity?: string; transform: string }, seconds: number, fill: FillMode) => {
    const { opacity, transform } = getComputedStyle(el);
    rest();
    if (isPageUnseen() || typeof el.animate !== 'function') return;
    const move = el.animate([{ opacity, transform }, { opacity, ...to }], { duration: seconds * 1000, easing: cssEase(EASE_OUT), fill });
    cancel = () => move.cancel();
  };
  return {
    /** Whether it is waiting for the box. */
    get held() { return held; },
    hold() {
      rest();
      held = true;
      el.style.opacity = '0';
      el.style.transform = `translateY(${RISE_IN_PX}px)`;
    },
    riseIn() {
      rest();
      cancel = playEntrance(el, RISE_IN_PX, 0, DURATION.quick);
    },
    /** Leaving. What still waits for the box is not there to lift, and goes on
     *  waiting in case the row comes back. */
    lift() {
      if (!held) carryOn({ transform: `translateY(${-RISE_OUT_PX}px)` }, DURATION.exit, 'forwards');
    },
    /** Back while it lifted, into a box still open. */
    turnBack() {
      carryOn({ opacity: '1', transform: 'none' }, DURATION.quick, 'none');
    },
    /** In place at once. */
    rest,
  };
}
