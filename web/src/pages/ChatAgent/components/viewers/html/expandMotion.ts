import { DURATION, EASE_OUT, cssEase } from '@/lib/motion';
import { prefersReducedMotion } from '@/lib/reducedMotion';

/**
 * How a widget's expanded view opens and closes: the widget grows from where it
 * sits in the chat into the dialog and shrinks back to it, a FLIP on the frame's
 * box (`transform` only), while the dialog's surface and toolbar fade in around
 * it. Where that would travel from or to somewhere the person cannot see, it
 * fades instead.
 */

/** Whether `rect` sits whole in the viewport, so a flight to or from it is seen. */
function wholeOnScreen(rect: DOMRect): boolean {
  return rect.width > 0 && rect.height > 0
    && rect.top >= 0 && rect.left >= 0
    && rect.bottom <= window.innerHeight && rect.right <= window.innerWidth;
}

/** The transform (origin top left) that lays `box` over `target`. */
function flip(target: DOMRect, box: DOMRect): string {
  const sx = target.width / box.width;
  const sy = target.height / box.height;
  return `translate(${target.left - box.left}px, ${target.top - box.top}px) scale(${sx}, ${sy})`;
}

const ms = (seconds: number) => seconds * 1000;
const FADE_IN: Keyframe[] = [{ opacity: 0 }, { opacity: 1 }];
const FADE_OUT: Keyframe[] = [{ opacity: 1 }, { opacity: 0 }];

export interface ExpandParts {
  /** The dialog element. */
  content: HTMLElement;
  /** The frame's box inside it, which travels. */
  stage: HTMLElement;
  /** What fades in around the frame: the surface, the toolbar, the close button. */
  chrome: HTMLElement[];
  /** The dialog's backdrop. */
  backdrop: HTMLElement | null;
}

export interface ExpandRun {
  /** Plays the close; `done` runs once it has (the dialog may then unmount). */
  close(origin: HTMLElement | null, done: () => void): void;
  /** Stops whatever is running, leaving the dialog as it rests open. */
  cancel(): void;
}

/**
 * Opens: the frame travels from `origin` (the widget in the chat) to where it
 * rests in the dialog. `travel` false fades instead, as a widget that scrolls in
 * the dialog does: its box is taller than the dialog shows.
 */
export function playExpand(parts: ExpandParts, origin: HTMLElement | null, travel: boolean): ExpandRun {
  const { content, stage, chrome, backdrop } = parts;
  if (typeof content.animate !== 'function') {
    return { close: (_back, done) => done(), cancel: () => {} };
  }
  const running: Animation[] = [];
  const play = (el: Element, keyframes: Keyframe[], duration: number, fill: FillMode = 'none') => {
    const anim = el.animate(keyframes, { duration, easing: cssEase(EASE_OUT), fill });
    running.push(anim);
    return anim;
  };
  const viewport = `${window.innerWidth}x${window.innerHeight}`;
  const from = origin?.getBoundingClientRect();
  const reduced = prefersReducedMotion();

  let closing = false;
  if (travel && !reduced && from && wholeOnScreen(from)) {
    content.setAttribute('data-moving', '');
    const grow = play(stage, [{ transform: flip(from, stage.getBoundingClientRect()) }, { transform: 'none' }], ms(DURATION.enter));
    for (const el of chrome) play(el, FADE_IN, ms(DURATION.enter));
    grow.finished.then(() => {
      if (!closing) content.removeAttribute('data-moving');
    }, () => {});
  } else {
    play(content, FADE_IN, ms(reduced ? DURATION.quick : DURATION.enter));
  }
  return {
    close(back, done) {
      if (closing) return;
      closing = true;
      // Asked to close while still opening: the same way back, from where it
      // has got to, held at its start so nothing shows at rest before the
      // dialog goes.
      const opening = running.filter((anim) => anim.playState === 'running');
      if (opening.length) {
        const left = Math.max(...opening.map((anim) => Number(anim.currentTime) || 0));
        for (const anim of opening) {
          anim.effect?.updateTiming({ fill: 'both' });
          anim.reverse();
        }
        if (backdrop) play(backdrop, FADE_OUT, left, 'forwards');
        Promise.all(opening.map((anim) => anim.finished)).then(done, done);
        return;
      }
      for (const anim of running) anim.cancel();
      running.length = 0;
      const to = back?.getBoundingClientRect();
      const box = stage.getBoundingClientRect();
      const resized = `${window.innerWidth}x${window.innerHeight}` !== viewport;
      if (travel && !prefersReducedMotion() && to && wholeOnScreen(to) && !resized) {
        content.setAttribute('data-moving', '');
        const shrink = play(stage, [{ transform: 'none' }, { transform: flip(to, box) }], ms(DURATION.fold), 'forwards');
        for (const el of chrome) play(el, FADE_OUT, ms(DURATION.exit), 'forwards');
        if (backdrop) play(backdrop, FADE_OUT, ms(DURATION.fold), 'forwards');
        shrink.finished.then(done, done);
      } else {
        const fade = play(content, FADE_OUT, ms(DURATION.exit), 'forwards');
        if (backdrop) play(backdrop, FADE_OUT, ms(DURATION.exit), 'forwards');
        fade.finished.then(done, done);
      }
    },
    cancel() {
      for (const anim of running) anim.cancel();
      running.length = 0;
      content.removeAttribute('data-moving');
    },
  };
}
