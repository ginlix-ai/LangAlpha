import { useLayoutEffect, type RefObject } from 'react';
import { resolveScrollContent, resolveScrollViewport } from '../utils/scrollDom';

/** Styled in ChatAgent.css: not laid out, at the height it last had. */
const SKIPPED = 'data-layout-skipped';
const PER_FRAME = 4;

const topOf = (el: Element | undefined) => el?.getBoundingClientRect().top ?? 0;
const lay = (messages: Element[]) => messages.forEach((el) => el.removeAttribute(SKIPPED));

/**
 * Brings a cached chat back without laying all of it out first. `display: none`
 * drops the layout, and the whole transcript's was most of the wait on a click
 * back to a long chat. What is on screen is laid out before each paint, and the
 * rest a few messages a frame.
 *
 * Until then a message stands at its last height, which a change made off
 * screen, another width or a font can have left wrong. Laying it out above the
 * reader would move the text, so each step puts back what it moved: Safari does
 * not do so itself. That goes through `shift`, the scroll engine's, or the move
 * would read as the reader's own and could end the follow of a live reply.
 */
export function useCheapReturn(areaRef: RefObject<HTMLElement | null>, isActive: boolean, shift: (by: number) => void) {
  useLayoutEffect(() => {
    const scroller = resolveScrollViewport(areaRef.current);
    if (!scroller) return;
    const messages = [...resolveScrollContent(scroller).querySelectorAll('[data-message-id]')];
    if (!isActive) {
      for (const el of messages) el.setAttribute(SKIPPED, '');
      return;
    }

    // Read each time, since the window can get taller meanwhile.
    const onScreen = (el: Element) => {
      const view = scroller.getBoundingClientRect();
      const box = el.getBoundingClientRect();
      return box.bottom > view.top && box.top < view.bottom;
    };
    const skipped = () => messages.filter((el) => el.hasAttribute(SKIPPED));
    // Again until none is left: one laid out shorter brings the next into view.
    const layOnScreen = () => {
      for (let shown = skipped().filter(onScreen); shown.length; shown = skipped().filter(onScreen)) lay(shown);
    };

    let frame = 0;
    const next = () => {
      if (skipped().length) frame = requestAnimationFrame(step);
    };
    const step = () => {
      const reading = messages.find(onScreen);
      const was = topOf(reading);
      // From the end: a reader is nearly always nearer to it.
      lay(skipped().slice(-PER_FRAME));
      const moved = topOf(reading) - was;
      if (moved) shift(moved);
      layOnScreen();
      next();
    };
    layOnScreen();
    next();
    return () => cancelAnimationFrame(frame);
  }, [areaRef, isActive, shift]);
}
