import { useEffect, useRef, type ReactNode } from 'react';
import './composerGround.css';

/**
 * The composer and the line under it, on the page's ground: composerGround.css
 * paints it on the composer's home from this box's top edge down, so the
 * transcript stops at the card instead of reading through the bar. The rows
 * above stay over the transcript.
 *
 * The ground's height and the scrollbar gutter it leaves are published on the
 * home. The gutter is the scroller's, so the scroller is watched too: it
 * grows a scrollbar when the transcript first overflows, and loses it when the
 * scrollbar is hidden, with nothing about the composer changing.
 */
export function ComposerGround({ home, scroller, docked, children }: {
  /** The composer's home in the chat (`.composer-home`), which paints it. */
  home: () => HTMLElement | null;
  /** The transcript's scrolling element. */
  scroller: () => HTMLElement | null;
  /** At a file's foot there is no ground: the chat is out of view. */
  docked: boolean;
  children: ReactNode;
}) {
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const ground = ref.current;
    const root = home();
    if (!ground || !root) return;
    const clear = () => {
      root.style.removeProperty('--composer-ground-h');
      root.style.removeProperty('--composer-ground-gutter');
    };
    if (docked) {
      clear();
      return;
    }
    let watched: HTMLElement | null = null;
    const ro = new ResizeObserver(() => publish());
    const publish = () => {
      // A cached thread view is display:none and measures 0; it keeps the
      // last reading, as --composer-h does, so it comes back drawn right.
      if (!root.offsetHeight) return;
      const height = root.getBoundingClientRect().bottom - ground.getBoundingClientRect().top;
      root.style.setProperty('--composer-ground-h', `${Math.max(0, height)}px`);
      // Looked up on each reading: the transcript's element can be replaced
      // while this box stays.
      const view = scroller();
      if (view !== watched) {
        if (watched) ro.unobserve(watched);
        if (view) ro.observe(view);
        watched = view;
      }
      const gutter = view ? view.offsetWidth - view.clientWidth : 0;
      root.style.setProperty('--composer-ground-gutter', `${Math.max(0, gutter)}px`);
    };
    ro.observe(ground);
    // Rows under the ground (the reconnecting chip) move its top edge
    // without changing its size.
    ro.observe(root);
    publish();
    return () => {
      ro.disconnect();
      clear();
    };
  }, [home, scroller, docked]);

  return <div ref={ref}>{children}</div>;
}
