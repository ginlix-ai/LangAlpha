const SCROLL_IDLE_MS = 900;

/** Scroll doesn't bubble. Capture it once for the whole app, including menus
 *  in portals, and only touch the DOM at the start and end of each scroll. */
export function trackScrollbars() {
  const timers = new Map<Element, number>();
  const reveal = (event: Event) => {
    const el = event.target === document ? document.documentElement : event.target;
    if (!(el instanceof Element)) return;

    const previous = timers.get(el);
    if (previous === undefined) el.setAttribute('data-scroll-active', '');
    else window.clearTimeout(previous);
    timers.set(el, window.setTimeout(() => {
      timers.delete(el);
      el.removeAttribute('data-scroll-active');
    }, SCROLL_IDLE_MS));
  };
  document.addEventListener('scroll', reveal, { capture: true, passive: true });
  return () => {
    document.removeEventListener('scroll', reveal, true);
    for (const [el, timer] of timers) {
      window.clearTimeout(timer);
      el.removeAttribute('data-scroll-active');
    }
    timers.clear();
  };
}
