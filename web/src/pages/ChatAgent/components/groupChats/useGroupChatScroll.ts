/**
 * How a group chat's message list scrolls. It opens at its newest message.
 * Scrolled near its top, the older page is read and joined on above without
 * moving what is on screen. A new message keeps a reader who was at the
 * bottom there (and always the sender of it); one scrolled up is told how
 * many came, on the jump-to-latest pill, instead of being moved.
 */
import { useCallback, useEffect, useLayoutEffect, useRef, useState, type RefObject } from 'react';
import { movesView } from '../chatView/streamFollow';

/** Within this of the bottom counts as at it. */
const AT_BOTTOM_PX = 48;
/** Within this of the top reads the older page. */
const NEAR_TOP_PX = 320;
/** Scrolled up this far shows the pill. */
const PILL_PX = 240;

/** The first message whose top is in view, else the one that fills it, and
 *  where on screen its top is. */
function messageInView(el: HTMLElement): { message: Element; top: number } | null {
  const { top: edge, bottom } = el.getBoundingClientRect();
  let over: { message: Element; top: number } | null = null;
  for (const message of el.querySelectorAll('[data-post-id]')) {
    const { top } = message.getBoundingClientRect();
    if (top >= edge) return top < bottom || !over ? { message, top } : over;
    over = { message, top };
  }
  return over;
}

/** Finds the words to scroll to in a message. Asked each time: what draws late
 *  (a diagram, coloured code) puts new text in place of the old. */
type Words = () => Range | null;

/** Where the list scrolls to for a message in the middle of what the composer
 *  leaves in view, or one too long for that where `words` of it are. */
function placeOf(el: HTMLElement, row: HTMLElement, words?: Words): number {
  const shown = el.clientHeight - (parseFloat(getComputedStyle(el).scrollPaddingBottom) || 0);
  const { top, height } = row.getBoundingClientRect();
  const at = height > el.clientHeight / 2 ? words?.() : null;
  const under = at
    ? at.getBoundingClientRect().top - el.clientHeight / 3
    : top - (shown - height) / 2;
  const to = el.scrollTop + under - el.getBoundingClientRect().top;
  return Math.max(0, Math.min(to, el.scrollHeight - el.clientHeight));
}

export function useGroupChatScroll({ scrollRef, contentRef, firstKey, lastKey, lastMine, count, hasMore, loadingOlder, loadOlder, active }: {
  scrollRef: RefObject<HTMLDivElement | null>;
  contentRef: RefObject<HTMLDivElement | null>;
  /** The oldest message drawn, and the newest: an older page changes the
   *  first, a new message the last. */
  firstKey: string | null;
  lastKey: string | null;
  /** The newest message is the reader's own. */
  lastMine: boolean;
  count: number;
  hasMore: boolean;
  loadingOlder: boolean;
  /** Resolves whether older messages were joined on. */
  loadOlder: () => Promise<boolean>;
  active: boolean;
}) {
  const atBottomRef = useRef(true);
  // The message a scroll is on its way to, until it is there or the reader
  // scrolls themselves. What it passes on the way says nothing of them.
  const headingRef = useRef<{ row: HTMLElement; words?: Words; to: number } | null>(null);
  // How often the reader has scrolled themselves, for a jump still waiting to
  // scroll: it gives way to them as one on its way does.
  const readerRef = useRef(0);
  const readerScrolls = useCallback(() => readerRef.current, []);
  const [away, setAway] = useState(false);
  const [newCount, setNewCount] = useState(0);
  // While an older page is read, the message on screen and where, to hold it
  // there once the page is joined on, whatever else comes in with it.
  const anchorRef = useRef<{ at: ReturnType<typeof messageInView> } | null>(null);

  const toBottom = useCallback((behavior: ScrollBehavior = 'auto') => {
    const el = scrollRef.current;
    if (!el) return;
    el.scrollTo({ top: el.scrollHeight, behavior });
    headingRef.current = null;
    atBottomRef.current = true;
    setAway(false);
    setNewCount(0);
  }, [scrollRef]);

  /** Scrolls to a message (`placeOf`). Whether the list then keeps to its
   *  bottom is settled here, by where the scroll will end: older pages read to
   *  find the message grow the list, which would pull a reader still counted at
   *  the bottom back to it, and a message already in place moves nothing, so no
   *  scroll says where it is. */
  const toRow = useCallback((row: HTMLElement, words?: Words) => {
    const el = scrollRef.current;
    if (!el) return;
    if (!el.clientHeight) {
      // Its chat is not shown, so nothing measures: aimed once it is again.
      headingRef.current = { row, words, to: -Infinity };
      return;
    }
    const to = placeOf(el, row, words);
    atBottomRef.current = el.scrollHeight - el.clientHeight - to <= AT_BOTTOM_PX;
    headingRef.current = Math.abs(to - el.scrollTop) > 1 ? { row, words, to } : null;
    el.scrollTo({ top: to, behavior: 'smooth' });
  }, [scrollRef]);

  const readOlder = useCallback(() => {
    const el = scrollRef.current;
    if (!el || !hasMore || loadingOlder) return;
    const anchor = { at: messageInView(el) };
    anchorRef.current = anchor;
    // A read that failed or joined nothing on leaves nothing to hold. One that
    // did leaves the anchor to the draw that shows the page, which may come
    // after the read settles.
    void loadOlder().then((joined) => {
      if (!joined && anchorRef.current === anchor) anchorRef.current = null;
    });
  }, [scrollRef, hasMore, loadingOlder, loadOlder]);

  const onScroll = useCallback(() => {
    const el = scrollRef.current;
    if (!el) return;
    const fromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    if (anchorRef.current) anchorRef.current.at = messageInView(el);
    // The first event of a scroll to a message can still be from the bottom it
    // leaves, which would have the next redraw pull it back there.
    if (headingRef.current && Math.abs(headingRef.current.to - el.scrollTop) <= 1) headingRef.current = null;
    if (!headingRef.current) atBottomRef.current = fromBottom <= AT_BOTTOM_PX;
    setAway(fromBottom > PILL_PX);
    if (atBottomRef.current) setNewCount(0);
    if (el.scrollTop < NEAR_TOP_PX) readOlder();
  }, [scrollRef, readOlder]);

  // An older page joined on above: what was on screen stays where it was, and
  // a scroll it cut short goes on to its message.
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (!el || !anchorRef.current) return;
    const { at } = anchorRef.current;
    anchorRef.current = null;
    const moved = at?.message.isConnected ? at.message.getBoundingClientRect().top - at.top : 0;
    if (moved) el.scrollTop += moved;
    const heading = headingRef.current;
    if (heading?.row.isConnected) toRow(heading.row, heading.words);
  }, [firstKey, scrollRef, toRow]);

  // The newest message: the first draw opens at it; a new one follows the
  // reader who was at the bottom, or the one who sent it.
  const shownLastRef = useRef<string | null>(null);
  useLayoutEffect(() => {
    const before = shownLastRef.current;
    shownLastRef.current = lastKey;
    if (!lastKey || lastKey === before) return;
    if (before === null || atBottomRef.current || lastMine) toBottom();
    else setNewCount((n) => n + 1);
  }, [lastKey, lastMine, toBottom]);

  // While at the bottom, it stays there as what is drawn grows (a picture
  // loading, a card opening, the composer growing).
  useEffect(() => {
    const el = scrollRef.current;
    const content = contentRef.current;
    if (!el || !content) return;
    const observer = new ResizeObserver(() => {
      const heading = headingRef.current;
      if (heading?.row.isConnected) {
        // Its message may have moved, or the list may now end before it.
        if (Math.abs(placeOf(el, heading.row, heading.words) - heading.to) > 1) toRow(heading.row, heading.words);
      } else {
        headingRef.current = null;
        if (atBottomRef.current) el.scrollTop = el.scrollHeight;
      }
      if (anchorRef.current) anchorRef.current.at = messageInView(el);
    });
    // Its padding too: that follows the composer's height.
    observer.observe(content, { box: 'border-box' });
    observer.observe(el);
    return () => observer.disconnect();
  }, [scrollRef, contentRef, toRow]);

  // A reader who scrolls stops the scroll to a message, whichever way they go.
  useEffect(() => {
    const el = scrollRef.current;
    if (!el) return;
    const stop = (e: Event) => {
      // Tab moves between the messages, and the list with it.
      if (!movesView(e) && (e as KeyboardEvent).key !== 'Tab') return;
      readerRef.current++;
      headingRef.current = null;
    };
    const inputs = ['wheel', 'touchmove', 'pointerdown', 'keydown'];
    for (const input of inputs) el.addEventListener(input, stop, { passive: true });
    return () => { for (const input of inputs) el.removeEventListener(input, stop); };
  }, [scrollRef]);

  // A page too short to scroll reads further back on its own.
  useEffect(() => {
    const el = scrollRef.current;
    if (!active || !el || !hasMore || loadingOlder || !count) return;
    if (el.scrollHeight <= el.clientHeight + NEAR_TOP_PX) readOlder();
  }, [active, count, hasMore, loadingOlder, readOlder, scrollRef]);

  return { onScroll, toBottom, toRow, readerScrolls, pill: { visible: away, newCount } };
}
