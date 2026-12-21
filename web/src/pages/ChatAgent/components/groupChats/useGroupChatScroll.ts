/**
 * How a group chat's message list scrolls. It opens at its newest message.
 * Scrolled near its top, the older page is read and joined on above without
 * moving what is on screen. A new message keeps a reader who was at the
 * bottom there (and always the sender of it); one scrolled up is told how
 * many came, on the jump-to-latest pill, instead of being moved.
 */
import { useCallback, useEffect, useLayoutEffect, useRef, useState, type RefObject } from 'react';

/** Within this of the bottom counts as at it. */
const AT_BOTTOM_PX = 48;
/** Within this of the top reads the older page. */
const NEAR_TOP_PX = 320;
/** Scrolled up this far shows the pill. */
const PILL_PX = 240;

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
  const [away, setAway] = useState(false);
  const [newCount, setNewCount] = useState(0);
  // The distance from the bottom while an older page was read, to hold what
  // is on screen in place once it is joined on above.
  const anchorRef = useRef<number | null>(null);

  const toBottom = useCallback((behavior: ScrollBehavior = 'auto') => {
    const el = scrollRef.current;
    if (!el) return;
    el.scrollTo({ top: el.scrollHeight, behavior });
    atBottomRef.current = true;
    setAway(false);
    setNewCount(0);
  }, [scrollRef]);

  /** Scrolls a message to the middle of what the composer leaves in view.
   *  Whether the list then keeps to its bottom is settled here, by where the
   *  scroll will end: older pages read to find the message grow the list,
   *  which would pull a reader still counted at the bottom back to it, and a
   *  message already in place moves nothing, so no scroll says where it is. */
  const toRow = useCallback((row: HTMLElement) => {
    const el = scrollRef.current;
    if (!el) return;
    const shown = el.clientHeight - (parseFloat(getComputedStyle(el).scrollPaddingBottom) || 0);
    const end = el.scrollHeight - el.clientHeight;
    const { top, height } = row.getBoundingClientRect();
    const centred = el.scrollTop + top - el.getBoundingClientRect().top - (shown - height) / 2;
    const to = Math.max(0, Math.min(centred, end));
    atBottomRef.current = end - to <= AT_BOTTOM_PX;
    el.scrollTo({ top: to, behavior: 'smooth' });
  }, [scrollRef]);

  const readOlder = useCallback(() => {
    const el = scrollRef.current;
    if (!el || !hasMore || loadingOlder) return;
    const anchor = el.scrollHeight - el.scrollTop;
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
    atBottomRef.current = fromBottom <= AT_BOTTOM_PX;
    setAway(fromBottom > PILL_PX);
    if (atBottomRef.current) setNewCount(0);
    if (el.scrollTop < NEAR_TOP_PX) readOlder();
  }, [scrollRef, readOlder]);

  // An older page joined on above: what was on screen stays where it was.
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (!el || anchorRef.current === null) return;
    el.scrollTop = el.scrollHeight - anchorRef.current;
    anchorRef.current = null;
  }, [firstKey, scrollRef]);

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
      if (atBottomRef.current) el.scrollTop = el.scrollHeight;
    });
    // Its padding too: that follows the composer's height.
    observer.observe(content, { box: 'border-box' });
    observer.observe(el);
    return () => observer.disconnect();
  }, [scrollRef, contentRef]);

  // A page too short to scroll reads further back on its own.
  useEffect(() => {
    const el = scrollRef.current;
    if (!active || !el || !hasMore || loadingOlder || !count) return;
    if (el.scrollHeight <= el.clientHeight + NEAR_TOP_PX) readOlder();
  }, [active, count, hasMore, loadingOlder, readOlder, scrollRef]);

  return { onScroll, toBottom, toRow, pill: { visible: away, newCount } };
}
