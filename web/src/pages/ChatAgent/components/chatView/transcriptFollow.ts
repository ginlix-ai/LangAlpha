import { useCallback, useEffectEvent, useLayoutEffect, useRef } from 'react';
import { AT_BOTTOM_PX, NEAR_BOTTOM_PX, createSettleWindow, isNearBottom } from '../../utils/scrollHelpers';
import { anchorTop, findMessageElement, revealTop, spotTop, type AnchorPart } from '../../utils/scrollDom';
import { focusLandedMessage } from '../../utils/focusMessage';
import { messageAt } from './searchMarks';
import { INTENT_EVENTS, RELEASE_EVENTS, createStreamFollow, movesView, towardStart, type StreamFollow, type StreamFollowControls } from './streamFollow';

/**
 * A place the view is held on through the settle window, re-applied as the
 * transcript resizes so async content (charts, markdown, images) finishing
 * layout cannot strand it. 'bottom' rides the growing end; 'offset' converges
 * on a remembered scrollTop that is not reachable yet; 'anchor' keeps a bubble
 * under the viewport top (`delta` px into it, or its reply's start); 'reveal'
 * keeps a turn's deliverables deck in view as it unfolds; 'spot' keeps words
 * inside a turn in view, with the turn's start where both fit.
 */
export type PinTarget =
  | { mode: 'bottom' }
  | { mode: 'offset'; top: number }
  | { mode: 'anchor'; id: string; part?: AnchorPart; delta?: number }
  | { mode: 'reveal'; id: string }
  | { mode: 'spot'; id: string; spot: Spot };

/** Where some words of the transcript are now, read afresh each time since a
 *  redraw replaces their nodes; null once they are gone. */
export type Spot = () => Range | null;

/** Where a tab was left: an offset, or the end of a transcript the reader was
 *  riding, which may have grown while the tab was away. */
export type TabPlace = number | 'end';

/** The bubble at the viewport top and how far into it the view starts. With
 *  `orFirst`, a view that starts above every bubble (the top of the transcript)
 *  is placed by the first one, `delta` negative by the gap over it. */
export function readPlace(c: HTMLElement, orFirst = false): { id: string; delta: number } | null {
  const bubbles = c.querySelectorAll<HTMLElement>('[data-message-id]');
  const top = c.getBoundingClientRect().top;
  let hit: HTMLElement | null = orFirst ? (bubbles[0] ?? null) : null;
  for (let lo = 0, hi = bubbles.length - 1; lo <= hi; ) {
    const mid = (lo + hi) >> 1;
    if (bubbles[mid].getBoundingClientRect().top <= top) {
      hit = bubbles[mid];
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  if (!hit?.dataset.messageId) return null;
  return { id: hit.dataset.messageId, delta: top - hit.getBoundingClientRect().top };
}

/** scrollTop that puts the view on `pin`, or null once what it names has left the transcript. */
export function pinTop(c: HTMLElement, pin: PinTarget): number | null {
  switch (pin.mode) {
    case 'bottom': return Math.max(0, c.scrollHeight - c.clientHeight);
    case 'offset': return pin.top;
    case 'reveal': return revealTop(c, pin.id);
    case 'anchor': return anchorTop(c, pin.id, pin.part, pin.delta);
    case 'spot': {
      const range = pin.spot();
      return range && spotTop(c, pin.id, range);
    }
  }
}

/** A ResizeObserver entry's border-box height. */
export function blockSize(e: ResizeObserverEntry): number {
  return e.borderBoxSize?.[0]?.blockSize ?? e.contentRect.height;
}

interface ViewResizeHold {
  settle?: (engine: StreamFollow) => void;
  ready?: () => boolean;
}

/**
 * Holds the view through a change in the scroller's own height (an on-screen
 * keyboard, a banner, a resized window), which moves the end with nothing
 * scrolled and no transcript growth to observe. A reader the follow has at the
 * very end stays there (`keepsEnd`); anyone else keeps what is at the top of
 * their view, so a shorter view lets go of a reader who asked the page to stay
 * put, as a reply outgrowing it would. A taller view moves only a reader the
 * browser clamped to its end, whom taking to the end `settle` leaves gives
 * back the place the clamp took; one it did not reach stays where they are,
 * a few pixels short of the end or not. `settle` runs first,
 * for what is measured from the view's height, and `ready` says whether an
 * automatic move may touch the view yet.
 */
export function holdThroughViewResize(
  c: HTMLElement,
  follow: TranscriptFollow,
  { settle, ready }: ViewResizeHold = {},
): () => void {
  let viewHeight = c.clientHeight;
  // The clamp's scroll event can arrive before the observer, and a floor
  // settled on that scroll (useChatScroll) moves the end away from the
  // clamped reader before the observer measures it: so it is noted here,
  // attached ahead of anything that settles there.
  let clampSeen = false;
  const onScroll = () => {
    const height = c.clientHeight;
    if (height > viewHeight && c.scrollHeight - c.scrollTop - height < 1) clampSeen = true;
  };
  c.addEventListener('scroll', onScroll, { passive: true });
  const ro = new ResizeObserver(() => {
    const before = viewHeight;
    const height = c.clientHeight;
    const seen = clampSeen;
    clampSeen = false;
    // A hidden view measures 0 and keeps the height it last showed.
    if (height === 0 || height === before) return;
    viewHeight = height;
    const engine = follow.engine;
    if (!engine) return;
    engine.resized();
    // Asked before `settle`, whose floor can move the end away. A shorter view
    // is judged by the height it had; a taller one has already clamped a
    // reader it reached to its very end, with no gap left at all.
    const clamped = height > before && (seen || c.scrollHeight - c.scrollTop - height < 1);
    const atEnd = height < before && isNearBottom({ scrollTop: c.scrollTop, scrollHeight: c.scrollHeight, clientHeight: before }, AT_BOTTOM_PX);
    settle?.(engine);
    if (follow.reapply(0) || engine.landing || ready?.() === false) return;
    if (clamped || (atEnd && follow.keepsEnd())) engine.jump(Math.max(0, c.scrollHeight - height));
  });
  ro.observe(c);
  return () => {
    ro.disconnect();
    c.removeEventListener('scroll', onScroll);
  };
}

/**
 * The follow both chat surfaces share, over one scroll engine
 * (createStreamFollow) at a time: whether the reader rides the end, a place
 * held through the settle window, the tail of a turn that has just ended, and
 * where a reply, a link or a turn the reader starts takes the view. The main
 * transcript keeps one across its scroller remounting on a tab switch
 * (`attach`) and builds its pinned send, scroll memory and jump pill on top
 * (useChatScroll); the market panel and the subagent pane use it as it is, one
 * per transcript shown (useStreamFollow).
 */
export interface TranscriptFollow {
  /** The reader rides the end. The engine judges it on their scrolls, and a
   *  placement or a restore on where it leaves them. */
  readonly following: { current: boolean };
  /** The attached scroller's engine. */
  readonly engine: StreamFollow | null;
  /** Follows scroller `c`, and holds it through a resize, until the returned detach. */
  attach(c: HTMLElement, hold?: ViewResizeHold): () => void;
  /** Whether a turn is running, on each change. Its growth is news while it
   *  runs, and for one settle window after it ends: the commit that ends it
   *  adds the reply's actions, then the typewriter types out what it still
   *  held and late media lands, all after the turn has closed. */
  setLive(live: boolean): void;
  /** A scroll event: true for the reader's own move, which takes the view from
   *  any held place. */
  scrolled(): boolean;
  /** The reader's input on the scroller (INTENT_EVENTS). It ends every claim
   *  the follow made on the view: the glide, a held place, and a finished
   *  turn's tail, so a row they open as a turn ends stays where it opened. */
  intent(e: Event): void;
  /** Holds the view on `pin` through the settle window. */
  hold(pin: PinTarget): void;
  unpin(): void;
  /** Re-applies the held place for a resize carrying `growth` px of growth;
   *  false when no place is held. */
  reapply(growth: number): boolean;
  /** Runs `commit`, which draws an older page above the reader before it
   *  returns, and moves the view by as much in the same task, so what is on
   *  screen stays where it is: a glide or a landing under way carries on from
   *  there. A reader nothing carries or holds is then held on the bubble at
   *  the view's top while the page's media lays out. A view that is not shown
   *  cannot be measured, and its host owes the reader their place. */
  prepend(commit: () => void): void;
  /** Carries a following reader toward the end for growth that is news: a
   *  turn running, its tail, or `chrome` (the main transcript's status lines
   *  and composer, which grow around the transcript rather than in it). */
  grew(chrome?: boolean): void;
  /** The follow is carrying the reader: they ride the end, nothing holds a
   *  place, and a turn is running or has just ended. */
  readonly carrying: boolean;
  /** For an end that left the view with no growth seen (a tab that was
   *  hidden, a rewrap): lets go of a reader who asked the page to stay put,
   *  where they are. False for anyone else, whom the caller takes to the end. */
  letGo(): boolean;
  /** A reader who asked the page to stay put, whose reply has not yet left
   *  the view: the follow will let them go where they are once it does. */
  readonly stayingPut: boolean;
  /** For an end a resize or a rewrap moved with no growth seen: whether to
   *  take the reader to it. Only one the follow has at the end is taken. One
   *  who asked the page to stay put is let go where they are once their
   *  reply's end is out of view, so a second resize, or a second observer of
   *  the same one, leaves them there; until then they are taken to the end
   *  only while the whole reply fits there, since a reply a pixel past it
   *  would move them that pixel, and a drag a pixel at a time would creep. */
  keepsEnd(): boolean;
  /** Takes the view to `pin` and holds it there, gliding when `smooth` (the
   *  engine lands at once for a reader who asked for less motion). The reader
   *  rides the end from there only if it is the end: the bottom, or a place
   *  in the `newest` turn that clamps to it. False when `pin` names nothing
   *  drawn. */
  place(pin: PinTarget, opts?: { smooth?: boolean; newest?: boolean; onEnd?: () => void }): boolean;
  /** Puts the view back where the reader left the tab: at `top`, asking
   *  whether that is the end, or at the end they rode, still following. */
  restore(place: TabPlace): void;
  /** A turn the reader starts claims the view: nothing held, and the follow
   *  carries them from here. */
  claim(): void;
  /** `claim`, and glides to the end, where the reader is carried from: they
   *  are placed at an end already out of view, as the jump places them, not
   *  above a reply still to come. */
  rejoin(): void;
  /** The first line of reply `id` under the viewport top, for a turn that
   *  finished under 'follow_start'. */
  landOnReply(id: string): void;
  /** A link's jump to message `id` (or `part` of it), under the viewport top
   *  as a placement lands it, then focus there. With a `spot`, those words
   *  of the turn message `id` starts are brought into view too, and focus
   *  goes to the message that says them. False when this transcript does not
   *  draw it. */
  reveal(id: string, part?: AnchorPart, spot?: Spot): boolean;
  /** The mobile top bar's tap: to the top, which is a place like any other. */
  toTop(): void;
}

export function createTranscriptFollow({
  following = { current: true },
  pin = { current: null },
  placed,
  pastEnd,
  stayPut,
}: {
  following?: { current: boolean };
  pin?: { current: PinTarget | null };
  /** Told whether each placement left the reader at the end, and whether it
   *  was the follow letting go of a reader who asked the page to stay put. */
  placed?: (atEnd: boolean, parked?: boolean) => void;
  /** How far the transcript's own end lies past the view of a reader held
   *  where the follow holds them, where the scroller's end is not that
   *  (blank room held under a pinned send); null to read the scroller's. The
   *  follow takes the nearer of the two, so a reader already carried past
   *  the hold (by the composer growing) is never read as left behind. */
  pastEnd?: (c: HTMLElement) => number | null;
  /** The reader asked the page to stay put, and nothing is still on its way
   *  to placing them (`park`). */
  stayPut?: () => boolean;
} = {}): TranscriptFollow {
  let c: HTMLElement | null = null;
  let engine: StreamFollow | null = null;
  let live = false;
  let tailing = false;
  const tail = createSettleWindow(() => {
    tailing = false;
  });
  const settle = createSettleWindow(() => {
    const expiring = pin.current;
    pin.current = null;
    // An offset restore leaves the reader off the end, and only their scroll
    // would say otherwise. A transcript shorter than the view never scrolls,
    // so where the held place settled is asked here instead: at the end
    // itself, as a scroll of the reader's own is read, so the top bar's tap
    // up a short transcript stays where it went.
    if (expiring?.mode === 'offset' && c && !following.current && isNearBottom(c, AT_BOTTOM_PX)) {
      following.current = true;
      placed?.(true);
    }
  });
  const maxTop = (el: HTMLElement) => Math.max(0, el.scrollHeight - el.clientHeight);
  // A reader who asked the page to stay put is carried no further than the
  // turn they started was placed: when its reply's end leaves the view, the
  // follow lets go and the jump is offered, with nothing having moved. Once
  // per claim: a reader who then goes to the end, by the jump or a scroll of
  // their own, or is put back at it (a tab's return, a thread's), is carried
  // from there, as one who opens a thread at its end is. Until then the claim
  // stands, past the turn it was made for: a turn that resumes after an
  // approval is still theirs, and a wheel nudge on the way is not a request
  // to be carried.
  let parkable = false;
  // Only a reader the follow would carry: one who went up into the history
  // has left on their own, and is not to be read as held where the turn put
  // them.
  const claimed = (): boolean => parkable && following.current && !!engine && !engine.landing && !pin.current && !!stayPut?.();
  const past = (el: HTMLElement) => Math.min(pastEnd?.(el) ?? Infinity, maxTop(el) - el.scrollTop);
  const park = () => {
    if (!c || !claimed() || past(c) <= 1) return false;
    parkable = false;
    following.current = false;
    placed?.(false, true);
    return true;
  };

  const follow: TranscriptFollow = {
    following,
    get engine() {
      return engine;
    },
    attach(el, hold) {
      engine?.stop();
      const own = createStreamFollow(el, following, claimed);
      c = el;
      engine = own;
      const releaseView = holdThroughViewResize(el, follow, hold);
      // Wherever the pointer or touch lifts: a scrollbar drag ends off the
      // scroller too, and a window that loses focus mid-drag hears no lift.
      const release = () => own.pressed(false);
      for (const type of RELEASE_EVENTS) window.addEventListener(type, release, { capture: true, passive: true });
      window.addEventListener('blur', release);
      return () => {
        releaseView();
        own.stop();
        for (const type of RELEASE_EVENTS) window.removeEventListener(type, release, { capture: true });
        window.removeEventListener('blur', release);
        if (engine !== own) return;
        engine = null;
        c = null;
      };
    },
    setLive(now) {
      const ended = live && !now;
      // A turn starting takes a reader at the end with it: a place held there
      // while the transcript was settled (`prepend`) would outlast it, since
      // each growth of the reply renews the hold.
      if (now && !live && following.current && pin.current && pin.current.mode !== 'bottom' && !engine?.landing) follow.unpin();
      live = now;
      tailing = ended;
      if (!ended) return tail.clear();
      tail.arm();
      // The commit that ends the turn carries its last growth, which the
      // observer reports only after this: carried from here as well.
      if ((!pin.current || pin.current.mode === 'bottom') && !park()) engine?.follow();
    },
    scrolled() {
      const away = !following.current;
      if (!engine?.scrolled()) return false;
      // Back at the end by a scroll of their own: carried from it, as by the
      // jump.
      if (away && following.current) parkable = false;
      follow.unpin();
      return true;
    },
    intent(e) {
      engine?.stop();
      if (movesView(e)) {
        engine?.touched();
        if (e.type === 'pointerdown' || e.type === 'touchstart') engine?.pressed(true);
      }
      if (towardStart(e)) engine?.pulled();
      follow.unpin();
      tailing = false;
      tail.clear();
    },
    hold(target) {
      pin.current = target;
      settle.arm();
    },
    unpin() {
      pin.current = null;
      settle.clear();
    },
    reapply(growth) {
      const target = pin.current;
      if (!target) return false;
      if (!c || !engine) return true;
      // A landing under way re-reads its target every frame.
      if (engine.landing) {
        settle.arm();
        return true;
      }
      // A bottom pin over a turn still running is the follow's to carry: its
      // glide, not a jump per growth. A pin on a settled transcript re-applies
      // at once: what grows there is late layout, not news.
      if (target.mode === 'bottom' && growth > 0 && (live || tailing)) {
        engine.follow();
        settle.arm();
        return true;
      }
      const top = pinTop(c, target);
      if (top == null) {
        // What it named left the transcript (an edit or a regenerate cut it).
        follow.unpin();
        return true;
      }
      engine.jump(top);
      settle.arm();
      return true;
    },
    prepend(commit) {
      const el = c;
      const place = el?.clientHeight ? readPlace(el, true) : null;
      if (!el || !engine || !place) return commit();
      const top = () => findMessageElement(el, place.id)?.getBoundingClientRect().top;
      const before = top();
      const held = pin.current?.mode;
      if (held === 'offset' || (!held && !follow.carrying)) follow.hold({ mode: 'anchor', ...place });
      commit();
      const after = top();
      if (before !== undefined && after !== undefined && Math.abs(after - before) >= 1) engine.shift(after - before);
    },
    grew(chrome = false) {
      if (!engine || pin.current || !following.current || !(chrome || live || tailing)) return;
      // The composer growing is not the reply: it carries a reader at the end.
      if (!chrome && park()) return;
      engine.follow();
      if (tailing) tail.arm();
    },
    get stayingPut() {
      return claimed();
    },
    get carrying() {
      return following.current && !pin.current && (live || tailing);
    },
    letGo: park,
    keepsEnd() {
      if (!claimed()) return following.current;
      return !park() && !!c && past(c) <= 0;
    },
    place(target, { smooth = false, newest = false, onEnd } = {}) {
      const top = c && engine ? pinTop(c, target) : null;
      if (!c || !engine || top == null) return false;
      const el = c;
      follow.hold(target);
      // A request past the maximum clamps, so any turn near enough to the end
      // reads as the bottom by position alone. Only the newest one really is:
      // under an earlier turn the transcript still has room to grow, and
      // calling that the bottom re-arms the follow that carries the reader off
      // the turn they picked.
      const atEnd = target.mode === 'bottom' || (newest && top >= maxTop(el) - 1);
      parkable = false;
      following.current = atEnd;
      placed?.(atEnd);
      if (Math.abs(Math.min(top, maxTop(el)) - el.scrollTop) < 1) {
        // Already there: a reply that fits on screen moves nothing.
        engine.stop();
        onEnd?.();
      } else if (smooth) {
        // Re-measured every frame, so a fold settling above the place while
        // the view travels moves where it lands.
        engine.land(() => pinTop(el, target), onEnd);
      } else {
        engine.jump(top);
      }
      return true;
    },
    restore(place) {
      if (!c || !engine) return;
      if (place === 'end') {
        follow.place({ mode: 'bottom' });
        return;
      }
      engine.jump(place);
      following.current = isNearBottom({ scrollTop: c.scrollTop, scrollHeight: c.scrollHeight, clientHeight: c.clientHeight }, NEAR_BOTTOM_PX);
      placed?.(following.current);
    },
    claim() {
      follow.unpin();
      parkable = true;
      following.current = true;
      placed?.(true);
    },
    rejoin() {
      follow.claim();
      parkable = false;
      const el = c;
      if (el && engine && maxTop(el) - el.scrollTop > 1) engine.land(() => maxTop(el));
    },
    landOnReply(id) {
      // A bottom pin is the follow inside its settle window (a thread opening,
      // the jump pill) and hands over; any other holds a place the reader
      // chose. Only a reader the follow was carrying is moved: one who
      // scrolled up keeps their place. A reply shorter than the view clamps
      // to the end and nothing moves, and the hold re-measures the reply's
      // start as the settled turn folds its work away above it.
      if ((pin.current && pin.current.mode !== 'bottom') || !following.current) return;
      follow.place({ mode: 'anchor', id, part: 'reply' }, { smooth: true, newest: true });
    },
    reveal(id, part, spot) {
      // Only this transcript's own messages count: the threads kept mounted
      // behind it are hidden, and a message loaded from history is named by
      // its place there, so another can share its name.
      const el = c && findMessageElement(c, id);
      if (!c || !el) return false;
      const drawn = c.querySelectorAll('[data-message-id]');
      const pin: PinTarget = spot ? { mode: 'spot', id, spot } : { mode: 'anchor', id, part };
      if (!follow.place(pin, { smooth: true, newest: drawn[drawn.length - 1] === el })) return false;
      const words = spot?.();
      focusLandedMessage((words && messageAt(words)) ?? el);
      return true;
    },
    toTop() {
      if (c && c.scrollTop > 0) follow.place({ mode: 'offset', top: 0 }, { smooth: true });
    },
  };
  return follow;
}

/**
 * The follow for a transcript pane with no thread memory of its own: the
 * market panel, and the subagent pane beside the main transcript. Each
 * transcript it shows gets a follow of its own (`view` names the one a reused
 * scroller shows), which opens at the end and holds it through the settle
 * window, as a thread does, or at `openAt`, a tab's place kept across a
 * switch. Growth is followed while `live`, and a history `loading` lands a
 * following reader at the end once it is in, and any other on the bubble they
 * were reading; so does the pane's return from hidden, when an older page
 * landed in it meanwhile. A send pins nothing here: these
 * are narrow columns, where a reader's message under the top would leave most
 * of the view blank.
 */
export function useStreamFollow(
  scroller: HTMLElement | null,
  content: HTMLElement | null,
  { live, loading = false, view, openAt }: {
    live: boolean;
    loading?: boolean;
    view?: string;
    openAt?: () => TabPlace | null;
  },
): StreamFollowControls & { holdPlace(count: number, commit: () => void): void; reveal(id: string, part?: AnchorPart, spot?: Spot): boolean; toTop(): void } {
  const followRef = useRef<TranscriptFollow | null>(null);
  // The bubble at the view's top when the view last moved, and whether the
  // reader is owed that place: the transcript changed while the pane was
  // hidden, where nothing can be measured or scrolled.
  const shownRef = useRef<ReturnType<typeof readPlace>>(null);
  const owedRef = useRef(false);
  const putBack = useCallback((follow: TranscriptFollow) => {
    owedRef.current = false;
    if (follow.following.current) {
      follow.place({ mode: 'bottom' });
    } else if (shownRef.current) {
      follow.hold({ mode: 'anchor', ...shownRef.current });
      follow.reapply(0);
    }
  }, []);
  useLayoutEffect(() => {
    followRef.current?.setLive(live);
  }, [live]);
  const wasLoadingRef = useRef(loading);
  useLayoutEffect(() => {
    const loaded = wasLoadingRef.current && !loading;
    wasLoadingRef.current = loading;
    const follow = followRef.current;
    if (!loaded || !follow) return;
    if (scroller?.clientHeight) putBack(follow);
    else owedRef.current = true;
  }, [loading, scroller, putBack]);
  const opening = useEffectEvent(() => ({ live, saved: openAt?.() ?? null }));
  useLayoutEffect(() => {
    if (!scroller || !content) return;
    const follow = createTranscriptFollow();
    shownRef.current = null;
    owedRef.current = false;
    followRef.current = follow;
    const detach = follow.attach(scroller);
    const { live: liveNow, saved } = opening();
    follow.setLive(liveNow);
    if (saved != null) follow.restore(saved);
    else follow.place({ mode: 'bottom' });
    let lastHeight = -1;
    const ro = new ResizeObserver(([entry]) => {
      const height = entry ? blockSize(entry) : 0;
      // A hidden pane measures 0, and coming back from that is not growth.
      if (height === 0) return;
      follow.engine?.resized();
      const growth = lastHeight >= 0 ? Math.max(0, height - lastHeight) : 0;
      lastHeight = height;
      if (owedRef.current) return putBack(follow);
      if (!follow.reapply(growth) && growth > 0) follow.grew();
    });
    const onScroll = () => {
      follow.scrolled();
      if (scroller.clientHeight && !owedRef.current) shownRef.current = readPlace(scroller, true);
    };
    const onIntent = (e: Event) => follow.intent(e);
    scroller.addEventListener('scroll', onScroll, { passive: true });
    for (const type of INTENT_EVENTS) scroller.addEventListener(type, onIntent, { passive: true });
    ro.observe(content, { box: 'border-box' });
    return () => {
      // Its settle window and tail lapse into a follow nothing reads.
      detach();
      if (followRef.current === follow) followRef.current = null;
      scroller.removeEventListener('scroll', onScroll);
      for (const type of INTENT_EVENTS) scroller.removeEventListener(type, onIntent);
      ro.disconnect();
    };
  }, [scroller, content, view, putBack]);
  const rejoin = useCallback(() => followRef.current?.rejoin(), []);
  const landOnReply = useCallback((id: string) => followRef.current?.landOnReply(id), []);
  const reveal = useCallback((id: string, part?: AnchorPart, spot?: Spot) => followRef.current?.reveal(id, part, spot) ?? false, []);
  const toTop = useCallback(() => followRef.current?.toTop(), []);
  const holdPlace = useCallback((_count: number, commit: () => void) => {
    const follow = followRef.current;
    if (!follow) return commit();
    if (!scroller?.clientHeight) owedRef.current = true;
    follow.prepend(commit);
  }, [scroller]);
  return { rejoin, landOnReply, reveal, toTop, holdPlace };
}
