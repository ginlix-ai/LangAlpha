import React, { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { AT_BOTTOM_PX, NEAR_BOTTOM_PX, isNearBottom } from '../../utils/scrollHelpers';
import { findMessageElement, resolveScrollContent, resolveScrollViewport, type AnchorPart } from '../../utils/scrollDom';
import { scrollMemory } from '@/lib/scrollMemory';
import { ANCHORED_TOGGLE_EVENT } from '../../utils/anchoredToggle';
import { useLatestRef } from '@/hooks/useLatestRef';
import { useCheapReturn } from '../../hooks/useCheapReturn';
import { TRANSCRIPT_STATUS_SELECTOR } from './TranscriptStatus';
import { INTENT_EVENTS, towardStart, type StreamFollowControls, type TurnStart } from './streamFollow';
import { blockSize, createTranscriptFollow, readPlace, type PinTarget, type Spot, type TabPlace, type TranscriptFollow } from './transcriptFollow';
import { createTurnPin, type TurnPin } from './turnPin';

export type { PinTarget };

// How long a toggled row is held in place while its disclosure animates open
// or shut; longer than the fold spring, shorter than the next streamed chunk.
const TOGGLE_HOLD_MS = 1000;

/** The row a width change holds a reader mid-thread on, found as the browser's
 *  scroll anchoring finds its anchor: from the bubble at the view's top down
 *  through each block its top edge cuts, to the first that starts in view or
 *  the innermost the edge cuts. A bubble is too coarse: a long reply
 *  rewrapping above the line the reader is on would push that line down. */
function rowAtTop(c: HTMLElement): HTMLElement | null {
  const top = c.getBoundingClientRect().top;
  const bubbles = c.querySelectorAll<HTMLElement>('[data-message-id]');
  let lo = 0;
  for (let hi = bubbles.length; lo < hi; ) {
    const mid = (lo + hi) >> 1;
    if (bubbles[mid].getBoundingClientRect().bottom <= top) lo = mid + 1;
    else hi = mid;
  }
  let el: Element | undefined = bubbles[lo];
  while (el && el.getBoundingClientRect().top < top) {
    const next: Element | undefined = Array.from(el.children).find((k) => {
      const r = k.getBoundingClientRect();
      return r.height > 0 && r.bottom > top;
    });
    if (!next) break;
    el = next;
  }
  return el instanceof HTMLElement ? el : null;
}

/** Whether a face's unicode-range reaches basic Latin, as the body font's
 *  does. A subset that does not (a CJK slice Google serves on first use of a
 *  character) loads mid-stream and rewraps only the text that needed it. */
function coversLatin(face: FontFace): boolean {
  return face.unicodeRange.split(',').some((part) => {
    const range = part.trim().replace(/^u\+/i, '');
    const [lo, hi = lo] = range.includes('?')
      ? [range.replace(/\?/g, '0'), range.replace(/\?/g, 'F')]
      : range.split('-');
    return parseInt(lo, 16) <= 0x41 && 0x41 <= parseInt(hi, 16);
  });
}

/** How many body-font faces have loaded. One more than at the last resize is
 *  the body font swapping in, which rewraps every line as a width change does.
 *  It can land long after a thread's entry has settled: text first draws in a
 *  fallback, and the font comes over the network. Counted on each face, since
 *  the set as a whole may still be loading others when the swap lays out. */
function loadedFonts(): number {
  let n = 0;
  document.fonts?.forEach((face) => {
    if (face.status === 'loaded' && coversLatin(face)) n += 1;
  });
  return n;
}

/** Where the reader was, for a thread: on a bubble, or at the end. */
interface ShownPlace {
  tid: string;
  place: 'bottom' | { id: string; delta: number };
}

// A replayed turn's bubbles, its steering replies included, are named by its
// turn index, so one a replay no longer renders is a turn a fork removed. Live
// bubbles are renamed by the replay, so their absence says nothing.
const REPLAYED_TURN_ID = /^history-(?:(?:user|assistant)-\d+|steering-user-\d+-\d+-\d+|assistant-steering-\d+-\d+)$/;

/**
 * How many messages from `from` on the jump pill counts as new: each one, or,
 * where the list says which messages its rows count (a bot's chat, which
 * leaves a turn that posted nothing out), each of those.
 */
export function newRowCount(messages: readonly unknown[], from: number, counted: ReadonlySet<string> | null): number {
  if (!counted) return messages.length - from;
  let n = 0;
  for (let at = Math.max(from, 0); at < messages.length; at++) {
    const id = (messages[at] as { id?: unknown } | null)?.id;
    if (typeof id === 'string' && counted.has(id)) n++;
  }
  return n;
}

/**
 * The main transcript's scroll controller, over the follow both chat surfaces
 * share (transcriptFollow): a send's message pinned under the top (turnPin), a
 * thread opening where the reader left it (scrollMemory) or at its end, older
 * pages landing above the reader without moving them, a toggled row held
 * under the pointer, the jump-to-latest pill, and each tab's place across a
 * switch to a subagent and back.
 */
export function useChatScroll({
  activeAgentId,
  messages,
  isActive,
  isActiveRef,
  isLoadingHistory,
  historyLoadFailed,
  isStreaming,
  currentThreadId,
  threadId,
  stayPut = false,
}: {
  activeAgentId: string;
  messages: unknown[];
  isActive: boolean;
  isActiveRef: { current: boolean };
  isLoadingHistory: boolean;
  /** The last replay of the thread failed, so its bubbles are missing for a
   *  reason that says nothing about the turns. */
  historyLoadFailed: boolean;
  /** A turn is open: the transcript grows on its own, so a reader at the end is carried along. */
  isStreaming: boolean;
  currentThreadId: string;
  threadId: string;
  /** The reader's 'stay' reply scroll: a reply that outgrows the view leaves
   *  them where they are, with the jump offered. */
  stayPut?: boolean;
}) {
  const scrollAreaRef = useRef<HTMLDivElement>(null);
  // These latest-value refs are read by the observer, listeners, callbacks and
  // effects below, never by render. Each holds the last committed value,
  // written in a layout effect that runs ahead of this hook's own.
  const isLoadingHistoryRef = useLatestRef(isLoadingHistory);
  const activeAgentIdRef = useLatestRef(activeAgentId);
  // Resolved thread id for the cross-unmount scroll store (scrollMemory): a
  // ref, so the scroll listener always stamps the current thread without
  // re-binding. '__default__' (unresolved new thread) is never stored.
  const resolvedTid = currentThreadId || threadId;
  const memoryTidRef = useLatestRef(resolvedTid && resolvedTid !== '__default__' ? resolvedTid : null);
  const messagesLenRef = useLatestRef(messages.length);
  const messagesRef = useLatestRef(messages);
  const stayPutRef = useLatestRef(stayPut);

  const getScrollContainer = useCallback(
    (ref: React.RefObject<HTMLDivElement | null>): HTMLElement | null => resolveScrollViewport(ref?.current ?? null),
    [],
  );

  // Jump-to-latest pill.
  const pillBaselineLenRef = useRef(0);
  const [jumpPill, setJumpPill] = useState<{ visible: boolean; hasNew: boolean; newCount: number }>({
    visible: false,
    hasNew: false,
    newCount: 0,
  });
  // The pill is up because the follow let go of a reader who stays put, not
  // because they went up into the history: they are still where the turn put
  // them, so nothing else on the page reads them as away.
  const [parked, setParked] = useState(false);
  const setPillState = useCallback((next: { visible: boolean; hasNew: boolean; newCount: number }) => {
    setJumpPill((prev) =>
      prev.visible === next.visible && prev.hasNew === next.hasNew && prev.newCount === next.newCount
        ? prev
        : next,
    );
  }, []);

  // Whether the reader rides the end, and the place held for them: the
  // follow's own, kept here so they outlive the transcript remounting on a tab
  // switch and so ChatView and the minimap can read them.
  const isNearBottomRef = useRef(true);
  const pinTargetRef = useRef<PinTarget | null>(null);
  const followRef = useRef<TranscriptFollow | null>(null);
  const turnPinRef = useRef<TurnPin | null>(null);
  // A disclosure toggle holds the toggled row at the viewport position it had
  // when clicked, for as long as its animation resizes the transcript.
  const toggleHoldRef = useRef<{ el: HTMLElement; top: number; until: number; toggled: boolean } | null>(null);
  // Where a mid-thread reader was, by bubble, for a reload of the thread on
  // screen: the replay drops the bubbles in the render that starts it, so the
  // place is read while scrolling.
  const readerPlaceRef = useRef<{ tid: string; id: string; delta: number } | null>(null);
  // Where the reader last was in the main transcript, by bubble or at its end.
  // An older page that lands while the transcript is not shown moves what sits
  // at its offset and cannot be measured, so that place is owed to the next
  // time the transcript is shown.
  const shownPlaceRef = useRef<ShownPlace | null>(null);
  // Records where the reader is, for the thread's memory across an unmount
  // (scrollMemory) and for the two refs above. 'bottom' is sticky: re-entry
  // pins to the new bottom, however much taller. Judged by the band, not the
  // upward rule: a nudge that pauses the follow is not a place worth coming
  // back to, and a numeric save re-opens with the pill. `away` is a reader
  // the follow has let go of, who is off the end however near it still is:
  // the reply runs on below them with no scroll of theirs to say so.
  const recordPlace = useCallback((c: HTMLElement, away = false) => {
    const tid = memoryTidRef.current;
    if (!tid) return;
    const atBottom = !away && isNearBottom({ scrollTop: c.scrollTop, scrollHeight: c.scrollHeight, clientHeight: c.clientHeight }, NEAR_BOTTOM_PX);
    scrollMemory.set(`thread:${tid}`, atBottom ? 'bottom' : c.scrollTop);
    const place = atBottom ? null : readPlace(c, true);
    readerPlaceRef.current = place && place.delta >= 0 ? { tid, ...place } : null;
    shownPlaceRef.current = { tid, place: place ?? 'bottom' };
  }, [memoryTidRef]);
  // Made on first use, not in render. A placement decides the pill: shown
  // unless it left the reader at the end. It ends a toggle's hold as well, or
  // the hold would end later and decide both again from wherever a glide to
  // that place had got to.
  const getFollow = useCallback(() => (followRef.current ??= createTranscriptFollow({
    following: isNearBottomRef,
    pin: pinTargetRef,
    placed: (atEnd, letGo = false) => {
      toggleHoldRef.current = null;
      pillBaselineLenRef.current = messagesLenRef.current;
      setPillState({ visible: !atEnd, hasNew: false, newCount: 0 });
      setParked(letGo);
      // Let go, the view has not moved, so no scroll records that the reader
      // is no longer at the end.
      const c = letGo ? getScrollContainer(scrollAreaRef) : null;
      if (c) recordPlace(c, true);
    },
    pastEnd: (c) => turnPinRef.current?.pastHeld(c) ?? null,
    stayPut: () => stayPutRef.current && !turnPinRef.current?.waiting,
  })), [messagesLenRef, setPillState, stayPutRef, getScrollContainer, recordPlace]);
  // A reply can outgrow the view while the send's landing still owns it, and
  // nothing may grow again to say so: a reader who stays put is let go as the
  // landing ends.
  const getTurnPin = useCallback(() => (turnPinRef.current ??= createTurnPin(() => {
    followRef.current?.letGo();
  })), []);
  /** The wrapper ChatView puts between the scroller and the padded transcript,
   *  which carries the pinned turn's floor. */
  const transcriptFloorRef = useCallback((el: HTMLDivElement | null) => getTurnPin().setFloor(el), [getTurnPin]);

  useLayoutEffect(() => {
    getFollow().setLive(isStreaming);
  }, [getFollow, isStreaming]);

  // --- Each tab's place, across a switch to another and back ---
  // A tab switch remounts the transcripts, so the place a tab was left at is
  // saved on the way out and put back by its follow when it attaches again.
  const scrollPositionsRef = useRef<Record<string, TabPlace>>({});
  const subagentScrollAreaRef = useRef<HTMLDivElement | null>(null);
  // The subagent tab's scroller and content, for its follow (useStreamFollow).
  // Its ScrollArea mounts only once its agent is known, which can be after the
  // tab is chosen, so they are state, resolved on the element.
  const [subagentPane, setSubagentPane] = useState<{ scroller: HTMLElement; content: HTMLElement } | null>(null);
  const subagentScrollRoot = useCallback((el: HTMLDivElement | null) => {
    subagentScrollAreaRef.current = el;
    const scroller = resolveScrollViewport(el);
    const content = scroller?.firstElementChild;
    setSubagentPane(scroller && content instanceof HTMLElement ? { scroller, content } : null);
  }, []);
  // A reader at the end is saved as there, by the band the thread's own
  // memory uses, so a reply that grew while they were away is followed from
  // its new end rather than reopened above it.
  const saveScrollPosition = useCallback(() => {
    const id = activeAgentIdRef.current;
    const c = getScrollContainer(id === 'main' ? scrollAreaRef : subagentScrollAreaRef);
    if (!c) return;
    const atEnd = isNearBottom({ scrollTop: c.scrollTop, scrollHeight: c.scrollHeight, clientHeight: c.clientHeight }, NEAR_BOTTOM_PX);
    scrollPositionsRef.current[id] = atEnd ? 'end' : c.scrollTop;
  }, [getScrollContainer, activeAgentIdRef]);
  /** The place tab `id` was left at, once. */
  const takeTabPlace = useCallback((id: string): TabPlace | null => {
    const top = scrollPositionsRef.current[id];
    delete scrollPositionsRef.current[id];
    return top ?? null;
  }, []);

  // --- Thread entry ---
  const restoredForThreadRef = useRef<string | null>(null);
  // reloadingRef marks the next restore as a reload's, which looks for the
  // bubble the reader was on (readerPlaceRef).
  const reloadingRef = useRef(false);
  const owedPlaceRef = useRef<ShownPlace | null>(null);
  // The entry-restore frame, tracked so a thread switch / unmount cancels a
  // pending scroll instead of yanking a now-stale view.
  const entryRestoreRafRef = useRef<number | null>(null);
  const visibilityRafRef = useRef<number | null>(null);
  // The thread whose entry restore has been applied, as state for render: the
  // older-history row waits on it. Until the restore lands the view sits at
  // the top of the transcript, which is where the row asks for a page.
  const [restoredTid, setRestoredTid] = useState<string | null>(null);

  /** The entry restore for this thread has landed, so an automatic scroll may move the view. */
  const entryRestoreSettled = useCallback(
    () => !memoryTidRef.current || restoredForThreadRef.current === memoryTidRef.current,
    [memoryTidRef],
  );
  /** The follow is carrying the reader, and the thread's entry is settled. */
  const isFollowing = useCallback(() => getFollow().carrying && entryRestoreSettled(), [getFollow, entryRestoreSettled]);

  // A jump to the end still gliding there. The pill hides at the click, but
  // the reader reaches the end only when the glide lands, and chrome that
  // grows on arrival (the composer's tray) waits for that.
  const [jumping, setJumping] = useState(false);
  const pinToBottom = useCallback(
    (behavior: 'auto' | 'smooth' = 'auto') => {
      const follow = getFollow();
      // A glide to a bottom re-read every frame, so a reply growing under it
      // moves where it lands rather than cutting it short. Starting it ends a
      // landing it replaces, and that one's jump with it, so the flag is set
      // after.
      if (!follow.place({ mode: 'bottom' }, { smooth: behavior === 'smooth', onEnd: () => setJumping(false) })) return;
      setJumping(follow.engine?.landing ?? false);
    },
    [getFollow],
  );

  // For a turn the reader starts: wherever they had scrolled, the turn is
  // theirs to watch, so the jump pill goes and the follow claims the view.
  // A send, an edit, a regenerate or a retry pins their message under the top
  // (turnPin); a steer adds to a turn already on screen and goes to its end,
  // as the pill does. A turn the main transcript is not on screen for leaves
  // its place alone.
  const rejoin = useCallback((start: TurnStart) => {
    if (activeAgentIdRef.current !== 'main' || !isActiveRef.current) return;
    const c = getScrollContainer(scrollAreaRef);
    const follow = getFollow();
    const engine = follow.engine;
    if (!c || !engine) return;
    // Placed anew, the reader is no longer held on a row they toggled.
    toggleHoldRef.current = null;
    if (start === 'steer') return follow.rejoin();
    // Ended first: the landing of the turn before reports its end, which is
    // not this turn's to be let go on.
    engine.stop();
    follow.claim();
    const turnPin = getTurnPin();
    turnPin.start(c, start === 'restart');
    requestAnimationFrame(() => {
      if (follow.engine === engine) turnPin.settle(c, engine);
    });
  }, [activeAgentIdRef, isActiveRef, getScrollContainer, getFollow, getTurnPin]);

  // A minimap jump: the bubble under the viewport top, held through the settle
  // window. Anything short of the newest turn hands the reader the jump pill
  // and stops the follow, so a streaming turn can't carry them off it.
  const pinToMessage = useCallback(
    (id: string, behavior: 'auto' | 'smooth' = 'auto', isLatest = false) => {
      getFollow().place({ mode: 'anchor', id }, { smooth: behavior === 'smooth', newest: isLatest });
    },
    [getFollow],
  );

  // A link to a message further on (a hand-off's report), landed as the
  // minimap's jump lands, then focused, so the next Tab reaches what it holds.
  const revealMessage = useCallback((id: string, part?: AnchorPart, spot?: Spot) => getFollow().reveal(id, part, spot), [getFollow]);

  // For a turn that finished under 'follow_start': the first line of the reply
  // under the viewport top (transcriptFollow), once the thread's entry is.
  const landOnReply = useCallback(
    (id: string) => {
      if (activeAgentIdRef.current !== 'main' || !isActiveRef.current || !entryRestoreSettled()) return;
      getFollow().landOnReply(id);
    },
    [activeAgentIdRef, isActiveRef, entryRestoreSettled, getFollow],
  );
  const controls = useMemo<StreamFollowControls>(() => ({ rejoin, landOnReply }), [rejoin, landOnReply]);

  // Bring a turn's deliverables deck into view as it unfolds. The deck cannot
  // do this for itself: its height animates over 260ms, and the observer below
  // re-applies the held place on every one of those growth frames, so a scroll
  // the deck set would be overwritten before it painted. Held as a place
  // instead, the unfold is followed by the very machinery that was overwriting
  // it, and the settle window releases it once growth stops.
  const revealFiles = useCallback(
    (id: string) => {
      const c = getScrollContainer(scrollAreaRef);
      const drawn = c?.querySelectorAll('[data-message-id]');
      const newest = !!c && !!drawn?.length && drawn[drawn.length - 1] === findMessageElement(c, id);
      getFollow().place({ mode: 'reveal', id }, { newest });
    },
    [getScrollContainer, getFollow],
  );

  const toTop = useCallback(() => getFollow().toTop(), [getFollow]);

  // An older page lands above the reader: hold the bubble at the viewport top
  // where it is, so the page grows the transcript upward out of sight instead
  // of pushing what they are reading down by its own height. `commit` renders
  // the page before it returns, so the place is read and applied around it in
  // one task, and the settle window keeps it while the page's media lays out.
  // A bottom pin or the follow already holds the end, and an anchor, a
  // reveal or a spot names a bubble the page cannot move. `prepended` keeps the jump
  // pill from counting the page as new messages.
  const holdPlace = useCallback(
    (prepended: number, commit: () => void) => {
      pillBaselineLenRef.current += prepended;
      const c = isActiveRef.current ? getScrollContainer(scrollAreaRef) : null;
      if (!c) {
        // Hidden, or behind a subagent tab: the reader's last place is put
        // back when the transcript is next shown, in place of the tab's own
        // offset, which the page has left a page short.
        const shown = shownPlaceRef.current;
        if (shown && shown.tid === memoryTidRef.current) {
          owedPlaceRef.current = shown;
          delete scrollPositionsRef.current.main;
        }
        return commit();
      }
      const follow = getFollow();
      const mode = pinTargetRef.current?.mode;
      if (mode === 'bottom' || isFollowing()) return commit();
      if (mode !== 'anchor' && mode !== 'reveal' && mode !== 'spot') {
        const place = readPlace(c, true);
        if (!place) return commit();
        follow.hold({ mode: 'anchor', id: place.id, delta: place.delta });
      }
      commit();
      follow.reapply(0);
    },
    [isActiveRef, getScrollContainer, getFollow, isFollowing, memoryTidRef],
  );

  // The main transcript's follow, attached while its tab is shown: the scroll
  // listener, the reader's input, the toggle hold and the observer. A layout
  // effect, so it is attached before anything below scrolls the view.
  useLayoutEffect(() => {
    if (activeAgentId !== 'main') return;
    const c = getScrollContainer(scrollAreaRef);
    if (!c) return;
    const follow = getFollow();
    const turnPin = getTurnPin();
    // The pinned turn's floor is measured from the view's height, so a keyboard
    // closing on a send would otherwise leave the bottom short of the pin.
    const detach = follow.attach(c, {
      settle: (own) => {
        if (turnPin.active) turnPin.settle(c, own);
      },
      ready: entryRestoreSettled,
    });
    const engine = follow.engine;
    if (!engine) return detach;
    const saved = takeTabPlace('main');
    if (saved != null) follow.restore(saved);

    // Whether the view sat at the very end when it last moved or the
    // transcript last resized. A rewrap is judged by this, not by where its
    // own layout left the view: that layout has already rewrapped the whole
    // transcript, and the browser's scroll anchoring has moved the view with
    // it. Nor by a scroll at a size the observer has yet to report: a layout
    // forced ahead of the frame sends anchoring's scroll event before the
    // observer runs, and judged there the reader at the end had already left
    // it by the growth below them. The observer judges once it has run. The
    // size compared is the observed box's, not the scroller's: the turn pin's
    // floor sits outside that box and moves the scroll height with no
    // observer callback, and a scroll after it must still be judged.
    const content = resolveScrollContent(c);
    const padded = content.parentElement ?? content;
    const observedHeight = () => padded.getBoundingClientRect().height;
    const endNow = () => isNearBottom({ scrollTop: c.scrollTop, scrollHeight: c.scrollHeight, clientHeight: c.clientHeight }, AT_BOTTOM_PX);
    let atEnd = endNow();
    let judgedHeight = observedHeight();
    const judgeEnd = () => {
      atEnd = endNow();
      judgedHeight = observedHeight();
    };

    // The jump pill, for a reader the end has got away from.
    const offerJump = (away: boolean) => setJumpPill((prev) => {
      if (!away) {
        return prev.visible || prev.hasNew ? { visible: false, hasNew: false, newCount: 0 } : prev;
      }
      if (prev.visible) return prev; // keep hasNew/newCount once shown
      pillBaselineLenRef.current = messagesLenRef.current;
      return { visible: true, hasNew: false, newCount: 0 };
    });

    const handleScroll = () => {
      if (observedHeight() === judgedHeight) judgeEnd();
      // A layout the observer has yet to report sends anchoring's scroll
      // first. History rewrapping shorter above a pinned message is held in
      // place that way while the floor still holds the end where the old
      // layout put it, so the view moving up reads as the reader leaving the
      // end. The floor follows the transcript first, as the observer has it.
      else if (turnPin.active && !turnPin.waiting) turnPin.settle(c, engine);
      const byReader = follow.scrolled();
      // Record every settle (user scrolls AND pins/follows) so the cross-unmount
      // store always reflects where the transcript actually is: a bottom pin
      // after send must overwrite a stale mid-thread offset. Offset sessions
      // are the exception: their intermediate scrolls clamp against still-short
      // content and would overwrite the very offset being restored.
      // A history load is the same exception, save for the reader's own
      // scrolls: the list holds what it drew through the load (MessageList),
      // so a place they scroll to there is theirs, and the reload's restore
      // lands on it; anything else moving the view then is not where they were.
      // A landing's frames on the way are skipped too: each would read the
      // place across the whole transcript on a frame the glide needs, and the
      // scroll its last write makes arrives once it has ended, so where it
      // stopped is still recorded.
      if (pinTargetRef.current?.mode !== 'offset' && (byReader || !isLoadingHistoryRef.current) && !engine.landing) recordPlace(c);
      if (!byReader) return;
      // The reader's own scroll has taken the view from any held place, and
      // takes it from the pinned turn's floor.
      turnPin.yieldFloor(c);
      setParked(false);
      offerJump(!isNearBottomRef.current);
    };
    c.addEventListener('scroll', handleScroll, { passive: true });

    // A real user gesture (a wheel, a touch, a press on the scrollbar or the
    // transcript, a key) takes the view from the follow, a held place, a
    // toggle's hold and a pending entry restore, before the scroll it makes
    // arrives.
    const handleUserIntent = (e: Event) => {
      follow.intent(e);
      // A reader heading up has left the end, though the scroll this makes may
      // come at a size the observer has yet to judge: a rewrap reported after
      // it must not carry them back down.
      if (towardStart(e)) atEnd = false;
      toggleHoldRef.current = null;
      if (entryRestoreRafRef.current != null) {
        cancelAnimationFrame(entryRestoreRafRef.current);
        entryRestoreRafRef.current = null;
      }
    };
    for (const type of INTENT_EVENTS) c.addEventListener(type, handleUserIntent, { passive: true });

    // A hold ends by asking where it left the reader. An unfold grows below
    // the held row, so holding it never scrolls and the band is never asked
    // again: the reader who opened a row to read it still counted as
    // following and was carried to the bottom on the next growth. The pill
    // says so as well: what the row opened can have pushed the end out of
    // view with no scroll of the reader's to raise it, and a reply then ran
    // on under the composer with nothing to bring them back. Only for a row
    // they toggled: a rewrap's hold is none of their doing, so its end can
    // take the end from them but never hand it back. A reader the follow let
    // go whose reply fits again after a resize is still let go, and is not
    // carried off by the next chunk. Its end leaves the pill as it was.
    const endHold = (atEndNow: boolean) => {
      const toggled = toggleHoldRef.current?.toggled;
      toggleHoldRef.current = null;
      isNearBottomRef.current = toggled ? atEndNow : isNearBottomRef.current && atEndNow;
      if (toggled) offerJump(!atEndNow);
    };
    // The view is held on `el` where it stands. A toggle's hold ends on its
    // own clock, not only at the next resize: nothing may grow again once
    // what the row opened has landed, and the reader would be left as the
    // hold found them.
    let holdEnd = 0;
    const holdRow = (el: HTMLElement, toggled: boolean) => {
      const hold = { el, top: el.getBoundingClientRect().top, until: performance.now() + TOGGLE_HOLD_MS, toggled };
      toggleHoldRef.current = hold;
      window.clearTimeout(holdEnd);
      if (!toggled) return;
      const wait = () => {
        holdEnd = window.setTimeout(() => {
          // A hidden view measures nothing; its hold ends at its next resize.
          if (toggleHoldRef.current !== hold || c.clientHeight === 0) return;
          // Held on for as long as a width change went on.
          if (performance.now() < hold.until) return wait();
          endHold(endNow());
        }, Math.max(0, hold.until - performance.now()));
      };
      wait();
    };

    // A disclosure toggle: the reader has just chosen a place, the toggled row.
    // The pinned turn's floor stays as it is, but the pin no longer places the
    // view: the row does.
    const handleAnchoredToggle = (e: Event) => {
      const el = e.target as HTMLElement | null;
      if (!el) return;
      follow.intent(e);
      turnPin.drop();
      holdRow(el, true);
    };
    c.addEventListener(ANCHORED_TOGGLE_EVENT, handleAnchoredToggle);

    // Content growth, observed after layout and before paint. A held place is
    // re-applied (charts, code, images finishing layout: the fix for landing
    // mid-thread); otherwise growth is the follow's to carry. Only growth is
    // followed: the observer also fires once on attach and on every shrink,
    // and a follow there would move a reader whose position a tab return has
    // just restored, or whom a fold just left exactly where they were.
    const status = content.querySelector<HTMLElement>(TRANSCRIPT_STATUS_SELECTOR);
    let lastHeight = -1;
    let lastPad = -1;
    let lastWidth = -1;
    let lastStatusHeight = -1;
    let lastFonts = loadedFonts();
    const onResize = (entries: ResizeObserverEntry[]) => {
      // A cached view is display:none and measures 0. Coming back from that
      // is not growth: the composer and the status lines would read as grown
      // and carry a reader near the end to it. A hidden view keeps the sizes
      // it last showed.
      if (entries.some((e) => e.target !== status && blockSize(e) === 0)) return;
      // Where this layout left the view, before anything here moves it.
      engine.resized();
      let entry: ResizeObserverEntry | undefined;
      let statusGrew = false;
      for (const e of entries) {
        if (e.target !== status) {
          entry = e;
          continue;
        }
        const h = blockSize(e);
        statusGrew = lastStatusHeight >= 0 && h > lastStatusHeight;
        lastStatusHeight = h;
      }
      // The pinned turn's floor follows the transcript before anything reads
      // where its bottom is.
      if (turnPin.active) turnPin.settle(c, engine);
      if (!entry) return;
      const height = blockSize(entry);
      const growth = lastHeight >= 0 ? Math.max(0, height - lastHeight) : 0;
      lastHeight = height;
      // The wrapper's bottom padding is the composer's height
      // (TRANSCRIPT_BOTTOM_PAD), so what its border box has over its content
      // box grows with the composer and nothing else.
      const pad = height - (entry.contentBoxSize?.[0]?.blockSize ?? entry.contentRect.height);
      const composerGrew = lastPad >= 0 && pad > lastPad;
      lastPad = pad;
      // The wrapper is as wide as the scroller, so a change in its width is
      // the file panel opening or closing beside the chat, or the window
      // resizing: every line rewraps at once. So does a font swapping in.
      const width = entry.borderBoxSize?.[0]?.inlineSize ?? entry.contentRect.width;
      const fonts = loadedFonts();
      const relaid = (lastWidth >= 0 && Math.abs(width - lastWidth) >= 1) || fonts !== lastFonts;
      lastWidth = width;
      lastFonts = fonts;
      const atEndBefore = () => isNearBottom(
        { scrollTop: c.scrollTop, scrollHeight: c.scrollHeight - growth, clientHeight: c.clientHeight },
        AT_BOTTOM_PX,
      );
      if (follow.reapply(growth)) {
        // A toggle drops every held place, so one held now was set since (the
        // jump pill, a link) and has placed the reader anew: holding the row
        // would scroll them back to it.
        toggleHoldRef.current = null;
        return;
      }
      const hold = toggleHoldRef.current;
      if (hold && performance.now() <= hold.until && c.contains(hold.el)) {
        // Held for as long as a width change goes on, however long the
        // window takes to resize.
        if (relaid) hold.until = performance.now() + TOGGLE_HOLD_MS;
        const delta = hold.el.getBoundingClientRect().top - hold.top;
        if (Math.abs(delta) >= 1) engine.jump(c.scrollTop + delta);
        return;
      }
      // Where the hold left them before the growth this callback is
      // reporting, or a reader at the end is read as that growth short of it.
      if (hold) endHold(atEndBefore());
      // A rewrap is a relayout, not news. A reader the follow has at the very
      // end, or is carrying, stays at the end through every frame of it, by a
      // jump: a glide would trail the rewrap and leave the last lines under
      // the composer. A reader mid-thread is held on the row at the top of the
      // view, as a toggle holds its row, and so is one who stays put when the
      // rewrap (or a resize this same frame) takes the reply's end out of
      // view. One who stays put whose reply is within a pixel of its room is
      // neither: history rewrapping above moves the pin down past them, and
      // they are put back on it, though never taken up from below it, where
      // the composer growing can have carried them; and a hold would skip the
      // judgment of what grows next, which is what lets them go. A landing
      // re-reads its target every frame, so it carries on to where the rewrap
      // moved it.
      if (relaid && !engine.landing && entryRestoreSettled()) {
        if (atEnd || follow.carrying) {
          if (follow.keepsEnd()) {
            engine.jump(c.scrollHeight - c.clientHeight);
            return;
          }
          if (follow.stayingPut) {
            const top = turnPin.pinnedAt(c);
            if (top != null && top - c.scrollTop >= 1) engine.jump(top);
            return;
          }
        }
        const row = rowAtTop(c);
        if (row) {
          holdRow(row, false);
          return;
        }
      }
      // The composer carries only a reader at the very end, measured before
      // the growth as for the toggle above: one in the band short of the end
      // is reading there. A status line arriving under the last reply is the
      // thread's news.
      if (growth > 0 && entryRestoreSettled()) follow.grew(statusGrew || (composerGrew && atEndBefore()));
    };
    const ro = new ResizeObserver((entries) => {
      onResize(entries);
      // A hidden view measures nothing, and keeps what it last showed.
      if (c.clientHeight > 0) judgeEnd();
    });
    // The padded wrapper's border box, not the content's: its bottom padding
    // is the floating composer's height, and a taller composer (the tray
    // unfolding, a notice arriving, the input wrapping) must re-pin and
    // follow like content, or the last line ends up under it. The status
    // lines are watched on their own so their growth can be told from the
    // reader's.
    ro.observe(padded, { box: 'border-box' });
    if (status) ro.observe(status, { box: 'border-box' });

    // A hidden tab gets no rendering updates, so the observer above does not
    // fire and the view sits still while the transcript grows; the animations
    // the tab queued apply their final layout only on return. Close whatever
    // gap that leaves in one instant jump, only for a reader who was following:
    // a user who scrolled up keeps their place, and one who stays put is let
    // go where the tab left them. The jump is made twice: at the event, and
    // again inside the first frame, after those animations have applied (see
    // lib/framer) but before that frame paints.
    const handleVisibility = () => {
      if (document.visibilityState !== 'visible') return;
      const jump = () => {
        if (!isFollowing() || c.scrollHeight - c.scrollTop - c.clientHeight <= 1) return;
        if (follow.keepsEnd()) engine.jump(c.scrollHeight - c.clientHeight);
      };
      jump();
      if (visibilityRafRef.current != null) cancelAnimationFrame(visibilityRafRef.current);
      visibilityRafRef.current = requestAnimationFrame(() => {
        visibilityRafRef.current = null;
        jump();
      });
    };
    document.addEventListener('visibilitychange', handleVisibility);
    return () => {
      detach();
      c.removeEventListener('scroll', handleScroll);
      for (const type of INTENT_EVENTS) c.removeEventListener(type, handleUserIntent);
      c.removeEventListener(ANCHORED_TOGGLE_EVENT, handleAnchoredToggle);
      document.removeEventListener('visibilitychange', handleVisibility);
      window.clearTimeout(holdEnd);
      if (visibilityRafRef.current != null) {
        cancelAnimationFrame(visibilityRafRef.current);
        visibilityRafRef.current = null;
      }
      ro.disconnect();
    };
  }, [activeAgentId, getScrollContainer, getFollow, getTurnPin, takeTabPlace, isFollowing, entryRestoreSettled, isLoadingHistoryRef, memoryTidRef, messagesLenRef, recordPlace]);

  // A page that landed while the transcript was not shown, now that it can be
  // measured again.
  useLayoutEffect(() => {
    const owed = owedPlaceRef.current;
    if (!owed || !isActive || activeAgentId !== 'main') return;
    const c = getScrollContainer(scrollAreaRef);
    if (!c) return;
    owedPlaceRef.current = null;
    if (owed.tid !== memoryTidRef.current) return;
    if (owed.place === 'bottom') {
      pinToBottom('auto');
    } else if (findMessageElement(c, owed.place.id)) {
      const follow = getFollow();
      follow.hold({ mode: 'anchor', ...owed.place });
      follow.reapply(0);
    }
  }, [isActive, activeAgentId, getScrollContainer, memoryTidRef, pinToBottom, getFollow]);

  // New messages for a reader who is not following: the ResizeObserver above
  // keeps a following reader at the bottom, so all that is left here is the
  // "N new" count on the jump pill, which goes back to none when what it
  // counted is gone. Held until the thread-entry decision (below) has
  // landed, as messages render while history is still hydrating.
  const countedRowsRef = useRef<ReadonlySet<string> | null>(null);
  const countNew = useCallback(() => {
    if (pinTargetRef.current) return; // a held place owns the scroll during settle
    if (!entryRestoreSettled()) return;
    if (isNearBottomRef.current) return;
    const delta = newRowCount(messagesRef.current, pillBaselineLenRef.current, countedRowsRef.current);
    setJumpPill((prev) => {
      if (!prev.visible) return prev;
      const newCount = Math.max(delta, 0);
      return prev.newCount === newCount && prev.hasNew === newCount > 0 ? prev : { visible: true, hasNew: newCount > 0, newCount };
    });
  }, [entryRestoreSettled, messagesRef]);
  // Where every message counts, a new one is counted here. Where the list
  // says which messages its rows count (`setCountedRows`), it says so for
  // every change to them, from its own effect, which runs before this one.
  useEffect(() => {
    if (!countedRowsRef.current) countNew();
  }, [messages, countNew]);
  const setCountedRows = useCallback((ids: ReadonlySet<string> | null) => {
    countedRowsRef.current = ids;
    countNew();
  }, [countNew]);

  // A thread switched to, or a history load replaying this one, starts with no
  // floor. A new thread taking its id from the send that created it keeps the
  // floor that send is landing on. Ahead of the entry restore, which measures.
  const floorTidRef = useRef(resolvedTid);
  useLayoutEffect(() => {
    const prev = floorTidRef.current;
    floorTidRef.current = resolvedTid;
    const named = !!prev && prev !== '__default__';
    if (isLoadingHistory || (named && prev !== resolvedTid)) getTurnPin().reset();
  }, [resolvedTid, isLoadingHistory, getTurnPin]);

  // Thread-entry restore, the core fix. Fires on the real "history is present"
  // signal (isLoadingHistory flips false), not on an empty/partial list. A
  // remembered mid-thread offset (scrollMemory, survives route unmounts) wins
  // over the default bottom pin, so tabbing away and back lands where the user
  // left; 'bottom' / no memory pins to bottom through the async settle window.
  // A layout effect, applied in the same commit that renders the history: the
  // first frame the user sees of the thread is already in position. The
  // deferred frame remains only for a viewport that is not mounted yet.
  useLayoutEffect(() => {
    const tid = currentThreadId || threadId;
    if (!tid || tid === '__default__') return;
    if (isLoadingHistory) {
      // A reload of this thread replays it from scratch, so the restore runs
      // again when the replay lands, or when a hidden view is next shown.
      if (restoredForThreadRef.current === tid) {
        restoredForThreadRef.current = null;
        reloadingRef.current = true;
      }
      return;
    }
    if (!isActive) return;
    if (restoredForThreadRef.current === tid) return;
    restoredForThreadRef.current = tid;
    if (getTurnPin().active) {
      // A new thread named by the send that created it: that send's landing
      // already owns the view.
      setRestoredTid(tid);
      return;
    }
    // A reload looks for the bubble the reader was on, since the replay may
    // have changed what sits at their offset. Entering a thread has only the
    // offset: the bubbles it was saved against are gone.
    const place = reloadingRef.current && readerPlaceRef.current?.tid === tid ? readerPlaceRef.current : null;
    reloadingRef.current = false;
    const saved = scrollMemory.get(`thread:${tid}`);
    const apply = () => {
      // The instance may have gone inactive (cached/hidden) before the frame,
      // or opened on a subagent tab, which leaves no main viewport mounted.
      // Nothing is applied then, and the restore is owed to the next time the
      // transcript is shown.
      const c = isActiveRef.current ? getScrollContainer(scrollAreaRef) : null;
      if (!c) {
        if (restoredForThreadRef.current === tid) restoredForThreadRef.current = null;
        return;
      }
      setRestoredTid(tid);
      if (typeof saved !== 'number') return pinToBottom('auto');
      // A numeric save is by construction mid-thread (near-bottom saves record
      // 'bottom'), so it is never the end: the follow stays off and the jump
      // pill shows without waiting for a scroll of the reader's. Held through
      // the settle window, so async content (charts, markdown, images) still
      // growing the transcript cannot clamp it short.
      const follow = getFollow();
      if (place && findMessageElement(c, place.id)) {
        follow.place({ mode: 'anchor', id: place.id, delta: place.delta });
      } else if (place && !historyLoadFailed && REPLAYED_TURN_ID.test(place.id)) {
        // A fork cut the turn they were reading, and the offset would hold
        // them over whatever streams in to replace it. A replay that failed
        // cut nothing: the offset holds, and so does the place, for the retry.
        pinToBottom('auto');
      } else {
        follow.place({ mode: 'offset', top: saved });
      }
    };
    if (getScrollContainer(scrollAreaRef)) {
      apply();
    } else {
      entryRestoreRafRef.current = requestAnimationFrame(() => {
        entryRestoreRafRef.current = null;
        apply();
      });
    }
    return () => {
      if (entryRestoreRafRef.current != null) {
        cancelAnimationFrame(entryRestoreRafRef.current);
        entryRestoreRafRef.current = null;
        // The restore itself is still owed, and restoredTid waits on it.
        if (restoredForThreadRef.current === tid) restoredForThreadRef.current = null;
      }
    };
  }, [isActive, activeAgentId, isLoadingHistory, historyLoadFailed, currentThreadId, threadId, pinToBottom, isActiveRef, getScrollContainer, getFollow, getTurnPin]);

  // After everything above that places the view, which decides what is on screen.
  const shift = useCallback((by: number) => getFollow().engine?.shift(by), [getFollow]);
  useCheapReturn(scrollAreaRef, isActive, shift);

  // Cancel the entry-restore frame on unmount.
  useEffect(() => () => {
    if (entryRestoreRafRef.current != null) cancelAnimationFrame(entryRestoreRafRef.current);
  }, []);

  return {
    scrollAreaRef,
    transcriptFloorRef,
    subagentScrollRoot,
    subagentPane,
    takeTabPlace,
    getScrollContainer,
    pinToBottom,
    follow: controls,
    pinToMessage,
    revealFiles,
    revealMessage,
    holdPlace,
    toTop,
    pinTargetRef,
    saveScrollPosition,
    jumpPill,
    setCountedRows,
    parked,
    jumping,
    activeAgentIdRef,
    isNearBottomRef,
    restoredForThreadRef,
    entryRestored: restoredTid !== null && restoredTid === resolvedTid,
  };
}
