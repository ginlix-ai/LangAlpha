import { useCallback, useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from '@/components/ui/use-toast';
import { focusMessage } from '../../utils/focusMessage';
import { findMessageElement, partElement, type AnchorPart } from '../../utils/scrollDom';
import type { OlderHistoryStatus } from '../../session/history/historyWindow';
import type { HoldPlace } from '../../session/history/olderHistory';
import { focusTurnStep, sentDuring, targetTurn, turnBubbleIds, type FocusTarget } from './focusTurn';
import type { FindPlace } from '../../utils/findRoute';
import { blockOf, markWords, messageAt, saidAt, sideAt, uncover, useWordMarks, type WordMarks } from './searchMarks';
import type { Spot } from './transcriptFollow';
import './focusTurn.css';

const ENTER_CLASS = 'turn-focus-enter';
// How long a drawn message may take to reach the DOM after it is in the
// transcript's state (a list chunk mounting), before the jump gives up.
export const DRAW_BUDGET_MS = 1500;
// How long a jump waits before asking once more for a page that did not
// arrive: a dropped connection or a busy replay mostly answers the second time.
const RETRY_AFTER_MS = 1000;
// How long a turn's folded work may take to draw once a search's words are
// looked for in it, before the jump lands on the turn without them.
const OPEN_BUDGET_MS = 400;

/** Restarts the arrival tint on `el`, as the file panel's does (useFileFocus). */
export function playEnter(el: HTMLElement) {
  el.classList.remove(ENTER_CLASS);
  void el.offsetWidth;
  el.classList.add(ENTER_CLASS);
  const done = () => el.classList.remove(ENTER_CLASS);
  el.addEventListener('animationend', done, { once: true });
  el.addEventListener('animationcancel', done, { once: true });
}

export interface TurnJump {
  target: FocusTarget;
  /** A link to a specific reply must not land on a later edit of its turn. */
  runId?: string;
  /** The words a search found in the turn, and whose, which the jump lands on. */
  match?: Pick<FindPlace, 'words' | 'side' | 'message'>;
  /** Which of them it lands on: the last, for a reader stepping back. */
  end?: 'first' | 'last';
  /**
   * Asked for by the find bar, which holds the marks on both sides of the
   * turn until it closes and says itself how the jump went.
   */
  find?: boolean;
}

/** The match a jump stands on: the turn it is in, whose words, and the words around it. */
export interface Landed {
  /** What the jump was asked for. */
  match: TurnJump['match'];
  turn: number;
  side: 'user' | 'agent';
  /** The message it is in, when one sent while the turn ran (`sentDuring`). */
  message: string | null;
  /** Whether its bubble is drawn as someone else's. */
  theirs: boolean;
  said: string;
}

/** Why a jump landed nowhere: the thread does not have the turn, or its page did not arrive. */
export type JumpMiss = 'missing' | 'failed';

interface JumpOptions {
  isActive: boolean;
  /** The thread's entry restore has landed (useChatScroll's entryRestored). */
  ready: boolean;
  /** The main transcript is the tab shown. */
  onMain?: boolean;
  /** Shows the main transcript, where the address does not name it already. */
  showMain?: () => void;
  /** Takes away what lies over the chat, so what a jump lands on is seen. */
  uncoverChat?: () => void;
  messages: readonly Record<string, unknown>[];
  status: OlderHistoryStatus;
  load: (place?: HoldPlace, reachTo?: number) => Promise<void>;
  place: HoldPlace;
  reveal: (id: string, part?: AnchorPart, spot?: Spot) => boolean;
  /** Where a jump that lands nowhere leaves the reader; unset, where they are. */
  toNewest?: () => void;
  scrollRoot: () => HTMLElement | null;
}

type Pending = TurnJump & { retried?: boolean };

/** A match stood on, but for what its jump was asked. */
function standing(at: Range, messages: readonly Record<string, unknown>[]) {
  const { messageId: id, sender } = messageAt(at)?.dataset ?? {};
  return { side: sideAt(at), message: sentDuring(messages, id), theirs: sender === 'theirs', said: saidAt(at) };
}

/**
 * Takes a transcript to one of its turns, or to a quote's original
 * (`quotedOriginal`): older turns are paged in back to it, a bounded page at
 * a time (each landing reruns the step), and its opening bubble is brought
 * under the viewport top, tinted and given focus. A page that fails is asked
 * for once more. A turn the thread does not have, or a second failure, is
 * said, and leaves the reader at the newest one; a quote whose original is
 * gone leaves them where they are.
 *
 * With the words a search found there, the first of them is brought into
 * view, its paragraph takes the tint, its message focus, and all of them in
 * the turn stay marked until the reader clicks. Where a message sent while the
 * turn ran said them, the jump lands on that one. Words the turn shows only in
 * its folded work open it (`openWork`); words it shows nowhere (a link's
 * address) leave the jump at the turn's opening.
 */
export function useTurnJump({
  isActive, ready, onMain = true, showMain, uncoverChat, messages, status, load, place, reveal, toNewest, scrollRoot,
}: JumpOptions) {
  const { t } = useTranslation();
  const [pending, setPending] = useState<Pending | null>(null);
  const [missed, setMissed] = useState<JumpMiss | null>(null);
  const [openWork, setOpenWork] = useState<{ turn: number } | null>(null);
  const [landed, setLanded] = useState<Landed | null>(null);
  const { marksRef, hold } = useWordMarks(isActive);
  /** The turn's opening, by which each of its matches is brought into view. */
  const openingRef = useRef<string | null>(null);
  /** How long the jump on its way may still wait, however often a streaming
   *  thread renders it again: for its message to be drawn, and its words. */
  const waitsRef = useRef<{ jump: Pending; drawnBy: number; saidBy: number | null } | null>(null);
  if (!isActive && pending) setPending(null);

  /** Leaves the match stood on, its marks with it. */
  const leave = useCallback(() => {
    hold(null);
    openingRef.current = null;
    setLanded(null);
    setMissed(null);
  }, [hold]);
  // A jump that lands nowhere has no match, not the one before it.
  const jump = useCallback((next: TurnJump) => {
    leave();
    uncoverChat?.();
    setPending(next);
  }, [leave, uncoverChat]);
  /** Whatever it was asked for is wanted no more. */
  const drop = useCallback(() => {
    leave();
    setPending(null);
  }, [leave]);
  /** The find bar is done: its match goes, and a jump it still waits on. */
  const endFind = useCallback(() => {
    leave();
    setPending((was) => (was?.find ? null : was));
  }, [leave]);

  // A page that failed is asked for once more, RETRY_AFTER_MS after the
  // failure: keyed on the failure alone, so a streaming thread's messages
  // re-rendering the view do not restart the wait.
  const retryFor =
    pending && !pending.retried && ready && onMain && focusTurnStep(messages, pending.target, status, pending.runId).kind === 'failed'
      ? pending
      : null;
  const latestRef = useRef({ load, place, messages });
  useEffect(() => {
    latestRef.current = { load, place, messages };
  });
  useEffect(() => {
    if (!retryFor) return;
    const timer = window.setTimeout(() => {
      setPending({ ...retryFor, retried: true });
      void latestRef.current.load(latestRef.current.place, targetTurn(retryFor.target) ?? undefined);
    }, RETRY_AFTER_MS);
    return () => window.clearTimeout(timer);
  }, [retryFor]);

  useEffect(() => {
    if (!pending) return;
    // The jump is to the main transcript, whose entry waits on it being shown.
    if (!onMain) {
      showMain?.();
      return;
    }
    if (!ready) return;
    const step = focusTurnStep(messages, pending.target, status, pending.runId);
    if (step.kind === 'wait') return;
    // Asked for again by the retry above.
    if (step.kind === 'failed' && !pending.retried) return;
    let raf = 0;
    if (step.kind === 'reveal' && waitsRef.current?.jump !== pending) {
      waitsRef.current = { jump: pending, drawnBy: performance.now() + DRAW_BUDGET_MS, saidBy: null };
    }
    const miss = (why: JumpMiss) => {
      // The find bar says it, and its reader is mid-thread already.
      if (pending.find) setMissed(why);
      else {
        // A quote's original gone is no reason to move the reader.
        if (typeof pending.target === 'number') toNewest?.();
        toast({ title: t(`chatView:find.${why}`) });
      }
      setPending(null);
    };
    const run = () => {
      if (step.kind === 'latest') {
        toNewest?.();
        setPending(null);
        return;
      }
      if (step.kind === 'load') {
        void load(place, targetTurn(pending.target) ?? undefined);
        return;
      }
      if (step.kind === 'missing' || step.kind === 'failed') return miss(step.kind);
      const waits = waitsRef.current!;
      const root = scrollRoot();
      const { target, match, end, find } = pending;
      const elements = (ids: string[]) => (root ? ids.flatMap((id) => findMessageElement(root, id) ?? []) : []);
      const named = match?.message ? messages.find((m) => m.turnIndex === target && sentDuring(messages, m.id) === match.message)?.id : undefined;
      const sent = root && typeof named === 'string' && findMessageElement(root, named) ? named : null;
      // On its way to the DOM, as the turn's others may be there already.
      if (named && !sent && performance.now() < waits.drawnBy) {
        raf = requestAnimationFrame(run);
        return;
      }
      const id = sent ?? ((typeof target === 'number' && root && turnBubbleIds(messages, target).find((one) => findMessageElement(root, one))) || step.id);
      const drawn = root && findMessageElement(root, id);
      let marks: WordMarks | null = null;
      if (drawn && match && typeof target === 'number') {
        const side = turnBubbleIds(messages, target, match.side);
        const marked = find ? turnBubbleIds(messages, target) : side;
        // A step comes in at one end of the whole turn.
        const lead = end ? marked : sent ? [sent] : side;
        marks = markWords(root, () => elements(marked), match.words, { lead: () => elements(lead), end, kept: find });
        if (!marks && match.side === 'agent') {
          if (waits.saidBy === null) {
            waits.saidBy = performance.now() + OPEN_BUDGET_MS;
            setOpenWork({ turn: target });
          }
          if (performance.now() < waits.saidBy) {
            raf = requestAnimationFrame(run);
            return;
          }
        }
      }
      const found = marks?.at();
      if (found) uncover(found);
      if (reveal(id, step.part, marks?.at)) {
        hold(marks);
        if (found && typeof target === 'number') {
          openingRef.current = id;
          setLanded({ match, turn: target, ...standing(found, messages) });
        }
        const tinted = found ? blockOf(found) : drawn && ((step.part && partElement(drawn, step.part)) || drawn);
        if (tinted) playEnter(tinted);
        setPending(null);
      } else if (performance.now() < waits.drawnBy) {
        marks?.clear();
        raf = requestAnimationFrame(run);
      } else {
        marks?.clear();
        miss('failed');
      }
    };
    // Out of the commit: a page lands with a synchronous render of its own.
    raf = requestAnimationFrame(run);
    return () => cancelAnimationFrame(raf);
  }, [pending, ready, onMain, showMain, messages, status, load, place, reveal, toNewest, scrollRoot, hold, t]);

  /** Takes the view to the next match in the turn landed on, or the one before; false past either end. */
  const stepMark = useCallback((by: 1 | -1): boolean => {
    const marks = marksRef.current;
    const opening = openingRef.current;
    if (!marks || !opening || !marks.step(by)) return false;
    const at = marks.at();
    if (!at) return false;
    uncover(at);
    setLanded((was) => was && { ...was, ...standing(at, latestRef.current.messages) });
    return reveal(opening, undefined, marks.at);
  }, [reveal, marksRef]);

  /** Puts focus on the message stood on, for a find bar that closes over it. */
  const focusLanded = useCallback(() => {
    const at = marksRef.current?.at();
    const el = at && messageAt(at);
    if (el) focusMessage(el);
  }, [marksRef]);

  return { jump, drop, endFind, stepMark, focusLanded, openWork, landed, going: pending, missed };
}
