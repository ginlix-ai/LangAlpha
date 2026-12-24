import { useCallback, useContext, useEffect, useEffectEvent, useRef, useState } from 'react';
import { UNSAFE_NavigationContext, useLocation, useNavigate, type Location } from 'react-router';
import { useQuery } from '@tanstack/react-query';
import { retryUnlessClientError } from '@/api/errors';
import { clientOs } from '@/lib/clientOs';
import { focusWithoutRing } from '@/lib/inputModality';
import { queryKeys } from '@/lib/queryKeys';
import { useDebouncedValue } from '@/lib/useDebouncedValue';
import { useArrival } from '../../hooks/useArrival';
import { findOf, readFind, withFind, type FindPlace } from '../../utils/findRoute';
import { findInThread, stepTurn, type FoundTurn } from './threadFind';
import type { Landed, TurnJump, useTurnJump } from './useTurnJump';

const DEBOUNCE_MS = 250;

/** ⌘ on a Mac and Ctrl elsewhere, held alone or with Shift. */
function findKey(e: KeyboardEvent): string | null {
  const held = clientOs() === 'mac' ? e.metaKey && !e.ctrlKey : e.ctrlKey && !e.metaKey;
  return held && !e.altKey ? e.key.toLowerCase() : null;
}

/** Something modal is over the chat, or focus is in the panel beside it, which has pages of its own to find in. */
const findsElsewhere = (panel: HTMLElement | null) =>
  !!document.querySelector('[role="dialog"][data-state="open"], [aria-modal="true"]') || !!panel?.contains(document.activeElement);

interface FindOptions {
  isActive: boolean;
  /** The saved thread the bar searches; none while there is nothing to search. */
  threadId: string | null;
  /** The main transcript is the one the address names. */
  onMain: boolean;
  turnJump: Pick<ReturnType<typeof useTurnJump>, 'jump' | 'endFind' | 'stepMark' | 'focusLanded' | 'landed' | 'going' | 'missed'>;
  /** The panel beside the chat, which keeps the browser's ⌘F. */
  panel: { current: HTMLElement | null };
  /** The panel lies over the chat, and the bar with it. */
  covered?: boolean;
}

/**
 * Find in the thread. The address holds it (`?find=…&turn=…`, findRoute): the
 * bar is open while it names a find, a navigation that brings one jumps there
 * (a search's hit, Back, a refresh, a copied link), and each step writes the
 * turn it went to. The bar opens empty on ⌘F, and typing takes the reader to
 * the newest message that says it. Steps go through the matches in a message,
 * then to the next message, round at either end.
 */
export function useThreadFind({ isActive, threadId, onMain, turnJump, panel, covered = false }: FindOptions) {
  const { jump, endFind, stepMark, focusLanded, landed, going, missed } = turnJump;
  const { pathname, search, hash, state, key } = useLocation();
  const navigate = useNavigate();
  const { navigator } = useContext(UNSAFE_NavigationContext);
  const inputRef = useRef<HTMLInputElement>(null);
  const listening = isActive && onMain && !!threadId;
  const place = listening ? readFind(search) : null;
  const turn = place?.turn ?? null;

  // What the field holds: the words of the address, or what was typed here,
  // which the address may hold corrected.
  const [text, setText] = useState('');
  /** The words typed that wait for their answer, by which the answer to the
   *  ones before is told from theirs. A ref, so an address arriving drops them
   *  before the effect that answers could write over that address. */
  const typedRef = useRef<string | null>(null);

  // The history entries this hook wrote and has not seen drawn: at its own, the
  // reader is there already.
  const wroteRef = useRef(new Set<string>());
  const write = useCallback(
    (next: FindPlace | null) => {
      // The router moves before the view does (see useEditSearchParams): a
      // reader already on their way elsewhere is not written over.
      const live = () => (navigator as { location?: Location }).location;
      const from = live();
      if (from && from.key !== key && !wroteRef.current.has(from.key)) return;
      navigate({ pathname, search: withFind(search, next), hash }, { replace: true, state });
      const wrote = live()?.key;
      if (wrote) wroteRef.current.add(wrote);
    },
    [navigate, navigator, pathname, search, hash, state, key],
  );
  /** The place last asked for, by which a match landed on is told from one an
   *  arriving address has since replaced. */
  const askedRef = useRef<FindPlace | null>(null);
  const goTo = useCallback(
    (to: FindPlace, end?: TurnJump['end']) => {
      askedRef.current = to;
      if (to.turn !== null) jump({ target: to.turn, match: to, end, find: true });
    },
    [jump],
  );
  useArrival(listening, () => {
    if (wroteRef.current.delete(key)) return;
    typedRef.current = null;
    setText(place?.words ?? '');
    if (!place) return;
    // Asked for again (the palette's Find) with the bar already open.
    if (place.words === '') focusWithoutRing(inputRef.current, { preventScroll: true });
    goTo(place);
  });

  // At no turn, the bar closed, its thread left or nothing found, there is no match to stand on.
  useEffect(() => {
    if (turn !== null) return;
    endFind();
    // An address written as the reader left was never come to.
    wroteRef.current.clear();
  }, [turn, endFind]);

  const query = text.trim();
  const rested = useDebouncedValue(query, DEBOUNCE_MS);
  const { data, isError, refetch } = useQuery({
    queryKey: queryKeys.threads.find(threadId ?? '', rested),
    queryFn: ({ signal }) => findInThread(threadId!, rested, signal),
    enabled: !!place && rested !== '' && rested === query,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
  const found = query !== '' && rested === query ? data : undefined;
  const turns = found?.turns;

  const stepTo = useCallback(
    (to: FoundTurn, said: string, end: 'first' | 'last') => {
      const next: FindPlace = { words: said, turn: to.turn, side: to.side };
      goTo(next, end);
      write(next);
    },
    [goTo, write],
  );

  // What was typed has its answer: the newest message that says it, or none.
  const open = !!place;
  useEffect(() => {
    if (!open || typedRef.current !== query || (query !== '' && !found)) return;
    typedRef.current = null;
    const newest = found?.turns.at(-1);
    if (newest) stepTo(newest, found!.query, 'last');
    else write(findOf(query));
  }, [open, query, found, stepTo, write]);

  // A turn may say the words on both sides, and in several messages: the address names the one stood on.
  const words = place?.words ?? null;
  const side = place?.side;
  const message = place?.message ?? null;
  useEffect(() => {
    if (words === null || !landed || landed.match !== askedRef.current || landed.turn !== turn) return;
    if (landed.side !== side || landed.message !== message) write({ words, turn, side: landed.side, message: landed.message });
  }, [landed, words, turn, side, message, write]);

  const step = (by: 1 | -1) => {
    if (!going && stepMark(by)) return;
    const to = found && stepTurn(found.turns, turn, by);
    if (to) stepTo(to, found.query, by === 1 ? 'first' : 'last');
  };
  const again = () => {
    if (isError) void refetch();
    else if (place) goTo(place);
  };
  const close = () => {
    focusLanded();
    write(null);
  };

  // ⌘F opens the bar, and in the bar is left to the browser, whose own find
  // reads what the bar does not (a panel, a card). ⌘G steps, as it does there;
  // both are the browser's wherever the find is not this one's.
  const onKey = useEffectEvent((e: KeyboardEvent) => {
    if (e.defaultPrevented || covered) return;
    const pressed = findKey(e);
    if (pressed === 'f' && !e.shiftKey) {
      if (document.activeElement === inputRef.current || findsElsewhere(panel.current)) return;
      e.preventDefault();
      if (place) {
        focusWithoutRing(inputRef.current, { preventScroll: true });
        inputRef.current?.select();
      } else {
        setText('');
        write(findOf(''));
      }
    } else if (pressed === 'g' && place && !findsElsewhere(panel.current)) {
      e.preventDefault();
      step(e.shiftKey ? -1 : 1);
    }
  });
  useEffect(() => {
    if (!listening) return;
    const listener = (e: KeyboardEvent) => onKey(e);
    window.addEventListener('keydown', listener);
    return () => window.removeEventListener('keydown', listener);
  }, [listening]);

  if (!place) return null;
  const at = turns ? turns.findIndex((one) => one.turn === turn) : -1;
  const hit = turns?.[at];
  const stood = landed && landed.turn === hit?.turn ? landed : null;
  // One that says only some of the words is no match, so the search does not name its writer.
  const writer = (at: Landed) => hit?.authors.get(at.message) ?? (at.theirs ? { name: null } : null);
  return {
    inputRef,
    text,
    /** Opened by hand, so the field takes focus as the bar mounts; a find that came with a turn leaves focus on the message. */
    takesFocus: place.words === '',
    onText: (next: string) => {
      if (next.trim() !== query) typedRef.current = next.trim();
      setText(next);
    },
    step,
    again,
    close,
    count: turns?.length ?? 0,
    /** From 1, or 0 for none of them. */
    at: at + 1,
    more: !!found?.more,
    /** The words stood on and whose they are, or, where the message draws them nowhere, as the search has them. */
    here: hit && {
      ...(stood ?? { side: hit.side, said: hit.snippet }),
      author: stood ? writer(stood) : [...hit.authors.values()][0],
    },
    /** The words searched in place of the ones typed. */
    corrected: found?.corrected && found.turns.length > 0 ? found.query : null,
    busy: !isError && query !== '' && (!found || !!going),
    /** What went wrong, or that nothing says it. */
    trouble: isError && query !== '' ? ('search' as const) : missed ?? (found && found.turns.length === 0 ? ('none' as const) : null),
  };
}

export type ThreadFind = NonNullable<ReturnType<typeof useThreadFind>>;
