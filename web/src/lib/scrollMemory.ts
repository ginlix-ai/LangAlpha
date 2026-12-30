import { useLayoutEffect, useRef } from 'react';
import type React from 'react';
import { registerAuthReset } from '@/lib/authResets';

/**
 * Session-scoped scroll positions keyed by a stable id (route path, thread id).
 * Module-level so positions survive route unmounts — the whole point: coming
 * back to a tab or thread lands where the user left, not at top/bottom.
 * `'bottom'` is a sticky sentinel: "the user was at the bottom", which for
 * growing content (chat) means re-pin to the new bottom, not a pixel offset.
 */
type ScrollPosition = number | 'bottom';

// LRU bound for long-lived sessions (dashboards left open for days): route/page
// keys are finite, but thread keys accrue per thread visited. Entries are tiny;
// the cap is hygiene, not memory pressure. Deleted threads/workspaces also
// forget their keys eagerly at the delete sites.
const MAX_ENTRIES = 300;

function createMemory<T>() {
  const entries = new Map<string, T>();
  return {
    get: (key: string): T | undefined => entries.get(key),
    set(key: string, value: T): void {
      // Delete-then-set refreshes insertion order, making eviction least-recent.
      entries.delete(key);
      entries.set(key, value);
      if (entries.size > MAX_ENTRIES) {
        const oldest = entries.keys().next().value;
        if (oldest !== undefined) entries.delete(oldest);
      }
    },
    forget(key: string): void {
      entries.delete(key);
    },
    clear(): void {
      entries.clear();
    },
  };
}

export const scrollMemory = createMemory<ScrollPosition>();

/** Beside a thread's offset, by thread id: the message at the view's top and
 *  how far into it the view starts, which older turns loaded above do not move. */
export const placeMemory = createMemory<{ id: string; delta: number }>();

// Thread/route keys are per-account state — wipe on sign-out/account switch.
registerAuthReset(() => {
  scrollMemory.clear();
  placeMemory.clear();
});

/**
 * Keyed scroll persistence for a container the caller owns. Saves scrollTop
 * per key while the user scrolls; on key change restores the saved offset
 * (0 for never-visited keys, so positions don't bleed between routes sharing
 * the container).
 */
export function useScrollMemory(ref: React.RefObject<HTMLElement | null>, key: string): void {
  // The port can mount after the hook first runs, behind a loading state its
  // owner draws in its place, and neither the ref object nor the key changes
  // when it arrives, so effects keyed on them would never see it. Every commit
  // checks which port and key the memory is on instead, and moves it when
  // either changed. A layout effect, so the restore lands before paint and the
  // incoming route never flashes at the stale offset.
  const attached = useRef<{ el: HTMLElement; key: string; detach: () => void } | null>(null);
  useLayoutEffect(() => {
    const el = ref.current;
    const now = attached.current;
    if (!el && !now) return;
    if (now && now.el === el && now.key === key) return;
    now?.detach();
    attached.current = el ? { el, key, detach: attach(el, key) } : null;
  });
  useLayoutEffect(() => () => {
    attached.current?.detach();
    attached.current = null;
  }, []);
}

/** Restores `key`'s offset into `el` and saves it as the user scrolls; returns the undo. */
function attach(el: HTMLElement, key: string): () => void {
  const restoring = restore(el, key);
  const onScroll = () => {
    // The restore's own writes are not the reader's. On a page still too
    // short for the saved offset they land clamped, and saving that would
    // forget the place the restore is still on its way to. Any other offset
    // is the reader's, which ends the restore.
    if (restoring?.wrote(el.scrollTop)) return;
    restoring?.stop();
    scrollMemory.set(key, el.scrollTop);
  };
  el.addEventListener('scroll', onScroll, { passive: true });
  return () => {
    restoring?.stop();
    el.removeEventListener('scroll', onScroll);
  };
}

/** A restore still on its way to its offset: `wrote` says whether an offset
 *  in the port is its own last write. */
interface Restoring {
  stop(): void;
  wrote(top: number): boolean;
}

function restore(el: HTMLElement, key: string): Restoring | undefined {
  const saved = scrollMemory.get(key);
  const target = typeof saved === 'number' ? saved : 0;
  el.scrollTop = target;
  if (target === 0) return;
  // Already tall enough, which is the common case and needs nothing further.
  // The write clamps to what the port can hold, so reading it back is the test.
  if (el.scrollTop >= target - 4) return;

  // The offset this hook last wrote. Any other value in the port means
  // something else moved it -- a wheel, a key, a drag on the scrollbar -- and
  // where the user is now outranks where they were, so the restore stands
  // down. The check belongs here, immediately before the write, and not in a
  // `scroll` listener: a mutation callback is a microtask and the scroll event
  // it would race is dispatched a frame later, so the write would land first
  // and the listener would then compare the user's position against the value
  // that had just overwritten it and find them equal. Read back rather than
  // assumed to be `target`, since the write clamps to what the port can hold.
  let written = el.scrollTop;
  let stopped = false;
  const stop = () => {
    if (stopped) return;
    stopped = true;
    observer.disconnect();
    el.removeEventListener('load', attempt, true);
    el.removeEventListener('wheel', stop);
    el.removeEventListener('touchstart', stop);
  };
  const attempt = () => {
    if (stopped) return;
    if (el.scrollTop !== written) return stop(); // the port moved, and not by us
    if (el.scrollTop >= target - 4) return stop(); // reached
    el.scrollTop = target;
    written = el.scrollTop;
    if (written >= target - 4) stop();
  };
  // `subtree`, because the growth is inside the page the port wraps, not in
  // the port itself -- whose own box is pinned by the column and so never
  // resizes. `characterData`, because a route that renders its shell first and
  // fills the text in later grows without adding a node.
  const observer = new MutationObserver(attempt);
  observer.observe(el, { childList: true, subtree: true, characterData: true });
  // An image or an iframe finishing its load grows the page without touching
  // the DOM, so the observer above never hears about it. `load` does not
  // bubble; capture is how a listener on the port sees a descendant's.
  el.addEventListener('load', attempt, true);
  // The two gestures that mean "move this port" even when it cannot move yet:
  // a wheel or a swipe against a loading state too short to scroll leaves the
  // offset untouched, so the guard in `attempt` has nothing to notice, and the
  // article arriving a second later would snap the page out from under someone
  // who had already started reading it. Keys are deliberately not here -- a
  // keypress that scrolls is caught by the guard like any other movement, and
  // one that does not is usually someone typing in a field on the page.
  el.addEventListener('wheel', stop, { passive: true });
  el.addEventListener('touchstart', stop, { passive: true });
  requestAnimationFrame(attempt);
  return { stop, wrote: (top) => !stopped && top === written };
}
