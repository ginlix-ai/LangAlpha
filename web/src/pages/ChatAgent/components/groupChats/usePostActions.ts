/** Which post of a group chat list shows its actions bar, and the handlers its rows take. */
import { useEffect, useEffectEvent, useMemo, useRef, useState, type RefObject } from 'react';
import { useTextSelectionCapture } from '../selectionQuote/useTextSelectionCapture';
import { CONTROL, POST_BODY, POST_FILES, rowOf } from './postRows';

/** How long a mouse rests on a message before its bar shows, and how far it may
 *  drift meanwhile: a pointer passing over, or following the words being read,
 *  brings up nothing. */
export const REST_MS = 300;
const DRIFT_PX = 6;

/** Which post shows its bar, and why; `words` for a selection in it. */
export interface ActionTarget {
  key: string;
  via: 'hover' | 'focus' | 'tap' | 'selection';
  words?: string;
  range?: Range;
}

/**
 * The one post whose bar shows in a list (`surfaceRef`), and the handlers a
 * row takes to show it. A mouse shows it by resting on the message, not on the
 * empty row beside it. A selection wins over hover; a tap shows it until a tap
 * elsewhere.
 */
export function usePostActions(surfaceRef: RefObject<HTMLElement | null>, enabled: boolean) {
  const [target, setTarget] = useState<ActionTarget | null>(null);
  const touchRef = useRef(false);
  /** Where the mouse last was, and the rest being timed from there. */
  const mouseRef = useRef<{ x: number; y: number; rest?: { x: number; y: number; timer: ReturnType<typeof setTimeout> } }>({ x: NaN, y: NaN });
  useEffect(() => {
    const mouse = mouseRef.current;
    return () => clearTimeout(mouse.rest?.timer);
  }, []);

  useTextSelectionCapture({
    surfaceRef,
    enabled,
    onSelect: (text, range) => {
      const start = rowOf(range.startContainer);
      const end = rowOf(range.endContainer);
      const body = (start && range.startContainer.parentElement?.closest(POST_BODY)) ?? null;
      // Words of one post only, in its bubble, from a post that takes actions.
      if (!start || start !== end || !body || start.dataset.postActions === undefined) {
        setTarget((now) => (now?.via === 'selection' ? null : now));
        return;
      }
      setTarget({ key: start.dataset.postRow!, via: 'selection', words: text, range });
    },
    onClear: () => setTarget((now) => (now?.via === 'selection' ? null : now)),
  });

  // A tap's bar stays until a press somewhere else.
  const tapped = target?.via === 'tap' ? target.key : null;
  const pressElsewhere = useEffectEvent((event: PointerEvent) => {
    const row = rowOf(event.target as Node);
    if (row?.dataset.postRow !== tapped) setTarget(null);
  });
  useEffect(() => {
    if (!tapped) return;
    document.addEventListener('pointerdown', pressElsewhere, true);
    return () => document.removeEventListener('pointerdown', pressElsewhere, true);
  }, [tapped]);

  // One set of handlers for every row, which reads its key off the row.
  const rowHandlers = useMemo(() => {
    const keyOf = (e: React.SyntheticEvent) => (e.currentTarget as HTMLElement).dataset.postRow ?? '';
    const dropRest = () => {
      clearTimeout(mouseRef.current.rest?.timer);
      mouseRef.current.rest = undefined;
    };
    return {
      onPointerDown: (e: React.PointerEvent) => {
        touchRef.current = e.pointerType === 'touch';
        dropRest();
      },
      onPointerMove: (e: React.PointerEvent) => {
        if (e.pointerType === 'touch') return;
        const mouse = mouseRef.current;
        const { clientX: x, clientY: y } = e;
        // The list scrolled under a still mouse: nobody pointed at this message.
        if (x === mouse.x && y === mouse.y) return;
        mouse.x = x;
        mouse.y = y;
        if (e.buttons || !(e.target as Element).closest(`${POST_BODY}, ${POST_FILES}`)) {
          dropRest();
          return;
        }
        if (mouse.rest && Math.hypot(x - mouse.rest.x, y - mouse.rest.y) <= DRIFT_PX) return;
        dropRest();
        const key = keyOf(e);
        const timer = setTimeout(() => {
          setTarget((now) => (now?.via === 'selection' || now?.via === 'tap' || (now?.via === 'hover' && now.key === key) ? now : { key, via: 'hover' }));
        }, REST_MS);
        mouse.rest = { x, y, timer };
      },
      onPointerLeave: (e: React.PointerEvent) => {
        if (e.pointerType === 'touch') return;
        dropRest();
        // Where it left to, so coming back to the same spot counts as a move.
        mouseRef.current.x = e.clientX;
        mouseRef.current.y = e.clientY;
        const key = keyOf(e);
        setTarget((now) => (now?.key === key && now.via === 'hover' ? null : now));
      },
      onFocus: (e: React.FocusEvent) => {
        // A click focuses the post too; only the keyboard's focus, which draws the ring, asks for the bar.
        if (e.target !== e.currentTarget || !e.currentTarget.matches(':focus-visible')) return;
        const key = keyOf(e);
        setTarget((now) => (now?.via === 'selection' ? now : { key, via: 'focus' }));
      },
      onBlur: (e: React.FocusEvent) => {
        if (e.currentTarget.contains(e.relatedTarget as Node | null)) return;
        const key = keyOf(e);
        setTarget((now) => (now?.key === key && now.via === 'focus' ? null : now));
      },
      onClick: (e: React.MouseEvent) => {
        if (!touchRef.current) return;
        const el = e.target as Element;
        // A link, a button or selected words keep their own tap.
        if (!el.closest(`${POST_BODY}, ${POST_FILES}`) || el.closest(CONTROL) || !window.getSelection()?.isCollapsed) return;
        const key = keyOf(e);
        setTarget((now) => (now?.key === key && now.via === 'tap' ? null : { key, via: 'tap' }));
      },
    };
  }, []);

  return { target: enabled ? target : null, setTarget, rowHandlers };
}

export type RowHandlers = ReturnType<typeof usePostActions>['rowHandlers'];
