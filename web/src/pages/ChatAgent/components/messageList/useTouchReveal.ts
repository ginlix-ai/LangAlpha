import { useEffect, useRef, useState, type MouseEvent, type PointerEvent } from 'react';

/** How long a touch holds a bubble before its actions show. */
const LONG_PRESS_MS = 450;
/** How far a touch may drift and still be a press, in px. */
const PRESS_SLOP_PX = 10;

/** What a touch has revealed of a turn: nothing, its line, or its actions. */
export type TouchRevealed = 'none' | 'line' | 'actions';

/**
 * A touch reveals what a pointer's hover would: a tap shows a turn's line, a
 * long press its actions. A tap on a control inside does its own thing.
 * Returns no handlers when off, so a column that does not reveal takes none.
 */
export function useTouchReveal(enabled: boolean): {
  revealed: TouchRevealed;
  handlers: {
    onPointerDown: (e: PointerEvent) => void;
    onPointerMove: (e: PointerEvent) => void;
    onPointerUp: () => void;
    onPointerCancel: () => void;
    onClick: (e: MouseEvent) => void;
  } | undefined;
} {
  const [revealed, setRevealed] = useState<TouchRevealed>('none');
  const press = useRef<{ timer: ReturnType<typeof setTimeout> | null; x: number; y: number; long: boolean; touch: boolean }>({
    timer: null, x: 0, y: 0, long: false, touch: false,
  });
  useEffect(() => () => {
    if (press.current.timer) clearTimeout(press.current.timer);
  }, []);
  const endPress = () => {
    if (press.current.timer) clearTimeout(press.current.timer);
    press.current.timer = null;
  };
  const handlers = enabled ? {
    onPointerDown: (e: PointerEvent) => {
      endPress();
      press.current = { timer: null, x: e.clientX, y: e.clientY, long: false, touch: e.pointerType === 'touch' };
      if (!press.current.touch) return;
      press.current.timer = setTimeout(() => {
        press.current.long = true;
        setRevealed('actions');
      }, LONG_PRESS_MS);
    },
    onPointerMove: (e: PointerEvent) => {
      if (press.current.timer && Math.hypot(e.clientX - press.current.x, e.clientY - press.current.y) > PRESS_SLOP_PX) endPress();
    },
    onPointerUp: endPress,
    onPointerCancel: endPress,
    onClick: (e: MouseEvent) => {
      if (!press.current.touch || press.current.long) return;
      if ((e.target as Element).closest('a, button, input, textarea, select, [role="button"]')) return;
      setRevealed((r) => (r === 'none' ? 'line' : 'none'));
    },
  } : undefined;
  return { revealed, handlers };
}
