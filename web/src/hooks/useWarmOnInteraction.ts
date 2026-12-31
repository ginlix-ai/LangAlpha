import { useEffect } from 'react';

import { useLatestRef } from '@/hooks/useLatestRef';

/** How long after a warm the next interaction warms again. The server stops a
 *  computer 5 minutes after a warm no message followed
 *  (`idle_stop`'s shortest `warm`), so this is under that: someone working in the
 *  app keeps their computer up, and one who leaves lets it stop. */
export const REWARM_AFTER_MS = 4 * 60 * 1000;

/** How long after the user stops their computer the next interaction may start
 *  it again. */
export const REWARM_AFTER_POWER_MS = 10 * 60 * 1000;

/** A modifier alone is no sign of work here: ⌘-Tab and Alt-Tab hand the page
 *  the modifier on their way to another app. */
const MODIFIER_KEYS = new Set(['Alt', 'AltGraph', 'CapsLock', 'Control', 'Fn', 'Meta', 'OS', 'Shift']);

/** Marks a control that starts, stops or archives a computer. Using one is the
 *  user setting the computer's state, which a warm would race: a start sent
 *  with a Stop click can undo it. So it warms nothing, and the next warm waits
 *  `REWARM_AFTER_POWER_MS`, or the click after a stop would restart it. */
const POWER_CONTROL = '[data-computer-power]';

/** Enter in a form's field presses the form's button, wherever that is drawn. */
function usesPowerControl(event: Event): boolean {
  if (!(event.target instanceof Element)) return false;
  if (event.target.closest(POWER_CONTROL)) return true;
  return event instanceof KeyboardEvent && event.key === 'Enter' && event.target instanceof HTMLInputElement
    && Array.from(event.target.form?.elements ?? []).some((control) => control.matches(POWER_CONTROL));
}

export interface WarmTurn {
  /** False once a power control was used, or the page left, since this warm
   *  was asked for: one still being prepared then must not start anything. */
  current: () => boolean;
  /** Nothing was started, so the next interaction asks again. */
  retry: () => void;
}

/**
 * Calls `warm` on a click, tap or key press in the app, then on the first one
 * `REWARM_AFTER_MS` after each. Opening or returning to the app does not count,
 * so a tab left open or only glanced at warms nothing; neither does the click
 * that brings a background window forward on macOS, which never reaches the
 * page. `key` names what is warmed: null warms nothing, and a new one starts
 * over. `warmed`: opening the page already warmed it.
 */
export function useWarmOnInteraction(
  key: string | null,
  warm: (turn: WarmTurn) => void,
  { warmed = false }: { warmed?: boolean } = {},
): void {
  const warmRef = useLatestRef(warm);

  useEffect(() => {
    if (key === null) return undefined;
    let generation = 0;
    let nextWarmAt = warmed ? Date.now() + REWARM_AFTER_MS : -Infinity;
    const onInteraction = (event: Event) => {
      if (usesPowerControl(event)) {
        generation += 1;
        nextWarmAt = Date.now() + REWARM_AFTER_POWER_MS;
        return;
      }
      if (Date.now() < nextWarmAt) return;
      nextWarmAt = Date.now() + REWARM_AFTER_MS;
      const asked = generation;
      const current = () => asked === generation;
      warmRef.current({ current, retry: () => { if (current()) nextWarmAt = -Infinity; } });
    };
    const onKeyDown = (event: KeyboardEvent) => {
      if (!MODIFIER_KEYS.has(event.key)) onInteraction(event);
    };
    // Capture, so a click a component stops from bubbling still counts.
    const options = { capture: true, passive: true };
    window.addEventListener('pointerdown', onInteraction, options);
    window.addEventListener('keydown', onKeyDown, options);
    return () => {
      generation += 1;
      window.removeEventListener('pointerdown', onInteraction, options);
      window.removeEventListener('keydown', onKeyDown, options);
    };
  }, [key, warmed, warmRef]);
}
