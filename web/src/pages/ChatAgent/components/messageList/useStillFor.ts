import { useEffect, useState } from 'react';

/** How long a turn must show no other sign of life before the mark fades back
 *  in. Longer than a token-cadence gap or the hand-over from one step to the
 *  next, shorter than a thinking pause. */
export const QUIET_MS = 700;

/** Whether `busy` has stayed false for `ms`. Turns false the moment it holds. */
export function useStillFor(busy: boolean, ms: number): boolean {
  const [still, setStill] = useState(!busy);
  if (busy && still) setStill(false);
  useEffect(() => {
    if (busy) return;
    const timer = setTimeout(() => setStill(true), ms);
    return () => clearTimeout(timer);
  }, [busy, ms]);
  return still;
}

