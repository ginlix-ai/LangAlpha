import { useEffectEvent, useLayoutEffect, useRef } from 'react';
import { useLocation } from 'react-router';

/**
 * Takes what the address asks for (`take`) once per navigation, as soon as
 * `ready`. A view the ChatView cache keeps off screen sees the navigations
 * that pass it by, so Back to an address it took before is taken again, while
 * a pane only hidden and shown again under one address is left where it is.
 */
export function useArrival(ready: boolean, take: () => void) {
  const { key } = useLocation();
  const seenRef = useRef<string | null>(null);
  const dueRef = useRef(false);
  const onArrival = useEffectEvent(take);
  useLayoutEffect(() => {
    if (seenRef.current !== key) {
      seenRef.current = key;
      dueRef.current = true;
    }
    if (!ready || !dueRef.current) return;
    dueRef.current = false;
    onArrival();
  }, [ready, key]);
}
