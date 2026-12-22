import { useEffect, type RefObject } from 'react';
import { flushSync } from 'react-dom';
import { UNCLIP_EVENT } from '../../utils/anchoredToggle';

/**
 * Opens a bounded block when a jump lands on words inside it
 * (`announceUnclip`). Drawn open before the event returns, so the jump
 * measures where the words end up.
 */
export function useUnclip(clipRef: RefObject<HTMLElement | null>, enabled: boolean, setExpanded: (open: boolean) => void): void {
  useEffect(() => {
    const clip = clipRef.current;
    if (!enabled || !clip) return;
    const open = () => {
      flushSync(() => setExpanded(true));
      // Opened by hand a moment ago, its tween still holds the bound.
      for (const tween of clip.getAnimations?.() ?? []) tween.cancel();
    };
    clip.addEventListener(UNCLIP_EVENT, open);
    return () => clip.removeEventListener(UNCLIP_EVENT, open);
  }, [clipRef, enabled, setExpanded]);
}
