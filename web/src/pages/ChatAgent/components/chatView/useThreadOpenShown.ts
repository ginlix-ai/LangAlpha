import { useLayoutEffect } from 'react';
import { useLocation } from 'react-router';
import { threadShown } from '@/lib/threadOpenTiming';
import { reportThreadOpen } from '../../utils/api';

/**
 * Tells `lib/threadOpenTiming` once the commit that shows the thread's
 * transcript is painted: the history load's last commit draws the whole of it,
 * already scrolled to its place (`useChatScroll`), and a timer set from the
 * next frame runs after that frame is painted. Reports the reading, if the open
 * has one. Runs again at each navigation, so a view that was on screen already
 * (back from a subagent's page) spends the open it had nothing to load for,
 * rather than leave it to whatever reload comes next.
 */
export function useThreadOpenShown({ threadId, isActive, isLoadingHistory, hasTranscript }: {
  threadId: string;
  isActive: boolean;
  isLoadingHistory: boolean;
  hasTranscript: boolean;
}): void {
  const { pathname } = useLocation();
  const shown = isActive && !isLoadingHistory;
  useLayoutEffect(() => {
    if (!shown) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const frame = requestAnimationFrame(() => {
      timer = setTimeout(() => {
        const timing = threadShown(threadId, hasTranscript);
        if (timing) reportThreadOpen(timing);
      }, 0);
    });
    return () => {
      cancelAnimationFrame(frame);
      clearTimeout(timer);
    };
  }, [threadId, shown, hasTranscript, pathname]);
}
