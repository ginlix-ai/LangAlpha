import { useCallback, useEffect, useRef, useState } from 'react';
import { ANNOUNCEMENTS } from './registry';
import { latestReleaseVersion } from './engine/whatsNew';
import type { useOnboardingPrefs } from './useOnboardingPrefs';

const RETRY_FIRST_MS = 1_000;
/** So a stamp lands within half a minute of the server taking writes again. */
const RETRY_MAX_MS = 30_000;

/**
 * Stamps the first run of the account `owed` one, once, so brand-new users
 * start "caught up" (page intros, not a What's-New backlog). An account
 * switched to in place is stamped as its own, without the last one's wait.
 *
 * A refused write is sent again after a wait that doubles, or as soon as the
 * browser is back online. Only that wait may send it: the rollback and refetch
 * of a refused write move the prefs, and so `owed`, twice, and an effect that
 * answered those would send the write again for as long as the server refused
 * it. Offline sends nothing: React Query holds a write until the link returns.
 *
 * Returns `restamp`, for a reset that takes the stamp away.
 */
export function useFirstRunStamp(
  owed: string | null,
  ensureFirstRun: ReturnType<typeof useOnboardingPrefs>['ensureFirstRun'],
): () => void {
  const stampedRef = useRef<string | null>(null);
  const retryRef = useRef<{ delay: number; of?: string; cancel?: () => void }>({ delay: RETRY_FIRST_MS });
  const [recheck, setRecheck] = useState(0);

  useEffect(() => {
    const retry = retryRef.current;
    return () => retry.cancel?.();
  }, []);

  useEffect(() => {
    if (!owed || stampedRef.current === owed) return;
    const retry = retryRef.current;
    if (retry.of !== owed) {
      retry.of = owed;
      retry.delay = RETRY_FIRST_MS;
    }
    const again = () => {
      // The last account's: while it was out, the writer refused this one's.
      if (retry.of !== owed) return setRecheck((n) => n + 1);
      retry.cancel?.();
      const wake = () => {
        retry.cancel?.();
        stampedRef.current = null;
        setRecheck((n) => n + 1);
      };
      const online = () => {
        retry.delay = RETRY_FIRST_MS;
        wake();
      };
      // Spread, so tabs a failure caught together do not all ask together.
      const timer = setTimeout(wake, retry.delay * (0.7 + Math.random() * 0.3));
      window.addEventListener('online', online);
      retry.cancel = () => {
        clearTimeout(timer);
        window.removeEventListener('online', online);
      };
      retry.delay = Math.min(retry.delay * 2, RETRY_MAX_MS);
    };
    retry.cancel?.();
    stampedRef.current = owed;
    // Refused unsent (a cold cache): the prefs arriving run this again.
    if (!ensureFirstRun(latestReleaseVersion(ANNOUNCEMENTS), { onError: again })) stampedRef.current = null;
  }, [owed, ensureFirstRun, recheck]);

  return useCallback(() => {
    stampedRef.current = null;
  }, []);
}
