import { useCallback, useEffect, useState } from 'react';

export interface DeferredRuns {
  reading: boolean;
  failed: boolean;
  retry: () => void;
}

/**
 * Reads the runs replay left out of a task while a view that shows them is up:
 * on opening, and again when a reload or an older page leaves out more.
 * `failed` holds until `retry`, which the view offers.
 */
export function useDeferredRuns(
  agentId: string | undefined,
  deferred: boolean,
  readRuns: ((agentId: string) => Promise<unknown>) | undefined,
): DeferredRuns {
  const [failedId, setFailedId] = useState<string | null>(null);
  const failed = deferred && failedId === agentId;
  const wanted = deferred && !failed ? agentId : undefined;
  useEffect(() => {
    if (!wanted || !readRuns) return;
    let current = true;
    void readRuns(wanted).then((landed) => {
      if (current && !landed) setFailedId(wanted);
    });
    return () => { current = false; };
  }, [wanted, readRuns]);
  const retry = useCallback(() => setFailedId(null), []);
  return { reading: !!wanted && !!readRuns, failed, retry };
}
