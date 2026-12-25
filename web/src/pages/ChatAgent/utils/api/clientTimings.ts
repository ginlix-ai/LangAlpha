/** Timings only the browser can take, which the server records as metrics. */
import { api } from '@/api/client';
import type { ThreadOpenTiming } from '@/lib/threadOpenTiming';

/** Fire and forget: a reading lost is one sample fewer, so a stalled one is
 *  given up rather than held open. */
export function reportThreadOpen(timing: ThreadOpenTiming): void {
  void api.post('/api/v1/client-timings/thread-open', timing, { timeout: 10_000 }).catch(() => {});
}
