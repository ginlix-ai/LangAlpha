import { userLocalStorage } from '@/lib/userStorage';

/**
 * Where each market chat's thread pointer is kept, per workspace and symbol.
 * Its own module, because the shell clears a deleted workspace's pointers on
 * first load while reading and writing one (`threadPersistence.ts`) needs
 * the exchange spellings, which first load does not.
 */
export const MARKET_THREAD_PREFIX = 'marketview_thread_id_';

/**
 * Removes every marketview_thread_id entry for the given workspace, across all
 * symbols. Mirrors ChatAgent's `removeStoredThreadId(workspaceId)` cleanup —
 * call when a workspace is deleted so its symbol-specific pointers don't
 * outlive it.
 */
export function clearAllMarketThreadsForWorkspace(
  workspaceId: string | null | undefined,
): void {
  if (!workspaceId) return;
  userLocalStorage.removeByPrefix(`${MARKET_THREAD_PREFIX}${workspaceId}_`);
}
