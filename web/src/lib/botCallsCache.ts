/**
 * What takes calls to workspace bots out of the pages that hold them. A page
 * reads again only its newest calls, so one the viewer may no longer read has
 * to leave the older ones here.
 */
import type { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import type { WorkspaceBotCall } from '@/types/workspaceBots';

/** Takes the calls `lost` names off every bot's page at once, and has what is
 *  on screen read again. A read already out may carry them, so it is dropped
 *  first, an older page's too. */
export function dropBotCalls(qc: QueryClient, lost: (call: WorkspaceBotCall) => boolean): void {
  const queryKey = queryKeys.workspaceBots.allCalls();
  void qc.cancelQueries({ queryKey });
  qc.setQueriesData<{ calls: WorkspaceBotCall[] }>({ queryKey }, (held) => (
    held?.calls.some(lost) ? { ...held, calls: held.calls.filter((call) => !lost(call)) } : undefined
  ));
  void qc.invalidateQueries({ queryKey });
}

/** The viewer lost a workspace: the calls made in its chats go, and with a
 *  bot that lives there all of its calls (`meta`, from `useWorkspaceBotCalls`). */
export function leaveBotCalls(qc: QueryClient, workspaceId: string): void {
  dropBotCalls(qc, (call) => call.chat.workspace_id === workspaceId);
  void qc.resetQueries({
    queryKey: queryKeys.workspaceBots.allCalls(), predicate: ({ meta }) => meta?.workspaceId === workspaceId,
  });
}

/** Lets every call held go, older pages too, for a page on screen to read its
 *  newest again: one bot's, or every bot's. */
export function startBotCallsOver(qc: QueryClient, botId?: string): void {
  void qc.resetQueries({ queryKey: botId ? queryKeys.workspaceBots.calls(botId) : queryKeys.workspaceBots.allCalls() });
}

/** The workspaces the calls held come from: their chats', and their bots' own. */
export function botCallWorkspaces(qc: QueryClient): string[] {
  return qc.getQueryCache().findAll({ queryKey: queryKeys.workspaceBots.allCalls() }).flatMap(({ meta, state }) => {
    const { calls = [] } = (state.data ?? {}) as { calls?: WorkspaceBotCall[] };
    return [...(typeof meta?.workspaceId === 'string' ? [meta.workspaceId] : []), ...calls.map((call) => call.chat.workspace_id)];
  });
}
