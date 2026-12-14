import { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import type { Bot } from '@/types/bots';

export function makeBot(overrides: Partial<Bot> = {}): Bot {
  return {
    bot_id: 'b1',
    name: 'Scout',
    handle: 'scout',
    description: 'Watches the chip names I follow and tells me what moved.',
    reach: 'all',
    workspace_id: null,
    settings: {},
    thread_id: 't-bot',
    thread_workspace_id: 'ws-home',
    conversation: null,
    created_at: '2026-12-01T00:00:00Z',
    updated_at: '2026-12-01T00:00:00Z',
    ...overrides,
  };
}

/** A client whose features read has the bots flag set, and whose bots list
 *  holds `bots` (left unread when undefined). */
export function botsClient({ on = true, bots }: { on?: boolean; bots?: Bot[] } = {}): QueryClient {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: Infinity, staleTime: Infinity }, mutations: { retry: false } },
  });
  client.setQueryData(queryKeys.features.list(), { features: [{ key: 'bots', enabled: on }] });
  if (bots) client.setQueryData(queryKeys.bots.list(), bots);
  return client;
}
