/**
 * A workspace bot's conversation keeps what it was made as (a person's
 * private chat, or the bot's calls), which the server holds with a 409, so
 * the privacy row and the composer's chip offer no change there; any other
 * thread of the workspace, a bot's handed-off work included, still does.
 */
import { describe, it, expect, vi } from 'vitest';
import { renderHook } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { queryKeys } from '@/lib/queryKeys';
import type { Thread } from '@/types/api';
import { useThreadPrivacy } from '../useThreadPrivacy';

vi.mock('@/hooks/useSharedWorkspaces', () => ({
  useSharedEntry: () => ({ workspace: { name: 'Research' }, shared: { can_manage: false } }),
}));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'dan' } }) }));

const thread = (over: Partial<Thread>): Thread =>
  ({
    thread_id: 't-1',
    workspace_id: 'w-1',
    shared: { shared_with_workspace: false, others_sent: false, created_by: { user_id: 'dan' } },
    ...over,
  }) as unknown as Thread;

function run(over: Partial<Thread>) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  client.setQueryData(queryKeys.threads.detail('t-1'), thread(over));
  const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>;
  return renderHook(() => useThreadPrivacy('t-1', 'w-1'), { wrapper }).result.current;
}

describe('useThreadPrivacy in a workspace bot conversation', () => {
  it('offers no privacy change in a private chat with the bot', () => {
    const view = run({ bot_id: 'b-1', bot_role: 'conversation' });
    expect(view.privacy).toBeNull();
    expect(view.chip).toBeNull();
  });

  it('still offers it on work the bot handed off', () => {
    const view = run({ bot_id: 'b-1', bot_role: 'work' });
    expect(view.privacy?.canChange).toBe(true);
    expect(view.chip).not.toBeNull();
  });
});
