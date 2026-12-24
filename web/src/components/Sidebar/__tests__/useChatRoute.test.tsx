/**
 * The sidebar reads the chat's thread from the URL. A thread named by its
 * handle is no thread yet (the chat's route shows it under its id), so the
 * sidebar never asks for a thread by a handle.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { renderHook } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';

const lookups = vi.fn();
vi.mock('@/pages/ChatAgent/utils/threadQueries', () => ({
  threadDetailQuery: (threadId: string) => ({
    queryKey: ['threads', 'detail', threadId],
    queryFn: () => {
      lookups(threadId);
      return new Promise(() => {});
    },
  }),
}));

import { useChatRoute } from '../useChatRoute';

const ID = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';

function at(path: string) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const wrapper = ({ children }: { children: React.ReactNode }) => (
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>{children}</MemoryRouter>
    </QueryClientProvider>
  );
  return renderHook(() => useChatRoute(), { wrapper }).result.current;
}

describe('useChatRoute', () => {
  beforeEach(() => lookups.mockReset());

  it('looks up the workspace of a thread named by id', () => {
    expect(at(`/chat/t/${ID}`)).toEqual({ currentThreadId: ID, currentWorkspaceId: null, resolvingWorkspace: true });
    expect(lookups).toHaveBeenCalledWith(ID);
  });

  it('reads a thread named by its handle as none, and asks nothing', () => {
    expect(at('/chat/t/nvda-margins-4821')).toEqual({ currentThreadId: null, currentWorkspaceId: null, resolvingWorkspace: false });
    expect(lookups).not.toHaveBeenCalled();
  });
});
