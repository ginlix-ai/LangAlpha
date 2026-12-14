/**
 * A thread's handle in an agent's words opens the thread: at once when a
 * list the app holds says the person's own thread carries the handle, after
 * one read of the handle otherwise, and never when the handle names nothing, which stays the words
 * it was.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import React from 'react';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import '@testing-library/jest-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import '@/i18n';
import { queryKeys } from '@/lib/queryKeys';

vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'dark', setTheme: () => {} }),
}));

const getThreadByHandle = vi.fn();
vi.mock('../../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../../utils/api')>()),
  getThreadByHandle: (...args: unknown[]) => getThreadByHandle(...args),
}));

import TextMessageContent from '../../TextMessageContent';
import { featuresQuery } from '@/hooks/useFeatures';
import type { FeatureState } from '@/types/api';
import { LinkActionsContext, NO_LINK_ACTIONS, SHARE_LINK_ACTIONS } from '../../../contexts/LinkActionsContext';

const ME = 'user-me';
// The person's own thread, as a shared workspace's list says so.
const KNOWN = {
  thread_id: '3f2b8c1e-4d5a-4b6c-9e7f-0a1b2c3d4e5f', workspace_id: 'ws-1', title: 'NVDA margins deep dive', handle: 'nvda-margins-4821',
  shared: { created_by: { user_id: ME, name: null }, shared_with_workspace: true, others_sent: false },
};

function show(content: string, { link = true, feature = true, actions = NO_LINK_ACTIONS, openThread = vi.fn() } = {}) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(featuresQuery.queryKey, { features: [{ key: 'thread_handles', enabled: feature } as FeatureState] });
  client.setQueryData(queryKeys.user.me(), { user_id: ME });
  client.setQueryData(queryKeys.threads.page('ws-1', 20), { threads: [KNOWN], total: 1, limit: 20, offset: 0 });
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <LinkActionsContext value={{ ...actions, openThread }}>
          <TextMessageContent content={content} isStreaming={false} linkHandles={link} />
        </LinkActionsContext>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return { openThread };
}

beforeEach(() => getThreadByHandle.mockReset());

describe('a thread handle in an agent\'s words', () => {
  it("opens the person's own thread a loaded list names, with no read of its own", () => {
    const { openThread } = show('I gave it to nvda-margins-4821 an hour ago.');
    const link = screen.getByRole('link', { name: 'nvda-margins-4821' });
    expect(link).toHaveAttribute('href', `/chat/t/${KNOWN.thread_id}`);
    fireEvent.click(link);
    expect(openThread).toHaveBeenCalledWith(KNOWN.thread_id, 'ws-1');
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });

  it('links a handle in backticks too', () => {
    show('Check `nvda-margins-4821`.');
    expect(screen.getByRole('link', { name: 'nvda-margins-4821' })).toBeInTheDocument();
  });

  it('reads an unknown handle once and links it when it names a thread', async () => {
    getThreadByHandle.mockResolvedValue({ thread_id: 'b1c2d3e4-0000-4000-8000-000000000001', workspace_id: 'ws-2', handle: 'rates-outlook-1033', title: 'Rates' });
    show('Also rates-outlook-1033, and again rates-outlook-1033.');
    expect(screen.queryByRole('link')).toBeNull();
    await waitFor(() => expect(screen.getAllByRole('link', { name: 'rates-outlook-1033' })).toHaveLength(2));
    expect(getThreadByHandle).toHaveBeenCalledTimes(1);
  });

  it('leaves a handle that names nothing as the words it was', async () => {
    getThreadByHandle.mockResolvedValue(null);
    show('Not a thread: fy-2025.');
    await act(async () => {});
    expect(getThreadByHandle).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole('link')).toBeNull();
    expect(screen.getByText('Not a thread: fy-2025.')).toBeInTheDocument();
  });

  it('does nothing for words that are not the agent\'s', () => {
    show('I gave it to nvda-margins-4821.', { link: false });
    expect(screen.queryByRole('link')).toBeNull();
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });

  it('does nothing where the deployment has handles off', () => {
    show('I gave it to nvda-margins-4821.', { feature: false });
    expect(screen.queryByRole('link')).toBeNull();
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });

  it('does nothing on a share, whose reader cannot open threads', () => {
    show('I gave it to nvda-margins-4821.', { actions: SHARE_LINK_ACTIONS });
    expect(screen.queryByRole('link')).toBeNull();
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });
});
