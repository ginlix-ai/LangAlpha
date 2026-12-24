/**
 * A link to one of the user's threads reads as a thread: a chip that opens it
 * in place, from the agent's reply or the user's own pasted link, and text in
 * a share, whose reader cannot open it.
 */
import { describe, it, expect, vi } from 'vitest';
import React from 'react';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import '@testing-library/jest-dom';
import { MemoryRouter, useLocation } from 'react-router';
import '@/i18n';

vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'dark', setTheme: () => {} }),
}));
const getThreadByHandle = vi.fn();
vi.mock('../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../utils/api')>()),
  getThreadByHandle: (...args: unknown[]) => getThreadByHandle(...args),
}));

import Markdown from '../Markdown';
import { LinkActionsContext, NO_LINK_ACTIONS, SHARE_LINK_ACTIONS, type LinkActions } from '../../contexts/LinkActionsContext';
import { RouteLeaveGuardContext, type RouteLeaveGuard } from '../../contexts/RouteLeaveGuardContext';

const ID = '3f2b8c1e-4d5a-4b6c-9e7f-0a1b2c3d4e5f';

function Where() {
  const { pathname, search, hash } = useLocation();
  return <output data-testid="where">{pathname + search + hash}</output>;
}

function show(content: string, links: LinkActions, guard: RouteLeaveGuard = (go) => go()) {
  return render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <MemoryRouter initialEntries={['/chat/t/here']}>
        <RouteLeaveGuardContext value={guard}>
          <LinkActionsContext value={links}>
            <Markdown variant="chat" content={content} onOpenFile={() => {}} />
          </LinkActionsContext>
        </RouteLeaveGuardContext>
        <Where />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('a link to a thread', () => {
  it('is a chip named by its words that opens the thread from the chat', () => {
    const openThread = vi.fn();
    show(`I checked [NVDA guidance watch](/chat/t/${ID}).`, { ...NO_LINK_ACTIONS, openThread });
    const chip = screen.getByRole('link', { name: 'NVDA guidance watch' });
    expect(chip).toHaveAttribute('data-thread-chip', ID);
    expect(chip).toHaveAttribute('href', `/chat/t/${ID}`);
    expect(fireEvent.click(chip)).toBe(false);
    expect(openThread).toHaveBeenCalledWith(ID, undefined);
  });

  it('names a pasted address as a conversation, the address on hover', () => {
    const url = `${window.location.origin}/chat/t/${ID}`;
    show(`look at ${url}`, NO_LINK_ACTIONS);
    const chip = screen.getByRole('link', { name: 'Conversation' });
    expect(chip).toHaveAttribute('data-thread-chip', ID);
    expect(chip).toHaveAttribute('title', `/chat/t/${ID}`);
  });

  it('is its words alone in a share', () => {
    show(`[NVDA guidance watch](/chat/t/${ID})`, SHARE_LINK_ACTIONS);
    expect(screen.queryByRole('link')).toBeNull();
    expect(screen.getByText('NVDA guidance watch')).toBeInTheDocument();
  });

  it('hands the opener its query and fragment, so the thread opens linked back with them', () => {
    const openThread = vi.fn();
    show(`[the chart](/chat/t/${ID}?file=chart.png#turn-3)`, { ...NO_LINK_ACTIONS, openThread });
    expect(fireEvent.click(screen.getByRole('link', { name: 'the chart' }))).toBe(false);
    expect(openThread).toHaveBeenCalledWith(ID, undefined, undefined, { search: '?file=chart.png', hash: '#turn-3' });
  });

  it('keeps its query on the route past the leave guard when nothing opens it in a chat', () => {
    const guard = vi.fn<RouteLeaveGuard>();
    show(`[the chart](/chat/t/${ID}?file=chart.png)`, NO_LINK_ACTIONS, guard);
    expect(fireEvent.click(screen.getByRole('link', { name: 'the chart' }))).toBe(false);
    expect(guard).toHaveBeenCalledTimes(1);
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/here');
    act(() => guard.mock.calls[0][0]());
    expect(screen.getByTestId('where')).toHaveTextContent(`/chat/t/${ID}?file=chart.png`);
  });

  it('leaves a modified click on such a link to the browser', () => {
    const guard = vi.fn<RouteLeaveGuard>();
    show(`[the chart](/chat/t/${ID}#turn-3)`, NO_LINK_ACTIONS, guard);
    expect(fireEvent.click(screen.getByRole('link', { name: 'the chart' }), { metaKey: true })).toBe(true);
    expect(guard).not.toHaveBeenCalled();
  });

  it('stays a plain link when it opens a task in the thread', () => {
    show(`[the task](/chat/t/${ID}/task-1)`, NO_LINK_ACTIONS);
    expect(screen.getByRole('link', { name: 'the task' })).not.toHaveAttribute('data-thread-chip');
  });
});

describe('a link to a thread by its handle', () => {
  const WS = '9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a';

  it('is the thread\'s chip, which opens the thread by its id once the handle is read', async () => {
    getThreadByHandle.mockReset().mockResolvedValue({ thread_id: ID, workspace_id: WS, handle: 'nvda-margins-4821', title: 'NVDA margins' });
    const openThread = vi.fn();
    show('See [NVDA margins](/chat/t/nvda-margins-4821#turn-2).', { ...NO_LINK_ACTIONS, openThread });
    const chip = screen.getByRole('link', { name: 'NVDA margins' });
    expect(chip).toHaveAttribute('data-thread-chip', 'nvda-margins-4821');
    await waitFor(() => expect(chip).toHaveAttribute('data-thread-chip', ID));
    expect(chip).toHaveAttribute('href', `/chat/t/${ID}#turn-2`);
    expect(fireEvent.click(chip)).toBe(false);
    expect(openThread).toHaveBeenCalledWith(ID, WS, undefined, { search: '', hash: '#turn-2' });
    expect(getThreadByHandle).toHaveBeenCalledTimes(1);
  });

  it('takes the handle\'s route, in place, before the read answers', () => {
    getThreadByHandle.mockReset().mockReturnValue(new Promise(() => {}));
    show('See [NVDA margins](/chat/t/nvda-margins-4821).', NO_LINK_ACTIONS);
    expect(fireEvent.click(screen.getByRole('link', { name: 'NVDA margins' }))).toBe(false);
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/nvda-margins-4821');
  });

  it('is its words alone once the handle is known to name no thread the person reaches', async () => {
    getThreadByHandle.mockReset().mockResolvedValue(null);
    show('See [NVDA margins](/chat/t/ghost-thread-9999).', NO_LINK_ACTIONS);
    await waitFor(() => expect(screen.queryByRole('link')).toBeNull());
    expect(screen.getByText('NVDA margins')).toBeInTheDocument();
  });

  it('stays a link to the handle when the read fails for another reason than a 404', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      getThreadByHandle.mockReset().mockRejectedValue(new Error('Network Error'));
      show('See [NVDA margins](/chat/t/nvda-margins-4821).', NO_LINK_ACTIONS);
      // Past every retry, so the read has settled as failed.
      await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
      expect(getThreadByHandle).toHaveBeenCalledTimes(3);
    } finally {
      vi.useRealTimers();
    }
    const chip = screen.getByRole('link', { name: 'NVDA margins' });
    expect(fireEvent.click(chip)).toBe(false);
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/nvda-margins-4821');
  });

  it('is its words alone in a share, and asks nothing', () => {
    getThreadByHandle.mockReset();
    show('[NVDA margins](/chat/t/nvda-margins-4821)', SHARE_LINK_ACTIONS);
    expect(screen.queryByRole('link')).toBeNull();
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });
});
