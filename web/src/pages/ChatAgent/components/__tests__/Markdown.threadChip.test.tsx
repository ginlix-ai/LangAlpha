/**
 * A link to one of the user's threads reads as a thread: a chip that opens it
 * in place, from the agent's reply or the user's own pasted link, and text in
 * a share, whose reader cannot open it.
 */
import { describe, it, expect, vi } from 'vitest';
import React from 'react';
import { act, fireEvent, render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryRouter, useLocation } from 'react-router';
import '@/i18n';

vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'dark', setTheme: () => {} }),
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
    <MemoryRouter initialEntries={['/chat/t/here']}>
      <RouteLeaveGuardContext value={guard}>
        <LinkActionsContext value={links}>
          <Markdown variant="chat" content={content} onOpenFile={() => {}} />
        </LinkActionsContext>
      </RouteLeaveGuardContext>
      <Where />
    </MemoryRouter>,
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
