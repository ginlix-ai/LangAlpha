/**
 * A workspace bot in the sidebar's Bots section: a row like the person's
 * own, among them in the list's order, its avatar marked with its workspace
 * and its name followed by where it lives, opening the person's private chat
 * with it, made on the first open. It has no threads of the person's under it, and its settings only for
 * those who may change it. No group of its own: the list is the one place.
 */
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import type { Bot } from '@/types/bots';
import { loadNavTreeKit } from '../../navTreeKit';
import { BotsSection } from '../BotsSection';
import { botsClient, makeBot } from './fixtures';

vi.mock('@/api/bots', () => ({ listBots: vi.fn(), listBotThreads: vi.fn() }));
vi.mock('@/api/workspaceBots', () => ({ openWorkspaceBotChat: vi.fn() }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: vi.fn(() => false) }));
import { listBotThreads, listBots } from '@/api/bots';
import { openWorkspaceBotChat } from '@/api/workspaceBots';

const sage = (mayEdit = false, overrides: Partial<Bot> = {}) => makeBot({
  bot_id: 'b-sage', name: 'Sage', handle: 'sage', thread_id: 't-sage', thread_workspace_id: 'ws-acme',
  shared: { workspace_id: 'ws-acme', workspace_name: 'Acme', may_edit: mayEdit },
  ...overrides,
});

function Where() {
  return <div data-testid="where">{useLocation().pathname}</div>;
}

function renderSection(bots: Bot[], path = '/chat', currentThreadId: string | null = null) {
  const client = botsClient({ bots });
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <BotsSection currentThreadId={currentThreadId} />
        <Routes><Route path="*" element={<Where />} /></Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return client;
}

const sageRow = () => screen.getByRole('group', { name: 'Sage in Acme' });

describe("a workspace bot's row", () => {
  beforeAll(() => loadNavTreeKit());
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(listBotThreads).mockResolvedValue({ threads: [], total: 0 } as never);
  });

  it("sits among the person's own bots in the list's order, as a bot row", () => {
    renderSection([makeBot(), sage(), makeBot({ bot_id: 'b2', name: 'Ledger', thread_id: 't-2' })]);
    const groups = screen.getAllByRole('group').filter((g) => g.hasAttribute('data-bot-id'));
    expect(groups.map((g) => g.getAttribute('aria-label'))).toEqual(['Scout', 'Sage in Acme', 'Ledger']);
    expect(screen.getAllByTestId('bot-row')).toHaveLength(3);
    expect(screen.queryByTestId('sidebar-shared-bots')).toBeNull();
    expect(screen.queryByTestId('shared-bot-row')).toBeNull();
  });

  it("marks its avatar with its workspace and names it after the bot, and the person's own carries neither", async () => {
    renderSection([makeBot(), sage()]);
    expect(await within(sageRow()).findByTestId('bot-owner-badge')).toHaveTextContent('A');
    expect(within(sageRow()).getByTestId('bot-row-workspace')).toHaveTextContent('in Acme');
    const own = screen.getByRole('group', { name: 'Scout' });
    expect(within(own).queryByTestId('bot-owner-badge')).toBeNull();
    expect(within(own).queryByTestId('bot-row-workspace')).toBeNull();
  });

  it('says it is in a shared workspace where the server has no name for it', () => {
    renderSection([sage(false, { shared: { workspace_id: 'ws-acme', workspace_name: null, may_edit: false } })]);
    const row = screen.getByRole('group', { name: 'Sage in a shared workspace' });
    expect(within(row).getByTestId('bot-row-workspace')).toHaveTextContent('in a shared workspace');
  });

  it('opens its conversation', async () => {
    renderSection([sage()]);
    await userEvent.click(within(sageRow()).getByTestId('bot-row'));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-sage');
  });

  it('asks for no handed-off threads and draws no chevron', () => {
    renderSection([sage()]);
    expect(listBotThreads).not.toHaveBeenCalled();
    expect(screen.queryByTestId('bot-fold')).toBeNull();
    expect(screen.queryByTestId('bot-threads')).toBeNull();
  });

  it('has no options for someone who may only talk to it', () => {
    renderSection([sage(false)]);
    expect(within(sageRow()).queryByRole('button', { name: 'Options for Sage' })).toBeNull();
  });

  it('opens the workspace bot settings page from its options for an editor', async () => {
    const user = userEvent.setup();
    renderSection([sage(true)]);
    await user.click(within(sageRow()).getByRole('button', { name: 'Options for Sage' }));
    await user.click(await screen.findByRole('menuitem', { name: 'Settings' }));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/workspace-bots/b-sage');
  });

  it('is selected on its settings page', () => {
    renderSection([sage(true)], '/chat/workspace-bots/b-sage');
    expect(within(sageRow()).getByTestId('bot-row')).toHaveAttribute('aria-current', 'page');
  });

  it("reads the person's own chat with it, their words marked as theirs", () => {
    renderSection([sage(false, { last_message: { author: 'user', text: 'close the month', at: '2026-12-01T00:00:00Z' } })]);
    expect(within(sageRow()).getByTestId('bot-row-line')).toHaveTextContent(/^You: close the month$/);
  });

  it('makes the private chat on its first open, and opens it', async () => {
    vi.mocked(openWorkspaceBotChat).mockResolvedValue({ thread_id: 't-mine', workspace_id: 'ws-acme' });
    vi.mocked(listBots).mockResolvedValue([sage(false, { thread_id: 't-mine' })]);
    const client = renderSection([sage(false, { thread_id: null, thread_workspace_id: null })]);
    await userEvent.click(within(sageRow()).getByTestId('bot-row'));
    await waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-mine'));
    expect(openWorkspaceBotChat).toHaveBeenCalledWith('b-sage');
    expect(client.getQueryData<Bot[]>(queryKeys.bots.list())?.[0].thread_id).toBe('t-mine');
  });

  it('is selected on the calls to it, before any private chat too', () => {
    renderSection([sage(false, { thread_id: null, thread_workspace_id: null })], '/chat/bots/b-sage/calls');
    expect(within(sageRow()).getByTestId('bot-row')).toHaveAttribute('aria-current', 'page');
  });

  it('is selected on the work behind a call to it', async () => {
    const client = renderSection([sage()], '/chat/t/t-work', 't-work');
    act(() => {
      client.setQueryData(queryKeys.threads.detail('t-work'), {
        thread_id: 't-work', workspace_id: 'ws-acme', bot_id: 'b-sage', bot_role: 'conversation',
        bot_chat: { thread_id: 't-chat', title: 'Close', workspace_id: 'ws-acme', workspace_name: 'Acme' },
      });
    });
    await waitFor(() => expect(within(sageRow()).getByTestId('bot-row')).toHaveAttribute('aria-current', 'page'));
  });
});
