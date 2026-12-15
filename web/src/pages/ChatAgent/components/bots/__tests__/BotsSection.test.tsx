/**
 * The sidebar's Bots section: a row per bot that opens its conversation, the
 * threads it handed off nested under it (three, then "Show N more"), the
 * display option that turns the nesting off, and the quiet row offered while
 * there are no bots.
 */
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import { resetNavPrefs, setNavPrefs } from '../../../utils/navPrefs';
import { resetNavPanelExpansion, toggleBotFold } from '../../navExpansionStore';
import { loadNavTreeKit } from '../../navTreeKit';
import { BotsSection } from '../BotsSection';
import { useBotsLead } from '../useBotsLead';
import { botsClient, makeBot } from './fixtures';

vi.mock('@/api/bots', () => ({
  listBots: vi.fn(),
  listBotThreads: vi.fn(),
  suggestBot: vi.fn(),
  createBot: vi.fn(),
  updateBot: vi.fn(),
  deleteBot: vi.fn(),
}));
import { listBots, listBotThreads } from '@/api/bots';
const mockListBotThreads = vi.mocked(listBotThreads);

const work = (n: number) => Array.from({ length: n }, (_, i) => ({
  thread_id: `w-${i + 1}`,
  workspace_id: 'ws-semis',
  title: `Work ${i + 1}`,
  bot_id: 'b1',
  bot_role: 'work' as const,
  current_status: 'completed',
  updated_at: '2026-12-01T00:00:00Z',
}));

function Where() {
  const location = useLocation();
  return <div data-testid="where">{location.pathname}</div>;
}

function renderSection(client: QueryClient, currentThreadId: string | null = null, path = '/chat') {
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <BotsSection currentThreadId={currentThreadId} />
        <Routes><Route path="*" element={<Where />} /></Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('BotsSection', () => {
  // The section folds with the tree's interactive kit once it has loaded; had
  // first, no swap remounts the rows partway through a test.
  beforeAll(() => loadNavTreeKit());

  beforeEach(() => {
    vi.clearAllMocks();
    resetNavPrefs();
    resetNavPanelExpansion();
    mockListBotThreads.mockImplementation(async (_botId, limit) => {
      const all = work(8);
      return { threads: all.slice(0, limit), total: all.length } as never;
    });
  });

  it('asks for no bots while the feature is off', () => {
    renderSection(botsClient({ on: false }));
    expect(listBots).not.toHaveBeenCalled();
    expect(screen.queryByTestId('bot-row')).toBeNull();
  });

  it.each(['hover', 'focus'])('shows the last run on %s even with a new selection', async (trigger) => {
    const client = botsClient({ bots: [makeBot()] });
    client.setQueryData(queryKeys.threads.botConversations(), { threads: [{
      thread_id: 't-bot', llm_model: 'other', reasoning_effort: 'low',
      latest_run_model: 'claude-sonnet-4-6',
    }] });
    client.setQueryData(queryKeys.models.all, {
      model_metadata: { 'claude-sonnet-4-6': { display_name: 'Claude Sonnet 4.6', provider: 'anthropic' } },
    });
    renderSection(client);
    const row = screen.getByTestId('bot-row');
    if (trigger === 'hover') await userEvent.hover(row);
    else {
      await userEvent.tab();
      await userEvent.tab();
      expect(row).toHaveFocus();
    }
    const name = await screen.findByText('Sonnet 4.6');
    expect(name).toBeVisible();
    expect(name.previousElementSibling?.tagName).toBe('IMG');
    if (trigger === 'focus') {
      await userEvent.tab();
      await waitFor(() => expect(name).not.toBeInTheDocument());
    }
    expect(listBots).not.toHaveBeenCalled();
  });

  it('keeps the card open through a pointer press when the title has focus', async () => {
    const user = userEvent.setup();
    const client = botsClient({ bots: [makeBot()] });
    client.setQueryData(queryKeys.threads.botConversations(), {
      threads: [{ thread_id: 't-bot', handle: 'scout-1234' }],
    });
    renderSection(client);
    await user.tab();
    await user.tab();
    expect(screen.getByTestId('bot-row')).toHaveFocus();
    await user.hover(screen.getByTestId('bot-row'));
    const copy = await screen.findByTestId('thread-handle');
    await user.pointer({ target: copy, keys: '[MouseLeft>]' });
    expect(copy).toBeVisible();
    await user.pointer({ target: copy, keys: '[/MouseLeft]' });
    await waitFor(async () => expect(await navigator.clipboard.readText()).toBe('scout-1234'));
  });

  it('leads with the section, then the header it is handed', () => {
    const header = <div data-testid="ws-header" />;
    function Lead() {
      return <>{useBotsLead(header, null)}</>;
    }
    render(
      <QueryClientProvider client={botsClient({ bots: [makeBot()] })}>
        <MemoryRouter>
          <Lead />
        </MemoryRouter>
      </QueryClientProvider>,
    );
    const section = screen.getByTestId('sidebar-bots');
    expect(section.compareDocumentPosition(screen.getByTestId('ws-header')) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(section).not.toContainElement(screen.getByTestId('ws-header'));
  });

  it('nests the newest three handed-off threads under their bot, then offers the rest', async () => {
    renderSection(botsClient({ bots: [makeBot()] }));
    const group = screen.getByRole('group', { name: 'Scout' });
    await waitFor(() => expect(within(group).getByTestId('bot-threads')).toBeInTheDocument());
    const nested = within(within(group).getByTestId('bot-threads'));
    expect(nested.getByText('Work 1')).toBeInTheDocument();
    expect(nested.getByText('Work 3')).toBeInTheDocument();
    expect(nested.queryByText('Work 4')).toBeNull();
    expect(mockListBotThreads).toHaveBeenCalledWith('b1', 3);

    await userEvent.click(nested.getByRole('button', { name: 'Show 5 more' }));
    await waitFor(() => expect(nested.getByText('Work 8')).toBeInTheDocument());
    expect(mockListBotThreads).toHaveBeenLastCalledWith('b1', 13);
    expect(nested.queryByRole('button', { name: /more/ })).toBeNull();
  });

  it('opens the conversation from the bot row', async () => {
    renderSection(botsClient({ bots: [makeBot()] }));
    await userEvent.click(screen.getByTestId('bot-row'));
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-bot');
  });

  it('marks the open conversation as the current page', () => {
    renderSection(botsClient({ bots: [makeBot()] }), 't-bot');
    expect(screen.getByTestId('bot-row')).toHaveAttribute('aria-current', 'page');
  });

  it('keeps the threads out from under the bot when the display option is off', async () => {
    setNavPrefs({ groupBotThreads: false });
    renderSection(botsClient({ bots: [makeBot()] }));
    expect(screen.getByTestId('bot-row')).toBeInTheDocument();
    expect(screen.queryByTestId('bot-threads')).toBeNull();
    expect(mockListBotThreads).not.toHaveBeenCalled();
  });

  it('offers one quiet New bot row while there are no bots', () => {
    renderSection(botsClient({ bots: [] }));
    expect(screen.getByTestId('bots-empty-new')).toHaveTextContent('New bot');
    expect(screen.queryByTestId('bot-row')).toBeNull();
  });

  it('puts the + where the keyboard reaches it, named for what it does', () => {
    renderSection(botsClient({ bots: [makeBot()] }));
    expect(screen.getByRole('button', { name: 'New bot' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Options for Scout' })).toBeInTheDocument();
  });

  it("selects the bot's row on its settings page too", () => {
    renderSection(botsClient({ bots: [makeBot()] }), null, '/chat/bots/b1');
    expect(screen.getByTestId('bot-row')).toHaveAttribute('aria-current', 'page');
  });

  it("starts its threads' titles under the bot's name, their glyphs in the column before", async () => {
    renderSection(botsClient({ bots: [makeBot()] }));
    const nested = await screen.findByTestId('bot-threads');
    // The bot row: 10px in, a 20px avatar, 8px to its name.
    const botRow = screen.getByTestId('bot-row');
    expect(botRow.parentElement).toHaveStyle({ paddingLeft: '10px' });
    expect(botRow).toHaveStyle({ gap: '8px' });
    const rows = [...nested.querySelectorAll<HTMLElement>('.nav-panel-row:not(button)')];
    expect(rows).toHaveLength(3);
    for (const row of rows) expect(row).toHaveStyle({ paddingLeft: '38px' });
    // "Show N more": its 16px icon in the glyph column (18px in), 4px to its words at 38.
    const more = within(nested).getByRole('button', { name: 'Show 5 more' });
    expect(more).toHaveStyle({ paddingLeft: '18px', gap: '4px' });
  });

  describe("folding a bot's threads", () => {
    const fold = () => screen.getByTestId('bot-fold');
    // Once the tree's interactive kit has loaded, rows leave when their close ends.
    const gone = (text: string) => waitFor(() => expect(screen.queryByText(text)).toBeNull());
    const section = (client: QueryClient, currentThreadId: string | null = null) => (
      <QueryClientProvider client={client}>
        <MemoryRouter initialEntries={['/chat']}>
          <BotsSection currentThreadId={currentThreadId} />
        </MemoryRouter>
      </QueryClientProvider>
    );

    it('hides the rows and Show more under a chevron named for what it does', async () => {
      renderSection(botsClient({ bots: [makeBot()] }));
      await screen.findByText('Work 1');
      expect(fold()).toHaveAttribute('aria-expanded', 'true');
      expect(fold()).toHaveAccessibleName("Hide Scout's threads");
      expect(document.getElementById(fold().getAttribute('aria-controls')!)).toContainElement(screen.getByText('Work 1'));

      await userEvent.click(fold());
      await gone('Work 1');
      expect(screen.queryByRole('button', { name: /more/ })).toBeNull();
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      expect(fold()).toHaveAccessibleName("Show Scout's threads");
      expect(fold()).toHaveFocus();
      // The row, its menu and its click stay.
      expect(screen.getByRole('button', { name: 'Options for Scout' })).toBeInTheDocument();
      await userEvent.click(screen.getByTestId('bot-row'));
      expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-bot');
    });

    it('toggles from the keyboard', async () => {
      renderSection(botsClient({ bots: [makeBot()] }));
      await screen.findByText('Work 1');
      fold().focus();
      await userEvent.keyboard('{Enter}');
      await gone('Work 1');
      await userEvent.keyboard(' ');
      expect(await screen.findByText('Work 1')).toBeInTheDocument();
      expect(fold()).toHaveFocus();
    });

    it('is remembered on this device', async () => {
      const first = renderSection(botsClient({ bots: [makeBot()] }));
      await screen.findByText('Work 1');
      await userEvent.click(fold());
      first.unmount();
      expect(JSON.parse(localStorage.getItem('nav.foldedBots') ?? '[]')).toEqual(['b1']);

      vi.clearAllMocks();
      renderSection(botsClient({ bots: [makeBot()] }));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      expect(screen.queryByTestId('bot-threads')).toBeNull();
      // Folded, only its first three are read, ready for it to open.
      await waitFor(() => expect(mockListBotThreads).toHaveBeenCalledTimes(1));
      expect(mockListBotThreads).toHaveBeenCalledWith('b1', 3);
      // Opening it keeps the chevron, and the focus on it.
      const chevron = fold();
      chevron.focus();
      await userEvent.keyboard('{Enter}');
      expect(await screen.findByText('Work 1')).toBeInTheDocument();
      expect(fold()).toBe(chevron);
      expect(chevron).toHaveFocus();
    });

    it('offers no chevron to a bot with nothing to fold', async () => {
      mockListBotThreads.mockResolvedValue({ threads: [], total: 0 } as never);
      renderSection(botsClient({ bots: [makeBot()] }));
      await waitFor(() => expect(mockListBotThreads).toHaveBeenCalled());
      expect(screen.queryByTestId('bot-fold')).toBeNull();
    });

    it('opens on its first three again, after Show more', async () => {
      renderSection(botsClient({ bots: [makeBot()] }));
      await userEvent.click(await screen.findByRole('button', { name: 'Show 5 more' }));
      await screen.findByText('Work 8');
      await userEvent.click(fold());
      await gone('Work 8');
      await userEvent.click(fold());
      expect(await screen.findByText('Work 3')).toBeInTheDocument();
      await gone('Work 4');
    });

    it("unfolds when one of its threads opens, and stays folded when folded while it is open", async () => {
      toggleBotFold('b1');
      const client = botsClient({ bots: [makeBot()] });
      client.setQueryData(queryKeys.threads.detail('w-2'), work(2)[1]);
      client.setQueryData(queryKeys.threads.detail('w-3'), work(3)[2]);
      const view = render(section(client));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');

      view.rerender(section(client, 'w-2'));
      expect(await screen.findByText('Work 2')).toBeInTheDocument();
      await userEvent.click(fold());
      await gone('Work 2');
      // Another of its threads, with the same bot folded under the person's hand.
      view.rerender(section(client, 'w-3'));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
    });

    it("forgets a bot that is gone", async () => {
      toggleBotFold('gone');
      renderSection(botsClient({ bots: [makeBot()] }));
      await waitFor(() => expect(localStorage.getItem('nav.foldedBots')).toBeNull());
    });
  });
});
