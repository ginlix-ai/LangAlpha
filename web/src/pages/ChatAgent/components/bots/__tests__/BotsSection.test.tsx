/**
 * The sidebar's Bots section: a row per bot that opens its conversation, its
 * name over the last words of its chat, the first few bots and the rest
 * behind "Show N more", the threads it handed off nested under it (three,
 * then "Show N more"), the display option that turns the nesting off, and the
 * quiet row offered while there are no bots.
 */
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import { publishLocalRunning, resetThreadLifecycle } from '@/lib/threadLifecycle/store';
import { resetNavPrefs, setNavPrefs } from '../../../utils/navPrefs';
import { expandedWorkspaces, resetNavPanelExpansion, setBotFolded } from '../../navExpansionStore';
import { loadNavTreeKit } from '../../navTreeKit';
import { BOT_WAKE_ATTR } from '../botAvatarLoad';
import { BotsSection } from '../BotsSection';
import { NavThreadActionsContext } from '../../navThreadActions';
import { useNavLead } from '../../useNavLead';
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
vi.mock('../../../utils/api', async (actual) => ({
  ...(await actual<object>()),
  getThread: vi.fn(() => Promise.reject(new Error('gone'))),
}));
import { getThread } from '../../../utils/api';
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: vi.fn(() => false) }));
import { useIsMobile } from '@/hooks/useIsMobile';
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
  // The run's model label is a lazy chunk: loaded once here, so a busy run
  // does not spend findBy's wait on the import.
  beforeAll(() => Promise.all([loadNavTreeKit(), import('../../messageList/RunModelLabel')]));

  beforeEach(() => {
    vi.clearAllMocks();
    resetNavPrefs();
    resetNavPanelExpansion();
    vi.mocked(useIsMobile).mockReturnValue(false);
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
      // Past the section's fold, its New bot button and its display options.
      for (let i = 0; i < 4; i += 1) await userEvent.tab();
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
    for (let i = 0; i < 4; i += 1) await user.tab();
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
      return <>{useNavLead(header, null)}</>;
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
    expect(mockListBotThreads).toHaveBeenCalledWith('b1', 3, 'updated_at');

    await userEvent.click(nested.getByRole('button', { name: 'Show 5 more' }));
    await waitFor(() => expect(nested.getByText('Work 8')).toBeInTheDocument());
    expect(mockListBotThreads).toHaveBeenLastCalledWith('b1', 13, 'updated_at');
    expect(nested.queryByRole('button', { name: /more/ })).toBeNull();
  });

  it('pages in more of its threads until the open one shows, marked as current', async () => {
    const client = botsClient({ bots: [makeBot()] });
    client.setQueryData(queryKeys.threads.detail('w-7'), work(7)[6]);
    renderSection(client, 'w-7');
    const group = screen.getByRole('group', { name: 'Scout' });
    const row = await within(group).findByText('Work 7');
    expect(row.closest('.nav-panel-row')).toHaveClass('nav-panel-row-active');
    expect(mockListBotThreads).toHaveBeenLastCalledWith('b1', 13, 'updated_at');
  });

  it('pages in nothing for an archived thread of its, which its list never holds', async () => {
    const client = botsClient({ bots: [makeBot()] });
    client.setQueryData(queryKeys.threads.detail('w-gone'), {
      ...work(1)[0], thread_id: 'w-gone', archived_at: '2026-12-02T00:00:00Z',
    });
    renderSection(client, 'w-gone');
    const group = screen.getByRole('group', { name: 'Scout' });
    await within(group).findByText('Work 3');
    expect(mockListBotThreads).toHaveBeenCalledTimes(1);
    expect(mockListBotThreads).toHaveBeenLastCalledWith('b1', 3, 'updated_at');
  });

  it('offers Show in workspace on its threads, which opens and asks for that workspace', async () => {
    renderSection(botsClient({ bots: [makeBot()] }));
    const group = screen.getByRole('group', { name: 'Scout' });
    const title = await within(group).findByText('Work 2');
    await userEvent.pointer({ target: title, keys: '[MouseRight]' });
    await userEvent.click(await screen.findByRole('menuitem', { name: 'Show in workspace' }));
    expect(expandedWorkspaces.has('ws-semis')).toBe(true);
  });

  it("gives its threads the panel's thread actions, all but pin", async () => {
    const onArchiveThread = vi.fn();
    const client = botsClient({ bots: [makeBot()] });
    render(
      <QueryClientProvider client={client}>
        <MemoryRouter>
          <NavThreadActionsContext value={{ onArchiveThread, onRenameThread: vi.fn(), onShareThread: vi.fn(), onDeleteThread: vi.fn() }}>
            <BotsSection currentThreadId={null} />
          </NavThreadActionsContext>
        </MemoryRouter>
      </QueryClientProvider>,
    );
    const title = await within(screen.getByRole('group', { name: 'Scout' })).findByText('Work 2');
    await userEvent.pointer({ target: title, keys: '[MouseRight]' });
    const menu = await screen.findByRole('menu');
    for (const name of ['Rename', 'Share…', 'Archive', 'Delete']) {
      expect(within(menu).getByRole('menuitem', { name })).toBeInTheDocument();
    }
    expect(within(menu).queryByRole('menuitem', { name: /pin/i })).toBeNull();
    await userEvent.click(within(menu).getByRole('menuitem', { name: 'Archive' }));
    expect(onArchiveThread).toHaveBeenCalledWith('ws-semis', 'w-2');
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
    setNavPrefs({ botThreadsIn: 'workspace' });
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

  it("hangs its threads from the avatar as a tree, their titles under the bot's name", async () => {
    renderSection(botsClient({ bots: [makeBot()] }));
    const nested = await screen.findByTestId('bot-threads');
    // The bot row: 10px in, a 36px avatar, 10px to its name (56px in, 62
    // from the section's edge), 48px tall.
    const botRow = screen.getByTestId('bot-row');
    expect(botRow.parentElement).toHaveStyle({ paddingLeft: '10px', minHeight: '48px' });
    // The whole row wakes its avatar, not only the button holding it.
    expect(botRow.parentElement).toHaveAttribute(BOT_WAKE_ATTR, '');
    expect(botRow).toHaveStyle({ gap: '10px' });
    // From a row's edge, which the stylesheet sets 6px in: the line runs
    // under the avatar's centre (28, so 34 from the section's edge), and the
    // rows start at 40 (46), titles 16px in; a branch ends 3px short of them.
    expect(nested).toHaveClass('bot-tree');
    expect(nested.style.getPropertyValue('--bot-tree-spine')).toBe('28px');
    expect(nested.style.getPropertyValue('--bot-tree-row-start')).toBe('40px');
    const rows = [...nested.querySelectorAll<HTMLElement>('.nav-panel-row:not(button)')];
    expect(rows).toHaveLength(3);
    for (const row of rows) {
      expect(row).toHaveStyle({ paddingLeft: '16px' });
      expect(row.parentElement).toHaveClass('bot-tree-item');
    }
    // "Show N more" is the last branch, its words where the titles start.
    const more = within(nested).getByRole('button', { name: 'Show 5 more' });
    expect(more).toHaveStyle({ paddingLeft: '16px' });
    expect(more.parentElement).toBe(nested.lastElementChild);
  });

  it("shows a thread's run state at its row's end, the gutter being the tree's", async () => {
    publishLocalRunning('w-1');
    try {
      renderSection(botsClient({ bots: [makeBot()] }));
      const nested = await screen.findByTestId('bot-threads');
      const row = nested.querySelector<HTMLElement>('.nav-panel-row')!;
      const mark = within(row).getByLabelText('Running').closest('span.h-4')!;
      expect(mark).not.toHaveClass('absolute');
      expect(row.lastElementChild).toBe(mark);
    } finally {
      resetThreadLifecycle();
    }
  });

  describe("a bot row's second line", () => {
    const line = () => screen.getByTestId('bot-row-line');

    it("shows the bot's last words, with the time of that turn", async () => {
      renderSection(botsClient({
        // Morning of Dec 1 wherever the tests run, so the date shown is that day.
        bots: [makeBot({ last_message: { author: 'bot', text: 'NVDA beat on revenue.', at: new Date(2026, 11, 1, 9, 4).toISOString() } })],
      }));
      expect(await screen.findByText('NVDA beat on revenue.')).toBe(line());
      expect(screen.getByTestId('bot-row')).toHaveTextContent(/Dec 1|\d{1,2}:\d{2}/);
    });

    it("marks the person's own words as theirs", async () => {
      renderSection(botsClient({
        bots: [makeBot({ last_message: { author: 'user', text: 'Check AMD', at: '2026-12-01T15:04:00Z' } })],
      }));
      expect(await screen.findByText('You: Check AMD')).toBe(line());
    });

    it('says what the bot does before any words, and that it has none without a description', async () => {
      const { unmount } = renderSection(botsClient({ bots: [makeBot()] }));
      expect(await screen.findByTestId('bot-row-line')).toHaveTextContent('Watches the chip names');
      unmount();
      renderSection(botsClient({ bots: [makeBot({ description: '' })] }));
      expect(await screen.findByTestId('bot-row-line')).toHaveTextContent('No messages yet');
    });

    it('says the bot is working while its turn runs', async () => {
      publishLocalRunning('t-bot');
      try {
        renderSection(botsClient({
          bots: [makeBot({ last_message: { author: 'bot', text: 'Old words', at: '2026-12-01T15:04:00Z' } })],
        }));
        expect(await screen.findByTestId('bot-row-line')).toHaveTextContent('Working…');
      } finally {
        resetThreadLifecycle();
      }
    });

    it('reads as at work while the list still has a run live that the run states have settled', async () => {
      renderSection(botsClient({
        bots: [makeBot({
          conversation: { thread_id: 't-bot', run_status: 'running' } as never,
          last_message: { author: 'bot', text: 'Old words', at: '2026-12-01T15:04:00Z' },
        })],
      }));
      expect(await screen.findByTestId('bot-row-line')).toHaveTextContent('Working…');
    });

    it("still reads as at work after its turn ends, until the list has that turn's words", async () => {
      renderSection(botsClient({
        bots: [makeBot({ last_message_pending: true, last_message: { author: 'bot', text: 'Old words', at: '2026-12-01T15:04:00Z' } })],
      }));
      expect(await screen.findByTestId('bot-row-line')).toHaveTextContent('Working…');
      expect(screen.queryByText('Old words')).toBeNull();
    });
  });

  describe('many bots', () => {
    const many = (n: number) => Array.from({ length: n }, (_, i) => makeBot({
      bot_id: `b${i + 1}`, name: `Bot ${i + 1}`, handle: `bot${i + 1}`, thread_id: `t-${i + 1}`,
    }));
    const names = () => screen.getAllByTestId('bot-row').map((row) => row.querySelector('.font-medium')!.textContent);

    beforeEach(() => setNavPrefs({ botThreadsIn: 'workspace' }));

    it('lists the first five, in the order given, and the rest behind Show N more', async () => {
      renderSection(botsClient({ bots: many(7) }));
      await screen.findAllByTestId('bot-row');
      expect(names()).toEqual(['Bot 1', 'Bot 2', 'Bot 3', 'Bot 4', 'Bot 5']);
      const more = screen.getByTestId('bots-more');
      expect(more).toHaveTextContent('2 more bots');
      expect(more).toHaveAttribute('aria-expanded', 'false');

      await userEvent.click(more);
      expect(names()).toHaveLength(7);
      expect(more).toHaveTextContent('Show fewer');
      await userEvent.click(more);
      expect(names()).toHaveLength(5);
    });

    it('keeps listed the bot open and a bot at work, past the first five', async () => {
      publishLocalRunning('t-7');
      try {
        renderSection(botsClient({ bots: many(8) }), 't-6');
        await screen.findAllByTestId('bot-row');
        expect(names()).toEqual(['Bot 1', 'Bot 2', 'Bot 3', 'Bot 4', 'Bot 5', 'Bot 6', 'Bot 7']);
        expect(screen.getByTestId('bots-more')).toHaveTextContent('1 more bot');
      } finally {
        resetThreadLifecycle();
      }
    });

    it('keeps listed a bot the list still has at work or whose words are coming, before the list puts it first', async () => {
      const bots = many(8);
      bots[5] = { ...bots[5], conversation: { thread_id: 't-6', run_status: 'running' } as never };
      bots[6] = { ...bots[6], last_message_pending: true };
      renderSection(botsClient({ bots }));
      await screen.findAllByTestId('bot-row');
      expect(names()).toEqual(['Bot 1', 'Bot 2', 'Bot 3', 'Bot 4', 'Bot 5', 'Bot 6', 'Bot 7']);
    });

    it("keeps listed the bot whose handed-off thread is open, with its threads", async () => {
      setNavPrefs({ botThreadsIn: 'bot' });
      const bots = many(7);
      const client = botsClient({ bots });
      client.setQueryData(queryKeys.threads.detail('w-1'), { ...work(1)[0], bot_id: 'b7' });
      renderSection(client, 'w-1');
      await waitFor(() => expect(names()).toContain('Bot 7'));
      expect(names()).toHaveLength(6);
    });

    it('offers nothing to show with five or fewer', async () => {
      renderSection(botsClient({ bots: many(5) }));
      await screen.findAllByTestId('bot-row');
      expect(screen.queryByTestId('bots-more')).toBeNull();
    });
  });

  describe('on a phone', () => {
    beforeEach(() => vi.mocked(useIsMobile).mockReturnValue(true));

    it('leaves the row its words, its chevron and options kept for a screen reader alone', async () => {
      renderSection(botsClient({ bots: [makeBot()] }));
      await screen.findByText('Work 1');
      expect(screen.getByTestId('bot-fold').parentElement).toHaveClass('sr-only');
      expect(screen.getByRole('button', { name: 'Options for Scout' }).closest('.sr-only')).not.toBeNull();
    });

    it("folds and opens the settings from the long-press menu, the press's tap opening nothing", async () => {
      renderSection(botsClient({ bots: [makeBot()] }));
      await screen.findByText('Work 1');
      fireEvent.contextMenu(screen.getByTestId('bot-row'));
      const hide = await screen.findByRole('menuitem', { name: "Hide Scout's threads" });
      expect(screen.getByRole('menuitem', { name: 'Settings' })).toBeInTheDocument();
      // The tap that ends a long press lands on the row under the open menu.
      fireEvent.click(screen.getByTestId('bot-row'));
      expect(screen.getByTestId('where')).toHaveTextContent('/chat');
      expect(screen.getByTestId('where')).not.toHaveTextContent('/chat/');

      await userEvent.click(hide);
      await waitFor(() => expect(screen.queryByText('Work 1')).toBeNull());
      fireEvent.contextMenu(screen.getByTestId('bot-row'));
      expect(await screen.findByRole('menuitem', { name: "Show Scout's threads" })).toBeInTheDocument();
    });
  });

  it("keeps the fold out of a desktop row's menu, where the chevron is", async () => {
    renderSection(botsClient({ bots: [makeBot()] }));
    await screen.findByText('Work 1');
    fireEvent.contextMenu(screen.getByTestId('bot-row'));
    expect(await screen.findByRole('menuitem', { name: 'Settings' })).toBeInTheDocument();
    expect(screen.queryByRole('menuitem', { name: /Scout's threads/ })).toBeNull();
  });

  describe("folding a bot's threads", () => {
    const fold = () => screen.getByTestId('bot-fold');
    // Once the tree's interactive kit has loaded, rows leave when their close ends.
    const savedFolds = () => JSON.parse(localStorage.getItem('nav.botFolds') ?? 'null');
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

    it("folds from the name on the bot's open chat, and keeps the fold when the name opens the chat", async () => {
      const client = botsClient({ bots: [makeBot()] });
      const view = renderSection(client, 't-bot', '/chat/t/t-bot');
      await screen.findByText('Work 1');
      // On its open chat the name is a fold control too, and says so.
      expect(screen.getByTestId('bot-row')).toHaveAttribute('aria-expanded', 'true');
      await userEvent.click(screen.getByTestId('bot-row'));
      await gone('Work 1');
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      expect(screen.getByTestId('bot-row')).toHaveAttribute('aria-expanded', 'false');
      await userEvent.click(screen.getByTestId('bot-row'));
      expect(await screen.findByText('Work 1')).toBeInTheDocument();

      // From elsewhere, the name opens the chat and the threads stay folded.
      await userEvent.click(fold());
      await gone('Work 1');
      view.unmount();
      renderSection(client);
      // Elsewhere the name opens the chat, and is no fold control.
      expect(screen.getByTestId('bot-row')).not.toHaveAttribute('aria-expanded');
      await userEvent.click(screen.getByTestId('bot-row'));
      expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-bot');
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      expect(screen.queryByText('Work 1')).toBeNull();
      expect(savedFolds()).toEqual({ b1: true });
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
      expect(savedFolds()).toEqual({ b1: true });

      vi.clearAllMocks();
      renderSection(botsClient({ bots: [makeBot()] }));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      expect(screen.queryByTestId('bot-threads')).toBeNull();
      // Folded, only its first three are read, ready for it to open.
      await waitFor(() => expect(mockListBotThreads).toHaveBeenCalledTimes(1));
      expect(mockListBotThreads).toHaveBeenCalledWith('b1', 3, 'updated_at');
      // Opening it keeps the chevron, and the focus on it.
      const chevron = fold();
      chevron.focus();
      await userEvent.keyboard('{Enter}');
      expect(await screen.findByText('Work 1')).toBeInTheDocument();
      expect(fold()).toBe(chevron);
      expect(chevron).toHaveFocus();
    });

    it.each([true, false])('keeps a bot folded or opened by hand when how bots start changes (open first: %s)', async (startOpen) => {
      setNavPrefs({ botThreadsOpen: startOpen });
      renderSection(botsClient({ bots: [makeBot()] }));
      await waitFor(() => expect(fold()).toHaveAttribute('aria-expanded', String(startOpen)));
      await userEvent.click(fold());
      act(() => setNavPrefs({ botThreadsOpen: !startOpen }));
      expect(fold()).toHaveAttribute('aria-expanded', String(!startOpen));
      await userEvent.click(fold());
      act(() => setNavPrefs({ botThreadsOpen: startOpen }));
      expect(fold()).toHaveAttribute('aria-expanded', String(startOpen));
      act(() => setNavPrefs({ botThreadsOpen: !startOpen }));
      expect(fold()).toHaveAttribute('aria-expanded', String(startOpen));
    });

    it('stays folded when the thread it mounted on is read only on a second try', async () => {
      setBotFolded('b1', true);
      const client = botsClient({ bots: [makeBot()] });
      const view = render(section(client, 'w-2'));
      await waitFor(() => expect(client.getQueryState(queryKeys.threads.detail('w-2'))?.status).toBe('error'));
      act(() => { client.setQueryData(queryKeys.threads.detail('w-2'), work(2)[1]); });
      await waitFor(() => expect(mockListBotThreads).toHaveBeenCalled());
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      view.rerender(section(client));
      view.rerender(section(client, 'w-2'));
      await waitFor(() => expect(fold()).toHaveAttribute('aria-expanded', 'true'));
    });

    it("shows them when another of the bot's threads opens after the one it mounted on", async () => {
      setBotFolded('b1', true);
      const client = botsClient({ bots: [makeBot()] });
      client.setQueryData(queryKeys.threads.detail('w-2'), work(2)[1]);
      const view = render(section(client, 'w-2'));
      await waitFor(() => expect(mockListBotThreads).toHaveBeenCalled());
      // One still being read may be anyone's, so it shows nothing yet.
      let read = (_thread: unknown) => {};
      vi.mocked(getThread).mockReturnValueOnce(new Promise((done) => { read = done; }) as never);
      view.rerender(section(client, 'w-3'));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      await act(async () => read(work(3)[2]));
      await waitFor(() => expect(fold()).toHaveAttribute('aria-expanded', 'true'));
    });

    it('stays folded through its other threads once folded by hand on the one it mounted on', async () => {
      const client = botsClient({ bots: [makeBot()] });
      client.setQueryData(queryKeys.threads.detail('w-2'), work(2)[1]);
      client.setQueryData(queryKeys.threads.detail('w-3'), work(3)[2]);
      const view = render(section(client, 'w-2'));
      await screen.findByText('Work 2');
      await userEvent.click(fold());
      view.rerender(section(client, 'w-3'));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
    });

    it.each([
      ['a blank chat', '__default__'],
      ['a thread that cannot be read', 'w-gone'],
    ])('puts the fold back on %s', async (_name, elsewhere) => {
      setBotFolded('b1', true);
      const client = botsClient({ bots: [makeBot()] });
      client.setQueryData(queryKeys.threads.detail('w-2'), work(2)[1]);
      const view = render(section(client));
      view.rerender(section(client, 'w-2'));
      await screen.findByText('Work 2');
      expect(fold()).toHaveAttribute('aria-expanded', 'true');
      view.rerender(section(client, elsewhere));
      await waitFor(() => expect(fold()).toHaveAttribute('aria-expanded', 'false'));
      view.rerender(section(client, 'w-2'));
      expect(fold()).toHaveAttribute('aria-expanded', 'true');
    });

    it('orders the threads as the display options say', async () => {
      renderSection(botsClient({ bots: [makeBot()] }));
      await waitFor(() => expect(mockListBotThreads).toHaveBeenCalledWith('b1', 3, 'updated_at'));
      act(() => setNavPrefs({ botThreadsOrder: 'created' }));
      await waitFor(() => expect(mockListBotThreads).toHaveBeenCalledWith('b1', 3, 'created_at'));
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
      setBotFolded('b1', true);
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

    it('stays folded when the section mounts on one of its threads, as after a reload', async () => {
      setBotFolded('b1', true);
      const client = botsClient({ bots: [makeBot()] });
      client.setQueryData(queryKeys.threads.detail('t-bot'), { ...work(1)[0], thread_id: 't-bot', bot_role: 'chat' });
      client.setQueryData(queryKeys.threads.detail('w-2'), work(2)[1]);
      const view = render(section(client, 'w-2'));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');

      // Leaving it for the bot's chat and opening it again is an opening, and
      // leaving that puts the bot back as the person had it.
      view.rerender(section(client, 't-bot'));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      view.rerender(section(client, 'w-2'));
      expect(await screen.findByText('Work 2')).toBeInTheDocument();
      expect(savedFolds()).toEqual({ b1: true });
      view.rerender(section(client, 't-bot'));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
    });

    it('starts folded where the display options say so, and remembers one opened by hand', async () => {
      setNavPrefs({ botThreadsOpen: false });
      const client = botsClient({ bots: [makeBot()] });
      client.setQueryData(queryKeys.threads.detail('w-2'), work(2)[1]);
      const view = render(section(client));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');

      // A thread opened shows its bot's while it is open, and is no choice.
      view.rerender(section(client, 'w-2'));
      expect(await screen.findByText('Work 2')).toBeInTheDocument();
      view.rerender(section(client));
      expect(fold()).toHaveAttribute('aria-expanded', 'false');
      expect(savedFolds()).toBeNull();

      await userEvent.click(fold());
      expect(await screen.findByText('Work 1')).toBeInTheDocument();
      expect(savedFolds()).toEqual({ b1: false });
      await userEvent.click(fold());
      await gone('Work 1');
      expect(savedFolds()).toEqual({ b1: true });
    });

    it("forgets a bot that is gone", async () => {
      setBotFolded('gone', true);
      renderSection(botsClient({ bots: [makeBot()] }));
      await waitFor(() => expect(savedFolds()).toBeNull());
    });
  });
});
