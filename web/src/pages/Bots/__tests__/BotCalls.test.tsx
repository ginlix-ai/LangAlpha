/**
 * The calls to a workspace bot, read as its chat: oldest first, callers as
 * people and the bot by name, each call with its chat, its state and
 * the work behind it; older pages joined on above; nothing to write in; and
 * what the page says while empty, failed or out of reach.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import { applySharedWorkspaceEvent, resyncSharedWorkspaces } from '@/lib/sharedWorkspaceFeed';
import type { Bot } from '@/types/bots';
import type { WorkspaceBotCall } from '@/types/workspaceBots';
import { botsClient, makeBot } from '@/pages/ChatAgent/components/bots/__tests__/fixtures';

vi.mock('@/api/bots', () => ({ listBots: vi.fn() }));
vi.mock('@/api/workspaceBots', () => ({ listWorkspaceBotCalls: vi.fn(), openWorkspaceBotChat: vi.fn() }));
vi.mock('@/api/threadPosts', async (importOriginal) => ({ ...(await importOriginal<object>()), getPostFileLink: vi.fn() }));
vi.mock('@/api/sharedWorkspaces', () => ({ listSharedWorkspaces: vi.fn(), getSharedStanding: vi.fn() }));
vi.mock('@/components/Sidebar/SidebarReveal', () => ({ SidebarReveal: () => null }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'u-ana', name: 'Ana Abbot' } }) }));
vi.mock('@/pages/ChatAgent/hooks/useSharedThreadView', () => ({
  useSharedThreadView: () => ({
    view: { me: { userId: 'u-ana', name: 'Ana Abbot' }, avatars: {}, names: {}, lastOthersTurn: -1, ownTurns: new Set() },
  }),
}));
import { listBots } from '@/api/bots';
import { listSharedWorkspaces } from '@/api/sharedWorkspaces';
import { getPostFileLink } from '@/api/threadPosts';
import { listWorkspaceBotCalls, openWorkspaceBotChat } from '@/api/workspaceBots';
import BotCalls from '../BotCalls';

Element.prototype.scrollTo = vi.fn() as never;

const sage = (overrides: Partial<Bot> = {}) => makeBot({
  bot_id: 'b-sage', name: 'Sage', handle: 'sage', thread_id: null, thread_workspace_id: null,
  shared: { workspace_id: 'ws-acme', workspace_name: 'Acme', may_edit: false }, ...overrides,
});

function call(id: string, minute: number, over: Partial<WorkspaceBotCall> = {}): WorkspaceBotCall {
  return {
    post_id: id, number: minute, created_at: `2026-12-20T09:${String(minute).padStart(2, '0')}:00Z`,
    chat: { thread_id: 't-close', title: 'Month end', handle: null, workspace_id: 'ws-acme', workspace_name: 'Acme' },
    caller: { user_id: 'u-bo', name: 'Bo Bell' }, text: `ask ${id}`, files: [], parent_post_id: null, outside: false,
    status: 'answered',
    answers: [{ post_id: `a-${id}`, number: minute + 1, created_at: `2026-12-20T09:${String(minute).padStart(2, '0')}:30Z`, text: `answer ${id}`, files: [] }],
    conversation_id: 't-work', ...over,
  };
}

function Where() {
  const { pathname, search, state } = useLocation();
  return <output data-testid="where" data-state={JSON.stringify(state)}>{pathname + search}</output>;
}

function renderPage(bots: Bot[] | undefined = [sage()], path = '/chat/bots/b-sage/calls') {
  const client = botsClient({ bots });
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <Routes>
          <Route path="/chat/bots/:botId/calls" element={<BotCalls />} />
          <Route path="*" element={<Where />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return client;
}

const feed = (calls: WorkspaceBotCall[], next: string | null = null) => ({ calls, next_cursor: next });
const refused = (status: number) => Object.assign(new Error(String(status)), { response: { status, data: {}, headers: {} } });
const postIds = () => [...screen.getByTestId('bot-calls-log').querySelectorAll('[data-post-id]')].map((el) => el.getAttribute('data-post-id'));
const post = (id: string) => within(document.querySelector<HTMLElement>(`[data-post-id="${id}"]`)!);

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([]));
});

describe('BotCalls', () => {
  it('reads oldest to newest, callers named and the viewer\'s own as theirs, the bot named over its bubble', async () => {
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p2', 20, { caller: { user_id: 'u-ana', name: 'Ana Abbot' } }), call('p1', 10)]));
    renderPage();
    await screen.findByText('ask p1');
    expect(postIds()).toEqual(['p1', 'a-p1', 'p2', 'a-p2']);
    expect(post('p1').getByTestId('message-sender')).toHaveTextContent('Bo Bell');
    expect(post('p1').getByTestId('message-sender-avatar')).toBeInTheDocument();
    const [theirs, mine] = ['p1', 'p2'].map((id) => document.querySelector(`[data-post-id="${id}"]`)!);
    expect(theirs).toHaveAttribute('data-sender', 'theirs');
    expect(mine).not.toHaveAttribute('data-sender');
    const answer = document.querySelector('[data-post-id="a-p1"]')!;
    expect(answer.querySelector('[data-bot-bubble]')).toHaveTextContent('answer p1');
    // Named, as in a group chat: a caller's words sit on the same side.
    expect(answer.querySelector('[data-testid=bot-post-name]')).toHaveTextContent('Sage');
  });

  it('keeps a call\'s answers under it where a later call was made before they came', async () => {
    const slow = call('p1', 10, { answers: [{ post_id: 'late', number: 9, created_at: '2026-12-20T09:40:00Z', text: 'late answer', files: [] }] });
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p2', 20), slow]));
    renderPage();
    await screen.findByText('late answer');
    expect(postIds()).toEqual(['p1', 'late', 'p2', 'a-p2']);
  });

  it('gives each call its own time, so one made while another waited never stands under that answer\'s', async () => {
    const slow = call('p1', 10, { answers: [{ post_id: 'late', number: 9, created_at: '2026-12-20T09:40:00Z', text: 'late answer', files: [] }] });
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p2', 20), slow]));
    renderPage();
    await screen.findByText('late answer');
    const over = (id: string) => document.querySelector(`[data-post-id="${id}"]`)!.parentElement!.querySelector('time')?.getAttribute('datetime');
    expect(['p1', 'late', 'p2', 'a-p2'].map(over)).toEqual([
      '2026-12-20T09:10:00.000Z', '2026-12-20T09:40:00.000Z', '2026-12-20T09:20:00.000Z', undefined,
    ]);
  });

  it('draws the files of a call and of an answer, a call of files alone too, and opens one from its own chat', async () => {
    vi.mocked(getPostFileLink).mockResolvedValue({ url: 'https://files.example.com/deck', expires_at: null });
    const opened = vi.spyOn(window, 'open').mockReturnValue({} as Window);
    const file = (id: string, name: string) => ({ file_id: id, name, mime_type: 'application/pdf', size: 1200 });
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p1', 10, {
      text: '', files: [file('f-ask', 'deck.pdf')],
      answers: [{ post_id: 'a-p1', number: 11, created_at: '2026-12-20T09:10:30Z', text: 'Marked up.', files: [file('f-answer', 'notes.pdf')] }],
    })]));
    renderPage();
    await screen.findByText('Marked up.');
    expect(post('a-p1').getByTestId('post-file')).toHaveTextContent('notes.pdf');
    fireEvent.click(post('p1').getByTestId('post-file'));
    await waitFor(() => expect(opened).toHaveBeenCalledWith('https://files.example.com/deck', '_blank'));
    expect(getPostFileLink).toHaveBeenCalledWith('t-close', 'p1', 'f-ask', expect.objectContaining({ download: false }));
    opened.mockRestore();
  });

  it('links each call to its message in its chat, and names the workspace of an outside one', async () => {
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([
      call('p2', 20, { outside: true, parent_post_id: 'p0', chat: { thread_id: 't-desk', title: null, handle: null, workspace_id: 'ws-desk', workspace_name: 'Desk' } }),
      call('p1', 10),
    ]));
    renderPage();
    await screen.findByText('ask p1');
    const [inside, outside] = screen.getAllByTestId('call-chat');
    expect(inside).toHaveTextContent('In Month end');
    expect(inside).toHaveAttribute('href', '/chat/t/t-close?find=&post=p1');
    expect(inside).not.toHaveAttribute('data-outside');
    expect(outside).toHaveTextContent('In Untitled group chat, Desk');
    expect(outside).toHaveAttribute('href', '/chat/t/t-desk?find=&post=p0&comment=p2');
    fireEvent.click(outside);
    expect(screen.getByTestId('where')).toHaveAttribute('data-state', JSON.stringify({ workspaceId: 'ws-desk', groupChat: true }));
  });

  it('says what became of each call, and links to the work behind one that ran', async () => {
    const none = { answers: [] };
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([
      call('p5', 50),
      call('p4', 40, { ...none, status: 'dropped', conversation_id: null }),
      call('p3', 30, { ...none, status: 'failed' }),
      call('p2', 20, { ...none, status: 'running' }),
      call('p1', 10, { ...none, status: 'queued', conversation_id: 't-work' }),
    ]));
    renderPage();
    await screen.findByText('ask p1');
    expect(screen.getAllByTestId('call-state').map((el) => el.textContent)).toEqual(['Waiting to start', "Didn't finish", 'Never started']);
    expect(document.querySelectorAll('[data-bot-at-work]')).toHaveLength(1);
    // The one running, the one that failed and the one answered.
    const work = screen.getAllByTestId('call-work');
    expect(work).toHaveLength(3);
    expect(work[0]).toHaveAttribute('href', '/chat/t/t-work');
  });

  it('offers no work once the bot has started over', async () => {
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p1', 10, { conversation_id: null })]));
    renderPage();
    await screen.findByText('ask p1');
    expect(screen.queryByTestId('call-work')).toBeNull();
  });

  it('joins older pages on above, each call once', async () => {
    vi.mocked(listWorkspaceBotCalls).mockImplementation(async (_id, options) => (
      options?.before === 'c1' ? feed([call('p2', 20), call('p1', 10)]) : feed([call('p3', 30), call('p2', 20)], 'c1')
    ));
    renderPage();
    // jsdom gives the list no height, so it reads back on its own, as a short page does.
    await screen.findByText('ask p1');
    expect(postIds()).toEqual(['p1', 'a-p1', 'p2', 'a-p2', 'p3', 'a-p3']);
    expect(vi.mocked(listWorkspaceBotCalls).mock.calls.map(([, options]) => options?.before ?? null)).toEqual([null, 'c1']);
  });

  it('offers a retry when an older page fails, and keeps what was read', async () => {
    let fail = true;
    vi.mocked(listWorkspaceBotCalls).mockImplementation(async (_id, options) => {
      if (!options?.before) return feed([call('p2', 20)], 'c1');
      if (fail) throw refused(400);
      return feed([call('p1', 10)]);
    });
    renderPage();
    const retry = await screen.findByRole('button', { name: /Couldn't load earlier calls/ });
    expect(postIds()).toEqual(['p2', 'a-p2']);
    fail = false;
    fireEvent.click(retry);
    await screen.findByText('ask p1');
  });

  it('shows a new call when the feed says to read again', async () => {
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p1', 10)]));
    const client = renderPage();
    await screen.findByText('ask p1');
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p2', 20), call('p1', 10)]));
    await act(() => client.invalidateQueries({ queryKey: queryKeys.workspaceBots.allCalls() }));
    await screen.findByText('ask p2');
  });

  describe('with older pages read', () => {
    /** Pages of the feed by the cursor that reads each, and what was asked. */
    const pages: Record<string, ReturnType<typeof feed>> = {};
    const asked = () => vi.mocked(listWorkspaceBotCalls).mock.calls.map(([, options]) => options?.before ?? null);
    const desk = { thread_id: 't-desk', title: 'Desk chat', handle: null, workspace_id: 'ws-desk', workspace_name: 'Desk' };
    /** Runs it, and draws all that comes of it: a cache tells its page a tick later. */
    const settled = (run: () => unknown) => act(async () => {
      await run();
      await new Promise((r) => setTimeout(r, 30));
    });
    const lost = (workspace_id: string, client: ReturnType<typeof renderPage>) =>
      settled(() => applySharedWorkspaceEvent(client, { type: 'shared_access_ended', workspace_id }));

    beforeEach(() => {
      pages.top = feed([call('p6', 50), call('p5', 40)], 'c5');
      pages.c5 = feed([call('p4', 30), call('p3', 25, { outside: true, chat: desk })], 'c3');
      pages.c3 = feed([call('p2', 20), call('p1', 10, { outside: true, chat: desk })]);
      vi.mocked(listWorkspaceBotCalls).mockImplementation(async (_id, options) => pages[options?.before ?? 'top']);
    });
    const open = async () => {
      const client = renderPage();
      await screen.findByText('ask p1');
      vi.mocked(listWorkspaceBotCalls).mockClear();
      return client;
    };
    const again = (client: ReturnType<typeof renderPage>) =>
      settled(() => client.invalidateQueries({ queryKey: queryKeys.workspaceBots.allCalls() }));
    const calls = () => postIds().filter((id) => id!.startsWith('p'));

    it('reads only the newest again as a call comes, and keeps every older one', async () => {
      const client = await open();
      pages.top = feed([call('p7', 55), call('p6', 50)], 'c6');
      await again(client);
      expect(calls()).toEqual(['p1', 'p2', 'p3', 'p4', 'p5', 'p6', 'p7']);
      expect(asked()).toEqual([null]);
    });

    it('reads on past the newest until it meets the ones held, leaving no gap', async () => {
      const client = await open();
      pages.top = feed([call('p10', 59), call('p9', 58)], 'c9');
      pages.c9 = feed([call('p8', 57), call('p7', 55)], 'c7');
      pages.c7 = feed([call('p6', 50), call('p5', 40)], 'c5');
      await again(client);
      expect(calls()).toEqual(['p1', 'p2', 'p3', 'p4', 'p5', 'p6', 'p7', 'p8', 'p9', 'p10']);
      expect(asked()).toEqual([null, 'c9', 'c7']);
    });

    it('reads back to an older call still open, and no further', async () => {
      pages.c5 = feed([call('p4', 30, { status: 'running', answers: [] }), call('p3', 25)], 'c3');
      const client = await open();
      pages.c5 = feed([call('p4', 30), call('p3', 25)], 'c3');
      await again(client);
      expect(post('a-p4').getByText('answer p4')).toBeInTheDocument();
      expect(asked()).toEqual([null, 'c5']);
    });

    it("takes a lost workspace's calls off every page at once, and keeps the rest", async () => {
      const client = await open();
      // The read it asks for has not answered yet.
      vi.mocked(listWorkspaceBotCalls).mockReturnValue(new Promise(() => {}));
      await lost('ws-desk', client);
      expect(calls()).toEqual(['p2', 'p4', 'p5', 'p6']);
      expect(asked()).toEqual([null]);
    });

    it('lets no read begun before that bring them back', async () => {
      const client = await open();
      pages.top = feed([call('p6', 50, { outside: true, chat: desk }), call('p5', 40)], 'c5');
      let answer!: (page: ReturnType<typeof feed>) => void;
      vi.mocked(listWorkspaceBotCalls).mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
      act(() => void client.invalidateQueries({ queryKey: queryKeys.workspaceBots.allCalls() }));
      const late = pages.top;
      pages.top = feed([call('p5', 40), call('p4', 30)], 'c4');
      await lost('ws-desk', client);
      await settled(() => answer(late));
      expect(calls()).toEqual(['p2', 'p4', 'p5']);
      expect(asked()).toEqual([null, null]);
    });

    it('lets no first read begun before that show them', async () => {
      let answer!: (page: ReturnType<typeof feed>) => void;
      vi.mocked(listWorkspaceBotCalls).mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
      const client = renderPage();
      pages.c5 = feed([call('p4', 30)]);
      await lost('ws-desk', client);
      await settled(() => answer(feed([call('p1', 10, { outside: true, chat: desk })])));
      expect(calls()).toEqual(['p4', 'p5', 'p6']);
    });

    it('lets no older page begun before that bring them back', async () => {
      let answer!: (page: ReturnType<typeof feed>) => void;
      vi.mocked(listWorkspaceBotCalls).mockImplementation(async (_id, options) => (
        options?.before === 'c3' ? new Promise((resolve) => { answer ??= resolve; }) : pages[options?.before ?? 'top']));
      const client = renderPage();
      await screen.findByText('ask p3');
      await waitFor(() => expect(answer).toBeDefined());
      await lost('ws-desk', client);
      await settled(() => answer(pages.c3));
      expect(calls()).toEqual(['p4', 'p5', 'p6']);
      expect(screen.queryByRole('button', { name: /Couldn't load earlier calls/ })).toBeNull();
    });

    it('lets the older ones go and reads the newest again when a reconnect cannot tell what is still reached', async () => {
      const client = await open();
      vi.mocked(listSharedWorkspaces).mockRejectedValue(refused(503));
      pages.top = feed([call('p6', 50), call('p5', 40)]);
      await settled(() => resyncSharedWorkspaces(client));
      expect(calls()).toEqual(['p5', 'p6']);
    });

    it("drops every call of a bot whose own workspace was lost, the ones made elsewhere too", async () => {
      const client = await open();
      vi.mocked(listWorkspaceBotCalls).mockRejectedValue(refused(404));
      await lost('ws-acme', client);
      await screen.findByTestId('bot-calls-gone');
      expect(document.querySelector('[data-post-id]')).toBeNull();
      expect(client.getQueryData(queryKeys.workspaceBots.calls('b-sage'))).toBeUndefined();
    });
  });

  it('has nothing to write in, says where calls are answered and opens the viewer\'s own chat', async () => {
    vi.mocked(openWorkspaceBotChat).mockResolvedValue({ thread_id: 't-mine', workspace_id: 'ws-acme' });
    vi.mocked(listBots).mockResolvedValue([sage({ thread_id: 't-mine' })]);
    renderPage();
    await screen.findByTestId('bot-calls-empty');
    expect(screen.queryByRole('textbox')).toBeNull();
    expect(screen.getByTestId('read-only-foot')).toHaveTextContent('Calls are answered in their group chats.');
    fireEvent.click(screen.getByRole('button', { name: 'Open your chat with Sage' }));
    await waitFor(() => expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-mine'));
    expect(openWorkspaceBotChat).toHaveBeenCalledWith('b-sage');
  });

  it('says how to make a call when there are none', async () => {
    renderPage();
    const empty = await screen.findByTestId('bot-calls-empty');
    expect(empty).toHaveTextContent('No calls yet');
    expect(empty).toHaveTextContent('Type @sage in a group chat');
  });

  it('offers a retry when the calls cannot be read', async () => {
    vi.mocked(listWorkspaceBotCalls).mockRejectedValue(refused(400));
    renderPage();
    const failed = await screen.findByTestId('bot-calls-failed');
    vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p1', 10)]));
    fireEvent.click(within(failed).getByRole('button', { name: 'Retry' }));
    await screen.findByText('ask p1');
  });

  it('says the bot is out of reach when the server does, or the viewer\'s list has none', async () => {
    vi.mocked(listWorkspaceBotCalls).mockRejectedValue(refused(404));
    renderPage();
    await screen.findByTestId('bot-calls-gone');
    expect(screen.queryByTestId('read-only-foot')).toBeNull();
  });

  it('says so too once calls were read, and stops asking', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      vi.mocked(listWorkspaceBotCalls).mockResolvedValue(feed([call('p1', 10, { status: 'queued', answers: [] })]));
      renderPage();
      await screen.findByText('ask p1');
      vi.mocked(listWorkspaceBotCalls).mockRejectedValue(refused(404));
      await act(() => vi.advanceTimersByTimeAsync(8_500));
      expect(await screen.findByTestId('bot-calls-gone')).toBeInTheDocument();
      expect(screen.queryByText('ask p1')).toBeNull();
      expect(screen.queryByTestId('read-only-foot')).toBeNull();
      const reads = vi.mocked(listWorkspaceBotCalls).mock.calls.length;
      await act(() => vi.advanceTimersByTimeAsync(30_000));
      expect(listWorkspaceBotCalls).toHaveBeenCalledTimes(reads);
    } finally {
      vi.useRealTimers();
    }
  });

  it('asks nothing of a bot the viewer does not have', async () => {
    renderPage([]);
    await screen.findByTestId('bot-calls-gone');
    expect(listWorkspaceBotCalls).not.toHaveBeenCalled();
  });

  it("sends a person's own bot to its one chat", () => {
    renderPage([makeBot()], '/chat/bots/b1/calls');
    expect(screen.getByTestId('where')).toHaveTextContent('/chat/t/t-bot');
  });
});
