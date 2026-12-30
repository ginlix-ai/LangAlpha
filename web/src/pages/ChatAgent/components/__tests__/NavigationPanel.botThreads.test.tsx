import React from 'react';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import NavigationPanel from '../NavigationPanel';
import { expandedWorkspaces, resetNavPanelExpansion, revealInWorkspace, useRevealRequest } from '../navExpansionStore';
import { loadNavTreeKit } from '../navTreeKit';
import { getNavPrefs, resetNavPrefs, setNavPrefs, setSectionFolded } from '../../utils/navPrefs';
import { queryKeys } from '@/lib/queryKeys';
import { runAuthResets } from '@/lib/authResets';
import type { ThreadsData } from '../NavigationRows';
import type { Thread, ThreadBotRole } from '@/types/api';

beforeAll(() => {
  // jsdom lays nothing out, so it has no scrolling to do.
  Element.prototype.scrollIntoView ??= vi.fn();
  return loadNavTreeKit();
});

vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key }),
}));

// The flags read answers only when a test says so; the others seed it.
let answerFeatures: ((data: unknown) => void) | null = null;
vi.mock('@/api/features', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/features')>()),
  getFeatures: () => new Promise((resolve) => { answerFeatures = resolve; }),
}));

// Every test but one seeds the bots; that one has the read fail.
vi.mock('@/api/bots', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/bots')>()),
  // A refusal, which the read does not retry.
  listBots: () => Promise.reject(Object.assign(new Error('Request failed with status code 403'), { response: { status: 403 } })),
}));

const WS_ID = 'ws-1';
const THREAD_ID = 'thread-1';
const MY_BOT = 'bot-1';

afterEach(() => {
  resetNavPanelExpansion();
  resetNavPrefs();
});

function client({ botsOn = true }: { botsOn?: boolean } = {}) {
  // Nothing goes stale, so nothing seeded is read again from a server the test lacks.
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  qc.setQueryData(queryKeys.features.list(), {
    features: [{ key: 'bots', label: 'Bots', description: '', enabled: botsOn }],
  });
  qc.setQueryData(queryKeys.bots.list(), [{ bot_id: MY_BOT, name: 'Rex' }]);
  qc.setQueryData(queryKeys.threads.botConversations(), { threads: [] });
  return qc;
}

function panel(qc: QueryClient, props: Partial<React.ComponentProps<typeof NavigationPanel>> = {}) {
  return (
    <MemoryRouter>
      <QueryClientProvider client={qc}>
        <NavigationPanel
          workspaces={[{ workspace_id: WS_ID, name: 'Research', is_home: false }]}
          workspaceThreads={{}}
          currentWorkspaceId={WS_ID}
          currentThreadId={THREAD_ID}
          expandWorkspace={vi.fn()}
          onNavigateThread={vi.fn()}
          {...props}
        />
      </QueryClientProvider>
    </MemoryRouter>
  );
}

/** Opens THREAD_ID in WS_ID with what the cache knows of the thread and the bots flag. */
function openThread({ botsOn = true, role, botId = MY_BOT }: { botsOn?: boolean; role?: ThreadBotRole | null; botId?: string }) {
  const qc = client({ botsOn });
  if (role !== undefined) {
    qc.setQueryData<Partial<Thread>>(queryKeys.threads.detail(THREAD_ID), {
      thread_id: THREAD_ID,
      workspace_id: WS_ID,
      bot_id: role ? botId : null,
      bot_role: role,
    });
  }
  const expandWorkspace = vi.fn();
  render(panel(qc, { expandWorkspace }));
  return { expanded: expandedWorkspaces.has(WS_ID), loaded: expandWorkspace.mock.calls.length > 0 };
}

const FOLDED = { expanded: false, loaded: false };
const OPENED = { expanded: true, loaded: true };

describe('NavigationPanel — a thread the Bots section lists', () => {
  it('leaves the workspace folded for a thread one of my bots handed work to', () => {
    expect(openThread({ role: 'work' })).toEqual(FOLDED);
  });

  it("leaves the workspace folded for a bot's own conversation", () => {
    expect(openThread({ role: 'conversation' })).toEqual(FOLDED);
  });

  it('leaves it folded when those threads are listed in both places', () => {
    setNavPrefs({ botThreadsIn: 'both' });
    expect(openThread({ role: 'work' })).toEqual(FOLDED);
  });

  it('waits, with bots on, for a thread nothing has read yet', () => {
    expect(openThread({})).toEqual(FOLDED);
  });

  it('opens the workspace for an ordinary thread', () => {
    expect(openThread({ role: null })).toEqual(OPENED);
  });

  it('opens the workspace once a list holding an ordinary thread arrives, its record unread', () => {
    const qc = client();
    const view = render(panel(qc));
    expect(expandedWorkspaces.has(WS_ID)).toBe(false);
    view.rerender(panel(qc, {
      workspaceThreads: { [WS_ID]: { threads: [{ thread_id: THREAD_ID, bot_id: null, bot_role: null }], loading: false, total: 1 } },
    }));
    expect(expandedWorkspaces.has(WS_ID)).toBe(true);
  });

  it("opens the workspace for a colleague's bot's thread, which has no row under my bots", () => {
    expect(openThread({ role: 'work', botId: 'their-bot' })).toEqual(OPENED);
  });

  it("opens the workspace when a bot's threads are listed in their workspace only", () => {
    setNavPrefs({ botThreadsIn: 'workspace' });
    expect(openThread({ role: 'work' })).toEqual(OPENED);
  });

  it('opens the workspace with bots off, as the Bots section is not there', () => {
    expect(openThread({ botsOn: false, role: 'work' })).toEqual(OPENED);
  });
});

describe('NavigationPanel — before the flags are read', () => {
  function openUnread(role: ThreadBotRole | null) {
    answerFeatures = null;
    const qc = client();
    qc.removeQueries({ queryKey: queryKeys.features.list() });
    qc.setQueryData<Partial<Thread>>(queryKeys.threads.detail(THREAD_ID), {
      thread_id: THREAD_ID, workspace_id: WS_ID, bot_id: role ? MY_BOT : null, bot_role: role,
    });
    const expandWorkspace = vi.fn();
    render(panel(qc, { expandWorkspace }));
    return { qc, expandWorkspace };
  }

  it("keeps a bot's thread's workspace folded while they load, and after", async () => {
    const { qc, expandWorkspace } = openUnread('work');
    expect(expandedWorkspaces.has(WS_ID)).toBe(false);
    await waitFor(() => expect(answerFeatures).not.toBeNull());
    await act(async () => {
      answerFeatures!({ features: [{ key: 'bots', label: 'Bots', description: '', enabled: true }] });
    });
    await waitFor(() => expect(qc.getQueryState(queryKeys.features.list())?.status).toBe('success'));
    expect(expandedWorkspaces.has(WS_ID)).toBe(false);
    expect(expandWorkspace).not.toHaveBeenCalled();
  });

  it('opens an ordinary thread\'s workspace without waiting for them', () => {
    const { expandWorkspace } = openUnread(null);
    expect(expandedWorkspaces.has(WS_ID)).toBe(true);
    expect(expandWorkspace).toHaveBeenCalledWith(WS_ID);
  });
});

describe('NavigationPanel — a bot thread whose place is unknown', () => {
  it('opens the workspace and pages to the thread when the bots cannot be read', async () => {
    const qc = client();
    qc.removeQueries({ queryKey: queryKeys.bots.list() });
    qc.setQueryData<Partial<Thread>>(queryKeys.threads.detail(THREAD_ID), {
      thread_id: THREAD_ID, workspace_id: WS_ID, bot_id: MY_BOT, bot_role: 'work',
    });
    const onLoadMoreThreads = vi.fn();
    render(panel(qc, {
      onLoadMoreThreads,
      workspaceThreads: { [WS_ID]: { threads: [{ thread_id: 't-a' }], loading: false, total: 9 } },
    }));
    await waitFor(() => expect(expandedWorkspaces.has(WS_ID)).toBe(true));
    // The lists then keep the bots' threads (navHidesBotWork), so a page
    // holds it, as for any thread of the workspace.
    await waitFor(() => expect(onLoadMoreThreads).toHaveBeenCalledWith(WS_ID));
  });
});

describe('NavigationPanel — the choice of where bots\' threads show', () => {
  it('drops both copies of the pages in hand when it moves, the one it goes back to included', () => {
    runAuthResets();
    const qc = client();
    const unfiltered = queryKeys.threads.page(WS_ID, 20);
    const filtered = queryKeys.threads.page(WS_ID, 20, true);
    const gallery = queryKeys.threads.gallery(WS_ID, false);
    for (const key of [unfiltered, filtered, gallery]) qc.setQueryData(key, { threads: [], total: 0 });
    render(panel(qc, { currentThreadId: null }));

    act(() => setNavPrefs({ botThreadsIn: 'workspace' }));

    expect(qc.getQueryData(unfiltered)).toBeUndefined();
    expect(qc.getQueryData(filtered)).toBeUndefined();
    expect(qc.getQueryData(gallery)).toBeDefined();
  });
});

describe('NavigationPanel — Show in workspace', () => {
  function Pending({ onChange }: { onChange: (pending: boolean) => void }) {
    const request = useRevealRequest();
    React.useEffect(() => onChange(!!request), [request, onChange]);
    return null;
  }

  function threads(ids: string[], total: number, wsId = WS_ID): Record<string, ThreadsData> {
    return { [wsId]: { threads: ids.map((id) => ({ thread_id: id, title: id })), loading: false, total } };
  }

  /** Puts `threadId` on my bot's list, as the Bots section read it. */
  function onMyBot(qc: QueryClient, threadId: string, wsId = WS_ID) {
    qc.setQueryData(queryKeys.threads.botPage(MY_BOT, 3, 'updated_at'), {
      threads: [{ thread_id: threadId, workspace_id: wsId, bot_id: MY_BOT, bot_role: 'work' }],
      total: 1,
    });
  }

  const elsewhere = { currentWorkspaceId: 'ws-other', currentThreadId: 'elsewhere' };

  function flashed(view: ReturnType<typeof render>, selector: string) {
    return view.container.querySelector(selector)?.closest('.nav-panel-row')?.classList.contains('nav-panel-row-flash');
  }

  it('opens the workspace, pages until the thread is listed, then marks its row', async () => {
    setNavPrefs({ botThreadsIn: 'both' });
    const qc = client();
    onMyBot(qc, 't-b');
    const onLoadMoreThreads = vi.fn();
    const expandWorkspace = vi.fn();
    const pending = vi.fn();
    const props = { ...elsewhere, expandWorkspace, onLoadMoreThreads };
    const view = render(<>{panel(qc, { ...props, workspaceThreads: threads(['t-a'], 2) })}<Pending onChange={pending} /></>);

    act(() => revealInWorkspace(WS_ID, 't-b'));
    expect(expandedWorkspaces.has(WS_ID)).toBe(true);
    expect(expandWorkspace).toHaveBeenCalledWith(WS_ID);
    expect(onLoadMoreThreads).toHaveBeenCalledWith(WS_ID);

    view.rerender(<>{panel(qc, { ...props, workspaceThreads: threads(['t-a', 't-b'], 2) })}<Pending onChange={pending} /></>);
    await waitFor(() => expect(pending).toHaveBeenLastCalledWith(false));
    await waitFor(() => expect(flashed(view, '[data-nav-key="thread:t-b:title"]')).toBe(true));
  });

  it('marks the workspace row, without paging, for a thread listed under its bot alone', async () => {
    const qc = client();
    onMyBot(qc, 't-b');
    const onLoadMoreThreads = vi.fn();
    const view = render(panel(qc, { ...elsewhere, onLoadMoreThreads, workspaceThreads: threads(['t-a'], 5) }));

    act(() => revealInWorkspace(WS_ID, 't-b'));
    expect(onLoadMoreThreads).not.toHaveBeenCalled();
    await waitFor(() => expect(flashed(view, `[data-ws-id="${WS_ID}"] [data-nav-key="header"]`)).toBe(true));
  });

  it('unfolds the section once, a refold holding when another panel picks the request up', () => {
    setNavPrefs({ botThreadsIn: 'both', foldedSections: ['workspaces'] });
    const qc = client();
    const props = { ...elsewhere, onLoadMoreThreads: vi.fn(), workspaceThreads: threads(['t-a'], 2) };
    const drawer = render(panel(qc, props));

    act(() => revealInWorkspace(WS_ID, 't-b'));
    expect(getNavPrefs().foldedSections).toEqual([]);
    act(() => setSectionFolded('workspaces', true));
    // The phone's drawer, closed and opened again while the page is still out.
    drawer.unmount();
    render(panel(qc, props));
    expect(getNavPrefs().foldedSections).toEqual(['workspaces']);
  });

  it('keeps the mark while something inside the row ends an animation of its own', async () => {
    const title = '[data-nav-key="thread:t-a:title"]';
    const view = render(panel(client(), { ...elsewhere, workspaceThreads: threads(['t-a'], 1) }));
    act(() => revealInWorkspace(WS_ID, 't-a'));
    await waitFor(() => expect(flashed(view, title)).toBe(true));

    const words = view.container.querySelector(title)!;
    fireEvent.animationEnd(words);
    expect(flashed(view, title)).toBe(true);
    fireEvent.animationEnd(words.closest('.nav-panel-row')!);
    expect(flashed(view, title)).toBe(false);
  });

  it('serves a second request after the first is done, reading its workspace too', async () => {
    const qc = client();
    const expandWorkspace = vi.fn();
    const workspaces = [
      { workspace_id: WS_ID, name: 'Research', is_home: false },
      { workspace_id: 'ws-2', name: 'Desk', is_home: false },
    ];
    const view = render(panel(qc, { ...elsewhere, workspaces, expandWorkspace, workspaceThreads: threads(['t-a'], 1) }));

    act(() => revealInWorkspace(WS_ID, 't-a'));
    await waitFor(() => expect(flashed(view, '[data-nav-key="thread:t-a:title"]')).toBe(true));
    act(() => revealInWorkspace('ws-2', 't-z'));
    expect(expandWorkspace).toHaveBeenLastCalledWith('ws-2');
  });

  it('brings in the workspaces past the ones shown, then marks the row', async () => {
    const qc = client();
    const onLoadMore = vi.fn();
    const props = { ...elsewhere, hasMore: true, onLoadMore, workspaceThreads: threads(['t-b'], 1, 'ws-far') };
    const view = render(panel(qc, props));

    act(() => revealInWorkspace('ws-far', 't-b'));
    expect(onLoadMore).toHaveBeenCalledTimes(1);

    const workspaces = [
      { workspace_id: WS_ID, name: 'Research', is_home: false },
      { workspace_id: 'ws-far', name: 'Far', is_home: false },
    ];
    view.rerender(panel(qc, { ...props, hasMore: false, workspaces }));
    await waitFor(() => expect(flashed(view, '[data-nav-key="thread:t-b:title"]')).toBe(true));
    expect(onLoadMore).toHaveBeenCalledTimes(1);
  });

  it('stops at the most one read returns and marks the workspace row', async () => {
    const qc = client();
    const onLoadMoreThreads = vi.fn();
    const ids = Array.from({ length: 100 }, (_, i) => `t-${i}`);
    const view = render(panel(qc, { ...elsewhere, onLoadMoreThreads, workspaceThreads: threads(ids, 150) }));

    act(() => revealInWorkspace(WS_ID, 't-old'));
    await waitFor(() => expect(flashed(view, `[data-ws-id="${WS_ID}"] [data-nav-key="header"]`)).toBe(true));
    expect(onLoadMoreThreads).not.toHaveBeenCalled();
  });
});
