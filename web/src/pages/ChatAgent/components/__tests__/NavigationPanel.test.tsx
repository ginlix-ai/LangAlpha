import React from 'react';
import { beforeAll, describe, it, expect, vi, type Mock } from 'vitest';
import { act, render as rtlRender, screen, within, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import NavigationPanel from '../NavigationPanel';
import { resetNavPanelExpansion, forgetNavPanelExpansion, expandedWorkspaces } from '../navExpansionStore';
import { loadNavTreeKit } from '../navTreeKit';
import { markThreadDeleted } from '@/lib/deletedThreads';
import { draftKeys, flushDrafts, openDraft, scheduleDraftSave } from '@/lib/composerDrafts';
import { userLocalStorage } from '@/lib/userStorage';

// The panel paints with a static kit until the interactive one loads. Load it
// up front so these cases run against the tree people actually use.
beforeAll(() => loadNavTreeKit());

vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (key: string) => key }),
}));

// The panel's self-contained workspace actions (useWorkspaceActions) need
// router + query contexts, same as its in-app hosts provide.
function Providers({ children }: { children: React.ReactNode }) {
  const [client] = React.useState(
    () => new QueryClient({ defaultOptions: { queries: { retry: false } } }),
  );
  return (
    <MemoryRouter>
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    </MemoryRouter>
  );
}

function render(ui: React.ReactElement) {
  return rtlRender(ui, { wrapper: Providers });
}

const WS_ID = 'ws-1';
const THREAD_ID = 'thread-1';

describe('NavigationPanel — new-thread draft', () => {
  const key = draftKeys.newThread(WS_ID);
  const save = (text: string) => act(() => {
    scheduleDraftSave(key, { text, mentions: [], commands: [], files: [] });
    flushDrafts();
  });
  const externalWrite = (value: string | null) => act(() => {
    if (value === null) userLocalStorage.removeItem('composerDrafts');
    else userLocalStorage.setItem('composerDrafts', value);
    window.dispatchEvent(new StorageEvent('storage', { key: 'composerDrafts', newValue: value }));
  });
  const panel = (threadId: string | null) => (
    <NavigationPanel
      workspaces={[{ workspace_id: WS_ID, name: 'Research', is_home: false }]}
      workspaceThreads={{ [WS_ID]: { threads: [{ thread_id: THREAD_ID, title: 'Existing thread' }] } }}
      currentWorkspaceId={WS_ID}
      currentThreadId={threadId}
      expandWorkspace={vi.fn()}
      onNavigateThread={vi.fn()}
      onNewThread={vi.fn()}
    />
  );

  it('selects only the destination while the outgoing composer is still mounted', () => {
    const close = openDraft(key);
    const { container, rerender } = render(panel(null));
    save('Forecast');
    const row = screen.getByRole('button', { name: /Forecast/ });
    expect(row).toHaveAttribute('aria-current', 'page');
    expect(row).toHaveClass('nav-panel-row-active');
    save('Updated forecast\nSecond line');
    expect(screen.getByRole('button', { name: /Updated forecast/ })).toBe(row);
    expect(row).not.toHaveTextContent('Second line');

    rerender(panel(THREAD_ID));
    expect(row).toBeInTheDocument();
    expect(row).not.toHaveAttribute('aria-current');
    expect(container.querySelectorAll('.nav-panel-row-active')).toHaveLength(1);
    expect(container.querySelector('.nav-panel-row-active')).toHaveTextContent('Existing thread');
    act(close);
    expect(row).toBeInTheDocument();
    save('');
    expect(row).not.toBeInTheDocument();
  });

  it('leaves a saved draft unselected while a separate send waits for a thread ID', () => {
    save('Saved draft');
    const close = openDraft(key);
    render(panel('__default__'));
    const row = screen.getByRole('button', { name: /Saved draft/ });
    expect(row).toHaveAttribute('aria-current', 'page');
    act(close);
    expect(row).toBeInTheDocument();
    expect(row).not.toHaveAttribute('aria-current');
    expect(row).not.toHaveClass('nav-panel-row-active');
    save('');
  });

  it('keeps local text through external edits and clears, then shows the saved draft on close', () => {
    save('Other tab');
    const other = userLocalStorage.getItem('composerDrafts');

    save('Local text');
    const close = openDraft(key);
    const { rerender } = render(panel(null));
    const row = screen.getByRole('button', { name: /Local text/ });
    externalWrite(other);
    expect(row).toHaveTextContent('Local text');
    externalWrite(null);
    expect(row).toBeInTheDocument();
    expect(row).toHaveTextContent('Local text');

    externalWrite(other);
    rerender(panel(THREAD_ID));
    act(close);
    expect(row).toHaveTextContent('Other tab');
    externalWrite(null);
    expect(row).not.toBeInTheDocument();
  });

  it('keeps an empty composer empty until the local text catches up with another tab', () => {
    save('Same words');
    const other = userLocalStorage.getItem('composerDrafts');
    save('');
    const close = openDraft(key);
    render(panel(null));
    externalWrite(other);
    expect(screen.queryByText(/Same words/)).not.toBeInTheDocument();

    // This edit needs a preview update even though storage already matches.
    save('Same words');
    expect(screen.getByRole('button', { name: /Same words/ })).toHaveAttribute('aria-current', 'page');
    save('');
    expect(screen.queryByText(/Same words/)).not.toBeInTheDocument();
    act(close);
  });
});

it('navigates when the current thread is picked again', async () => {
  const onNavigateThread = vi.fn();
  render(
    <NavigationPanel
      workspaces={[{ workspace_id: WS_ID, name: 'Test workspace', is_home: false }]}
      workspaceThreads={{
        [WS_ID]: { threads: [{ thread_id: THREAD_ID, title: 'Test thread' }], loading: false },
      }}
      currentWorkspaceId={WS_ID}
      currentThreadId={THREAD_ID}
      expandWorkspace={vi.fn()}
      onNavigateThread={onNavigateThread}
    />,
  );
  await userEvent.click(screen.getByText('Test thread'));
  expect(onNavigateThread).toHaveBeenCalledWith(WS_ID, THREAD_ID);
});

describe('NavigationPanel — workspace render order', () => {
  it('renders workspaces in prop order without hoisting the current one', () => {
    render(
      <NavigationPanel
        workspaces={[
          { workspace_id: 'ws-a', name: 'Workspace A', is_home: false },
          { workspace_id: 'ws-b', name: 'Workspace B', is_home: false },
          { workspace_id: 'ws-c', name: 'Workspace C', is_home: false },
        ]}
        workspaceThreads={{}}
        currentWorkspaceId="ws-c"
        currentThreadId={null}
        expandWorkspace={vi.fn()}
        onNavigateThread={vi.fn()}
      />,
    );

    const names = screen.getAllByText(/^Workspace [ABC]$/).map((el) => el.textContent);
    expect(names).toEqual(['Workspace A', 'Workspace B', 'Workspace C']);
  });
});

describe('NavigationPanel — show more threads', () => {
  function renderWithThreads(threadsData: { threads: { thread_id: string; title: string }[]; loading: boolean; total?: number }, onLoadMoreThreads = vi.fn()) {
    resetNavPanelExpansion();
    render(
      <NavigationPanel
        workspaces={[{ workspace_id: WS_ID, name: 'Test workspace', is_home: false }]}
        workspaceThreads={{ [WS_ID]: threadsData }}
        currentWorkspaceId={WS_ID}
        currentThreadId={null}
        expandWorkspace={vi.fn()}
        onNavigateThread={vi.fn()}
        onLoadMoreThreads={onLoadMoreThreads}
      />,
    );
    return onLoadMoreThreads;
  }

  it('renders a show-more row when more threads exist server-side and pages on click', async () => {
    const user = userEvent.setup();
    const onLoadMoreThreads = renderWithThreads({
      threads: [
        { thread_id: 't-1', title: 'Thread one' },
        { thread_id: 't-2', title: 'Thread two' },
      ],
      loading: false,
      total: 5,
    });

    const row = screen.getByText('nav.showMore');
    await user.click(row);
    expect(onLoadMoreThreads).toHaveBeenCalledWith(WS_ID);
  });

  it('hides the show-more row when every thread is already shown or total is unknown', () => {
    renderWithThreads({
      threads: [{ thread_id: 't-1', title: 'Thread one' }],
      loading: false,
      total: 1,
    });
    expect(screen.queryByText('nav.showMore')).toBeNull();

    renderWithThreads({
      threads: [{ thread_id: 't-1', title: 'Thread one' }],
      loading: false,
    });
    expect(screen.queryByText('nav.showMore')).toBeNull();
  });
});

describe('NavigationPanel — active-thread auto-reveal', () => {
  function renderWithActiveThread(opts: {
    threadsData: { threads: { thread_id: string; title: string }[]; loading: boolean; total?: number };
    currentThreadId: string | null;
    isHome?: boolean;
    isActive?: boolean;
    onLoadMoreThreads?: Mock<(wsId: string) => void>;
  }) {
    resetNavPanelExpansion();
    const onLoadMoreThreads = opts.onLoadMoreThreads ?? vi.fn<(wsId: string) => void>();
    render(
      <NavigationPanel
        isActive={opts.isActive ?? true}
        workspaces={[{ workspace_id: WS_ID, name: 'Test workspace', is_home: opts.isHome ?? false }]}
        workspaceThreads={{ [WS_ID]: opts.threadsData }}
        currentWorkspaceId={WS_ID}
        currentThreadId={opts.currentThreadId}
        expandWorkspace={vi.fn()}
        onNavigateThread={vi.fn()}
        onLoadMoreThreads={onLoadMoreThreads}
      />,
    );
    return onLoadMoreThreads;
  }

  it('pages in more threads when the active thread is hidden in the collapsed tail', async () => {
    const onLoadMoreThreads = renderWithActiveThread({
      threadsData: {
        threads: [
          { thread_id: 't-1', title: 'Thread one' },
          { thread_id: 't-2', title: 'Thread two' },
        ],
        loading: false,
        total: 14,
      },
      currentThreadId: 't-9', // beyond the loaded page
    });

    await waitFor(() => expect(onLoadMoreThreads).toHaveBeenCalledWith(WS_ID));
  });

  it('does not auto-reveal when the panel is inactive (hidden cached instance)', async () => {
    const onLoadMoreThreads = renderWithActiveThread({
      threadsData: {
        threads: [
          { thread_id: 't-1', title: 'Thread one' },
          { thread_id: 't-2', title: 'Thread two' },
        ],
        loading: false,
        total: 14,
      },
      currentThreadId: 't-9', // beyond the loaded page — would page in if active
      isActive: false,
    });

    // Give any effect a chance to (wrongly) fire before asserting it did not.
    await new Promise((r) => setTimeout(r, 0));
    expect(onLoadMoreThreads).not.toHaveBeenCalled();
  });

  it('does not page when the active thread is already visible', () => {
    const onLoadMoreThreads = renderWithActiveThread({
      threadsData: {
        threads: [
          { thread_id: 't-1', title: 'Thread one' },
          { thread_id: 't-2', title: 'Thread two' },
        ],
        loading: false,
        total: 14,
      },
      currentThreadId: 't-2', // present in the loaded set
    });

    expect(onLoadMoreThreads).not.toHaveBeenCalled();
  });

  describe('when the open thread’s row leaves the list', () => {
    const panel = (currentThreadId: string, threads: { thread_id: string; title: string }[], onLoadMoreThreads: Mock<(wsId: string) => void>) => (
      <NavigationPanel
        workspaces={[{ workspace_id: WS_ID, name: 'Test workspace', is_home: false }]}
        workspaceThreads={{ [WS_ID]: { threads, loading: false, total: 185 } }}
        currentWorkspaceId={WS_ID}
        currentThreadId={currentThreadId}
        expandWorkspace={vi.fn()}
        onNavigateThread={vi.fn()}
        onLoadMoreThreads={onLoadMoreThreads}
      />
    );
    const shown = (id: string) => [{ thread_id: 't-1', title: 'Thread one' }, { thread_id: id, title: 'Open thread' }];
    const without = [{ thread_id: 't-1', title: 'Thread one' }, { thread_id: 't-3', title: 'Thread three' }];

    it('does not page for one this tab removed, which no page holds', async () => {
      resetNavPanelExpansion();
      const onLoadMoreThreads = vi.fn<(wsId: string) => void>();
      const { rerender } = render(panel('t-removed', shown('t-removed'), onLoadMoreThreads));
      // Archiving or deleting it drops the row at once, while the route still
      // names it until the navigation off it lands.
      markThreadDeleted('t-removed');
      rerender(panel('t-removed', without, onLoadMoreThreads));
      await new Promise((r) => setTimeout(r, 0));
      expect(onLoadMoreThreads).not.toHaveBeenCalled();
    });

    it('pages for one that still exists, pushed off the first page', async () => {
      resetNavPanelExpansion();
      const onLoadMoreThreads = vi.fn<(wsId: string) => void>();
      const { rerender } = render(panel('t-pushed', shown('t-pushed'), onLoadMoreThreads));
      rerender(panel('t-pushed', without, onLoadMoreThreads));
      await waitFor(() => expect(onLoadMoreThreads).toHaveBeenCalledWith(WS_ID));
    });
  });

  it('does not page when every thread is already loaded', () => {
    const onLoadMoreThreads = renderWithActiveThread({
      threadsData: {
        threads: [
          { thread_id: 't-1', title: 'Thread one' },
          { thread_id: 't-2', title: 'Thread two' },
        ],
        loading: false,
        total: 2, // loaded.length >= total, nothing more to fetch
      },
      currentThreadId: 't-9',
    });

    expect(onLoadMoreThreads).not.toHaveBeenCalled();
  });

  it('auto-reveals in Home (pages like any other workspace)', async () => {
    const onLoadMoreThreads = renderWithActiveThread({
      threadsData: {
        threads: [{ thread_id: 't-1', title: 'Thread one' }],
        loading: false,
        total: 14,
      },
      currentThreadId: 't-9',
      isHome: true,
    });

    await waitFor(() => expect(onLoadMoreThreads).toHaveBeenCalled());
  });

  it('does not page while a fetch is already in flight', () => {
    const onLoadMoreThreads = renderWithActiveThread({
      threadsData: {
        threads: [{ thread_id: 't-1', title: 'Thread one' }],
        loading: true, // a page is loading; wait for it before paging again
        total: 14,
      },
      currentThreadId: 't-9',
    });

    expect(onLoadMoreThreads).not.toHaveBeenCalled();
  });
});

describe('NavigationPanel — workspace drag-reorder affordances', () => {
  function renderReorderPanel(onReorderWorkspace?: (a: string, b: string) => void) {
    return render(
      <NavigationPanel
        workspaces={[
          { workspace_id: 'ws-home', name: 'Home', status: 'running', is_home: true },
          { workspace_id: 'ws-a', name: 'Workspace A', is_home: false },
        ]}
        workspaceThreads={{}}
        currentWorkspaceId="ws-a"
        currentThreadId={null}
        expandWorkspace={vi.fn()}
        onNavigateThread={vi.fn()}
        onReorderWorkspace={onReorderWorkspace}
      />,
    );
  }

  it('marks workspace header rows sortable, including Home', () => {
    renderReorderPanel(vi.fn());

    const sortable = screen.getByText('Workspace A').closest('[aria-roledescription="sortable"]');
    expect(sortable).not.toBeNull();
    // Home drags too; the pin-boundary guard keeps it inside the pinned
    // block. It shows as the Chief of Staff, not its stored name.
    expect(screen.getByText('agents.chiefOfStaff').closest('[aria-roledescription="sortable"]')).not.toBeNull();
  });

  it('renders plain rows when no reorder handler is provided', () => {
    renderReorderPanel(undefined);

    expect(screen.getByText('Workspace A').closest('[aria-roledescription="sortable"]')).toBeNull();
  });
});

describe('NavigationPanel — expansion survives remounts', () => {
  function renderOrderPanel(currentWorkspaceId: string, expandWorkspace: (wsId: string) => void = vi.fn()) {
    return render(
      <NavigationPanel
        workspaces={[
          { workspace_id: 'ws-a', name: 'Workspace A', is_home: false },
          { workspace_id: 'ws-b', name: 'Workspace B', is_home: false },
        ]}
        workspaceThreads={{
          'ws-a': { threads: [{ thread_id: 'ta-1', title: 'Thread A1' }], loading: false },
          'ws-b': { threads: [{ thread_id: 'tb-1', title: 'Thread B1' }], loading: false },
        }}
        currentWorkspaceId={currentWorkspaceId}
        currentThreadId={null}
        expandWorkspace={expandWorkspace}
        onNavigateThread={vi.fn()}
      />,
    );
  }

  it('keeps a manually opened folder expanded after the panel remounts', async () => {
    resetNavPanelExpansion();
    const user = userEvent.setup();
    const first = renderOrderPanel('ws-a');

    // ws-b starts collapsed; open it manually.
    expect(screen.queryByText('Thread B1')).toBeNull();
    await user.click(screen.getByText('Workspace B'));
    expect(screen.getByText('Thread B1')).toBeInTheDocument();

    // Thread switch remounts the panel (fresh ChatView instance) — the folder
    // the user opened must not auto-collapse.
    first.unmount();
    renderOrderPanel('ws-a');
    expect(screen.getByText('Thread B1')).toBeInTheDocument();
  });

  it('does not re-expand a forgotten (deleted) workspace on remount', async () => {
    resetNavPanelExpansion();
    const user = userEvent.setup();
    const first = renderOrderPanel('ws-a');

    // Open ws-b, then forget it as the delete path does.
    await user.click(screen.getByText('Workspace B'));
    expect(screen.getByText('Thread B1')).toBeInTheDocument();
    forgetNavPanelExpansion('ws-b');

    // On remount the mount-effect must not re-expand ws-b (no spurious 404) and
    // its folder stays collapsed.
    first.unmount();
    const expandSpy = vi.fn();
    renderOrderPanel('ws-a', expandSpy);
    expect(screen.queryByText('Thread B1')).toBeNull();
    expect(expandSpy).not.toHaveBeenCalledWith('ws-b');
  });

  it('lazy-loads threads only when opening a folder, not when collapsing it', async () => {
    resetNavPanelExpansion();
    const user = userEvent.setup();
    const expandSpy = vi.fn();
    renderOrderPanel('ws-a', expandSpy);

    // ws-b starts collapsed — opening it expands the folder and lazy-loads threads.
    // Assert on the store (synchronously mutated by the toggle) rather than the
    // rendered list, which is sensitive to cross-file re-render timing.
    await user.click(screen.getByText('Workspace B'));
    expect(expandedWorkspaces.has('ws-b')).toBe(true);
    expect(expandSpy).toHaveBeenCalledWith('ws-b');
    expandSpy.mockClear();

    // Collapsing must not re-fetch: the shared store is capped and may have
    // evicted the list, so an unconditional expand would fire a needless load.
    await user.click(screen.getByText('Workspace B'));
    expect(expandedWorkspaces.has('ws-b')).toBe(false);
    expect(expandSpy).not.toHaveBeenCalled();
  });
});

describe('NavigationPanel — shared expansion across instances', () => {
  // One panel mounts per cached ChatView, all alive at once. Folder expansion
  // must be consistent across them: opening a folder in the active panel must
  // be reflected by every other mounted panel, not just the one toggled. (The
  // bug: a per-instance snapshot left a panel cached before a folder was opened
  // showing it collapsed, so the same folder appeared open or closed depending
  // on which thread was active.)
  function renderInstance(currentWorkspaceId: string) {
    return render(
      <NavigationPanel
        workspaces={[
          { workspace_id: 'ws-a', name: 'Workspace A', is_home: false },
          { workspace_id: 'ws-b', name: 'Workspace B', is_home: false },
        ]}
        workspaceThreads={{
          'ws-a': { threads: [{ thread_id: 'ta-1', title: 'Thread A1' }], loading: false },
          'ws-b': { threads: [{ thread_id: 'tb-1', title: 'Thread B1' }], loading: false },
        }}
        currentWorkspaceId={currentWorkspaceId}
        currentThreadId={null}
        expandWorkspace={vi.fn()}
        onNavigateThread={vi.fn()}
      />,
    );
  }

  it('reflects a folder toggle in one panel across all mounted panels', async () => {
    resetNavPanelExpansion();
    const user = userEvent.setup();
    const a = renderInstance('ws-a');
    const b = renderInstance('ws-a');

    // ws-b starts collapsed in both panels.
    expect(within(a.container).queryByText('Thread B1')).toBeNull();
    expect(within(b.container).queryByText('Thread B1')).toBeNull();

    // Open ws-b in panel A only.
    await user.click(within(a.container).getByText('Workspace B'));

    // Both panels show it open — the store is shared and live, not snapshotted.
    expect(within(a.container).getByText('Thread B1')).toBeInTheDocument();
    expect(within(b.container).getByText('Thread B1')).toBeInTheDocument();

    // Collapsing in panel B also propagates back to panel A. Use waitFor: the
    // in-place collapse runs an AnimatePresence exit, so the row lingers in the
    // DOM for a tick before it's removed.
    await user.click(within(b.container).getByText('Workspace B'));
    await waitFor(() => expect(within(a.container).queryByText('Thread B1')).toBeNull());
    await waitFor(() => expect(within(b.container).queryByText('Thread B1')).toBeNull());
  });

  // Models the reported repro: expand a NON-current folder, then navigate to a
  // thread in a DIFFERENT workspace (fresh panel, different currentWorkspaceId).
  // The manual expansion must persist — it should not auto-collapse.
  function renderInstanceWithThreeWorkspaces(currentWorkspaceId: string) {
    return render(
      <NavigationPanel
        workspaces={[
          { workspace_id: 'ws-a', name: 'Workspace A', is_home: false },
          { workspace_id: 'ws-b', name: 'Workspace B', is_home: false },
          { workspace_id: 'ws-c', name: 'Workspace C', is_home: false },
        ]}
        workspaceThreads={{
          'ws-a': { threads: [{ thread_id: 'ta-1', title: 'Thread A1' }], loading: false },
          'ws-b': { threads: [{ thread_id: 'tb-1', title: 'Thread B1' }], loading: false },
          'ws-c': { threads: [{ thread_id: 'tc-1', title: 'Thread C1' }], loading: false },
        }}
        currentWorkspaceId={currentWorkspaceId}
        currentThreadId={null}
        expandWorkspace={vi.fn()}
        onNavigateThread={vi.fn()}
      />,
    );
  }

  it('keeps a manually expanded non-current folder open after navigating to another workspace', async () => {
    resetNavPanelExpansion();
    const user = userEvent.setup();

    // On a thread in ws-a; manually expand ws-b (not the current workspace).
    const first = renderInstanceWithThreeWorkspaces('ws-a');
    expect(within(first.container).queryByText('Thread B1')).toBeNull();
    await user.click(within(first.container).getByText('Workspace B'));
    expect(within(first.container).getByText('Thread B1')).toBeInTheDocument();

    // Navigate to a thread in ws-c: old ChatView's panel unmounts, a fresh panel
    // mounts with a different currentWorkspaceId.
    first.unmount();
    const second = renderInstanceWithThreeWorkspaces('ws-c');

    // ws-b must still be expanded — manual expansion persists across navigation.
    expect(within(second.container).getByText('Thread B1')).toBeInTheDocument();
  });
});
