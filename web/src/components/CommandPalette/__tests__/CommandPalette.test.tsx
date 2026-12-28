import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { queryOptions } from '@tanstack/react-query';
import { useLocation } from 'react-router';
import { renderWithProviders } from '@/test/utils';
import { recordRecentTicker } from '@/lib/recentTickers';
import { setStorageUser } from '@/lib/userStorage';
import { CreateWorkspaceHost } from '@/components/CreateWorkspaceHost';
import { clientOs } from '@/lib/clientOs';
import { searchConversations } from '@/api/search';
import { getRecentThreads, getThread } from '@/pages/ChatAgent/utils/api';
import { CommandPaletteProvider, useCommandPalette } from '../CommandPaletteProvider';

// The palette's sources answer with nothing, and at once: these tests are
// about its keys and focus, not what it finds.
// One workspace, with one thread, is there to scope to.
vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getRecentThreads: vi.fn(async () => ({ threads: [] })),
  getThread: vi.fn(async (id: string) => ({ thread_id: id, workspace_id: 'ws1', group_chat: id === 'g1' ? {} : null })),
  getWorkspaceThreads: vi.fn(async () => ({
    threads: [{ thread_id: 't1', title: 'NVDA margins', workspace_id: 'ws1', updated_at: '2026-11-08T00:00:00Z' }],
  })),
}));
const getOpens = vi.hoisted(() => vi.fn());
vi.mock('@/api/linkOpens', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  linkOpensQuery: (code: string) => queryOptions({ queryKey: ['opens', code], queryFn: () => getOpens(code), retry: false }),
}));
vi.mock('@/hooks/useFeatures', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useFeatures: () => ({ data: [{ key: 'drive', enabled: true }], isLoading: false }),
}));
vi.mock('@/pages/Drive/SaveSharedCopy', () => ({
  default: ({ code, name }: { code: string; name: string }) => <div role="dialog" aria-label={`Save a copy of ${name}`}>{code}</div>,
}));
vi.mock('@/api/search', () => ({
  searchConversations: vi.fn(async () => ({ threads: [], turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [] })),
  getSearchPreview: vi.fn(async () => {
    throw new Error('no preview here');
  }),
}));
vi.mock('@/hooks/useAllWorkspaces', () => ({
  useAllWorkspaces: () => ({ data: { workspaces: [{ workspace_id: 'ws1', name: 'Semis', status: 'running', is_home: false }] } }),
}));
vi.mock('@/hooks/useSkills', () => ({ useSkills: () => ({ data: [] }) }));
vi.mock('@/hooks/useHomeWorkspace', () => ({
  homeWorkspaceQuery: () =>
    queryOptions({ queryKey: ['workspaces', 'home'], queryFn: async () => ({ workspace_id: 'home', is_home: true, name: 'Home' }) }),
}));
const symbolSearch = vi.hoisted(() => ({ state: { hits: [] as unknown[], loading: false } }));
vi.mock('@/hooks/useSymbolSearch', () => ({ useSymbolSearch: () => symbolSearch.state }));
const sharedWorkspaces = vi.hoisted(() => ({ list: [] as unknown[] }));
vi.mock('@/hooks/useSharedWorkspaces', () => ({
  useSharedWorkspaces: () => ({ data: { workspaces: sharedWorkspaces.list, can_create: false }, enabled: true }),
}));
vi.mock('@/lib/quotes', async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useQuotes: () => ({ quotes: {} }),
}));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('@/hooks/useAppearance', () => ({ useAppearance: () => ({ pickTheme: vi.fn() }) }));
vi.mock('@/components/nav/useNavItems', () => ({ useNavItems: () => [] }));
vi.mock('@/pages/Settings/panels/usePreferenceWrite', () => ({ useSaveFailureToast: () => vi.fn() }));
vi.mock('@/pages/ChatAgent/hooks/useCreateWorkspace', () => ({ useCreateWorkspace: () => vi.fn() }));
vi.mock('@/pages/ChatAgent/components/CreateWorkspaceModal', () => ({
  default: () => (
    <div role="dialog" aria-label="Create workspace">
      <input aria-label="Workspace name" autoFocus />
    </div>
  ),
}));

/** Where the app is, so a test reads which row ran. */
function Path() {
  const { pathname, search } = useLocation();
  return (
    <>
      <output aria-label="Path">{pathname}</output>
      <output aria-label="Query">{search}</output>
    </>
  );
}

/** A surface that opens the palette at a kind, as the phone's Dashboard field does. */
function OpensTickers() {
  const palette = useCommandPalette();
  return (
    <button type="button" onClick={() => palette?.open({ kind: 'tickers' })}>
      Search stocks
    </button>
  );
}

function renderShell(route?: string) {
  return renderWithProviders(
    <CreateWorkspaceHost>
      <CommandPaletteProvider>
        <textarea aria-label="Composer" />
        <OpensTickers />
        <Path />
      </CommandPaletteProvider>
    </CreateWorkspaceHost>,
    { route },
  );
}
const path = () => screen.getByLabelText('Path').textContent;
const query = () => screen.getByLabelText('Query').textContent;

// The shortcut as this keyboard sends it (jsdom's user agent can read as Windows).
const shortcut = () =>
  fireEvent.keyDown(document.activeElement ?? window, { key: 'k', ...(clientOs() === 'windows' ? { ctrlKey: true } : { metaKey: true }) });
/** A key pressed wherever focus is, as the browser would send it. */
const press = (key: string) => fireEvent.keyDown(document.activeElement ?? window, { key });
const field = () => screen.findByRole('combobox');

// The palette's code, loaded once up front so each open waits only on the
// lazy component's own promise, as it does in the app once the code is warm.
beforeAll(async () => {
  await import('../CommandPalette');
}, 30_000);

beforeEach(() => {
  vi.clearAllMocks();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('the key buffer', () => {
  it('gives the field what was typed before it had focus, and keeps it off the page', async () => {
    renderShell();
    const composer = screen.getByLabelText('Composer');
    composer.focus();
    shortcut();
    // The page's own key handlers, which would send a draft on Enter.
    const heard: string[] = [];
    const listen = (e: KeyboardEvent) => heard.push(e.key);
    document.addEventListener('keydown', listen);
    // The palette's code is still loading: these land nowhere but the buffer.
    expect(press('n')).toBe(false);
    expect(press('v')).toBe(false);
    press('x');
    press('Backspace');
    press('Enter');

    document.removeEventListener('keydown', listen);
    expect(heard).not.toContain('Enter');
    expect(composer).not.toHaveFocus();
    expect(composer).toHaveValue('');
    const input = await field();
    await waitFor(() => expect(input).toHaveFocus());
    expect(input).toHaveValue('nv');
  });

  it('takes an IME composition finished before the field had focus', async () => {
    renderShell();
    screen.getByLabelText('Composer').focus();
    shortcut();
    // Focus moved off the composer at once, to where the composition then runs.
    const standIn = document.activeElement as HTMLInputElement;
    expect(standIn).not.toBe(screen.getByLabelText('Composer'));
    press('a');
    fireEvent.compositionStart(standIn);
    standIn.value = '毛利';
    fireEvent.input(standIn);
    fireEvent.compositionEnd(standIn, { data: '毛利' });

    const input = await field();
    await waitFor(() => expect(input).toHaveValue('a毛利'));
    expect(screen.getByLabelText('Composer')).toHaveValue('');
  });

  it('closes on Escape before the palette drew, handing focus back', async () => {
    renderShell();
    const composer = screen.getByLabelText('Composer');
    composer.focus();
    shortcut();
    press('Escape');
    expect(composer).toHaveFocus();
  });
});

describe('focus', () => {
  it('returns to where it was when the palette closes', async () => {
    renderShell();
    const composer = screen.getByLabelText('Composer');
    composer.focus();
    shortcut();
    const input = await field();
    await waitFor(() => expect(input).toHaveFocus());

    fireEvent.keyDown(input, { key: 'Escape' });
    await waitFor(() => expect(screen.queryByRole('combobox')).not.toBeInTheDocument());
    expect(composer).toHaveFocus();
  });
});

describe('New workspace', () => {
  it('opens its dialog as the palette closes, and the dialog keeps focus', async () => {
    renderShell();
    screen.getByLabelText('Composer').focus();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'new workspace' } });
    const row = await screen.findByRole('option', { name: /New workspace/ });
    fireEvent.click(row);

    const dialog = await screen.findByRole('dialog', { name: 'Create workspace' });
    await waitFor(() => expect(screen.queryByRole('combobox')).not.toBeInTheDocument());
    await act(async () => {});
    expect(dialog).toBeInTheDocument();
    expect(screen.getByLabelText('Workspace name')).toHaveFocus();
  });
});

describe('scopes', () => {
  const selected = (name: RegExp) => waitFor(() => expect(screen.getByRole('option', { name })).toHaveAttribute('aria-selected', 'true'));

  it('narrows to a workspace on Tab and to its thread on another, and Backspace steps back out of each', async () => {
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'semis' } });
    await selected(/Semis/);

    fireEvent.keyDown(input, { key: 'Tab' });
    expect(input).toHaveFocus();
    expect(input).toHaveValue('');
    expect(input).toHaveAccessibleName('Search in Semis');
    // Its newest threads, before a word is typed.
    await selected(/NVDA margins/);
    expect(screen.getByText('Tab: search in it.', { exact: false })).toBeInTheDocument();

    fireEvent.keyDown(input, { key: 'Tab' });
    expect(input).toHaveAccessibleName('Search in NVDA margins');
    expect(screen.getByText('Search in this thread')).toBeInTheDocument();

    fireEvent.keyDown(input, { key: 'Backspace' });
    expect(input).toHaveAccessibleName('Search in Semis');
    fireEvent.keyDown(input, { key: 'Backspace' });
    expect(input).toHaveAccessibleName(/Search threads/);
    expect(input).toHaveValue('semis');
    await selected(/Semis/);
  });

  it('opens a pasted share link in the app, in a workspace scope too, and searches for nothing', async () => {
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'semis' } });
    await selected(/Semis/);
    fireEvent.keyDown(input, { key: 'Tab' });
    vi.mocked(searchConversations).mockClear();
    getOpens.mockResolvedValue({ kind: 'app', name: 'Screener', audience: 'public', audience_name: null, shared_by: null, place: null });
    fireEvent.change(input, { target: { value: `${window.location.origin}/a/TnVftlXfU0nN` } });
    // Not the Ask row, which quotes the link.
    await selected(/^Screener/);
    fireEvent.keyDown(input, { key: 'Enter' });
    await waitFor(() => expect(path()).toBe('/shared/TnVftlXfU0nN'));
    expect(searchConversations).not.toHaveBeenCalled();
  });

  it.each([
    [{ audience: 'team', place: { kind: 'drive', space: 'team-semis', path: 'a.md', name: 'Semis' } }, /q3\.md.*Semis Drive · Can edit/],
    [{ audience: null, place: { kind: 'workspace', workspace_id: 'w', path: 'q3.md', name: 'Earnings' } }, /q3\.md.*Earnings · Can edit/],
    [{ audience: 'organization', audience_name: 'Acme', shared_by: 'Mei' }, /q3\.md.*View only · Shared by Mei with Acme/],
    [{ audience: 'public' }, /q3\.md.*View only · Anyone with the link/],
  ])('says what a pasted link is and what may be done with it: %o', async (answer, row) => {
    getOpens.mockResolvedValue({ kind: 'file', name: 'q3.md', audience_name: null, shared_by: null, place: null, ...answer });
    renderShell();
    shortcut();
    fireEvent.change(await field(), { target: { value: `${window.location.origin}/a/TnVftlXfU0nN` } });
    await selected(row);
  });

  describe('a pasted link to a view-only file', () => {
    const paste = async (route: string) => {
      getOpens.mockResolvedValue({ kind: 'file', name: 'q3.md', audience: 'public', audience_name: null, shared_by: null, place: null });
      renderShell(route);
      shortcut();
      const input = await field();
      fireEvent.change(input, { target: { value: `${window.location.origin}/a/TnVftlXfU0nN` } });
      await selected(/q3\.md.*View only/);
      return input;
    };

    it('opens in the Drive, beside the files shared with the person', async () => {
      fireEvent.keyDown(await paste('/dashboard'), { key: 'Enter' });
      await waitFor(() => expect(path()).toBe('/drive'));
      expect(query()).toBe('?shared=1&link=TnVftlXfU0nN');
    });

    it('opens beside the chat on screen, which stays', async () => {
      fireEvent.keyDown(await paste('/chat/t/t1'), { key: 'Enter' });
      await waitFor(() => expect(query()).not.toBe(''));
      expect(path()).toBe('/chat/t/t1');
      expect(new URLSearchParams(query()!).get('drive')).toBe('shared=1&link=TnVftlXfU0nN');
    });

    it('asks where to save a copy once the palette has closed, going nowhere', async () => {
      const input = await paste('/dashboard');
      fireEvent.keyDown(input, { key: 'ArrowRight' });
      fireEvent.click(await screen.findByRole('option', { name: /Save a copy/ }));
      expect(await screen.findByRole('dialog', { name: 'Save a copy of q3.md' })).toHaveTextContent('TnVftlXfU0nN');
      expect(screen.queryByRole('combobox')).not.toBeInTheDocument();
      expect(path()).toBe('/dashboard');
    });
  });

  describe('Enter on a pasted link still being read', () => {
    /** Pastes the link beside a chat and presses Enter, both before the server answers. */
    const pasteAndEnter = async () => {
      let answer!: (opens: object) => void;
      let fail!: (err: Error) => void;
      getOpens.mockReturnValue(new Promise((resolve, reject) => { answer = resolve; fail = reject; }));
      renderShell('/chat/t/t1');
      shortcut();
      const input = await field();
      fireEvent.change(input, { target: { value: `${window.location.origin}/a/TnVftlXfU0nN` } });
      await selected(/^localhost\S*\/a\/TnVftlXfU0nN/);
      fireEvent.keyDown(input, { key: 'Enter' });
      await act(async () => {});
      // It waits in the open palette, which shows it's busy.
      expect(input).toBeInTheDocument();
      expect(within(input.parentElement!).getByRole('status')).toBeInTheDocument();
      expect(path() + query()!).toBe('/chat/t/t1');
      return { answer, fail };
    };
    const gone = () => waitFor(() => expect(screen.queryByRole('combobox')).not.toBeInTheDocument());

    it.each([
      ['a view-only file', null, { drive: 'shared=1&link=TnVftlXfU0nN' }],
      ["a file of the chat's workspace", { kind: 'workspace', workspace_id: 'ws1', path: 'q3.md', name: 'Semis' }, { file: 'q3.md' }],
    ])('opens %s beside the chat once the answer lands, from the one request', async (_what, place, beside) => {
      const { answer } = await pasteAndEnter();
      answer({ kind: 'file', name: 'q3.md', audience: 'public', audience_name: null, shared_by: null, place });
      await gone();
      // The palette closes first, and the address follows in a render of its own.
      await waitFor(() => expect(Object.fromEntries(new URLSearchParams(query()!))).toEqual(beside));
      expect(path()).toBe('/chat/t/t1');
      expect(getOpens).toHaveBeenCalledTimes(1);
    });

    it('goes to its page in the app, which says why, when the request fails', async () => {
      const { fail } = await pasteAndEnter();
      fail(Object.assign(new Error('down'), { response: { status: 503 } }));
      await gone();
      await waitFor(() => expect(path()).toBe('/shared/TnVftlXfU0nN'));
    });

    it('stays, and says so, when the link does not open for the person', async () => {
      const { fail } = await pasteAndEnter();
      fail(Object.assign(new Error('gone'), { response: { status: 404 } }));
      expect(await screen.findByText(/This link isn't available to you/)).toBeInTheDocument();
      expect(path()).toBe('/chat/t/t1');
    });
  });

  it('says a pasted link does not open for the person, in place of a row', async () => {
    getOpens.mockRejectedValue(Object.assign(new Error('gone'), { response: { status: 404 } }));
    renderShell();
    shortcut();
    fireEvent.change(await field(), { target: { value: `${window.location.origin}/a/TnVftlXfU0nN` } });
    expect(await screen.findByText(/This link isn't available to you/)).toBeInTheDocument();
    expect(screen.queryByText('Shared link')).not.toBeInTheDocument();
  });

  it('takes a leading $ as the tickers chip, and Escape steps out of it before closing', async () => {
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: '$NVDA' } });
    expect(input).toHaveValue('NVDA');
    expect(input).toHaveAccessibleName('Search in Tickers');

    fireEvent.keyDown(input, { key: 'Escape' });
    expect(input).toHaveAccessibleName(/Search threads/);
    expect(screen.getByRole('combobox')).toBeInTheDocument();
  });

  describe('a bare exchange code', () => {
    afterEach(() => {
      symbolSearch.state = { hits: [], loading: false };
      setStorageUser(null);
      localStorage.clear();
    });
    const tencent = { symbol: '0700.HK', name: 'Tencent', match: 'exact' };
    const typeCode = async (typed: string, hits: unknown[]) => {
      symbolSearch.state = { hits, loading: false };
      renderShell();
      shortcut();
      const input = await field();
      fireEvent.change(input, { target: { value: typed } });
      return input;
    };
    const opened = () => screen.getByRole('status', { name: 'Query' }).textContent;

    it.each(['$0700', '0700', '$00700'])('opens its listing for %s, by Enter and by a click alike', async (typed) => {
      const input = await typeCode(typed, [tencent]);
      const row = await screen.findByRole('option', { name: /0700\.HK/ });
      expect(row).toHaveAttribute('aria-selected', 'true');
      expect(screen.queryByRole('option', { name: /^0?0700(?!\.HK)/ })).toBeNull();
      fireEvent.keyDown(input, { key: 'Enter' });
      await waitFor(() => expect(opened()).toBe('?symbol=0700.HK'));

      cleanup();
      await typeCode(typed, [tencent]);
      fireEvent.click(await screen.findByRole('option', { name: /0700\.HK/ }));
      await waitFor(() => expect(opened()).toBe('?symbol=0700.HK'));
    });

    it('opens a symbol typed whole over another the search takes it for', async () => {
      setStorageUser('u1');
      recordRecentTicker('BTO');
      const input = await typeCode('$B.TO', [{ symbol: 'BTO', name: 'Bank fund', match: 'exact' }, { symbol: 'B.TO', name: 'Barrick', match: 'exact' }]);
      expect(await screen.findByRole('option', { name: /B\.TO/ })).toHaveAttribute('aria-selected', 'true');
      fireEvent.keyDown(input, { key: 'Enter' });
      await waitFor(() => expect(opened()).toBe('?symbol=B.TO'));
    });

    it('opens the code itself when the search knows no such listing', async () => {
      const input = await typeCode('$0999', []);
      await screen.findByRole('option', { name: /0999/ });
      fireEvent.keyDown(input, { key: 'Enter' });
      await waitFor(() => expect(opened()).toBe('?symbol=0999'));
    });

    it.each([
      ['a listing', '2024.HK', [{ symbol: '2024.HK', name: 'Some Co', match: 'exact' }]],
      ['a chart opened lately', '2024', []],
    ])('does not take a number that could be a year for the top hit, though it names %s', async (_, symbol, hits) => {
      setStorageUser('u1');
      recordRecentTicker(symbol);
      await typeCode('2024', hits);
      await screen.findByRole('option', { name: new RegExp(`^${symbol}`) });
      expect(screen.queryByRole('group', { name: 'Top hit' })).toBeNull();
    });
  });

  it('finds a workspace shared with the user', async () => {
    sharedWorkspaces.list = [{ workspace: { workspace_id: 'sw1', name: 'Macro desk', status: 'running' } }];
    try {
      renderShell();
      shortcut();
      const input = await field();
      fireEvent.change(input, { target: { value: '@macro' } });
      expect(await screen.findByRole('option', { name: /Macro desk.*Shared workspace/ })).toBeInTheDocument();
    } finally {
      sharedWorkspaces.list = [];
    }
  });

  it('opens in the tickers scope when asked to start there, and Backspace widens it to everything', async () => {
    renderShell();
    fireEvent.click(screen.getByRole('button', { name: 'Search stocks' }));
    const input = await field();
    await waitFor(() => expect(input).toHaveFocus());
    expect(input).toHaveValue('');
    expect(input).toHaveAccessibleName('Search in Tickers');

    fireEvent.change(input, { target: { value: 'nv' } });
    expect(input).toHaveAccessibleName('Search in Tickers');
    fireEvent.change(input, { target: { value: '' } });
    fireEvent.keyDown(input, { key: 'Backspace' });
    expect(input).toHaveAccessibleName(/Search threads/);

    // The next open by the shortcut starts from everything again.
    fireEvent.keyDown(input, { key: 'Escape' });
    await waitFor(() => expect(screen.queryByRole('combobox')).not.toBeInTheDocument());
    shortcut();
    expect(await field()).toHaveAccessibleName(/Search threads/);
  });

  it('starts in the tickers scope on a cold open, keeping keys typed before the field had focus', async () => {
    renderShell();
    fireEvent.click(screen.getByRole('button', { name: 'Search stocks' }));
    // Focus is on the button, outside the palette, while its code loads.
    press('n');
    press('v');
    const input = await field();
    await waitFor(() => expect(input).toHaveFocus());
    expect(input).toHaveAccessibleName('Search in Tickers');
    expect(input).toHaveValue('nv');
  });

  it('takes a leading / as the files chip, says what to type, and Backspace in the empty field takes it off', async () => {
    renderShell();
    shortcut();
    const input = await field();
    // Said under the empty field as text: no row Enter could land on.
    const prefixes = document.querySelector('.command-palette-prefixes');
    expect(prefixes).toHaveTextContent('/files');
    expect(prefixes?.closest('[role="listbox"]')).toBeNull();

    fireEvent.change(input, { target: { value: '/' } });
    expect(input).toHaveValue('');
    expect(input).toHaveAccessibleName('Search in Files');
    expect(screen.getByText("Type part of a file's name or path.")).toBeInTheDocument();
    expect(screen.queryByRole('option')).not.toBeInTheDocument();
    expect(document.querySelector('.command-palette-prefixes')).toBeNull();

    fireEvent.keyDown(input, { key: 'Backspace' });
    expect(input).toHaveAccessibleName(/Search threads/);
    expect(input).toHaveValue('');
  });

  it('narrows a workspace to its files with /, and Backspace returns to the workspace', async () => {
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'semis' } });
    await selected(/Semis/);
    fireEvent.keyDown(input, { key: 'Tab' });
    expect(input).toHaveAccessibleName('Search in Semis');

    fireEvent.change(input, { target: { value: '/' } });
    expect(input).toHaveAccessibleName('Search Files in Semis');
    fireEvent.keyDown(input, { key: 'Backspace' });
    expect(input).toHaveAccessibleName('Search in Semis');
    await selected(/NVDA margins/);
  });
});

describe('drill-ins', () => {
  const thread = (id: string, title: string) => ({ thread_id: id, title, workspace_id: 'ws1', updated_at: '2026-11-08T00:00:00Z' });
  beforeEach(() => {
    vi.mocked(getRecentThreads).mockResolvedValue({ threads: [thread('r1', 'Rates outlook')] } as never);
    vi.mocked(searchConversations).mockImplementation(async ({ q }) => ({
      threads: q ? [{ ...thread('s1', 'NVDA margins'), workspace_name: 'Semis', automation_name: null, is_pinned: false, has_title: true, match: [] }] : [],
      turns: [],
      files: [],
      next_cursor: { threads: 'next', turns: null, files: null },
      failed: [],
    }));
  });
  afterEach(() => {
    vi.mocked(getRecentThreads).mockResolvedValue({ threads: [] } as never);
    vi.mocked(searchConversations).mockResolvedValue({ threads: [], turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [] });
  });

  it('opens Show all as the threads view, and Escape brings the results back as they were', async () => {
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'nvda' } });
    fireEvent.click(await screen.findByRole('option', { name: /Show all threads/ }));

    expect(screen.getByRole('listbox')).toHaveAccessibleName('Threads');
    expect(input).toHaveValue('nvda');
    await screen.findByRole('option', { name: /NVDA margins/ });

    fireEvent.keyDown(input, { key: 'Escape' });
    expect(screen.getByRole('combobox')).toBeInTheDocument();
    expect(input).toHaveValue('nvda');
    await waitFor(() => expect(screen.getByRole('option', { name: /Show all threads/ })).toHaveAttribute('aria-selected', 'true'));
  });

  it('lists the newest threads once its field is cleared, as # does', async () => {
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'nvda' } });
    fireEvent.click(await screen.findByRole('option', { name: /Show all threads/ }));
    fireEvent.change(input, { target: { value: '' } });
    await screen.findByRole('option', { name: /Rates outlook/ });
    expect(screen.queryByText('No matches')).not.toBeInTheDocument();

    fireEvent.keyDown(input, { key: 'Escape' });
    fireEvent.change(input, { target: { value: '#' } });
    expect(input).toHaveAccessibleName('Search in Threads');
    await screen.findByRole('option', { name: /Rates outlook/ });
  });
});

describe('Enter while the server answers', () => {
  const EMPTY_ANSWER = { threads: [], turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [] };
  const found = {
    ...EMPTY_ANSWER,
    threads: [{ thread_id: 's1', title: 'Zebra stripes', workspace_id: 'ws1', workspace_name: 'Semis', automation_name: null, updated_at: '2026-11-08T00:00:00Z', is_pinned: false, has_title: true, match: [] }],
  };
  /** The server's answer, held until the test lets it go. */
  function holdAnswer() {
    let answer: (value: typeof found) => void = () => {};
    let refuse: (error: unknown) => void = () => {};
    vi.mocked(searchConversations).mockImplementation(
      () =>
        new Promise((resolve, reject) => {
          answer = resolve;
          refuse = reject;
        }),
    );
    return { answer: (value: typeof found) => act(async () => answer(value)), refuse: (error: unknown) => act(async () => refuse(error)) };
  }
  const asked = () => waitFor(() => expect(searchConversations).toHaveBeenCalled());
  afterEach(() => {
    vi.mocked(searchConversations).mockResolvedValue(EMPTY_ANSWER);
  });

  it('waits for the server when only Ask matched, then opens the first row it found', async () => {
    const server = holdAnswer();
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'zebra' } });
    await screen.findByRole('option', { name: /zebra/i });
    fireEvent.keyDown(input, { key: 'Enter' });
    await asked();
    expect(path()).toBe('/');

    await server.answer(found);
    await waitFor(() => expect(path()).toBe('/chat/t/s1'));
  });

  it('runs nothing once the selection moves while Enter waits', async () => {
    const server = holdAnswer();
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'zebra' } });
    await screen.findByRole('option', { name: /zebra/i });
    fireEvent.keyDown(input, { key: 'Enter' });
    fireEvent.keyDown(input, { key: 'ArrowDown' });
    await asked();

    await server.answer(found);
    await screen.findByRole('option', { name: /Zebra stripes/ });
    await act(async () => {});
    expect(path()).toBe('/');
    expect(screen.getByRole('combobox')).toBeInTheDocument();
  });

  it('waits on a stalled server for two seconds at most, then asks', async () => {
    holdAnswer();
    renderShell();
    shortcut();
    const input = await field();
    // Ask is offered once where new work goes is known.
    fireEvent.change(input, { target: { value: 'zebra' } });
    await screen.findByRole('option', { name: /zebra/i });
    vi.useFakeTimers();
    fireEvent.change(input, { target: { value: 'zebras' } });
    await act(async () => { await vi.advanceTimersByTimeAsync(300); });
    expect(searchConversations).toHaveBeenLastCalledWith(expect.objectContaining({ q: 'zebras' }), expect.anything());
    fireEvent.keyDown(input, { key: 'Enter' });

    await act(async () => { await vi.advanceTimersByTimeAsync(1800); });
    expect(path()).toBe('/');
    await act(async () => { await vi.advanceTimersByTimeAsync(300); });
    expect(path()).toBe('/chat/t/__default__');
  });

  it('says a refused search, and Enter no longer waits on it', async () => {
    const server = holdAnswer();
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'zebra' } });
    await asked();
    await server.refuse(Object.assign(new Error('Request failed with status code 429'), { response: { status: 429, data: {} } }));

    await screen.findByText('Too many searches at once. Try again in a moment.');
    fireEvent.keyDown(input, { key: 'Enter' });
    await waitFor(() => expect(path()).toBe('/chat/t/__default__'));
  });

  it('says which kind the server ran out of time on, and shows the others', async () => {
    vi.mocked(searchConversations).mockResolvedValue({ ...found, failed: ['files'] });
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'zebra' } });
    await screen.findByRole('option', { name: /Zebra stripes/ });
    expect(screen.getByText("Couldn't search your files right now.")).toBeInTheDocument();
  });
});

describe('dates and spelling', () => {
  const thread = (id: string, title: string, at: string) => ({ thread_id: id, title, workspace_id: 'ws1', updated_at: at });
  const turn = { thread_id: 't9', thread_title: 'Chips', workspace_id: 'ws1', workspace_name: 'Semis', turn_index: 2, side: 'agent' as const, snippet: 'the margin held', matches: [], turn_at: '2026-11-08T00:00:00Z', is_pinned: false, has_title: true };
  const answer = { threads: [], turns: [turn], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [] };
  afterEach(() => {
    vi.mocked(getRecentThreads).mockResolvedValue({ threads: [] } as never);
    vi.mocked(searchConversations).mockResolvedValue({ ...answer, turns: [] });
  });

  it('searches the words within the dates typed with them, and only what has a date', async () => {
    vi.mocked(getRecentThreads).mockResolvedValue({
      threads: [thread('r1', 'Semis margin now', '2026-11-20T12:00:00Z'), thread('r2', 'Semis margin then', '2026-10-01T12:00:00Z')],
    } as never);
    vi.mocked(searchConversations).mockResolvedValue(answer);
    renderShell();
    shortcut();
    fireEvent.change(await field(), { target: { value: 'margin after:2026-11 before:2026-12' } });

    expect(await screen.findByRole('option', { name: /the margin held/ })).toBeInTheDocument();
    expect(vi.mocked(searchConversations).mock.lastCall![0]).toMatchObject({
      q: 'margin',
      since: new Date(2026, 10, 1).toISOString(),
      until: new Date(2026, 11, 1).toISOString(),
    });
    expect(screen.getByRole('option', { name: /margin now/ })).toBeInTheDocument();
    expect(screen.queryByRole('option', { name: /margin then/ })).toBeNull();
    // The last day in, not the first one out.
    expect(screen.getByText(/Nov 1, 2026 to Nov 30, 2026/)).toBeInTheDocument();
  });

  it('offers find in a thread, and not in a group chat, which has no find bar', async () => {
    const offered = async (route: string) => {
      const view = renderShell(route);
      shortcut();
      fireEvent.change(await field(), { target: { value: 'theme' } });
      // The theme's row says the actions are in; the thread's kind is read by then.
      await screen.findByRole('option', { name: /dark theme/ });
      await waitFor(() => expect(getThread).toHaveBeenCalled());
      await act(async () => {});
      fireEvent.change(await field(), { target: { value: 'find in this' } });
      const row = screen.queryByRole('option', { name: /Find in this thread/ });
      view.unmount();
      return !!row;
    };
    expect(await offered('/chat/t/t1')).toBe(true);
    vi.mocked(getThread).mockClear();
    expect(await offered('/chat/t/g1')).toBe(false);
  });

  it('says which word it searched when the one typed finds nothing', async () => {
    vi.mocked(searchConversations).mockResolvedValue({ ...answer, corrected: 'margin' });
    renderShell();
    shortcut();
    fireEvent.change(await field(), { target: { value: 'margni' } });
    expect(await screen.findByText('No matches for “margni”. Showing results for “margin”.')).toBeInTheDocument();
    expect(screen.getByRole('option', { name: /the margin held/ })).toBeInTheDocument();
  });
});
