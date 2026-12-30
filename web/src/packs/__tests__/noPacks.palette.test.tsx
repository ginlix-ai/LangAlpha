import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { queryOptions } from '@tanstack/react-query';
import { renderWithProviders } from '@/test/utils';
import { clientOs } from '@/lib/clientOs';
import { recordRecentTicker } from '@/lib/recentTickers';
import { userLocalStorage } from '@/lib/userStorage';

/**
 * A build that carries no pack: the palette has base's five kinds, `$` is an
 * ordinary character, a ticker kept from a build that had them is not
 * listed, and asking to open at a kind this build lacks opens everything.
 */

vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
vi.mock('virtual:packs/paletteKinds', () => ({ default: [] }));
vi.mock('virtual:packs/palette', () => ({ default: [] }));
vi.mock('virtual:packs/settingsMeta', () => ({ default: [] }));

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getRecentThreads: vi.fn(async () => ({
    threads: [{ thread_id: 't1', title: 'Rates outlook', workspace_id: 'ws1', updated_at: '2026-11-08T00:00:00Z' }],
  })),
  getWorkspaceThreads: vi.fn(async () => ({ threads: [] })),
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
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('@/hooks/useAppearance', () => ({ useAppearance: () => ({ pickTheme: vi.fn() }) }));
vi.mock('@/components/nav/useNavItems', () => ({ useNavItems: () => [] }));
vi.mock('@/pages/Settings/panels/usePreferenceWrite', () => ({ useSaveFailureToast: () => vi.fn() }));
vi.mock('@/components/CreateWorkspaceHost', () => ({ useOpenCreateWorkspace: () => () => {} }));

import { CommandPaletteProvider, useCommandPalette } from '@/components/CommandPalette/CommandPaletteProvider';
import { KINDS } from '@/components/CommandPalette/prefixes';
import { ROOT, typeInto } from '@/components/CommandPalette/scope';

/** A surface that asks for the tickers kind, as finance's pages do. */
function OpensTickers() {
  const palette = useCommandPalette();
  return (
    <button type="button" onClick={() => palette?.open({ kind: 'tickers' })}>
      Search stocks
    </button>
  );
}

function renderShell() {
  return renderWithProviders(
    <CommandPaletteProvider>
      <OpensTickers />
    </CommandPaletteProvider>,
  );
}
const shortcut = () =>
  fireEvent.keyDown(document.activeElement ?? window, { key: 'k', ...(clientOs() === 'windows' ? { ctrlKey: true } : { metaKey: true }) });
const field = () => screen.findByRole('combobox');
const groups = () => screen.getAllByRole('group').map((group) => group.getAttribute('aria-label'));

beforeAll(async () => {
  await import('@/components/CommandPalette/CommandPalette');
}, 30_000);

afterEach(() => {
  vi.useRealTimers();
  userLocalStorage.removeItem('palette:recent-tickers');
});

describe('the command palette with no pack', () => {
  it('has base’s five kinds, in today’s order, and lists their prefixes and the dates alone', async () => {
    expect(KINDS).toEqual(['files', 'threads', 'turns', 'workspaces', 'actions']);
    // The hint's dates are today and a week before it, here across a month's end.
    vi.useFakeTimers({ toFake: ['Date'], now: new Date(2026, 2, 3, 12) });
    renderShell();
    shortcut();
    await field();
    const hint = await screen.findByText('Type one of these first to search one kind:');
    expect(hint.parentElement!.textContent).toBe(
      'Type one of these first to search one kind:/files#threads"conversations@workspaces>actionsafter:2026-02-24before:2026-03-03datesafter:7dlast 7 days',
    );
  });

  it('reads a leading $ as text, and finds no ticker for it', async () => {
    expect(typeInto(ROOT, '$AAPL')).toEqual({ enter: null, text: '$AAPL' });
    renderShell();
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: '$AAPL' } });
    expect(input).toHaveValue('$AAPL');
    expect(input).toHaveAccessibleName(/Search threads/);
    await waitFor(() => expect(groups()).toContain('Ask'));
    expect(groups()).not.toContain('Tickers');
    expect(screen.queryByText('AAPL', { selector: '.command-palette-symbol' })).toBeNull();
  });

  it('lists no ticker kept from a build that had them among the recent', async () => {
    recordRecentTicker('MSFT', Date.now());
    renderShell();
    shortcut();
    await field();
    const recent = await screen.findByRole('group', { name: 'Recent' });
    await within(recent).findByText('Rates outlook');
    expect(within(recent).getAllByRole('option')).toHaveLength(1);
    expect(screen.queryByText('MSFT')).toBeNull();
  });

  it('opens everything when asked for a kind this build lacks', async () => {
    renderShell();
    fireEvent.click(screen.getByRole('button', { name: 'Search stocks' }));
    const input = await field();
    expect(input).toHaveValue('');
    expect(input).toHaveAccessibleName(/Search threads/);
  });
});
