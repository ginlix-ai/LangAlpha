import { beforeAll, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { queryOptions } from '@tanstack/react-query';
import { renderWithProviders } from '@/test/utils';
import { clientOs } from '@/lib/clientOs';

/**
 * A pack that adds a kind of result to the command palette through its slots
 * alone: base lists its prefix, gives it a chip and a group, draws its rows
 * with its mark and reading, and opens the view of one of its terms with the
 * kind's own preview, with no edit to base.
 */

const probe = vi.hoisted(() => ({ asked: [] as { query: string; view: string | null }[] }));

vi.mock('virtual:packs/paletteKinds', () => ({
  default: [{ pack: 'probe', part: { kinds: [{ kind: 'gauges', prefix: '%', place: { after: 'turns' } }] } }],
}));
vi.mock('virtual:packs/palette', async () => {
  const { createElement: h } = await import('react');
  const { Gauge } = await import('lucide-react');
  type Verbs = import('@/components/CommandPalette/rows').Verbs;
  const row = (name: string, v: Verbs, inView = false) => ({
    id: `gauge:${name}`,
    icon: Gauge,
    lead: name.toUpperCase(),
    of: { kind: 'gauges', key: name },
    title: '',
    preview: { kind: 'pack' as const, of: 'gauges', key: name },
    actions: [
      { id: 'open', label: `Open ${name}`, icon: Gauge, effect: 'run' as const, run: () => v.go(`/gauges/${name}`) },
      ...(inView ? [] : [{ id: 'about', label: `Threads on ${name}`, icon: Gauge, effect: 'open' as const, view: { term: name, of: 'gauges', via: 'drill' as const } }]),
    ],
  });
  return {
    default: [{
      pack: 'probe',
      part: {
        kinds: {
          gauges: {
            words: () => ({ kind: 'Gauges', prefix: 'gauges', placeholder: 'Find a gauge', group: 'Gauges', hint: 'Name a gauge.' }),
            useFind: ({ query, view, verbs }: { query: string; view: 'all' | 'alone' | null; verbs: Verbs }) => {
              probe.asked.push({ query, view });
              const hits = view && query.trim() === 'boiler' ? [{ item: row('boiler', verbs), rank: -1 }] : [];
              return { hits, recent: [{ item: row('kiln', verbs), at: 1 }], loading: false, waits: false };
            },
            Mark: ({ item, className }: { item: { of?: { key: string } }; className: string }) =>
              h('i', { className, 'data-gauge-mark': item.of?.key }),
            useReadings: () => (item: { of?: { key: string } }) => ({
              title: `${item.of?.key} gauge`,
              trailing: h('span', { className: 'command-palette-trailing', 'data-reading': '' }, '42 psi'),
            }),
            Preview: ({ target }: { target: { key: string } }) => h('p', { 'data-gauge-preview': target.key }, `${target.key} reads 42 psi`),
            about: {
              row: (name: string, v: Verbs) => row(name, v, true),
              words: (name: string) => ({ head: 'Gauge', threads: `Threads on ${name}`, placeholder: `Narrow threads on ${name}` }),
            },
          },
        },
      },
    }],
  };
});

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getRecentThreads: vi.fn(async () => ({ threads: [] })),
  getWorkspaceThreads: vi.fn(async () => ({ threads: [] })),
}));
vi.mock('@/api/search', () => ({
  searchConversations: vi.fn(async () => ({ threads: [], turns: [], files: [], next_cursor: { threads: null, turns: null, files: null }, failed: [] })),
  getSearchPreview: vi.fn(async () => {
    throw new Error('no preview here');
  }),
}));
vi.mock('@/hooks/useAllWorkspaces', () => ({ useAllWorkspaces: () => ({ data: { workspaces: [] } }) }));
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

function OpensGauges() {
  const palette = useCommandPalette();
  return (
    <button type="button" onClick={() => palette?.open({ kind: 'gauges' })}>
      Find a gauge
    </button>
  );
}

const shortcut = () =>
  fireEvent.keyDown(document.activeElement ?? window, { key: 'k', ...(clientOs() === 'windows' ? { ctrlKey: true } : { metaKey: true }) });
const field = () => screen.findByRole('combobox');

beforeAll(async () => {
  await import('@/components/CommandPalette/CommandPalette');
}, 30_000);

describe('a kind a pack adds to the command palette', () => {
  it('takes its place among the prefixes, which name it', async () => {
    expect(KINDS).toEqual(['files', 'threads', 'turns', 'gauges', 'workspaces', 'actions']);
    renderWithProviders(<CommandPaletteProvider><OpensGauges /></CommandPaletteProvider>);
    shortcut();
    await field();
    const hint = await screen.findByText('Type one of these first to search one kind:');
    expect(hint.parentElement!.textContent).toContain('"conversations%gauges@workspaces');
  });

  it('gets a chip from its prefix, its recent rows and its group with its mark and reading', async () => {
    renderWithProviders(<CommandPaletteProvider><OpensGauges /></CommandPaletteProvider>);
    fireEvent.click(screen.getByRole('button', { name: 'Find a gauge' }));
    const input = await field();
    expect(input).toHaveAccessibleName('Search in Gauges');
    expect(input).toHaveAttribute('placeholder', 'Find a gauge');
    const recent = await screen.findByRole('group', { name: 'Recent' });
    expect(within(recent).getByRole('option')).toHaveTextContent('KILNkiln gauge42 psi');

    fireEvent.change(input, { target: { value: 'boiler' } });
    const found = await screen.findByRole('group', { name: 'Gauges' });
    const row = within(found).getByRole('option');
    expect(row).toHaveTextContent('BOILERboiler gauge42 psi');
    expect(row.querySelector('[data-gauge-mark="boiler"]')).not.toBeNull();
    expect(probe.asked).toContainEqual({ query: 'boiler', view: 'alone' });
  });

  it('leads the view of everything with the match its words name, and opens its term’s view with its preview', async () => {
    renderWithProviders(<CommandPaletteProvider><OpensGauges /></CommandPaletteProvider>);
    shortcut();
    const input = await field();
    fireEvent.change(input, { target: { value: 'boiler' } });
    const top = await screen.findByRole('group', { name: 'Top hit' });
    expect(within(top).getByRole('option')).toHaveTextContent('BOILERboiler gauge');
    expect(probe.asked).toContainEqual({ query: 'boiler', view: 'all' });

    fireEvent.keyDown(input, { key: 'ArrowRight' });
    fireEvent.click(screen.getByRole('option', { name: /Threads on boiler/ }));
    await waitFor(() => expect(input).toHaveAttribute('placeholder', 'Narrow threads on boiler'));
    expect(within(screen.getByRole('group', { name: 'Gauge' })).getByRole('option')).toHaveTextContent('BOILERboiler gauge');
    expect(document.querySelector('[data-gauge-preview="boiler"]')).toHaveTextContent('boiler reads 42 psi');
  });
});
