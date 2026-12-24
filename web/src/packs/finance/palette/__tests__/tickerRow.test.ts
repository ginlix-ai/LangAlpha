// @vitest-environment node
import { describe, expect, it, vi } from 'vitest';
import type { Verbs } from '@/components/CommandPalette/rows';
import type { PaletteAction } from '@/components/CommandPalette/types';
import { tickerRow } from '../tickerRow';

const verbs = (extra: Partial<Verbs> = {}): Verbs => ({
  t: (key, options) => (options ? `${key}:${JSON.stringify(options)}` : key),
  workspaceName: (id, given = '') => given || `ws ${id}`,
  isHome: () => false,
  when: (iso) => (iso ? `at ${iso}` : ''),
  newWork: { workspaceId: 'ws', pending: false, canStartThread: true, where: 'Analyst in Semis' },
  openThread: vi.fn(),
  openFound: vi.fn(),
  newThread: vi.fn(),
  openFile: vi.fn(),
  openPlace: vi.fn(),
  saveShared: vi.fn(),
  go: vi.fn(),
  copy: vi.fn(),
  openInNewTab: vi.fn(),
  renameThread: vi.fn(),
  pinThread: vi.fn(),
  archiveThread: vi.fn(),
  unarchiveThread: vi.fn(),
  ...extra,
});
const ids = (actions: PaletteAction[]) => actions.map((action) => action.id);

describe('tickerRow', () => {
  it('opens the ticker’s own view as a view, not a run, and offers it nowhere in that view', () => {
    const row = tickerRow('NVDA', 'NVIDIA', 'NASDAQ', verbs());
    expect(ids(row.actions)).toEqual(['chart', 'new-tab', 'new-thread', 'mentioning', 'copy-symbol']);
    expect(row.actions[3]).toMatchObject({ effect: 'open', view: { term: 'NVDA', of: 'tickers', via: 'drill' } });
    expect(ids(tickerRow('NVDA', '', undefined, verbs(), { inView: true }).actions)).toEqual(['chart', 'new-tab', 'new-thread', 'copy-symbol']);
  });

  it('starts no thread where none can be started', () => {
    const v = verbs({ newWork: { workspaceId: undefined, pending: false, canStartThread: false, where: undefined } });
    expect(ids(tickerRow('NVDA', '', undefined, v).actions)).toEqual(['chart', 'new-tab', 'mentioning', 'copy-symbol']);
  });

  it('waits to start a thread only while where it goes is being read', () => {
    const thread = (pending: boolean) => tickerRow('NVDA', '', undefined, verbs({ newWork: { workspaceId: 'ws', pending, canStartThread: true, where: '' } })).actions.find((a) => a.id === 'new-thread');
    expect(thread(true)).toMatchObject({ pending: true });
    expect(thread(false)).not.toHaveProperty('pending');
  });

  it('opens its chart, here or in a new tab, at the market page', () => {
    const v = verbs();
    const [chart, newTab] = tickerRow('NVDA', '', undefined, v).actions;
    if (chart.effect === 'run') chart.run();
    if (newTab.effect === 'run') newTab.run();
    expect(v.go).toHaveBeenCalledWith('/market?symbol=NVDA');
    expect(v.openInNewTab).toHaveBeenCalledWith('/market?symbol=NVDA');
  });
});
