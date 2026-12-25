import { describe, it, expect, beforeEach, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { userLocalStorage } from '@/lib/userStorage';
import { useFileTabs, threadTabsStorageKey, type FileTab } from '@/pages/ChatAgent/components/filePanel/useFileTabs';
import i18n from '@/i18n';
import { chartTabKind, chartTicker, lastChartStorageKey, lastChartSymbol, type ChartAsk, type ChartSpec } from '../chartTabKind';

// A pack in this build serves the `backtest` source; nothing serves any other.
vi.mock('@/lib/tabSources', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/tabSources')>()),
  tabSource: (kind: string, name: string) => (kind === 'chart' && name === 'backtest' ? { kind, name, load: () => Promise.reject(new Error('unused')) } : undefined),
}));

type Tabs = { current: ReturnType<typeof useFileTabs> };

/** A tab as it reads with its chart spelled out, the way the strip stores it. */
function shown(tab: FileTab): Record<string, unknown> {
  if (tab.kind !== 'pack') return { ...tab };
  return { id: tab.id, kind: tab.packKind, ...tab.spec };
}

const open = (result: Tabs, ask: ChartAsk) => act(() => result.current.openTab('chart', ask));

/** Switches the tab's ticker as its header does: a ticker or nothing. */
function retarget(result: Tabs, id: string, symbol: string): void {
  const tab = result.current.tabs.find((t) => t.id === id);
  const ticker = chartTicker(symbol);
  if (tab?.kind !== 'pack' || !ticker) return;
  act(() => result.current.retargetTab(id, 'chart', { ...(tab.spec as ChartSpec), symbol: ticker }));
}

const charts = (result: Tabs) => result.current.tabs.filter((t) => t.kind === 'pack' && t.packKind === 'chart');
const front = (result: Tabs) => shown(result.current.activeTab);
const storedTabs = (key: string) => JSON.parse(userLocalStorage.getItem(key)!).tabs;

beforeEach(() => localStorage.clear());

describe('chart tabs', () => {
  it('opens one tab per symbol and comes back to it', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'GOOGL', timeframe: '1day' });
    act(() => result.current.openFile('notes.md', { pin: true }));
    open(result, { symbol: 'googl' });

    expect(charts(result)).toHaveLength(1);
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'GOOGL', timeframe: '1day' });
  });

  it('opens on the daily interval when none is named', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'GOOGL' });
    expect(front(result)).toMatchObject({ kind: 'chart', timeframe: '1day' });
  });

  it('moves the chart to a named interval and keeps the last one otherwise', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'GOOGL', timeframe: '1day' });
    open(result, { symbol: 'GOOGL', timeframe: '1hour' });
    expect(front(result)).toMatchObject({ timeframe: '1hour' });

    open(result, { symbol: 'GOOGL' });
    expect(front(result)).toMatchObject({ timeframe: '1hour' });
  });

  it('persists the symbol and interval, and restores the tab from them', () => {
    const first = renderHook(() => useFileTabs('ws', 't1'));
    open(first.result, { symbol: 'NVDA', timeframe: '4hour' });
    expect(storedTabs(threadTabsStorageKey('ws', 't1'))).toEqual([{ kind: 'chart', symbol: 'NVDA', timeframe: '4hour' }]);
    first.unmount();

    const { result } = renderHook(() => useFileTabs('ws', 't1'));
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'NVDA', timeframe: '4hour' });
  });

  it('restores a chart tab whose stored interval this build no longer has on the daily view', () => {
    userLocalStorage.setItem(
      threadTabsStorageKey('ws', 't1'),
      JSON.stringify({ tabs: [{ kind: 'chart', symbol: 'NVDA', timeframe: '7min' }], active: 0 }),
    );
    const { result } = renderHook(() => useFileTabs('ws', 't1'));
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'NVDA', timeframe: '1day' });
  });

  it('drops a stored chart tab with no symbol', () => {
    userLocalStorage.setItem(threadTabsStorageKey('ws', 't1'), JSON.stringify({ tabs: [{ kind: 'chart' }], active: 0 }));
    const { result } = renderHook(() => useFileTabs('ws', 't1'));
    expect(result.current.tabs.map((t) => t.kind)).toEqual(['empty']);
  });

  it('drops a stored chart whose symbol is not a ticker and uppercases one that is', () => {
    userLocalStorage.setItem(threadTabsStorageKey('ws', 't1'), JSON.stringify({
      tabs: [
        { kind: 'chart', symbol: '   ' },
        { kind: 'chart', symbol: 'amd' },
        { kind: 'file', path: 'a.md', preview: false },
      ],
      active: 1,
    }));
    const { result } = renderHook(() => useFileTabs('ws', 't1'));
    expect(result.current.tabs.map((t) => shown(t).kind)).toEqual(['chart', 'file']);
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'AMD' });
  });

  it('still reads a chart stored before tabs carried a kind, with no interval yet', () => {
    userLocalStorage.setItem(threadTabsStorageKey('ws', 't1'), JSON.stringify({
      tabs: [{ path: 'a.md', preview: true }, { path: null, kind: 'chart', preview: false, symbol: 'NVDA' }],
      active: 1,
    }));
    const { result } = renderHook(() => useFileTabs('ws', 't1'));
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'NVDA', timeframe: '1day' });
  });

  it('keeps what the reader changed on the tab, which is how the toolbar interval is remembered', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'GOOGL' });
    const id = result.current.activeId;
    act(() => result.current.updateTab(id, { symbol: 'GOOGL', timeframe: '1hour' }));

    expect(front(result)).toMatchObject({ id, symbol: 'GOOGL', timeframe: '1hour' });
    expect(result.current.tabs).toHaveLength(1);
  });
});

describe('chart retarget', () => {
  it('points a chart tab at another symbol in place, keeping its interval', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'GOOGL', timeframe: '1hour' });
    const id = result.current.activeId;
    retarget(result, id, 'msft');

    expect(result.current.tabs).toHaveLength(1);
    expect(front(result)).toMatchObject({ id, symbol: 'MSFT', timeframe: '1hour' });
  });

  it('folds into the tab that already shows the symbol, on the interval being looked at', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'GOOGL', timeframe: '1day' });
    const googl = result.current.activeId;
    act(() => result.current.newTab());
    open(result, { symbol: 'NVDA', timeframe: '1hour' });
    retarget(result, result.current.activeId, 'GOOGL');

    expect(charts(result)).toHaveLength(1);
    expect(result.current.activeId).toBe(googl);
    expect(front(result)).toMatchObject({ symbol: 'GOOGL', timeframe: '1hour' });
  });

  it('keeps the drawings of the tab being switched when it folds into another', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    const wsA = '11111111-1111-4111-8111-111111111111';
    const wsB = '22222222-2222-4222-8222-222222222222';
    open(result, { symbol: 'NVDA', workspaceId: wsB });
    act(() => result.current.newTab());
    open(result, { symbol: 'AAPL', workspaceId: wsA });
    retarget(result, result.current.activeId, 'NVDA');
    expect(front(result)).toMatchObject({ symbol: 'NVDA', workspaceId: wsA });

    // A tab on the panel's own workspace folds in without the other's.
    act(() => result.current.newTab());
    open(result, { symbol: 'MSFT' });
    retarget(result, result.current.activeId, 'NVDA');
    expect(front(result)).toMatchObject({ symbol: 'NVDA' });
    expect(front(result)).not.toHaveProperty('workspaceId');
  });

  it('takes the instrument forms the providers serve besides equities', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'eurusd=x' });
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'EURUSD=X' });
    retarget(result, result.current.activeId, 'X:BTCUSD');
    expect(front(result)).toMatchObject({ symbol: 'X:BTCUSD' });
  });

  it('ignores a blank ticker', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'GOOGL' });
    retarget(result, result.current.activeId, '   ');
    expect(front(result)).toMatchObject({ symbol: 'GOOGL' });
  });

  it('remembers the last symbol for the next chart opened blind', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    expect(lastChartSymbol('ws')).toBe('SPY');
    open(result, { symbol: 'AMD' });
    expect(lastChartSymbol('ws')).toBe('AMD');
    expect(lastChartSymbol('other')).toBe('SPY');
  });

  it('falls back to the default when the stored symbol is not a ticker', () => {
    userLocalStorage.setItem(lastChartStorageKey('ws'), '   ');
    expect(lastChartSymbol('ws')).toBe('SPY');
    userLocalStorage.setItem(lastChartStorageKey('ws'), 'not a ticker at all');
    expect(lastChartSymbol('ws')).toBe('SPY');
    userLocalStorage.setItem(lastChartStorageKey('ws'), 'amd');
    expect(lastChartSymbol('ws')).toBe('AMD');
  });
});

describe('chart history', () => {
  const step = (result: Tabs, dir: 'back' | 'forward') =>
    act(() => result.current.stepHistory(result.current.activeId, dir));
  /** Steps back until there is nowhere left, naming what each press showed. */
  const backWalk = (result: Tabs) => {
    const seen: string[] = [];
    while (result.current.historyTarget(result.current.activeId, 'back') !== null) {
      step(result, 'back');
      const tab = shown(result.current.activeTab);
      seen.push(tab.kind === 'chart' ? String(tab.symbol) : String(tab.kind));
    }
    return seen;
  };

  it('counts a chart moved to another ticker as a step', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'SPY' });
    retarget(result, result.current.activeId, 'AAPL');

    step(result, 'back');
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'SPY' });
  });

  it('remembers the ticker a step lands on for the next chart opened blind', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'AMD' });
    retarget(result, result.current.activeId, 'NVDA');
    step(result, 'back');
    expect(lastChartSymbol('ws')).toBe('AMD');
  });

  // The reader moved the tab, so where it had been is still theirs to go back to.
  it('carries a chart tab\'s history into the tab it folds into', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'MSFT' });
    act(() => result.current.newTab());
    open(result, { symbol: 'SPY' });
    retarget(result, result.current.activeId, 'AAPL');
    retarget(result, result.current.activeId, 'MSFT');

    expect(charts(result)).toHaveLength(1);
    // Both tabs began on an empty tab, so the two journeys meet on that step,
    // and it is taken once: every Back press changes what the tab shows.
    expect(backWalk(result)).toEqual(['AAPL', 'SPY', 'empty']);
  });

  it('keeps the history of the tab a chart folds into', () => {
    const { result } = renderHook(() => useFileTabs('ws'));
    open(result, { symbol: 'TSLA' });
    retarget(result, result.current.activeId, 'MSFT');
    act(() => result.current.newTab());
    open(result, { symbol: 'SPY' });
    retarget(result, result.current.activeId, 'MSFT');

    expect(backWalk(result)).toEqual(['SPY', 'empty', 'TSLA', 'empty']);
  });
});

describe('a stored strip read back and written again', () => {
  // One entry of every kind the strip keeps, as an earlier build wrote it.
  const STRIPS: Record<string, string> = {
    file: '{"tabs":[{"kind":"file","path":"a.md","preview":false}],"active":0}',
    memory: '{"tabs":[{"kind":"memory"}],"active":0}',
    browser: '{"tabs":[{"kind":"browser"}],"active":0}',
    preview: '{"tabs":[{"kind":"preview","port":8050,"title":"Dashboard","command":"npm run dev"}],"active":0}',
    chart: '{"tabs":[{"kind":"chart","symbol":"NVDA","timeframe":"4hour"}],"active":0}',
    chartWorkspace: '{"tabs":[{"kind":"chart","symbol":"NVDA","timeframe":"1day","workspaceId":"11111111-1111-4111-8111-111111111111"}],"active":0}',
  };

  it('keeps a saved chart active when a retired settings tab precedes it', () => {
    const key = threadTabsStorageKey('ws', 't1');
    userLocalStorage.setItem(key, JSON.stringify({
      tabs: [{ kind: 'settings' }, { kind: 'chart', symbol: 'NVDA', timeframe: '4hour' }],
      active: 1,
    }));
    const { result } = renderHook(() => useFileTabs('ws', 't1'));
    expect(result.current.tabs).toHaveLength(1);
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'NVDA', timeframe: '4hour' });
  });

  for (const [name, strip] of Object.entries(STRIPS)) {
    it(`writes ${name} back byte for byte`, () => {
      const key = threadTabsStorageKey('ws', 't1');
      userLocalStorage.setItem(key, strip);
      const { result } = renderHook(() => useFileTabs('ws', 't1'));
      const kept = result.current.activeId;
      act(() => result.current.newTab());
      act(() => result.current.activate(kept));
      act(() => result.current.closeTab(result.current.tabs.find((t) => t.kind === 'empty')!.id));

      expect(result.current.tabs).toHaveLength(1);
      expect(userLocalStorage.getItem(key)).toBe(strip);
    });
  }
});

it('keeps a personal layout through restore and ticker changes, but opens drawings on their interval', () => {
  const first = renderHook(() => useFileTabs('ws', 'layout-test'));
  open(first.result, { symbol: 'NVDA', layoutId: 'trend-vs-market' });
  first.unmount();
  const { result } = renderHook(() => useFileTabs('ws', 'layout-test'));
  expect(front(result)).toMatchObject({ layoutId: 'trend-vs-market' });
  retarget(result, result.current.activeTab.id, 'SMH');
  expect(front(result)).toMatchObject({ symbol: 'SMH', layoutId: 'trend-vs-market' });
  open(result, { symbol: 'SMH', timeframe: '1hour' });
  expect(front(result)).not.toHaveProperty('layoutId');
});

describe('chart tabs in replay', () => {
  const REPLAY = { source: 'backtest', ref: 'run-12' };

  it('opens on the replay\'s symbol, keeps the replay, and drops a layout', () => {
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    open(result, { symbol: 'SPY', layoutId: 'trend', replay: { ...REPLAY, symbol: 'msft' } });
    expect(front(result)).toMatchObject({ kind: 'chart', symbol: 'MSFT', replay: REPLAY });
    expect(front(result)).not.toHaveProperty('layoutId');
  });

  it('opens on the ask\'s symbol when the replay names none', () => {
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    open(result, { symbol: 'AAPL', replay: REPLAY });
    expect(front(result)).toMatchObject({ symbol: 'AAPL', replay: REPLAY });
  });

  it('persists the replay and restores the tab into it', () => {
    const first = renderHook(() => useFileTabs('ws', 'replay'));
    open(first.result, { symbol: 'AAPL', replay: REPLAY });
    expect(storedTabs(threadTabsStorageKey('ws', 'replay'))).toEqual([{ kind: 'chart', symbol: 'AAPL', timeframe: '1day', replay: REPLAY }]);
    first.unmount();
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    expect(front(result)).toMatchObject({ symbol: 'AAPL', replay: REPLAY });
  });

  it('remembers over a reload that the tab has taken the feed\'s interval, and takes it again when asked for the replay again', () => {
    const first = renderHook(() => useFileTabs('ws', 'replay'));
    open(first.result, { symbol: 'AAPL', replay: REPLAY });
    act(() => first.result.current.updateTab(first.result.current.activeId, { symbol: 'AAPL', timeframe: '1hour', replay: { ...REPLAY, opened: true } }));
    first.unmount();
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    expect(front(result)).toMatchObject({ timeframe: '1hour', replay: { ...REPLAY, opened: true } });
    open(result, { symbol: 'AAPL', replay: REPLAY });
    expect((front(result) as { replay: object }).replay).not.toHaveProperty('opened');
  });

  it('restores a stored replay it cannot read as the live chart', () => {
    userLocalStorage.setItem(
      threadTabsStorageKey('ws', 'replay'),
      JSON.stringify({ tabs: [{ kind: 'chart', symbol: 'AAPL', timeframe: '1day', replay: { source: '', ref: 7 } }], active: 0 }),
    );
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    expect(front(result)).toMatchObject({ symbol: 'AAPL' });
    expect(front(result)).not.toHaveProperty('replay');
  });

  it('restores a replay whose source this build does not carry as the live chart', () => {
    userLocalStorage.setItem(
      threadTabsStorageKey('ws', 'replay'),
      JSON.stringify({ tabs: [{ kind: 'chart', symbol: 'AAPL', timeframe: '1day', replay: { source: 'gone', ref: 'run-12' } }], active: 0 }),
    );
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    expect(front(result)).toMatchObject({ symbol: 'AAPL', timeframe: '1day' });
    expect(front(result)).not.toHaveProperty('replay');
  });

  it('stays in replay on a plain ask for its symbol and leaves it on one that names an interval', () => {
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    open(result, { symbol: 'AAPL', replay: REPLAY });
    open(result, { symbol: 'AAPL' });
    expect(front(result)).toMatchObject({ replay: REPLAY });
    open(result, { symbol: 'AAPL', timeframe: '1hour' });
    expect(front(result)).not.toHaveProperty('replay');
  });

  it('says on its hint that it is a replay', () => {
    const t = i18n.t.bind(i18n);
    expect(chartTabKind.label({ symbol: 'AAPL', timeframe: '5min', replay: REPLAY }, t).detail).toBe('Chart · 5min · Replay');
    expect(chartTabKind.label({ symbol: 'AAPL', timeframe: '5min' }, t).detail).toBe('Chart · 5min');
  });

  it('leaves the replay on an ask for a layout, which draws none', () => {
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    open(result, { symbol: 'AAPL', replay: REPLAY });
    open(result, { symbol: 'AAPL', layoutId: 'trend-vs-market' });
    expect(front(result)).toMatchObject({ symbol: 'AAPL', layoutId: 'trend-vs-market' });
    expect(front(result)).not.toHaveProperty('replay');
  });

  it('restores a tab stored with both a layout and a replay as the layout it showed', () => {
    userLocalStorage.setItem(
      threadTabsStorageKey('ws', 'replay'),
      JSON.stringify({ tabs: [{ kind: 'chart', symbol: 'AAPL', timeframe: '1day', layoutId: 'trend-vs-market', replay: REPLAY }], active: 0 }),
    );
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    expect(front(result)).toMatchObject({ symbol: 'AAPL', layoutId: 'trend-vs-market' });
    expect(front(result)).not.toHaveProperty('replay');
  });

  it('leaves the replay on a plain ask from another workspace, whose account of that ref is another', () => {
    // Workspaces A and B each have a run-12, with different feeds: a ref names an account within its workspace.
    const A = '11111111-1111-4111-8111-111111111111';
    const B = '22222222-2222-4222-8222-222222222222';
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    open(result, { symbol: 'AAPL', workspaceId: A, replay: REPLAY });
    open(result, { symbol: 'AAPL', workspaceId: A });
    expect(front(result)).toMatchObject({ workspaceId: A, replay: REPLAY });

    open(result, { symbol: 'AAPL', workspaceId: B });
    expect(front(result)).toMatchObject({ symbol: 'AAPL', workspaceId: B });
    expect(front(result)).not.toHaveProperty('replay');

    // Back in A, the tab is live until A's replay is asked for again; so is one from the panel's own workspace.
    open(result, { symbol: 'AAPL', workspaceId: A, replay: REPLAY });
    open(result, { symbol: 'AAPL' });
    expect(front(result)).not.toHaveProperty('workspaceId');
    expect(front(result)).not.toHaveProperty('replay');
  });

  it('keeps the replay on a plain ask from the panel\'s own workspace when the tab names that workspace', () => {
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    open(result, { symbol: 'AAPL', workspaceId: 'ws', replay: REPLAY });
    open(result, { symbol: 'AAPL' });
    expect(front(result)).toMatchObject({ symbol: 'AAPL', replay: REPLAY });
  });

  it('opens a replay on a feed symbol spelled another way on the chart\'s spelling of it', () => {
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    open(result, { symbol: 'SPY', replay: { ...REPLAY, symbol: '700.hk' } });
    expect(front(result)).toMatchObject({ symbol: '0700.HK', replay: REPLAY });
  });

  it('keeps the replay when the tab moves to another of the feed\'s symbols', () => {
    const { result } = renderHook(() => useFileTabs('ws', 'replay'));
    open(result, { symbol: 'AAPL', replay: REPLAY });
    retarget(result, result.current.activeTab.id, 'MSFT');
    expect(front(result)).toMatchObject({ symbol: 'MSFT', replay: REPLAY });
  });
});
