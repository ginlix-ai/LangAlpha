import React from 'react';
import { describe, it, expect, vi, beforeAll, beforeEach } from 'vitest';
import { act, screen, waitFor } from '@testing-library/react';
import { createTestQueryClient, renderWithProviders as renderBare } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import type { ReplayFeed } from '@/packs/finance/replay/replayFeed';
import type { ReplayRequest } from '@/packs/finance/replay/useChartReplay';

vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { status: 'running', name: 'ws' } }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

// A pack's source, as its file panel part hands it to the chart tab. The
// part is finance's own with the source added, filled in before the panel's
// tables load, since finance's part imports the chart tab that reads them.
const { load, panelParts } = vi.hoisted(() => ({ load: vi.fn(), panelParts: [] as { pack: string; part: object }[] }));
vi.mock('virtual:packs/filePanel', () => ({ default: panelParts }));

// The chart renders the host's actions inside its replay view, as MarketChart does.
const { surface, replaying } = vi.hoisted(() => ({ surface: vi.fn(), replaying: { current: false } }));
vi.mock('@/pages/MarketView/components/MarketChartSurface', async () => {
  const { ChartReplayViewContext } = await import('@/packs/finance/replay/chartReplayView');
  const { createValueStore } = await import('@/lib/valueStore');
  return {
    MarketChartSurface: (props: Record<string, unknown>) => {
      surface(props);
      const view = createValueStore(replaying.current ? { quote: (q: never) => q, status: 'Replay · May 4, 2020', at: '2020-05-04', shape: '', showFuture: false } : null);
      return (
        <div data-testid="chart-surface" data-symbol={props.symbol as string} data-timeframe={props.timeframe as string}>
          <ChartReplayViewContext.Provider value={view}>{props.headerActions as React.ReactNode}</ChartReplayViewContext.Provider>
        </div>
      );
    },
  };
});

// The server has said which packs it runs, which the feed waits for.
function renderWithProviders(ui: React.ReactElement) {
  const queryClient = createTestQueryClient();
  queryClient.setQueryDefaults(queryKeys.features.list(), { gcTime: Infinity });
  queryClient.setQueryData(queryKeys.features.list(), { packs: ['finance'] });
  return renderBare(ui, { queryClient });
}

let FilePanel: typeof import('@/pages/ChatAgent/components/FilePanel').default;
beforeAll(async () => {
  const { default: finance } = await import('@/packs/finance/slots/filePanel');
  panelParts.push({ pack: 'finance', part: { ...finance, sources: [{ kind: 'chart', name: 'backtest', load }] } });
  ({ default: FilePanel } = await import('@/pages/ChatAgent/components/FilePanel'));
});
import type { ChartAsk } from '../chartTabKind';

const FEED: ReplayFeed = {
  title: 'Run #12', interval: '5min', start: 1, end: 2, symbols: ['AAPL'],
  fills: { time: [], symbol: [], qty: [] }, ledger: { time: [], equity: [] },
};
const chart = (ask: ChartAsk, seq = 1) => ({ kind: 'pack', packKind: 'chart', ask, seq }) as const;
const replayProp = () => surface.mock.lastCall![0].replay as ReplayRequest | null;

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
  replaying.current = false;
});

describe('a chart tab opened in replay', () => {
  it('loads the feed through the source the ask names and opens the chart at the feed\'s interval', async () => {
    let resolve!: (feed: ReplayFeed) => void;
    load.mockReturnValueOnce(new Promise<ReplayFeed>((r) => { resolve = r; }));
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]}
      target={chart({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } })} />);

    // The chart waits for the feed, so it never reads bars at the tab's interval first.
    expect(await screen.findByText('Loading the replay…')).toBeInTheDocument();
    expect(screen.queryByTestId('chart-surface')).toBeNull();
    expect(load).toHaveBeenCalledWith('run-12', expect.objectContaining({ workspaceId: 'ws' }));

    await act(async () => resolve(FEED));
    await waitFor(() => expect(replayProp()).toMatchObject({ status: 'ready', feed: FEED }));
    expect(surface.mock.calls.every(([props]) => props.timeframe === '5min')).toBe(true);
    await waitFor(() => expect(screen.getByTestId('chart-surface').dataset.timeframe).toBe('5min'));
  });

  it('leaves the replay for the live chart while its feed is still loading', async () => {
    load.mockReturnValueOnce(new Promise<ReplayFeed>(() => {}));
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]}
      target={chart({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } })} />);
    const exit = await screen.findByRole('button', { name: 'Exit replay' });
    act(() => exit.click());
    expect(await screen.findByTestId('chart-surface')).toBeInTheDocument();
    expect(replayProp()).toBeNull();
    expect(screen.queryByText('Loading the replay…')).toBeNull();
  });

  it('takes the feed\'s interval once, and keeps the reader\'s own after that, on every tab', async () => {
    load.mockImplementation(async () => ({ ...FEED }));
    const frame = (target: ReturnType<typeof chart>) => <FilePanel workspaceId="ws" onClose={() => {}} files={[]} target={target} />;
    const { rerender } = renderWithProviders(frame(chart({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } })));
    const shown = () => screen.getByTestId('chart-surface').dataset;
    await waitFor(() => expect(replayProp()?.status).toBe('ready'));
    act(() => (surface.mock.lastCall![0].onIntervalChange as (interval: string) => void)('1hour'));
    await waitFor(() => expect(shown().timeframe).toBe('1hour'));

    rerender(frame(chart({ symbol: 'MSFT', replay: { source: 'backtest', ref: 'run-13' } }, 2)));
    await waitFor(() => expect(shown()).toMatchObject({ symbol: 'MSFT', timeframe: '5min' }));
    rerender(frame(chart({ symbol: 'AAPL' }, 3)));
    await waitFor(() => expect(shown()).toMatchObject({ symbol: 'AAPL', timeframe: '1hour' }));
    expect(replayProp()).toMatchObject({ status: 'ready', feed: FEED });
  });

  it('holds back Add chart to context while the tab asks for a replay, before the chart has one', async () => {
    const onAddContext = vi.fn();
    load.mockResolvedValueOnce(FEED);
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} onAddContext={onAddContext}
      target={chart({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } })} />);
    const button = await screen.findByRole('button', { name: 'Exit the replay to add the chart to context' });
    expect(button).toHaveAttribute('aria-disabled', 'true');
    act(() => button.click());
    expect(onAddContext).not.toHaveBeenCalled();
  });

  it('leaves the replay when a layout is picked, since a layout draws none', async () => {
    load.mockResolvedValueOnce(FEED);
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]}
      target={chart({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } })} />);
    await waitFor(() => expect(replayProp()?.status).toBe('ready'));
    const { layoutTab } = surface.mock.lastCall![0] as { layoutTab: { select: (id?: string) => void } };
    act(() => layoutTab.select('trend-vs-market'));
    await waitFor(() => expect(replayProp()).toBeNull());
    expect((surface.mock.lastCall![0].layoutTab as { spec: object }).spec).toMatchObject({ layoutId: 'trend-vs-market' });
    expect((surface.mock.lastCall![0].layoutTab as { spec: object }).spec).not.toHaveProperty('replay');
  });

  it('tells the chart whether its panel is the one on screen', async () => {
    load.mockResolvedValue(FEED);
    const target = chart({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } });
    const { rerender } = renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} target={target} />);
    await waitFor(() => expect(replayProp()?.status).toBe('ready'));
    expect(surface.mock.lastCall![0].active).toBe(true);
    rerender(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} target={target} isActive={false} />);
    await waitFor(() => expect(surface.mock.lastCall![0].active).toBe(false));
  });

  it('goes back to the live chart when the replay is left', async () => {
    load.mockResolvedValueOnce(FEED);
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]}
      target={chart({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } })} />);
    await waitFor(() => expect(replayProp()?.status).toBe('ready'));
    act(() => replayProp()!.onExit!());
    await waitFor(() => expect(replayProp()).toBeNull());
  });

  it('says the replay failed where no source serves it', async () => {
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]}
      target={chart({ symbol: 'AAPL', replay: { source: 'elsewhere', ref: 'x' } })} />);
    await waitFor(() => expect(replayProp()).toMatchObject({ status: 'error', feed: null }));
    expect(load).not.toHaveBeenCalled();
  });

  it('holds back Add chart to context while the chart replays, and says why', async () => {
    const onAddContext = vi.fn();
    replaying.current = true;
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} onAddContext={onAddContext}
      target={chart({ symbol: 'AAPL' })} />);
    const button = await screen.findByRole('button', { name: 'Exit the replay to add the chart to context' });
    expect(button).toHaveAttribute('aria-disabled', 'true');
    act(() => button.click());
    expect(onAddContext).not.toHaveBeenCalled();
  });

  it('adds the live chart to context once it is not replaying', async () => {
    const onAddContext = vi.fn();
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} onAddContext={onAddContext}
      target={chart({ symbol: 'AAPL' })} />);
    const button = await screen.findByRole('button', { name: 'Add chart to context' });
    act(() => button.click());
    expect(onAddContext).toHaveBeenCalledWith(expect.objectContaining({ source: 'chart', label: 'AAPL · 1day' }));
  });

  it('opens a live chart with no replay at all', async () => {
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} target={chart({ symbol: 'AAPL' })} />);
    await screen.findByTestId('chart-surface');
    expect(replayProp()).toBeNull();
  });
});
