import React from 'react';
import { describe, it, expect, vi, beforeAll, beforeEach } from 'vitest';
import { act, render, screen, waitFor } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { createTestQueryClient } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import { ChartComposerContext, createChartComposer } from '@/components/chart/chartComposer';
import type { ReplayFeed } from '@/packs/finance/replay/replayFeed';
import type { ReplayRequest } from '@/packs/finance/replay/useChartReplay';
import type { PackTabEmbed as Embed } from '@/components/PackTabEmbed';

/**
 * The finance chart on a plain page, replaying an account a source serves:
 * finance's own kind and body, with the surface that draws the candles
 * standing in, as in the file panel's tests.
 */

vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

const { load, panelParts } = vi.hoisted(() => ({ load: vi.fn(), panelParts: [] as { pack: string; part: object }[] }));
vi.mock('virtual:packs/filePanel', () => ({ default: panelParts }));

const { surface } = vi.hoisted(() => ({ surface: vi.fn() }));
vi.mock('@/pages/MarketView/components/MarketChartSurface', () => ({
  MarketChartSurface: (props: Record<string, unknown>) => {
    surface(props);
    const composer = React.useContext(ChartComposerContext);
    return (
      <div data-testid="chart-surface" data-composer={composer ? 'page' : 'none'} data-symbol={props.symbol as string} data-timeframe={props.timeframe as string}>
        {props.headerActions as React.ReactNode}
      </div>
    );
  },
}));

let PackTabEmbed: typeof Embed;
beforeAll(async () => {
  const { default: finance } = await import('@/packs/finance/slots/filePanel');
  panelParts.push({ pack: 'finance', part: { ...finance, sources: [{ kind: 'chart', name: 'backtest', load }] } });
  ({ PackTabEmbed } = await import('@/components/PackTabEmbed'));
});

const FEED: ReplayFeed = {
  title: 'Run #12', interval: '5min', start: 1, end: 2, symbols: ['AAPL', 'MSFT'],
  fills: { time: [], symbol: [], qty: [] }, ledger: { time: [], equity: [] },
};
const replayProp = () => surface.mock.lastCall![0].replay as ReplayRequest | null;

function page(packs: string[] = ['finance']) {
  const client = createTestQueryClient();
  client.setQueryDefaults(queryKeys.features.list(), { gcTime: Infinity });
  client.setQueryData(queryKeys.features.list(), { packs });
  const ui = (ask: { symbol: string; replay?: { source: string; ref: string } }) => (
    <QueryClientProvider client={client}>
      <main>
        <h1>Run #12</h1>
        <PackTabEmbed kind="chart" ask={ask} workspaceId="ws" style={{ height: 480 }} />
      </main>
    </QueryClientProvider>
  );
  return { ui, client };
}

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
});

describe('the chart on a page', () => {
  it('replays the account the source serves, with no way out of it and nothing of the chat', async () => {
    let resolve!: (feed: ReplayFeed) => void;
    load.mockReturnValueOnce(new Promise<ReplayFeed>((r) => { resolve = r; }));
    const { ui } = page();
    render(ui({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } }));
    expect(await screen.findByText('Loading the replay…')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Exit replay' })).toBeNull();
    expect(load).toHaveBeenCalledWith('run-12', expect.objectContaining({ workspaceId: 'ws' }));

    await act(async () => resolve(FEED));
    await waitFor(() => expect(replayProp()).toMatchObject({ status: 'ready', feed: FEED, onExit: null }));
    await waitFor(() => expect(screen.getByTestId('chart-surface').dataset.timeframe).toBe('5min'));
    // Nothing to attach to, and no other page to open.
    expect(screen.queryByTitle('Add chart to context')).toBeNull();
    expect(screen.queryByTitle(/Open in Market/)).toBeNull();
    expect(surface.mock.lastCall![0]).toMatchObject({ comments: null, workspaceId: 'ws', active: true });
  });

  it('follows a symbol picked on the chart, and keeps it over an equal ask', async () => {
    load.mockResolvedValue(FEED);
    const { ui } = page();
    const view = render(ui({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } }));
    await waitFor(() => expect(replayProp()?.status).toBe('ready'));
    act(() => (surface.mock.lastCall![0].onSwitchSymbol as (s: string) => void)('MSFT'));
    await waitFor(() => expect(screen.getByTestId('chart-surface').dataset.symbol).toBe('MSFT'));
    expect(replayProp()).toMatchObject({ status: 'ready', feed: FEED });
    view.rerender(ui({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } }));
    expect(screen.getByTestId('chart-surface').dataset.symbol).toBe('MSFT');
    // Another account starts afresh.
    view.rerender(ui({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-13' } }));
    await waitFor(() => expect(screen.getByTestId('chart-surface').dataset.symbol).toBe('AAPL'));
    expect(load).toHaveBeenLastCalledWith('run-13', expect.anything());
  });

  it('keeps to itself on a page with a chat, whose composer neither takes its asks nor reads its view', async () => {
    const { ui } = page();
    const composer = createChartComposer();
    render(<ChartComposerContext value={composer}>{ui({ symbol: 'AAPL' })}</ChartComposerContext>);
    expect(await screen.findByTestId('chart-surface')).toHaveAttribute('data-composer', 'none');
  });

  it('offers no layouts over a replay, which one would take the page out of for good', async () => {
    load.mockResolvedValue(FEED);
    const { ui } = page();
    const view = render(ui({ symbol: 'AAPL', replay: { source: 'backtest', ref: 'run-12' } }));
    await waitFor(() => expect(replayProp()?.status).toBe('ready'));
    expect(surface.mock.lastCall![0].layoutTab).toBeUndefined();
    // A live chart has its layouts, which the reader can leave again.
    view.rerender(ui({ symbol: 'AAPL' }));
    await waitFor(() => expect(surface.mock.lastCall![0]).toMatchObject({ replay: null, layoutTab: { select: expect.any(Function) } }));
  });

  it('says it is not available where no pack serves the source, or the server runs no finance', async () => {
    const missing = page();
    const view = render(missing.ui({ symbol: 'AAPL', replay: { source: 'nowhere', ref: 'run-12' } }));
    expect(await screen.findByText('This view isn\'t available here.')).toBeInTheDocument();
    view.unmount();
    const off = page([]);
    render(off.ui({ symbol: 'AAPL' }));
    expect(await screen.findByText('This view isn\'t available here.')).toBeInTheDocument();
    await act(async () => {});
    expect(surface).not.toHaveBeenCalled();
    expect(load).not.toHaveBeenCalled();
  });
});
