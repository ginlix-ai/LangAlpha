import { createRef, type ComponentProps } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { ChartComposerContext, createChartComposer } from '@/components/chart/chartComposer';
import { fetchStockData } from '@/lib/bars';
import { MarketLayout } from '../MarketLayout';
import type { HistoryPanel } from '../HistoryPanel';
import type { LayoutPane } from '../LayoutPane';
import type { Layout } from '../model.mjs';
import { windowTime } from '../layoutFrame';

vi.mock('@/lib/bars/legacyBars', () => ({ fetchStockData: vi.fn() }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));
vi.mock('../LayoutPane', () => ({
  axisWidth: 58,
  LayoutPane: ({ timeframe, view, end }: ComponentProps<typeof LayoutPane>) =>
    <output aria-label={timeframe}>{view.from},{view.to},{end}</output>,
}));
vi.mock('../HistoryPanel', () => ({
  HistoryPanel: ({ onSelect, bars }: ComponentProps<typeof HistoryPanel>) =>
    <button onClick={() => onSelect({ panel: 'custom-range', from: bars[12].time, to: bars[15].time })}>Select</button>,
}));

function mount(layout: Layout, snapshot?: ComponentProps<typeof MarketLayout>['snapshot'], missing?: string) {
  const client = new QueryClient();
  const composer = createChartComposer();
  const contextRef = createRef<() => string>();
  vi.mocked(fetchStockData).mockImplementation(async (_, interval) => ({
    data: interval === missing ? [] : Array.from({ length: 50 }, (_, i) => ({
      time: start + i * (interval === '1day' ? 86400 : interval === '1hour' ? 3600 : 300),
      open: 100, high: 101, low: 99, close: 100, volume: 10,
    })),
  }));
  const { unmount } = render(<QueryClientProvider client={client}>
    <ChartComposerContext value={composer}>
      <MarketLayout layout={layout} symbol="SPY" identity="test" viewId="test" snapshot={snapshot}
        captureRef={createRef()} contextRef={contextRef} trail={null} preview={null} />
    </ChartComposerContext>
  </QueryClientProvider>);
  return { composer, contextRef, cleanup: () => { unmount(); client.clear(); } };
}

const start = Date.UTC(2026, 0, 1) / 1000;
const layout: Layout = { name: 'Pair', arrangement: 'grid', sessions: 10, panes: [
  { study: 'price', symbol: '$symbol' }, { study: 'price', symbol: '$symbol', timeframe: '5min' },
] };

it('a daily selection replaces only the daily replay window', async () => {
  const { cleanup } = mount({ ...layout, panels: [{ id: 'custom-range', title: 'Range', render: '' }] }, {
    id: 'test', linked: true, timeframes: ['1day', '5min'], manual: [true, true], right: [0, 2],
    windows: [86400, 300].map(step => [windowTime(start + 4 * step), windowTime(start + 12 * step)]),
  });
  try {
    const select = await screen.findByRole('button', { name: 'Select' });
    expect(screen.getByLabelText('1day')).toHaveTextContent('4,12,50');
    expect(screen.getByLabelText('5min')).toHaveTextContent('4,14,13');
    fireEvent.click(select);
    await waitFor(() => expect(screen.getByLabelText('1day')).toHaveTextContent(/,16$/));
    expect(screen.getByLabelText('5min')).toHaveTextContent('4,14,13');
  } finally { cleanup(); }
});

it('uses the first pinned interval for both the chart view and chat when no pane uses the default', async () => {
  const { composer, contextRef, cleanup } = mount({ ...layout, panes: [
    { ...layout.panes[0], timeframe: '1hour' }, layout.panes[1],
  ] });
  try {
    await waitFor(() => expect(composer.collectViews()).toHaveLength(1));
    const [view] = composer.collectViews();
    expect(view.timeframe).toBe('1hour');
    expect(view.layout?.timeframes).toEqual(['1hour', '5min']);
    expect(JSON.parse(contextRef.current!())).toMatchObject({
      timeframe: view.timeframe, timezone: 'America/New_York', panes: [{ timeframe: '1hour' }, { timeframe: '5min' }],
    });
  } finally { cleanup(); }
});

it.each(['1day', '5min'])('keeps the other window in chat when %s has no bars', async missing => {
  const { composer, contextRef, cleanup } = mount(layout, undefined, missing);
  try {
    const window = [expect.any(String), expect.any(String)];
    const daily = missing === '1day';
    await waitFor(() => expect(composer.collectViews()[0]?.layout?.windows).toEqual(
      daily ? [null, window] : [window, null],
    ));
    expect(composer.collectViews()[0].from).toEqual(daily ? null : expect.any(String));
    expect(JSON.parse(contextRef.current!()).panes[daily ? 0 : 1].error).toBe('data unavailable');
  } finally { cleanup(); }
});
