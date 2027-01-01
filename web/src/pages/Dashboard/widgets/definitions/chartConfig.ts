// Apart from ChartWidget, which loads lazily: its registration reads the
// default without pulling the chart into the dashboard chunk.

// Widget intervals mirror MarketView's bar-interval keys (not the old
// visible-range labels). The interval IS the backend interval; we share
// INITIAL_LOAD_DAYS / SCROLL_CHUNK_DAYS / etc. with MarketView so history
// loading behaves identically.
//   • 4hour excluded: not supported on the yfinance tier, and we don't plumb
//     provider-tier gating into the widget today.
export type ChartInterval = '1min' | '5min' | '15min' | '30min' | '1hour' | '1day';
export type ChartType = 'candle' | 'area' | 'line';

export type ChartConfig = {
  symbol: string;
  interval: ChartInterval;
  chartType: ChartType;
};

export const DEFAULT_CONFIG: ChartConfig = { symbol: 'NVDA', interval: '1day', chartType: 'candle' };
