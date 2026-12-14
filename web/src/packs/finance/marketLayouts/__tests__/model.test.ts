import { expect, it } from 'vitest';
import cases from './pane-contract.json';
import { validateMarketLayout } from '../model.mjs';
import { paneSeries } from '../paneSeries';

const layout = (pane: unknown) => ({ name: 'Test', arrangement: 'grid', sessions: 126, panes: [pane] });
const bars = Array.from({ length: 220 }, (_, i) => ({
  time: (i + 1) * 86400, open: 100, close: 100 + i, high: 101 + i, low: 99, volume: 500,
}));

it.each(cases.valid)('renders the same $study contract accepted for publishing', input => {
  const [pane] = validateMarketLayout(layout(input)).panes;
  const peer = pane.benchmark ? bars : undefined;
  const { rows } = paneSeries(pane, pane.symbol === '$symbol' ? 'GOOGL' : pane.symbol, bars, peer, bars.at(-1)!.time, bars[0].time);
  expect(rows).toHaveLength(bars.length);
  expect(rows.at(-1)?.value).toBeTypeOf('number');
});

it.each(cases.invalid)('rejects invalid $study combinations before rendering', pane => {
  expect(() => validateMarketLayout(layout(pane))).toThrow();
});
