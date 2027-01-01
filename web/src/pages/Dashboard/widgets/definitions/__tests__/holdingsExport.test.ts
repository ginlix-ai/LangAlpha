/**
 * What the agent is told a holdings widget shows. The three widgets share
 * these, so each says which list it is and where a row came from.
 */
import { expect, it } from 'vitest';
import type { PortfolioRow } from '../../../hooks/usePortfolioData';
import type { WatchlistRow } from '../../../hooks/useWatchlistData';
import { portfolioExporters, watchlistExporters } from '../_holdingsExport';

const t = ((key: string, { count }: { count?: number } = {}) => `${key}${count ?? ''}`) as never;
const source = { widgetType: 'personal.list', instanceId: 'w1', title: 'List', t };

const stock = { symbol: 'AAPL', watchlist_item_id: 'a', price: 10, change: 1, changePercent: 11.111, isPositive: true, currency: 'USD', assetClass: 'stock', places: 2 };
const watched: WatchlistRow[] = [stock, { ...stock, symbol: 'ZZZ', watchlist_item_id: 'z', quoteAvailable: false }];
const held: PortfolioRow[] = [
  { user_portfolio_id: 1, symbol: 'AAPL', quantity: 2, average_cost: 8, currency: 'USD', costCurrency: 'USD', price: 10, marketValue: 20, unrealizedPlPercent: -5, places: 2 },
  { user_portfolio_id: 'z', symbol: 'ZZZ', quantity: 1, average_cost: 8, currency: 'USD', costCurrency: 'USD', price: 0, marketValue: null, unrealizedPlPercent: 25, quoteAvailable: false, places: 2 },
];

it.each([
  ['watchlist', watchlistExporters(watched, { ...source, tab: 'watchlist' }), 'a', 'AAPL · +11.11%', 'dashboard:widgets.context.symbols2'],
  ['portfolio', portfolioExporters(held, { ...source, tab: 'portfolio' }, 'en-US'), '1', 'AAPL · -5.00%', 'dashboard:widgets.context.holdings2'],
] as const)('exports the %s tab and its rows', async (tab, exporters, rowId, label, description) => {
  const full = await exporters.full();
  expect(full).toMatchObject({ widget_type: 'personal.list', widget_id: 'w1', label: 'List · 2', description, data: { tab, rows: [{ symbol: 'AAPL' }, { symbol: 'ZZZ' }] } });
  expect(full?.text).toMatch(new RegExp(`^<widget-context type='personal.list' tab='${tab}' count='2'>\\n`));
  expect(full?.text).toContain('AAPL');

  // A portfolio row's id may be a number, and a row is asked for by it.
  const row = await exporters.rows?.(tab === 'portfolio' ? (1 as never) : rowId);
  expect(row).toMatchObject({ widget_type: 'personal.list/row', widget_id: `w1/${rowId}`, label, description: 'List', data: { tab, row: { symbol: 'AAPL' } } });
  expect(row?.text).toMatch(new RegExp(`^<widget-context type='personal.list/row' tab='${tab}' symbol='AAPL'>\\n`));

  // No quote, no percent to claim.
  expect((await exporters.rows?.('z'))?.label).toBe('ZZZ');
  expect(await exporters.rows?.('gone')).toBeNull();
});

it('names no tab for a widget that holds one list', async () => {
  const full = await watchlistExporters([], source).full();
  expect(full).toMatchObject({ label: 'List · 0', description: 'dashboard:widgets.context.empty' });
  expect(full?.text).toMatch(/^<widget-context type='personal.list' count='0'>/);
  expect(full?.data).toEqual({ rows: [] });
});
