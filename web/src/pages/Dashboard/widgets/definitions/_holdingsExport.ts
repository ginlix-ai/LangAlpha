import type { TFunction } from 'i18next';
import type { WidgetContextExporters } from '@/lib/chatContext/contextSnapshot';
import { wrapWidgetContext } from '@/lib/chatContext/wrapWidgetContext';
import type { PortfolioRow } from '../../hooks/usePortfolioData';
import { watchlistQuoteRow, type WatchlistRow } from '../../hooks/useWatchlistData';
import { summarizePortfolioByCurrency } from '../../utils/portfolioSummary';
import { serializeQuoteRowsToMarkdown, serializeQuoteRowToMarkdown } from '../framework/snapshotSerializers';
import {
  formatPortfolioNavMarkdownLine,
  portfolioRowData,
  serializePortfolioRowsToMarkdown,
  serializePortfolioRowToMarkdown,
} from './_holdingsHelpers';

interface ExportSource {
  widgetType: string;
  instanceId: string;
  /** The list's name on the card. */
  title: string;
  /** Which list this is, where the widget holds both. */
  tab?: 'watchlist' | 'portfolio';
  t: TFunction;
}

function signedPct(pct: number | null | undefined): string {
  return pct != null ? ` · ${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%` : '';
}

/** The watchlist as the agent reads it: the full table, and one row. */
export function watchlistExporters(
  rows: WatchlistRow[],
  { widgetType, instanceId, title, tab, t }: ExportSource,
): WidgetContextExporters {
  const tabData = tab ? { tab } : {};
  return {
    full: () => {
      const quotes = rows.map(watchlistQuoteRow);
      return {
        widget_type: widgetType,
        widget_id: instanceId,
        label: `${title} · ${quotes.length}`,
        description: quotes.length ? t('dashboard:widgets.context.symbols', { count: quotes.length }) : t('dashboard:widgets.context.empty'),
        captured_at: new Date().toISOString(),
        text: wrapWidgetContext(widgetType, { tab, count: quotes.length }, serializeQuoteRowsToMarkdown(quotes)),
        data: { ...tabData, rows: quotes },
      };
    },
    rows: (rowId) => {
      const row = rows.find((r) => (r.watchlist_item_id ?? r.symbol) === rowId);
      if (!row) return null;
      // Pre/post-market prices are intentionally omitted: the row data here
      // only carries previousClose + a change-percent, and previousClose sent
      // as the pre-market price would label yesterday's close as one in the
      // agent's view. Adding correct ext-hours info would need marketStatus +
      // sessionQuote here.
      const quote = watchlistQuoteRow(row);
      return {
        widget_type: `${widgetType}/row`,
        widget_id: `${instanceId}/${rowId}`,
        label: row.symbol + (row.quoteAvailable !== false ? signedPct(row.changePercent) : ''),
        description: title,
        captured_at: new Date().toISOString(),
        text: wrapWidgetContext(`${widgetType}/row`, { tab, symbol: row.symbol }, serializeQuoteRowToMarkdown(quote)),
        data: { row: quote, ...tabData },
      };
    },
  };
}

/** The holdings as the agent reads them: the full table under its NAV, and one row. */
export function portfolioExporters(
  rows: PortfolioRow[],
  { widgetType, instanceId, title, tab, t }: ExportSource,
  locale: string,
): WidgetContextExporters {
  const tabData = tab ? { tab } : {};
  return {
    full: () => {
      const holdings = rows.map(portfolioRowData);
      const summary = summarizePortfolioByCurrency(rows);
      const navLine = formatPortfolioNavMarkdownLine(summary, locale);
      const table = serializePortfolioRowsToMarkdown(holdings);
      return {
        widget_type: widgetType,
        widget_id: instanceId,
        label: `${title} · ${holdings.length}`,
        description: holdings.length ? t('dashboard:widgets.context.holdings', { count: holdings.length }) : t('dashboard:widgets.context.empty'),
        captured_at: new Date().toISOString(),
        text: wrapWidgetContext(widgetType, { tab, count: holdings.length }, navLine ? `${navLine}\n\n${table}` : table),
        data: { ...tabData, rows: holdings, summary },
      };
    },
    rows: (rowId) => {
      const row = rows.find((r) => (r.user_portfolio_id ?? r.symbol) === rowId);
      if (!row) return null;
      return {
        widget_type: `${widgetType}/row`,
        widget_id: `${instanceId}/${rowId}`,
        label: row.symbol + (row.quoteAvailable !== false ? signedPct(row.unrealizedPlPercent) : ''),
        description: title,
        captured_at: new Date().toISOString(),
        text: wrapWidgetContext(`${widgetType}/row`, { tab, symbol: row.symbol }, serializePortfolioRowToMarkdown(row)),
        data: { row: portfolioRowData(row), ...tabData },
      };
    },
  };
}
