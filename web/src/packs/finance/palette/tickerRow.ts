import { ChartCandlestick, Copy, Search, Sparkles } from 'lucide-react';
import { inNewTab, runs, type Verbs } from '@/components/CommandPalette/rows';
import type { PaletteAction, PaletteItem } from '@/components/CommandPalette/types';
import { buildMarketViewUrl } from '@/pages/MarketView/utils/marketRoute';
import { TICKERS } from './kind';

/** `name` may be empty: the row then shows the name its quote carries. In the ticker's own view it offers no way back into it. */
export function tickerRow(symbol: string, name: string, meta: string | undefined, v: Verbs, { inView = false } = {}): PaletteItem {
  const chart = buildMarketViewUrl({ symbol });
  const mentioning: PaletteAction = {
    id: 'mentioning',
    label: v.t('commandPalette:palette.do.threadsMentioning', { symbol }),
    icon: Search,
    effect: 'open',
    view: { term: symbol, of: TICKERS, via: 'drill' },
  };
  return {
    id: `ticker:${symbol}`,
    icon: ChartCandlestick,
    lead: symbol,
    of: { kind: TICKERS, key: symbol },
    title: name,
    meta,
    preview: { kind: 'pack', of: TICKERS, key: symbol },
    actions: [
      runs('chart', v.t('commandPalette:palette.do.openChart'), ChartCandlestick, () => v.go(chart)),
      ...inNewTab(chart, v),
      ...(v.newWork.canStartThread
        ? [runs('new-thread', v.t('commandPalette:palette.do.newThreadAbout', { symbol }), Sparkles, () => v.newThread(undefined, { message: `${symbol} ` }), v.newWork.pending)]
        : []),
      ...(inView ? [] : [mentioning]),
      runs('copy-symbol', v.t('commandPalette:palette.do.copySymbol'), Copy, () => v.copy(symbol)),
    ],
  };
}
