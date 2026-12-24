/**
 * The market side of the desktop shell's settings: the limits on the items
 * beside the icon, the tiles and the watchlist rows, and how a symbol becomes
 * an item and an item a chip's name.
 */
import { isIndexFamilySpelling } from '@/lib/bars/exchanges';
import type { MenubarItem, QuoteRef } from '@/lib/desktop';
import { indexName, isBareIndex } from '@/lib/indices';
import { normalizeIndexKey } from '@/lib/marketUtils';

/** The most the shell keeps beside the icon. */
export const MAX_MENUBAR_ITEMS = 8;
export const MAX_PANEL_TILES = 4;
/** The shell clamps to 1..10; offered as choices so a pick is never clamped behind the user's back. */
export const WATCHLIST_ROWS = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] as const;

export const PORTFOLIO_ITEM: MenubarItem = { kind: 'portfolio' };

/**
 * A symbol as the quote API asks for it: uppercase, an index bare (`^GSPC`
 * is `GSPC`). Without a `kind`, a caret spelling or one of the bare US
 * families reads as an index and anything else as a stock.
 */
export function quoteRef(symbol: string, kind?: QuoteRef['kind']): QuoteRef {
  const spelled = symbol.trim().toUpperCase();
  const bare = normalizeIndexKey(spelled);
  const resolved = kind ?? (isIndexFamilySpelling(spelled) || isBareIndex(bare) ? 'index' : 'stock');
  return { symbol: resolved === 'index' ? bare : spelled, kind: resolved };
}

/** The name a Settings chip shows: the portfolio, an index's long name (else its caret spelling), or the ticker. */
export function itemLabel(item: MenubarItem, t: (key: string) => string): string {
  if (!('symbol' in item)) return t('settings:desktop.itemPortfolio');
  if (item.kind === 'index') return indexName(item.symbol, 'long', t) ?? `^${item.symbol}`;
  return item.symbol;
}
