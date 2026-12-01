/**
 * What the panel's market sections share: live quotes for the rows on screen
 * (`LiveQuotesProvider`, which the liveness badge in the footer reads too)
 * and the US session.
 */
import type { PanelSectionId } from '@/lib/desktop';
import { LiveQuotesProvider } from '@/lib/quotes/liveQuotes';
import { useMarketStatus } from '@/lib/quotes/useMarketStatus';
import type { MenubarProviderProps } from '@/packs/slots/menubar';
import { MarketStatusContext } from './panelMarket';

/** The sections that read the session. */
const MARKET_SECTIONS: ReadonlySet<PanelSectionId> = new Set(['market', 'portfolio', 'watchlist']);

export function MenubarQuotes({ active, shown, children }: MenubarProviderProps) {
  // No status read for the other sections alone.
  const marketStatus = useMarketStatus(active && shown.some((id) => MARKET_SECTIONS.has(id)));
  return (
    <LiveQuotesProvider active={active}>
      <MarketStatusContext value={marketStatus}>{children}</MarketStatusContext>
    </LiveQuotesProvider>
  );
}
