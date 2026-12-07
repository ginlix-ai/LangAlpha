import type { MenubarPart } from '@/packs/slots/menubar';
import { LivenessBadge } from '../menubar/LivenessBadge';
import { MarketSection } from '../menubar/MarketSection';
import { MenubarQuotes } from '../menubar/MenubarQuotes';
import { PortfolioSection } from '../menubar/PortfolioSection';
import { TrayItems } from '../menubar/useTrayItems';
import { WatchlistSection } from '../menubar/WatchlistSection';

const menubar: MenubarPart = {
  sections: {
    market: MarketSection,
    portfolio: PortfolioSection,
    watchlist: WatchlistSection,
  },
  Provider: MenubarQuotes,
  Footer: LivenessBadge,
  Tray: TrayItems,
};

export default menubar;
