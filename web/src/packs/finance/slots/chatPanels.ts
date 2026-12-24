import type { ChatPanelsPart } from '@/packs/slots/chat';
import { CompanyOverviewCard } from '../chat/CompanyOverviewDetail';
import { QuotePanel } from '../chat/marketLinks';
import { unwrapMarketOverview } from '../chat/marketReaders';
import { MarketOverviewPanel } from '../chat/MarketOverviewPanel';
import { MarketIndicesChart, SectorPerformanceChart } from '../chat/MarketOverviewParts';
import { MarketMoversPanel, OptionsChainPanel } from '../chat/OptionsMoversPanels';
import { StockScreenerTable } from '../chat/ScreenerPanel';
import SecFilingViewer from '../chat/SecFilingViewer';
import { StockPriceChart } from '../chat/StockPricePanel';

const hasRows = (key: string, legacyKey?: string) => (data: Record<string, unknown>): boolean => {
  const rows = data[key] ?? (legacyKey && data[legacyKey]);
  return Array.isArray(rows) && rows.length > 0;
};

const chatPanels: ChatPanelsPart = {
  panels: {
    stock_prices: { Panel: StockPriceChart },
    company_overview: { Panel: CompanyOverviewCard },
    market_indices: { Panel: MarketIndicesChart },
    sector_performance: { Panel: SectorPerformanceChart },
    // An error carries only its region.
    market_overview: {
      Panel: MarketOverviewPanel,
      accepts: (data) => {
        const { hasIndices, hasSectors } = unwrapMarketOverview(data);
        return hasIndices || hasSectors;
      },
    },
    // An empty answer ("No quote data available") reads better as its text.
    quote: { Panel: QuotePanel, accepts: hasRows('quotes') },
    stock_screener: { Panel: StockScreenerTable },
    // An error or an empty result has no rows.
    options_chain: { Panel: OptionsChainPanel, accepts: hasRows('data', 'results') },
    market_movers: { Panel: MarketMoversPanel, accepts: hasRows('data', 'results') },
    sec_filing: { Panel: SecFilingViewer },
  },
};

export default chatPanels;
