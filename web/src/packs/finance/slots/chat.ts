import { readTypedTicker } from '@/lib/marketUtils';
import { OrderApprovalCard } from '../chat/orders/OrderApprovalCard';
import { OrderReceiptCard } from '../chat/orders/OrderReceiptCard';
import type { ChatPart } from '@/packs/slots/chat';
import type { PackTarget } from '@/packs/slots/filePanel';
import { CHART_TAB } from '../chat/chartTabName';
import { CHART_LAYERS_BLOCK, chartLayersBlock } from '../chat/chartLayersBlock';
import { chartTabView } from '../chat/chartTabView';
import { InlineCompanyOverviewCard } from '../chat/InlineCompanyOverviewCard';
import { InlineMarketIndicesCard, InlineMarketOverviewCard, InlineSectorPerformanceCard } from '../chat/InlineMarketCards';
import { InlineMarketMoversCard } from '../chat/InlineMarketMoversCard';
import { InlineOptionsChainCard } from '../chat/InlineOptionsChainCard';
import { InlineQuoteCard } from '../chat/InlineQuoteCard';
import { InlineStockScreenerCard } from '../chat/InlineScreenerCard';
import { InlineSecFilingCard } from '../chat/InlineSecFilingCard';
import { InlineStockPriceCard } from '../chat/InlineStockPriceCard';
import { ChartSelectionDeck } from '../chat/ChartSelectionCards';
import { KEPT_FILE_TAB } from '../orderRationale/keptFileTabName';
import { PinAppOffer } from '../dashboards/PinAppOffer';
import { orderWakeups, priceWakeups } from '../chat/wakeupKinds';
import { TradingPlanCard } from '../tradingPlans/TradingPlanCard';
import { TradingPlanReceipt } from '../tradingPlans/TradingPlanReceipt';

/**
 * A card whose data is a price reads better as the live chart. An overview is
 * prose and fundamentals: the chart is a neighbour of that, not a bigger view
 * of it, so its card opens the result itself. A symbol no chart tab would take
 * falls back to the result too, rather than opening the panel on nothing.
 */
function priceChart(artifact: Record<string, unknown>): PackTarget | null {
  const symbol = typeof artifact.symbol === 'string' ? readTypedTicker(artifact.symbol) : null;
  return symbol ? { kind: 'pack', packKind: CHART_TAB, ask: { symbol } } : null;
}

const chat: ChatPart = {
  cards: {
    // `get_stock_daily_prices` is the name before the rename, kept for the
    // replay of older threads, as are the two consolidated into the overview.
    stock_prices: { Inline: InlineStockPriceCard, tools: ['get_daily_prices', 'get_stock_daily_prices'], opens: priceChart },
    company_overview: { Inline: InlineCompanyOverviewCard, tools: ['get_company_overview'], detailWidth: 480 },
    quote: { Inline: InlineQuoteCard, tools: ['get_quote'], opens: priceChart },
    market_indices: { Inline: InlineMarketIndicesCard, tools: ['get_market_indices'] },
    sector_performance: { Inline: InlineSectorPerformanceCard, tools: ['get_sector_performance'] },
    // Nests the indices and sector cards. Unlike the other cards it never
    // draws nothing: an unknown region still gets a minimal region card.
    market_overview: { Inline: InlineMarketOverviewCard, tools: ['get_market_overview'] },
    sec_filing: { Inline: InlineSecFilingCard, tools: ['get_sec_filing'], detailWidth: 'panel' },
    stock_screener: { Inline: InlineStockScreenerCard, tools: ['screen_stocks'] },
    // Both draw a card for an error too, so a failed lookup keeps its place.
    options_chain: { Inline: InlineOptionsChainCard, tools: ['get_options_chain'] },
    market_movers: { Inline: InlineMarketMoversCard, tools: ['get_market_movers'] },
    // The approval only records consent; the receipt owns the order's outcome
    // and the link to its ledger entry, so it stays when the turn folds.
    order_receipt: { Inline: OrderReceiptCard, retained: true },
    trading_plan: { Inline: TradingPlanReceipt, retained: true },
  },
  tabs: { [CHART_TAB]: chartTabView, [KEPT_FILE_TAB]: { width: 'document' } },
  blocks: { [CHART_LAYERS_BLOCK]: chartLayersBlock },
  // The server's kinds of the finance pack (`src/packs/finance/wakeups/`).
  wakeups: { price: priceWakeups, order: orderWakeups },
  userDecks: [ChartSelectionDeck],
  // A person deciding on a trade, drawn in the shape of the receipt it becomes.
  approvals: { order: OrderApprovalCard, tradingPlan: TradingPlanCard },
  appActions: [{ key: 'dashboard', Offer: PinAppOffer }],
  issueCategories: [{ value: 'Wrong ticker or company', key: 'wrongTicker', place: { after: 'incorrectData' } }],
};

export default chat;
