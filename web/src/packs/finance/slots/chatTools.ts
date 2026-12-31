import {
  ArrowUpDown, BarChart3, Building2, Eye, FileBarChart, Layers, ListChecks, Newspaper, PenLine, PieChart, Search, Settings,
  TrendingUp, Zap,
} from 'lucide-react';
import { INTERVAL_LABEL } from '@/lib/bars';
import type { ChatToolsPart, InProgressWords, ToolCallArgs } from '@/packs/slots/chat';

function prices(args: ToolCallArgs | undefined, tr: InProgressWords): string {
  return args?.symbol
    ? (tr?.('fetchingSymbolPrices', { symbol: args.symbol }) ?? `fetching ${args.symbol} prices...`)
    : (tr?.('fetchingPrices') ?? 'fetching prices...');
}

/**
 * A chart call's pill reads `NVDA · 1D`, the chart instance it targets.
 * `interval` defaults to 1day server-side, so a missing one means 1D.
 */
function chartInstance(args: ToolCallArgs): string | null {
  if (!args.symbol) return null;
  const tf = ((args.interval ?? args.timeframe) as string) || '1day';
  return `${String(args.symbol).toUpperCase()} · ${INTERVAL_LABEL[tf] ?? tf}`;
}

const chatTools: ChatToolsPart = {
  tools: {
    // Market data
    get_daily_prices:         { displayName: 'Daily Prices',         i18nKey: 'stockPrices',         icon: TrendingUp, inProgress: prices },
    // Legacy name (pre-rename), kept for SSE replay of historical threads
    get_stock_daily_prices:   { displayName: 'Stock Prices',         i18nKey: 'stockPrices',         icon: TrendingUp, inProgress: prices },
    get_company_overview: {
      displayName: 'Company Overview', i18nKey: 'companyOverview', icon: Building2,
      inProgress: (args, tr) => (args?.symbol
        ? (tr?.('analyzingSymbol', { symbol: args.symbol }) ?? `analyzing ${args.symbol}...`)
        : (tr?.('analyzing') ?? 'analyzing...')),
    },
    get_quote: {
      displayName: 'Live Quotes', i18nKey: 'liveQuotes', icon: Zap,
      inProgress: (args, tr) => {
        const symbols = Array.isArray(args?.symbols)
          ? (args.symbols as unknown[]).filter((s): s is string => typeof s === 'string').join(', ')
          : '';
        return symbols
          ? (tr?.('fetchingSymbolQuotes', { symbols }) ?? `quoting ${symbols}...`)
          : (tr?.('fetchingQuotes') ?? 'fetching quotes...');
      },
    },
    get_market_overview: {
      displayName: 'Market Overview', i18nKey: 'marketOverview', icon: BarChart3,
      inProgress: (_args, tr) => tr?.('fetchingMarketOverview') ?? 'fetching market overview...',
    },
    // Legacy names (pre-consolidation), kept for SSE replay of historical threads
    get_market_indices: {
      displayName: 'Market Indices', i18nKey: 'marketIndices', icon: BarChart3,
      inProgress: (_args, tr) => tr?.('fetchingMarketIndices') ?? 'fetching market indices...',
    },
    get_sector_performance: {
      displayName: 'Sector Performance', i18nKey: 'sectorPerformance', icon: PieChart,
      inProgress: (_args, tr) => tr?.('fetchingSectorData') ?? 'fetching sector data...',
    },
    screen_stocks: {
      displayName: 'Stock Screener', i18nKey: 'stockScreener', icon: Search,
      inProgress: (_args, tr) => tr?.('screeningStocks') ?? 'screening stocks...',
    },
    get_options_chain: {
      displayName: 'Options Chain', i18nKey: 'optionsChain', icon: Layers,
      inProgress: (args, tr) => {
        const symbol = args?.symbol ?? args?.underlying;
        return symbol
          ? (tr?.('fetchingSymbolOptions', { symbol }) ?? `fetching ${symbol} options...`)
          : (tr?.('fetchingOptions') ?? 'fetching options...');
      },
    },
    get_market_movers: {
      displayName: 'Market Movers', i18nKey: 'marketMovers', icon: ArrowUpDown,
      inProgress: (args, tr) => (args?.direction === 'losers'
        ? (tr?.('fetchingLosers') ?? 'fetching top losers...')
        : (tr?.('fetchingGainers') ?? 'fetching top gainers...')),
    },
    propose_trading_plan: {
      displayName: 'Trading Plan', i18nKey: 'proposeTradingPlan', icon: ListChecks,
      inProgress: (_args, tr) => tr?.('proposingTradingPlan') ?? 'proposing a trading plan...',
    },
    // Market watch (live price injection): one tool, action="watch"/"unwatch"
    watch_market: {
      displayName: 'Watch Market', i18nKey: 'watchMarket', icon: Eye,
      inProgress: (args, tr) => {
        if (args?.action === 'unwatch') return tr?.('unwatchingMarket') ?? 'stopping market watch...';
        if (args?.action === 'cancel') return tr?.('cancellingPriceTargets') ?? 'cancelling price targets...';
        // Targets stand apart from the watch, so a call that sets only targets
        // starts no watch, and one with neither only reads the state.
        const has = (key: string) => { const v = args?.[key]; return Array.isArray(v) && v.length > 0; };
        if (has('symbols')) return tr?.('watchingMarket') ?? 'starting market watch...';
        if (has('targets')) return tr?.('settingPriceTargets') ?? 'setting price targets...';
        return tr?.('checkingMarketWatch') ?? 'checking market watch...';
      },
      // A watch the agent started already has the Status tab, which shows the
      // prices live; a stop has only its record to show.
      liveInStatus: (args) => args?.action !== 'unwatch',
    },
    // SEC
    get_sec_filing: {
      displayName: 'SEC Filing', i18nKey: 'secFiling', icon: FileBarChart,
      inProgress: (args, tr) => (args?.symbol
        ? (tr?.('fetchingSymbolFiling', { symbol: args.symbol }) ?? `fetching ${args.symbol} filing...`)
        : (tr?.('fetchingFiling') ?? 'fetching filing...')),
    },
    // News and tickers
    get_entity_news:          { displayName: 'Entity News',          i18nKey: 'entityNews',          icon: Newspaper },
    search_tickers:           { displayName: 'Ticker Search',        i18nKey: 'tickerSearch',        icon: Search },
    // Fundamentals (MCP)
    get_financial_statements: { displayName: 'Financial Statements', i18nKey: 'financialStatements', icon: FileBarChart },
    get_financial_ratios:     { displayName: 'Financial Ratios',     i18nKey: 'financialRatios',     icon: FileBarChart },
    get_growth_metrics:       { displayName: 'Growth Metrics',       i18nKey: 'growthMetrics',       icon: TrendingUp },
    get_historical_valuation: { displayName: 'Valuation History',    i18nKey: 'valuationHistory',    icon: BarChart3 },
    // Price data (MCP)
    get_stock_data:           { displayName: 'Stock Data',           i18nKey: 'stockData',           icon: TrendingUp },
    get_asset_data:           { displayName: 'Asset Data',           i18nKey: 'assetData',           icon: TrendingUp },
    // Chart drawing: each acts on one chart instance. The two annotation tools
    // are retired; older threads still hold their calls, which keep these rows.
    draw_chart_annotation:    { displayName: 'Annotate Chart',       i18nKey: 'annotateChart',       icon: PenLine,  summary: chartInstance },
    manage_chart_annotations: { displayName: 'Manage Annotations',   i18nKey: 'manageAnnotations',   icon: Settings, summary: chartInstance },
    manage_chart_layers: {
      displayName: 'Manage Chart Layers', i18nKey: 'manageChartLayers', icon: Settings, summary: chartInstance,
      inProgress: (_args, tr) => tr?.('updatingChartLayers') ?? 'updating chart layers...',
    },
  },
};

export default chatTools;
