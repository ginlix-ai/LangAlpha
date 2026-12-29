/**
 * A self-contained replica of the MarketView chart — the candlestick / MA /
 * volume / RSI chart with the ticker legend in its toolbar — wired with its
 * own market-data websocket and REST data (the chart reads its layers itself).
 *
 * Drop it anywhere outside the MarketView page (e.g. the chat's chart tab) to
 * show the *same* chart the user sees on MarketView, including the agent's
 * chart layers. It mirrors the data wiring of ``MarketView``'s desktop
 * left panel; it's read-only (no chat capture, no watchlist), but interval
 * switching works in place. Provides its own ``MarketDataWSProvider`` so it
 * can live on any page.
 *
 * It is sized for a host that keeps its height for the chart: the ticker
 * legend and the host's actions ride the chart's toolbar row, the day's
 * figures a thin row beneath, the host frames the chart as a card, bars pack
 * across the width, our chart only, and no company overview, whose
 * full-height sheet has no room beside a narrow chart.
 */

import React, { useCallback, useEffect, useState } from 'react';
import type { StockSearchHit } from '@/lib/marketUtils';
import type { Freshness } from '@/types/market';
import { displayOverrideFromHit, type SymbolDisplayOverride } from '@/lib/displayName';
import { displaySpelling } from '@/lib/bars/exchanges';

import MarketChart, { type ChartSnapshot, type MarketChartHandle } from './MarketChart';
import { captureLayout } from '@/packs/finance/chartCapture/captureChart';
import { LayoutSurface } from '@/packs/finance/marketLayouts/LayoutSurface';
import { LayoutPicker } from '@/packs/finance/marketLayouts/LayoutPicker';
import { useLayoutLibrary, type Library } from '@/packs/finance/marketLayouts/useMarketLayouts';
import type { ChartCommentsHost } from '@/packs/finance/chartComments/ChartComments';
import type { ReplayRequest } from '@/packs/finance/replay/useChartReplay';
import { MarketDataWSProvider, useMarketDataWSContext } from '../contexts/MarketDataWSContext';
import { useStockData } from '../hooks/useStockData';
import { useStockQuoteModel } from '../hooks/useStockQuoteModel';
import { useChartLegendSlots } from '../hooks/useChartLegendSlots';

interface LayoutTab {
  spec: { layoutId?: string };
  select: (id?: string) => void;
}

/** What is on screen on a surface: the picture, and what it shows in words. */
export interface SurfaceSnapshot extends ChartSnapshot {
  /** The layout's name, on one. It has no span: each of its panes has its own. */
  layout?: string;
  /** Its panes' intervals. */
  timeframes?: string[];
}

interface MarketChartSurfaceProps {
  /** Takes a picture of the surface as it is; null while it shows no chart, and it rejects where one cannot be drawn. */
  snapshotRef?: React.Ref<() => Promise<SurfaceSnapshot | null>>;
  layoutTab?: LayoutTab;
  symbol: string;
  /** Initial chart interval (e.g. '1day'); switchable in place via the toolbar. */
  timeframe?: string;
  /** Workspace whose agent chart layers to show. */
  workspaceId?: string | null;
  /** Follow the toolbar's interval switch, so a host can remember where the chart was left. */
  onIntervalChange?: (interval: string) => void;
  /** Lets the legend's ticker be changed in place; the host decides what that means. */
  onSwitchSymbol?: (symbol: string, hit?: StockSearchHit) => void;
  /** A host's own buttons. They land in the chart's toolbar row, so a host
   *  passes toolbar-sized icon buttons there (`ChartToolButton`). */
  headerActions?: React.ReactNode;
  /** The owner's comments on the chart, for a host that keeps and sends them. */
  comments?: ChartCommentsHost | null;
  /** An account to replay on the chart (`MarketChart`'s `replay`). A layout draws no replay, so one asked for shows the chart. */
  replay?: ReplayRequest | null;
  /** The host shows the surface (`MarketChart`'s `active`); false while it is kept mounted out of sight. */
  active?: boolean;
  /** Drawn among a page's own content (`MarketChart`'s `embedded`). */
  embedded?: boolean;
}

/** The chart sits as a card inset on the panel's own page ground, not a
 *  gray well, so the panel reads as one surface; the host draws the card
 *  edge, this is the gutter around it. */
const PADDING = '8px 10px 10px';

function MarketChartSurfaceInner({
  symbol,
  timeframe = '1day',
  workspaceId,
  onIntervalChange,
  onSwitchSymbol,
  headerActions,
  comments = null,
  replay = null,
  active = true,
  embedded = false,
  library,
  layoutTab,
  snapshotRef,
}: MarketChartSurfaceProps & { library?: Library }): React.ReactElement {
  const {
    prices: wsPrices,
    connectionStatus: wsStatus,
    dataLevel: wsDataLevel,
    subscribe: wsSubscribe,
    unsubscribe: wsUnsubscribe,
  } = useMarketDataWSContext();

  const captureRef = React.useRef<HTMLDivElement>(null);
  const contextRef = React.useRef<(() => string) | null>(null);
  const chartRef = React.useRef<MarketChartHandle>(null);
  const onLayout = !!library?.keyId && !!layoutTab && !replay;
  const layoutName = library?.layout?.name;
  React.useImperativeHandle(snapshotRef, () => async () => {
    if (!onLayout) return await chartRef.current?.snapshot() ?? null;
    if (!captureRef.current) return null;
    return { ...await captureLayout(captureRef.current, () => contextRef.current?.()), layout: layoutName };
  }, [onLayout, layoutName]);
  const trail = library ? <><LayoutPicker library={library} />{headerActions}</> : headerActions;
  const [selectedInterval, setSelectedInterval] = useState<string>(timeframe);
  // The tab owns the timeframe: a card opened at 1min onto a tab showing 1day
  // moves the chart. User changes flow back through `onIntervalChange`, and the
  // guard keeps a chart that downgraded a prop it cannot show from looping.
  useEffect(() => {
    setSelectedInterval((cur) => (cur === timeframe ? cur : timeframe));
  }, [timeframe]);
  const [chartMeta, setChartMeta] = useState<Record<string, unknown> | null>(null);
  // Venue phase from the chart's bars responses, the way the MarketView page
  // reads it; the chart resets it to null on a symbol switch.
  const [marketPhase, setMarketPhase] = useState<string | null>(null);
  const wsHasData = wsPrices.has(symbol);

  const {
    stockInfo,
    realTimePrice,
    snapshotData,
    overviewData,
    overlayData,
    marketStatus,
  } = useStockData(symbol);

  // Subscribe to the live feed for this symbol.
  useEffect(() => {
    if (!symbol) return;
    wsSubscribe([symbol]);
    return () => wsUnsubscribe([symbol]);
  }, [symbol, wsSubscribe, wsUnsubscribe]);

  const handleIntervalChange = useCallback((interval: string) => {
    setSelectedInterval(interval);
    onIntervalChange?.(interval);
  }, [onIntervalChange]);

  const handleStockMeta = useCallback((meta: unknown) => {
    setChartMeta(meta as Record<string, unknown> | null);
  }, []);

  // The legend's pick names the company before its quote lands, the way the
  // MarketView page does; it is kept only while the symbol it named is up.
  const [picked, setPicked] = useState<{ symbol: string; display: SymbolDisplayOverride } | null>(null);
  const handleSwitchSymbol = useCallback((next: string, hit?: StockSearchHit) => {
    setPicked(hit ? { symbol: displaySpelling(next), display: displayOverrideFromHit(hit) } : null);
    onSwitchSymbol?.(next, hit);
  }, [onSwitchSymbol]);

  // useStockData returns only the rows of the symbol on screen, so on an
  // in-place switch the legend renders dashes until the new quote lands.
  // Prefer the live WS price; fall back to REST.
  const displayPrice = wsPrices.get(symbol) || realTimePrice;
  const displayOverride = picked && picked.symbol === symbol.trim().toUpperCase() ? picked.display : null;
  const quote = overviewData?.quote || null;
  // The chart's own bars, measured apart from the quote: the legend shows both.
  const [chartFreshness, setChartFreshness] = useState<Freshness | null>(null);

  // Derived once; the two strips only print it.
  const q = useStockQuoteModel({
    symbol,
    stockInfo,
    realTimePrice: displayPrice,
    quoteData: quote,
    snapshot: snapshotData,
    marketStatus,
    wsStatus,
    wsHasData,
    marketPhase: library?.keyId ? null : marketPhase,
    displayOverride,
  });
  // The same toolbar slots the MarketView page mounts.
  const legend = useChartLegendSlots({
    symbol,
    quote: q,
    onSwitchSymbol: handleSwitchSymbol,
    source: { wsStatus, wsHasData, wsDataLevel, barFeeds: library?.barFeeds, chartFreshness: library?.keyId ? null : chartFreshness },
  });

  return (
    <div
      style={{
        display: 'flex',
        flexDirection: 'column',
        height: '100%',
        minHeight: 0,
        overflow: 'hidden',
        background: 'var(--color-bg-page)',
      }}
    >
      <div style={{ position: 'relative', flex: 1, minHeight: 0, display: 'flex', padding: PADDING }}>
        {library && onLayout ? (
          <LayoutSurface library={library} symbol={symbol} contextRef={contextRef} captureRef={captureRef}
            lead={legend.toolbarLead} trail={trail} stats={legend.toolbarSubrow} />
        ) : <MarketChart
          ref={chartRef}
          symbol={symbol}
          interval={selectedInterval}
          workspaceId={workspaceId ?? null}
          onIntervalChange={handleIntervalChange}
          onStockMeta={handleStockMeta}
          onMarketPhase={setMarketPhase}
          onChartFreshness={setChartFreshness}
          quoteData={quote}
          earningsData={overviewData?.earningsSurprises || null}
          overlayData={overlayData as Record<string, unknown> | null}
          stockMeta={chartMeta}
          snapshot={snapshotData}
          liveTick={wsPrices.get(symbol)?.barData || null}
          wsStatus={wsStatus}
          marketStatus={marketStatus}
          defaultView="fill"
          comments={comments}
          toolbarLead={legend.toolbarLead}
          toolbarLeadKey={legend.toolbarLeadKey}
          measureToolbarLead={legend.measureToolbarLead}
          toolbarTrail={trail}
          toolbarSubrow={legend.toolbarSubrow}
          replay={replay}
          active={active}
          embedded={embedded}
        />}
      </div>
    </div>
  );
}

function TabSurface({ layoutTab, ...props }: MarketChartSurfaceProps & { layoutTab: LayoutTab }) {
  const library = useLayoutLibrary(layoutTab.spec.layoutId ?? null, layoutTab.select, layoutTab.spec, props.symbol);
  return <MarketChartSurfaceInner {...props} library={library} layoutTab={layoutTab} />;
}

export function MarketChartSurface(props: MarketChartSurfaceProps): React.ReactElement {
  return (
    <MarketDataWSProvider>
      {props.layoutTab ? <TabSurface {...props} layoutTab={props.layoutTab} /> : <MarketChartSurfaceInner {...props} />}
    </MarketDataWSProvider>
  );
}

export default MarketChartSurface;
