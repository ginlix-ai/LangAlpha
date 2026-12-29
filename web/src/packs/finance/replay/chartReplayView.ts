import { createContext, useContext, useLayoutEffect, useSyncExternalStore } from 'react';
import type { ValueStore } from '@/lib/valueStore';
import { formatMoney } from '@/lib/bars/currencyDisplay';
import type { StockQuoteModel } from '@/pages/MarketView/hooks/useStockQuoteModel';

/**
 * What a chart in bar replay tells the controls its host built from the live
 * quote: the quote as of the playhead, to show in its place, and the words
 * that replace the session status. Null while the chart is live.
 */
export interface ChartReplayView {
  quote(live: StockQuoteModel): StockQuoteModel;
  status: string;
  /** The bar the chart stops at, its time of day too below a day (`2024-02-01 09:31`); null while there is none. */
  at: string | null;
  /** Changes when a header showing this view can change width. */
  shape: string;
  /** The bars past the playhead are drawn greyed ("Show future"), rather than hidden. */
  showFuture: boolean;
}

/**
 * The view as a store, since it moves with every bar a replay plays: only
 * what reads it re-renders, never the chart or its host. MarketChart provides
 * it around its toolbar slots, so the legend and any host action read it
 * without the host knowing the chart is replaying; a host that shows the
 * quote outside the chart (a header of its own, a capture) hands the chart
 * its own store (`replayView`) and provides it there too.
 */
export type ChartReplayViewStore = ValueStore<ChartReplayView | null>;

export const ChartReplayViewContext = createContext<ChartReplayViewStore | null>(null);

const NOTHING_TO_WATCH = () => () => {};
const NO_VIEW = () => null;

export function useChartReplayView(): ChartReplayView | null {
  const store = useContext(ChartReplayViewContext);
  return useSyncExternalStore(store ? store.subscribe : NOTHING_TO_WATCH, store ? store.get : NO_VIEW);
}

/**
 * Calls `measure` once the view's shape has changed, after what reads the
 * same store has re-rendered: a toolbar re-measures when a replayed header
 * can have changed width. Rendered apart from the chart, so a frame of
 * playback re-renders this and the legend, never the chart.
 */
export function ReplayShapeMeasure({ store, measure }: { store: ChartReplayViewStore; measure: () => void }): null {
  const shape = useSyncExternalStore(store.subscribe, () => store.get()?.shape ?? '');
  useLayoutEffect(() => { measure(); }, [measure, shape]);
  return null;
}

/** For the model: where a chart in replay stops, and whether the bars after it show greyed ("Show future") or not at all. */
export function replayStop(view: ChartReplayView): string {
  const after = view.showFuture ? 'the bars after it are drawn greyed out (Show future is on)' : 'the bars after it are hidden';
  return `Bar replay: the chart stops at ${view.at ?? 'a past bar'}; ${after}, and the figures here are as of that bar.`;
}

/**
 * A capture's lines on the quote as of a replay's bar, for the model. Null
 * while the chart is live. Pinned to en-US digits, as prompt text rather
 * than display.
 */
export function describeReplay(view: ChartReplayView | null, live: StockQuoteModel): string[] | null {
  if (!view) return null;
  const replayed = view.quote(live);
  const lines: string[] = [];
  if (replayed.fiftyTwoWeekHigh != null) lines.push(`52-week high: ${replayed.fiftyTwoWeekHigh}`);
  if (replayed.fiftyTwoWeekLow != null) lines.push(`52-week low: ${replayed.fiftyTwoWeekLow}`);
  if (replayed.price != null) {
    const code = replayed.currency;
    const upTo = replayed.places;
    const change = replayed.change != null && replayed.changePercent != null
      ? ` (${formatMoney(replayed.change, code, 'en-US', { signed: true, upTo })} / ${replayed.changePercent.toFixed(2)}%)`
      : '';
    lines.push(`Price at that bar: ${formatMoney(replayed.price, code, 'en-US', { upTo })}${change}`);
  }
  return lines;
}
