import type { ChartView } from '@/pages/MarketView/types/chartView';
import type { PublishedLayer } from '@/pages/MarketView/types/chartLayer';
import type { ThreadQuote } from './chat/threadQuotesContext';

declare module '@/packs/wire' {
  interface PackRequestContext {
    /** What the charts beside the composer show, for the agent's snapshots. */
    chart_views?: ChartView[];
  }

  interface PackCommandReport {
    /** The chart layers the command published after it was handed off,
     *  which an inline call's result lists as its own. */
    chart_layers?: PublishedLayer[] | null;
  }

  interface PackCommandReportProvenance {
    /** The chart layers it published in the background, drawn under its
     *  line as the cards an inline call's are. Absent when none. */
    chartLayers?: PublishedLayer[];
  }

  interface PackThreadReadings {
    /** The thread's quotes by symbol, which the watch chip draws. */
    quotes?: Readonly<Record<string, ThreadQuote>>;
  }
}

export {};
