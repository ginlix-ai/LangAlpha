import type { ChartView } from '@/pages/MarketView/types/chartView';
import type { PublishedLayer } from '@/pages/MarketView/types/chartLayer';
import type { OrderProposal } from '@/types/sse';
import type { TradingPlan } from './tradingPlans/types';
import type { ThreadQuote } from './chat/threadQuotesContext';
import type { WakeupOrder, WakeupPrice } from './wakeups/types';
import type { PriceFormFields, PriceTriggerConfig } from './automations/types';
import type { ReplayFeed } from './replay/replayFeed';
import type { ChartAsk } from './chat/chartTabKind';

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

  interface PackApprovalFields {
    /** The order this call would place, for the card that asks about the
     *  trade. Null for a call that places none. */
    order?: OrderProposal | null;
    /** The trading plan this call puts to the user. Null for any other call. */
    tradingPlan?: TradingPlan | null;
  }

  interface PackThreadReadings {
    /** The thread's quotes by symbol, which the watch chip draws. */
    quotes?: Readonly<Record<string, ThreadQuote>>;
    /** The price a price wakeup's distance is read at, which follows its
     *  ticker closer than the listing; null for the monitor's own reading. */
    wakeupPrice?(symbol: string): number | null;
  }

  interface PackTabFeeds {
    /** An account the chart tab replays. */
    chart: ReplayFeed;
  }

  interface PackTabAsks {
    /** A market chart, live or replaying an account a source serves. */
    chart: ChartAsk;
  }

  interface PackWakeupKinds {
    price: true;
    order: true;
  }

  interface PackAutomationTriggers {
    price: PriceTriggerConfig;
  }

  interface PackAutomationFormFields extends PriceFormFields {}

  interface PackWakeupFields {
    /** What a `price` wakeup waits on; null on any other kind. */
    price?: WakeupPrice | null;
    /** The order an `order` wakeup reports on; null on any other kind. */
    order?: WakeupOrder | null;
  }
}

export {};
