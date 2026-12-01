import type { ChartView } from '@/pages/MarketView/types/chartView';

declare module '@/packs/wire' {
  interface PackRequestContext {
    /** What the charts beside the composer show, for the agent's snapshots. */
    chart_views?: ChartView[];
  }
}

export {};
