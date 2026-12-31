import type { ChatStreamPart } from '@/packs/slots/chatStream';
import { applyChartLayerEvent, invalidateReportedLayers } from '@/pages/MarketView/utils/chartLayerCache';
import type { ChartLayerArtifactPayload } from '@/pages/MarketView/types/chartLayer';
import type { TradingPlan } from '../tradingPlans/types';

const chatStream: ChatStreamPart = {
  // The watch's chip and the Status panel re-read the watched symbols the call changed.
  refreshOnResult: { watch_market: 'refreshMarketWatch' },
  // Placing an order sets the wakeup that reports how it ends, which changes
  // the pending list as much as a schedule_wakeup call does.
  refreshOnArtifact: { order_wakeup: 'refreshWakeups' },
  artifacts: {
    // A stored layer goes straight to the charts' cache; the transcript's card
    // comes from its call's result.
    chart_layer: (payload, { queryClient, replay }) => {
      void applyChartLayerEvent(queryClient, payload as ChartLayerArtifactPayload | undefined, { replay });
    },
  },
  // Layers a command published after its hand-off came with no stream.
  reported: (source, queryClient) => invalidateReportedLayers(queryClient, source.chart_layers),
  // Null for a call that places no order or proposes no plan, so every card carries both.
  approvalFields: (request) => ({
    order: request.order ?? null,
    tradingPlan: (request as { trading_plan?: TradingPlan }).trading_plan ?? null,
  }),
  // The order gate's interrupt, a plan's included, and an order request whatever it is named.
  claimsInterrupt: (kind, request) => kind === 'order_approval' || !!request?.order,
};

export default chatStream;
