import type { ChatStreamPart } from '@/packs/slots/chatStream';
import { applyChartLayerEvent, invalidateReportedLayers } from '@/pages/MarketView/utils/chartLayerCache';
import type { ChartLayerArtifactPayload } from '@/pages/MarketView/types/chartLayer';

const chatStream: ChatStreamPart = {
  // The watch's chip and the Status panel re-read the watched symbols the call changed.
  refreshOnResult: { watch_market: 'refreshMarketWatch' },
  artifacts: {
    // A stored layer goes straight to the charts' cache; the transcript's card
    // comes from its call's result.
    chart_layer: (payload, { queryClient, replay }) => {
      void applyChartLayerEvent(queryClient, payload as ChartLayerArtifactPayload | undefined, { replay });
    },
  },
  // Layers a command published after its hand-off came with no stream.
  reported: (source, queryClient) => invalidateReportedLayers(queryClient, source.chart_layers),
};

export default chatStream;
