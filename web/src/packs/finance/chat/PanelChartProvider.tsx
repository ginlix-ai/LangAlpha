import { useEffect } from 'react';
import { ChartComposerContext } from '@/components/chart/chartComposer';
import type { ChatViewProviderProps } from '@/packs/slots/chatView';
import { usePanelChart } from './usePanelChart';

/**
 * The thread's chart composer around its chat view: every send carries what
 * the charts in its panel show (`chart_views`), so the agent's snapshot
 * paints the same view.
 */
export function PanelChartProvider({ composer: chatInputRef, sendContext, children }: ChatViewProviderProps) {
  const { composer } = usePanelChart(chatInputRef);
  useEffect(() => sendContext.register(() => {
    const views = composer.collectViews();
    return views.length > 0 ? { chart_views: views } : {};
  }), [sendContext, composer]);
  return <ChartComposerContext value={composer}>{children}</ChartComposerContext>;
}
