import { CHART_SURFACE_MIN_WIDTH } from '@/pages/MarketView/components/chartSurfaceLayout';
import { buildMarketViewUrl } from '@/pages/MarketView/utils/marketRoute';
import type { PackTabView } from '@/packs/slots/filePanel';
import type { ChartAsk } from './chartTabKind';
import { readTypedTicker } from '@/lib/marketUtils';

/**
 * How the chat lays out a chart tab: as wide as a running app, never narrower
 * than the surface's floor, below which its toolbar collides, and taking the
 * sideways drag itself, since a chart pans with it. Where there is no tab
 * strip (a phone), and from the tab, a chart opens on the market page instead,
 * with a way back to the chat; a thread lives in one workspace, so a
 * sibling's chart opens on no thread.
 */
export const chartTabView: PackTabView<ChartAsk> = {
  width: 'surface',
  minWidth: CHART_SURFACE_MIN_WIDTH,
  pans: true,
  askFromRoute(route) {
    if (!route.startsWith('/market?')) return null;
    const params = new URL(route, window.location.origin).searchParams;
    const layoutId = params.get('layout');
    const symbol = readTypedTicker(params.get('symbol') ?? '');
    if (!symbol || !layoutId || params.has('tf') || params.has('comment') || params.has('ws') || params.has('thread')) return null;
    return { symbol, layoutId };
  },
  page(ask, from) {
    const here = !ask.workspaceId || ask.workspaceId === from.workspaceId;
    return buildMarketViewUrl({
      symbol: ask.symbol,
      timeframe: ask.timeframe,
      layoutId: ask.layoutId,
      workspaceId: ask.workspaceId ?? from.workspaceId,
      threadId: here ? from.threadId : null,
      returnTo: from.returnTo,
      commentId: from.commentId,
    });
  },
  // The card names the owner's workspace, whose drawings and events a share
  // does not reach, so a share opens the chart prices only. Market data is
  // served per account, so a signed-out reader is told why instead.
  share: {
    ask: ({ symbol, timeframe }) => ({ symbol, timeframe }),
    signedOut: 'filePanel:share.signInForChart',
  },
};
