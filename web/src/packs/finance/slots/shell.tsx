import { useMemo } from 'react';
import { ChartCandlestick, LayoutDashboard } from 'lucide-react';
import { withCopy } from '@/i18n';
import { useHasAnyOrder, useOrdersVisible } from '@/hooks/useOrdersVisible';
import { useSettledServerPacks } from '@/hooks/useServerPacks';
import { draftKeys } from '@/lib/composerDrafts';
import { ordersHref } from '../ordersHref';
import { SAVED_DASHBOARDS_KEY } from '@/lib/dashboards/savedKey';
import { clearAllMarketThreadsForWorkspace } from '@/pages/MarketView/utils/threadPointers';
import type { PackGates, ShellPart } from '@/packs/slots/shell';
import { LOADING_WALL } from '../shell/loadingWall';

/**
 * Orders is offered when a broker is connected or the ledger holds an order
 * from before; someone with neither is spared an entry into an empty list.
 * Asked only once the server is known to run finance, since it has no such
 * routes otherwise.
 */
function useFinanceGates(): PackGates {
  const runsFinance = useSettledServerPacks()?.has('finance') === true;
  const orders = useOrdersVisible(runsFinance);
  const orderHistory = useHasAnyOrder(runsFinance);
  return useMemo(() => ({ orders, orderHistory }), [orders, orderHistory]);
}

const shell: ShellPart = {
  feedEvents: {
    'finance.layout_capture': event => {
      window.dispatchEvent(new CustomEvent('finance.layout_capture', { detail: event }));
    },
  },
  routes: [
    {
      section: 'dashboard',
      paths: ['/dashboard'],
      load: withCopy(() => import('../../../pages/Dashboard/Dashboard'), [
        'automation', 'chatView', 'computers', 'customDashboard', 'dashboard', 'filePanel', 'marketView', 'models', 'org', 'settings', 'welcome', 'workspaces',
      ]),
      warm: 'start',
    },
    {
      section: 'market',
      paths: ['/market'],
      load: withCopy(() => import('../../../pages/MarketView/MarketView'), [
        'automation', 'bots', 'chatView', 'computers', 'customDashboard', 'dashboard', 'filePanel', 'marketView', 'mcp', 'models', 'orders', 'org', 'pageViewer', 'plugins', 'settings', 'toolArtifact', 'tradingPlans', 'workspaces',
      ]),
      warm: { after: 'chat' },
    },
    {
      section: 'orders',
      paths: ['/orders'],
      load: () => import('../../../pages/Orders/OrdersRedirect'),
      motion: false,
    },
    {
      section: 'news',
      paths: ['/news/:id'],
      load: () => import('../../../pages/Detail/NewsDetailPage'),
      // Animates nothing, so it skips the framer download (see lib/lazyWithMotion).
      motion: false,
      warm: { after: 'settings' },
    },
  ],
  nav: [
    {
      key: '/dashboard', icon: LayoutDashboard, labelKey: 'sidebar.dashboard', match: 'exact-or-sub',
      draftKey: draftKeys.dashboard, place: 'start',
    },
    {
      key: '/market', icon: ChartCandlestick, labelKey: 'sidebar.marketView', match: 'exact-or-sub',
      draftKey: draftKeys.market, place: { after: '/chat' },
    },
  ],
  menuCommands: {
    'go-market': { route: '/market' },
    'go-orders': { route: ordersHref(), gate: 'orders' },
  },
  opening: '/dashboard',
  useGates: useFinanceGates,
  // Market View keeps the thread it last showed for each ticker of a workspace.
  forgetWorkspace: clearAllMarketThreadsForWorkspace,
  // The saved dashboards are the only record of which pages the server keeps
  // a copy of: cleared, each would go on being kept with no way to remove it.
  keptOnPreferenceReset: [SAVED_DASHBOARDS_KEY],
  loadingWall: LOADING_WALL,
};

export default shell;
