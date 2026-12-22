import { lazy } from 'react';
import { withCopy } from '@/i18n';
import { ORDERS_VIEW } from '../ordersHref';
import type { PluginsPart } from '@/packs/slots/plugins';
import { OrderApprovalSwitches } from '../plugins/OrderApprovalSwitches';
import { OrderToolBadge } from '../plugins/OrderToolBadge';
import { TradingPermissionBlock } from '../plugins/TradingPermissionBlock';

const plugins: PluginsPart = {
  toolBadges: [{ key: 'orderMode', Badge: OrderToolBadge }],
  serverSwitches: [{ key: 'orderApproval', Switches: OrderApprovalSwitches }],
  blocks: { brokeragesAside: TradingPermissionBlock },
  brokerageTabs: [{
    id: ORDERS_VIEW,
    labelKey: 'plugins:brokerages.orders',
    Body: lazy(withCopy(() => import('../../../pages/Orders/Orders'), ['orders', 'toolArtifact'])),
    gate: 'orders',
    landsOn: 'orderHistory',
  }],
};

export default plugins;
