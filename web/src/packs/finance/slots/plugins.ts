import type { PluginsPart } from '@/packs/slots/plugins';
import { OrderApprovalSwitches } from '../plugins/OrderApprovalSwitches';
import { OrderToolBadge } from '../plugins/OrderToolBadge';
import { TradingPermissionBlock } from '../plugins/TradingPermissionBlock';

const plugins: PluginsPart = {
  toolBadges: [{ key: 'orderMode', Badge: OrderToolBadge }],
  serverSwitches: [{ key: 'orderApproval', Switches: OrderApprovalSwitches }],
  blocks: { brokeragesAside: TradingPermissionBlock },
};

export default plugins;
