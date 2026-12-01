import { OrderModeBadge } from '@/components/orders/OrderModeBadge';
import type { McpToolSummary } from '@/pages/ChatAgent/utils/api';

/** The kind of order an order tool acts on. */
export function OrderToolBadge({ tool }: { tool: McpToolSummary }) {
  return <OrderModeBadge mode={tool.order?.mode} />;
}
