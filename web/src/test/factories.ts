import { DEFAULT_TRADING_LEVEL } from '@/lib/tradingPermission';
import type { CatalogServer, McpProbeResult, OrderAttempt } from '@/pages/ChatAgent/utils/api';

/**
 * Fixture builders for API shapes several suites need.
 *
 * `CatalogServer` had two of these, one per test file, agreeing on the type and
 * disagreeing on which of its optional fields a fixture sets. That is the drift
 * that matters: a new required field breaks one file and leaves the other
 * quietly building a shape the app never sees. The field list lives here; what a
 * particular suite's fixtures mean stays local to that suite.
 */

/** Every field of a catalog row, at its most ordinary. */
export function catalogServer(over: Partial<CatalogServer> = {}): CatalogServer {
  return {
    name: 'placeholder_server',
    transport: 'stdio',
    command: 'npx',
    args: [],
    url: null,
    env_refs: [],
    header_refs: [],
    env: {},
    headers: {},
    description: '',
    instruction: '',
    tool_exposure_mode: 'summary',
    discovery_uses_secrets: false,
    enabled: true,
    created_at: null,
    updated_at: null,
    plugin_name: null,
    plugin_enabled: null,
    probe_kicked_at: null,
    trading_permission: DEFAULT_TRADING_LEVEL,
    ...over,
  };
}

/** A remote row: the only kind that carries the OAuth connect lifecycle. */
export function httpCatalogServer(over: Partial<CatalogServer> = {}): CatalogServer {
  return catalogServer({
    name: 'remote_connector',
    transport: 'http',
    command: null,
    url: 'https://mcp.example.com/sse',
    ...over,
  });
}

/**
 * A row's projection of the host-side check. The catalog never carries the
 * tool list (only the add form's own check does), so `tools` stays empty here.
 */
export function catalogProbe(over: Partial<McpProbeResult> = {}): McpProbeResult {
  return {
    verdict: 'ok',
    tools: [],
    server_info: null,
    error: '',
    http_status: null,
    missing_secrets: [],
    probed_at: '2026-01-01T00:00:00Z',
    ...over,
  };
}

/** A paper order the broker filled, with every other field at its plainest. */
export function orderAttempt(over: Partial<OrderAttempt> = {}): OrderAttempt {
  return {
    attempt_id: '11111111-2222-4333-8444-555555555555',
    thread_id: '33333333-3333-4333-8333-333333333333',
    workspace_id: null,
    conversation_response_id: null,
    vendor: 'moomoo',
    server: 'moomoo',
    tool: 'sim_trade_input_order',
    action: 'place',
    mode: 'paper',
    account_ref: '1234567',
    asset_class: 'equity',
    order: {
      asset_class: 'equity',
      instrument: { kind: 'equity', symbol: 'AAPL', venue: 'US' },
      side: 'buy',
      qty: '12',
      order_type: 'limit',
      limit_price: '180.50',
      currency: 'USD',
    },
    status: 'filled',
    approval_required: true,
    decided_at: null,
    decision_message: null,
    executed_at: null,
    completed_at: null,
    vendor_order_id: '900104',
    filled_qty: null,
    avg_fill_price: null,
    fees: null,
    action_url: null,
    route: { market: '100' },
    failure: null,
    parent_attempt_id: null,
    created_at: '2026-09-09T06:51:19+00:00',
    updated_at: '2026-09-09T06:51:20+00:00',
    ...over,
  };
}
