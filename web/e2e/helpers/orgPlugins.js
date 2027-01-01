/**
 * The Plugins page of a member who deploys for their organization: connectors
 * in every state, a skill two people keep and one asks about, and keys, under
 * names long enough to push a layout around.
 */
import { defaultResponses } from './mockResponses.js';

const NOW = '2026-12-29T08:00:00Z';
const LONG = 'internal_research_warehouse_and_filings_search_server';
const TEAMS = [{ id: 't1', name: 'Semis desk' }, { id: 't2', name: 'Global macro and rates strategy' }];

const server = (name, over = {}) => ({
  name, transport: 'http', command: null, args: [], url: `https://${name}.example.com/mcp`, env_refs: [], header_refs: [],
  env: {}, headers: {}, description: 'Reads and updates pages and databases, and searches every one shared with it.',
  instruction: '', tool_exposure_mode: 'summary', discovery_uses_secrets: false, enabled: true, oauth_status: 'connected',
  granted_capabilities: null, remembered_capabilities: null, tool_count: 14, probe: null, probe_kicked_at: null,
  created_at: NOW, updated_at: NOW, disabled_workspace_ids: [], enabled_in_new_workspaces: true, plugin_name: null, plugin_enabled: null, ...over,
});
const orgConnector = (id, name, over = {}) => ({
  id, name, description: 'Estimates, ownership and transcripts.', auth: 'shared', connection_status: null,
  disabled_workspace_ids: [], managed: true, discovery: 'ok', tool_count: 9, ...over,
});
const version = (v, over = {}) => ({
  version: v, note: v === 1 ? '' : 'Uses the new WACC sheet, and drops the peers that stopped reporting in dollars', publisher_name: 'Mia Chen',
  published_at: NOW, content_hash: `sha256:${v}`, file_count: 3, archive_bytes: 4096, live: false, draft: false, ...over,
});
const ITEM = {
  item_id: 'i-1', kind: 'skill', name: 'house-comps', description: 'Comparable companies, the house way', live_version: 3, draft_version: 4,
  last_version: 4, audience: { org: false, teams: [] }, reaches_me: true, maintainer: true, waiting: true, shadows_own: false, may_publish: true,
  live_note: 'Uses the new WACC sheet', live_published_at: NOW, updated_at: NOW,
};
const tool = (name) => ({
  name, description: 'Searches every page and database shared with the integration.', input_schema: {}, capability: null,
  binding: 'computer', binding_source: 'default', allowed: ['computer', 'direct', 'both'], approval: false,
});

const order = (i, name) => ({
  attempt_id: `00000000-0000-4000-8000-00000000000${i}`, thread_id: 't1', workspace_id: 'w1', turn_index: 0, conversation_response_id: null,
  vendor: 'moomoo', action: 'place', mode: i % 2 ? 'live' : 'paper', status: 'working', created_at: NOW, updated_at: NOW, asset_class: 'equity',
  order: {
    asset_class: 'equity', instrument: { kind: 'equity', symbol: name }, side: 'buy', qty: '120', order_type: 'limit', limit_price: '1180.50', currency: 'USD',
  },
});
const plan = (id, name, over = {}) => ({
  plan_id: id, name, reason: '', status: 'active', edited: false, asked_short: false, workspace_id: 'w1', thread_id: 't1', status_reason: null,
  expired: false, used_quantity: '60', used_value: '24000', decided_at: NOW, created_at: NOW, ...over,
  terms: {
    mode: 'live', sides: ['buy'], allow_short: false, asset_classes: ['equity'], symbols: ['TSM'], markets: null, max_buy_price: '400', min_sell_price: null,
    max_quantity: '100', max_value: null, currency: 'USD', brokerage: null, account: null, this_workspace_only: false, expires_at: null,
  },
});

export function orgPlugins({ locale = 'en-US' } = {}) {
  const prefs = defaultResponses['GET /users/me/preferences'];
  const user = { ...defaultResponses['GET /users/me'], user_id: 'u-1', organization: { id: 'org', name: 'Northwind Research', teams: TEAMS.map((team) => ({ ...team, role: 'admin' })) } };
  return {
    'GET /users/me': { ...user, user },
    'GET /users/me/preferences': {
      ...prefs, locale,
      other_preference: { ...prefs?.other_preference, onboarding: { version: 1, pageIntrosSeen: { plugins: 1 }, gettingStartedDoneAt: {} } },
    },
    'GET /features': { features: [{ key: 'org_library', label: '', description: '', enabled: true, gate: 'none', min_tier: null }], packs: ['finance'] },
    'GET /mcp/servers': {
      servers: [
        server('notion'),
        server('linear', { oauth_status: 'needs_reauth' }),
        server(LONG, { header_refs: ['RESEARCH_WAREHOUSE_TOKEN'] }),
        server('github', { enabled: false }),
      ],
      max_servers: 50,
    },
    'GET /mcp/builtin-servers': {
      servers: ['price_data', 'fundamentals'].map((name) => ({
        name, description: 'Historical prices and short sales.', transport: 'stdio', enabled: true, disabled_workspace_ids: [], enabled_in_new_workspaces: true,
      })),
    },
    'GET /mcp/org-connectors': {
      connectors: [
        orgConnector('oc1', 'factset'),
        orgConnector('oc2', 'sharepoint_research', { auth: 'member' }),
        orgConnector('oc3', 'snowflake', { auth: 'member', connection_status: 'needs_reauth' }),
      ],
    },
    'GET /mcp/brokerages': { brokerages: [] },
    'GET /orders': { items: ['TSM', 'NVDA', 'ASML', '00700'].map((name, i) => order(i, name)), next_cursor: null },
    'GET /orders/facets': { vendors: ['moomoo'], modes: ['live', 'paper'], asset_classes: ['equity'], handed_off: false },
    'GET /users/me/trading-permission': { level: 'plan_first', paper_level: 'autonomous', agreement_version: 1, agreed_at: null, updated_at: NOW },
    'GET /users/me/trading-plans': {
      items: [plan('p1', 'Build the advanced packaging position below $400'), plan('p2', '港股通资金流入时分批建仓', { status: 'paused' })],
    },
    'GET /mcp/servers/*/tools': {
      server_name: 'notion', status: 'connected', error: '', discovered_at: NOW,
      tools: ['search_pages', 'create_page', 'update_page_properties', 'query_database'].flatMap((name) => [tool(name), tool(`${name}_archive`), tool(`${name}_draft`)]),
    },
    'GET /mcp/vault/secrets': {
      secrets: ['RESEARCH_WAREHOUSE_TOKEN', 'A_VERY_LONG_SECRET_NAME_FOR_THE_PRICING_FEED_OF_THE_ASIA_DESK'].map((name) => ({
        user_vault_secret_id: name, name, description: '', masked_value: 'sk-…a1b2', created_at: NOW, updated_at: NOW,
      })),
      remaining_slots: 48,
    },
    'GET /mcp/vault/blueprints': { blueprints: [], remaining_slots: 48 },
    'GET /plugins': { plugins: [], max_plugins: 50, remaining_slots: 50 },
    'GET /skills': { skills: [] },
    'GET /marketplace': { configured: true, name: 'Catalog', description: null, url: null, vocabulary: { assets: [], regions: [], data: [] }, entries: [] },
    'GET /org-catalog/items': { items: [ITEM], can_publish: true, deployer: { org: true, teams: TEAMS } },
    'GET /org-catalog/items/*': {
      ...ITEM,
      versions: [version(4, { draft: true }), version(3, { live: true }), version(2), version(1)],
      maintainers: [{ user_id: 'u1', name: 'Mia Chen', email: 'mia@northwind.example' }, { user_id: 'u2', name: 'Ada Park', email: 'ada@northwind.example' }],
      requests: [{ request_id: 'r1', org: false, teams: [TEAMS[0]], note: 'Everyone on the desk already uses it.', requested_by_name: 'Mia Chen', requested_at: NOW }],
      rights: { publish: true, deploy_org: true, deploy_teams: TEAMS, manage_maintainers: true },
    },
    'GET /org-catalog/items/*/events': { events: [] },
  };
}
