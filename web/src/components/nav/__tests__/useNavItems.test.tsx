import { describe, it, expect, vi, beforeEach } from 'vitest';
import { renderHook } from '@testing-library/react';
import { queryKeys } from '@/lib/queryKeys';
import { httpCatalogServer } from '@/test/factories';
import type { CatalogServer } from '@/pages/ChatAgent/utils/api';
import type { Brokerage } from '@/pages/Plugins/brokerages';
import { NAV_ITEMS } from '../navItems';
import { useNavItems, useShellGates } from '../useNavItems';

/**
 * Which primary nav items get drawn, and whether the user's orders are worth
 * offering at all: someone who has connected no broker is spared a way into a
 * list that can only ever be empty for them.
 *
 * The gate runs for real here -- only the queries behind it are stubbed, by key --
 * because the interesting part is which catalog row counts as a connected
 * broker, not the filter that reads the boolean.
 */

const MOOMOO: Brokerage = {
  name: 'moomoo',
  label: 'moomoo',
  url: 'https://mcp.moomoo.com/mcp',
  site: 'moomoo.com',
  description: 'Balances, positions, and order placement.',
  native_callback_only: false,
  exclusive_connection: false,
  capabilities: [
    { key: 'market_data', tone: 'neutral' },
    { key: 'trading', tone: 'danger', rung: true },
  ],
};

let shipped: Brokerage[] | undefined;
let servers: CatalogServer[] | undefined;
/** How many ledger rows the one-row probe finds; `undefined` is still in flight. */
let ledgerRows: number | undefined;
/** The flags as `/users/me/features` lists them; `undefined` is still in flight. */
let features: { key: string; enabled: boolean }[] | undefined;

/** What the shared cache holds for each query the gate asks. */
function cached(queryKey: readonly unknown[]) {
  const key = JSON.stringify(queryKey);
  if (key === JSON.stringify(queryKeys.brokerages.list())) return shipped;
  if (key === JSON.stringify(queryKeys.mcp.catalog())) {
    return servers && { servers, max_servers: 50 };
  }
  if (key === JSON.stringify(queryKeys.orders.any())) {
    return ledgerRows === undefined ? undefined : { items: Array(ledgerRows).fill({}), next_cursor: null };
  }
  if (key === JSON.stringify(queryKeys.features.list())) return features;
  throw new Error(`the nav gate asked an unexpected query: ${key}`);
}

vi.mock('@tanstack/react-query', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@tanstack/react-query')>()),
  useQuery: ({ queryKey }: { queryKey: readonly unknown[] }) => ({ data: cached(queryKey) }),
}));

function keys() {
  return renderHook(() => useNavItems()).result.current.map((item) => item.key);
}

/** What the Brokerages section and the desktop menu read before they offer the user's orders. */
function ordersOffered() {
  return renderHook(() => useShellGates()).result.current.finance?.orders === true;
}

beforeEach(() => {
  shipped = [MOOMOO];
  servers = [];
  ledgerRows = 0;
  features = [];
});

describe('the primary nav', () => {
  it('draws every ungated item whatever the gate answers', () => {
    const ungated = NAV_ITEMS.filter((item) => !item.requires && !item.gate).map((item) => item.key);
    expect(keys()).toEqual(ungated);
    servers = [httpCatalogServer({ url: MOOMOO.url, oauth_status: 'connected' })];
    expect(keys()).toEqual(expect.arrayContaining(ungated));
  });

  it('draws every item in its declared place once its feature is on, and none for orders', () => {
    servers = [httpCatalogServer({ name: 'moomoo', url: MOOMOO.url, oauth_status: 'connected' })];
    features = [{ key: 'org_library', enabled: true }, { key: 'drive', enabled: true }];
    expect(keys()).toEqual(NAV_ITEMS.map((item) => item.key));
    // They live under Plugins → Brokerages.
    expect(keys()).not.toContain('/orders');
  });

  it('shows the Drive only where its feature is on', () => {
    expect(keys()).not.toContain('/drive');
    features = undefined;
    expect(keys()).not.toContain('/drive');
    features = [{ key: 'org_library', enabled: true }];
    expect(keys()).not.toContain('/drive');
    features = [{ key: 'drive', enabled: true }];
    expect(keys()).toContain('/drive');
  });

  it('draws no item of its own for the knowledge bases, which the Drive holds', () => {
    features = [{ key: 'org_library', enabled: true }, { key: 'drive', enabled: true }];
    expect(keys()).not.toContain('/knowledge');
  });
});

describe('whether orders are offered', () => {
  it('holds orders back while the answer is still in flight', () => {
    servers = undefined;
    expect(ordersOffered()).toBe(false);
    servers = [httpCatalogServer({ url: MOOMOO.url, oauth_status: 'connected' })];
    shipped = undefined;
    expect(ordersOffered()).toBe(false);
  });

  it('holds orders back when the user has connected nothing and placed nothing', () => {
    expect(ordersOffered()).toBe(false);
  });

  it('offers orders for a ledger with history and no broker left', () => {
    ledgerRows = 1;
    expect(ordersOffered()).toBe(true);
    // The broker answer is not even needed once the ledger has said yes.
    servers = undefined;
    shipped = undefined;
    expect(ordersOffered()).toBe(true);
  });

  it('offers orders for a connected broker before the ledger has answered', () => {
    ledgerRows = undefined;
    servers = [httpCatalogServer({ url: MOOMOO.url, oauth_status: 'connected' })];
    expect(ordersOffered()).toBe(true);
  });

  it('holds orders back while only the ledger is still in flight and no broker is connected', () => {
    ledgerRows = undefined;
    expect(ordersOffered()).toBe(false);
  });

  it('does not count a connection that is not live', () => {
    for (const status of ['needs_reauth', 'revoked', 'refresh_ambiguous'] as const) {
      servers = [httpCatalogServer({ url: MOOMOO.url, oauth_status: status })];
      expect(ordersOffered()).toBe(false);
    }
    // Nor an added-but-never-connected row, which carries no status at all.
    servers = [httpCatalogServer({ url: MOOMOO.url })];
    expect(ordersOffered()).toBe(false);
  });

  it('does not count an ordinary connected server', () => {
    servers = [httpCatalogServer({ name: 'notion', oauth_status: 'connected' })];
    expect(ordersOffered()).toBe(false);
  });

  it('does not count a row the user pointed at another address', () => {
    // Same name, somewhere else: the address is what makes it the broker, the
    // same join the Plugins page uses to decide whose terms a row is under.
    servers = [
      httpCatalogServer({
        name: 'moomoo',
        url: 'https://mcp.example.com/mcp',
        oauth_status: 'connected',
      }),
    ];
    expect(ordersOffered()).toBe(false);
  });
});
