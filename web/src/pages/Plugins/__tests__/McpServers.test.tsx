import { describe, it, expect, vi, beforeEach, afterAll } from 'vitest';
import { cleanup, screen, fireEvent, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import React from 'react';
import { useSearchParams } from 'react-router';
import { renderWithProviders } from '@/test/utils';
import type { CatalogServer, CatalogServerList, OrgConnector } from '@/pages/ChatAgent/utils/api';
// Aliased rather than wrapped: the field list is shared, the name this file
// already calls it by is not worth churning 21 call sites over.
import {
  catalogProbe,
  catalogServer as makeCatalogServer,
  httpCatalogServer,
} from '@/test/factories';
import { PROBE_KICK_WINDOW_MS } from '@/pages/ChatAgent/components/mcp/mcpState';

/**
 * The Plugins → Connectors section, Yours view. Every mutation here is fire-and-report: the
 * page has no inline error region for them, so a rejected promise that isn't
 * turned into a toast is a silent failure the user reads as success. These
 * tests pin one path per handler, both directions.
 */

// ---------------------------------------------------------------------------
// Mocks — drive the catalog + every mutation outcome from the hook boundary.
// ---------------------------------------------------------------------------

const mutateAsync = {
  create: vi.fn(),
  update: vi.fn(),
  del: vi.fn(),
  toggle: vi.fn(),
  import: vi.fn(),
  disconnect: vi.fn(),
  refresh: vi.fn(),
  createSecret: vi.fn(),
};

let catalogData: CatalogServerList | undefined;
let catalogError: Error | null = null;
// `undefined` is the query with no answer at all -- in flight, or asked and
// failed -- which React Query reports alongside an error only until one lands.
// An array with an error beside it is the third state and a real one: a refetch
// that failed over an answer the query still holds.
let brokerages: unknown[] | undefined = [];
let brokeragesError: Error | null = null;
const refetchBrokerages = vi.fn();
const refetchBuiltins = vi.fn();
const refetchCatalog = vi.fn();
let builtinError: Error | null = null;
let orgConnectors: OrgConnector[] | undefined;
let orgRead = { isLoading: false, isFetched: true };
let user: Record<string, unknown> | undefined;
let catalogLoading = false;
let deletePending = false;

vi.mock('@/hooks/useMcpServers', () => ({
  useMcpCatalog: () => ({
    data: catalogData,
    isLoading: catalogLoading,
    error: catalogError,
    refetch: refetchCatalog,
  }),
  useCreateMcpCatalogServer: () => ({ mutateAsync: mutateAsync.create, isPending: false }),
  useUpdateMcpCatalogServer: () => ({ mutateAsync: mutateAsync.update, isPending: false }),
  useDeleteMcpCatalogServer: () => ({ mutateAsync: mutateAsync.del, isPending: deletePending }),
  useToggleMcpCatalogServer: () => ({ mutateAsync: mutateAsync.toggle, isPending: false }),
  useImportMcpCatalogServers: () => ({ mutateAsync: mutateAsync.import, isPending: false }),
  useDisconnectMcpOauth: () => ({ mutateAsync: mutateAsync.disconnect, isPending: false }),
  useRefreshMcpServerTools: () => ({ mutateAsync: mutateAsync.refresh, isPending: false }),
  // The nested BuiltinMcpSection renders nothing while its list is empty —
  // these tests exercise the user-tier list only.
  useBuiltinMcpServers: () => ({
    data: builtinError ? undefined : { servers: [] },
    isLoading: false,
    error: builtinError,
    refetch: refetchBuiltins,
  }),
  useToggleBuiltinMcpServer: () => ({ mutateAsync: vi.fn(), isPending: false }),
  // An account with no organization lists none.
  useOrgConnectors: () => ({ data: orgConnectors, error: null, ...orgRead }),
  // What a connector's own page reads beside its row, which no test here is about.
  useMcpCatalogServerTools: () => ({ data: undefined, isLoading: false, error: null }),
  useBuiltinMcpServerTools: () => ({ data: undefined, isLoading: false, error: null }),
  useSetMcpServerBinding: () => ({ mutateAsync: vi.fn(), isPending: false }),
  // The registry the list joins every row against before it will let a connect
  // start. Most rows here are ordinary servers, so what matters is that the
  // query has *answered* -- an unanswered one deliberately holds the button,
  // which is its own test elsewhere. It is only stocked by the tests about a
  // row that turns out to be a broker.
  useBrokerages: () => ({
    data: brokerages,
    error: brokeragesError,
    refetch: refetchBrokerages,
  }),
}));

// No workspaces → the per-workspace checklist stays out of these tests: a
// builtin's scope control renders as a plain badge, and a catalog row's menu
// holds only its new-workspaces setting.
vi.mock('@/hooks/useWorkspaces', () => ({
  useWorkspaces: () => ({ data: { workspaces: [] }, isLoading: false, error: null }),
}));
vi.mock('@/hooks/useAllWorkspaces', () => ({
  useAllWorkspaces: () => ({ data: { workspaces: [] }, isLoading: false, error: null }),
}));

vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user }) }));

vi.mock('@/hooks/useUserVault', () => ({
  useUserVaultSecrets: () => ({ data: { secrets: [], remaining_slots: 20 }, isLoading: false, error: null }),
  useCreateUserVaultSecret: () => ({ mutateAsync: mutateAsync.createSecret, isPending: false }),
  useUpdateUserVaultSecret: () => ({ mutateAsync: vi.fn(), isPending: false }),
}));

vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn(), useToastInset: vi.fn() }));

// The page reaches the API directly on two paths: the OAuth connect flow, and
// every bulk action (each target calls a raw API function rather than a
// mutation hook, so one fan-out invalidates once instead of N times). Both are
// stubbed here. A `...actual` spread alone leaves everything it doesn't name
// pointing at the real API client, so the bulk calls have to be listed explicitly or
// the first bulk test written against this file goes to the network.
// `formatApiErrorDetail` stays real — the error copy the toasts render is
// exactly what's under test.
const mockStartMcpOauth = vi.fn();
// Whether the server has a plugin catalog, which is what the first-run block
// leads with.
let catalogConfigured = true;
const mockBulkApi = {
  setBuiltinMcpServerEnabled: vi.fn(),
  setMcpCatalogServerEnabled: vi.fn(),
  saveWorkspaceSelection: vi.fn(),
  deleteMcpCatalogServer: vi.fn(),
};
vi.mock('@/pages/ChatAgent/utils/api', async (importOriginal) => {
  const actual = await importOriginal<Record<string, unknown>>();
  return {
    ...actual,
    startMcpOauth: (...args: unknown[]) => mockStartMcpOauth(...args),
    getMarketplace: async () => ({
      configured: catalogConfigured,
      name: null,
      description: null,
      url: null,
      vocabulary: { assets: [], regions: [], data: [] },
      entries: [],
    }),
    setBuiltinMcpServerEnabled: (...args: unknown[]) =>
      mockBulkApi.setBuiltinMcpServerEnabled(...args),
    setMcpCatalogServerEnabled: (...args: unknown[]) =>
      mockBulkApi.setMcpCatalogServerEnabled(...args),
    saveWorkspaceSelection: (...args: unknown[]) =>
      mockBulkApi.saveWorkspaceSelection(...args),
    deleteMcpCatalogServer: (...args: unknown[]) =>
      mockBulkApi.deleteMcpCatalogServer(...args),
  };
});

// Render the Radix dropdown inline — the real one needs portal/pointer
// machinery jsdom doesn't drive (same treatment as McpServerRow.test).
vi.mock('@/components/ui/dropdown-menu', () => ({
  DropdownMenu: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuTrigger: ({ children }: { children: React.ReactNode }) => <>{children}</>,
  DropdownMenuContent: ({ children }: { children: React.ReactNode }) => <div role="menu">{children}</div>,
  DropdownMenuItem: ({
    children,
    onSelect,
    disabled,
  }: {
    children: React.ReactNode;
    onSelect?: (e?: { preventDefault: () => void }) => void;
    disabled?: boolean;
    variant?: string;
  }) => (
    <button
      role="menuitem"
      aria-disabled={disabled ? 'true' : undefined}
      onClick={() => { if (!disabled) onSelect?.({ preventDefault: () => {} }); }}
    >
      {children}
    </button>
  ),
  DropdownMenuCheckboxItem: ({
    children,
    checked,
    onSelect,
    disabled,
  }: {
    children: React.ReactNode;
    checked?: boolean;
    onSelect?: (e?: { preventDefault: () => void }) => void;
    disabled?: boolean;
  }) => (
    <button
      role="menuitemcheckbox"
      aria-checked={checked}
      aria-disabled={disabled ? 'true' : undefined}
      onClick={() => { if (!disabled) onSelect?.({ preventDefault: () => {} }); }}
    >
      {children}
    </button>
  ),
  DropdownMenuLabel: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuSeparator: () => <hr />,
  DropdownMenuSub: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuSubTrigger: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuSubContent: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
}));

import { McpServers } from '../components/McpServers';
import { ConnectConsent } from '../components/ConnectConsent';

/** The list as the app shell mounts it, with the one dialog that asks a
 *  connect's question. */
const renderList = () =>
  renderWithProviders(
    <DetailPageProvider value={{ section: 'Connectors' }}>
      <McpServers />
      <ConnectConsent />
    </DetailPageProvider>,
  );
import { DetailPageProvider } from '../components/DetailPage';
import { setConnectLanding } from '../hooks/useConnectLanding';
import { toast } from '@/components/ui/use-toast';

// ---------------------------------------------------------------------------
// window.location.assign — the connect flow is a full-page navigation.
// ---------------------------------------------------------------------------

const realLocation = window.location;
const assign = vi.fn();
Object.defineProperty(window, 'location', {
  configurable: true,
  value: { href: 'http://localhost/plugins', origin: 'http://localhost', assign },
});
afterAll(() => {
  Object.defineProperty(window, 'location', { configurable: true, value: realLocation });
});

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------


/** A vendor that allows one connected AI platform per account and drops the rest. */
const EXCLUSIVE_VENDOR = {
  name: 'ibkr',
  label: 'Interactive Brokers',
  url: 'https://api.broker.test/mcp',
  site: 'broker.test',
  description: 'Portfolio and draft orders.',
  native_callback_only: false,
  exclusive_connection: true,
  capabilities: [
    { key: 'market_data', tone: 'neutral' },
    { key: 'staged_orders', tone: 'caution', rung: true },
  ],
};
/** What this vendor's connect grants unless the user says otherwise. */
const EXCLUSIVE_DEFAULT = ['market_data', 'staged_orders'];

function makeCatalog(servers: CatalogServer[], maxServers = 20): CatalogServerList {
  return { servers, max_servers: maxServers };
}

/** A remote server that carries the OAuth lifecycle, on this suite's host. */
function makeOauthServer(overrides: Partial<CatalogServer> = {}): CatalogServer {
  return httpCatalogServer({ url: 'https://mcp.example.test/mcp', ...overrides });
}

beforeEach(() => {
  vi.clearAllMocks();
  catalogData = makeCatalog([]);
  catalogError = null;
  catalogLoading = false;
  deletePending = false;
  brokerages = [];
  brokeragesError = null;
  builtinError = null;
  orgConnectors = undefined;
  orgRead = { isLoading: false, isFetched: true };
  user = undefined;
  catalogConfigured = true;
});

// ---------------------------------------------------------------------------
// List rendering
// ---------------------------------------------------------------------------

describe('McpServers — list rendering', () => {
  it('renders a cell per catalog server with its line and its state', () => {
    catalogData = makeCatalog([
      makeCatalogServer({ name: 'alpha_server', description: 'does a thing' }),
      makeCatalogServer({ name: 'beta_server', enabled: false }),
    ]);
    renderList();

    expect(screen.getByText('alpha_server')).toBeInTheDocument();
    expect(screen.getByText('beta_server')).toBeInTheDocument();
    expect(screen.getByText('does a thing')).toBeInTheDocument();
    // The trailing slot is the cell's one state signal.
    expect(screen.getByRole('img', { name: 'On' })).toBeInTheDocument();
    expect(screen.getByText('Off')).toBeInTheDocument();
  });

  it('says what a connected remote server carries when it has no description', () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'connected', tool_count: 4 })]);
    renderList();

    expect(screen.getByText('4 tools · http')).toBeInTheDocument();
  });

  it('starts from the catalog when the user has added nothing yet', async () => {
    renderList();
    expect(
      await screen.findByRole('heading', { name: 'No connectors of your own yet. Most come from the catalog, set up and ready.' }),
    ).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Browse the catalog' })).toBeInTheDocument();
    // The routes for what the catalog does not have stay one click away.
    expect(screen.getByRole('button', { name: 'Add by URL or command' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Import a JSON config' })).toBeInTheDocument();
    // The start replaces the quiet empty line rather than adding to it.
    expect(screen.queryByText('Nothing added yet.')).not.toBeInTheDocument();
  });

  it('starts from its own routes on a server with no catalog, never naming one', async () => {
    catalogConfigured = false;
    renderList();
    // Until the server answers, the line waits rather than naming a catalog.
    expect(screen.queryByRole('heading', { name: /catalog/ })).not.toBeInTheDocument();
    expect(
      await screen.findByRole('heading', {
        name: 'No connectors of your own yet. Add one by its URL or command, or import a JSON config.',
      }),
    ).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Browse the catalog' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Add by URL or command' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Import a JSON config' })).toBeInTheDocument();
  });

  it("files a plugin's server under its plugin rather than under the user's own", () => {
    catalogData = makeCatalog([
      makeCatalogServer({ name: 'from_a_plugin', plugin_name: 'context7' }),
    ]);
    renderList();

    expect(screen.getByText('from_a_plugin')).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'context7' })).toBeInTheDocument();
    expect(screen.getByText('Nothing added yet.')).toBeInTheDocument();
  });

  it('surfaces a catalog load failure instead of an empty list, with a retry', () => {
    catalogData = undefined;
    catalogError = new Error('Request failed with status code 500');
    renderList();
    expect(screen.getByText(/Couldn't load your connectors\./)).toBeInTheDocument();
    expect(screen.queryByText(/status code 500/)).not.toBeInTheDocument();
    expect(screen.queryByText('Nothing added yet.')).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(refetchCatalog).toHaveBeenCalled();
  });

  it('names the cap once the account is close to it', () => {
    catalogData = makeCatalog([makeCatalogServer({ name: 'a_server' })], 1);
    renderList();
    expect(screen.getByText('1 of 1 used')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /import json/i })).not.toBeInTheDocument();
  });
});

// ---------------------------------------------------------------------------
// handleToggle
// ---------------------------------------------------------------------------

describe('McpServers — enable toggle', () => {
  it('toasts the warnings a successful enable came back with', async () => {
    catalogData = makeCatalog([makeCatalogServer({ name: 'warn_server', enabled: false })]);
    mutateAsync.toggle.mockResolvedValue({ name: 'warn_server', enabled: true, warnings: ['runs from a shared env'] });
    renderList();

    fireEvent.click(screen.getByRole('menuitem', { name: /switch on/i }));

    await waitFor(() =>
      expect(mutateAsync.toggle).toHaveBeenCalledWith({ name: 'warn_server', enabled: true }),
    );
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          title: 'Server enabled with warnings',
          description: 'runs from a shared env',
        }),
      ),
    );
  });

  // A check that refused a row after it was switched on leaves it on, and it
  // is still sent to every workspace. Reading Off, with only a held "Switch on"
  // to press, left the user no way to stop that.
  it('reads a row a check refused while on as on, and switches it off', async () => {
    catalogData = makeCatalog([
      makeOauthServer({
        name: 'refused',
        enabled: true,
        probe: catalogProbe({ verdict: 'credential_rejected' }),
      }),
    ]);
    mutateAsync.toggle.mockResolvedValue({ name: 'refused', enabled: false, warnings: [] });
    // The connector's page opens in the frame the Plugins page gives it.
    const { DetailPageProvider } = await import('../components/DetailPage');
    renderWithProviders(
      <DetailPageProvider value={{ section: 'Connectors' }}>
        <McpServers />
      </DetailPageProvider>,
    );

    expect(screen.queryByRole('menuitem', { name: /switch on/i })).toBeNull();
    expect(screen.getByRole('menuitem', { name: /switch off/i })).not.toHaveAttribute('aria-disabled');
    fireEvent.click(screen.getByRole('menuitem', { name: /workspaces/i }));
    const onOff = await screen.findByRole('switch', { name: 'Disable refused' });
    expect(onOff).toHaveAttribute('aria-checked', 'true');
    expect(screen.queryByTestId('detail-toggle-hint')).toBeNull();

    fireEvent.click(onOff);
    await waitFor(() =>
      expect(mutateAsync.toggle).toHaveBeenCalledWith({ name: 'refused', enabled: false }),
    );
  });

  it('surfaces a rejected toggle rather than silently reverting', async () => {
    catalogData = makeCatalog([makeCatalogServer({ name: 'toggle_server' })]);
    mutateAsync.toggle.mockRejectedValue({ response: { data: { detail: 'server is misconfigured' } } });
    renderList();

    fireEvent.click(screen.getByRole('menuitem', { name: /switch off/i }));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          variant: 'destructive',
          title: 'Could not change server state',
          description: 'server is misconfigured',
        }),
      ),
    );
    // The item is usable again: the in-flight lock is released in `finally`.
    await waitFor(() =>
      expect(screen.getByRole('menuitem', { name: /switch off/i })).not.toHaveAttribute('aria-disabled'),
    );
  });
});

// ---------------------------------------------------------------------------
// handleDelete
// ---------------------------------------------------------------------------

describe('McpServers — delete', () => {
  it('confirms first, then deletes and drops the strip', async () => {
    catalogData = makeCatalog([makeCatalogServer({ name: 'doomed_server' })]);
    mutateAsync.del.mockResolvedValue({ ok: true });
    renderList();

    fireEvent.click(screen.getByRole('menuitem', { name: /remove/i }));
    expect(mutateAsync.del).not.toHaveBeenCalled();
    expect(screen.getByText(/Every workspace stops using it right away/i)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: /^remove$/i }));

    await waitFor(() => expect(mutateAsync.del).toHaveBeenCalledWith('doomed_server'));
    await waitFor(() =>
      expect(screen.queryByText(/Every workspace stops using it right away/i)).not.toBeInTheDocument(),
    );
  });

  it('surfaces a rejected delete and keeps the confirm strip open', async () => {
    catalogData = makeCatalog([makeCatalogServer({ name: 'doomed_server' })]);
    mutateAsync.del.mockRejectedValue({ response: { data: { detail: 'still in use' } } });
    renderList();

    fireEvent.click(screen.getByRole('menuitem', { name: /remove/i }));
    fireEvent.click(screen.getByRole('button', { name: /^remove$/i }));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          variant: 'destructive',
          title: 'Could not delete server',
          description: 'still in use',
        }),
      ),
    );
    // Not dismissed — the row is still there to retry or cancel.
    expect(screen.getByText(/Every workspace stops using it right away/i)).toBeInTheDocument();
  });

  it('cancels without deleting', () => {
    catalogData = makeCatalog([makeCatalogServer({ name: 'doomed_server' })]);
    renderList();

    fireEvent.click(screen.getByRole('menuitem', { name: /remove/i }));
    fireEvent.click(screen.getByRole('button', { name: /^cancel$/i }));

    expect(screen.queryByText(/Every workspace stops using it right away/i)).not.toBeInTheDocument();
    expect(mutateAsync.del).not.toHaveBeenCalled();
  });
});

// ---------------------------------------------------------------------------
// OAuth connect / reconnect
// ---------------------------------------------------------------------------

/**
 * What the host-side check tells a row. The verdict is computed on the server
 * -- the only side that knows whether a credential was sent -- so the row reads
 * one word and never re-derives it from a status code.
 */
describe('McpServers: what the probe verdict does to a row', () => {
  it('takes the Connect button away from a server that turned out to be open', () => {
    catalogData = makeCatalog([makeOauthServer({ probe: catalogProbe({ verdict: 'ok' }) })]);
    renderList();
    expect(screen.queryByRole('button', { name: /^connect$/i })).not.toBeInTheDocument();
    expect(screen.queryByText(/checking/i)).not.toBeInTheDocument();
  });

  it('keeps it, and says why, for a server that asked for OAuth', () => {
    catalogData = makeCatalog([makeOauthServer({ probe: catalogProbe({ verdict: 'oauth' }) })]);
    renderList();
    expect(screen.getByRole('button', { name: /^connect$/i })).toBeInTheDocument();
    expect(screen.getByText('Sign in to use it')).toBeInTheDocument();
  });

  it('warns with what the wire said when the address does not answer', () => {
    catalogData = makeCatalog([
      makeOauthServer({
        probe: catalogProbe({ verdict: 'unreachable', error: 'getaddrinfo ENOTFOUND' }),
      }),
    ]);
    renderList();
    expect(screen.getByText('getaddrinfo ENOTFOUND')).toBeInTheDocument();
  });

  it('separates a rejected key from an absent one', () => {
    catalogData = makeCatalog([
      makeOauthServer({ name: 'rejected', probe: catalogProbe({ verdict: 'credential_rejected' }) }),
      makeOauthServer({ name: 'wanted', probe: catalogProbe({ verdict: 'needs_credential' }) }),
    ]);
    renderList();
    expect(screen.getByText(/key rejected/i)).toBeInTheDocument();
    expect(screen.getByText(/needs a key/i)).toBeInTheDocument();
  });

  // "checking" is a promise that a verdict is on its way, and it is only true
  // while the list is still asking for one. Told to every remote row without a
  // verdict, it was a sentence a row nobody ever probed wore for the life of
  // the tab.
  it('says a row is still being checked while the kick can still land', () => {
    catalogData = makeCatalog([
      makeOauthServer({ probe_kicked_at: new Date().toISOString() }),
    ]);
    renderList();
    expect(screen.getByText(/checking/i)).toBeInTheDocument();
  });

  it('goes quiet once the kick has aged out, and still offers Connect', () => {
    catalogData = makeCatalog([
      makeOauthServer({
        probe_kicked_at: new Date(Date.now() - PROBE_KICK_WINDOW_MS - 1_000).toISOString(),
      }),
    ]);
    renderList();
    expect(screen.queryByText(/checking/i)).not.toBeInTheDocument();
    // A row with no verdict is still a row the user may connect: the gate is
    // deliberately lenient about one, and going quiet must not tighten it.
    expect(screen.getByRole('button', { name: /^connect$/i })).toBeInTheDocument();
  });

  it('says nothing at all about a row nothing ever kicked a probe for', () => {
    catalogData = makeCatalog([makeOauthServer({ probe_kicked_at: null })]);
    renderList();
    expect(screen.queryByText(/checking/i)).not.toBeInTheDocument();
  });
});

describe('McpServers — OAuth connect affordance', () => {
  it('offers Connect on a never-connected remote server and navigates to the vendor', async () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: null })]);
    mockStartMcpOauth.mockResolvedValue({ authorize_url: 'https://vendor.example.test/authorize?x=1' });
    renderList();

    fireEvent.click(screen.getByRole('button', { name: /^connect$/i }));

    await waitFor(() =>
      // `false`: an ordinary connector keeps the hosted HTTPS callback, in the
      // desktop shell as much as in a browser. Only a vendor whose AS refuses
      // one asks for the loopback listener. The address goes along so the
      // backend can refuse a row that moved while the page sat here.
      expect(mockStartMcpOauth).toHaveBeenCalledWith(
        'remote_connector',
        '/plugins?tab=mcp',
        {
          vendorRefusesHostedCallback: false,
          expectedUrl: 'https://mcp.example.test/mcp',
          stillWanted: expect.any(Function),
        },
      ),
    );
    await waitFor(() =>
      expect(assign).toHaveBeenCalledWith('https://vendor.example.test/authorize?x=1'),
    );
  });

  // The row a brokerage leaves behind lives in this list too, and this list is
  // the other way to reach its Connect button. The question the vendor's terms
  // raise used to be asked only on the Brokerages tab, so the same click here
  // went straight to the consent screen and took the account's one AI
  // connection from wherever it was.
  it('asks before a connect that costs the account its other AI connection', async () => {
    brokerages = [EXCLUSIVE_VENDOR];
    catalogData = makeCatalog([
      makeOauthServer({ name: 'ibkr', url: EXCLUSIVE_VENDOR.url, oauth_status: null }),
    ]);
    renderList();

    fireEvent.click(screen.getByRole('button', { name: /^connect$/i }));

    expect(screen.getByText(/replaces whichever one is connected now/i)).toBeInTheDocument();
    expect(mockStartMcpOauth).not.toHaveBeenCalled();
  });

  it('goes on to the vendor once that question is answered', async () => {
    brokerages = [EXCLUSIVE_VENDOR];
    catalogData = makeCatalog([
      makeOauthServer({ name: 'ibkr', url: EXCLUSIVE_VENDOR.url, oauth_status: null }),
    ]);
    mockStartMcpOauth.mockResolvedValue({ authorize_url: 'https://vendor.example.test/a' });
    renderList();

    fireEvent.click(screen.getByRole('button', { name: /^connect$/i }));
    fireEvent.click(
      within(screen.getByRole('dialog')).getByRole('button', { name: /^connect$/i }),
    );

    await waitFor(() =>
      expect(mockStartMcpOauth).toHaveBeenCalledWith(
        'ibkr',
        '/plugins?tab=mcp',
        {
          vendorRefusesHostedCallback: false,
          expectedUrl: EXCLUSIVE_VENDOR.url,
          stillWanted: expect.any(Function),
          // Reached from the Connectors list, the consent is the same consent:
          // a brokerage connected from here must not carry more than one
          // connected from the tab that is about brokerages.
          grantedCapabilities: EXCLUSIVE_DEFAULT,
        },
      ),
    );
  });

  // The same row reached from the other tab, and the two seed the dialog
  // independently. A repair opened from here has to start from the user's last
  // answer for the same reason it does over there.
  it('reopens a repair on the groups the user last chose', async () => {
    brokerages = [EXCLUSIVE_VENDOR];
    catalogData = makeCatalog([
      makeOauthServer({
        name: 'ibkr',
        url: EXCLUSIVE_VENDOR.url,
        oauth_status: 'needs_reauth',
        granted_capabilities: null,
        remembered_capabilities: ['market_data'],
      }),
    ]);
    mockStartMcpOauth.mockResolvedValue({ authorize_url: 'https://vendor.example.test/a' });
    renderList();

    fireEvent.click(screen.getByRole('button', { name: /^reconnect$/i }));
    fireEvent.click(
      within(screen.getByRole('dialog')).getByRole('button', { name: /^connect$/i }),
    );

    await waitFor(() =>
      expect(mockStartMcpOauth).toHaveBeenCalledWith(
        'ibkr',
        '/plugins?tab=mcp',
        expect.objectContaining({ grantedCapabilities: ['market_data'] }),
      ),
    );
  });

  it('starts nothing when the user backs out of it', async () => {
    brokerages = [EXCLUSIVE_VENDOR];
    catalogData = makeCatalog([
      makeOauthServer({ name: 'ibkr', url: EXCLUSIVE_VENDOR.url, oauth_status: null }),
    ]);
    renderList();

    fireEvent.click(screen.getByRole('button', { name: /^connect$/i }));
    fireEvent.click(
      within(screen.getByRole('dialog')).getByRole('button', { name: /cancel/i }),
    );

    // The dialog leaves after its exit animation.
    await waitFor(() =>
      expect(screen.queryByText(/replaces whichever one is connected now/i)).toBeNull(),
    );
    expect(mockStartMcpOauth).not.toHaveBeenCalled();
  });

  // A registry that failed is not a registry that answered "no brokers". Read
  // as the latter, a broker row loses the terms its address carries -- and the
  // warning is suppressed on exactly the rows that still need it, because it
  // only renders on one believed unconnected.
  it('holds the click when the registry could not be read at all', () => {
    brokerages = undefined;
    brokeragesError = new Error('offline');
    catalogData = makeCatalog([
      makeOauthServer({ name: 'ibkr', url: EXCLUSIVE_VENDOR.url, oauth_status: null }),
    ]);
    renderList();

    const connect = screen.getByRole('button', { name: /^connect$/i });
    fireEvent.click(connect);
    expect(connect).toHaveAttribute('aria-disabled', 'true');
    expect(mockStartMcpOauth).not.toHaveBeenCalled();
  });

  // Held is right; silent is not. The button is the same one every OAuth row on
  // this page uses, brokerage or not, so an outage in an optional listing takes
  // the whole list with it -- and a disabled control with nothing beside it is
  // the user's own page appearing to have broken for no reason.
  it('says why, and offers another go, when the registry is the thing that failed', () => {
    brokerages = undefined;
    brokeragesError = new Error('offline');
    catalogData = makeCatalog([makeOauthServer({ oauth_status: null })]);
    renderList();

    const note = screen.getByText(/broker requirements could not be checked/i);
    expect(screen.getByRole('button', { name: /^connect$/i })).toHaveAttribute(
      'aria-describedby',
      note.closest('[id]')!.id,
    );

    fireEvent.click(screen.getByRole('button', { name: /retry/i }));
    expect(refetchBrokerages).toHaveBeenCalledTimes(1);
  });

  // A refetch that failed is not the same as never having been answered. The
  // registry is what this build ships, so the answer already in hand is as good
  // as it was -- and throwing it away holds every connect on the page over a
  // background request the user never made.
  it('keeps the terms it already has when a later refetch fails', () => {
    brokerages = [EXCLUSIVE_VENDOR];
    brokeragesError = new Error('offline');
    catalogData = makeCatalog([
      makeOauthServer({ name: 'ibkr', url: EXCLUSIVE_VENDOR.url, oauth_status: null }),
    ]);
    renderList();

    expect(screen.queryByText(/broker requirements could not be checked/i)).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: /^connect$/i }));
    // Still the vendor's own terms, asked before anything is spent.
    expect(screen.getByText(/replaces whichever one is connected now/i)).toBeInTheDocument();
  });

  it('offers Reconnect — not Connect — once a connection exists but is broken', () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'revoked' })]);
    renderList();

    expect(screen.getByRole('button', { name: /reconnect/i })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^connect$/i })).not.toBeInTheDocument();
    expect(screen.getByText('Disconnected')).toBeInTheDocument();
  });

  it.each(['needs_reauth', 'refresh_ambiguous'] as const)(
    'offers Reconnect for the %s state too',
    (oauth_status) => {
      catalogData = makeCatalog([makeOauthServer({ oauth_status })]);
      renderList();
      expect(screen.getByRole('button', { name: /reconnect/i })).toBeInTheDocument();
    },
  );

  it('offers no connect affordance on a healthy connection or a stdio server', () => {
    catalogData = makeCatalog([
      makeOauthServer({ oauth_status: 'connected' }),
      makeCatalogServer({ name: 'local_server' }),
    ]);
    renderList();
    expect(screen.queryByRole('button', { name: /^(re)?connect$/i })).not.toBeInTheDocument();
  });

  it('surfaces a failed authorize-start and re-enables the button', async () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: null })]);
    mockStartMcpOauth.mockRejectedValue({ response: { data: { detail: 'no client registered' } } });
    renderList();

    fireEvent.click(screen.getByRole('button', { name: /^connect$/i }));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          variant: 'destructive',
          title: 'Could not start the connection',
          description: 'no client registered',
        }),
      ),
    );
    expect(assign).not.toHaveBeenCalled();
    await waitFor(() => expect(screen.getByRole('button', { name: /^connect$/i })).not.toBeDisabled());
  });

  it('says what to do when the row moved while the page sat here', async () => {
    // The backend refuses a connect whose address is not the one this page drew
    // the row from, and the row is editable from any tab. Its 409 is about a
    // row; what the user needs is what to do about it, in our own words. The
    // copy is asserted rather than the status, because a key that goes missing
    // renders as its own name and the toast still counts as raised.
    catalogData = makeCatalog([makeOauthServer({ oauth_status: null })]);
    mockStartMcpOauth.mockRejectedValue({
      response: { status: 409, data: { detail: "This server's address changed" } },
    });
    renderList();

    fireEvent.click(screen.getByRole('button', { name: /^connect$/i }));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          variant: 'destructive',
          description:
            'This server\'s address changed since this page was loaded. Reload the page, then connect again.',
        }),
      ),
    );
    expect(assign).not.toHaveBeenCalled();
  });
});

// ---------------------------------------------------------------------------
// handleDisconnect
// ---------------------------------------------------------------------------

describe('McpServers — disconnect', () => {
  it('confirms the disconnect with a toast naming the server', async () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'connected' })]);
    mutateAsync.disconnect.mockResolvedValue({ ok: true });
    renderList();

    fireEvent.click(screen.getByText('Disconnect'));

    await waitFor(() => expect(mutateAsync.disconnect).toHaveBeenCalledWith('remote_connector'));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          title: 'Disconnected',
          description: expect.stringContaining('remote_connector'),
        }),
      ),
    );
  });

  it('surfaces a rejected disconnect', async () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'connected' })]);
    mutateAsync.disconnect.mockRejectedValue({ response: { data: { detail: 'token store unavailable' } } });
    renderList();

    fireEvent.click(screen.getByText('Disconnect'));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          variant: 'destructive',
          title: 'Could not disconnect',
          description: 'token store unavailable',
        }),
      ),
    );
  });

  it('hides Disconnect on an already-revoked row', () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'revoked' })]);
    renderList();
    expect(screen.queryByText('Disconnect')).not.toBeInTheDocument();
  });
});

// ---------------------------------------------------------------------------
// handleRefreshSchemas — the one handler with THREE outcomes
// ---------------------------------------------------------------------------

describe('McpServers — refresh tool schemas', () => {
  it.each<[string, Partial<CatalogServer>, boolean]>([
    ['signed in', { oauth_status: 'connected' }, true],
    ['signed in, switched off', { oauth_status: 'connected', enabled: false }, true],
    ['signed out', { oauth_status: 'needs_reauth' }, false],
    ['open', { probe: { verdict: 'ok' } }, true],
    ['with a key', { probe: { verdict: 'ok_authed' } }, true],
    ['with a refused key', { probe: { verdict: 'credential_rejected' } }, true],
    ['with a key, switched off', { probe: { verdict: 'ok_authed' }, enabled: false }, false],
    ['waiting for a sign-in', { probe: { verdict: 'oauth' } }, false],
    ['a command', { transport: 'stdio', command: 'npx', url: null }, false],
  ] as [string, Partial<CatalogServer>, boolean][])(
    'offers it to a server the account can reach: %s',
    (_name, over, offered) => {
      catalogData = makeCatalog([makeOauthServer({ enabled: true, ...over })]);
      renderList();
      expect(!!screen.queryByText('Refresh tools')).toBe(offered);
    },
  );

  it('reports the new tool count on success', async () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'connected' })]);
    mutateAsync.refresh.mockResolvedValue({
      server_name: 'remote_connector', status: 'ok', error: '', tool_count: 7, discovered_at: null,
    });
    renderList();

    fireEvent.click(screen.getByText('Refresh tools'));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({ title: 'Tools refreshed', description: expect.stringContaining('7') }),
      ),
    );
  });

  it('does not claim success when an ok status carries error text (stale snapshot)', async () => {
    // The schema cache keeps the last good `status`/`tools` when a re-discovery
    // fails but always overwrites `error`. So status ok + non-empty error means
    // THIS attempt failed and `tool_count` is the old number — the success
    // toast would be an affirmative lie, and it's the only feedback channel.
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'connected' })]);
    mutateAsync.refresh.mockResolvedValue({
      server_name: 'remote_connector',
      status: 'ok',
      error: 'connect to 10.0.0.5:8080 failed: connection refused',
      tool_count: 7,
      discovered_at: null,
    });
    renderList();

    fireEvent.click(screen.getByText('Refresh tools'));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          title: 'Tools not refreshed',
          description: expect.stringContaining('7 previously discovered tools'),
        }),
      ),
    );
    // The raw error is an internal-reachability oracle — it must not reach copy.
    const description = vi.mocked(toast).mock.calls[0][0].description as string;
    expect(description).not.toContain('10.0.0.5');
    expect(description).not.toContain('connection refused');
    expect(toast).not.toHaveBeenCalledWith(
      expect.objectContaining({ title: 'Tools refreshed' }),
    );
  });

  it('surfaces a resolved-but-failed refresh (HTTP 200 with a non-ok status)', async () => {
    // The refresh endpoint reports its own failure in the body rather than
    // rejecting — swallowing that would read to the user as a successful noop.
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'connected' })]);
    mutateAsync.refresh.mockResolvedValue({
      server_name: 'remote_connector', status: 'error', error: 'upstream returned 502', tool_count: 0, discovered_at: null,
    });
    renderList();

    fireEvent.click(screen.getByText('Refresh tools'));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          variant: 'destructive',
          title: 'Could not refresh tools',
          description: 'upstream returned 502',
        }),
      ),
    );
  });

  it('falls back to the bare status when a failed refresh carries no error text', async () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'connected' })]);
    mutateAsync.refresh.mockResolvedValue({
      server_name: 'remote_connector', status: 'needs_reauth', error: '', tool_count: 0, discovered_at: null,
    });
    renderList();

    fireEvent.click(screen.getByText('Refresh tools'));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({ variant: 'destructive', description: 'needs_reauth' }),
      ),
    );
  });

  it('surfaces a rejected refresh', async () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'connected' })]);
    mutateAsync.refresh.mockRejectedValue({ response: { data: { detail: 'rate limited' } } });
    renderList();

    fireEvent.click(screen.getByText('Refresh tools'));

    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({
          variant: 'destructive', title: 'Could not refresh tools', description: 'rate limited',
        }),
      ),
    );
  });

  it('hides Refresh tools unless the connection is live', () => {
    catalogData = makeCatalog([makeOauthServer({ oauth_status: 'needs_reauth' })]);
    renderList();
    expect(screen.queryByText('Refresh tools')).not.toBeInTheDocument();
  });
});

// ---------------------------------------------------------------------------
// handleSubmit (create / update through the shared modal)
// ---------------------------------------------------------------------------

describe('McpServers — create and edit', () => {
  it('keeps a rejected create inline in the modal instead of dropping it', async () => {
    mutateAsync.create.mockRejectedValue({
      response: { data: { detail: [{ loc: ['body', 'url'], msg: 'field required', type: 'value_error.missing' }] } },
    });
    renderWithProviders(<McpServers />, { route: '/plugins?tab=mcp&add=server' });

    fireEvent.change(screen.getByTestId('mcp-entry'), { target: { value: 'npx -y @scope/thing' } });
    fireEvent.change(screen.getByPlaceholderText('my_server'), { target: { value: 'new_server' } });
    fireEvent.click(screen.getByRole('button', { name: /^add$/i }));

    // FastAPI's array-shaped detail must flatten, not stringify.
    await waitFor(() => expect(screen.getByText('body.url: field required')).toBeInTheDocument());
    expect(screen.queryByText('[object Object]')).not.toBeInTheDocument();
    // Modal stays open so the user can fix and retry.
    expect(screen.getByPlaceholderText('my_server')).toBeInTheDocument();
  });

  it('closes the modal and toasts warnings a successful save came back with', async () => {
    mutateAsync.create.mockResolvedValue(makeCatalogServer({ name: 'new_server', warnings: ['shared-env command'] }));
    renderWithProviders(<McpServers />, { route: '/plugins?tab=mcp&add=server' });

    fireEvent.change(screen.getByTestId('mcp-entry'), { target: { value: 'npx -y @scope/thing' } });
    fireEvent.change(screen.getByPlaceholderText('my_server'), { target: { value: 'new_server' } });
    fireEvent.click(screen.getByRole('button', { name: /^add$/i }));

    await waitFor(() => expect(screen.queryByPlaceholderText('my_server')).not.toBeInTheDocument());
    expect(toast).toHaveBeenCalledWith(
      expect.objectContaining({ title: 'Server saved with warnings', description: 'shared-env command' }),
    );
  });

  it('routes the kebab Edit through the update mutation, not create', async () => {
    catalogData = makeCatalog([makeCatalogServer({ name: 'existing_server' })]);
    mutateAsync.update.mockResolvedValue(makeCatalogServer({ name: 'existing_server' }));
    renderList();

    fireEvent.click(screen.getByText('Edit'));
    fireEvent.click(await screen.findByRole('button', { name: /^save$/i }));

    await waitFor(() =>
      expect(mutateAsync.update).toHaveBeenCalledWith(
        expect.objectContaining({ name: 'existing_server' }),
      ),
    );
    expect(mutateAsync.create).not.toHaveBeenCalled();
  });

  it('re-saves the stored env map on an unrelated edit instead of wiping it', async () => {
    // The PUT is a full replacement, so whatever the modal submits IS the new
    // row. The catalog response has to carry `env` for the form to hydrate it —
    // with only `env_refs` the editor comes up blank and a description-only
    // edit erases the server's settings across every workspace it feeds.
    const stored = { API_TOKEN: '${vault:API_TOKEN}', REGION: 'us-east-1' };
    catalogData = makeCatalog([
      makeCatalogServer({ name: 'existing_server', env: stored, env_refs: ['API_TOKEN'] }),
    ]);
    mutateAsync.update.mockResolvedValue(makeCatalogServer({ name: 'existing_server' }));
    renderList();

    fireEvent.click(screen.getByText('Edit'));
    fireEvent.click(await screen.findByRole('button', { name: /advanced/i }));
    fireEvent.change(await screen.findByPlaceholderText('What this connector does'), {
      target: { value: 'edited description' },
    });
    fireEvent.click(await screen.findByRole('button', { name: /^save$/i }));

    await waitFor(() =>
      expect(mutateAsync.update).toHaveBeenCalledWith(
        expect.objectContaining({
          name: 'existing_server',
          // The submitted body IS the new row — env must survive verbatim.
          body: expect.objectContaining({ description: 'edited description', env: stored }),
        }),
      ),
    );
  });

  // Reading a header into the pick list respells it, and the server compares
  // headers exactly: a respelled one is a moved server, so a description edit
  // turned into a live check, and on an sse row (which always fails one) into
  // a save that could never go through.
  it('re-saves stored headers byte for byte on an unrelated edit', async () => {
    const stored = { authorization: 'bearer ${vault:TOKEN}', 'X-Trace': '' };
    catalogData = makeCatalog([
      makeOauthServer({
        name: 'existing_remote',
        oauth_status: 'connected',
        headers: stored,
        header_refs: ['TOKEN'],
      }),
    ]);
    mutateAsync.update.mockResolvedValue(makeOauthServer({ name: 'existing_remote' }));
    renderList();

    fireEvent.click(screen.getByText('Edit'));
    fireEvent.click(await screen.findByRole('button', { name: /advanced/i }));
    fireEvent.change(await screen.findByPlaceholderText('What this connector does'), {
      target: { value: 'edited description' },
    });
    fireEvent.click(await screen.findByRole('button', { name: /^save$/i }));

    await waitFor(() => expect(mutateAsync.update).toHaveBeenCalled());
    expect(mutateAsync.update.mock.calls[0][0].body).toMatchObject({
      description: 'edited description',
      headers: stored,
    });
    expect(Object.keys(mutateAsync.update.mock.calls[0][0].body.headers)).toEqual(Object.keys(stored));
  });
});

// ---------------------------------------------------------------------------
// Import flow
// ---------------------------------------------------------------------------

describe('McpServers — import', () => {
  const BLOB = '{"mcpServers":{"imported_server":{"command":"npx","args":["-y","pkg"]}}}';

  it('reports the per-server outcome and offers to switch each import on', async () => {
    mutateAsync.import.mockResolvedValue({
      results: [{ name: 'imported_server', original_name: 'imported_server', renamed: false, status: 'created' }],
      created: 1,
      secrets_created: ['PLACEHOLDER_TOKEN'],
      config_version: 2,
    });
    mutateAsync.toggle.mockResolvedValue({ name: 'imported_server', enabled: true });
    // The import modal opens via the page-level Add menu's URL intent.
    renderWithProviders(<McpServers />, { route: '/plugins?tab=mcp&add=import' });

    fireEvent.change(screen.getByRole('textbox'), { target: { value: BLOB } });
    fireEvent.click(await screen.findByRole('button', { name: /^import 1$/i }));

    await waitFor(() => expect(mutateAsync.import).toHaveBeenCalled());
    // The result view names what happened, including the auto-vaulted secret.
    await waitFor(() => expect(screen.getByText(/Imported 1 of 1 connector/i)).toBeInTheDocument());
    expect(screen.getByText('PLACEHOLDER_TOKEN')).toBeInTheDocument();
    // Imported rows start off; the result view switches them on through the
    // same toggle mutation the row uses.
    fireEvent.click(screen.getByTestId('mcp-import-enable-imported_server'));
    await waitFor(() =>
      expect(mutateAsync.toggle).toHaveBeenCalledWith({ name: 'imported_server', enabled: true }),
    );
    expect(await screen.findByText('On')).toBeInTheDocument();
  });

  it('does not nudge when the import created nothing', async () => {
    mutateAsync.import.mockResolvedValue({
      results: [{ name: 'imported_server', original_name: 'imported_server', renamed: false, status: 'exists' }],
      created: 0,
      secrets_created: [],
      config_version: 2,
    });
    renderWithProviders(<McpServers />, { route: '/plugins?tab=mcp&add=import' });

    fireEvent.change(screen.getByRole('textbox'), { target: { value: BLOB } });
    fireEvent.click(await screen.findByRole('button', { name: /^import 1$/i }));

    await waitFor(() => expect(screen.getByText(/Imported 0 of 1 connector/i)).toBeInTheDocument());
    expect(toast).not.toHaveBeenCalled();
  });

  it('surfaces a rejected import inside the modal', async () => {
    mutateAsync.import.mockRejectedValue({ response: { data: { detail: 'catalog at cap' } } });
    renderWithProviders(<McpServers />, { route: '/plugins?tab=mcp&add=import' });

    fireEvent.change(screen.getByRole('textbox'), { target: { value: BLOB } });
    fireEvent.click(await screen.findByRole('button', { name: /^import 1$/i }));

    await waitFor(() => expect(screen.getByText('catalog at cap')).toBeInTheDocument());
  });
});

// ---------------------------------------------------------------------------
// Narrowing verdicts
// ---------------------------------------------------------------------------

/**
 * The section renders several groups off one `?q=`, so "is anything left?" is
 * a question about every group, not one of them.
 */
describe('McpServers — filtered and empty', () => {
  it('keeps the no-matches line out of the way of a plugin group that matched', () => {
    catalogData = makeCatalog([
      makeCatalogServer({ name: 'owned_one', plugin_name: 'acme-pack', plugin_enabled: true }),
      makeCatalogServer({ name: 'hand_made' }),
    ]);
    renderWithProviders(<McpServers />, { route: '/plugins?tab=mcp&q=acme-pack' });

    expect(screen.getByText('owned_one')).toBeInTheDocument();
    expect(screen.queryByText('hand_made')).not.toBeInTheDocument();
    expect(screen.queryByText(/No connectors match/)).not.toBeInTheDocument();
  });

  it('says so exactly once when nothing anywhere matches', () => {
    catalogData = makeCatalog([
      makeCatalogServer({ name: 'owned_one', plugin_name: 'acme-pack', plugin_enabled: true }),
    ]);
    renderWithProviders(<McpServers />, { route: '/plugins?tab=mcp&q=zzzz' });

    expect(screen.getAllByText('No connectors match "zzzz".')).toHaveLength(1);
    expect(screen.getByRole('button', { name: 'Clear search' })).toBeInTheDocument();
  });

  it('still invites a first server when every catalog row is plugin-owned', () => {
    catalogData = makeCatalog([
      makeCatalogServer({ name: 'owned_one', plugin_name: 'acme-pack', plugin_enabled: true }),
    ]);
    renderList();

    expect(screen.getByText('owned_one')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /add a connector/i })).toBeInTheDocument();
  });
});

// ---------------------------------------------------------------------------
// Add intent
// ---------------------------------------------------------------------------

describe('McpServers — add intent', () => {
  it('consumes the intent so a remount does not re-open the modal', async () => {
    // Tab bodies are conditionally rendered: switching away and back remounts
    // this list, and an intent left in the URL would open the modal again.
    const { unmount } = renderWithProviders(<McpServers />, {
      route: '/plugins?tab=mcp&add=import',
    });
    await waitFor(() => expect(screen.getByRole('textbox')).toBeInTheDocument());
    unmount();

    renderWithProviders(<McpServers />, { route: '/plugins?tab=mcp' });
    expect(screen.queryByRole('textbox')).not.toBeInTheDocument();
  });
});

// ---------------------------------------------------------------------------
// Deck actions
// ---------------------------------------------------------------------------

describe('McpServers — Open plugin', () => {
  /** The group already knows which package it is. Setting only `tab=plugins`
   *  drops the reader on the bare list to find it again, which reads as a
   *  no-op whenever more than one package is installed. */
  function Location() {
    const [params] = useSearchParams();
    return <div data-testid="loc">{params.toString()}</div>;
  }

  it('carries the group name into the plugin detail', async () => {
    catalogData = makeCatalog([
      makeCatalogServer({ name: 'owned_one', plugin_name: 'acme-pack', plugin_enabled: true }),
    ]);
    renderWithProviders(
      <>
        <McpServers />
        <Location />
      </>,
      { route: '/plugins?tab=mcp' },
    );

    fireEvent.click(screen.getByRole('button', { name: /open plugin/i }));

    await waitFor(() => {
      const params = new URLSearchParams(screen.getByTestId('loc').textContent ?? '');
      expect(params.get('tab')).toBe('plugins');
      expect(params.get('detail')).toBe('plugin:acme-pack');
    });
  });
});

// ---------------------------------------------------------------------------
// The shipped servers failing to load
// ---------------------------------------------------------------------------

describe('McpServers — the shipped list fails', () => {
  // The Built in group is the only thing that query feeds, so with no notice
  // an outright failure renders as "this build ships nothing" — and the user's
  // own section loads fine beside it, which makes the page look healthy.
  it('says so and offers a retry instead of showing nothing', () => {
    builtinError = new Error('boom');
    catalogData = makeCatalog([]);

    renderList();

    expect(
      screen.getByText(/servers that ship with the app/i),
    ).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: /retry/i }));
    expect(refetchBuiltins).toHaveBeenCalled();
  });

  it('stays out of the way when the query is fine', () => {
    renderList();

    expect(
      screen.queryByText(/servers that ship with the app/i),
    ).not.toBeInTheDocument();
  });
});

// ---------------------------------------------------------------------------
// A sign-in that came back unfinished reopens its form; the retry it carries
// belongs to that one opening, so a save ends it as surely as a cancel.
// ---------------------------------------------------------------------------

describe('McpServers: a sign-in retry ends with the form it reopened', () => {
  it('opens a later Edit on the saved row, not on what the sign-in carried', async () => {
    const saved = makeCatalogServer({ name: 'acme', args: ['-y', 'acme-mcp'], description: 'saved' });
    catalogData = makeCatalog([saved]);
    mutateAsync.update.mockResolvedValue(saved);
    setConnectLanding({
      owner: 'page',
      draft: {
        server: 'acme',
        label: 'acme',
        desktopOnly: false,
        retry: {
          kind: 'server_edit',
          name: 'acme',
          server: { name: 'acme', transport: 'stdio', command: 'npx', args: ['-y', 'acme-mcp'], description: 'carried' },
        },
      },
      outcome: 'denied',
    });
    renderList();

    // Reopened on the carried edit, saying why it was not saved.
    expect(await screen.findByTestId('mcp-modal-note')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /advanced/i }));
    expect(screen.getByPlaceholderText('What this connector does')).toHaveValue('carried');
    fireEvent.click(screen.getByRole('button', { name: /^save$/i }));
    await waitFor(() => expect(screen.queryByTestId('mcp-entry')).not.toBeInTheDocument());

    fireEvent.click(screen.getByText('Edit'));
    fireEvent.click(await screen.findByRole('button', { name: /advanced/i }));
    expect(screen.getByPlaceholderText('What this connector does')).toHaveValue('saved');
    expect(screen.queryByTestId('mcp-modal-note')).not.toBeInTheDocument();
  });

  it('opens the next Add blank once the reopened add is saved', async () => {
    mutateAsync.create.mockResolvedValue(makeCatalogServer({ name: 'tool' }));
    setConnectLanding({
      owner: 'page',
      draft: {
        server: 'tool',
        label: 'tool',
        desktopOnly: false,
        retry: { kind: 'server', server: { name: 'tool', transport: 'stdio', command: 'npx', args: ['-y', 'tool-mcp'] } },
      },
      outcome: 'failed',
    });
    renderList();

    const failed = 'The connection did not complete. Try again.';
    expect(await screen.findByText(failed)).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /^add$/i }));
    await waitFor(() => expect(screen.queryByTestId('mcp-entry')).not.toBeInTheDocument());

    fireEvent.click(screen.getByRole('button', { name: 'Add by URL or command' }));
    expect(await screen.findByTestId('mcp-entry')).toHaveValue('');
    expect(screen.queryByText(failed)).not.toBeInTheDocument();
  });
});

// ---------------------------------------------------------------------------
// What the organization sets up, and what its rules hold back
// ---------------------------------------------------------------------------

describe('McpServers in an organization', () => {
  const orgConnector = (over: Partial<OrgConnector> = {}): OrgConnector => ({
    id: 'c-1',
    name: 'Factbook',
    description: 'Company filings',
    auth: 'shared',
    connection_status: null,
    disabled_workspace_ids: [],
    managed: true,
    discovery: 'ok',
    tool_count: 3,
    ...over,
  });
  const member = (rules?: Record<string, unknown>) => ({
    user_id: 'u-1',
    organization: { id: 'org-1', name: 'Northfield', teams: [] },
    policy: rules,
  });
  const HELD = {
    models: { allowed: null },
    own_model_access: { api_keys: true, subscriptions: true },
    public_links: true,
    trading: true,
    own_machines: true,
    user_connectors: false,
    set_by: { user_connectors: 'organization' },
  };
  const own = (n: number) => Array.from({ length: n }, (_, i) => makeCatalogServer({ name: `mine_${i}` }));
  const openWith = (q: string) =>
    renderWithProviders(<McpServers />, { route: `/plugins?tab=mcp&q=${encodeURIComponent(q)}` });

  beforeEach(() => {
    user = member();
  });

  it('finds one by its name, and leaves out the ones the search does not', () => {
    catalogData = makeCatalog(own(2));
    orgConnectors = [orgConnector(), orgConnector({ id: 'c-2', name: 'Ledger', description: 'Books' })];
    openWith('factb');
    expect(screen.getByText('Factbook')).toBeInTheDocument();
    expect(screen.queryByText('Ledger')).not.toBeInTheDocument();
    expect(screen.queryByText(/No connectors match/)).not.toBeInTheDocument();
  });

  it('counts a lapsed sign-in and a silent server, not a sign-in never made', () => {
    catalogData = makeCatalog(own(4));
    orgConnectors = [
      orgConnector({ id: 'c-1', name: 'Lapsed', auth: 'member', connection_status: 'needs_reauth' }),
      orgConnector({ id: 'c-2', name: 'Silent', discovery: 'error' }),
      orgConnector({ id: 'c-3', name: 'Offered', auth: 'member' }),
      orgConnector({ id: 'c-4', name: 'Fine' }),
    ];
    renderList();
    const pill = screen.getByRole('button', { name: /Needs attention/ });
    expect(pill).toHaveTextContent('2');
    // The group holds the rows the pill counts, and they are nowhere else.
    const section = screen.getByRole('heading', { name: 'Needs attention' }).closest('section')!;
    expect(within(section).getByText('Lapsed')).toBeInTheDocument();
    expect(within(section).getByText('Silent')).toBeInTheDocument();
    expect(screen.getAllByText('Lapsed')).toHaveLength(1);
    fireEvent.click(pill);
    expect(screen.getByText('Lapsed')).toBeInTheDocument();
    expect(screen.getByText('Silent')).toBeInTheDocument();
    expect(screen.queryByText('Offered')).not.toBeInTheDocument();
    expect(screen.queryByText('Fine')).not.toBeInTheDocument();
    expect(screen.queryByText('mine_0')).not.toBeInTheDocument();
  });

  it('selects only what the member can act on', () => {
    catalogData = makeCatalog(own(6));
    orgConnectors = [orgConnector()];
    renderList();
    fireEvent.click(screen.getByRole('button', { name: 'Select' }));
    expect(screen.getByRole('button', { name: 'Select all 6' })).toBeInTheDocument();
    expect(screen.queryByRole('checkbox', { name: 'Factbook' })).not.toBeInTheDocument();
  });

  it('is no first visit once it holds any, and does not guess before it knows', () => {
    catalogData = makeCatalog([]);
    orgRead = { isLoading: true, isFetched: false };
    const { rerender } = renderList();
    orgConnectors = Array.from({ length: 6 }, (_, i) => orgConnector({ id: `c-${i}`, name: `Desk ${i}` }));
    orgRead = { isLoading: false, isFetched: true };
    rerender(<McpServers />);
    expect(screen.getByText('Desk 0')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /^On/ })).toBeInTheDocument();
  });

  it('keeps the list while a failed read of them is tried again', () => {
    catalogData = makeCatalog(own(2));
    orgRead = { isLoading: true, isFetched: false };
    renderList();
    expect(screen.queryByText('mine_0')).not.toBeInTheDocument();
    cleanup();

    orgRead = { isLoading: true, isFetched: true };
    renderList();
    expect(screen.getByText('mine_0')).toBeInTheDocument();
  });

  it('says nothing of a row a rule may hold back until it can be told', () => {
    user = member(HELD);
    catalogData = makeCatalog([makeOauthServer({ name: 'mine_broken', oauth_status: 'needs_reauth' })]);
    brokerages = undefined;
    renderList();
    expect(screen.queryByText('mine_broken')).not.toBeInTheDocument();
    cleanup();

    // The registry cannot say, so the row is there and asks for nothing.
    brokeragesError = new Error('offline');
    renderList();
    expect(screen.getByText('mine_broken')).toBeInTheDocument();
    expect(screen.queryByRole('heading', { name: 'Needs attention' })).not.toBeInTheDocument();
    expect(screen.queryByText('Reconnect needed')).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /^Reconnect/ })).not.toBeInTheDocument();
  });

  it('asks nothing of the user for a connector a rule holds back', () => {
    const broken = makeOauthServer({ name: 'mine_broken', oauth_status: 'needs_reauth' });
    catalogData = makeCatalog([broken]);
    renderList();
    expect(screen.getByRole('heading', { name: 'Needs attention' })).toBeInTheDocument();
    cleanup();

    user = member(HELD);
    renderList();
    expect(screen.queryByRole('heading', { name: 'Needs attention' })).not.toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Added by you' })).toBeInTheDocument();
    expect(screen.getByText('Held back')).toBeInTheDocument();
  });

  it('offers no way to use a held-back connector on its own page or to a selection of it', () => {
    user = member(HELD);
    catalogData = makeCatalog([makeOauthServer({ name: 'mine_broken', oauth_status: 'needs_reauth', enabled: true }), ...own(5)]);
    renderList();
    fireEvent.click(screen.getByRole('button', { name: 'Select' }));
    fireEvent.click(screen.getByRole('checkbox', { name: 'mine_broken' }));
    expect(screen.getByRole('button', { name: /^(Enable|Switch on|Turn on)/ })).toBeDisabled();
    expect(screen.getByRole('button', { name: /^(Disable|Switch off|Turn off)/ })).toBeDisabled();
    fireEvent.click(screen.getByRole('button', { name: /^(Done|Cancel)$/ }));

    fireEvent.click(screen.getByText('mine_broken'));
    const page = screen.getByRole('heading', { name: 'mine_broken' }).closest<HTMLElement>('[aria-labelledby]')!;
    expect(within(page).getByText('Held back')).toBeInTheDocument();
    expect(within(page).getByText(/doesn't allow your own connectors/)).toBeInTheDocument();
    expect(within(page).queryByRole('switch')).not.toBeInTheDocument();
    expect(within(page).queryByRole('radio')).not.toBeInTheDocument();
    expect(within(page).queryByRole('button', { name: /Reconnect/ })).not.toBeInTheDocument();
    expect(within(page).getByRole('button', { name: /Remove/ })).toBeEnabled();
  });
});
