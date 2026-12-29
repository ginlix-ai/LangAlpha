import { describe, it, expect, vi, beforeEach, afterEach, afterAll } from 'vitest';
import { act, screen, fireEvent, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import React from 'react';
import { renderWithProviders } from '@/test/utils';
import type { CatalogServerList, EffectiveServer, EffectiveServerList } from '../../../utils/api';

// ---------------------------------------------------------------------------
// Mock the MCP hooks so we drive list data + mutation outcomes directly.
// ---------------------------------------------------------------------------

const mutateAsync = {
  add: vi.fn(),
  update: vi.fn(),
  discover: vi.fn(),
  import: vi.fn(),
};

let listData: EffectiveServerList | undefined;
let catalogData: CatalogServerList | undefined;

vi.mock('@/hooks/useMcpServers', () => ({
  useMcpCatalog: () => ({ data: catalogData }),
  // Read by the add form for the names already taken.
  useBuiltinMcpServers: () => ({ data: undefined }),
  useWorkspaceMcpServers: () => ({ data: listData, isLoading: false, error: null }),
  useAddWorkspaceMcpServer: () => ({ mutateAsync: mutateAsync.add, isPending: false }),
  useUpdateWorkspaceMcpServer: () => ({ mutateAsync: mutateAsync.update, isPending: false }),
  useDiscoverWorkspaceMcpServer: () => ({ mutateAsync: mutateAsync.discover, isPending: false }),
  useImportWorkspaceMcpServers: () => ({ mutateAsync: mutateAsync.import, isPending: false }),
  // Reached through useMcpOauthActions and the brokerage lookup; inert here.
  useDisconnectMcpOauth: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useRefreshMcpServerTools: () => ({ mutateAsync: vi.fn(), isPending: false }),
  // Never answered here, so every connect has to ask the registry itself.
  useBrokerages: () => ({ data: undefined }),
  fetchBrokerages: () => registry(),
}));

vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

/** What the brokerage registry answers a connect that asks for it. */
let registry: () => Promise<unknown[]> = async () => [];

// Inside the desktop app the vendor's page opens in the system browser and this
// page stays where it is. Everything else about the shell stays real.
let inShell = false;
vi.mock('@/lib/desktop', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/desktop')>()),
  isDesktopShell: () => inShell,
}));

// The secret picker reads the account vault through React Query; keep it
// empty and benign. (`formatApiErrorDetail` stays real — the inline submit-error
// copy is what the submit tests assert on.)
vi.mock('@/hooks/useUserVault', () => ({
  useUserVaultSecrets: () => ({ data: { secrets: [], remaining_slots: 10 }, isLoading: false, error: null }),
  useCreateUserVaultSecret: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useUpdateUserVaultSecret: () => ({ mutateAsync: vi.fn(), isPending: false }),
}));

const api = vi.hoisted(() => ({
  setWorkspaceMcpServerEnabled: vi.fn(async () => ({})),
  refreshWorkspace: vi.fn(async () => ({ status: 'ok', refreshed_tools: true, skills_uploaded: false })),
}));
vi.mock('../../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../../utils/api')>()),
  ...api,
}));

const startPendingMcpOauth = vi.fn();
const startMcpOauth = vi.fn();
vi.mock('@/pages/ChatAgent/utils/api/mcpOauth', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api/mcpOauth')>()),
  startPendingMcpOauth: (...args: unknown[]) => startPendingMcpOauth(...args),
  startMcpOauth: (...args: unknown[]) => startMcpOauth(...args),
}));

const navigate = vi.fn();
vi.mock('react-router', async (importOriginal) => ({
  ...(await importOriginal<typeof import('react-router')>()),
  useNavigate: () => navigate,
}));

// Inline dropdown: jsdom does not drive Radix portals.
vi.mock('@/components/ui/dropdown-menu', () => ({
  DropdownMenu: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
  DropdownMenuTrigger: ({ children }: { children: React.ReactNode }) => <>{children}</>,
  DropdownMenuContent: ({ children }: { children: React.ReactNode }) => <div role="menu">{children}</div>,
  DropdownMenuItem: ({ children, onSelect, disabled }: { children: React.ReactNode; onSelect?: () => void; disabled?: boolean }) => (
    <button role="menuitem" disabled={disabled} onClick={() => onSelect?.()}>{children}</button>
  ),
}));

import { ConnectorsTab } from '../ConnectorsTab';
import { ConnectConsent } from '@/pages/Plugins/components/ConnectConsent';

const onClose = vi.fn();

/** The tab as the app shell mounts it, with the one dialog that asks a
 *  connect's question. */
const renderTab = () =>
  renderWithProviders(
    <>
      <ConnectorsTab workspaceId="ws-1" workspaceName="Research" onClose={onClose} onCovered={vi.fn()} />
      <ConnectConsent />
    </>,
  );
import { toast } from '@/components/ui/use-toast';

// A navigation that never unloads: the stub records the vendor's address and
// the page stays, as it does when the desktop app sends the address to the
// system browser, or a "leave this page?" prompt is answered Stay. The page
// leaving is a `pagehide` the test dispatches itself.
const realLocation = window.location;
const assign = vi.fn();
const WORKSPACE_PATH = '/chat/ws-1';
Object.defineProperty(window, 'location', {
  configurable: true,
  value: {
    href: `http://localhost${WORKSPACE_PATH}`,
    origin: 'http://localhost',
    pathname: WORKSPACE_PATH,
    assign,
  },
});
afterAll(() => {
  Object.defineProperty(window, 'location', { configurable: true, value: realLocation });
});

function makeServer(name: string, overrides: Partial<EffectiveServer> = {}): EffectiveServer {
  return {
    name,
    origin: 'user',
    transport: 'stdio',
    enabled: true,
    editable: true,
    status: 'connected',
    error: '',
    tool_count: 0,
    tools: [],
    missing_secrets: [],
    env_refs: [],
    header_refs: [],
    description: '',
    instruction: '',
    tool_exposure_mode: 'summary',
    command: 'npx',
    args: [],
    url: null,
    config_version: 1,
    ...overrides,
  };
}

/** The notice before the vendor's page: nothing starts until it is confirmed. */
async function continueToVendor() {
  const notice = await screen.findByRole('dialog', { name: 'Sign in to good_name' });
  fireEvent.click(within(notice).getByRole('button', { name: 'Continue to example.com' }));
}

function makeList(servers: EffectiveServer[], maxServers = 20): EffectiveServerList {
  return { servers, sandbox_running: true, max_servers: maxServers, config_version: 1 };
}

/** Only the count reaches the tab, so the rows can stay bare. */
function makeCatalog(count: number, maxServers: number): CatalogServerList {
  return {
    servers: Array.from(
      { length: count },
      (_, i) => ({ name: `s${i}`, header_refs: [], env_refs: [] }) as unknown as CatalogServerList['servers'][number],
    ),
    max_servers: maxServers,
  };
}

beforeEach(() => {
  vi.clearAllMocks();
  listData = makeList([]);
  catalogData = makeCatalog(0, 20);
  registry = async () => [];
  inShell = false;
  sessionStorage.clear();
});

afterEach(() => {
  // The page "leaves" once, between tests, so a sign-in a test started and
  // never saw out marks nothing in the next test's storage.
  window.dispatchEvent(new Event('pagehide'));
  vi.useRealTimers();
});

describe('ConnectorsTab — submit error formatting', () => {
  it('renders FastAPI array-shaped validation detail as readable text (not [object Object])', async () => {
    // FastAPI 422 validation list — must be flattened, not stringified.
    mutateAsync.add.mockRejectedValue({
      response: {
        data: {
          detail: [
            { loc: ['body', 'url'], msg: 'field required', type: 'value_error.missing' },
          ],
        },
      },
    });

    renderTab();

    // Open the add-server modal, give it a valid name, and submit.
    fireEvent.click(screen.getByRole('button', { name: /add connector/i }));
    fireEvent.change(screen.getByTestId('mcp-entry'), { target: { value: 'npx -y @scope/thing' } });
    fireEvent.change(screen.getByPlaceholderText('my_server'), { target: { value: 'good_name' } });
    fireEvent.click(screen.getByRole('button', { name: /^add$/i }));

    const expected = 'body.url: field required';
    await waitFor(() => expect(screen.getByText(expected)).toBeInTheDocument());
    // The flattened message must not collapse to the object placeholder.
    expect(screen.queryByText('[object Object]')).not.toBeInTheDocument();
  });
});

describe('ConnectorsTab: validate first', () => {
  const fillAndSubmit = () => {
    fireEvent.click(screen.getByRole('button', { name: /add connector/i }));
    fireEvent.change(screen.getByTestId('mcp-entry'), { target: { value: 'https://mcp.example.com/mcp' } });
    fireEvent.change(screen.getByPlaceholderText('my_server'), { target: { value: 'good_name' } });
    fireEvent.click(screen.getByRole('button', { name: /^add$/i }));
  };

  it('shows each failed server and its reason inline when the check turns the save down', async () => {
    mutateAsync.add.mockRejectedValueOnce({
      response: {
        status: 422,
        data: {
          detail: {
            code: 'mcp_check_failed',
            failures: [{ server: 'good_name', verdict: 'unreachable', reason: 'Connection refused.' }],
          },
        },
      },
    });
    renderTab();
    fillAndSubmit();

    const box = await screen.findByTestId('mcp-check-failures');
    expect(box).toHaveTextContent('good_name');
    expect(box).toHaveTextContent('Connection refused.');
  });

  it('starts a pending sign-in for this workspace when the save needs one', async () => {
    mutateAsync.add.mockRejectedValueOnce({
      response: {
        status: 409,
        data: {
          detail: {
            code: 'mcp_sign_in_required',
            servers: [{ server: 'good_name', url: 'https://mcp.example.com/mcp' }],
          },
        },
      },
    });
    startPendingMcpOauth.mockResolvedValueOnce(null);
    renderTab();
    fillAndSubmit();

    await continueToVendor();
    await waitFor(() => expect(startPendingMcpOauth).toHaveBeenCalledTimes(1));
    expect(startPendingMcpOauth.mock.calls[0][0]).toMatchObject({
      kind: 'workspace_server',
      workspaceId: 'ws-1',
      server: expect.objectContaining({ name: 'good_name', url: 'https://mcp.example.com/mcp' }),
    });
  });
});

describe('ConnectorsTab: a sign-in that saves the server', () => {
  const URL = 'https://mcp.example.com/mcp';
  const signInNeeded = () =>
    mutateAsync.add.mockRejectedValueOnce({
      response: {
        status: 409,
        data: { detail: { code: 'mcp_sign_in_required', servers: [{ server: 'good_name', url: URL }] } },
      },
    });
  const started = {
    authorize_url: 'https://vendor.test/authorize',
    state: 'st-1',
    server: 'good_name',
    kind: 'workspace_server',
  };
  const fillAndSubmit = () => {
    fireEvent.click(screen.getByRole('button', { name: /add connector/i }));
    fireEvent.change(screen.getByTestId('mcp-entry'), { target: { value: URL } });
    fireEvent.change(screen.getByPlaceholderText('my_server'), { target: { value: 'good_name' } });
    fireEvent.click(screen.getByRole('button', { name: /^add$/i }));
  };
  // The connects that left this page, as a return without an answer reads them.
  const markers = () => {
    const records: Array<{ server: string; from: string; left: boolean }> = JSON.parse(
      sessionStorage.getItem('mcp:connect-started') ?? '[]',
    );
    return records.filter((r) => r.left).map(({ server, from }) => ({ server, from }));
  };

  // The desktop app opens the vendor's page in the system browser and this
  // page stays, for up to ten minutes if the user walks away from it. The form
  // used to hold the user all that time.
  it('closes the form once the desktop app has taken the sign-in to the browser', async () => {
    inShell = true;
    signInNeeded();
    startPendingMcpOauth.mockResolvedValueOnce(started);
    renderTab();
    fillAndSubmit();

    await continueToVendor();
    await waitFor(() => expect(assign).toHaveBeenCalledWith('https://vendor.test/authorize'));
    await waitFor(() => expect(screen.queryByTestId('mcp-entry')).not.toBeInTheDocument());
    expect(toast).toHaveBeenCalledWith({
      title: 'Sign-in opened in your browser',
      description: 'Finish signing in to "good_name" there. Nothing is saved until you do.',
    });
    // Nothing has left yet, so nothing is waiting to be called abandoned.
    expect(markers()).toEqual([]);
    // The rest of the tab is the user's again.
    expect(screen.getByRole('button', { name: /add connector/i })).toBeEnabled();

    // The page going is a reload here, with the flow still live in the system
    // browser; only the shell's timeout, which brings the window back, ends it.
    window.dispatchEvent(new Event('pagehide'));
    expect(markers()).toEqual([]);
  });

  // In a browser the page leaves, and a navigation that did not (refused, or a
  // "leave this page?" prompt answered Stay) must not leave the form locked.
  it('gives the form back when the page never left for the vendor', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    signInNeeded();
    startPendingMcpOauth.mockResolvedValueOnce(started);
    renderTab();
    fillAndSubmit();

    await continueToVendor();
    await waitFor(() => expect(assign).toHaveBeenCalledTimes(1));
    expect(screen.getByTestId('mcp-submit')).toHaveTextContent('Opening sign-in');
    expect(screen.getByTestId('mcp-submit')).toBeDisabled();

    await act(async () => {
      vi.advanceTimersByTime(5_000);
    });
    expect(screen.getByTestId('mcp-submit')).toBeEnabled();
    expect(screen.getByTestId('mcp-submit')).toHaveTextContent(/^Add$/);
    expect(screen.getByTestId('mcp-entry')).toHaveValue(URL);
    expect(toast).not.toHaveBeenCalled();
    // A page that leaves later, for any other reason, is not this sign-in.
    window.dispatchEvent(new Event('pagehide'));
    expect(markers()).toEqual([]);
  });

  it('keeps the form while the page leaves, and marks the sign-in on this page', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    signInNeeded();
    startPendingMcpOauth.mockResolvedValueOnce(started);
    renderTab();
    fillAndSubmit();

    await continueToVendor();
    await waitFor(() => expect(assign).toHaveBeenCalledTimes(1));
    window.dispatchEvent(new Event('pagehide'));
    // Back from the vendor's page lands here, so this page explains it.
    expect(markers()).toEqual([{ server: 'good_name', from: WORKSPACE_PATH }]);

    await act(async () => {
      vi.advanceTimersByTime(5_000);
    });
    expect(screen.getByTestId('mcp-submit')).toBeDisabled();
  });

  // A brokerage's consent comes before its vendor's page. With the registry
  // still unanswered the connect read the address as no vendor at all, sent no
  // capability selection, and the start was refused for want of one.
  it("asks a brokerage's consent even when the registry had not answered yet", async () => {
    registry = async () => [
      {
        name: 'ibkr',
        label: 'Interactive Brokers',
        url: URL,
        site: 'example.com',
        description: '',
        native_callback_only: false,
        exclusive_connection: false,
        capabilities: [
          { key: 'market_data', tone: 'neutral' },
          { key: 'staged_orders', tone: 'caution', rung: true },
        ],
      },
    ];
    signInNeeded();
    startPendingMcpOauth.mockResolvedValueOnce(started);
    renderTab();
    fillAndSubmit();

    const consent = await screen.findByRole('dialog', { name: /Connect “/ });
    expect(startPendingMcpOauth).not.toHaveBeenCalled();
    fireEvent.click(within(consent).getByRole('button', { name: 'Connect' }));

    await waitFor(() => expect(startPendingMcpOauth).toHaveBeenCalledTimes(1));
    expect(startPendingMcpOauth.mock.calls[0][2]).toMatchObject({
      grantedCapabilities: ['market_data', 'staged_orders'],
    });
  });

  it('says so in the form when the registry cannot be read', async () => {
    registry = async () => {
      throw new Error('Brokerage registry unavailable');
    };
    signInNeeded();
    renderTab();
    fillAndSubmit();

    expect(await screen.findByText('Brokerage registry unavailable')).toBeInTheDocument();
    expect(startPendingMcpOauth).not.toHaveBeenCalled();
    expect(screen.getByTestId('mcp-submit')).toBeEnabled();
  });
});

describe('ConnectorsTab: account servers', () => {
  it('holds Add at the account cap, with the reason on it', () => {
    // The catalog counts servers switched off account-wide, which this
    // workspace's list leaves out, so a list of one can still be at the cap.
    listData = makeList([makeServer('a')], 3);
    catalogData = makeCatalog(3, 3);
    renderTab();

    const reason = 'Your account is at its limit of 3 connectors. Remove one in Plugins first.';
    const button = screen.getByRole('button', { name: /add connector/i });
    expect(button).toBeDisabled();
    expect(button).toHaveAttribute('title', reason);
  });

  it('does not count this list against the cap, and shows a 409 in the form', async () => {
    // Two rows here against a cap of two is not a full account: the gate reads
    // the catalog, and a refusal it misses lands where the user is typing.
    listData = makeList([makeServer('a'), makeServer('b')], 2);
    catalogData = makeCatalog(2, 3);
    mutateAsync.add.mockRejectedValue({
      response: { status: 409, data: { detail: 'You already have a server named good_name.' } },
    });
    renderTab();

    fireEvent.click(screen.getByRole('button', { name: /add connector/i }));
    expect(screen.getByText(/switches it on only in this workspace/i)).toBeInTheDocument();
    fireEvent.change(screen.getByTestId('mcp-entry'), { target: { value: 'npx -y @scope/thing' } });
    fireEvent.change(screen.getByPlaceholderText('my_server'), { target: { value: 'good_name' } });
    fireEvent.click(screen.getByRole('button', { name: /^add$/i }));

    await waitFor(() =>
      expect(screen.getByText('You already have a server named good_name.')).toBeInTheDocument(),
    );
  });

  it('sends "Set up NAME" to the account vault with the name prefilled', () => {
    listData = makeList([
      makeServer('needs', { status: 'needs_secret', missing_secrets: ['MY_API_KEY'] }),
    ]);
    renderTab();

    fireEvent.click(screen.getByRole('button', { name: 'Set up MY_API_KEY' }));
    expect(navigate).toHaveBeenCalledWith('/plugins?tab=secrets&secret=MY_API_KEY');
  });

  it('names the account reach in the save label', () => {
    // The row sits in one workspace's list, but the edit rewrites the account
    // connector every workspace reads, and the plain "Save" did not say so.
    listData = makeList([makeServer('shared')]);
    renderTab();

    fireEvent.click(screen.getByRole('menuitem', { name: 'Edit' }));
    expect(screen.getByText('Edit connector')).toBeInTheDocument();
    expect(screen.getByTestId('mcp-submit')).toHaveTextContent('Save for all workspaces');
  });
});

describe('ConnectorsTab — auto-resolve pending servers', () => {
  it('probes a pending server once when the sandbox is running', async () => {
    listData = makeList([makeServer('pend', { status: 'pending' })]);
    mutateAsync.discover.mockResolvedValue({ status: 'connected', tools: [], error: '' });
    renderTab();

    // A fresh pending server shouldn't sit on a dead pill — it gets probed.
    await waitFor(() => expect(mutateAsync.discover).toHaveBeenCalledWith('pend'));
    expect(mutateAsync.discover).toHaveBeenCalledTimes(1);
  });

  it('does NOT probe when the sandbox is stopped (nothing to discover against)', async () => {
    listData = { ...makeList([makeServer('pend', { status: 'pending' })]), sandbox_running: false };
    renderTab();

    await waitFor(() => expect(screen.getByTestId('setting-pend')).toBeInTheDocument());
    expect(mutateAsync.discover).not.toHaveBeenCalled();
  });

  it('does NOT probe a disabled pending server (it reads as Disabled)', async () => {
    listData = makeList([makeServer('off', { status: 'pending', enabled: false })]);
    renderTab();

    await waitFor(() => expect(screen.getByTestId('setting-off')).toBeInTheDocument());
    expect(mutateAsync.discover).not.toHaveBeenCalled();
  });

  it('does NOT probe an OAuth row — discovery is host-side and the backend 409s', async () => {
    // The gate that keeps this and the list query's self-stopping poll in
    // agreement: probing here would 409, and counting it there would poll
    // forever on a server no probe can ever resolve.
    listData = makeList([
      makeServer('oauth_row', { origin: 'user', status: 'pending', oauth_status: 'connected' }),
    ]);
    renderTab();

    await waitFor(() => expect(screen.getByTestId('setting-oauth_row')).toBeInTheDocument());
    expect(mutateAsync.discover).not.toHaveBeenCalled();
  });

  it('does NOT probe a builtin (always connected, process-global)', async () => {
    listData = makeList([makeServer('builtin_row', { origin: 'builtin', status: 'pending' })]);
    renderTab();

    await waitFor(() => expect(screen.getByTestId('setting-builtin_row')).toBeInTheDocument());
    expect(mutateAsync.discover).not.toHaveBeenCalled();
  });

  it('does NOT re-probe a connected server', async () => {
    listData = makeList([makeServer('ok', { status: 'connected' })]);
    renderTab();

    await waitFor(() => expect(screen.getByTestId('setting-ok')).toBeInTheDocument());
    expect(mutateAsync.discover).not.toHaveBeenCalled();
  });
});

describe('ConnectorsTab: the list', () => {
  const builtin = (name: string, over: Partial<EffectiveServer> = {}) =>
    makeServer(name, { origin: 'builtin', editable: false, plugin_name: 'market-data', ...over });
  const group = (name: string) => screen.getByRole('checkbox', { name: `All of ${name}` });

  it("groups by plugin, the user's own first, whatever is switched off", () => {
    listData = makeList([
      builtin('prices'),
      makeServer('zeta', { enabled: false, status: 'disabled' }),
      builtin('macro', { enabled: false, status: 'disabled' }),
      makeServer('alpha'),
    ]);
    renderTab();
    expect(screen.getAllByRole('heading', { level: 3 }).map((h) => h.textContent)).toEqual([
      'Added by you1 of 2 on',
      'market-data1 of 2 on',
    ]);
    expect(screen.getAllByRole('listitem').map((li) => li.dataset.testid)).toEqual([
      'setting-alpha', 'setting-zeta', 'setting-macro', 'setting-prices',
    ]);
  });

  it("switches the rest of a group on, leaving what the account holds off", async () => {
    listData = makeList([
      builtin('prices'),
      builtin('macro', { enabled: false, status: 'disabled', disabled_scope: 'workspace' }),
      builtin('options', { enabled: false, status: 'disabled', disabled_scope: 'user' }),
    ]);
    renderTab();
    expect(group('market-data')).toHaveAttribute('aria-checked', 'mixed');
    fireEvent.click(group('market-data'));
    await waitFor(() => expect(api.setWorkspaceMcpServerEnabled).toHaveBeenCalled());
    expect(api.setWorkspaceMcpServerEnabled.mock.calls).toEqual([['ws-1', 'macro', true]]);
    expect(screen.getByRole('switch', { name: 'Enable options' })).toBeDisabled();
  });

  it('says how many of a group were refused, and why', async () => {
    api.setWorkspaceMcpServerEnabled.mockRejectedValue({
      response: { status: 409, data: { detail: 'Not now.' } },
    });
    listData = makeList([builtin('prices'), builtin('macro')]);
    renderTab();
    fireEvent.click(group('market-data'));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        expect.objectContaining({ title: "2 connectors couldn't be changed", description: 'Not now.' }),
      ),
    );
    api.setWorkspaceMcpServerEnabled.mockResolvedValue({});
  });

  it('starts a sign-in from the row that lost it', async () => {
    listData = makeList([
      makeServer('good_name', {
        transport: 'http', url: 'https://mcp.example.com/mcp', oauth_status: 'needs_reauth',
        status: 'needs_secret', missing_secrets: ['STALE'],
      }),
    ]);
    startMcpOauth.mockResolvedValueOnce(null);
    renderTab();
    // One next step: whatever else the row last knew predates the sign-in.
    expect(screen.queryByRole('button', { name: /set up/i })).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));
    await waitFor(() => expect(startMcpOauth).toHaveBeenCalled());
    expect(startMcpOauth.mock.calls[0][0]).toBe('good_name');
  });

  it('sends an organization connector to its own sign-in on Plugins', () => {
    listData = makeList([
      makeServer('org_crm', { origin: 'org', editable: false, transport: 'http', oauth_status: 'needs_reauth' }),
    ]);
    renderTab();
    fireEvent.click(screen.getByRole('button', { name: 'Sign in' }));
    expect(navigate).toHaveBeenCalledWith('/plugins?tab=mcp');
    expect(onClose).toHaveBeenCalled();
    expect(startMcpOauth).not.toHaveBeenCalled();
  });

  it('finds by name, purpose or plugin, opening a folded group on what it found', () => {
    listData = makeList(
      ['a1', 'a2', 'a3', 'a4', 'a5', 'prices'].map((name) =>
        builtin(name, name === 'a3' ? { description: 'Rates and calendars' } : {}),
      ),
    );
    renderTab();
    expect(screen.queryByTestId('setting-a3')).toBeNull();
    const search = screen.getByRole('searchbox', { name: 'Search connectors' });
    fireEvent.change(search, { target: { value: 'calendars' } });
    expect(screen.getAllByRole('listitem')).toHaveLength(1);
    expect(screen.getByTestId('setting-a3')).toBeInTheDocument();
    fireEvent.change(search, { target: { value: 'market' } });
    expect(screen.getAllByRole('listitem')).toHaveLength(6);
    fireEvent.change(search, { target: { value: 'zzz' } });
    expect(screen.getByText('Nothing matches your search.')).toBeInTheDocument();
  });

  it('refreshes the tools and says what came of it', async () => {
    listData = makeList([builtin('prices')]);
    renderTab();
    expect(screen.getByRole('status')).toHaveTextContent('Switches here change Research only.');
    fireEvent.click(screen.getByRole('button', { name: 'Refresh tools' }));
    expect(await screen.findByText('Tools refreshed. Skills were skipped.')).toBeInTheDocument();
    expect(api.refreshWorkspace).toHaveBeenCalledWith('ws-1');
  });

  it("opens a connector's page, and a broker's on its own", () => {
    listData = makeList([makeServer('linear'), makeServer('robinhood', { editable: false })]);
    renderTab();
    fireEvent.click(screen.getByRole('button', { name: 'linear' }));
    expect(onClose).toHaveBeenCalled();
    expect(navigate.mock.calls[0][0]).toContain('detail=server');
    fireEvent.click(screen.getByRole('button', { name: 'robinhood' }));
    expect(navigate.mock.calls[1][0]).toContain('detail=brokerage');
  });

  it('keeps its form under the question a sign-in asks', () => {
    renderTab();
    fireEvent.click(screen.getByRole('button', { name: /add connector/i }));
    const layer = Number(screen.getByRole('dialog', { name: 'Add connector' }).parentElement!.style.zIndex);
    // 1010 is the window's, 1015 a brokerage's consent (PluginDialog).
    expect(layer).toBeGreaterThan(1010);
    expect(layer).toBeLessThan(1015);
  });

  it('takes a pasted config that holds several on to the import, still pasted', () => {
    renderTab();
    fireEvent.click(screen.getByRole('button', { name: /add connector/i }));
    const config = JSON.stringify({
      mcpServers: { one: { url: 'https://one.example.com/mcp' }, two: { url: 'https://two.example.com/mcp' } },
    });
    fireEvent.change(screen.getByTestId('mcp-entry'), { target: { value: config } });
    fireEvent.click(screen.getByRole('button', { name: 'Import all 2' }));
    expect(screen.getByDisplayValue(config)).toBeInTheDocument();
  });

  it('still imports all of them after the first one is edited', () => {
    renderTab();
    fireEvent.click(screen.getByRole('button', { name: /add connector/i }));
    const entry = screen.getByTestId('mcp-entry');
    fireEvent.change(entry, {
      target: { value: '{"one":{"url":"https://one.example.com/mcp"},"two":{"command":"npx"}}' },
    });
    fireEvent.change(entry, { target: { value: 'https://uno.example.com/mcp' } });
    fireEvent.click(screen.getByRole('button', { name: 'Import all 2' }));
    const sent = screen.getByDisplayValue(/"two"/) as HTMLTextAreaElement;
    expect(sent.value).toContain('uno.example.com');
    expect(sent.value).not.toContain('one.example.com');
  });

  it('forgets a pasted config once the field is emptied', () => {
    renderTab();
    fireEvent.click(screen.getByRole('button', { name: /add connector/i }));
    const entry = screen.getByTestId('mcp-entry');
    fireEvent.change(entry, {
      target: { value: '{"one":{"url":"https://one.example.com/mcp"},"two":{"command":"npx"}}' },
    });
    fireEvent.change(entry, { target: { value: '' } });
    fireEvent.change(entry, { target: { value: 'https://uno.example.com/mcp' } });
    expect(screen.queryByRole('button', { name: /Import all/ })).toBeNull();
  });
});
