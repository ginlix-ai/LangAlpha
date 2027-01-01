import { describe, expect, it, vi, beforeEach } from 'vitest';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type {
  Brokerage,
  CatalogServer,
  OrderAttempt,
  OrderSummary,
} from '@/pages/ChatAgent/utils/api';
import { queryKeys } from '@/lib/queryKeys';
import { httpCatalogServer } from '@/test/factories';
import Orders from '../Orders';
import OrdersRedirect from '../OrdersRedirect';

/**
 * The tab's own job, as opposed to the list's: turn the address bar into a
 * server query, and open the `?detail=order:<id>` overlay against the ledger
 * rather than against whatever row happened to be loaded.
 */

const ATTEMPT = '11111111-2222-4333-8444-555555555555';

const getOrders = vi.fn();
const getOrder = vi.fn();
const getOrderFacets = vi.fn();

const MOOMOO: Brokerage = {
  name: 'moomoo',
  label: 'moomoo',
  url: 'https://mcp.moomoo.com/mcp',
  site: 'moomoo.com',
  description: 'Balances, positions, and order placement.',
  native_callback_only: false,
  exclusive_connection: false,
  capabilities: [{ key: 'trading', tone: 'danger', rung: true }],
};

// The page reads the same catalog the Plugins page does to tell "no orders
// yet" from "no broker to place one", so both halves of that answer are
// fixtures here.
let catalogServers: CatalogServer[] = [];

vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ userId: 'local-dev-user' }) }));
// Mocked at the module, not the barrel: the broker check imports these clients
// itself, when its queries run.
vi.mock('@/packs/finance/tradingPlans/api', () => ({ getTradingPlans: vi.fn(async () => []) }));
vi.mock('@/api/tradingPermission', () => ({
  getTradingPermission: vi.fn(async () => ({ level: 'plan_first', paper_level: 'plan_first', agreement_version: 1 })),
}));

vi.mock('@/packs/finance/plugins/brokerageApi', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/packs/finance/plugins/brokerageApi')>()),
  getBrokerages: vi.fn(async () => [MOOMOO]),
}));

vi.mock('@/pages/ChatAgent/utils/api/mcp', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api/mcp')>()),
  getMcpCatalog: vi.fn(async () => ({
    servers: catalogServers,
    max_servers: 50,
  })),
}));

vi.mock('@/pages/ChatAgent/utils/api', async (importOriginal) => {
  const actual = await importOriginal<
    typeof import('@/pages/ChatAgent/utils/api')
  >();
  return {
    ...actual,
    getOrders: (...args: unknown[]) => getOrders(...args),
    getOrder: (...args: unknown[]) => getOrder(...args),
    getOrderFacets: () => getOrderFacets(),
  };
});

function attempt(overrides: Partial<OrderAttempt> = {}): OrderAttempt {
  return {
    attempt_id: ATTEMPT,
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
    status: 'failed',
    approval_required: true,
    decided_at: '2026-09-09T06:51:19+00:00',
    decision_message: 'go ahead',
    executed_at: '2026-09-09T06:51:20+00:00',
    completed_at: '2026-09-09T06:51:25+00:00',
    vendor_order_id: '900104',
    filled_qty: null,
    avg_fill_price: null,
    fees: null,
    action_url: null,
    route: { market: '100' },
    failure: { kind: 'vendor', code: '-1', message: 'insufficient funds' },
    parent_attempt_id: null,
    created_at: '2026-09-09T06:51:19+00:00',
    updated_at: '2026-09-09T06:51:25+00:00',
    ...overrides,
  };
}

/** The same sale of AAPL, priced the way one order type is. */
function priced(
  prices: Pick<OrderSummary, 'order_type' | 'limit_price' | 'stop_price'>,
): OrderAttempt {
  return attempt({
    order: {
      asset_class: 'equity',
      instrument: { kind: 'equity', symbol: 'AAPL', venue: 'US' },
      side: 'sell',
      qty: '12',
      currency: 'USD',
      ...prices,
    },
  });
}

/** What a detail field reads, found by its label. */
function fieldValue(dialog: HTMLElement, label: string): Element | null {
  return within(dialog).getByText(label).nextElementSibling;
}

/** The ids and codes, which the panel keeps folded. */
async function technical(): Promise<HTMLElement> {
  await userEvent.click(await screen.findByRole('button', { name: 'Technical details' }));
  return screen.getByRole('dialog');
}

function renderPage(path: string) {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  // The app shell's read, which says the server runs the pack at all.
  client.setQueryData(queryKeys.features.list(), { features: [], packs: ['finance'] });
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <Orders />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  catalogServers = [
    httpCatalogServer({ name: 'moomoo', url: MOOMOO.url, oauth_status: 'connected' }),
  ];
  getOrders.mockReset();
  getOrder.mockReset();
  getOrders.mockResolvedValue({ items: [attempt()], next_cursor: null });
  getOrder.mockResolvedValue(attempt());
  getOrderFacets.mockResolvedValue({ vendors: ['moomoo'], modes: ['paper'], asset_classes: ['equity'], handed_off: false });
  localStorage.clear();
});

describe('the orders page', () => {
  it('turns the address bar into the server query', async () => {
    renderPage('/orders?vendor=moomoo&mode=paper&state=unfilled&asset_class=equity');
    await waitFor(() => expect(getOrders).toHaveBeenCalled());
    expect(getOrders.mock.calls[0][0]).toEqual({
      vendor: 'moomoo',
      mode: 'paper',
      state: 'unfilled',
      asset_class: 'equity',
    });
  });

  it('asks for nothing it was not asked for', async () => {
    renderPage('/orders');
    await waitFor(() => expect(getOrders).toHaveBeenCalled());
    expect(getOrders.mock.calls[0][0]).toEqual({
      vendor: null,
      mode: null,
      state: null,
      asset_class: null,
    });
  });

  it('opens the detail overlay straight from the url', async () => {
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    // The list is a query container, which would hold a fixed overlay to itself in Safari before 18.4.
    expect(dialog.closest('.orders')).toBeNull();
    expect(getOrder).toHaveBeenCalledWith(ATTEMPT);
    await waitFor(() =>
      expect(dialog).toHaveTextContent('insufficient funds'),
    );
    // The timeline, the verdict and the way back to the conversation.
    expect(dialog).toHaveTextContent('go ahead');
    expect(dialog).toHaveTextContent('Open the conversation');
    expect(dialog).toHaveTextContent('••••4567');
    expect(dialog).not.toHaveTextContent('1234567');
  });

  it('opens the overlay when a row is clicked', async () => {
    renderPage('/orders');
    const row = await screen.findByTestId(`order-row-${ATTEMPT}`);
    await userEvent.click(within(row).getByRole('button', { name: 'Buy 12 AAPL' }));
    expect(await screen.findByRole('dialog')).toBeInTheDocument();
  });

  it('says the ledger is empty rather than that the filters missed', async () => {
    getOrders.mockResolvedValue({ items: [], next_cursor: null });
    renderPage('/orders');
    expect(
      await screen.findByText(/No orders yet/),
    ).toBeInTheDocument();
  });

  it('points at the connections when there is no broker to place one', async () => {
    catalogServers = [];
    getOrders.mockResolvedValue({ items: [], next_cursor: null });
    renderPage('/orders');
    // Both halves of that answer load their clients on demand.
    expect(await screen.findByText(/No brokerage connected/, {}, { timeout: 5000 })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Connect a brokerage' })).toBeInTheDocument();
    expect(screen.queryByText(/No orders yet/)).toBeNull();
  });

  it('says which orders it lists', async () => {
    renderPage('/orders');
    expect(await screen.findByText(/lists only orders placed through .+ Agent/)).toBeInTheDocument();
  });

  it('says the filters missed when there are filters', async () => {
    getOrders.mockResolvedValue({ items: [], next_cursor: null });
    renderPage('/orders?vendor=robinhood');
    expect(
      await screen.findByText('No orders match these filters.'),
    ).toBeInTheDocument();
  });

  it('says which order an amend acted on, and how long it was to stand', async () => {
    const target = '11111111-2222-4333-8444-555555555555';
    getOrder.mockResolvedValue(
      attempt({
        action: 'cancel',
        order: { target_ref: target, time_in_force: 'overnight_next_day' },
      }),
    );
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(dialog).toHaveTextContent('Overnight into the next day'));
    expect(fieldValue(await technical(), 'Target order')).toHaveTextContent(target);
  });

  it('offers the broker link for an instruction only the user can finish', async () => {
    getOrder.mockResolvedValue(
      attempt({
        action: 'stage',
        mode: 'staged',
        status: 'pending_confirm',
        action_url: 'https://example.com/staged/abc123',
      }),
    );
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    await screen.findByRole('dialog');
    const link = await screen.findByTestId('order-action-link');
    expect(link).toHaveAttribute('href', 'https://example.com/staged/abc123');
    expect(link).toHaveAttribute('rel', 'noopener noreferrer');
    expect(link).toHaveTextContent('Open in moomoo');
  });

  it('names an approval the order waits on as an approval, not a broker order', async () => {
    getOrder.mockResolvedValue(
      attempt({
        status: 'pending_confirm',
        vendor_order_id: 'apr-1',
        route: { approval_id: 'apr-1' },
        failure: null,
      }),
    );
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    expect(fieldValue(await technical(), 'Approval ID')).toHaveTextContent('apr-1');
    expect(within(dialog).queryByText('Broker order')).toBeNull();
  });

  it('offers no broker link when the vendor sent none', async () => {
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    await screen.findByRole('dialog');
    expect(screen.queryByTestId('order-action-link')).toBeNull();
  });

  /**
   * What actually filled is the answer the ledger keeps and the frozen receipt
   * in the thread cannot.
   */
  it('shows what filled and what it cost', async () => {
    getOrder.mockResolvedValue(
      attempt({
        status: 'partially_filled',
        filled_qty: '4',
        avg_fill_price: '180.25',
        fees: { amount: '0.99', currency: 'USD' },
      }),
    );
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(fieldValue(dialog, 'Filled')).toHaveTextContent('4 at $180.25'));
    expect(fieldValue(dialog, 'Fees')).toHaveTextContent('$0.99');
  });

  // A live order still working comes back with a filled quantity of 0 and an
  // average price of 0. That is the broker saying nothing has happened yet.
  it('draws no fill block for a vendor zero', async () => {
    getOrder.mockResolvedValue(
      attempt({ status: 'working', filled_qty: '0', avg_fill_price: '0' }),
    );
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(dialog).toHaveTextContent('Limit $180.50'));
    expect(within(dialog).queryByText('Filled')).toBeNull();
  });

  it('draws no fill block for an order that never filled', async () => {
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(dialog).toHaveTextContent('insufficient funds'));
    expect(within(dialog).queryByText('Filled')).toBeNull();
  });

  it('hides a fill with the other amounts', async () => {
    localStorage.setItem('portfolio_values_hidden', 'true');
    getOrder.mockResolvedValue(
      attempt({ status: 'filled', filled_qty: '12', avg_fill_price: '180.25' }),
    );
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(dialog).toHaveTextContent('•••• at ••••'));
    expect(dialog).not.toHaveTextContent('$180.25');
  });

  // The trigger once appeared nowhere on the page.
  it('says both prices of a stop-limit order', async () => {
    getOrder.mockResolvedValue(
      priced({ order_type: 'stop_limit', stop_price: '178.00', limit_price: '177.50' }),
    );
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(dialog).toHaveTextContent('Stop limit $177.50'));
    expect(fieldValue(dialog, 'Stop price')).toHaveTextContent('$178.00');
  });

  it('gives a limit order only its limit price', async () => {
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(fieldValue(dialog, 'Order')).toHaveTextContent('Limit $180.50'));
    expect(dialog).not.toHaveTextContent('Stop price');
  });

  it('gives a stop order only its stop price', async () => {
    getOrder.mockResolvedValue(priced({ order_type: 'stop', stop_price: '178.00' }));
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(fieldValue(dialog, 'Order')).toHaveTextContent('Stop $178.00'));
    expect(dialog).not.toHaveTextContent('Stop price');
  });

  // A blank price field reads as a price the ledger lost, and a market order
  // never had one.
  it('draws no price field for a market order', async () => {
    getOrder.mockResolvedValue(priced({ order_type: 'market' }));
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(fieldValue(dialog, 'Order')?.textContent).toBe('Market'));
    expect(dialog).not.toHaveTextContent('Stop price');
  });

  it('hides both prices with the other amounts', async () => {
    localStorage.setItem('portfolio_values_hidden', 'true');
    getOrder.mockResolvedValue(
      priced({ order_type: 'stop_limit', stop_price: '178.00', limit_price: '177.50' }),
    );
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(fieldValue(dialog, 'Order')).toHaveTextContent('Stop limit ••••'));
    expect(fieldValue(dialog, 'Stop price')).toHaveTextContent('••••');
    expect(dialog).not.toHaveTextContent('$177.50');
    expect(dialog).not.toHaveTextContent('$178.00');
  });

  /**
   * A staged instruction that reached the vendor is not on a market: it waits
   * in the broker's own client for the user to confirm, and expires in seven
   * days. The row and the panel say so in the same words the thread does.
   */
  it('says a staged order is waiting to be confirmed, not that it was sent', async () => {
    const staged = attempt({ mode: 'staged', action: 'stage', status: 'submitted' });
    getOrders.mockResolvedValue({ items: [staged], next_cursor: null });
    getOrder.mockResolvedValue(staged);
    renderPage(`/orders?detail=order:${ATTEMPT}`);

    const row = await screen.findByTestId(`order-row-${ATTEMPT}`);
    const pill = within(row).getByTestId('order-status-submitted');
    expect(pill).toHaveTextContent('Staged');
    expect(pill).toHaveAttribute('title', 'Staged, confirm in moomoo');
    const dialog = await screen.findByRole('dialog');
    await waitFor(() =>
      expect(within(dialog).getByTestId('order-status-submitted')).toHaveTextContent(
        'Staged, confirm in moomoo',
      ),
    );
    expect(screen.queryByText('Sent to the brokerage')).toBeNull();
  });

  it('leaves a live order on the word it had', async () => {
    const live = attempt({ mode: 'live', status: 'submitted' });
    getOrders.mockResolvedValue({ items: [live], next_cursor: null });
    renderPage('/orders');
    const row = await screen.findByTestId(`order-row-${ATTEMPT}`);
    const pill = within(row).getByTestId('order-status-submitted');
    expect(pill).toHaveTextContent('Sent');
    expect(pill).toHaveAttribute('title', 'Sent to the brokerage');
  });

  /**
   * The query raises the same `error` for a later page as for the first, and
   * keeps the pages already read either way. Reading it alone replaced a list
   * the reader was part way through with a blank failure line.
   */
  it('keeps the orders already read when a later page fails', async () => {
    getOrders.mockImplementation(async (_filters: unknown, cursor?: string) => {
      if (cursor) throw new Error('network');
      return { items: [attempt()], next_cursor: 'c2' };
    });
    renderPage('/orders');
    await screen.findByTestId(`order-row-${ATTEMPT}`);

    await userEvent.click(screen.getByRole('button', { name: 'Load more' }));

    expect(
      await screen.findByText("Couldn't load more orders."),
    ).toBeInTheDocument();
    // Still on screen, and still offering the page that failed.
    expect(screen.getByTestId(`order-row-${ATTEMPT}`)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument();
    expect(screen.queryByText("Couldn't load your orders.")).toBeNull();
  });

  it('still says the whole list failed when nothing loaded', async () => {
    getOrders.mockReset();
    getOrders.mockRejectedValue(new Error('network'));
    renderPage('/orders');
    expect(await screen.findByText("Couldn't load your orders.")).toBeInTheDocument();
    // Nothing to filter, and one thing to do.
    expect(screen.queryByRole('button', { name: 'Filled' })).toBeNull();

    getOrders.mockResolvedValue({ items: [attempt()], next_cursor: null });
    await userEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(await screen.findByTestId(`order-row-${ATTEMPT}`)).toBeInTheDocument();
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it('hides amounts across the list when the eye is off', async () => {
    localStorage.setItem('portfolio_values_hidden', 'true');
    renderPage('/orders');
    const row = await screen.findByTestId(`order-row-${ATTEMPT}`);
    expect(row).toHaveTextContent('Buy •••• AAPL');
    expect(row).toHaveTextContent('Limit ••••');
    expect(row).not.toHaveTextContent('180.50');
  });

  it('offers a facet only where it would tell orders apart', async () => {
    renderPage('/orders');
    await screen.findByTestId(`order-row-${ATTEMPT}`);
    expect(screen.queryByRole('combobox')).toBeNull();
    expect(screen.queryByRole('button', { name: 'Handed off' })).toBeNull();
  });

  // A broker used only last year is on no page that has loaded.
  it('offers what the ledger holds, whatever the page shows', async () => {
    getOrderFacets.mockResolvedValue({ vendors: ['moomoo', 'ibkr'], modes: ['live', 'paper'], asset_classes: ['equity'], handed_off: true });
    renderPage('/orders');
    const mode = await screen.findByRole('combobox', { name: 'Order mode' });
    expect(within(mode).getAllByRole('option').map((o) => o.textContent)).toEqual(['All modes', 'Live', 'Paper']);
    expect(screen.getByRole('combobox', { name: 'Broker' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Handed off' })).toBeInTheDocument();
    await userEvent.selectOptions(mode, 'live');
    await waitFor(() => expect(getOrders).toHaveBeenLastCalledWith(expect.objectContaining({ mode: 'live' }), undefined, 50));
  });

  it('offers Handed off once a row was, before the facets are read again', async () => {
    getOrders.mockResolvedValue({ items: [attempt({ status: 'handed_off', mode: 'staged' })], next_cursor: null });
    renderPage('/orders');
    expect(await screen.findByRole('button', { name: 'Handed off' })).toBeInTheDocument();
  });

  it('can still hide the amounts of an open order when the list fails', async () => {
    getOrders.mockRejectedValue(new Error('down'));
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    expect(await screen.findByRole('button', { name: 'Hide amounts', hidden: true })).toBeInTheDocument();
  });

  // Whether trying again risks a second order turns on this.
  it('says an order was sent only once it left for the broker', async () => {
    getOrder.mockResolvedValue(attempt({ status: 'failed', dispatched_at: null, failure: { kind: 'transport', message: 'ConnectError' } }));
    const { unmount } = renderPage(`/orders?detail=order:${ATTEMPT}`);
    await waitFor(() => expect(screen.getByRole('dialog')).toHaveTextContent('could not reach the brokerage'));
    expect(screen.getByRole('dialog')).not.toHaveTextContent('Sent to');
    unmount();
    getOrder.mockResolvedValue(attempt({
      status: 'working', completed_at: null, dispatched_at: '2026-09-09T06:51:21+00:00',
      amendments: [{ attempt_id: 'c', action: 'replace', order: { qty: '12', limit_price: '175' }, dispatched_at: '2026-09-09T08:00:00+00:00' }],
    }));
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const steps = await screen.findByRole('list', { name: 'Timeline' });
    expect(within(steps).getAllByRole('listitem').map((step) => step.querySelector('span')?.textContent)).toEqual([
      'Proposed', 'You approved it', 'Sent to moomoo', 'Change to 12 at $175.00 sent', 'Working at the brokerage',
    ]);
  });

  it('says the user approved an order they were asked about', async () => {
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(dialog).toHaveTextContent('You approved it'));
  });

  // A refusal stamps the time a decision would, and nobody made one.
  it('never credits the user with an approval the gate refused', async () => {
    getOrder.mockResolvedValue(attempt({
      status: 'refused', executed_at: null, failure: { kind: 'policy', message: 'Refused: Trading is off.' },
    }));
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await waitFor(() => expect(dialog).toHaveTextContent('Trading is off.'));
    expect(dialog).not.toHaveTextContent('You approved it');
  });
});

describe('an order whose status is old', () => {
  const open = (stale_reason: OrderAttempt['stale_reason']) =>
    attempt({
      status: 'submitted',
      is_open: true,
      dispatched_at: '2026-09-09T06:51:20+00:00',
      completed_at: null,
      failure: null,
      stale_reason,
    });
  const panel = async (order: OrderAttempt) => {
    getOrder.mockResolvedValue(order);
    renderPage(`/orders?detail=order:${ATTEMPT}`);
    const dialog = await screen.findByRole('dialog');
    await within(dialog).findByRole('list', { name: 'Timeline' });
    return dialog;
  };

  it('is told apart from one read as usual, which waits on the broker', async () => {
    const dialog = await panel(open(null));
    expect(within(dialog).getByText('Waiting for moomoo')).toBeInTheDocument();
    expect(within(dialog).queryByRole('status')).toBeNull();
  });

  it('offers the sign-in when the connection is the cause', async () => {
    const dialog = await panel(open('disconnected'));
    expect(within(dialog).getByRole('status')).toHaveTextContent(/moomoo is disconnected. This order was last updated Sep \d/);
    expect(within(dialog).getByRole('link', { name: 'Reconnect' })).toBeInTheDocument();
    expect(within(dialog).queryByText('Waiting for moomoo')).toBeNull();
    expect(within(dialog).getAllByRole('listitem').at(-1)).toHaveTextContent(/^Sent to moomoo/);
  });

  it('puts the status it last had before a change sent since', async () => {
    const dialog = await panel({
      ...open('disconnected'),
      status: 'working',
      updated_at: '2026-09-09T07:00:00+00:00',
      amendments: [{ attempt_id: 'c', action: 'cancel', order: null, dispatched_at: '2026-09-09T08:00:00+00:00' }],
    });
    const steps = within(dialog).getAllByRole('listitem').map((step) => step.querySelector('span')?.textContent);
    expect(steps.slice(-2)).toEqual(['Working', expect.stringMatching(/cancel/i)]);
  });

  it('sends the reader to the broker when signing in would not help', async () => {
    const dialog = await panel(open('unanswered'));
    expect(within(dialog).getByRole('status')).toHaveTextContent(/No update from moomoo since .*check it in moomoo/);
    expect(within(dialog).queryByRole('link', { name: 'Reconnect' })).toBeNull();
  });
});

describe('the address orders had to themselves', () => {
  it('lands on the tab with its filters and open order', () => {
    const At = () => {
      const { pathname, search } = useLocation();
      return <output>{pathname + search}</output>;
    };
    render(
      <MemoryRouter initialEntries={['/orders?vendor=moomoo&status=cancelled&detail=order:a-1']}>
        <Routes>
          <Route path="/orders" element={<OrdersRedirect />} />
          <Route path="/plugins" element={<At />} />
        </Routes>
      </MemoryRouter>,
    );
    const url = new URL(screen.getByRole('status').textContent ?? '', 'http://x');
    expect(url.pathname).toBe('/plugins');
    expect(Object.fromEntries(url.searchParams)).toEqual({
      tab: 'brokerages', view: 'orders', vendor: 'moomoo', state: 'unfilled', detail: 'order:a-1',
    });
  });
});
