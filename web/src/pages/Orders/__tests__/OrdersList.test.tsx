import { describe, expect, it, vi } from 'vitest';
import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router';
import type { OrderAttempt, OrderSummary } from '@/pages/ChatAgent/utils/api';
import { OrdersList } from '../components/OrdersList';

// The row names the broker in the words the chat receipt uses, so it reads the
// shipped brokerage list. Stubbed rather than provided, to keep the list's
// tests about the list.
vi.mock('@/hooks/useMcpServers', () => ({
  useBrokerages: () => ({
    data: [
      { name: 'moomoo', label: 'moomoo' },
      { name: 'ibkr', label: 'Interactive Brokers' },
    ],
  }),
}));

/**
 * The list is the only place most attempts are ever read, so a row has to say
 * the trade, where it went and how it stands without the panel. The account
 * and the amounts are things a screen-sharing user can hide.
 */

const ACCOUNT = '1234567';
const ID = '11111111-2222-4333-8444-555555555555';

function attempt(overrides: Partial<OrderAttempt> = {}): OrderAttempt {
  return {
    attempt_id: ID,
    thread_id: '33333333-3333-4333-8333-333333333333',
    workspace_id: null,
    conversation_response_id: null,
    vendor: 'moomoo',
    server: 'moomoo',
    tool: 'sim_trade_input_order',
    action: 'place',
    mode: 'paper',
    account_ref: ACCOUNT,
    asset_class: 'equity',
    order: {
      asset_class: 'equity',
      instrument: { kind: 'equity', symbol: 'AAPL', venue: 'US' },
      side: 'buy',
      qty: '12',
      order_type: 'limit',
      limit_price: '180.50',
      currency: 'USD',
      time_in_force: 'day',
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
    ...overrides,
  };
}

function draw(orders: OrderAttempt[], { hidden = false, hasMore = false, onOpen = () => {} } = {}) {
  render(
    <MemoryRouter>
      <OrdersList orders={orders} hasMore={hasMore} valuesHidden={hidden} onOpen={onOpen} />
    </MemoryRouter>,
  );
  return (id = ID) => screen.getByTestId(`order-row-${id}`);
}

const priced = (prices: Partial<OrderSummary>) =>
  attempt({ order: { ...attempt().order, ...prices } });

describe('an order as a row', () => {
  it('reads as the trade, its terms and its account', () => {
    const row = draw([attempt()])();
    expect(within(row).getByRole('button')).toHaveAccessibleName('Buy 12 AAPL');
    expect(row).toHaveTextContent('Limit $180.50 · moomoo · ••••4567');
    expect(row).not.toHaveTextContent(ACCOUNT);
  });

  it('labels paper and staged orders, and takes live as given', () => {
    const row = draw([
      attempt(),
      attempt({ attempt_id: 'staged', mode: 'staged', action: 'stage' }),
      attempt({ attempt_id: 'live', mode: 'live' }),
    ]);
    expect(row()).toHaveTextContent('Paper');
    expect(row('staged')).toHaveTextContent('Staged');
    expect(row('live')).not.toHaveTextContent('Live');
  });

  it('keeps a venue the reader would not assume, and drops the zeros a column pads with', () => {
    const row = draw([priced({ qty: '100.00000000', instrument: { kind: 'equity', symbol: '700', venue: 'HK' } })])();
    expect(row).toHaveTextContent('Buy 100 700 · HK');
  });

  it('says the price it filled at', () => {
    const row = draw([attempt({ filled_qty: '12', avg_fill_price: '180.25' })])();
    expect(row).toHaveTextContent('Filled');
    expect(row).toHaveTextContent('at $180.25');
  });

  // Interactive Brokers reports the fill and not its price.
  it('says it filled where the broker names no price', () => {
    const row = draw([attempt({ filled_qty: '12' })])();
    expect(within(row).getByTestId('order-status-filled').parentElement?.textContent).toBe('Filled');
  });

  it('says how much of a partial fill is done, ended or not', () => {
    const part = { filled_qty: '5.0000', avg_fill_price: '180.25' };
    const row = draw([
      attempt({ ...part, status: 'partially_filled' }),
      attempt({ ...part, attempt_id: 'ended', status: 'cancelled' }),
      attempt({ ...part, attempt_id: 'dollars', status: 'expired', order: { ...attempt().order, qty: null } }),
    ]);
    expect(row()).toHaveTextContent('5 of 12 filled');
    expect(row('ended')).toHaveTextContent('Cancelled5 of 12 filled');
    expect(row('dollars')).toHaveTextContent('Expired5 filled');
  });

  it('dates the state of a watched order nothing reads any more', () => {
    const row = draw([
      attempt({ action: 'watch', status: 'working', is_open: false }),
      attempt({ attempt_id: 'part', action: 'watch', status: 'partially_filled', filled_qty: '5', is_open: false }),
    ]);
    expect(row()).toHaveTextContent('Placed elsewhere');
    expect(row()).toHaveTextContent(/Workingas of/);
    expect(row('part')).toHaveTextContent(/5 of 12 filledas of/);
    expect(row('part').querySelector('.order-progress')).toBeNull();
  });

  it('hides every amount', () => {
    const row = draw(
      [
        attempt({ status: 'partially_filled', filled_qty: '5', avg_fill_price: '180.25' }),
        attempt({ attempt_id: 'dollars', order: { ...attempt().order, qty: null, notional: { amount: '250', currency: 'USD' } } }),
        { ...priced({ order_type: 'stop_limit', limit_price: '177.50', stop_price: '178.00' }), attempt_id: 'stop' },
      ],
      { hidden: true },
    );
    for (const id of [ID, 'dollars', 'stop']) {
      expect(row(id)).toHaveTextContent('Buy •••• AAPL');
      expect(row(id).textContent).not.toMatch(/\$|\b5\b|\b12\b|250/);
    }
  });

  it('says both prices of a stop-limit order, and one for a stop', () => {
    const row = draw([
      priced({ order_type: 'stop_limit', limit_price: '177.50', stop_price: '178.00' }),
      { ...priced({ order_type: 'stop', limit_price: null, stop_price: '178.00' }), attempt_id: 'stop' },
    ]);
    expect(row()).toHaveTextContent('Stop limit $177.50 · stop $178.00');
    expect(row('stop')).toHaveTextContent('Stop $178.00 · moomoo');
  });

  it('gives the reason an order did not go through, without the gate\'s prefix', () => {
    const row = draw([
      attempt({ status: 'rejected_by_vendor', failure: { kind: 'vendor', message: 'Insufficient buying power' } }),
      attempt({ attempt_id: 'refused', status: 'refused', failure: { kind: 'policy', message: 'Refused: Trading is off.' } }),
    ]);
    expect(row()).toHaveTextContent('Broker rejectedInsufficient buying power');
    expect(row('refused')).toHaveTextContent('RefusedTrading is off.');
  });

  it('keeps the whole sentence of a verdict in its tooltip', () => {
    const row = draw([attempt({ vendor: 'ibkr', mode: 'staged', action: 'stage', status: 'submitted' })])();
    const verdict = within(row).getByTestId('order-status-submitted');
    expect(verdict).toHaveTextContent('Staged');
    expect(verdict).toHaveAttribute('title', 'Staged, confirm in Interactive Brokers');
  });

  it('leaves an attempt with no order shape readable', () => {
    const row = draw([attempt({ order: null, action: 'place' })])();
    expect(within(row).getByRole('button')).toHaveAccessibleName('Place');
  });
});

describe('what a row waits on the user for', () => {
  it('sends a proposal to the conversation that asks about it', async () => {
    const onOpen = vi.fn();
    const row = draw([attempt({ status: 'proposed', is_open: true })], { onOpen })();
    const review = within(row).getByRole('link', { name: 'Review' });
    expect(review).toHaveAttribute('href', '/chat/t/33333333-3333-4333-8333-333333333333');
    await userEvent.click(review);
    expect(onOpen).not.toHaveBeenCalled();
  });

  it('sends a staged order to the broker, only while it is still there', () => {
    const staged = { mode: 'staged', action: 'stage', action_url: 'https://example.com/staged' } as const;
    const row = draw([
      attempt({ ...staged, status: 'submitted' }),
      attempt({ ...staged, attempt_id: 'gone', status: 'expired' }),
    ]);
    expect(within(row()).getByRole('link')).toHaveTextContent('Open in moomoo');
    expect(within(row('gone')).queryByRole('link')).toBeNull();
  });

  it('opens from the pointer and the keyboard', async () => {
    const onOpen = vi.fn();
    const row = draw([attempt()], { onOpen })();
    await userEvent.click(within(row).getByRole('button'));
    within(row).getByRole('button').focus();
    await userEvent.keyboard('{Enter}');
    expect(onOpen.mock.calls).toEqual([[ID], [ID]]);
  });
});

describe('a call about another order', () => {
  const placed = attempt().order;
  const cancel = (overrides: Partial<OrderAttempt> = {}) =>
    attempt({
      attempt_id: 'cancel', action: 'cancel', order: { target_ref: '900001' },
      parent_attempt_id: ID, target_order: placed, status: 'cancelled', ...overrides,
    });

  it('is named by the order it acts on, wherever that order is listed', () => {
    const row = draw([cancel({ status: 'rejected_by_vendor' })])('cancel');
    expect(within(row).getByRole('button')).toHaveAccessibleName('Cancel: Buy 12 AAPL');
    expect(row).not.toHaveTextContent('900001');
  });

  it('falls back to the id when nobody can name the order', () => {
    const row = draw([cancel({ parent_attempt_id: null, target_order: null })])('cancel');
    expect(within(row).getByRole('button')).toHaveAccessibleName('Cancel 900001');
  });

  it('shows a change with its new price on the order it changed', () => {
    const row = draw([cancel({ action: 'replace', status: 'working', order: { target_ref: '900001', limit_price: '175' } })])('cancel');
    expect(row).toHaveTextContent('Replace: Buy 12 AAPL');
    expect(row).toHaveTextContent('Limit $175.00 · moomoo');
  });

  it('drops the price a change of type leaves behind', () => {
    const row = draw([cancel({ action: 'replace', status: 'rejected_by_vendor', order: { target_ref: '900001', order_type: 'market' } })])('cancel');
    expect(row).toHaveTextContent('Market');
    expect(row).not.toHaveTextContent('180.50');
  });

  it('takes what is traded from the order, whatever code the broker restates it by', () => {
    const row = draw([cancel({
      action: 'replace', status: 'rejected_by_vendor',
      order: { instrument: { kind: 'opaque', raw_code: '265598@SMART' }, asset_class: 'other', qty: '20' },
    })])('cancel');
    expect(within(row).getByRole('button')).toHaveAccessibleName('Replace: Buy 20 AAPL');
  });

  const amended = (action: 'replace' | 'cancel', order: OrderSummary | null = null) =>
    ({ attempt_id: action, action, order, dispatched_at: '2026-09-09T07:00:00Z' }) as const;

  it('measures no fill against a size the order was asked to leave', () => {
    const grown = { amendments: [amended('replace', { qty: '20', limit_price: '175' })] };
    const row = draw([
      attempt({ ...grown, status: 'partially_filled', filled_qty: '15' }),
      attempt({ ...grown, attempt_id: 'done', filled_qty: '20', avg_fill_price: '174.9' }),
      attempt({ ...grown, attempt_id: 'unpriced', filled_qty: '20' }),
    ]);
    expect(within(row()).getByTestId('order-status-partially_filled')).toHaveTextContent(/^15 filled$/);
    expect(row('done')).toHaveTextContent('20 at $174.90');
    // Interactive Brokers names the quantity and no price.
    expect(row('unpriced')).toHaveTextContent('Filled20 filled');
  });

  it('is told by its order once the broker has it, as asked rather than done', () => {
    const change = amended('replace', { qty: '12', limit_price: '175' });
    const row = draw([
      attempt({ status: 'working', is_open: true, amendments: [change] }),
      attempt({ attempt_id: 'ending', status: 'working', is_open: true, amendments: [change, amended('cancel')] }),
      // The verdict says how a cancel went; what an order filled at is read against its last price.
      attempt({ attempt_id: 'ended', status: 'cancelled', amendments: [change, amended('cancel')] }),
    ]);
    expect(row()).toHaveTextContent('Change to 12 at $175.00 sent');
    expect(row('ending')).toHaveTextContent('Cancellation sent');
    expect(row('ended')).toHaveTextContent('Change to 12 at $175.00 sent');
    expect(row('ended')).not.toHaveTextContent('Cancellation sent');
  });

  it('says both prices of a change that set both', () => {
    const row = draw([attempt({ status: 'working', is_open: true, amendments: [amended('replace', { qty: '12', limit_price: '175', stop_price: '176' })] })]);
    expect(row()).toHaveTextContent('Change to 12 at $175.00 (stop $176.00) sent');
  });
});

describe('the order of the list', () => {
  it('puts what can still move first, then the days', () => {
    vi.useFakeTimers({ now: new Date(2026, 8, 9, 12), toFake: ['Date'] });
    try {
      const at = (day: number) => new Date(2026, 8, day, 9).toISOString();
      draw([
        attempt({ attempt_id: 'resting', created_at: at(1), status: 'working', is_open: true }),
        attempt({ attempt_id: 'today', created_at: at(9) }),
        attempt({ attempt_id: 'yesterday', created_at: at(8) }),
        attempt({ attempt_id: 'friday', created_at: at(4) }),
      ], { hasMore: true });
    } finally {
      vi.useRealTimers();
    }
    expect(screen.getAllByRole('heading').map((h) => h.textContent)).toEqual(['Open1', 'Today', 'Yesterday', 'Friday, Sep 4']);
    expect(screen.getAllByTestId(/^order-row-/).map((r) => r.dataset.testid)).toEqual([
      'order-row-resting', 'order-row-today', 'order-row-yesterday', 'order-row-friday',
    ]);
  });

  it('shows an order once when it settled between two pages, as the later one read it', () => {
    draw([attempt({ status: 'working', is_open: true }), attempt({ attempt_id: 'other' }), attempt()]);
    expect(screen.queryByRole('heading', { name: /^Open/ })).toBeNull();
    expect(screen.getAllByTestId(/^order-row-/)).toHaveLength(2);
  });

  it('counts the open ones only once it holds them all', () => {
    const open = [attempt({ status: 'working', is_open: true })];
    draw(open, { hasMore: true });
    expect(screen.getByRole('heading').textContent).toBe('Open');
  });

  const working = { status: 'working', is_open: true, updated_at: '2020-01-05T12:00:00+00:00' } as const;

  it('says nothing of an open order that is read as usual', () => {
    const row = draw([attempt({ ...working, stale_reason: null })])();
    expect(row).not.toHaveTextContent(/Last updated/);
    expect(screen.queryByRole('status')).toBeNull();
    expect(screen.queryByRole('link', { name: 'Reconnect' })).toBeNull();
  });

  it('dates the orders of a disconnected broker, and offers the sign-in once', () => {
    const row = draw([
      attempt({ ...working, stale_reason: 'disconnected' }),
      attempt({ ...working, attempt_id: 'part', status: 'partially_filled', filled_qty: '5', stale_reason: 'disconnected' }),
      attempt({ ...working, attempt_id: 'other', vendor: 'ibkr', stale_reason: null }),
    ]);
    expect(row()).toHaveTextContent(/WorkingLast updated Jan 5, 2020/);
    expect(row('part')).toHaveTextContent(/5 of 12 filledLast updated Jan 5, 2020/);
    expect(row('other')).not.toHaveTextContent(/Last updated/);
    expect(screen.getByRole('status')).toHaveTextContent(/^moomoo is disconnected/);
    expect(screen.getByRole('link', { name: 'Reconnect' })).toHaveAttribute('href', '/plugins?tab=brokerages&view=connections');
  });

  it('dates an order a connected broker says nothing about, and asks for no sign-in', () => {
    const row = draw([attempt({ ...working, stale_reason: 'unanswered' })])();
    expect(row).toHaveTextContent(/WorkingLast updated Jan 5, 2020/);
    expect(screen.queryByRole('link', { name: 'Reconnect' })).toBeNull();
  });

  it('dates one that waits in the broker\'s app beside its way there', () => {
    const staged = { ...working, status: 'submitted', mode: 'staged', action_url: 'https://example.com/i/1' } as const;
    const row = draw([
      attempt({ ...staged, stale_reason: 'unanswered' }),
      attempt({ ...staged, attempt_id: 'fresh', stale_reason: null }),
    ]);
    expect(within(row()).getByTestId('order-action-link')).toBeInTheDocument();
    expect(row()).toHaveTextContent(/Last updated Jan 5, 2020/);
    expect(row('fresh')).not.toHaveTextContent(/Last updated/);
  });
});
