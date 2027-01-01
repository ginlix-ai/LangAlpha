/**
 * A plan is what a person signs their money to, so what these hold is what they
 * were shown when they did: the limits left open said as such, an edit saved
 * before it can be approved, and the way to end one always at hand.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import ToolApprovalCard from '@/pages/ChatAgent/components/ToolApprovalCard';
import { WorkspaceProvider } from '@/pages/ChatAgent/contexts/WorkspaceContext';
import { buildToolApprovalState } from '@/pages/ChatAgent/session/interrupts/toolApprovalCard';
import { ApiError } from '@/api/client';
import type { TradingPermission } from '@/types/api';
import type { StoredTradingPlan } from '../types';
import { tradingPlanKeys } from '../keys';
import { plan, terms } from './fixtures';

vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ userId: 'local-dev-user' }) }));
vi.mock('../api', () => ({
  getTradingPlans: vi.fn(),
  getTradingPlan: vi.fn(),
  updatePlanTerms: vi.fn(),
  updatePlanStatus: vi.fn(),
}));
vi.mock('@/api/tradingPermission', () => ({ getTradingPermission: vi.fn(), updateTradingPermission: vi.fn() }));
vi.mock('@/packs/finance/welcome/useBrokers', () => ({
  useBrokers: () => ({ connected: [{ row: { name: 'moomoo' }, b: { label: 'moomoo' } }] }),
}));
const toast = vi.fn();
vi.mock('@/components/ui/use-toast', () => ({ useToast: () => ({ toast }) }));
vi.mock('@/hooks/useServerPacks', async (original) => ({
  ...(await original<object>()),
  useServedPacks: () => new Set(['finance']),
}));

import * as api from '../api';
import { getTradingPermission } from '@/api/tradingPermission';
import { TradingPlanReceipt } from '../TradingPlanReceipt';
import { TradingPlansSection } from '../TradingPlansSection';
import { PlansBlock } from '../PlansBlock';

const mocked = vi.mocked(api);
const onApprove = vi.fn();
const onReject = vi.fn();

/** The card as the stream builds it from the gate's interrupt. */
function draw(proposed: StoredTradingPlan, over: object = {}) {
  return renderWithProviders(
    <WorkspaceProvider workspaceId="w1" downloadFile={null}>
      <ToolApprovalCard
        data={{ ...asState(proposed), ...over }}
        onApprove={onApprove}
        onReject={onReject}
      />
    </WorkspaceProvider>,
  );
}

function asState(proposed: StoredTradingPlan) {
  const request = { name: 'propose_trading_plan', args: {}, attempt_id: proposed.plan_id, trading_plan: proposed };
  return buildToolApprovalState(request, 'i1', 0, 1);
}

const refused = (status: number, detail: unknown) =>
  new ApiError(`Request failed with status code ${status}`, 'ERR_BAD_REQUEST', { status, statusText: '', data: { detail }, headers: {} });

/** Opens the fields, once the plan is read. */
async function edit() {
  const button = await screen.findByRole('button', { name: 'Edit limits' });
  await waitFor(() => expect(button).toBeEnabled());
  fireEvent.click(button);
}

const level = (over: Partial<TradingPermission> = {}) =>
  vi.mocked(getTradingPermission).mockResolvedValue({
    level: 'plan_first', paper_level: 'autonomous', agreement_version: 1, agreed_at: null, updated_at: null, ...over,
  });

beforeEach(() => {
  vi.resetAllMocks();
  level();
  mocked.getTradingPlan.mockResolvedValue(plan());
});

describe('the card that asks', () => {
  it('names each limit, and approves or rejects by the plan', async () => {
    draw(plan());
    const limits = await screen.findByTestId('plan-limits');
    for (const said of ['AAPL', 'Buy at $400.00 or less', '100 shares in total', 'You stop it']) {
      expect(within(limits).getByText(said)).toBeInTheDocument();
    }
    expect(screen.queryByTestId('plan-wide')).toBeNull();

    fireEvent.change(screen.getByRole('textbox'), { target: { value: 'too big' } });
    fireEvent.click(screen.getByRole('button', { name: 'Reject' }));
    expect(onReject).toHaveBeenCalledWith('too big');
    await waitFor(() => expect(screen.getByRole('button', { name: 'Approve plan' })).toBeEnabled());
    fireEvent.click(screen.getByRole('button', { name: 'Approve plan' }));
    // Not before the plan has been read: the yes is to the limits on the card, and carries them.
    expect(onApprove).toHaveBeenCalledExactlyOnceWith(terms());
  });

  it('marks what is left open, and warns where nothing bounds the size', async () => {
    const wide = plan({
      terms: terms({ symbols: null, markets: ['us'], max_buy_price: null, max_quantity: null, currency: null, this_workspace_only: false }),
    });
    mocked.getTradingPlan.mockResolvedValue(wide);
    draw(wide);
    const limits = await screen.findByTestId('plan-limits');
    const open = [...limits.querySelectorAll('[data-open]')].map((el) => el.textContent);
    expect(open).toEqual([
      'Any: Stocks and ETFs (US)', 'Any price', 'Any amount', 'Any connected brokerage', 'You stop it', 'Every workspace',
    ]);
    expect(screen.getByTestId('plan-wide')).toHaveTextContent('all the money in the account');
  });

  it.each([
    [{ max_buy_price: '400' }, 'Buy at $400.00 or less · Sell at any price'],
    [{ max_buy_price: null, min_sell_price: '400' }, 'Buy at any price · Sell at $400.00 or more'],
  ])('marks the way a price limit on the other leaves open', async (limit, said) => {
    const half = plan({ terms: terms({ sides: ['buy', 'sell'], ...limit }) });
    mocked.getTradingPlan.mockResolvedValue(half);
    draw(half);
    const limits = await screen.findByTestId('plan-limits');
    expect([...limits.querySelectorAll('[data-open]')].map((el) => el.textContent)).toContain(said);
  });

  it('cannot be approved until its limits are read, and says when they could not be', async () => {
    mocked.getTradingPlan.mockRejectedValueOnce(refused(404, 'gone'));
    draw(plan());
    const approve = () => screen.getByRole('button', { name: 'Approve plan' });
    expect(approve()).toBeDisabled();
    expect(await screen.findByRole('alert')).toHaveTextContent("Couldn't load the current limits");
    expect(approve()).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Edit limits' })).toBeDisabled();
    expect(screen.getByRole('button', { name: 'Reject' })).toBeEnabled();

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
    await waitFor(() => expect(approve()).toBeEnabled());
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it.each([
    ['Expired', { expired: true }, true],
    ['Not approved', { status: 'refused', status_reason: 'level' }, true],
    ['Active', { status: 'active' }, false],
  ] as const)('offers no yes to a plan that is already over: %s', async (said, over, rejectable) => {
    mocked.getTradingPlan.mockResolvedValue(plan(over));
    draw(plan());
    expect(await screen.findByText(said)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Approve plan' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Edit limits' })).toBeNull();
    // A turn still waiting on it needs an answer to go on.
    expect(!!screen.queryByRole('button', { name: 'Reject' })).toBe(rejectable);
  });

  it('keeps the limits as edited on the card while the answer is on its way', async () => {
    mocked.getTradingPlan.mockResolvedValue(plan({ terms: terms({ max_quantity: '40' }) }));
    const view = draw(plan());
    expect(await screen.findByText('40 shares in total')).toBeInTheDocument();
    view.rerender(<ToolApprovalCard data={{ ...asState(plan()), status: 'approved' }} resultPending />);
    expect(screen.getByText('40 shares in total')).toBeInTheDocument();
  });

  it('keeps the thesis once the user has changed the limits, marked as written before', async () => {
    mocked.getTradingPlan.mockResolvedValue(plan({ edited: true, terms: terms({ max_quantity: '40' }) }));
    draw(plan());
    expect(screen.getByText('Room for three buys.')).toBeInTheDocument();
    expect(await screen.findByText('Written before you changed the limits.')).toBeInTheDocument();
    expect(screen.getByText('Room for three buys.')).toBeInTheDocument();
  });

  it('shows the files the plan rests on, before the yes and after it', () => {
    const files = [{ name: 'Thesis.md', mime_type: 'text/markdown', size: 900, sha256: 'a1', saved_at: '2026-12-31T18:00:00Z', source: 'drive' as const, path: 'Thesis.md', seq: 2, memo: true }];
    const { unmount } = draw(plan({ files }));
    expect(screen.getByRole('button', { name: 'Thesis.md Memo · v2' })).toBeInTheDocument();
    unmount();
    draw(plan({ files }), { status: 'approved' });
    fireEvent.click(screen.getByRole('button', { name: /Approved plan/ }));
    expect(screen.getByRole('button', { name: 'Thesis.md Memo · v2' })).toBeInTheDocument();
  });

  it('masks the account where the agent wrote it out', () => {
    draw(plan({ reason: 'In account 20001234.', terms: terms({ brokerage: 'moomoo', account: '20001234' }) }));
    expect(screen.getByText('In account ••••1234.')).toBeInTheDocument();
    expect(screen.queryByText(/20001234/)).toBeNull();
  });

  describe('short sales', () => {
    const asks = (over: Partial<StoredTradingPlan['terms']> = {}) => plan({
      asked_short: true,
      terms: terms({ sides: ['buy', 'sell'], min_sell_price: '250', max_quantity: '50', ...over }),
    });
    const box = () => screen.findByRole('checkbox', { name: 'Also allow short selling' });
    const approve = async () => {
      const button = await screen.findByRole('button', { name: 'Approve plan' });
      await waitFor(() => expect(button).toBeEnabled());
      fireEvent.click(button);
      return onApprove.mock.calls[0][0].overrides?.terms ?? onApprove.mock.calls[0][0];
    };

    it('are off until the user ticks them, though the agent asked', async () => {
      mocked.getTradingPlan.mockResolvedValue(asks());
      draw(asks());

      expect(await box()).not.toBeChecked();
      expect(await box()).toHaveAccessibleDescription(/no limit.*Shorting 50 shares at \$250\.00 loses \$12,500\.00/);
      expect(screen.getByText('Buy and Sell')).toBeInTheDocument();
      expect(JSON.stringify(await approve())).toContain('"allow_short":false');
    });

    it('go with the yes once ticked, and show among what the plan allows', async () => {
      mocked.getTradingPlan.mockResolvedValue(asks());
      draw(asks());

      fireEvent.click(await box());

      expect(screen.getByText('Buy, Sell, and Sell short')).toBeInTheDocument();
      expect(JSON.stringify(await approve())).toContain('"allow_short":true');
    });

    it('are not brought up by a plan nobody asked them of, and can be from its fields', async () => {
      const sells = plan({ terms: terms({ sides: ['sell'], max_buy_price: null, max_quantity: null }) });
      mocked.getTradingPlan.mockResolvedValue(sells);
      mocked.updatePlanTerms.mockImplementation(async (_id, saved) => {
        mocked.getTradingPlan.mockResolvedValue(plan({ terms: saved }));
        return plan({ terms: saved });
      });
      draw(sells);
      expect(screen.queryByTestId('plan-short-sales')).not.toBeInTheDocument();

      await edit();
      expect(await box()).toHaveAccessibleDescription(/nothing caps how much/);
      fireEvent.click(await box());
      fireEvent.click(screen.getByRole('button', { name: 'Save limits' }));

      await waitFor(() => expect(mocked.updatePlanTerms.mock.calls[0][1].allow_short).toBe(true));
      expect(await box()).toBeChecked();
    });

    it('keep a tick made before the limits were edited', async () => {
      mocked.getTradingPlan.mockResolvedValue(asks());
      draw(asks());
      fireEvent.click(await box());
      await edit();
      expect(await box()).toBeChecked();
      fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
      expect(await box()).toBeChecked();
    });

    it('are not offered, nor sent as allowed, once the plan no longer sells', async () => {
      const buys = asks({ sides: ['buy'], min_sell_price: null, allow_short: true });
      mocked.getTradingPlan.mockResolvedValue(buys);
      draw(buys);
      expect(JSON.stringify(await approve())).toContain('"allow_short":false');
      expect(screen.queryByTestId('plan-short-sales')).not.toBeInTheDocument();
    });

    it('are not called uncapped where a money limit caps them', async () => {
      const capped = asks({ max_quantity: null, max_value: '9000' });
      mocked.getTradingPlan.mockResolvedValue(capped);
      draw(capped);
      expect(await box()).toHaveAccessibleDescription(/as much as you sold for/);
    });

    it('put no real money at risk on paper, and say so', async () => {
      const paper = asks({ mode: 'paper' });
      mocked.getTradingPlan.mockResolvedValue(paper);
      draw(paper);
      expect(await box()).toHaveAccessibleDescription(/simulated/);
    });
  });

  it('empties the currency when the symbols change, and sends one typed again', async () => {
    const future = plan({ terms: terms({ symbols: ['ES MAR27'], asset_classes: ['future'], currency: 'USD' }) });
    mocked.getTradingPlan.mockResolvedValue(future);
    mocked.updatePlanTerms.mockResolvedValue(future);
    draw(future);
    await edit();
    expect(screen.getByLabelText('Currency')).toHaveValue('USD');
    fireEvent.change(screen.getByLabelText('Symbols'), { target: { value: 'ES JUN27' } });
    expect(screen.getByLabelText('Currency')).toHaveValue('');
    fireEvent.change(screen.getByLabelText('Currency'), { target: { value: 'USD' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save limits' }));
    await waitFor(() => expect(mocked.updatePlanTerms.mock.calls[0][1]).toMatchObject({ symbols: ['ES JUN27'], currency: 'USD' }));
  });

  it('says that sells still ask under a money limit', async () => {
    const both = plan({ terms: terms({ sides: ['buy', 'sell'], max_value: '9000' }) });
    mocked.getTradingPlan.mockResolvedValue(both);
    draw(both);
    expect(await screen.findByText(/Sells by share count still ask you/)).toBeInTheDocument();
  });

  it('says when the money limit ends it before the share count does', async () => {
    const short = terms({ max_value: '4000' });
    mocked.getTradingPlan.mockResolvedValue(plan({ terms: short }));
    draw(plan({ terms: short }));
    const said = 'At $400.00, the money limit stops this at 10 shares.';
    expect(await screen.findByText(said)).toBeInTheDocument();
    await edit();
    expect(screen.getByText(said)).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText('Most money in total'), { target: { value: '40,000' } });
    expect(screen.queryByTestId('plan-money-first')).toBeNull();
  });

  it('offers no approval while the limits are being edited, then shows the saved ones', async () => {
    mocked.updatePlanTerms.mockImplementation(async (_id, saved) => {
      const next = plan({ terms: saved });
      mocked.getTradingPlan.mockResolvedValue(next);
      return next;
    });
    draw(plan());
    await edit();
    expect(screen.queryByRole('button', { name: 'Approve plan' })).toBeNull();
    expect(screen.getByLabelText('Symbols')).toHaveFocus();

    fireEvent.change(screen.getByLabelText('Most shares in total'), { target: { value: '40' } });
    fireEvent.click(screen.getByRole('radio', { name: 'moomoo' }));
    fireEvent.click(screen.getByRole('button', { name: 'Save limits' }));

    expect(await screen.findByText('40 shares in total')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Edit limits' })).toHaveFocus();
    expect(mocked.updatePlanTerms).toHaveBeenCalledWith('p1', terms({ max_quantity: '40', brokerage: 'moomoo' }));
    expect(screen.getByRole('button', { name: 'Approve plan' })).toBeEnabled();
    expect(onApprove).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole('button', { name: 'Approve plan' }));
    expect(onApprove).toHaveBeenCalledWith(terms({ max_quantity: '40', brokerage: 'moomoo' }));
  });

  it('says why limits could not be saved, and keeps what was typed', async () => {
    mocked.updatePlanTerms.mockRejectedValue(refused(409, 'This plan was already answered'));
    draw(plan());
    await edit();
    const units = screen.getByLabelText('Most shares in total');
    fireEvent.change(units, { target: { value: 'lots' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save limits' }));
    expect(screen.getByRole('alert')).toHaveTextContent('Enter a number above zero, such as 1250.50.');
    expect(units).toHaveFocus();
    expect(units).toBeInvalid();
    expect(units).toHaveAccessibleDescription('Enter a number above zero, such as 1250.50.');
    expect(mocked.updatePlanTerms).not.toHaveBeenCalled();

    fireEvent.change(units, { target: { value: '40' } });
    expect(units).toBeValid();
    fireEvent.click(screen.getByRole('button', { name: 'Save limits' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('already answered');
    expect(units).toHaveValue('40');
  });

  it.each([
    ['plan_currency_mixed', [], { currencies: 'HKD, USD' }, 'These symbols trade in HKD, USD.', 'Symbols'],
    ['plan_symbol', ['symbols'], { symbol: '^GSPC' }, "^GSPC isn't something an order can trade.", 'Symbols'],
    ['plan_symbol_not_crypto', [], { symbol: 'MSFT' }, "MSFT isn't crypto.", 'Symbols'],
    ['plan_symbol_crypto', [], { symbol: 'BTC-USD' }, 'BTC-USD is crypto.', 'Symbols'],
    ['too_long', ['symbols'], { max_length: 50 }, 'Name up to 50 symbols', 'Symbols'],
    ['decimal_max_places', ['max_quantity'], { decimal_places: 10 }, 'Use fewer digits.', 'Most shares in total'],
    ['string_pattern_mismatch', ['currency'], {}, 'Use a currency code', 'Currency'],
    ['value_error', ['sides'], {}, "Couldn't save these limits.", null],
  ])('words the server\'s %s and points at the field', async (type, loc, ctx, said, field) => {
    mocked.updatePlanTerms.mockRejectedValue(refused(422, [{ type, loc: ['body', ...loc], msg: 'pydantic words', ctx }]));
    draw(plan());
    await edit();
    fireEvent.click(screen.getByRole('button', { name: 'Save limits' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(said);
    expect(screen.getByRole('alert')).not.toHaveTextContent('pydantic');
    expect(field ? screen.getByLabelText(field) : screen.getByRole('button', { name: 'Save limits' })).toHaveFocus();
  });

  it('takes the reader to a question left with no answer', async () => {
    draw(plan());
    await edit();
    fireEvent.click(await screen.findByRole('checkbox', { name: 'Buy' }));
    fireEvent.click(screen.getByRole('button', { name: 'Save limits' }));
    const group = screen.getByRole('group', { description: /side/i });
    expect(within(group).getByRole('checkbox', { name: 'Buy' })).toHaveFocus();
  });

  it('answers nothing on a replay, and folds to the verdict once answered', () => {
    const request = { name: 'x', attempt_id: 'p1', trading_plan: plan() };
    const { unmount } = renderWithProviders(
      <ToolApprovalCard data={buildToolApprovalState(request, 'i1', 0, 1)} />,
    );
    expect(screen.getByText('Not answered')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Approve plan' })).toBeNull();
    unmount();

    draw(plan(), { status: 'approved' });
    expect(screen.getByText('Approved plan · Buy Apple below $400')).toBeInTheDocument();
    expect(mocked.getTradingPlan).not.toHaveBeenCalled();
  });
});

describe('the receipt', () => {
  it('reads where the plan stands now, not where it stood', async () => {
    mocked.getTradingPlan.mockResolvedValue(plan({ status: 'stopped', used_quantity: '60' }));
    renderWithProviders(<TradingPlanReceipt artifact={{ type: 'trading_plan', trading_plan: plan({ status: 'active' }) } as never} />);
    expect(await screen.findByTestId('plan-status-stopped')).toBeInTheDocument();
    expect(screen.getByText('60 of 100 used')).toBeInTheDocument();
  });

  it('does not go back to waiting on what the card read before the answer', async () => {
    mocked.getTradingPlan.mockResolvedValue(plan({ status: 'proposed' }));
    renderWithProviders(<TradingPlanReceipt artifact={{ type: 'trading_plan', trading_plan: plan({ status: 'active' }) } as never} />);
    await waitFor(() => expect(mocked.getTradingPlan).toHaveBeenCalled());
    expect(await screen.findByTestId('plan-status-active')).toBeInTheDocument();
  });

  it('asks nothing about a plan that never came into force', () => {
    renderWithProviders(<TradingPlanReceipt artifact={{ type: 'trading_plan', trading_plan: plan({ status: 'rejected' }) } as never} />);
    expect(screen.getByTestId('plan-status-rejected')).toBeInTheDocument();
    expect(mocked.getTradingPlan).not.toHaveBeenCalled();
  });
});

describe('the plans in Settings', () => {
  it('pauses on the click and stops only once asked', async () => {
    mocked.getTradingPlans.mockResolvedValue([plan({ status: 'active', used_quantity: '60' })]);
    mocked.updatePlanStatus.mockResolvedValue(plan({ status: 'paused' }));
    renderWithProviders(<TradingPlansSection />);
    const row = await screen.findByTestId('trading-plan-row');
    expect(row).toHaveTextContent('60 of 100 used');

    fireEvent.click(within(row).getByRole('button', { name: 'Pause' }));
    await waitFor(() => expect(mocked.updatePlanStatus).toHaveBeenCalledWith('p1', 'paused'));

    await waitFor(() => expect(within(row).getByRole('button', { name: 'Stop' })).toBeEnabled());
    fireEvent.click(within(row).getByRole('button', { name: 'Stop' }));
    expect(mocked.updatePlanStatus).toHaveBeenCalledTimes(1);
    fireEvent.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Stop' }));
    await waitFor(() => expect(mocked.updatePlanStatus).toHaveBeenLastCalledWith('p1', 'stopped'));
  });

  it('keeps a plan a stricter level paused, to stop but not to resume', async () => {
    level({ level: 'approve_each' });
    mocked.getTradingPlans.mockResolvedValue([plan({ status: 'paused', status_reason: 'level' })]);
    renderWithProviders(<TradingPlansSection />);
    const row = await screen.findByTestId('trading-plan-row');
    expect(row).toHaveTextContent('Paused because your trading permission changed');
    await waitFor(() => expect(getTradingPermission).toHaveBeenCalled());
    expect(within(row).queryByRole('button', { name: 'Resume' })).toBeNull();
    expect(within(row).getByRole('button', { name: 'Stop' })).toBeEnabled();
  });

  it('shows the plans when the level cannot be read, and the failure when they cannot', async () => {
    vi.mocked(getTradingPermission).mockRejectedValue(refused(404, 'x'));
    mocked.getTradingPlans.mockResolvedValue([plan({ status: 'active' })]);
    const { unmount } = renderWithProviders(<TradingPlansSection />);
    expect(within(await screen.findByTestId('trading-plan-row')).getByRole('button', { name: 'Stop' })).toBeEnabled();
    unmount();

    // Autonomy leaves the plans it had in force, so a list not read is said.
    level({ level: 'autonomous' });
    mocked.getTradingPlans.mockRejectedValue(refused(404, 'x'));
    renderWithProviders(<TradingPlansSection />);
    expect(await screen.findByText(/Couldn't load your plans/)).toBeInTheDocument();
  });

  it('keeps a plan it has read in reach when a refresh fails', async () => {
    mocked.getTradingPlans.mockResolvedValueOnce([plan({ status: 'active' })]);
    const { queryClient } = renderWithProviders(<TradingPlansSection />);
    await screen.findByTestId('trading-plan-row');
    mocked.getTradingPlans.mockRejectedValue(refused(500, null));
    await queryClient.refetchQueries({ queryKey: tradingPlanKeys.list() }).catch(() => {});
    expect(await screen.findByRole('alert')).toHaveTextContent("Couldn't load");
    expect(screen.getByRole('button', { name: 'Stop' })).toBeEnabled();
  });

  it('is not there for someone whose levels take no plans and who has none', async () => {
    level({ level: 'approve_each' });
    mocked.getTradingPlans.mockResolvedValue([]);
    renderWithProviders(<TradingPlansSection />);
    await waitFor(() => expect(mocked.getTradingPlans).toHaveBeenCalled());
    expect(screen.queryByText('Trading plans')).toBeNull();
  });
});

describe('the plans beside the orders', () => {
  const active = (over: Partial<StoredTradingPlan> = {}) => plan({ status: 'active', used_quantity: '70', ...over });

  it('says of each the total that will stop it, and opens its chat', async () => {
    mocked.getTradingPlans.mockResolvedValue([
      active({ terms: terms({ max_value: '1000' }), used_value: '900' }),
      active({ plan_id: 'p2', name: 'Practice', terms: terms({ mode: 'paper', max_quantity: null }) }),
      active({ plan_id: 'p3', name: 'Gone by', expired: true }),
    ]);
    renderWithProviders(<PlansBlock />);
    const block = await screen.findByTestId('plans-block');
    expect(within(block).getByText('$900.00 of $1,000.00 used')).toBeInTheDocument();
    expect(within(block).queryByText('70 of 100 used')).toBeNull();
    expect(within(block).getByRole('link', { name: 'Buy Apple below $400' })).toHaveAttribute('href', '/chat/t/t1');
    expect(within(block).getByText('Paper')).toBeInTheDocument();
    expect(within(block).getByText('Any amount')).toBeInTheDocument();
    expect(within(block).queryByText('Gone by')).toBeNull();
  });

  it('gives no figure while amounts are hidden', async () => {
    localStorage.setItem('portfolio_values_hidden', 'true');
    try {
      mocked.getTradingPlans.mockResolvedValue([active()]);
      renderWithProviders(<PlansBlock />);
      expect(await screen.findByText('70% used')).toBeInTheDocument();
      expect(screen.queryByText(/of 100/)).toBeNull();
      expect(screen.getByRole('link', { name: 'Buy Apple below $••••' })).toBeInTheDocument();
    } finally {
      localStorage.removeItem('portfolio_values_hidden');
    }
  });

  it('puts the ones that let orders out before a paused one, and links to the rest', async () => {
    const many = Array.from({ length: 5 }, (_, i) => active({ plan_id: `a${i}`, name: `Plan ${i}` }));
    mocked.getTradingPlans.mockResolvedValue([active({ name: 'On hold', status: 'paused' }), ...many]);
    renderWithProviders(<PlansBlock />);
    expect(await screen.findAllByRole('listitem')).toHaveLength(5);
    expect(screen.queryByText('On hold')).toBeNull();
    expect(screen.getByRole('link', { name: 'All 6 plans' })).toHaveAttribute('href', '/settings?tab=trading#trading-plans');
  });

  it('says when the plans could not be read, which is not the same as none', async () => {
    mocked.getTradingPlans.mockRejectedValue(refused(404, 'x'));
    renderWithProviders(<PlansBlock />);
    expect(await screen.findByText(/Couldn't load your plans/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Manage plans' })).toBeInTheDocument();
  });

  it('is not there with no plan', async () => {
    mocked.getTradingPlans.mockResolvedValue([]);
    renderWithProviders(<PlansBlock />);
    await waitFor(() => expect(mocked.getTradingPlans).toHaveBeenCalled());
    expect(screen.queryByTestId('plans-block')).toBeNull();
  });
});
