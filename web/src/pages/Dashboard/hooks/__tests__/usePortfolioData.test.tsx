import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { renderHookWithProviders } from '../../../../test/utils';
import { usePortfolioData } from '../usePortfolioData';

const { toast } = vi.hoisted(() => ({ toast: vi.fn() }));
vi.mock('@/components/ui/use-toast', () => ({ useToast: () => ({ toast }) }));

vi.mock('../../utils/api', () => ({
  addPortfolioHolding: vi.fn(),
  deletePortfolioHolding: vi.fn(),
  getPortfolio: vi.fn(),
  updatePortfolioHolding: vi.fn(),
}));

vi.mock('@/lib/quotes/snapshotApi', () => ({ fetchSnapshotBatch: vi.fn() }));

import { deletePortfolioHolding, getPortfolio, updatePortfolioHolding } from '../../utils/api';
import { fetchSnapshotBatch } from '@/lib/quotes/snapshotApi';

const mockGetPortfolio = getPortfolio as Mock;
const mockFetchSnapshotBatch = fetchSnapshotBatch as Mock;

describe('usePortfolioData', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('marks missing quotes unavailable and skips fake NAV math', async () => {
    mockGetPortfolio.mockResolvedValue({
      holdings: [
        {
          user_portfolio_id: '1',
          symbol: 'AAPL',
          quantity: 2,
          average_cost: 10,
          currency: 'USD',
        },
        {
          user_portfolio_id: '2',
          symbol: 'MSFT',
          quantity: 3,
          average_cost: 20,
          currency: 'USD',
        },
      ],
    });
    // Raw snapshot rows — the quote layer's batcher hits fetchSnapshotBatch and
    // adapts rows via snapshotToStockPrice. MSFT is absent (dropped upstream).
    mockFetchSnapshotBatch.mockResolvedValue({
      snapshots: [
        { symbol: 'AAPL', price: 12, change: 0.5, change_percent: 1.5 },
      ],
    });

    const { result } = renderHookWithProviders(() => usePortfolioData());

    await waitFor(() => expect(result.current.loading).toBe(false));

    expect(result.current.rows).toHaveLength(2);

    const priced = result.current.rows.find((row) => row.symbol === 'AAPL');
    const missing = result.current.rows.find((row) => row.symbol === 'MSFT');

    expect(priced).toMatchObject({
      price: 12,
      marketValue: 24,
      quoteAvailable: true,
    });
    expect(priced?.unrealizedPlPercent).toBeCloseTo(20);

    expect(missing).toMatchObject({
      price: 0,
      marketValue: null,
      quoteAvailable: false,
      unrealizedPlPercent: null,
    });
  });

  it("prints a holding at its quote's places, whatever currency the holding was saved in", async () => {
    mockGetPortfolio.mockResolvedValue({
      holdings: [
        { user_portfolio_id: '1', symbol: '510300.SH', quantity: 100, average_cost: 4, currency: 'CNY' },
        { user_portfolio_id: '2', symbol: 'VOD.L', quantity: 100, average_cost: 1 },
      ],
    });
    mockFetchSnapshotBatch.mockResolvedValue({
      snapshots: [
        { symbol: '510300.SH', price: 4.092, change: 0.012, change_percent: 0.29, currency: 'CNY', asset_class: 'fund' },
        { symbol: 'VOD.L', price: 1.172, change: 0.0035, change_percent: 0.3, currency: 'GBP', asset_class: 'stock' },
      ],
    });

    const { result } = renderHookWithProviders(() => usePortfolioData());
    await waitFor(() => expect(result.current.loading).toBe(false));

    const places = Object.fromEntries(result.current.rows.map((row) => [row.symbol, row.places]));
    expect(places).toEqual({ '510300.SH': 3, 'VOD.L': 4 });
  });

  it("values a holding in its quote's currency and gives no P/L for a cost in another", async () => {
    mockGetPortfolio.mockResolvedValue({
      holdings: [{ user_portfolio_id: '1', symbol: '0700.HK', quantity: 100, average_cost: 50, currency: 'USD' }],
    });
    mockFetchSnapshotBatch.mockResolvedValue({
      snapshots: [{ symbol: '0700.HK', price: 401.4, change: 4.2, change_percent: 1.06, currency: 'HKD' }],
    });

    const { result } = renderHookWithProviders(() => usePortfolioData());
    await waitFor(() => expect(result.current.loading).toBe(false));

    expect(result.current.rows[0]).toMatchObject({
      currency: 'HKD',
      costCurrency: 'USD',
      marketValue: 40140,
      unrealizedPlPercent: null,
    });
  });

  async function editing(holding: Record<string, unknown>) {
    mockGetPortfolio.mockResolvedValue({
      holdings: [{ user_portfolio_id: '1', symbol: 'AAPL', quantity: 2, currency: 'USD', ...holding }],
    });
    mockFetchSnapshotBatch.mockResolvedValue({ snapshots: [] });
    const { result } = renderHookWithProviders(() => usePortfolioData());
    await waitFor(() => expect(result.current.loading).toBe(false));
    act(() => result.current.openEdit(result.current.rows[0]));
    return result;
  }

  it('says so when a holding could not be removed', async () => {
    (deletePortfolioHolding as Mock).mockRejectedValue(new Error('Network Error'));
    const result = await editing({ average_cost: 10 });
    await act(() => result.current.handleDelete('1').onConfirm());
    expect(toast).toHaveBeenCalledWith(expect.objectContaining({ variant: 'destructive', title: 'Cannot remove holding' }));
  });

  it('sends emptied notes, which the server would otherwise keep', async () => {
    const result = await editing({ average_cost: 10, notes: 'old' });
    act(() => result.current.setEditForm({ ...result.current.editForm, notes: '  ' }));
    await act(() => result.current.handleUpdate());
    expect(updatePortfolioHolding).toHaveBeenCalledWith('1', { notes: '' });
  });

  it('sends only what was edited, so a change made elsewhere meanwhile stays', async () => {
    const result = await editing({ average_cost: '12.34567890123456789', notes: 'old' });
    act(() => result.current.setEditForm({ ...result.current.editForm, quantity: '3' }));
    await act(() => result.current.handleUpdate());
    expect(updatePortfolioHolding).toHaveBeenCalledWith('1', { quantity: 3 });
  });

  it('closes without a request when nothing was edited', async () => {
    const result = await editing({ average_cost: 10 });
    await act(() => result.current.handleUpdate());
    expect(updatePortfolioHolding).not.toHaveBeenCalled();
    expect(result.current.editRow).toBeNull();
  });

  it('saves a holding that has no cost without asking for one', async () => {
    const result = await editing({ average_cost: null });
    act(() => result.current.setEditForm({ ...result.current.editForm, quantity: '3' }));
    await act(() => result.current.handleUpdate());
    expect(updatePortfolioHolding).toHaveBeenCalledWith('1', { quantity: 3 });
    expect(result.current.editRow).toBeNull();
  });

  it.each([
    ['a saved cost cleared', 10, { averageCost: '' }, {}, { averageCost: 'Please enter average cost.' }],
    ['a cost of zero', null, { averageCost: '0' }, {}, { averageCost: 'Please enter a valid average cost greater than 0.' }],
    ['cost text the browser cannot read', null, { averageCost: '' }, { costUnreadable: true }, { averageCost: 'Please enter a valid average cost greater than 0.' }],
    ['no quantity', 10, { quantity: '' }, {}, { quantity: 'Please enter quantity.' }],
    ['quantity text the browser cannot read', 10, { quantity: '' }, { quantityUnreadable: true }, { quantity: 'Please enter a valid quantity greater than 0.' }],
  ])('names the field to fix for %s, until the form changes', async (_, average_cost, patch, unreadable, errors) => {
    const result = await editing({ average_cost });
    act(() => result.current.setEditForm({ ...result.current.editForm, ...patch }));
    await act(() => result.current.handleUpdate(unreadable));
    expect(updatePortfolioHolding).not.toHaveBeenCalled();
    expect(result.current.editErrors).toEqual(errors);
    act(() => result.current.setEditForm({ ...result.current.editForm, quantity: '3', averageCost: '5' }));
    expect(result.current.editErrors).toEqual({});
  });
});
