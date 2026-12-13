import { beforeEach, expect, it, vi } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import { fetchSnapshotBatch } from '@/lib/quotes/snapshotApi';
import AddWatchlistItemDialog from '../AddWatchlistItemDialog';

vi.mock('@/hooks/useSymbolSearch', () => ({
  useSymbolSearch: () => ({
    hits: [{ symbol: 'SAP.DE', name: 'SAP' }, { symbol: 'MSFT', name: 'Microsoft' }],
    loading: false,
  }),
}));
vi.mock('@/lib/quotes/snapshotApi', () => ({ fetchSnapshotBatch: vi.fn() }));

beforeEach(() => {
  vi.mocked(fetchSnapshotBatch).mockReset();
});

it('shows a fresh dashboard quote immediately without starting another request', async () => {
  const { queryClient } = renderWithProviders(<AddWatchlistItemDialog open onAdd={vi.fn()} onClose={vi.fn()} />);
  const hit = await screen.findByText('MSFT');
  // The test client evicts inactive data on the next tick.
  queryClient.setQueryData(queryKeys.quote.detail('MSFT'), { symbol: 'MSFT', price: 427.5, currency: 'USD' });
  fireEvent.click(hit);
  expect(screen.getByText('$427.50')).toBeVisible();
  expect(queryClient.isFetching()).toBe(0);
});

it('keeps the selected price and currency after an earlier request finishes', async () => {
  let finish!: () => void;
  const first = new Promise<void>((resolve) => { finish = resolve; });
  vi.mocked(fetchSnapshotBatch)
    .mockImplementationOnce(async () => {
      await first;
      return { snapshots: [{ symbol: 'SAP.DE', price: 185.25, currency: 'EUR' }] };
    })
    .mockResolvedValueOnce({ snapshots: [{ symbol: 'MSFT', price: 427.5, currency: 'USD' }] });

  const { queryClient } = renderWithProviders(<AddWatchlistItemDialog open onAdd={vi.fn()} onClose={vi.fn()} />);
  fireEvent.click(await screen.findByText('SAP.DE'));
  await waitFor(() => expect(fetchSnapshotBatch).toHaveBeenCalledTimes(1));
  fireEvent.click(screen.getByRole('button', { name: 'Back' }));
  fireEvent.click(screen.getByText('MSFT'));
  expect(await screen.findByText('$427.50')).toBeVisible();
  finish();
  await waitFor(() => expect(queryClient.isFetching()).toBe(0));
  expect(screen.getByText('$427.50')).toBeVisible();
});

it.each(['missing', 'failed'])('displays N/A for a %s quote', async (kind) => {
  if (kind === 'missing') vi.mocked(fetchSnapshotBatch).mockResolvedValueOnce({ snapshots: [] });
  else vi.mocked(fetchSnapshotBatch).mockRejectedValueOnce(new Error('network'));
  renderWithProviders(<AddWatchlistItemDialog open onAdd={vi.fn()} onClose={vi.fn()} />);
  fireEvent.click(await screen.findByText('MSFT'));
  expect(await screen.findByText('N/A')).toBeVisible();
});

it('shows N/A after a failed refresh without erasing the dashboard quote', async () => {
  vi.mocked(fetchSnapshotBatch).mockRejectedValueOnce(new Error('network'));
  const { queryClient } = renderWithProviders(<AddWatchlistItemDialog open onAdd={vi.fn()} onClose={vi.fn()} />);
  const hit = await screen.findByText('MSFT');
  const key = queryKeys.quote.detail('MSFT');
  const row = { symbol: 'MSFT', price: 427.5, currency: 'USD' };
  queryClient.setQueryData(key, row, { updatedAt: Date.now() - 45_000 });
  fireEvent.click(hit);
  expect(await screen.findByText('N/A')).toBeVisible();
  expect(queryClient.getQueryData(key)).toEqual(row);
});

it('keeps the next save pending when the previous request finishes', async () => {
  vi.mocked(fetchSnapshotBatch).mockResolvedValue({ snapshots: [] });
  let finishFirst!: (ok: boolean) => void;
  let finishSecond!: (ok: boolean) => void;
  const onAdd = vi.fn()
    .mockReturnValueOnce(new Promise<boolean>((resolve) => { finishFirst = resolve; }))
    .mockReturnValueOnce(new Promise<boolean>((resolve) => { finishSecond = resolve; }));
  const onClose = vi.fn();
  renderWithProviders(<AddWatchlistItemDialog open onAdd={onAdd} onClose={onClose} />);
  const add = () => screen.getByRole('button', { name: 'Add to Watchlist' });
  fireEvent.click(await screen.findByText('MSFT'));
  fireEvent.click(add());
  expect(screen.getByLabelText('Notes')).toBeDisabled();
  for (const alert of screen.getAllByRole('spinbutton')) expect(alert).toBeDisabled();
  fireEvent.click(screen.getByRole('button', { name: 'Back' }));
  fireEvent.click(screen.getByText('SAP.DE'));
  expect(screen.getByLabelText('Notes')).toBeEnabled();
  fireEvent.change(screen.getByLabelText('Notes'), { target: { value: 'Next draft' } });
  fireEvent.click(add());
  expect(onAdd).toHaveBeenCalledTimes(2);

  await act(async () => finishFirst(true));
  expect(onClose).not.toHaveBeenCalled();
  expect(add()).toBeDisabled();
  expect(screen.getByLabelText('Notes')).toHaveValue('Next draft');
  await act(async () => finishSecond(true));
  expect(onClose).toHaveBeenCalledTimes(1);
});
