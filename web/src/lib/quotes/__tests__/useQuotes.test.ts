import { QueryClient } from '@tanstack/react-query';
import { act, waitFor } from '@testing-library/react';
import { expect, it } from 'vitest';
import { queryKeys } from '@/lib/queryKeys';
import { renderHookWithProviders } from '@/test/utils';
import { useQuotes } from '../useQuotes';

it('shows the latest price when two updates share a timestamp', async () => {
  const queryClient = new QueryClient();
  const key = queryKeys.quote.detail('AAPL');
  const updatedAt = Date.now();
  const symbols = ['AAPL'];
  queryClient.setQueryData(key, { symbol: 'AAPL', price: 10 }, { updatedAt });
  const { result } = renderHookWithProviders(
    () => useQuotes(symbols, { refetchInterval: false }),
    { queryClient },
  );
  expect(result.current.quotes.AAPL?.price).toBe(10);

  act(() => {
    queryClient.setQueryData(key, { symbol: 'AAPL', price: 11 }, { updatedAt });
  });
  await waitFor(() => expect(result.current.quotes.AAPL?.price).toBe(11));
});
