import { QueryClient, QueryObserver } from '@tanstack/react-query';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { FAILURE_STANDS } from '../errors';

const queryKey = ['shared'];
let client: QueryClient;
const read = vi.fn<() => Promise<string>>();

/** One row of the list coming into view, and leaving it again. */
async function showRow() {
  const leave = new QueryObserver(client, {
    queryKey, queryFn: read, retry: false, staleTime: 5_000, ...FAILURE_STANDS,
  }).subscribe(() => {});
  await vi.advanceTimersByTimeAsync(0);
  leave();
}

beforeEach(() => {
  vi.useFakeTimers();
  client = new QueryClient();
  read.mockReset().mockRejectedValue(new Error('down'));
});
afterEach(() => {
  client.clear();
  vi.useRealTimers();
});

it.each([['no data yet', undefined], ['older data', 'old']])('asks once for many rows, with %s', async (_, held) => {
  if (held) client.setQueryData(queryKey, held, { updatedAt: Date.now() - 60_000 });
  for (let row = 0; row < 5; row += 1) await showRow();
  expect(read).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(31_000);
  await showRow();
  expect(read).toHaveBeenCalledTimes(2);
});

it('holds nothing back once a read has got through', async () => {
  await showRow();
  client.setQueryData(queryKey, 'fresh');
  await client.invalidateQueries({ queryKey });
  await showRow();
  expect(read).toHaveBeenCalledTimes(2);
});
