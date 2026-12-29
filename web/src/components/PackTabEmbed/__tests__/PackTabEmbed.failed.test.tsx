import React from 'react';
import { it, expect, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { createTestQueryClient } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';

/** The tab's code does not arrive the first time, as when the connection drops. */
const { asks } = vi.hoisted(() => ({ asks: { count: 0 } }));
vi.mock('@/lib/importAgain', async (importOriginal) => {
  // The real one around it, since the page and its embed ask at once and share that ask.
  const { importAgain } = await importOriginal<typeof import('@/lib/importAgain')>();
  return {
    importAgain: <T,>(load: () => Promise<T>) => importAgain(String(load).includes('embedParts')
      ? () => ((asks.count += 1) === 1 ? Promise.reject(new Error('dropped')) : load())
      : load),
  };
});

import { PackTabEmbed, usePackTabOffered } from '..';

function Section() {
  // Nothing serves this source, which only the tab's own code can say.
  const offered = usePackTabOffered('chart', { symbol: 'AAPL', replay: { source: 'nowhere', ref: 'x' } });
  return offered ? <h2>Its replay</h2> : null;
}

it('says a tab whose code did not arrive could not load, and mends the whole page once a later ask is answered', async () => {
  const error = vi.spyOn(console, 'error').mockImplementation(() => {});
  const client = createTestQueryClient();
  client.setQueryDefaults(queryKeys.features.list(), { gcTime: Infinity });
  client.setQueryData(queryKeys.features.list(), { packs: ['finance'] });
  const ui = (extra?: React.ReactNode) => (
    <QueryClientProvider client={client}>
      <h1>The page</h1>
      <Section />
      <PackTabEmbed kind="chart" ask={{ symbol: 'AAPL', replay: { source: 'nowhere', ref: 'x' } }} />
      {extra}
    </QueryClientProvider>
  );
  const { rerender } = render(ui());
  expect(await screen.findByText(/Couldn't load this view/)).toBeInTheDocument();
  expect(screen.getByRole('heading', { name: 'The page' })).toBeInTheDocument();
  // Not known to be missing, so a page that asks keeps its section.
  expect(screen.getByRole('heading', { name: 'Its replay' })).toBeInTheDocument();

  rerender(ui(<Section />));
  expect(await screen.findByText('This view isn\'t available here.', undefined, { timeout: 20_000 })).toBeInTheDocument();
  expect(screen.queryByRole('heading', { name: 'Its replay' })).toBeNull();
  error.mockRestore();
}, 30_000);
