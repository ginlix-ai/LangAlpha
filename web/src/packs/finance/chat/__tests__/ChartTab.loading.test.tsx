import { expect, it, vi } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { createTestQueryClient } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';

/** The chart's own code, held back as on a slow connection. */
const { code } = vi.hoisted(() => {
  let arrive!: () => void;
  const arrived = new Promise<void>((resolve) => { arrive = resolve; });
  return { code: { arrive, arrived } };
});
vi.mock('@/pages/MarketView/components/MarketChartSurface', async () => {
  await code.arrived;
  return { MarketChartSurface: () => <div data-testid="chart-surface" /> };
});

import { ChartTab } from '../ChartTab';

it('says the chart is loading while its code is on the way, and does not leave the pane blank', async () => {
  const client = createTestQueryClient();
  client.setQueryData(queryKeys.features.list(), { packs: ['finance'] });
  render(
    <QueryClientProvider client={client}>
      <ChartTab spec={{ symbol: 'AAPL', timeframe: '1day' }} tabId="t" workspaceId="ws" onChange={() => {}} onRetarget={() => {}}
        onAddContext={null} onOpenPage={null} commentUi={null} active />
    </QueryClientProvider>,
  );
  expect(screen.getByRole('status')).toHaveTextContent('Fetching real-time market data');
  expect(screen.queryByRole('button')).toBeNull();
  await act(async () => { code.arrive(); await code.arrived; });
  expect(await screen.findByTestId('chart-surface')).toBeInTheDocument();
  expect(screen.queryByRole('status')).toBeNull();
});
