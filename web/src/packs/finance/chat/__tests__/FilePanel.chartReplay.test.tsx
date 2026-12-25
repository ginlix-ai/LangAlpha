import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';

vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { status: 'running', name: 'ws' } }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

// The chart renders the host's actions inside its replay view, as MarketChart does.
const { surface, replaying } = vi.hoisted(() => ({ surface: vi.fn(), replaying: { current: false } }));
vi.mock('@/pages/MarketView/components/MarketChartSurface', async () => {
  const { ChartReplayViewContext } = await import('@/packs/finance/replay/chartReplayView');
  const { createValueStore } = await import('@/lib/valueStore');
  return {
    MarketChartSurface: (props: Record<string, unknown>) => {
      surface(props);
      const view = createValueStore(replaying.current ? { quote: (q: never) => q, status: 'Replay · May 4, 2020', at: '2020-05-04', shape: '', showFuture: false } : null);
      return (
        <div data-testid="chart-surface" data-symbol={props.symbol as string} data-timeframe={props.timeframe as string}>
          <ChartReplayViewContext.Provider value={view}>{props.headerActions as React.ReactNode}</ChartReplayViewContext.Provider>
        </div>
      );
    },
  };
});

import FilePanel from '@/pages/ChatAgent/components/FilePanel';
import type { ChartAsk } from '../chartTabKind';

const chart = (ask: ChartAsk, seq = 1) => ({ kind: 'pack', packKind: 'chart', ask, seq }) as const;

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
  replaying.current = false;
});

describe('a chart tab in replay', () => {
  it('tells the chart whether its panel is the one on screen', async () => {
    const target = chart({ symbol: 'AAPL' });
    const { rerender } = renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} target={target} />);
    await screen.findByTestId('chart-surface');
    expect(surface.mock.lastCall![0].active).toBe(true);
    rerender(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} target={target} isActive={false} />);
    await waitFor(() => expect(surface.mock.lastCall![0].active).toBe(false));
  });

  it('holds back Add chart to context while the chart replays, and says why', async () => {
    const onAddContext = vi.fn();
    replaying.current = true;
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} onAddContext={onAddContext}
      target={chart({ symbol: 'AAPL' })} />);
    const button = await screen.findByRole('button', { name: 'Exit the replay to add the chart to context' });
    expect(button).toHaveAttribute('aria-disabled', 'true');
    act(() => button.click());
    expect(onAddContext).not.toHaveBeenCalled();
  });

  it('adds the live chart to context once it is not replaying', async () => {
    const onAddContext = vi.fn();
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={[]} onAddContext={onAddContext}
      target={chart({ symbol: 'AAPL' })} />);
    const button = await screen.findByRole('button', { name: 'Add chart to context' });
    act(() => button.click());
    expect(onAddContext).toHaveBeenCalledWith(expect.objectContaining({ source: 'chart', label: 'AAPL · 1day' }));
  });
});
