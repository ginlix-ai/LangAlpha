import type { ComponentType } from 'react';
import { fireEvent, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { OrderReceiptCard } from '@/packs/finance/chat/orders/OrderReceiptCard';
import { renderWithProviders } from '@/test/utils';

const row = {
  user_portfolio_id: '1', symbol: 'AAPL', quantity: 2, average_cost: 10, currency: 'USD', costCurrency: 'USD',
  price: 12, marketValue: 24, unrealizedPlPercent: 20, quoteAvailable: true, places: 2,
};
const list = { rows: [row], loading: false, loaded: true, hasRealHoldings: true };
vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ userId: 'local-dev-user' }) }));
vi.mock('../../framework/DashboardDataContext', () => ({
  useDashboardContext: () => ({
    portfolio: list, watchlist: { ...list, rows: [] }, portfolioHandlers: {}, watchlistHandlers: {}, marketStatus: null,
  }),
}));

import PortfolioWidget from '../PortfolioWidget';
import PortfolioWatchlistWidget from '../PortfolioWatchlistWidget';

const RECEIPT = {
  order_receipt: {
    attempt_id: 'a1', vendor: 'moomoo', action: 'place', mode: 'live',
    order: { symbol: 'AAPL', side: 'buy', qty: '321', order_type: 'market', plan: { id: 'p1', name: 'Buy 654 a week' } },
    outcome: { status: 'filled', filled_qty: '321', avg_fill_price: '49.5' },
  },
};

describe.each([
  ['portfolio', PortfolioWidget, {}],
  ['portfolio and watchlist', PortfolioWatchlistWidget, { defaultTab: 'portfolio' }],
])('the %s widget', (_, Widget, config) => {
  beforeEach(() => localStorage.clear());

  it('hides and shows the figures of an order receipt already open in chat', () => {
    const W = Widget as unknown as ComponentType<Record<string, unknown>>;
    renderWithProviders(
      <><W instance={{ id: 'w', type: 't', config }} updateConfig={vi.fn()} /><OrderReceiptCard artifact={RECEIPT} /></>,
    );
    const receipt = screen.getByTestId('order-receipt');
    expect(receipt).toHaveTextContent('321');
    expect(receipt).toHaveTextContent('654');
    fireEvent.click(screen.getByRole('button', { name: 'Hide values' }));
    for (const figure of ['321', '49.5', '654']) expect(receipt).not.toHaveTextContent(figure);
    fireEvent.click(screen.getByRole('button', { name: 'Show values' }));
    expect(receipt).toHaveTextContent('321');
  });
});
