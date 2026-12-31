import { beforeEach, describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import type { TradingPermission } from '@/types/api';
import { plan } from '../../tradingPlans/__tests__/fixtures';

vi.mock('../../tradingPlans/api', () => ({ getTradingPlans: vi.fn() }));
vi.mock('@/api/tradingPermission', () => ({ getTradingPermission: vi.fn(), updateTradingPermission: vi.fn() }));

import { getTradingPermission } from '@/api/tradingPermission';
import { getTradingPlans } from '../../tradingPlans/api';
import { TradingLine } from '../TradingLine';

const levels = (level: TradingPermission['level'], paper_level: TradingPermission['paper_level']) =>
  vi.mocked(getTradingPermission).mockResolvedValue({ level, paper_level, agreement_version: 1, agreed_at: null, updated_at: null });

describe('the levels and plans on one line', () => {
  beforeEach(() => {
    vi.mocked(getTradingPlans).mockResolvedValue([plan({ status: 'active' }), plan({ plan_id: 'p2', status: 'paused' })]);
  });

  it('counts the plans that let orders out, and leads to Settings', async () => {
    levels('plan_first', 'autonomous');
    renderWithProviders(<TradingLine />);
    const link = await screen.findByRole('link', { name: 'Live: Approve plans · Paper: Full autonomy · 1 plan' });
    expect(link).toHaveAttribute('href', '/settings?tab=trading#trading-permission');
  });

  it('says a level both share once', async () => {
    levels('plan_first', 'plan_first');
    renderWithProviders(<TradingLine />);
    expect(await screen.findByText('Live and paper: Approve plans · 1 plan')).toBeInTheDocument();
  });
});
