/** The saved answers on the Investing profile section, in the words the
 *  questions print them in and the language the app is in. */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import i18n from '@/i18n';
import { switchLocale } from '@/lib/locale';

const h = vi.hoisted(() => ({ preferences: {} as Record<string, unknown> }));
vi.mock('@/hooks/usePreferences', () => ({ usePreferences: () => ({ preferences: h.preferences, isLoading: false }) }));
vi.mock('@/packs/finance/welcome/useWelcomeOffer', () => ({ useWelcomeOffer: () => null }));

import { InvestingProfilePanel } from '../panels/InvestingProfilePanel';

function facts(preferences: Record<string, unknown>) {
  h.preferences = preferences;
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter>
        <InvestingProfilePanel />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  const names = screen.queryAllByRole('term').map((el) => el.textContent);
  const values = screen.queryAllByRole('definition').map((el) => el.textContent);
  return Object.fromEntries(names.map((name, i) => [name, values[i]]));
}

const ANSWERS = {
  risk_preference: { risk_level: 'moderate' },
  investment_preference: { experience: '3_10y', markets: ['us', 'hk'], familiar_instruments: ['stock', 'etf'] },
};

afterEach(async () => {
  cleanup();
  await switchLocale(i18n, 'en-US');
});

describe('Settings: the investing answers', () => {
  it('reads in Chinese when the app does', async () => {
    await switchLocale(i18n, 'zh-CN');
    expect(facts(ANSWERS)).toEqual({
      风险等级: '稳健',
      投资经验: '3–10 年',
      关注市场: '美国、香港',
      交易过的品种: '股票、ETF',
    });
  });

  it('reads in the words the questions print, in English too', () => {
    expect(facts(ANSWERS)).toEqual({
      'Risk level': 'Moderate',
      Experience: '3–10 years',
      Markets: 'United States, Hong Kong',
      'Traded before': 'Stocks, ETFs',
    });
  });

  it("keeps what no question offers, a sector of the user's own as its card prints it", () => {
    expect(
      facts({
        risk_preference: { risk_tolerance: 'low, near retirement', markets: ['us'] },
        investment_preference: { horizon: 'long_term', sectors: ['energy', 'space_mining'], dividend_goal: '4%' },
      }),
    ).toEqual({
      'Risk tolerance': 'low, near retirement',
      // A key another section owns is not that section's answer.
      Markets: 'us',
      'Usual holding time': 'long_term',
      Sectors: 'Energy, space mining',
      'Dividend Goal': '4%',
    });
  });

  it('draws no row, and no section, for a key that holds nothing', () => {
    expect(facts({ risk_preference: { risk_level: null, risk_tolerance: '  ' }, investment_preference: { sectors: [] } })).toEqual({});
    expect(screen.queryByText('Risk tolerance')).not.toBeInTheDocument();
  });
});
