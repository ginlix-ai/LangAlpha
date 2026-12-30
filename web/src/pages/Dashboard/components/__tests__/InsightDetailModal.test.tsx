import { act, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import i18n from '@/i18n';
import { renderWithProviders } from '@/test/utils';

const getInsightDetail = vi.hoisted(() => vi.fn());
vi.mock('../../utils/api', () => ({ getInsightDetail }));

import InsightDetailModal from '../InsightDetailModal';

afterEach(async () => {
  await act(() => i18n.changeLanguage('en-US'));
});

it('reads an open brief again when the page changes language', async () => {
  getInsightDetail.mockImplementation(async (id: string, locale: string) => ({
    market_insight_id: id,
    type: 'pre_market',
    headline: locale === 'zh-CN' ? '芯片股下跌' : 'Chips fall',
    content: [],
  }));
  renderWithProviders(<InsightDetailModal marketInsightId="a" onClose={() => {}} />);
  expect((await screen.findAllByText('Chips fall')).length).toBeGreaterThan(0);

  await act(() => i18n.changeLanguage('zh-CN'));

  expect((await screen.findAllByText('芯片股下跌')).length).toBeGreaterThan(0);
  expect(screen.queryByText('Chips fall')).not.toBeInTheDocument();
});
