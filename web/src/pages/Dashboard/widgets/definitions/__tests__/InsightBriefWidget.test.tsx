import type { QueryClient } from '@tanstack/react-query';
import { act, fireEvent, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import i18n from '@/i18n';
import { runAuthResets } from '@/lib/authResets';
import { getWidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import { queryKeys } from '@/lib/queryKeys';
import { renderWithProviders } from '@/test/utils';

const api = vi.hoisted(() => ({
  fetchTodayInsights: vi.fn(),
  getInsightDetail: vi.fn(),
  generatePersonalizedInsight: vi.fn(),
}));
const openInsight = vi.hoisted(() => vi.fn());
vi.mock('../../../utils/api', () => api);
vi.mock('../../framework/DashboardDataContext', () => ({
  useDashboardContext: () => ({ modals: { openInsight } }),
}));

import InsightBriefWidget from '../InsightBriefWidget';

const brief = (id: string, headline: string, type = 'pre_market') => ({
  market_insight_id: id, type, headline, summary: '',
});

function renderWidget(queryClient?: QueryClient) {
  const props = { instance: { id: 'w', type: 'insight.brief', config: {} } } as unknown as Parameters<typeof InsightBriefWidget>[0];
  return renderWithProviders(<InsightBriefWidget {...props} />, { queryClient });
}

describe('InsightBriefWidget', () => {
  beforeEach(() => Object.values(api).forEach((call) => call.mockReset()));
  afterEach(async () => {
    vi.useRealTimers();
    await act(() => i18n.changeLanguage('en-US'));
  });

  it('reads the briefs again when the language changes', async () => {
    api.fetchTodayInsights
      .mockResolvedValueOnce([brief('a', 'Chips fall')])
      .mockResolvedValueOnce([brief('a', '芯片股下跌')]);
    renderWidget();
    expect(await screen.findByText('Chips fall')).toBeInTheDocument();

    await act(() => i18n.changeLanguage('zh-CN'));

    expect(await screen.findByText('芯片股下跌')).toBeInTheDocument();
    expect(api.fetchTodayInsights).toHaveBeenLastCalledWith('zh-CN');
  });

  it('shows the next account none of the last one\'s briefs', async () => {
    api.fetchTodayInsights.mockResolvedValueOnce([brief('a', 'Their holdings', 'personalized')]);
    const first = renderWidget();
    await screen.findByText('Their holdings');
    first.unmount();
    // What AuthContext does at a sign-out or an account switch.
    first.queryClient.clear();
    api.fetchTodayInsights.mockResolvedValueOnce([brief('c', 'Chips fall')]);

    renderWidget(first.queryClient);
    expect(screen.queryByText('Their holdings')).not.toBeInTheDocument();
    expect(await screen.findByText('Chips fall')).toBeInTheDocument();
    expect((await getWidgetContextSnapshot('w'))?.text).not.toContain('Their holdings');
  });

  it('drops a brief that arrives after its account has gone', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let answer: (detail: unknown) => void = () => {};
    api.fetchTodayInsights.mockResolvedValue([brief('a', 'Chips fall')]);
    api.generatePersonalizedInsight.mockResolvedValue({ market_insight_id: 'b' });
    api.getInsightDetail.mockImplementationOnce(() => new Promise((resolve) => { answer = resolve; }));
    const { queryClient } = renderWidget();
    await screen.findByText('Chips fall');
    fireEvent.click(screen.getByRole('button', { name: 'Generate Personalized Brief' }));
    await act(() => vi.advanceTimersByTimeAsync(6000));
    expect(api.getInsightDetail).toHaveBeenCalledTimes(1);

    // The next account is in, its briefs loaded, when the reply lands.
    api.fetchTodayInsights.mockReturnValue(new Promise(() => {}));
    queryClient.clear();
    runAuthResets();
    queryClient.setQueryData(queryKeys.insights.today('en-US'), [brief('c', 'Oil steadies')]);
    openInsight.mockClear();
    await act(async () => answer({ ...brief('b', 'Their holdings', 'personalized'), status: 'completed' }));

    expect(queryClient.getQueryData(queryKeys.insights.today('en-US'))).toEqual([brief('c', 'Oil steadies')]);
    expect(openInsight).not.toHaveBeenCalled();
  });

  it('hands the agent the personalized brief it just showed', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    api.fetchTodayInsights
      .mockResolvedValueOnce([brief('a', 'Chips fall')])
      // The list cannot be read again: the brief just read is still shown.
      .mockRejectedValue(new Error('offline'));
    api.generatePersonalizedInsight.mockResolvedValue({ market_insight_id: 'b' });
    api.getInsightDetail.mockResolvedValue({ ...brief('b', 'Your holdings', 'personalized'), status: 'completed' });
    renderWidget();
    await screen.findByText('Chips fall');

    fireEvent.click(screen.getByRole('button', { name: 'Generate Personalized Brief' }));
    await act(() => vi.advanceTimersByTimeAsync(6000));

    expect(await screen.findByText('Your holdings')).toBeInTheDocument();
    expect(openInsight).toHaveBeenCalledWith('b');
    expect((await getWidgetContextSnapshot('w'))?.text).toContain('Your holdings');
  });
});
