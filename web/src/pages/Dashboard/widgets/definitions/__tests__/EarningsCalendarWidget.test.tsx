import { screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { getWidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import { renderWithProviders } from '@/test/utils';

const fetchEarningsCalendar = vi.hoisted(() => vi.fn());
vi.mock('../../../utils/api', () => ({ fetchEarningsCalendar }));

import EarningsCalendarWidget from '../EarningsCalendarWidget';

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date'] });
  // The list asks for more rows as it nears its end.
  vi.stubGlobal('IntersectionObserver', class { observe() {} disconnect() {} });
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

async function snapshotAt(now: Date, dates: string[]) {
  vi.setSystemTime(now);
  fetchEarningsCalendar.mockReset().mockResolvedValue({ data: dates.map((date, i) => ({ symbol: `T${i}`, date })) });
  const props = { instance: { id: 'w', type: 'calendar.earnings', config: {} } } as unknown as Parameters<typeof EarningsCalendarWidget>[0];
  renderWithProviders(<EarningsCalendarWidget {...props} />);
  await screen.findByText('T0');
  return (await getWidgetContextSnapshot('w'))!;
}

// The suite runs in Los Angeles, where 14 March 2027 is 23 hours long.
it('groups reports by calendar day on the day the clocks go forward', async () => {
  const { data } = await snapshotAt(new Date(2027, 2, 14, 12), ['2027-03-14', '2027-03-15', '2027-03-16', '2027-03-21', '2027-03-28']);
  expect(data).toMatchObject({ counts: { today: 1, tomorrow: 1, week: 1, next: 1, later: 1 } });
});

// 7 November 2027 is 25 hours long there.
it('asks for the whole window across the day the clocks go back', async () => {
  await snapshotAt(new Date(2027, 10, 1, 0, 30), ['2027-11-01']);
  expect(fetchEarningsCalendar).toHaveBeenCalledWith({ from: '2027-11-01', to: '2027-11-15' });
});
