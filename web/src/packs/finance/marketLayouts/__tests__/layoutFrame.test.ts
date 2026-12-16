import { describe, expect, it } from 'vitest';
import { defaultBarsView } from '@/lib/bars/chartDataLoaders';
import { TARGET_BAR_SPACING } from '@/pages/MarketView/utils/chartConstants';
import { dailyIndex, FOCUS_SPACING, layoutFrame, monthWindow, selectionFrame, windowTime } from '../layoutFrame';

it('restores daily chart dates without matching an adjacent session', () => {
  const dates = [Date.UTC(2026, 11, 8, 19), Date.UTC(2026, 11, 10), Date.UTC(2026, 11, 10, 19)].map(ms => ms / 1000);
  expect(dailyIndex(dates, '2026-12-08')).toBe(0);
  expect(dailyIndex(dates, '2026-12-09')).toBe(-1);
  expect(dailyIndex(dates, '2026-12-10')).toBe(1);
  expect(dailyIndex(dates, '2026-12-10T19:00')).toBe(2);
  expect(dates.map(time => dailyIndex(dates, windowTime(time)))).toEqual([0, 1, 2]);
});

describe('automatic candle framing', () => {
  it.each([320, 359, 719, 720, 980])('inherits MarketView spacing and gutter at %ipx', width => {
    const { from, to } = defaultBarsView({
      defaultView: 'centered', chartWidth: width, dataLen: 200, barSpacing: TARGET_BAR_SPACING['1day'],
    });
    expect(layoutFrame(width, 126, 200, false)).toEqual({ count: 200 - from, right: to - 200 });
  });

  it('caps Auto at the layout lookback and the available history', () => {
    expect(layoutFrame(900, 21, 200, false).count).toBe(21);
    expect(layoutFrame(900, 126, 12, false).count).toBe(12);
  });

  it('keeps a long match intact and adds only available context to a short one', () => {
    expect(layoutFrame(320, 51, 200, true).count).toBe(51);
    expect(layoutFrame(900, 21, 200, true).count).toBeGreaterThan(21);
    expect(layoutFrame(900, 21, 28, true).count).toBe(28);
  });

  const dates = Array.from({ length: 400 }, (_, i) => i);
  const bars = dates.map(time => ({ time }));
  it('counts numeric context in native sessions even when the axis includes a comparison venue', () => {
    const native = [1, 3, 7, 10, 14, 18, 21].map(time => ({ time }));
    expect(selectionFrame({ before: 2, after: 2 }, 2, 3, native, dates, 320)).toEqual({ from: 1, to: 18 });
    expect(selectionFrame({ before: 'auto', after: 2 }, 2, 3, native, dates, 1800)).toEqual({ from: 0, to: 18 });
  });

  it('widens the lead-in without changing the selected month or its follow-up', () => {
    const rule = { before: 'auto', after: 20 } as const;
    const wide = selectionFrame(rule, 200, 220, bars, dates, 1800);
    expect(wide.to).toBe(240);
    expect(1800 / (wide.to - wide.from + 2)).toBeCloseTo(FOCUS_SPACING, 0);
    expect(selectionFrame(rule, 200, 220, bars, dates, 320)).toEqual({ from: 200, to: 240 });
    expect(selectionFrame({ before: 0, after: 20 }, 200, 220, bars, dates, 1800)).toEqual({ from: 200, to: 240 });
  });

  it('respects both history edges and never adds future bars to fill the screen', () => {
    expect(selectionFrame({ before: 'auto', after: 0 }, 4, 12, bars, dates, 1800)).toEqual({ from: 0, to: 12 });
    expect(selectionFrame({ before: 'auto', after: 20 }, 90, 93, bars.slice(0, 100), dates, 700)).toEqual({ from: 51, to: 99 });
  });
});

it('measures months on the calendar even when two venues plot on the same date', () => {
  const dates = Array.from({ length: 200 }, (_, i) => Date.UTC(2024, 2, 31 - i) / 1000)
    .reverse().flatMap(time => [time, time + 19 * 3600]);
  for (const [months, start] of [[1, '2024-02-29'], [3, '2023-12-31'], [6, '2023-09-30']] as const) {
    const { count, limited } = monthWindow(dates, months);
    expect(limited).toBe(false);
    expect(dates.at(-count)).toBe(Date.parse(start) / 1000);
  }
  expect(monthWindow(dates.slice(-24), 1)).toEqual({ count: 24, limited: true });
});
