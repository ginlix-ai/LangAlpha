import { describe, it, expect, vi, beforeEach } from 'vitest';
import { renderHook } from '@testing-library/react';
import type { ISeriesApi, SeriesMarker, Time } from 'lightweight-charts';

import type { ChartDataPoint } from '@/types/market';
import { getChartTheme } from '../../utils/chartConstants';

const setMarkers = vi.fn();
vi.mock('lightweight-charts', async (orig) => ({
  ...(await orig<object>()),
  createSeriesMarkers: () => ({ setMarkers }),
}));

import { useChartOverlays } from '../useChartOverlays';

const utc = (y: number, m: number, d: number, h = 0, min = 0): number => Date.UTC(y, m - 1, d, h, min) / 1000;
const bar = (time: number): ChartDataPoint => ({ time, open: 1, high: 1, low: 1, close: 1, volume: 1 });

function fiveMinuteSession(y: number, m: number, d: number): ChartDataPoint[] {
  const bars: ChartDataPoint[] = [];
  for (let min = 9 * 60 + 30; min < 16 * 60; min += 5) bars.push(bar(utc(y, m, d, Math.floor(min / 60), min % 60)));
  return bars;
}

const FRI_MON_5M = [...fiveMinuteSession(2026, 10, 30), ...fiveMinuteSession(2026, 11, 2)];

function earningsMarkers(chartData: ChartDataPoint[], earnings: NonNullable<Parameters<typeof useChartOverlays>[2]>) {
  setMarkers.mockClear();
  const { unmount } = renderHook(() =>
    useChartOverlays({ current: {} as ISeriesApi<'Candlestick'> }, chartData, earnings, null, { earnings: true }, 'AAPL'),
  );
  const markers = setMarkers.mock.calls[setMarkers.mock.calls.length - 1][0] as Array<{ time: number; position: string; shape: string; color: string }>;
  unmount();
  return markers;
}

describe('useChartOverlays earnings markers', () => {
  const { upColor, downColor, text: neutral } = getChartTheme('dark');

  beforeEach(() => setMarkers.mockClear());

  it('draws a beat as a green up arrow below the bar and a miss as a red down arrow above it', () => {
    const [beat] = earningsMarkers(FRI_MON_5M, [{ date: '2026-11-02', epsActual: 2.05, epsEstimate: 1.99 }]);
    const [miss] = earningsMarkers(FRI_MON_5M, [{ date: '2026-11-02', epsActual: 1.9, epsEstimate: 1.99 }]);
    expect(beat).toMatchObject({ shape: 'arrowUp', position: 'belowBar', color: upColor });
    expect(miss).toMatchObject({ shape: 'arrowDown', position: 'aboveBar', color: downColor });
  });

  it('draws a neutral circle, not a beat, when the estimate or the actual is missing', () => {
    const rows = earningsMarkers(FRI_MON_5M, [
      { date: '2026-11-02', epsActual: 2.05, epsEstimate: null },
      { date: '2026-11-02', epsActual: null, epsEstimate: 1.99 },
    ]);
    expect(rows).toHaveLength(2);
    for (const m of rows) expect(m).toMatchObject({ shape: 'circle', position: 'aboveBar', color: neutral });
  });

  it('puts a weekend date on the next session open, and a Monday date on Monday, not on Friday close', () => {
    const entry = { epsActual: 2, epsEstimate: 1 };
    const [sat] = earningsMarkers(FRI_MON_5M, [{ ...entry, date: '2026-10-31' }]);
    const [mon] = earningsMarkers(FRI_MON_5M, [{ ...entry, date: '2026-11-02' }]);
    expect(sat.time).toBe(utc(2026, 11, 2, 9, 30));
    expect(mon.time).toBe(utc(2026, 11, 2, 9, 30));
  });

  it('draws no marker for a date before the first bar or after the last bar', () => {
    const entry = { epsActual: 2, epsEstimate: 1 };
    expect(earningsMarkers(FRI_MON_5M, [{ ...entry, date: '2026-10-29' }])).toEqual([]);
    expect(earningsMarkers(FRI_MON_5M, [{ ...entry, date: '2026-11-03' }])).toEqual([]);
  });

  it('does not set the markers again when a live bar ticks and a layer hands over equal markers in a new array', () => {
    setMarkers.mockClear();
    const earnings = [{ date: '2026-11-02', epsActual: 2, epsEstimate: 1 }];
    const visibility = { earnings: true };
    const series = { current: {} as ISeriesApi<'Candlestick'> };
    const layer = () => [{ time: utc(2026, 10, 30, 9, 30) as Time, position: 'aboveBar' as const, shape: 'circle' as const, color: '#888', text: 'L' }];
    const { rerender, unmount } = renderHook(({ bars }: { bars: ChartDataPoint[] }) =>
      useChartOverlays(series, bars, earnings, null, visibility, 'AAPL', layer()),
    { initialProps: { bars: FRI_MON_5M } });
    for (let i = 0; i < 5; i++) rerender({ bars: [...FRI_MON_5M.slice(0, -1), { ...FRI_MON_5M.at(-1)!, close: 1 + i }] });
    expect(setMarkers).toHaveBeenCalledTimes(1);
    expect(setMarkers.mock.calls[0][0]).toHaveLength(2);
    unmount();
  });
});

describe('useChartOverlays under a replay', () => {
  const series = { current: {} as ISeriesApi<'Candlestick'> };
  type Record = { date?: string; fiscalDateEnding?: string; epsActual?: number | null; epsEstimate?: number | null };
  type Marker = SeriesMarker<Time>;

  // Renders once per playhead, the bars shown being the tape up to it, and
  // reports the markers in view at each, with how often they were set.
  // `layer` stands for an agent layer's markers, handed over in a new array each sync.
  function playThrough(
    tape: ChartDataPoint[],
    earnings: Record[],
    grades: Array<{ date: string; action: string }> = [],
    layer?: (shown: ChartDataPoint[]) => Marker[],
  ) {
    setMarkers.mockClear();
    const visibility = { earnings: true, grades: true };
    const overlay = { grades };
    const { rerender, unmount } = renderHook(({ shown }: { shown: ChartDataPoint[] }) =>
      useChartOverlays(series, shown, earnings, overlay, visibility, 'AAPL', layer?.(shown), 'dark', { replaying: true }),
    { initialProps: { shown: tape.slice(0, 1) } });
    const at = new Map<number, number[]>();
    let last: Array<{ time: number }> = [];
    for (let i = 0; i < tape.length; i++) {
      rerender({ shown: tape.slice(0, i + 1) });
      const calls = setMarkers.mock.calls;
      if (calls.length) last = calls[calls.length - 1][0];
      at.set(tape[i].time, last.map((m) => m.time));
    }
    const sets = setMarkers.mock.calls.length;
    unmount();
    return { at, sets };
  }

  const earning = (date: string): Record => ({ date, epsActual: 2, epsEstimate: 1 });
  const MON_TUE_5M = [...fiveMinuteSession(2026, 11, 2), ...fiveMinuteSession(2026, 11, 3)];
  // Hourly bars through the extended session, 04:00 to 19:00.
  const hourlySession = (y: number, m: number, d: number) => Array.from({ length: 16 }, (_, h) => bar(utc(y, m, d, 4 + h)));
  const MON_TUE_1H = [...hourlySession(2026, 11, 2), ...hourlySession(2026, 11, 3)];
  const FRI_MON_TUE_1D = [bar(utc(2026, 10, 30)), bar(utc(2026, 11, 2)), bar(utc(2026, 11, 3))];

  it('hides a record dated by day on every bar of that day and shows it, on the day, from the next session', () => {
    const { at } = playThrough(MON_TUE_5M, [earning('2026-11-02')]);
    for (const b of fiveMinuteSession(2026, 11, 2)) expect(at.get(b.time)).toEqual([]);
    for (const b of fiveMinuteSession(2026, 11, 3)) expect(at.get(b.time)).toEqual([utc(2026, 11, 2, 9, 30)]);
  });

  it('gates a grade dated by day the same way', () => {
    const { at } = playThrough(MON_TUE_5M, [], [{ date: '2026-11-02', action: 'upgrade' }]);
    expect(at.get(utc(2026, 11, 2, 15, 55))).toEqual([]);
    expect(at.get(utc(2026, 11, 3, 9, 30))).toEqual([utc(2026, 11, 2, 9, 30)]);
  });

  it('on an hourly chart, keeps a record off its day\'s post-market bars and shows it on the day\'s first bar from the next session', () => {
    const { at } = playThrough(MON_TUE_1H, [earning('2026-11-02')]);
    for (const b of hourlySession(2026, 11, 2)) expect(at.get(b.time)).toEqual([]);
    for (const b of hourlySession(2026, 11, 3)) expect(at.get(b.time)).toEqual([utc(2026, 11, 2, 4)]);
  });

  it('reads only the date of a timestamped record, on the venue\'s calendar', () => {
    const dateOnly = playThrough(MON_TUE_1H, [earning('2026-11-02')]).at;
    // 16:05 and 20:30 New York on Monday; the second is already Tuesday in UTC.
    for (const date of ['2026-11-02T16:05:00-05:00', '2026-11-03T01:30:00Z', '2026-11-02T16:05:00']) {
      expect(playThrough(MON_TUE_1H, [earning(date)]).at).toEqual(dateOnly);
    }
  });

  it('on a daily chart, shows a record dated by day from the next day\'s bar', () => {
    const { at } = playThrough(FRI_MON_TUE_1D, [earning('2026-11-02')], [{ date: '2026-11-02T13:00:00Z', action: 'downgrade' }]);
    expect(at.get(utc(2026, 11, 2))).toEqual([]);
    expect(at.get(utc(2026, 11, 3))).toEqual([utc(2026, 11, 2), utc(2026, 11, 2)]);
  });

  it('shows a record from the first loaded day once the playhead leaves that day, and never one dated before it', () => {
    const daily = playThrough(FRI_MON_TUE_1D, [earning('2026-10-30'), earning('2026-10-29')]).at;
    expect(daily.get(utc(2026, 10, 30))).toEqual([]);
    expect(daily.get(utc(2026, 11, 2))).toEqual([utc(2026, 10, 30)]);
    expect(daily.get(utc(2026, 11, 3))).toEqual([utc(2026, 10, 30)]);

    const hourly = playThrough(MON_TUE_1H, [earning('2026-11-02'), earning('2026-11-01'), earning('2026-10-30')]).at;
    expect(hourly.get(utc(2026, 11, 2, 19))).toEqual([]);
    expect(hourly.get(utc(2026, 11, 3, 4))).toEqual([utc(2026, 11, 2, 4)]);
  });

  it('never shows a record dated only by its fiscal period end, which says nothing of when it came out', () => {
    const { at } = playThrough(MON_TUE_5M, [{ fiscalDateEnding: '2026-09-30', epsActual: 2, epsEstimate: 1 }]);
    expect([...at.values()].every((m) => m.length === 0)).toBe(true);
  });

  it('sets the markers only when the set in view changes, not per bar', () => {
    const { sets } = playThrough(MON_TUE_5M, [earning('2026-11-02')]);
    // The first bar, then the record coming into view.
    expect(sets).toBe(2);
  });

  it('does not set the markers per bar for a layer that hands over equal markers in a new array each sync', () => {
    const lineOnly = () => [];
    expect(playThrough(MON_TUE_5M, [earning('2026-11-02')], [], lineOnly).sets).toBe(2);

    const pinned = (): Marker[] => [{ time: utc(2026, 11, 2, 10) as Time, position: 'aboveBar', shape: 'circle', color: '#888', text: 'L' }];
    expect(playThrough(MON_TUE_5M, [earning('2026-11-02')], [], pinned).sets).toBe(2);
  });

  it('sets the markers again when a layer\'s markers change in content', () => {
    // The layer's marker turns from grey to red at 12:00 Monday.
    const recolored = (shown: ChartDataPoint[]): Marker[] => [{
      time: utc(2026, 11, 2, 10) as Time, position: 'aboveBar', shape: 'circle',
      color: shown.at(-1)!.time >= utc(2026, 11, 2, 12) ? '#f00' : '#888', text: 'L',
    }];
    // The first bar, the recolor, then the record coming into view.
    expect(playThrough(MON_TUE_5M, [earning('2026-11-02')], [], recolored).sets).toBe(3);
  });

  it('hides a shown record again when the playhead goes back to its day, and shows it again going forward', () => {
    for (const tape of [MON_TUE_5M, MON_TUE_1H]) {
      setMarkers.mockClear();
      const earnings = [earning('2026-11-02')];
      const visibility = { earnings: true };
      const { rerender, unmount } = renderHook(({ shown }: { shown: ChartDataPoint[] }) =>
        useChartOverlays(series, shown, earnings, null, visibility, 'AAPL', undefined, 'dark', { replaying: true }),
      { initialProps: { shown: tape } });
      expect(setMarkers.mock.calls.at(-1)![0]).toHaveLength(1);
      rerender({ shown: tape.slice(0, 10) });
      expect(setMarkers.mock.calls.at(-1)![0]).toEqual([]);
      rerender({ shown: tape.slice(0, tape.length / 2 + 1) });
      expect(setMarkers.mock.calls.at(-1)![0]).toHaveLength(1);
      unmount();
    }
  });

  it('on a daily chart, hides a record again when the playhead goes back to its day', () => {
    setMarkers.mockClear();
    const earnings = [earning('2026-11-02')];
    const { rerender, unmount } = renderHook(({ shown }: { shown: ChartDataPoint[] }) =>
      useChartOverlays(series, shown, earnings, null, { earnings: true }, 'AAPL', undefined, 'dark', { replaying: true }),
    { initialProps: { shown: FRI_MON_TUE_1D } });
    expect(setMarkers.mock.calls.at(-1)![0]).toEqual([expect.objectContaining({ time: utc(2026, 11, 2) })]);
    rerender({ shown: FRI_MON_TUE_1D.slice(0, 2) });
    expect(setMarkers.mock.calls.at(-1)![0]).toEqual([]);
    unmount();
  });
});
