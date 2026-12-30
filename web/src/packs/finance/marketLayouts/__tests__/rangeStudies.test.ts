import { expect, it } from 'vitest';
import { CHART_THEME, computeExtendedHoursRegions } from '@/pages/MarketView/utils/chartConstants';
import { openingStudy, sessions, squeezeStudy, usClock, usSessionAt } from '../rangeStudies';
import { validateMarketLayout } from '../model.mjs';
import { PriceDisplay, visibleProfile } from '../priceDisplay';
import { builtinLayout } from '../builtins';

const bar = (time: number, close = 100, volume = 100) =>
  ({ time, open: close, high: close + 1, low: close - 1, close, volume });
const zone = 'America/New_York';

it('compares complete opening windows across DST and excludes extended hours from VWAP', () => {
  const days = ['2026-03-06T14:30Z', '2026-03-09T13:30Z'].map(date => Date.parse(date) / 1000);
  const bars = days.flatMap((t, i) => [bar(t - 300, 70), bar(t, 100, 100 + i * 300),
    bar(t + 300, 104), bar(t + 600, 102), bar(t + 900, 101), bar(t + 390 * 60, 200)]);
  const result = openingStudy(bars, 'NVDA', zone, 15);
  expect(result.events[0]).toMatchObject({ start: 7, end: 10, relativeVolume: 2, high: 105, low: 99 });
  expect(result.points.get(days[1])?.high).toBeUndefined();
  expect(result.points.get(days[1] + 600)).toMatchObject({ vwap: 101, previous: undefined });
  expect(result.events[0]).toMatchObject({ complete: false, priorSessions: 1 });
  expect(result.points.size).toBe(8);
  expect(sessions(bars, 'NVDA', zone)[0].next).toBe(6);
  expect(openingStudy(bars.filter((_, i) => i !== 8), 'NVDA', zone, 15).events).toHaveLength(1);
});

it('keeps prior levels in the price scale when a gap moves the whole opening range above them', () => {
  const open = Date.parse('2026-03-09T13:30Z') / 1000;
  const prior = Array.from({ length: 78 }, (_, i) => bar(open + i * 300));
  const next = open + 86400;
  const bars = [...prior, ...Array.from({ length: 4 }, (_, i) => bar(next + i * 300, 140))];
  const display = new PriceDisplay();
  const getVisibleRange = () => ({ from: next, to: bars.at(-1)!.time });
  display.attached({
    chart: { timeScale: () => ({ getVisibleRange }) } as Parameters<PriceDisplay['attached']>[0]['chart'],
    series: { priceToCoordinate: price => price }, requestUpdate: () => {},
  });
  display.configure({ bars: () => ({ bars, end: bars.length }), colors: CHART_THEME.dark, style: {}, study: openingStudy(bars, 'NVDA', zone, 15) });
  expect(display.autoscaleInfo()?.priceRange).toEqual({ minValue: 99, maxValue: 141 });
});

it('counts compression up to the release and only reports available forward returns', () => {
  const bars = Array.from({ length: 46 }, (_, i) => bar(i, i < 40 ? 100 : i === 40 ? 150 : 165));
  const { points, events } = squeezeStudy(bars);
  expect(squeezeStudy(bars, 30).events[0]).toMatchObject({ start: 0, end: 10, length: 21 });
  expect(squeezeStudy(bars, 41).events).toEqual([]);
  expect(points.get(39)).toMatchObject({ compressed: true, momentum: 0 });
  expect(points.get(40)?.release).toBe(true);
  expect(events[0]).toMatchObject({ start: 19, end: 40 });
  expect(events[0].returns[0]).toBeCloseTo(10);
  expect(events[0].returns.slice(1)).toEqual([null, null]);
});

it('expands the 70% region from the busiest band toward the heavier neighbor', () => {
  const bars = [5, 20, 40, 25, 10].map((v, i) => ({ ...bar(i, i, v), low: i, high: i }));
  expect(visibleProfile(bars, 5)).toMatchObject({ peak: 2, first: 1, last: 3 });
});

it('validates panel timeframes and opening windows', () => {
  const opening = builtinLayout('opening-range')!;
  expect(() => validateMarketLayout({ ...opening, timeframe: '1day' })).toThrow();
  expect(() => validateMarketLayout({ ...opening, openingMinutes: 10 })).toThrow();
  expect(() => validateMarketLayout({ ...opening, panels: ['squeezes'] })).toThrow();
  expect(() => validateMarketLayout({ ...opening, openingMinutes: 30 })).not.toThrow();
});

it('excludes lunch prints and US early-close prints from the regular session', () => {
  const bars = (...times: string[]) => times.map(t => bar(Date.parse('2026-11-27T' + t + 'Z') / 1000));
  expect(sessions(bars('14:30', '17:55', '18:00'), 'NVDA', zone)[0].indices).toEqual([0, 1]);
  expect(sessions(bars('01:30', '04:30', '05:00'), '0700.HK', 'Asia/Hong_Kong')[0].indices).toEqual([0, 2]);
});

it('keeps overlays on older bars while reporting events relative to the panel', () => {
  const t = Date.parse('2026-03-09T13:30Z') / 1000;
  const bars = [t, t + 86400].flatMap(time => [bar(time), bar(time + 300)]);
  const study = openingStudy(bars, 'NVDA', zone, 5, 2);
  expect(study.events).toMatchObject([{ start: 0, end: 1, relativeVolume: 1 }]);
  expect(study.points.get(t)?.high).toBe(101);
});

it.each([1, 5, 15, 30])('builds a 30-minute opening window from %i-minute bars', step => {
  const open = Date.parse('2026-03-09T13:30Z') / 1000;
  const bars = Array.from({ length: 30 / step + 1 }, (_, i) => bar(open + i * step * 60, 100 + i));
  const result = openingStudy(bars, 'NVDA', zone, 30, 0, step + 'min');
  expect(result.events[0]).toMatchObject({ start: 0, end: 30 / step, high: 100 + 30 / step, low: 99 });
});

it('shades US sessions at plotted UTC instants, including the early close', () => {
  const times = ['2026-03-06T09:00', '2026-03-06T14:30', '2026-03-09T02:00',
    '2026-03-09T07:45', '2026-03-09T08:00', '2026-03-09T13:30', '2026-03-09T20:00',
    '2026-11-27T17:45', '2026-11-27T18:00'].map(t => Date.parse(t + 'Z') / 1000);
  const regions = computeExtendedHoursRegions(times.map(t => bar(t)), usClock, usSessionAt);
  expect(regions).toEqual([
    { type: 'pre', start: times[0], end: times[0] },
    { type: 'overnight', start: times[2], end: times[3] },
    { type: 'pre', start: times[4], end: times[4] },
    { type: 'post', start: times[6], end: times[6] },
    { type: 'post', start: times[8], end: times[8] },
  ]);
});

it('publishes prior levels only after a complete regular session, including an early close', () => {
  const open = Date.parse('2026-11-27T14:30Z') / 1000;
  const bars = Array.from({ length: 7 }, (_, i) => bar(open + 1800 * i, 100 + i));
  bars.push(bar(open + 3 * 86400), bar(open + 3 * 86400 + 1800));
  const result = openingStudy(bars, 'NVDA', zone, 30, 0, '30min');
  expect(result.events[1].complete).toBe(true);
  expect(result.points.get(bars[7].time)?.previous).toEqual({ high: 107, low: 99, close: 106 });
});

it('distinguishes an unknown opening volume from a zero-volume bar in VWAP and relative volume', () => {
  const t = Date.parse('2026-03-09T13:30Z') / 1000;
  const days = [t, t + 86400].flatMap(time => [bar(time), bar(time + 300)]);
  const study = (volume: number | null) => openingStudy(
    days.map((b, i) => i === 2 ? { ...b, volume } : b), 'NVDA', zone, 5);
  expect(study(null).events[0]).toMatchObject({ volume: null, relativeVolume: null });
  expect(study(null).points.get(days[3].time)?.vwap).toBeUndefined();
  expect(study(0).events[0]).toMatchObject({ volume: 0, relativeVolume: 0 });
  expect(study(0).points.get(days[3].time)?.vwap).toBe(100);
});
