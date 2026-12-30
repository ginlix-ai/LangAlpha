import { describe, expect, it } from 'vitest';
import type { DailyCloses } from '../previousClose';
import { previousCloses } from '../previousClose';

/** A bar at a chart-clock time, which is the venue's wall clock. */
const bar = (day: string, hhmm: string, close: number) => ({ time: Date.parse(`${day}T${hhmm}:00Z`) / 1000, high: close, low: close, close });
const closes = (symbol: string, days: [string, number][]): DailyCloses => ({ symbol, days: days.map(([date, close]) => ({ date, close })) });

describe('the close an intraday bar is measured from', () => {
  // A Friday and the Monday after, hour bars, no bar over the lunch break.
  const HK = [
    bar('2026-12-18', '14:00', 341), bar('2026-12-18', '15:00', 340.6),
    bar('2026-12-21', '09:00', 348), bar('2026-12-21', '10:00', 349.6), bar('2026-12-21', '11:00', 349.2),
    bar('2026-12-21', '13:00', 349.2), bar('2026-12-21', '14:00', 350), bar('2026-12-21', '15:00', 349.8),
    bar('2026-12-22', '09:00', 351),
  ];

  it('is one for the whole day, over the lunch break, and turns with the day', () => {
    expect(previousCloses(HK, '0700.HK')).toEqual([null, null, 340.6, 340.6, 340.6, 340.6, 340.6, 340.6, 349.8]);
  });

  it('is the official close where the daily bars have it, which the last bar can miss', () => {
    const daily = closes('0700.HK', [['2026-12-17', 338], ['2026-12-18', 340.8], ['2026-12-21', 349.4], ['2026-12-22', 1]]);
    expect(previousCloses(HK, '0700.HK', undefined, daily)).toEqual([338, 338, ...Array(6).fill(340.8), 349.4]);
  });

  it('is the last bar\'s where the daily bars stop short of that session', () => {
    const daily = closes('0700.HK', [['2026-12-17', 338], ['2026-12-18', 340.8]]);
    expect(previousCloses(HK, '0700.HK', undefined, daily).at(-1)).toBe(349.8);
  });

  it('is unknown on the first day where the daily bars stop short of it, since a session between may be missing', () => {
    const daily = closes('0700.HK', [['2026-12-15', 335], ['2026-12-16', 336]]);
    expect(previousCloses(HK, '0700.HK', undefined, daily).slice(0, 3)).toEqual([null, null, 340.6]);
  });

  it('turns at the evening reopen for a commodity, and takes no Sunday bar for a close', () => {
    const GOLD = [
      bar('2026-12-27', '20:30', 3620), bar('2026-12-27', '23:55', 3628.6), bar('2026-12-28', '11:00', 3610),
      bar('2026-12-28', '20:30', 3600), bar('2026-12-29', '11:00', 3560),
    ];
    const daily = closes('GCUSD', [['2026-12-24', 3646.7], ['2026-12-27', 1], ['2026-12-28', 3603.1], ['2026-12-29', 3564.2]]);
    expect(previousCloses(GOLD, 'GCUSD', undefined, daily)).toEqual([3646.7, 3646.7, 3646.7, 3603.1, 3603.1]);
  });

  // A US name over a night: after hours and overnight print, but close no session.
  const US = [
    bar('2026-12-17', '15:00', 100), bar('2026-12-17', '16:00', 103), bar('2026-12-17', '19:00', 104),
    bar('2026-12-17', '21:00', 105), bar('2026-12-18', '03:00', 106), bar('2026-12-18', '08:00', 107), bar('2026-12-18', '10:00', 108),
    bar('2026-12-18', '15:00', 110), bar('2026-12-18', '17:00', 111), bar('2026-12-20', '21:00', 112),
  ];

  it('takes a US night into the next day, and never an extended session\'s last print for a close', () => {
    expect(previousCloses(US, 'AAPL')).toEqual([null, null, null, 100, 100, 100, 100, 100, 100, 110]);
  });

  it('reads the day on the venue\'s calendar when the chart is on another clock', () => {
    const utc = US.map((b) => ({ ...b, time: b.time + 5 * 3600 }));
    expect(previousCloses(utc, 'AAPL', 'UTC')).toEqual(previousCloses(US, 'AAPL'));
  });
});
