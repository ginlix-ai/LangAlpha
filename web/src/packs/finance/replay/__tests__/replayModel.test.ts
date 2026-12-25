// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { barIndexAt, quoteAt } from '../replayModel';

const DAY = 86400;
const D0 = Date.UTC(2024, 0, 1) / 1000;
/** Daily bars as the chart dates them: midnight of the session's date, written as UTC. */
const tape = (closes: number[]) => closes.map((close, i) => ({ time: D0 + i * DAY, close }));

describe('where a time lands', () => {
  const bars = tape([1, 2, 3]);

  it('is the last bar opening at or before it', () => {
    expect(barIndexAt(bars, D0 - 1)).toBe(-1);
    expect(barIndexAt(bars, D0)).toBe(0);
    expect(barIndexAt(bars, D0 + DAY - 1)).toBe(0);
    expect(barIndexAt(bars, D0 + DAY)).toBe(1);
    expect(barIndexAt(bars, D0 + 99 * DAY)).toBe(2);
  });
});

describe('the quote at the playhead', () => {
  const bars = (n: number, step = DAY) => Array.from({ length: n }, (_, i) => ({
    time: D0 + i * step, open: 100 + i, high: 101 + i + (i === 10 ? 1000 : 0), low: 99 + i, close: 100 + i, volume: 10 * i,
  }));

  it('reads the bar, the close before it and the year behind it', () => {
    const daily = bars(500);
    const q = quoteAt(daily, 400, '1day')!;
    expect(q.bar).toBe(daily[400]);
    expect(q.prevClose).toBe(daily[399].close);
    // The year runs from bar 36 to 400; the spike at bar 10 is out of it.
    expect(q.high52).toBe(daily[400].high);
    expect(q.low52).toBe(daily[36].low);
    expect(quoteAt(daily, 370, '1day')!.high52).toBe(daily[10].high);
  });

  it('leaves the range out when the bars do not reach back a year, or are intraday', () => {
    const daily = bars(500);
    expect(quoteAt(daily, 100, '1day')).toMatchObject({ prevClose: daily[99].close, high52: null, low52: null });
    expect(quoteAt(bars(2000, 300), 1500, '5min')).toMatchObject({ high52: null, low52: null });
    expect(quoteAt(daily, 0, '1day')!.prevClose).toBeNull();
    expect(quoteAt(daily, 600, '1day')).toBeNull();
  });
});
