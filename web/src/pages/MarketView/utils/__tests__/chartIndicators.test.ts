// @vitest-environment node
import { expect, it, vi } from 'vitest';
import type { ISeriesApi } from 'lightweight-charts';
import { calculateMA, calculateRSI } from '../chartHelpers';
import { ChartIndicators } from '../chartIndicators';

it.each([14, 10_000])('advances RSI once per new minute after %i bars', size => {
  const indicators = new ChartIndicators();
  const average = { setData: vi.fn(), update: vi.fn() };
  const rsi = { setData: vi.fn(), update: vi.fn() };
  indicators.averages.set(10, average as unknown as ISeriesApi<'Line'>);
  indicators.rsi = rsi as unknown as ISeriesApi<'Area'>;
  const bar = (i: number, close: number) => ({
    time: i * 60, open: close, high: close, low: close, close, volume: 100,
  });
  const bars = Array.from({ length: size }, (_, i) => bar(i, 100 + i % 9));
  indicators.setData(bars, [10], 14);
  for (const [i, close] of [[size, 103], [size, 102], [size + 1, 102], [size + 1, 109], [size + 2, 104]]) {
    const appended = i === bars.length;
    bars[i] = bar(i, close);
    indicators.updateHead(bars, [10], 14, appended);
    const expectedMA = calculateMA(bars, 10).at(-1)!;
    const expectedRSI = calculateRSI(bars, 14).data.at(-1)!;
    expect(average.update).toHaveBeenLastCalledWith(expectedMA);
    expect(rsi.update).toHaveBeenLastCalledWith(expectedRSI);
    expect(indicators.values.get()).toEqual({ prices: { 10: expectedMA.value }, rsiValue: expectedRSI.value.toFixed(0) });
  }
  expect(average.setData).toHaveBeenCalledTimes(1);
  expect(rsi.setData).toHaveBeenCalledTimes(1);
});
